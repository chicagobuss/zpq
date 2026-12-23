//! CSV framing: dialect sniffing, the structural pass, and exact chunk starts for parallel parsing.
//!
//! RFC 4180 quoting (a quote is escaped by doubling it) makes every quote byte toggle the quote state, so the parity
//! of the quote bytes before an offset is the exact state at it. A parallel reader cuts the file into fixed byte
//! chunks, counts each chunk's quotes (`chunkStats`), and the XOR of the earlier chunks' parities says whether a
//! chunk starts inside a quoted field. Its first record starts after its first unquoted newline (`recordStart`).
//! Nothing is guessed, so nothing needs validating afterwards, except one invariant a malformed file breaks: a
//! chunk's last record must end exactly where the next chunk's first record starts (`Scanner.end`).
//!
//! `Scanner` walks fields with 64-byte masks (quote, delimiter, newline; in-quote by prefix XOR) and hands each raw
//! field to `decodeField`, which strips the quotes, unescapes doubled quotes and refuses anything RFC 4180 does
//! not allow. `reference` is a byte-at-a-time parser of the same grammar that the tests hold the scanner to.
//! Sans-IO: callers own every buffer.

const std = @import("std");

pub const Dialect = struct {
    delimiter: u8 = ',',
    quote: u8 = '"',
};

/// Why a file is not CSV this reader accepts. Each refusal names the byte it is at.
pub const Malformed = enum {
    /// The file ends inside a quoted field.
    unterminated_quote,
    /// A quote inside a field that does not start with one (`ab"c`).
    quote_in_unquoted_field,
    /// Bytes between a closing quote and the next delimiter or newline (`"ab"c`), or a lone quote inside a
    /// quoted field.
    text_after_quote,
    /// A chunk's records ran past the next chunk's first record: the quote state at the cut was not what the
    /// quote parity says, which only a malformed file can cause.
    inconsistent_quotes,

    pub fn describe(m: Malformed) []const u8 {
        return switch (m) {
            .unterminated_quote => "a quoted field is not closed before the end of the file",
            .quote_in_unquoted_field => "a quote inside a field that is not quoted",
            .text_after_quote => "text after a closing quote, or an unescaped quote inside a quoted field",
            .inconsistent_quotes => "quotes that do not pair up",
        };
    }
};

pub const Error = error{MalformedCsv};

/// Where and why a scan stopped; `offset` is relative to the bytes the scanner was given.
pub const Failure = struct {
    kind: Malformed = .unterminated_quote,
    offset: usize = 0,
};

// ---------------------------------------------------------------- masks

const V = @Vector(64, u8);

fn eqMask(v: V, c: u8) u64 {
    return @bitCast(v == @as(V, @splat(c)));
}

/// Inclusive prefix XOR: bit i is the parity of bits 0..i.
fn prefixXor(x0: u64) u64 {
    var x = x0;
    x ^= x << 1;
    x ^= x << 2;
    x ^= x << 4;
    x ^= x << 8;
    x ^= x << 16;
    x ^= x << 32;
    return x;
}

/// What a chunk's successor needs from it: whether its quote bytes are odd, and its newline count (for line
/// numbers in diagnostics; quoted newlines count, as an editor counts lines).
pub const ChunkStats = struct {
    quote_parity: u1 = 0,
    newlines: u64 = 0,
};

pub fn chunkStats(bytes: []const u8, quote: u8) ChunkStats {
    var quotes: u64 = 0;
    var lines: u64 = 0;
    var i: usize = 0;
    while (i + 64 <= bytes.len) : (i += 64) {
        const v: V = bytes[i..][0..64].*;
        quotes += @popCount(eqMask(v, quote));
        lines += @popCount(eqMask(v, '\n'));
    }
    for (bytes[i..]) |c| {
        quotes += @intFromBool(c == quote);
        lines += @intFromBool(c == '\n');
    }
    return .{ .quote_parity = @truncate(quotes), .newlines = lines };
}

/// Newlines in `bytes` (a diagnostic's line number within a chunk).
pub fn countNewlines(bytes: []const u8) u64 {
    return chunkStats(bytes, '\n').newlines;
}

/// The first record start at or after `pos`, given the quote state there: one past the first unquoted newline.
/// Null when `bytes` holds no such newline (the record continues past them).
pub fn recordStart(bytes: []const u8, pos: usize, in_quote: bool, quote: u8) ?usize {
    var state: u64 = if (in_quote) ~@as(u64, 0) else 0;
    var i = pos;
    while (i + 64 <= bytes.len) : (i += 64) {
        const v: V = bytes[i..][0..64].*;
        const inq = prefixXor(eqMask(v, quote)) ^ state;
        const nl = eqMask(v, '\n') & ~inq;
        if (nl != 0) return i + @ctz(nl) + 1;
        state = @bitCast(@as(i64, @bitCast(inq)) >> 63);
    }
    var q = state != 0;
    while (i < bytes.len) : (i += 1) {
        if (bytes[i] == quote) q = !q else if (bytes[i] == '\n' and !q) return i + 1;
    }
    return null;
}

// ---------------------------------------------------------------- fields

/// One raw field: `bytes[start..end]`, quotes and all, without a record's line terminator.
pub const Field = struct {
    start: usize,
    end: usize,
    /// The field ends its record.
    last: bool,
    /// A quote byte is in the field's bytes. Without one the field is its own text (`decodeField` would return it
    /// as it is), so a parse can take it without looking at it again.
    has_quote: bool,
};

/// What the fields of a column have been so far, for `Scanner.skim`.
pub const Seen = struct {
    /// Which fields to stop at: those with a quote; those that aren't a number as small as the others; those that take
    /// a calendar to tell whether they are a day, or a time without an offset; or all.
    at: enum { quotes, numbers, days, times, all } = .all,
    /// How many digits a number without a point has at most. Of one with a point: before it, behind it and in all.
    plain: u32 = 0,
    whole: u32 = 0,
    part: u32 = 0,
    digits: u32 = 0,

    /// Whether the field from `from` to `end` of a block is one to go past.
    inline fn passes(
        seen: *const Seen,
        block: *const [64]u8,
        marks: *const Marks,
        quotes: u64,
        from: u32,
        end: u32,
    ) bool {
        const mask = (@as(u64, 1) << @intCast(end)) - (@as(u64, 1) << @intCast(from));
        if (quotes & mask != 0) return false;
        switch (seen.at) {
            .quotes => return true,
            .all => return mask == 0,
            .days, .times => {
                if (mask == 0) return true;
                const text = block[from..end];
                const strange = (mask & marks.strange) >> @intCast(from);
                if (seen.at == .days) return text.len == 10 and isDay(text, strange);
                return text.len >= 19 and isTime(text, strange);
            },
            .numbers => {
                if (mask == 0) return true;
                const sign: u32 = @intCast(marks.signs >> @intCast(from) & 1);
                const first = from + sign;
                const len = end - first;
                if (len == 0 or marks.bare >> @intCast(first) & 1 != 0) return false;
                const odd = mask & marks.strange & ~(marks.signs & @as(u64, 1) << @intCast(from));
                if (odd == 0) return len <= seen.plain;
                if (odd & (odd - 1) != 0 or odd & marks.points == 0) return false;
                const point: u32 = @ctz(odd);
                // A 0 before the point isn't counted.
                const zero: u32 = @intCast(marks.zeros >> @intCast(first) & 1);
                return point > first and end - point -% 2 < seen.part and point - first - zero <= seen.whole and
                    len - 1 - zero <= seen.digits;
            },
        }
    }
};

/// Whether `text` begins with a day that every type of days holds, such as 2024-02-28. `strange` says which bytes are
/// no digits.
inline fn isDay(text: []const u8, strange: u64) bool {
    if (strange & 0x3ff != 0b00_1001_0000 or text[4] != '-' or text[7] != '-') return false;
    const century = pair(text[0..2]);
    const month = pair(text[5..7]);
    const days: u32 = if (month == 2) 28 else 30;
    return century -% 17 < 5 and month -% 1 < 12 and pair(text[8..10]) -% 1 < days;
}

/// Whether `text` is such a day with a time, such as 2024-02-28 13:14:15.123456, or with fewer digits behind the point.
inline fn isTime(text: []const u8, strange: u64) bool {
    if (!isDay(text, strange) or strange >> 10 & 0x1ff != 0b0_0100_1001) return false;
    if (text[10] != ' ' and text[10] != 'T' or text[13] != ':' or text[16] != ':') return false;
    if (pair(text[11..13]) > 23 or pair(text[14..16]) > 59 or pair(text[17..19]) > 59) return false;
    return text.len == 19 or text.len -% 21 < 6 and strange >> 19 == 1 and text[19] == '.';
}

inline fn pair(digits: *const [2]u8) u32 {
    return @as(u32, digits[0] - '0') * 10 + (digits[1] - '0');
}

/// What says in a block which fields are numbers.
pub const Marks = struct {
    block: usize = std.math.maxInt(usize),
    /// Bytes that are no digits.
    strange: u64 = 0,
    zeros: u64 = 0,
    points: u64 = 0,
    signs: u64 = 0,
    returns: u64 = 0,
    /// A 0 that no number begins with: a digit comes after it, or a sign before it.
    bare: u64 = 0,

    fn of(bytes: []const u8, block: usize) Marks {
        const v: V = bytes[block..][0..64].*;
        const strange: u64 = @bitCast(v -% @as(V, @splat('0')) > @as(V, @splat(9)));
        const zeros = eqMask(v, '0');
        const signs = eqMask(v, '-');
        return .{
            .block = block,
            .strange = strange,
            .zeros = zeros,
            .points = eqMask(v, '.'),
            .signs = signs,
            .returns = eqMask(v, '\r'),
            .bare = zeros & (~strange >> 1 | signs << 1),
        };
    }
};

/// Fields of the records in `bytes` from `start` on, in order. The caller decides where to stop (a chunk stops at
/// the first record that ends at or past its successor's first record) and checks field counts.
pub const Scanner = struct {
    bytes: []const u8,
    /// `bytes` end where the file ends: a last record without a newline ends there, and an open quote there is
    /// malformed. Otherwise running out of bytes mid-record returns null with `incomplete` set.
    eof: bool,
    quote: u8,
    delimiter: u8,
    block: usize,
    /// Structural bits of the current block not yet returned.
    pending: u64 = 0,
    newline_bits: u64 = 0,
    quote_bits: u64 = 0,
    carry: u64 = 0,
    /// The field being scanned had a quote in a block before the current one.
    span_quote: bool = false,
    field_start: usize,
    /// A field of the current record has been returned.
    in_record: bool = false,
    done: bool = false,
    incomplete: bool = false,
    failure: Failure = .{},

    pub fn init(bytes: []const u8, start: usize, eof: bool, d: Dialect) Scanner {
        var s: Scanner = .{
            .bytes = bytes,
            .eof = eof,
            .quote = d.quote,
            .delimiter = d.delimiter,
            .block = start,
            .field_start = start,
        };
        s.load();
        return s;
    }

    fn load(s: *Scanner) void {
        const n = s.bytes.len -| s.block;
        var v: V = undefined;
        if (n >= 64) {
            v = s.bytes[s.block..][0..64].*;
        } else {
            var tmp: [64]u8 = @splat(0);
            @memcpy(tmp[0..n], s.bytes[s.block..][0..n]);
            v = tmp;
        }
        const valid: u64 = if (n >= 64) ~@as(u64, 0) else (@as(u64, 1) << @intCast(n)) - 1;
        const q = eqMask(v, s.quote) & valid;
        s.quote_bits = q;
        const inq = prefixXor(q) ^ s.carry;
        s.carry = @bitCast(@as(i64, @bitCast(inq)) >> 63);
        s.newline_bits = eqMask(v, '\n') & valid & ~inq;
        s.pending = (eqMask(v, s.delimiter) & valid & ~inq) | s.newline_bits;
    }

    /// The next field, or null at the end of the bytes (`incomplete`) or of the file. `error.MalformedCsv` with
    /// `failure` set when the file ends inside quotes.
    pub inline fn next(s: *Scanner) Error!?Field {
        while (s.pending == 0) {
            if (s.done) return null;
            s.span_quote = s.span_quote or s.quote_bits & s.fromFieldStart() != 0;
            s.block += 64;
            if (s.block >= s.bytes.len) return s.atEnd();
            s.load();
        }
        const bit: u6 = @intCast(@ctz(s.pending));
        s.pending &= s.pending - 1;
        const at = s.block + bit;
        const last = (s.newline_bits >> bit) & 1 == 1;
        var end = at;
        if (last and end > s.field_start and s.bytes[end - 1] == '\r') end -= 1;
        const below = (@as(u64, 1) << bit) - 1;
        const has_quote = s.span_quote or s.quote_bits & s.fromFieldStart() & below != 0;
        const f: Field = .{ .start = s.field_start, .end = end, .last = last, .has_quote = has_quote };
        s.span_quote = false;
        s.field_start = at + 1;
        s.in_record = !last;
        return f;
    }

    /// Up to `n` fields skipped off the structural bits without being returned: fields with no quote byte, within the
    /// current block. The `n`-th must end the record when `ends`, and an earlier one must not; a field that breaks
    /// either, a quote, or the block's end stops the skip before it, for `next` to return as usual. A field without a
    /// quote cannot be malformed, so a field the parse does not read needs nothing more. Returns the count skipped.
    pub inline fn skipPlain(s: *Scanner, n: usize, ends: bool) usize {
        var k: usize = 0;
        while (k < n and s.pending != 0) : (k += 1) {
            const bit: u6 = @intCast(@ctz(s.pending));
            const below = (@as(u64, 1) << bit) - 1;
            if (s.span_quote or s.quote_bits & s.fromFieldStart() & below != 0) break;
            const last = (s.newline_bits >> bit) & 1 == 1;
            if (last != (ends and k + 1 == n)) break;
            s.pending &= s.pending - 1;
            s.field_start = s.block + bit + 1;
            s.in_record = !last;
        }
        return k;
    }

    /// Go past all fields that `seen` has nothing to stop at, from field `column` of a record on, up to the first
    /// record that begins at `end` or later. Returns how many records ended. What it stops at is left for `next`, as
    /// are a field longer than a block, the last bytes, and a record with more or fewer fields than there are columns.
    pub fn skim(s: *Scanner, marks: *Marks, seen: []const Seen, column: *usize, end: usize) usize {
        var records: usize = 0;
        if (s.span_quote) return 0;
        while (true) {
            if (s.pending == 0 or s.field_start < s.block) {
                // A field begins outside of quotes, so a block can begin with one. Then no field is cut in two but a
                // long one.
                if (s.field_start == s.block or s.field_start + 64 > s.bytes.len) return records;
                s.block = s.field_start;
                s.carry = 0;
                s.load();
                if (s.pending == 0) return records;
            }
            if (s.block + 64 > s.bytes.len) return records;
            if (marks.block != s.block) marks.* = .of(s.bytes, s.block);
            const block = s.bytes[s.block..][0..64];
            var from: u32 = @intCast(s.field_start - s.block);
            var i = column.*;
            const stops = while (s.pending != 0) {
                const bit: u32 = @ctz(s.pending);
                const last = s.newline_bits >> @intCast(bit) & 1 != 0;
                if (last != (i + 1 == seen.len)) break true;
                const returned = last and bit > from and marks.returns >> @intCast(bit - 1) & 1 != 0;
                if (!seen[i].passes(block, marks, s.quote_bits, from, bit - @intFromBool(returned))) break true;
                s.pending &= s.pending - 1;
                from = bit + 1;
                i = if (last) 0 else i + 1;
                records += @intFromBool(last);
                if (last and s.block + from >= end) break true;
            } else false;
            s.field_start = s.block + from;
            s.in_record = i > 0;
            column.* = i;
            if (stops) return records;
        }
    }

    fn atEnd(s: *Scanner) Error!?Field {
        s.done = true;
        if (!s.eof) {
            s.incomplete = s.in_record or s.field_start < s.bytes.len;
            return null;
        }
        if (s.carry != 0) {
            // Quotes open at the end of the file. A field that does not start with one has a stray quote in it, and
            // that quote opened the run: report it as such (a field that starts quoted was never closed).
            const stray = s.field_start < s.bytes.len and s.bytes[s.field_start] != s.quote;
            const kind: Malformed = if (stray) .quote_in_unquoted_field else .unterminated_quote;
            s.failure = .{ .kind = kind, .offset = s.field_start };
            return error.MalformedCsv;
        }
        if (!s.in_record and s.field_start >= s.bytes.len) return null;
        // The last record has no newline.
        var end = s.bytes.len;
        if (end > s.field_start and s.bytes[end - 1] == '\r') end -= 1;
        const f: Field = .{ .start = s.field_start, .end = end, .last = true, .has_quote = s.span_quote };
        s.span_quote = false;
        s.field_start = s.bytes.len;
        s.in_record = false;
        return f;
    }

    /// The current block's bits at and after the current field's first byte.
    inline fn fromFieldStart(s: *const Scanner) u64 {
        if (s.field_start <= s.block) return ~@as(u64, 0);
        const off = s.field_start - s.block;
        return if (off >= 64) 0 else ~@as(u64, 0) << @intCast(off);
    }

    /// Where the next record starts (after the last field returned with `last`).
    pub fn position(s: *const Scanner) usize {
        return s.field_start;
    }
};

/// A field's value: its text with quotes removed and doubled quotes unescaped, and whether it was quoted (an
/// unquoted empty field is NULL; a quoted one is the empty string).
pub const Text = struct {
    bytes: []const u8,
    quoted: bool,
};

/// A field of so many bytes gets as much memory as it needs, and none for a longer one that may come.
pub const long = 1 << 20;

/// Decode one raw field. A quoted field with doubled quotes is copied into `scratch` (grown as needed); every
/// other field is a slice of `raw`.
pub fn decodeField(
    raw: []const u8,
    quote: u8,
    scratch: *std.ArrayList(u8),
    a: std.mem.Allocator,
) (Error || std.mem.Allocator.Error)!Text {
    const body = try quotedBody(raw, quote) orelse return .{ .bytes = raw, .quoted = false };
    const first = std.mem.indexOfScalar(u8, body, quote) orelse return .{ .bytes = body, .quoted = true };
    scratch.clearRetainingCapacity();
    if (body.len < long)
        try scratch.ensureTotalCapacity(a, body.len)
    else
        try scratch.ensureTotalCapacityPrecise(a, body.len);
    scratch.appendSliceAssumeCapacity(body[0..first]);
    scratch.items.len += try undoubled(body[first..], quote, scratch.unusedCapacitySlice().ptr);
    return .{ .bytes = scratch.items, .quoted = true };
}

/// Refuse what `decodeField` refuses, and copy nothing.
pub fn checkField(raw: []const u8, quote: u8) Error!void {
    if (try quotedBody(raw, quote)) |body| _ = try undoubled(body, quote, null);
}

/// What is between the quotes around a field; null if there are none.
fn quotedBody(raw: []const u8, quote: u8) Error!?[]const u8 {
    if (raw.len == 0 or raw[0] != quote) {
        if (std.mem.indexOfScalar(u8, raw, quote) != null) return error.MalformedCsv;
        return null;
    }
    if (raw.len < 2 or raw[raw.len - 1] != quote) return error.MalformedCsv;
    return raw[1 .. raw.len - 1];
}

/// Copy `body` to `out`, which has room for all of it, with one quote for each doubled one, and return how many bytes
/// that makes. A quote that isn't doubled is refused. Without `out` that is all it does.
fn undoubled(body: []const u8, quote: u8, out: ?[*]u8) Error!usize {
    var from: usize = 0;
    var to: usize = 0;
    inline for (.{ 64, 16, 1 }) |width| while (from + width <= body.len) {
        const some: @Vector(width, u8) = body[from..][0..width].*;
        // More than what counts: the next ones go over it.
        if (out) |all| all[to..][0..width].* = some;
        const quotes: @Int(.unsigned, width) = @bitCast(some == @as(@Vector(width, u8), @splat(quote)));
        from += @ctz(quotes);
        to += @ctz(quotes);
        if (quotes == 0) continue;
        if (from + 1 >= body.len or body[from + 1] != quote) return error.MalformedCsv;
        from += 2;
        to += 1;
    };
    return to;
}

/// Field `f`'s text, `raw` its bytes: `decodeField`, but a field without a quote byte is its own text, so most fields
/// take no second pass over their bytes.
pub inline fn fieldText(
    f: Field,
    raw: []const u8,
    quote: u8,
    scratch: *std.ArrayList(u8),
    a: std.mem.Allocator,
) (Error || std.mem.Allocator.Error)!Text {
    if (!f.has_quote) return .{ .bytes = raw, .quoted = false };
    return decodeField(raw, quote, scratch, a);
}

/// Why `decodeField` refused `raw` (for the diagnostic; call only after it did).
pub fn fieldMalformation(raw: []const u8, quote: u8) Malformed {
    if (raw.len == 0 or raw[0] != quote) return .quote_in_unquoted_field;
    return .text_after_quote;
}

// ---------------------------------------------------------------- sniffing

pub const SniffError = error{ Utf16, NoRecords };

/// Bytes of a UTF-8 byte-order mark at the start of the file. A UTF-16/32 mark is refused: zpq reads UTF-8.
pub fn bomLen(bytes: []const u8) SniffError!usize {
    if (std.mem.startsWith(u8, bytes, "\xef\xbb\xbf")) return 3;
    if (std.mem.startsWith(u8, bytes, "\xff\xfe") or std.mem.startsWith(u8, bytes, "\xfe\xff")) return error.Utf16;
    if (bytes.len >= 4 and std.mem.indexOfScalar(u8, bytes[0..@min(bytes.len, 512)], 0) != null) return error.Utf16;
    return 0;
}

pub const delimiter_candidates = [_]u8{ ',', '\t', ';', '|' };

/// The delimiter that splits the first records (of `sample`, from `start`) into the most fields, by each
/// candidate's most common field count. The most fields wins, so a ragged row is reported as malformed later
/// instead of the file reading as one column. A comma when no candidate splits anything.
pub fn sniffDelimiter(sample: []const u8, start: usize, quote: u8) u8 {
    var best: u8 = ',';
    var best_fields: usize = 1;
    for (delimiter_candidates) |cand| {
        var counts: [256]u16 = @splat(0);
        var pos = start;
        var records: usize = 0;
        while (pos < sample.len and records < 100) : (records += 1) {
            const r = countRecordFields(sample, pos, .{ .delimiter = cand, .quote = quote });
            if (!r.complete) break;
            pos = r.next;
            if (r.fields == 1 and r.empty) continue;
            counts[@min(r.fields, 255)] += 1;
        }
        const mode = std.mem.indexOfMax(u16, &counts);
        if (counts[mode] > 0 and mode > best_fields) {
            best = cand;
            best_fields = mode;
        }
    }
    return best;
}

const RecordCount = struct { fields: usize, next: usize, complete: bool, empty: bool };

fn countRecordFields(bytes: []const u8, pos: usize, d: Dialect) RecordCount {
    var fields: usize = 1;
    var q = false;
    var i = pos;
    while (i < bytes.len) : (i += 1) {
        const c = bytes[i];
        if (c == d.quote) {
            q = !q;
        } else if (!q and c == d.delimiter) {
            fields += 1;
        } else if (!q and c == '\n') {
            const empty = fields == 1 and (i == pos or (i == pos + 1 and bytes[pos] == '\r'));
            return .{ .fields = fields, .next = i + 1, .complete = true, .empty = empty };
        }
    }
    return .{ .fields = fields, .next = bytes.len, .complete = false, .empty = false };
}

// ---------------------------------------------------------------- reference

/// A byte-at-a-time RFC 4180 parser: the grammar the scanner must agree with, in the simplest form. Returns every
/// record's decoded fields, or the first malformation. A blank line is a record of one empty unquoted field.
pub const reference = struct {
    pub const Record = []const Text;

    pub const Result = union(enum) {
        records: []const Record,
        malformed: Failure,
    };

    pub fn parse(a: std.mem.Allocator, bytes: []const u8, d: Dialect) std.mem.Allocator.Error!Result {
        var records: std.ArrayList(Record) = .empty;
        var fields: std.ArrayList(Text) = .empty;
        var i: usize = 0;
        if (bytes.len == 0) return .{ .records = &.{} };
        while (true) {
            const field_start = i;
            var text: std.ArrayList(u8) = .empty;
            var quoted = false;
            if (i < bytes.len and bytes[i] == d.quote) {
                quoted = true;
                i += 1;
                while (true) {
                    if (i >= bytes.len) return malformed(.unterminated_quote, field_start);
                    const c = bytes[i];
                    if (c == d.quote) {
                        if (i + 1 < bytes.len and bytes[i + 1] == d.quote) {
                            try text.append(a, d.quote);
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    try text.append(a, c);
                    i += 1;
                }
                // After the closing quote: a delimiter, a newline (optionally after \r) or the end.
                if (i < bytes.len and bytes[i] != d.delimiter and bytes[i] != '\n' and
                    !(bytes[i] == '\r' and (i + 1 == bytes.len or bytes[i + 1] == '\n')))
                    return malformed(.text_after_quote, field_start);
                if (i < bytes.len and bytes[i] == '\r') i += 1;
            } else {
                while (i < bytes.len and bytes[i] != d.delimiter and bytes[i] != '\n') : (i += 1) {
                    if (bytes[i] == d.quote) return malformed(.quote_in_unquoted_field, field_start);
                    try text.append(a, bytes[i]);
                }
                const at_end = i >= bytes.len or bytes[i] == '\n';
                if (at_end and text.items.len > 0 and text.items[text.items.len - 1] == '\r') text.items.len -= 1;
            }
            try fields.append(a, .{ .bytes = text.items, .quoted = quoted });
            if (i >= bytes.len) {
                try records.append(a, try fields.toOwnedSlice(a));
                break;
            }
            const sep = bytes[i];
            i += 1;
            if (sep == '\n') {
                try records.append(a, try fields.toOwnedSlice(a));
                if (i >= bytes.len) break;
            }
        }
        return .{ .records = try records.toOwnedSlice(a) };
    }

    fn malformed(kind: Malformed, offset: usize) Result {
        return .{ .malformed = .{ .kind = kind, .offset = offset } };
    }
};

// ---------------------------------------------------------------- chunked parsing, as a parallel reader does it

/// Parse `bytes` the way a parallel reader does: cut at `cuts` (sorted offsets), take each chunk's quote parity,
/// find each chunk's first record from the prefix, scan each chunk's records with its own `Scanner`, and check
/// that every chunk ends where its successor starts. For the tests, and the shape the engine's workers follow.
pub fn parseChunked(
    a: std.mem.Allocator,
    bytes: []const u8,
    d: Dialect,
    cuts: []const usize,
) (std.mem.Allocator.Error || error{QuoteFlagWrong})!reference.Result {
    var bounds: std.ArrayList(usize) = .empty;
    try bounds.append(a, 0);
    for (cuts) |c| if (c > bounds.items[bounds.items.len - 1] and c < bytes.len) try bounds.append(a, c);
    const n = bounds.items.len;
    // Each chunk's record start, from the quote parity of everything before its cut.
    const starts = try a.alloc(usize, n + 1);
    var parity: u1 = 0;
    for (0..n) |k| {
        const lo = bounds.items[k];
        const hi = if (k + 1 < n) bounds.items[k + 1] else bytes.len;
        starts[k] = if (k == 0) 0 else recordStart(bytes, lo, parity == 1, d.quote) orelse bytes.len;
        parity ^= chunkStats(bytes[lo..hi], d.quote).quote_parity;
    }
    starts[n] = bytes.len;
    // Record starts found from correct quote states only increase; a decrease means the quotes do not pair up.
    for (1..n + 1) |k| if (starts[k] < starts[k - 1]) return reference.malformed(.inconsistent_quotes, starts[k]);
    var records: std.ArrayList(reference.Record) = .empty;
    var scratch: std.ArrayList(u8) = .empty;
    for (0..n) |k| {
        const lo = starts[k];
        const hi = starts[k + 1];
        if (lo == hi) continue;
        var s = Scanner.init(bytes, lo, true, d);
        var fields: std.ArrayList(Text) = .empty;
        while (true) {
            const f = (s.next() catch return .{ .malformed = s.failure }) orelse break;
            const raw = bytes[f.start..f.end];
            // `fieldText` trusts the flag: it must be exact.
            if (f.has_quote != (std.mem.indexOfScalar(u8, raw, d.quote) != null)) return error.QuoteFlagWrong;
            const t = fieldText(f, raw, d.quote, &scratch, a) catch
                return reference.malformed(fieldMalformation(raw, d.quote), f.start);
            try fields.append(a, .{ .bytes = try a.dupe(u8, t.bytes), .quoted = t.quoted });
            if (f.last) {
                try records.append(a, try fields.toOwnedSlice(a));
                if (s.position() >= hi) {
                    if (s.position() != hi and k + 1 < n) return reference.malformed(.inconsistent_quotes, hi);
                    break;
                }
            }
        }
    }
    return .{ .records = try records.toOwnedSlice(a) };
}

// ---------------------------------------------------------------- tests

const testing = std.testing;

fn expectSame(want: reference.Result, got: reference.Result) !void {
    switch (want) {
        .malformed => try testing.expect(got == .malformed),
        .records => |wr| {
            if (got == .malformed) {
                std.debug.print("chunked refused at {d} ({s}) where the reference read {d} records\n", .{
                    got.malformed.offset, @tagName(got.malformed.kind), wr.len,
                });
                return error.TestUnexpectedResult;
            }
            const gr = got.records;
            try testing.expectEqual(wr.len, gr.len);
            for (wr, gr) |a, b| {
                try testing.expectEqual(a.len, b.len);
                for (a, b) |x, y| {
                    try testing.expectEqual(x.quoted, y.quoted);
                    try testing.expectEqualStrings(x.bytes, y.bytes);
                }
            }
        },
    }
}

test "csv the scanner splits RFC 4180 fields: quotes, doubled quotes, embedded CRLF, empty vs quoted empty" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const csv = "id,s\r\n1,\"a,b\"\r\n2,\"say \"\"hi\"\"\"\r\n3,\"\"\r\n4,\r\n5,\"l1\r\nl2\"\r\n6,end";
    const r = try parseChunked(a, csv, .{}, &.{});
    const recs = r.records;
    try testing.expectEqual(@as(usize, 7), recs.len);
    try testing.expectEqualStrings("a,b", recs[1][1].bytes);
    try testing.expectEqualStrings("say \"hi\"", recs[2][1].bytes);
    try testing.expect(recs[3][1].quoted and recs[3][1].bytes.len == 0);
    try testing.expect(!recs[4][1].quoted and recs[4][1].bytes.len == 0);
    try testing.expectEqualStrings("l1\r\nl2", recs[5][1].bytes);
    try testing.expectEqualStrings("end", recs[6][1].bytes);
    try expectSame(try reference.parse(a, csv, .{}), r);
}

test "csv malformed fields are refused at their byte, by the scanner and the reference alike" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const cases = [_]struct { csv: []const u8, kind: Malformed }{
        .{ .csv = "a,b\n1,ab\"c\n", .kind = .quote_in_unquoted_field },
        .{ .csv = "a,b\n1,\"ab\"c\n", .kind = .text_after_quote },
        .{ .csv = "a,b\n1,\"open\n2,x\n", .kind = .unterminated_quote },
    };
    for (cases) |c| {
        const want = try reference.parse(a, c.csv, .{});
        try testing.expectEqual(c.kind, want.malformed.kind);
        const got = try parseChunked(a, c.csv, .{}, &.{});
        try testing.expect(got == .malformed);
    }
}

test "csv review P2-4: a stray quote is reported as one, at its field, by the scanner and the reference" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const csv = "a,b\n1,ab\"c\n";
    const want = (try reference.parse(a, csv, .{})).malformed;
    try testing.expectEqual(Malformed.quote_in_unquoted_field, want.kind);
    try testing.expectEqual(@as(usize, 6), want.offset);
    for ([_][]const usize{ &.{}, &.{ 5, 8 }, &.{3} }) |cuts| {
        const got = (try parseChunked(a, csv, .{}, cuts)).malformed;
        try testing.expectEqual(want.kind, got.kind);
        try testing.expectEqual(want.offset, got.offset);
    }
}

test "csv a quoted field of any length is read and refused as the reference does, wherever its quotes are" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng: std.Random.DefaultPrng = .init(5);
    const r = prng.random();
    for (0..20_000) |_| {
        defer _ = arena.reset(.retain_capacity);
        var raw: std.ArrayList(u8) = .empty;
        try raw.append(a, '"');
        const most = r.uintAtMost(usize, 200);
        const often = r.uintLessThan(u8, 40);
        while (raw.items.len < most) {
            if (r.uintLessThan(u8, 100) >= often)
                try raw.append(a, 'a' + r.uintLessThan(u8, 26))
            else
                try raw.appendSlice(a, if (r.uintLessThan(u16, 500) == 0) "\"" else "\"\"");
        }
        try raw.append(a, '"');
        errdefer std.debug.print("{s}\n", .{raw.items});
        var scratch: std.ArrayList(u8) = .empty;
        const got = decodeField(raw.items, '"', &scratch, a);
        const checked = checkField(raw.items, '"');
        switch (try reference.parse(a, raw.items, .{})) {
            .malformed => {
                try t.expectError(error.MalformedCsv, got);
                try t.expectError(error.MalformedCsv, checked);
            },
            .records => |records| {
                try t.expectEqualDeep(records[0][0], try got);
                try checked;
            },
        }
    }
}

test "csv recordStart finds the first unquoted newline across 64-byte blocks" {
    var buf: [300]u8 = undefined;
    @memset(&buf, 'x');
    buf[10] = '"';
    buf[100] = '\n'; // quoted
    buf[150] = '"';
    buf[200] = '\n';
    try testing.expectEqual(@as(?usize, 201), recordStart(&buf, 0, false, '"'));
    // From inside the quotes the newline at 100 is data; from outside it ends the record.
    try testing.expectEqual(@as(?usize, 201), recordStart(&buf, 11, true, '"'));
    try testing.expectEqual(@as(?usize, 101), recordStart(&buf, 11, false, '"'));
    try testing.expectEqual(@as(?usize, null), recordStart(buf[0..150], 0, false, '"'));
}

test "csv the delimiter sniff takes the candidate with the most fields, quote-aware" {
    try testing.expectEqual(@as(u8, ','), sniffDelimiter("a,b,c\n1,2,3\n4,5\n7,8,9\n", 0, '"'));
    try testing.expectEqual(@as(u8, '\t'), sniffDelimiter("a\tb\n\"x,y\"\t2\n", 0, '"'));
    try testing.expectEqual(@as(u8, ';'), sniffDelimiter("a;b;c\n1,5;2;3\n", 0, '"'));
    try testing.expectEqual(@as(usize, 3), try bomLen("\xef\xbb\xbfa\n"));
    try testing.expectError(error.Utf16, bomLen("\xff\xfea\x00"));
}

/// A random CSV-ish byte string over the bytes that matter (quotes, delimiters, CR, LF, text), biased towards
/// well-formed records so both accepted and refused inputs are common.
fn randomCsv(rng: std.Random, buf: []u8) []u8 {
    var n: usize = 0;
    const records = rng.intRangeAtMost(usize, 0, 12);
    for (0..records) |_| {
        const fields = rng.intRangeAtMost(usize, 1, 4);
        for (0..fields) |fi| {
            if (fi > 0 and n < buf.len) {
                buf[n] = ',';
                n += 1;
            }
            const quoted = rng.boolean();
            if (quoted and n < buf.len) {
                buf[n] = '"';
                n += 1;
            }
            const len = rng.intRangeAtMost(usize, 0, 9);
            for (0..len) |_| {
                if (n >= buf.len) break;
                const alphabet = if (quoted) "ab,\n\r\"\"x" else "ab x\r";
                buf[n] = alphabet[rng.uintLessThan(usize, alphabet.len)];
                // Inside quotes a quote comes as a doubled pair unless the input is meant to be broken.
                if (buf[n] == '"' and n + 1 < buf.len and rng.uintLessThan(u8, 8) != 0) {
                    n += 1;
                    buf[n] = '"';
                }
                n += 1;
            }
            if (quoted and n < buf.len and rng.uintLessThan(u8, 16) != 0) {
                buf[n] = '"';
                n += 1;
            }
        }
        if (n < buf.len) {
            if (rng.boolean() and n + 1 < buf.len) {
                buf[n] = '\r';
                n += 1;
            }
            buf[n] = '\n';
            n += 1;
        }
    }
    // Sometimes noise: any of the structural bytes anywhere.
    if (n > 0 and rng.uintLessThan(u8, 4) == 0) buf[rng.uintLessThan(usize, n)] = "\",\n\r"[rng.uintLessThan(usize, 4)];
    return buf[0..n];
}

fn checkChunkedAgrees(a: std.mem.Allocator, csv: []const u8, rng: std.Random) !void {
    const want = try reference.parse(a, csv, .{});
    var cuts: [6]usize = undefined;
    const ncuts = rng.uintAtMost(usize, cuts.len);
    for (cuts[0..ncuts]) |*c| c.* = if (csv.len == 0) 0 else rng.uintLessThan(usize, csv.len);
    std.mem.sort(usize, cuts[0..ncuts], {}, std.sort.asc(usize));
    try expectSame(want, try parseChunked(a, csv, .{}, cuts[0..ncuts]));
}

test "csv property: chunked parsing at random cuts reads what the reference reads, refuses what it refuses" {
    var prng = std.Random.DefaultPrng.init(0x5eed_c5f);
    const rng = prng.random();
    var buf: [512]u8 = undefined;
    for (0..20_000) |_| {
        var arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena.deinit();
        try checkChunkedAgrees(arena.allocator(), randomCsv(rng, &buf), rng);
    }
}

test "csv property: long quoted fields across many 64-byte blocks and cuts" {
    var prng = std.Random.DefaultPrng.init(0xb10c);
    const rng = prng.random();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for (0..200) |_| {
        var text: std.ArrayList(u8) = .empty;
        for (0..rng.intRangeAtMost(usize, 1, 30)) |_| {
            try text.appendSlice(a, "1,\"");
            for (0..rng.intRangeAtMost(usize, 0, 300)) |_| try text.append(a, "ab\n,\r xy"[rng.uintLessThan(usize, 8)]);
            if (rng.boolean()) try text.appendSlice(a, "\"\"");
            try text.appendSlice(a, "\",z\n");
        }
        try checkChunkedAgrees(a, text.items, rng);
    }
}

fn fuzzChunked(_: void, smith: *std.testing.Smith) anyerror!void {
    var buf: [2048]u8 = undefined;
    const csv = buf[0..smith.slice(&buf)];
    var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer arena.deinit();
    // Cuts from the input's bytes, so mutations of one length do not all share a cut set.
    var prng = std.Random.DefaultPrng.init(std.hash.Wyhash.hash(0, csv));
    try checkChunkedAgrees(arena.allocator(), csv, prng.random());
}

test "fuzz: csv chunked framing agrees with the byte-at-a-time reference" {
    try std.testing.fuzz({}, fuzzChunked, .{ .corpus = &.{
        "a,b\n1,\"x\"\"y\"\n",
        "\"a\nb\",c\r\n\"\",\n",
        "x\"y,z\n",
        "\"open,\n1,2\n",
        "\"a\"b,c\n",
    } });
}

test "csv scan: a field's quote flag is exact at every offset across 64-byte blocks" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // A quoted field, an unquoted one and a long one, each shifted through two block edges: the flag must follow
    // the field, never the block (a quote earlier in the block, or in a block the field started in).
    for (0..140) |pad| {
        var csv: std.ArrayList(u8) = .empty;
        try csv.appendNTimes(a, 'x', pad);
        try csv.appendSlice(a, ",\"a,\"\"b\",c,");
        try csv.appendNTimes(a, 'y', 150 - pad);
        try csv.appendSlice(a, "\n\"");
        try csv.appendNTimes(a, 'z', pad);
        try csv.appendSlice(a, "\",w\n");
        var s = Scanner.init(csv.items, 0, true, .{});
        var n: usize = 0;
        while (try s.next()) |f| : (n += 1) {
            const raw = csv.items[f.start..f.end];
            try testing.expectEqual(std.mem.indexOfScalar(u8, raw, '"') != null, f.has_quote);
        }
        try testing.expectEqual(@as(usize, 6), n);
    }
}
