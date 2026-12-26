//! A CSV file written as Parquet: the CSV source of the write window.
//!
//! The file is cut into fixed byte chunks. Each chunk's producer counts its quote bytes; the XOR of the earlier
//! chunks' parities is the exact quote state at its first byte (`core/csv/scan.zig`), so it finds its first record,
//! parses its records straight into typed output columns (a `write_window.Piece`, never a row table; strings stay
//! slices of the input), and hands the piece to the write window. The window's assembler cuts output row groups by
//! the writer's row and byte targets, encodes them on the shared executor and places them in order, exactly as it
//! does re-encoded Parquet: where chunks start and end never shows in the output, and the bytes are the same at
//! every `-j`.
//!
//! Types (`core/csv/types.zig`) come from a sample of the first records and are a promise checked on every value:
//! a value its column's type does not hold stops the write (`error.CsvTypeChanged`), the whole file is classified in
//! parallel, the types widen to what every value fits, and the write starts again. A pinned type (`Options.types`)
//! or `--csv-strict` refuses instead. DECIMAL precision is not part of that promise: the schema is written in the
//! footer, so it is set there from the largest value. Malformed input is refused at its line, byte and column; no
//! value is ever rounded, truncated, coerced or dropped.

const std = @import("std");
const csv_scan = @import("../core/csv/scan.zig");
const csv_types = @import("../core/csv/types.zig");
const Diag = @import("../core/diag.zig").Diag;
const local_reader = @import("../io/local_reader.zig");
pub const Type = csv_types.Type;
/// What a CSV source is told; every field has a default that sniffs or detects it.
pub const Options = struct {
    /// The field delimiter; null: the sniffed one (`, \t ; |`).
    delimiter: ?u8 = null,
    /// Whether the first record names the columns; null: detected (`types.firstRecordIsHeader`).
    header: ?bool = null,
    /// Unquoted field texts read as NULL besides the empty one (`--csv-null`).
    nulls: []const []const u8 = &.{},
    /// Columns whose type is given, not inferred; a value that does not fit is refused (`--csv-types`).
    types: []const Pinned = &.{},
    /// Refuse a value that does not fit its sampled type instead of widening and starting again.
    strict: bool = false,
    /// The columns written, by name and in this order; null: every column. The others are framed and counted, never
    /// typed: a value there can neither widen nor refuse.
    columns: ?[]const []const u8 = null,
    /// How much of the file the types are sampled from.
    sample_bytes: usize = 4 << 20,
    /// Forced-path control: the chunk size (chunks never change the output's bytes).
    chunk_bytes: ?usize = null,
    /// Forced-path controls for the reader: its profile (as `ZPQ_IO_PROFILE`), and what a chunk's read takes past it.
    io_profile: ?local_reader.Policy.Profile = null,
    overhang: ?usize = null,
    /// Forced-path control for tests: chunk `fault_chunk`'s producer fails before it reads, as a failed read does.
    fault_chunk: ?usize = null,
    /// Forced-path control: string columns are parsed into dictionary codes (`Coder`); off, into values. Either way
    /// the output's bytes are the same.
    dictionaries: bool = true,

    pub const Pinned = struct { column: []const u8, type: Type };
};

/// Why a CSV write stopped, for the diagnostic: where in the file (`line` counts newlines from 1, quoted ones too, as
/// an editor does) and in which column.
pub const Failure = struct {
    kind: Kind = .malformed,
    malformed: csv_scan.Malformed = .unterminated_quote,
    /// File offset of the field (or record) at fault.
    offset: u64 = 0,
    line: u64 = 0,
    /// The column (0-based), when a field is at fault.
    column: ?usize = null,
    expected_fields: usize = 0,
    got_fields: usize = 0,
    /// A value that did not fit its column's type, and the type.
    value: [64]u8 = undefined,
    value_len: usize = 0,
    type: Type = .{},

    pub const Kind = enum { malformed, field_count, type_changed, pinned_type, utf16, empty };

    pub fn valueText(f: *const Failure) []const u8 {
        return f.value[0..f.value_len];
    }
};

/// The parse of a file before its chunks run: dialect, header, column names and sampled types.
pub const Plan = struct {
    bytes: []const u8,
    data_start: usize,
    /// Newlines before `data_start` (the BOM and header), for line numbers.
    head_lines: u64,
    dialect: csv_scan.Dialect,
    header: bool,
    /// Per written column, in output order: its name, type and whether the type was given.
    names: []const []const u8,
    types: []Type,
    /// Columns whose type was given (`Options.types`): refused, never widened.
    pinned: []const bool,
    /// Per field of a record: its name, and the written column it fills, or null when it is not written.
    fields: []const []const u8,
    slot: []const ?u32,
    mean_record: usize,
    nulls: []const []const u8,
};

/// How a file is written, and its first record.
pub const Head = struct {
    /// Where that record begins and ends.
    start: usize,
    end: usize,
    dialect: csv_scan.Dialect,
    texts: []const []const u8,
    quoted: []const bool,
};

pub fn headOf(a: std.mem.Allocator, bytes: []const u8, opts: Options, failure: *Failure) !Head {
    // The file as a whole is refused: its location is its start, and no column.
    const bom = csv_scan.bomLen(bytes) catch {
        failure.* = .{ .kind = .utf16, .line = 1 };
        return error.CsvUtf16;
    };
    if (bytes.len == bom) {
        failure.* = .{ .kind = .empty, .line = 1 };
        return error.CsvEmpty;
    }
    const quote: u8 = '"';
    const dialect: csv_scan.Dialect = .{
        .delimiter = opts.delimiter orelse
            csv_scan.sniffDelimiter(bytes[0..@min(bytes.len, bom + opts.sample_bytes)], bom, quote),
        .quote = quote,
    };
    // All of it, even if it is longer than the sample.
    var s = csv_scan.Scanner.init(bytes, bom, true, dialect);
    var scratch: std.ArrayList(u8) = .empty;
    var first: std.ArrayList([]const u8) = .empty;
    var first_quoted: std.ArrayList(bool) = .empty;
    while (try nextField(&s, bytes, failure, first.items.len)) |f| {
        const t = try decode(a, bytes, f, dialect, &scratch, failure, 0, first.items.len);
        try first.append(a, try a.dupe(u8, t.bytes));
        try first_quoted.append(a, t.quoted);
        if (f.last) break;
    }
    return .{
        .start = bom,
        .end = s.position(),
        .dialect = dialect,
        .texts = first.items,
        .quoted = first_quoted.items,
    };
}

pub fn plan(a: std.mem.Allocator, bytes: []const u8, opts: Options, failure: *Failure) !Plan {
    const head = try headOf(a, bytes, opts, failure);
    // The sample's records after the first one.
    const sample_end = @max(head.end, @min(bytes.len, head.start + opts.sample_bytes));
    var s = csv_scan.Scanner.init(bytes[0..sample_end], head.end, sample_end == bytes.len, head.dialect);
    var scratch: std.ArrayList(u8) = .empty;
    const ncols = head.texts.len;
    const sampled = try a.alloc(Type, ncols);
    @memset(sampled, .{});
    var col: usize = 0;
    var records: usize = 0;
    var last_end = head.end;
    // The sample only infers types: a malformed record ends it, and the parse refuses it where it is, by name.
    sample: while (s.next() catch null) |f| {
        if (f.last and col == 0 and f.start == f.end and ncols > 1) continue; // a blank line
        if (col >= ncols) break :sample;
        const t = csv_scan.decodeField(bytes[f.start..f.end], head.dialect.quote, &scratch, a) catch break :sample;
        if (!isNull(t, opts.nulls)) sampled[col] = sampled[col].join(classifyText(t.bytes, false));
        col += 1;
        if (f.last) {
            if (col != ncols) break :sample;
            col = 0;
            records += 1;
            last_end = s.position();
        }
    }
    var own = try planOf(a, bytes, head, sampled, sampled, opts, failure);
    if (records > 0) own.mean_record = @max(1, (last_end - head.end) / records);
    return own;
}

/// `types` are those of the records after the first one, and `early` those of some near the beginning, by which it is
/// decided whether the first one is a header.
pub fn planOf(
    a: std.mem.Allocator,
    bytes: []const u8,
    head: Head,
    types: []const Type,
    early: []const Type,
    opts: Options,
    failure: *Failure,
) !Plan {
    const ncols = head.texts.len;
    const sampled = try a.dupe(Type, types);
    const header = opts.header orelse csv_types.firstRecordIsHeader(head.texts, early);
    if (!header) for (head.texts, head.quoted, sampled) |text, quoted, *t| {
        if (!isNull(.{ .bytes = text, .quoted = quoted }, opts.nulls))
            t.* = t.join(csv_types.classify(text, std.unicode.utf8ValidateSlice(text)));
    };
    const names = try csv_types.columnNames(a, if (header) head.texts else null, ncols);
    const pinned = try a.alloc(bool, ncols);
    @memset(pinned, false);
    for (opts.types) |p| {
        const i = for (names, 0..) |n, i| {
            if (std.mem.eql(u8, n, p.column)) break i;
        } else return unknownColumn(failure, p.column);
        sampled[i] = p.type;
        pinned[i] = true;
    }
    const data_start = if (header) head.end else head.start;
    const slot = try a.alloc(?u32, ncols);
    var out_names = names;
    var out_types = sampled;
    var out_pinned = pinned;
    if (opts.columns) |cols| {
        @memset(slot, null);
        const on = try a.alloc([]const u8, cols.len);
        out_types = try a.alloc(Type, cols.len);
        const op = try a.alloc(bool, cols.len);
        for (cols, 0..) |c, o| {
            const i = for (names, 0..) |n, i| {
                if (std.mem.eql(u8, n, c)) break i;
            } else return unknownColumn(failure, c);
            if (slot[i] != null) return error.CsvDuplicateColumn;
            slot[i] = @intCast(o);
            on[o] = names[i];
            out_types[o] = sampled[i];
            op[o] = pinned[i];
        }
        out_names = on;
        out_pinned = op;
    } else for (slot, 0..) |*o, i| {
        o.* = @intCast(i);
    }
    return .{
        .bytes = bytes,
        .data_start = data_start,
        .head_lines = csv_scan.countNewlines(bytes[0..data_start]),
        .dialect = head.dialect,
        .header = header,
        .names = out_names,
        .types = out_types,
        .pinned = out_pinned,
        .fields = names,
        .slot = slot,
        .mean_record = 64,
        .nulls = opts.nulls,
    };
}

/// A column named (`--columns`, `--csv-types`) that the file does not have; its name is the failure's value.
fn unknownColumn(failure: *Failure, name: []const u8) error{UnknownColumn} {
    failure.* = .{};
    failure.value_len = @min(failure.value.len, name.len);
    @memcpy(failure.value[0..failure.value_len], name[0..failure.value_len]);
    return error.UnknownColumn;
}

fn nextField(s: *csv_scan.Scanner, bytes: []const u8, failure: *Failure, column: usize) !?csv_scan.Field {
    return s.next() catch {
        failure.* = scanFailure(s, column);
        failure.line = 1 + csv_scan.countNewlines(bytes[0..@intCast(failure.offset)]);
        return error.CsvMalformed;
    };
}

/// The scanner's refusal (it names a stray quote as one), in the column being read.
fn scanFailure(s: *const csv_scan.Scanner, column: usize) Failure {
    return .{ .kind = .malformed, .malformed = s.failure.kind, .offset = s.failure.offset, .column = column };
}

fn decode(
    a: std.mem.Allocator,
    bytes: []const u8,
    f: csv_scan.Field,
    d: csv_scan.Dialect,
    scratch: *std.ArrayList(u8),
    failure: *Failure,
    base_lines: u64,
    column: usize,
) !csv_scan.Text {
    const raw = bytes[f.start..f.end];
    return csv_scan.decodeField(raw, d.quote, scratch, a) catch |e| switch (e) {
        error.MalformedCsv => {
            failure.* = .{
                .kind = .malformed,
                .malformed = csv_scan.fieldMalformation(raw, d.quote),
                .offset = f.start,
                .column = column,
            };
            failure.line = base_lines + 1 + csv_scan.countNewlines(bytes[0..f.start]);
            return error.CsvMalformed;
        },
        else => |oom| return oom,
    };
}

/// A non-NULL value's type alone; `ascii`: its chunk has no byte past 0x7f, so it is UTF-8 unchecked.
fn classifyText(s: []const u8, ascii: bool) Type {
    return csv_types.classify(s, ascii or std.unicode.utf8ValidateSlice(s));
}

fn isNull(t: csv_scan.Text, nulls: []const []const u8) bool {
    if (t.quoted) return false;
    if (t.bytes.len == 0) return true;
    for (nulls) |n| if (std.mem.eql(u8, n, t.bytes)) return true;
    return false;
}

// ---------------------------------------------------------------- the chunks

// ---------------------------------------------------------------- the write

// ---------------------------------------------------------------- the query surface

/// The place and the reason alone, of `fields`, all of the file's.
pub fn explain(d: *Diag, err: anyerror, f: *const Failure, fields: []const []const u8, strict: bool) void {
    const reason: []const u8 = switch (err) {
        error.CsvMalformed => f.malformed.describe(),
        error.CsvFieldCount => "field count",
        error.CsvTypeChanged => "type changed",
        error.CsvPinnedType => "pinned type",
        error.UnknownColumn => {
            d.column.set(f.valueText());
            return;
        },
        else => return,
    };
    d.detail = .{ .csv = .{
        .reason = reason,
        .line = f.line,
        .byte = f.offset,
        .expected = f.expected_fields,
        .got = f.got_fields,
        .has_column = f.column != null,
        .strict = strict,
    } };
    if (f.column) |c| {
        var nb: [32]u8 = undefined;
        // Refused while sampling, before the header named the columns: by position, as `column0` names one.
        d.column.set(if (c < fields.len) fields[c] else std.fmt.bufPrint(&nb, "column{d}", .{c}) catch "");
    }
    d.detail.csv.value.set(f.valueText());
    var buf: [64]u8 = undefined;
    d.detail.csv.type_name.set(f.type.name(&buf));
}
