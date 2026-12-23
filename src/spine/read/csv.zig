//! CSV, split only at record boundaries. Quoted newlines stay inside the field.
const std = @import("std");
const C = @import("../contract.zig");
const scan = @import("../../core/csv/scan.zig");
const types = @import("../../core/csv/types.zig");
const trues = @import("parquet.zig").trues;
const lanesKept = @import("cuts.zig").lanesKept;
const Failure = @import("../../engine/csv_write.zig").Failure;
const CsvConfig = @import("snapshot.zig").CsvConfig;
const A = std.mem.Allocator;

fn isNullValue(quoted: bool, bytes: []const u8, nulls: []const []const u8) bool {
    if (quoted) return false;
    if (bytes.len == 0) return true;
    for (nulls) |tok| if (std.mem.eql(u8, bytes, tok)) return true;
    return false;
}

/// The scanner's refusal under the name that a query reports.
fn named(err: anytype) (error{CsvMalformed} || @TypeOf(err)) {
    return if (err == error.MalformedCsv) error.CsvMalformed else err;
}

fn nextField(s: *scan.Scanner) !?scan.Field {
    return s.next() catch |err| return named(err);
}

/// A line with nothing on it, which is no record. In a file of one column it is one without a value.
fn blank(f: scan.Field, column: usize, columns: usize) bool {
    return f.last and column == 0 and f.start == f.end and columns > 1;
}

/// The type that a column has in the file, of what it means in a query.
pub fn typeOf(meaning: C.Meaning) types.Type {
    return switch (meaning) {
        .boolean => .{ .kind = .boolean },
        .int => .{ .kind = .int64 },
        .float => .{ .kind = .float64 },
        .decimal => |d| .{ .kind = .decimal, .scale = @intCast(d.scale), .int_digits = d.precision - @as(u8, @intCast(d.scale)) },
        .date => .{ .kind = .date },
        .timestamp => |clock| .{ .kind = .timestamp, .nanos = clock.unit == .nanos, .tz = clock.utc },
        .binary => .{ .kind = .binary },
        else => .{ .kind = .string },
    };
}

pub fn meaningOf(t: types.Type) C.Meaning {
    return switch (t.kind) {
        .boolean => .boolean,
        .int64 => .int64,
        .float64 => .float64,
        .decimal => .{ .decimal = .{ .precision = @intCast(t.precision()), .scale = @intCast(t.scale) } },
        .date => .date,
        .timestamp => .{ .timestamp = .{ .unit = if (t.nanos) .nanos else .micros, .utc = t.tz } },
        .null_only, .string => .text,
        .binary => .bytes,
    };
}

fn wholeOf(t: types.Type, bytes: []const u8) ?i64 {
    return switch (t.kind) {
        .int64 => types.parseInt(bytes),
        .decimal => if (types.parseDecimal(bytes, t.scale, t.int_digits)) |x| @intCast(x) else null,
        .date => types.parseDate(bytes) orelse return null,
        .timestamp => types.timestampValue(t, bytes),
        else => unreachable,
    };
}

fn fits(t: types.Type, bytes: []const u8) bool {
    return switch (t.kind) {
        .decimal => types.parseDecimal(bytes, t.scale, t.int_digits) != null,
        .string => true,
        else => types.fits(t, bytes, true),
    };
}

pub const Batch = struct {
    bytes: []const u8,
    rows: usize,
    schema: C.Schema,
    dialect: scan.Dialect = .{},
    nulls: []const []const u8 = &.{},
    pinned: []const bool = &.{},

    pub fn split(a: A, bytes: []const u8, schema: C.Schema) ![]const Batch {
        return splitWith(a, bytes, schema, .{});
    }

    pub fn splitWith(a: A, bytes: []const u8, schema: C.Schema, cfg: CsvConfig) ![]const Batch {
        const bom = try scan.bomLen(bytes);
        var s = scan.Scanner.init(bytes, bom, true, cfg.dialect);
        var list: std.ArrayList(Batch) = .empty;
        var start: usize = bom;
        var rows: usize = 0;
        var col: usize = 0;
        var header = cfg.header;
        while (try nextField(&s)) |f| {
            if (blank(f, col, schema.len)) continue;
            col += 1;
            if (!f.last) continue;
            if (col != schema.len) return error.CsvFieldCount;
            col = 0;
            if (header) {
                start = s.position();
                header = false;
                continue;
            }
            rows += 1;
            if (rows == 256) {
                try list.append(a, .{ .bytes = bytes[start..s.position()], .rows = rows, .schema = schema, .dialect = cfg.dialect, .nulls = cfg.nulls, .pinned = cfg.pinned });
                rows = 0;
                start = s.position();
            }
        }
        if (header) return error.MissingHeader;
        if (rows > 0) try list.append(a, .{ .bytes = bytes[start..], .rows = rows, .schema = schema, .dialect = cfg.dialect, .nulls = cfg.nulls, .pinned = cfg.pinned });
        return list.items;
    }
    pub fn offer(b: Batch, a: A, plan: C.ReadPlan, cuts: []const C.Cut) !C.Offer {
        const n = b.rows;
        // split already framed and counted every record, including quoted newlines.
        if (plan.columns.len == 0) {
            return .{ .tile = .{ .columns = &.{}, .len = n } };
        }
        const cols = try a.alloc(C.Column, plan.columns.len);
        for (plan.columns, cols) |slot, *col| {
            const id = slot.column;
            if (id.index() >= b.schema.len) return error.BadColumn;
            const bits = try a.alloc(u64, (n + 63) / 64);
            @memset(bits, 0);
            if (slot.wants == .presence) {
                col.* = .{ .valid = bits, .data = .{ .boolean = trues(n) } };
                continue;
            }
            col.* = .{ .valid = bits, .data = switch (b.schema[id.index()].lane()) {
                .int => .{ .int = try filled(i64, a, n, 0) },
                .double => .{ .double = try filled(f64, a, n, 0) },
                .bytes => .{ .bytes = try filled(C.Text, a, n, "") },
                .boolean => .{ .boolean = try filled(bool, a, n, false) },
                .wide => .{ .wide = try filled(i128, a, n, 0) },
            } };
        }
        var s = scan.Scanner.init(b.bytes, 0, true, b.dialect);
        var scratch: std.ArrayList(u8) = .empty;
        var row: usize = 0;
        var ci: usize = 0;
        while (try nextField(&s)) |f| {
            if (blank(f, ci, b.schema.len)) continue;
            if (row >= b.rows or ci >= b.schema.len) return error.CsvFieldCount;
            const v = scan.decodeField(b.bytes[f.start..f.end], b.dialect.quote, &scratch, a) catch |err| return named(err);
            if (!isNullValue(v.quoted, v.bytes, b.nulls)) {
                const i = row;
                // These slices belong to this tile and are immutable once offered.
                for (plan.columns, cols) |slot, *col| if (slot.column.index() == ci) {
                    @constCast(col.valid)[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                    if (slot.wants == .presence) continue;
                    const its = typeOf(b.schema[ci].meaning);
                    switch (col.data) {
                        .int => |x| @constCast(x)[i] = wholeOf(its, v.bytes) orelse return b.unfit(ci),
                        .wide => |x| @constCast(x)[i] = types.parseDecimal(v.bytes, its.scale, its.int_digits) orelse return b.unfit(ci),
                        .boolean => |x| @constCast(x)[i] = types.parseBool(v.bytes) orelse return b.unfit(ci),
                        .double => |x| @constCast(x)[i] = types.parseFloat(v.bytes) orelse return b.unfit(ci),
                        .bytes => |x| @constCast(x)[i] = if (v.quoted) try a.dupe(u8, v.bytes) else v.bytes,
                        .dictionary, .omitted => unreachable,
                    }
                };
            }
            ci += 1;
            if (f.last) {
                row += 1;
                ci = 0;
            }
        }
        if (row != b.rows) return error.CsvFieldCount;
        const keep = try lanesKept(a, plan, cols, n, cuts);
        return .{ .tile = .{ .columns = cols, .len = n, .keep = keep } };
    }

    /// A value isn't of its column's type.
    fn unfit(b: Batch, column: usize) error{ CsvPinnedType, CsvTypeChanged } {
        return if (column < b.pinned.len and b.pinned[column]) error.CsvPinnedType else error.CsvTypeChanged;
    }

    /// The column in which `offer` found such a value.
    pub fn unfitColumn(b: Batch, a: A, plan: C.ReadPlan) ?C.ColumnId {
        var first: ?Failure = null;
        for (plan.columns) |slot| {
            if (slot.wants == .presence) continue;
            const found = firstFailure(a, b.bytes, b.schema, .{ .dialect = b.dialect, .header = false, .nulls = b.nulls }, slot.column) orelse continue;
            if (first == null or found.offset < first.?.offset) first = found;
        }
        return .of((first orelse return null).column orelse return null);
    }
};

/// What is wrong first in a file, for the message: a quote, how many fields a record has, or a value of `column` that
/// isn't of its type. Null if nothing is, or if there is no memory to find out.
pub fn firstFailure(a: A, bytes: []const u8, schema: C.Schema, cfg: CsvConfig, column: ?C.ColumnId) ?Failure {
    var failure = look(a, bytes, schema, cfg, column) orelse return null;
    failure.line = 1 + scan.countNewlines(bytes[0..@min(bytes.len, @as(usize, @intCast(failure.offset)))]);
    return failure;
}

fn look(a: A, bytes: []const u8, schema: C.Schema, cfg: CsvConfig, column: ?C.ColumnId) ?Failure {
    var s = scan.Scanner.init(bytes, scan.bomLen(bytes) catch return null, true, cfg.dialect);
    var scratch: std.ArrayList(u8) = .empty;
    defer scratch.deinit(a);
    var header = cfg.header;
    var record = s.position();
    var i: usize = 0;
    while (true) {
        const f = (s.next() catch return .{ .kind = .malformed, .malformed = s.failure.kind, .offset = s.failure.offset, .column = i }) orelse return null;
        if (blank(f, i, schema.len)) {
            record = s.position();
            continue;
        }
        const raw = bytes[f.start..f.end];
        const v = scan.decodeField(raw, cfg.dialect.quote, &scratch, a) catch |err| return switch (err) {
            error.MalformedCsv => .{ .kind = .malformed, .malformed = scan.fieldMalformation(raw, cfg.dialect.quote), .offset = f.start, .column = i },
            else => null,
        };
        if (!header and i < schema.len and column != null and column.?.index() == i and !isNullValue(v.quoted, v.bytes, cfg.nulls)) {
            const its = typeOf(schema[i].meaning);
            if (!fits(its, v.bytes)) {
                var failure: Failure = .{ .kind = .type_changed, .offset = f.start, .column = i, .type = its };
                failure.value_len = @min(failure.value.len, v.bytes.len);
                @memcpy(failure.value[0..failure.value_len], v.bytes[0..failure.value_len]);
                return failure;
            }
        }
        i += 1;
        if (!f.last) continue;
        // The column is the first one missing, or the first past the header's.
        if (i != schema.len) return .{ .kind = .field_count, .offset = record, .column = @min(i, schema.len), .expected_fields = schema.len, .got_fields = i };
        header = false;
        record = s.position();
        i = 0;
    }
}

/// A step may load the value of a lane that is NULL along with others, as long as it doesn't go by it.
fn filled(comptime T: type, a: A, n: usize, x: T) ![]const T {
    const out = try a.alloc(T, n);
    @memset(out, x);
    return out;
}
