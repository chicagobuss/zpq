//! Header-bearing CSV, split only at record boundaries. Quoted newlines stay inside the field.
const std = @import("std");
const C = @import("../contract.zig");
const scan = @import("../../core/csv/scan.zig");
const types = @import("../../core/csv/types.zig");
const trues = @import("parquet.zig").trues;
const lanesKept = @import("cuts.zig").lanesKept;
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

pub const Batch = struct {
    bytes: []const u8,
    rows: usize,
    schema: C.Schema,
    dialect: scan.Dialect = .{},
    nulls: []const []const u8 = &.{},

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
                try list.append(a, .{ .bytes = bytes[start..s.position()], .rows = rows, .schema = schema, .dialect = cfg.dialect, .nulls = cfg.nulls });
                rows = 0;
                start = s.position();
            }
        }
        if (header) return error.MissingHeader;
        if (rows > 0) try list.append(a, .{ .bytes = bytes[start..], .rows = rows, .schema = schema, .dialect = cfg.dialect, .nulls = cfg.nulls });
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
                .wide => return error.UnsupportedColumn,
            } };
        }
        var s = scan.Scanner.init(b.bytes, 0, true, b.dialect);
        var scratch: std.ArrayList(u8) = .empty;
        var row: usize = 0;
        var ci: usize = 0;
        while (try nextField(&s)) |f| {
            if (row >= b.rows or ci >= b.schema.len) return error.CsvFieldCount;
            const v = scan.decodeField(b.bytes[f.start..f.end], b.dialect.quote, &scratch, a) catch |err| return named(err);
            if (!isNullValue(v.quoted, v.bytes, b.nulls)) {
                const i = row;
                // These slices belong to this tile and are immutable once offered.
                for (plan.columns, cols) |slot, *col| if (slot.column.index() == ci) {
                    @constCast(col.valid)[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                    if (slot.wants == .presence) continue;
                    switch (col.data) {
                        .int => |x| @constCast(x)[i] = types.parseInt(v.bytes) orelse return error.BadInt,
                        .boolean => |x| @constCast(x)[i] = types.parseBool(v.bytes) orelse return error.BadBool,
                        .double => |x| @constCast(x)[i] = types.parseFloat(v.bytes) orelse return error.BadDouble,
                        .bytes => |x| @constCast(x)[i] = if (v.quoted) try a.dupe(u8, v.bytes) else v.bytes,
                        .wide, .dictionary, .omitted => unreachable,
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
};

/// A step may load the value of a lane that is NULL along with others, as long as it doesn't go by it.
fn filled(comptime T: type, a: A, n: usize, x: T) ![]const T {
    const out = try a.alloc(T, n);
    @memset(out, x);
    return out;
}
