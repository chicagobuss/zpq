//! Header-bearing CSV, split only at record boundaries. Quoted newlines stay inside the field.
const std = @import("std");
const C = @import("../contract.zig");
const scan = @import("../../core/csv/scan.zig");
const types = @import("../../core/csv/types.zig");
const Segment = @import("cuts.zig").Segment;
const Cuts = @import("cuts.zig").Cuts;
const A = std.mem.Allocator;

pub const Batch = struct {
    bytes: []const u8,
    rows: usize,
    schema: C.Schema,

    pub fn split(a: A, bytes: []const u8, schema: C.Schema) ![]const Batch {
        var s = scan.Scanner.init(bytes, try scan.bomLen(bytes), true, .{});
        var list: std.ArrayList(Batch) = .empty;
        var start: usize = 0;
        var rows: usize = 0;
        var col: usize = 0;
        var header = true;
        while (try s.next()) |f| {
            col += 1;
            if (!f.last) continue;
            if (col != schema.len) return error.CsvWidth;
            col = 0;
            if (header) {
                start = s.position();
                header = false;
                continue;
            }
            rows += 1;
            if (rows == 256) {
                try list.append(a, .{ .bytes = bytes[start..s.position()], .rows = rows, .schema = schema });
                rows = 0;
                start = s.position();
            }
        }
        if (header) return error.MissingHeader;
        if (rows > 0) try list.append(a, .{ .bytes = bytes[start..], .rows = rows, .schema = schema });
        return list.items;
    }
    pub fn offer(b: Batch, a: A, plan: C.ReadPlan, segment: Segment, from: usize, cuts: Cuts) !C.Offer {
        if (plan.mode == .raw) return error.UnsupportedFormat;
        const n = b.rows - from;
        // split already framed and counted every record, including quoted newlines.
        if (plan.columns.len == 0) {
            const keep = try segment.lanes(a, plan, &.{}, from, n, cuts);
            return .{ .tile = .{ .columns = &.{}, .first = from, .len = n, .keep = keep } };
        }
        const cols = try a.alloc(C.Column, plan.columns.len);
        for (plan.columns, cols) |id, *col| {
            if (id >= b.schema.len) return error.BadColumn;
            const bits = try a.alloc(u64, (n + 63) / 64);
            @memset(bits, 0);
            col.* = .{ .valid = bits, .data = switch (b.schema[id].ty) {
                .int => .{ .int = try a.alloc(i64, n) },
                .double => .{ .double = try a.alloc(f64, n) },
                .text => .{ .text = try a.alloc(C.Text, n) },
                .boolean => .{ .boolean = try a.alloc(bool, n) },
            } };
        }
        var s = scan.Scanner.init(b.bytes, 0, true, .{});
        var scratch: std.ArrayList(u8) = .empty;
        var row: usize = 0;
        var ci: usize = 0;
        while (try s.next()) |f| {
            if (row >= b.rows or ci >= b.schema.len) return error.CsvWidth;
            const v = try scan.decodeField(b.bytes[f.start..f.end], '"', &scratch, a);
            if (row >= from and (v.quoted or v.bytes.len != 0)) {
                const i = row - from;
                // These slices belong to this tile and are immutable once offered.
                for (plan.columns, cols) |id, *col| if (id == ci) {
                    @constCast(col.valid)[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                    switch (col.data) {
                        .int => |x| @constCast(x)[i] = types.parseInt(v.bytes) orelse return error.BadInt,
                        .boolean => |x| @constCast(x)[i] = types.parseBool(v.bytes) orelse return error.BadBool,
                        .double => |x| @constCast(x)[i] = types.parseFloat(v.bytes) orelse return error.BadDouble,
                        .text => |x| @constCast(x)[i] = if (v.quoted) try a.dupe(u8, v.bytes) else v.bytes,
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
        if (row != b.rows) return error.CsvWidth;
        const keep = try segment.lanes(a, plan, cols, from, n, cuts);
        return .{ .tile = .{ .columns = cols, .len = n, .first = from, .keep = keep } };
    }
};
