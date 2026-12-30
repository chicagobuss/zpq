//! A schema hint must hold for every selection and ordering of this file's rows.
const std = @import("std");
const thrift = @import("../../core/thrift.zig");
const schema = @import("../../core/schema.zig");
const A = std.mem.Allocator;
const Key = enum { @"ARROW:schema", pandas, @"org.apache.spark.sql.parquet.row.metadata", @"org.apache.spark.version" };

const Scanned = struct {
    notes: std.enums.EnumMap(Key, struct { raw: []const u8, value: []const u8 }) = .{},
    total: usize = 0,
    drop_known: bool = false,
    first_other: ?[]const u8 = null,
};

fn scan(raw: []const u8) ?Scanned {
    const list = @import("../../core/writer/thrift_patch.zig").list(raw) catch return null;
    if (list.elem != .Struct) return null;
    var r = thrift.Reader.init(list.body);
    var out: Scanned = .{ .total = list.len };
    for (0..list.len) |_| {
        r.readStructBegin();
        const start = r.pos;
        const name = string(&r, 1) catch return null;
        const value = string(&r, 2) catch return null;
        if ((r.readByte() catch return null) != 0) return null;
        const key = std.meta.stringToEnum(Key, name) orelse {
            if (std.mem.startsWith(u8, name, "org.apache.spark.")) out.drop_known = true;
            if (out.first_other == null and !std.mem.eql(u8, name, "original.created.by")) out.first_other = name;
            continue;
        };
        if (out.notes.fetchPut(key, .{ .raw = list.body[start..r.pos], .value = value }) != null) return null;
    }
    return out;
}

/// Plain-language list when `retain` drops file metadata on rewrite (`force_drop` when schema changes drop all notes).
pub fn lossNote(a: A, meta: *const schema.FileMetaData, force_drop: bool) !?[]const u8 {
    const raw = meta.key_values orelse return null;
    const s = scan(raw) orelse return "The copy loses: file notes.";
    var parts: std.ArrayList([]const u8) = .empty;
    if (force_drop or (try retain(a, a, meta)) == null) {
        if (s.notes.contains(.@"ARROW:schema"))
            try parts.append(a, "Arrow type details, if any (categories, time zones, durations, list sizes)");
        if (s.notes.contains(.pandas)) try parts.append(a, "pandas index and types");
        if (s.notes.contains(.@"org.apache.spark.sql.parquet.row.metadata"))
            try parts.append(a, "Spark schema");
    }
    if (s.first_other) |other| try parts.append(
        a,
        try std.fmt.allocPrint(a, "file notes ({s})", .{other[0..@min(other.len, 32)]}),
    );
    if (parts.items.len == 0) return null;
    return try std.fmt.allocPrint(a, "The copy loses: {s}.", .{try std.mem.join(a, ", ", parts.items)});
}

pub fn retain(a: A, brief: A, meta: *const schema.FileMetaData) !?[]const u8 {
    const raw = meta.key_values orelse return null;
    const s = scan(raw) orelse return null;
    var notes = s.notes;
    if (s.drop_known or notes.count() == 0) return null;
    if (notes.get(.@"org.apache.spark.sql.parquet.row.metadata")) |sp| {
        if (!std.mem.startsWith(u8, sp.value, "{\"type\":\"struct\",\"fields\":[") or
            !try std.json.validate(brief, sp.value)) return null;
        if (notes.get(.@"org.apache.spark.version")) |v|
            if (v.value.len == 0 or !std.ascii.isDigit(v.value[0]) or !std.unicode.utf8ValidateSlice(v.value))
                return null;
    } else if (notes.contains(.@"org.apache.spark.version")) return null;
    const pandas = if (notes.get(.pandas)) |p| p.value else null;
    if (notes.get(.@"ARROW:schema")) |ar| {
        arrow(brief, ar.value, meta, pandas) catch |err| return if (err == error.OutOfMemory) err else null;
    } else if (pandas != null) return null;
    if (notes.count() == s.total) return try a.dupe(u8, raw);
    var w = thrift.Writer.init(a);
    try w.writeListBegin(.Struct, notes.count());
    var it = notes.iterator();
    while (it.next()) |entry| try w.writeBytes(entry.value.raw);
    return w.bytes();
}

fn string(r: *thrift.Reader, id: i16) ![]const u8 {
    const f = try r.readFieldBegin();
    if (f.id != id or f.type != .Binary) return error.InvalidNote;
    return r.readString();
}

fn arrow(a: A, value: []const u8, meta: *const schema.FileMetaData, pandas: ?[]const u8) !void {
    const decoder = std.base64.standard.Decoder;
    const len = try decoder.calcSizeForSlice(value);
    if (len < 32) return error.InvalidNote;
    const b = try a.alloc(u8, len);
    defer a.free(b);
    try decoder.decode(b, value);
    if (!std.mem.allEqual(u8, b[0..4], 0xff) or std.mem.readInt(u32, b[4..8], .little) != len - 8)
        return error.InvalidNote;
    const kind = try field(b, 8, 1);
    const root = try field(b, 8, 2);
    if (kind == 0 or b[kind] != 1 or root == 0) return error.InvalidNote;
    var left = meta.schema.items.len;
    const columns = try fields(b, try field(b, root, 1), &left, 0);
    if (columns != (meta.schema.items[0].num_children orelse 0)) return error.InvalidNote;
    const custom = try field(b, root, 2);
    if (custom == 0 and pandas == null) return;
    // Accept exactly the same pandas entry inside the Arrow schema and beside it.
    const note = pandas orelse return error.InvalidNote;
    const pair = try vector(b, custom, 4);
    if (pair.len != 1) return error.InvalidNote;
    for ([_][]const u8{ "pandas", note }, 0..) |expected, id| {
        const s = try vector(b, try field(b, pair.start, id), 1);
        if (!std.mem.eql(u8, expected, b[s.start..][0..s.len])) return error.InvalidNote;
    }
    const Column = struct { field_name: []const u8, pandas_type: []const u8, numpy_type: []const u8 };
    const Frame = struct { index_columns: []const std.json.Value, columns: []const Column };
    const parsed = try std.json.parseFromSlice(Frame, a, note, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const index = parsed.value.index_columns;
    if (parsed.value.columns.len != columns or index.len > columns) return error.InvalidNote;
    for (index, parsed.value.columns[columns - index.len ..]) |item, col| {
        if (item == .string and std.mem.eql(u8, item.string, col.field_name)) continue;
        if (item != .object or index.len != 1) return error.InvalidNote;
        const obj = item.object;
        const tag = obj.get("kind") orelse return error.InvalidNote;
        if (tag != .string or !std.mem.eql(u8, tag.string, "range") or
            (obj.get("name") orelse return error.InvalidNote) != .null or
            (obj.get("stop") orelse return error.InvalidNote) != .integer) return error.InvalidNote;
        const start = obj.get("start") orelse return error.InvalidNote;
        const step = obj.get("step") orelse return error.InvalidNote;
        if (start != .integer or start.integer != 0 or step != .integer or step.integer != 1) return error.InvalidNote;
    }
}

// Field.dictionary makes even a plain copy unsafe: merging row groups can overflow or reorder its codes.
// Bound visits as well as depth: several fields can point to the same children.
fn fields(b: []const u8, at: usize, left: *usize, depth: usize) !usize {
    if (at == 0) return 0;
    const v = try vector(b, at, 4);
    if (v.len > left.* or depth > schema.max_schema_depth) return error.InvalidNote;
    left.* -= v.len;
    for (0..v.len) |i| {
        const f = v.start + 4 * i;
        if (try field(b, f, 4) != 0) return error.InvalidNote;
        _ = try fields(b, try field(b, f, 5), left, depth + 1);
    }
    return v.len;
}

fn target(b: []const u8, at: usize) !usize {
    if (at == 0 or at > b.len - 4) return error.InvalidNote;
    const pos = at +| std.mem.readInt(u32, b[at..][0..4], .little);
    return if (pos > at and pos <= b.len - 4) pos else error.InvalidNote;
}

fn vector(b: []const u8, at: usize, width: usize) !struct { start: usize, len: usize } {
    const pos = try target(b, at);
    const n = std.mem.readInt(u32, b[pos..][0..4], .little);
    if (n > (b.len - pos - 4) / width) return error.InvalidNote;
    return .{ .start = pos + 4, .len = n };
}

// FlatBuffer vtables can lie on either side. Zero means absent. Only target() needs four bytes at a field.
fn field(b: []const u8, at: usize, id: usize) !usize {
    const table = try target(b, at);
    const back = std.mem.readInt(i32, b[table..][0..4], .little);
    const vt = std.math.cast(usize, @as(i64, @intCast(table)) - back) orelse return error.InvalidNote;
    if (vt > b.len - 4) return error.InvalidNote;
    const size = std.mem.readInt(u16, b[vt..][0..2], .little);
    if (size > b.len - vt or size < 4 or size % 2 != 0) return error.InvalidNote;
    const entry = 4 + id * 2;
    if (entry >= size) return 0;
    const off = std.mem.readInt(u16, b[vt + entry ..][0..2], .little);
    if (off == 0) return 0;
    return if (off < 4 or off >= b.len - table) error.InvalidNote else table + off;
}
