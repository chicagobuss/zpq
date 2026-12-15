//! One type per column across a query's files. Files of one table drift: a column is INTEGER in one and BIGINT in the
//! next. A query binds each column once, so `settle` picks the type before anything binds, and every later step reads
//! it from the schema it already reads.
const std = @import("std");
const schema = @import("../schema.zig");
const decimal = @import("decimal.zig");
const statistics = @import("statistics.zig");
const expr_ast = @import("../expr/ast.zig");
const expr_agg = @import("../expr/agg.zig");
const filter_ast = @import("../filter/ast.zig");
const Diag = @import("../diag.zig").Diag;

const Unit = std.meta.Tag(schema.TimeUnit);

/// What a column's values are, as far as two files can disagree on it.
const Kind = union(enum) {
    /// Bits as stored: 64 for INT64, else what the annotation says.
    int: struct { bits: u8, signed: bool },
    float,
    boolean,
    /// By scale: the digits after the point.
    decimal: i32,
    date,
    time: Unit,
    timestamp: Unit,
    bytes,
    /// An annotation zpq does not read, such as the null type of a column that holds nothing.
    unknown,

    fn of(e: *const schema.SchemaElement) Kind {
        const physical = e.type orelse return .unknown;
        if (decimal.kindFromSchema(e)) |k| return .{ .decimal = k.scale };
        if (schema.isFloat16(e.*)) return .float;
        switch (physical) {
            .BOOLEAN => return .boolean,
            .FLOAT, .DOUBLE => return .float,
            .INT96 => return .{ .timestamp = .NANOS },
            .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => return .bytes,
            .INT32, .INT64 => {},
        }
        const bits: u8 = if (physical == .INT64) 64 else 32;
        return switch (e.effectiveLogicalType() orelse return .{ .int = .{ .bits = bits, .signed = true } }) {
            .INTEGER => |i| .{ .int = .{ .bits = if (bits == 64) 64 else @intCast(i.bitWidth), .signed = i.isSigned } },
            .DATE => .date,
            .TIME => |t| .{ .time = t.unit },
            .TIMESTAMP => |t| .{ .timestamp = t.unit },
            else => .unknown,
        };
    }

    fn name(k: Kind, e: *const schema.SchemaElement) []const u8 {
        return switch (k) {
            .int => |i| switch (i.bits) {
                8 => if (i.signed) "TINYINT" else "UTINYINT",
                16 => if (i.signed) "SMALLINT" else "USMALLINT",
                32 => if (i.signed) "INTEGER" else "UINTEGER",
                else => if (i.signed) "BIGINT" else "UBIGINT",
            },
            .float => if (e.type == .DOUBLE) "DOUBLE" else if (e.type == .FLOAT) "FLOAT" else "FLOAT16",
            .boolean => "BOOLEAN",
            .decimal => "DECIMAL",
            .date => "DATE",
            .time => |u| switch (u) {
                .MILLIS => "TIME (milliseconds)",
                .MICROS => "TIME (microseconds)",
                .NANOS => "TIME (nanoseconds)",
            },
            .timestamp => |u| switch (u) {
                .MILLIS => "TIMESTAMP (milliseconds)",
                .MICROS => "TIMESTAMP (microseconds)",
                .NANOS => "TIMESTAMP (nanoseconds)",
            },
            .bytes => if (e.effectiveLogicalType() == null) "BLOB" else "VARCHAR",
            .unknown => "an unknown type",
        };
    }
};

/// `metas` with every column whose files store unlike numbers declared at the one type that holds every value of them
/// all. Integers: the wider where the signs agree, else BIGINT; UBIGINT joins signed ones only when its files'
/// statistics show that every value fits. Integers and floats: DOUBLE. DECIMALs, with integers or
/// without: the DECIMAL of enough digits on both sides of the point, up to 38 in all. A column that has no such
/// type stays as it is, for `refuse`. Returns `metas` itself when the files agree; settling twice changes nothing.
pub fn settle(arena: std.mem.Allocator, metas: []const schema.FileMetaData) ![]const schema.FileMetaData {
    if (agree(metas)) return metas;
    const out = try arena.dupe(schema.FileMetaData, metas);
    var it: schema.LeafIterator = .init(metas[0].schema.items);
    while (it.next()) |leaf| {
        const at = it.pos - 1;
        const to = settled(metas, leaf.index, at) orelse continue;
        for (out, metas) |*m, *from| {
            const e = &from.schema.items[at];
            if (same(e, &to)) continue;
            if (m.schema.items.ptr == from.schema.items.ptr) {
                if (m.stored == null) m.stored = from.schema.items;
                m.schema = .fromOwnedSlice(try arena.dupe(schema.SchemaElement, from.schema.items));
                m.schema_bytes = &.{};
            }
            const s = &m.schema.items[at];
            s.type = to.type;
            s.type_length = to.type_length;
            s.scale = to.scale;
            s.precision = to.precision;
            s.converted_type = to.converted_type;
            s.logical_type = to.logical_type;
            s.logical_type_raw = to.logical_type_raw;
        }
    }
    return out;
}

/// Whether nothing needs settling. Also when the shapes differ, which the scan refuses.
fn agree(metas: []const schema.FileMetaData) bool {
    if (metas.len < 2) return true;
    const first = metas[0].schema.items;
    for (metas[1..]) |*m| if (m.schema.items.len != first.len) return true;
    for (metas[1..]) |*m| {
        if (m.sameSchemaBytes(&metas[0])) continue;
        for (first, m.schema.items) |*a, *b| if (!same(a, b)) return false;
    }
    return true;
}

fn same(a: *const schema.SchemaElement, b: *const schema.SchemaElement) bool {
    if (a.type != b.type or !a.sameAnnotation(b)) return false;
    const x = decimal.kindFromSchema(a) orelse return true;
    const y = decimal.kindFromSchema(b) orelse return true;
    return x.scale == y.scale and x.precision == y.precision and a.type_length == b.type_length;
}

fn settled(metas: []const schema.FileMetaData, leaf: usize, at: usize) ?schema.SchemaElement {
    var widest: [2]?struct { bits: u8, elem: schema.SchemaElement } = .{ null, null };
    var float: ?schema.SchemaElement = null;
    var dec: ?Digits = null;
    for (metas) |*m| {
        const e = &m.schema.items[at];
        switch (Kind.of(e)) {
            .int => |i| {
                const w = &widest[@intFromBool(i.signed)];
                if (w.* == null or i.bits > w.*.?.bits) w.* = .{ .bits = i.bits, .elem = e.* };
            },
            .float => if (float == null or e.type == .DOUBLE) {
                float = e.*;
            },
            .decimal => {
                const k = decimal.kindFromSchema(e).?;
                if (k.scale < 0 or k.precision < k.scale) return null;
                if (dec) |*d| d.add(e, k) else dec = .of(e, k);
            },
            .unknown => if (e.type != .INT32 and e.type != .INT64) return null,
            else => return null,
        }
    }
    const bits = @max(if (widest[0]) |w| w.bits else 0, if (widest[1]) |w| w.bits else 0);
    if (dec) |*d| {
        if (float != null) return null;
        for (widest, [_]bool{ false, true }) |w, signed| if (w) |x| d.integer(x.bits, signed);
        return d.element();
    }
    if (float) |f| {
        // A 64-bit value that a DOUBLE would round is an error as it decodes. Beside FLOAT alone DuckDB reads an
        // INTEGER as FLOAT, which rounds it.
        if (f.type != .DOUBLE and bits > 16) return null;
        return bare(f, .DOUBLE);
    }
    const unsigned = widest[0] orelse return (widest[1] orelse return null).elem;
    if (widest[1] == null) {
        // Expressions read every integer type but UBIGINT, so a query bound to a narrower first file keeps its
        // arithmetic when the values fit BIGINT.
        const first = Kind.of(&metas[0].schema.items[at]);
        if (unsigned.bits < 64 or first != .int or first.int.bits == 64) return unsigned.elem;
        for (metas) |*m| if (bigintFit(m, leaf, at) != .fits) return unsigned.elem;
        return bare(unsigned.elem, .INT64);
    }
    if (unsigned.bits == 64) for (metas) |*m| if (bigintFit(m, leaf, at) != .fits) return null;
    return bare(unsigned.elem, .INT64);
}

/// The DECIMAL that holds a column's DECIMALs and integers.
const Digits = struct {
    /// One file's element, kept where every file stores the same one.
    elem: schema.SchemaElement,
    alike: bool = true,
    /// Whether INT64 holds every file's values once they have its scale: none stores them in bytes.
    ints: bool,
    /// Most digits before the point, and after it.
    whole: i32,
    scale: i32,

    fn of(e: *const schema.SchemaElement, k: decimal.Kind) Digits {
        return .{
            .elem = e.*,
            .ints = k.physical == .INT32 or k.physical == .INT64,
            .whole = k.precision - k.scale,
            .scale = k.scale,
        };
    }

    fn add(d: *Digits, e: *const schema.SchemaElement, k: decimal.Kind) void {
        const other = of(e, k);
        d.alike = d.alike and e.type == d.elem.type and e.type_length == d.elem.type_length and k.scale == d.scale;
        d.ints = d.ints and other.ints;
        d.whole = @max(d.whole, other.whole);
        d.scale = @max(d.scale, other.scale);
    }

    /// As DuckDB counts an integer type's digits.
    fn integer(d: *Digits, bits: u8, signed: bool) void {
        d.alike = false;
        d.whole = @max(d.whole, @as(i32, switch (bits) {
            8 => 3,
            16 => 5,
            32 => 10,
            else => if (signed) 19 else 20,
        }));
    }

    fn element(d: *const Digits) ?schema.SchemaElement {
        const precision = d.whole + d.scale;
        if (precision > 38) return null;
        var out = d.elem;
        out.precision = precision;
        out.scale = d.scale;
        out.converted_type = .DECIMAL;
        out.logical_type = .{ .DECIMAL = .{ .precision = precision, .scale = d.scale } };
        out.logical_type_raw = &.{};
        if (!d.alike) {
            out.type = if (d.ints and precision <= 18) .INT64 else .FIXED_LEN_BYTE_ARRAY;
            out.type_length = if (out.type == .INT64) null else 16;
        }
        return out;
    }
};

fn bare(e: schema.SchemaElement, physical: schema.Type) schema.SchemaElement {
    var out = e;
    out.type = physical;
    out.type_length = null;
    out.converted_type = null;
    out.logical_type = null;
    out.logical_type_raw = &.{};
    return out;
}

const Fit = enum { fits, over, unproven };

/// Whether a file's UBIGINT chunks hold no value over the BIGINT maximum. Only bounds in the type's own order can show
/// it: `chunkStats` never reads the deprecated `min`/`max` of an unsigned column.
fn bigintFit(m: *const schema.FileMetaData, leaf: usize, at: usize) Fit {
    if (!schema.isUnsignedInt64(m.schema.items[at])) return .fits;
    for (m.row_groups.items) |*rg| {
        if (leaf >= rg.columns.items.len) return .unproven;
        const cm = rg.columns.items[leaf].meta_data orelse return .unproven;
        const st = statistics.chunkStats(rg, leaf, m, .corroborated);
        if (cm.num_values == 0 or st.null_count == cm.num_values) continue;
        const max = (st.bounds orelse return .unproven).max;
        if (max.len != 8) return .unproven;
        if (std.mem.readInt(u64, max[0..8], .little) > std.math.maxInt(i64)) return .over;
    }
    return .fits;
}

/// The leaves a query reads, and those whose values it reads: count(x) and IS [NOT] NULL need no value.
pub const Reads = struct {
    any: []bool,
    values: []bool,

    pub fn init(
        arena: std.mem.Allocator,
        leaves: usize,
        calls: []const expr_agg.AggCall,
        keys: ?[]const expr_ast.Expr,
        filter: ?filter_ast.Filter,
    ) !Reads {
        const r: Reads = .{ .any = try arena.alloc(bool, leaves), .values = try arena.alloc(bool, leaves) };
        @memset(r.any, false);
        @memset(r.values, false);
        for (calls) |call| {
            if (call.arg) |e| if (call.func == .count and e == .col_ref) {
                e.collectColumns(r.any);
            } else r.expr(e);
            if (call.arg2) |e| r.expr(e);
            if (call.where) |f| r.predicate(f);
        }
        if (keys) |ks| for (ks) |k| r.expr(k);
        if (filter) |f| r.predicate(f);
        return r;
    }

    fn expr(r: Reads, e: expr_ast.Expr) void {
        e.collectColumns(r.any);
        switch (e) {
            .literal => {},
            .col_ref => e.collectColumns(r.values),
            .binop => |b| {
                r.expr(b.left.*);
                r.expr(b.right.*);
            },
            .call => |c| for (c.args) |arg| r.expr(arg.*),
            .case_ => |c| {
                for (c.whens) |w| {
                    r.predicate(w.cond);
                    if (w.then) |t| r.expr(t.*);
                }
                if (c.else_) |x| r.expr(x.*);
            },
        }
    }

    fn predicate(r: Reads, f: filter_ast.Filter) void {
        filter_ast.markColumns(f, r.any);
        switch (f) {
            .null_check => {},
            .and_filter, .or_filter => |c| for (c.children) |child| r.predicate(child),
            .expr => |e| {
                r.expr(e.left.*);
                r.expr(e.right.*);
            },
            else => filter_ast.markColumns(f, r.values),
        }
    }
};

/// Whether some file stores a column the query reads as another type than it was settled at, so that its chunks convert
/// as they decode (`FileMetaData.widened`).
pub fn widens(metas: []const schema.FileMetaData, reads: Reads) bool {
    for (metas) |*m| {
        const stored = m.stored orelse continue;
        var it: schema.LeafIterator = .init(m.schema.items);
        while (it.next()) |leaf| {
            if (leaf.index >= reads.any.len or it.pos > stored.len) break;
            if (reads.any[leaf.index] and stored[it.pos - 1].converts(leaf.element)) return true;
        }
    }
    return false;
}

/// `metas` with every column whose values the query does not read as its files store it: count(x) and IS [NOT] NULL
/// need no conversion, and answer over a value that has none (`error.IntegerNotDouble`).
pub fn unconverted(
    arena: std.mem.Allocator,
    metas: []const schema.FileMetaData,
    reads: Reads,
) ![]const schema.FileMetaData {
    const out = try arena.dupe(schema.FileMetaData, metas);
    for (out, metas) |*m, *from| {
        const stored = from.stored orelse continue;
        var it: schema.LeafIterator = .init(from.schema.items);
        while (it.next()) |leaf| {
            if (leaf.index >= reads.any.len or it.pos > stored.len) break;
            if (!reads.any[leaf.index] or reads.values[leaf.index]) continue;
            if (!stored[it.pos - 1].converts(leaf.element)) continue;
            if (m.schema.items.ptr == from.schema.items.ptr)
                m.schema = .fromOwnedSlice(try arena.dupe(schema.SchemaElement, from.schema.items));
            m.schema.items[it.pos - 1] = stored[it.pos - 1];
        }
    }
    return out;
}

/// What fan-out partials of a column can merge with, as a byte to compare. Workers open files of their own and answer
/// in text: whole numbers merge exactly whatever the width, where any other type prints its values its own way.
fn mergeClass(e: *const schema.SchemaElement) u8 {
    const k = Kind.of(e);
    return switch (k) {
        .float => if (e.type == .FLOAT) 'f' else 'd',
        .time => |u| 'h' + @as(u8, @backingInt(u)),
        .timestamp => |u| 't' + @as(u8, @backingInt(u)),
        .int, .unknown => 0, // an unknown type's column holds nothing to merge
        .boolean, .decimal, .date, .bytes => @as(u8, @backingInt(std.meta.activeTag(k))),
    };
}

/// `base` with the types of the columns whose values the partials hold (`reads`, of the calls and keys alone), so that
/// workers whose partials would merge two types as one answer different fingerprints.
pub fn fingerprint(base: [16]u8, meta: *const schema.FileMetaData, reads: Reads) [16]u8 {
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    h.update(&base);
    var it: schema.LeafIterator = .init(meta.schema.items);
    while (it.next()) |leaf| if (leaf.index < reads.values.len and reads.values[leaf.index]) {
        h.update(&.{mergeClass(leaf.element)});
        if (decimal.kindFromSchema(leaf.element)) |k| h.update(std.mem.asBytes(&std.mem.nativeToLittle(i32, k.scale)));
    };
    return h.finalResult()[0..16].*;
}

/// Refuses a query that reads the values of a column two files store as types it cannot read as one: one file's values
/// would be taken for another type's. For `.fanout`, `metas` are as the files declare them: a worker settles its own.
pub fn refuse(
    metas: []const schema.FileMetaData,
    reads: Reads,
    names: anytype,
    diag: ?*Diag,
    comptime over: enum { one_query, fanout },
) error{SchemaMismatch}!void {
    if (agree(metas)) return;
    var it: schema.LeafIterator = .init(metas[0].schema.items);
    while (it.next()) |leaf| {
        if (leaf.index >= reads.values.len or !reads.values[leaf.index]) continue;
        const at = it.pos - 1;
        var known: ?usize = null;
        for (metas, 0..) |*m, file| {
            const e = &m.schema.items[at];
            const k = Kind.of(e);
            if (k == .unknown) continue;
            const first = known orelse {
                known = file;
                continue;
            };
            const e0 = &metas[first].schema.items[at];
            const k0 = Kind.of(e0);
            // Types that differ still were not settled; of two integers, one is a UBIGINT that may not fit.
            const alike = if (k == .decimal and k0 == .decimal)
                k.decimal == k0.decimal
            else if (over == .fanout) mergeClass(e) == mergeClass(e0) else switch (k) {
                .int, .time, .timestamp => std.meta.eql(k, k0),
                else => std.meta.activeTag(k) == std.meta.activeTag(k0),
            };
            if (alike) continue;
            const why: @FieldType(@FieldType(@import("../diag.zig").Detail, "column_types"), "why") = why: {
                if (over == .fanout and settled(metas, leaf.index, at) != null) break :why .fanout;
                if (k == .time and k0 == .time) break :why .time_units;
                if (decimals(metas, at)) break :why .too_many_digits;
                if (k != .int or k0 != .int) break :why .types;
                for (metas) |*u| switch (bigintFit(u, leaf.index, at)) {
                    .fits => {},
                    .over => break :why .over_bigint,
                    .unproven => break :why .no_statistics,
                };
                break :why .types;
            };
            Diag.setInput(diag, names[file].name, null);
            Diag.set(diag, leaf.element.name, .{ .column_types = .{
                .first_input = names[first].name,
                .first_type = k0.name(e0),
                .other_type = k.name(e),
                .why = why,
            } });
            return error.SchemaMismatch;
        }
    }
}

/// Whether the column's files store DECIMALs, with or without integers, which only too many digits keep apart.
fn decimals(metas: []const schema.FileMetaData, at: usize) bool {
    var any = false;
    for (metas) |*m| switch (Kind.of(&m.schema.items[at])) {
        .decimal => any = true,
        .int, .unknown => {},
        else => return false,
    };
    return any;
}

const testing = std.testing;

const Col = struct {
    physical: schema.Type,
    logical: ?schema.LogicalType = null,
    stats: ?schema.Statistics = null,

    const signed16: Col = .{ .physical = .INT32, .logical = .{ .INTEGER = .{ .bitWidth = 16, .isSigned = true } } };
    const int32: Col = .{ .physical = .INT32 };
    const int64: Col = .{ .physical = .INT64 };
    const uint32: Col = .{ .physical = .INT32, .logical = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } } };
    const millis: Col = .{ .physical = .INT64, .logical = .{ .TIMESTAMP = .{
        .isAdjustedToUTC = false,
        .unit = .{ .MILLIS = .{} },
    } } };
    const micros: Col = .{ .physical = .INT64, .logical = .{ .TIMESTAMP = .{
        .isAdjustedToUTC = false,
        .unit = .{ .MICROS = .{} },
    } } };

    fn uint64(stats: ?schema.Statistics) Col {
        return .{
            .physical = .INT64,
            .logical = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } },
            .stats = stats,
        };
    }

    /// A footer of one column `h` and one row group of 10 rows.
    fn meta(c: Col, a: std.mem.Allocator) !schema.FileMetaData {
        const base: schema.SchemaElement = .{
            .type = null,
            .type_length = null,
            .repetition_type = null,
            .name = "schema",
            .num_children = 1,
            .scale = null,
            .precision = null,
            .field_id = null,
        };
        var leaf = base;
        leaf.type = c.physical;
        leaf.repetition_type = .OPTIONAL;
        leaf.name = "h";
        leaf.num_children = null;
        leaf.logical_type = c.logical;
        var m: schema.FileMetaData = .{
            .version = 2,
            .schema = .empty,
            .num_rows = 10,
            .created_by = null,
            .row_groups = .empty,
        };
        try m.schema.appendSlice(a, &.{ base, leaf });
        var path: std.ArrayList([]const u8) = .empty;
        try path.append(a, "h");
        var columns: std.ArrayList(schema.ColumnChunk) = .empty;
        try columns.append(a, .{ .file_path = null, .file_offset = 0, .meta_data = .{
            .type = c.physical,
            .encodings = .empty,
            .path_in_schema = path,
            .codec = .UNCOMPRESSED,
            .num_values = 10,
            .total_uncompressed_size = 80,
            .total_compressed_size = 80,
            .data_page_offset = 4,
            .index_page_offset = null,
            .dictionary_page_offset = null,
            .statistics = c.stats,
        } });
        try m.row_groups.append(a, .{ .columns = columns, .total_byte_size = 80, .num_rows = 10 });
        return m;
    }
};

const Name = struct { name: []const u8 };
const two_names = [_]Name{ .{ .name = "a.parquet" }, .{ .name = "b.parquet" } };

fn readsValue(a: std.mem.Allocator, yes: bool) !Reads {
    const r: Reads = .{ .any = try a.alloc(bool, 1), .values = try a.alloc(bool, 1) };
    r.any[0] = true;
    r.values[0] = yes;
    return r;
}

test "column types: integers and floats settle at the type that holds both, in either file order" {
    var state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const cases = [_]struct { x: Col, y: Col, to: []const u8, widens: bool }{
        .{ .x = .int32, .y = .int64, .to = "BIGINT", .widens = true },
        .{ .x = .uint32, .y = .int64, .to = "BIGINT", .widens = true },
        .{ .x = .uint32, .y = .int32, .to = "BIGINT", .widens = true },
        .{ .x = .signed16, .y = .int32, .to = "INTEGER", .widens = false },
        .{ .x = .uint32, .y = .uint64(null), .to = "UBIGINT", .widens = true },
        .{ .x = .{ .physical = .FLOAT }, .y = .{ .physical = .DOUBLE }, .to = "DOUBLE", .widens = true },
    };
    for (cases) |c| for ([_][2]Col{ .{ c.x, c.y }, .{ c.y, c.x } }) |order| {
        const metas = [_]schema.FileMetaData{ try order[0].meta(a), try order[1].meta(a) };
        const out = try settle(a, &metas);
        for (out) |*m| {
            const e = &m.schema.items[1];
            try testing.expectEqualStrings(c.to, Kind.of(e).name(e));
        }
        const reads = try readsValue(a, true);
        try testing.expectEqual(c.widens, widens(out, reads));
        try refuse(out, reads, &two_names, null, .one_query);
        // The caller's footers are untouched, and a second settling changes nothing.
        try testing.expectEqual(order[0].physical, metas[0].schema.items[1].type.?);
        try testing.expectEqual(out.ptr, (try settle(a, out)).ptr);
    };
}

test "column types: UBIGINT joins signed integers only where its statistics show that every value fits" {
    var state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const zero: [8]u8 = @splat(0);
    const top = std.mem.toBytes(std.mem.nativeToLittle(u64, std.math.maxInt(i64)));
    const past = std.mem.toBytes(std.mem.nativeToLittle(u64, @as(u64, std.math.maxInt(i64)) + 1));
    const Why = @FieldType(@FieldType(@import("../diag.zig").Detail, "column_types"), "why");
    const cases = [_]struct { stats: ?schema.Statistics, why: ?Why }{
        .{ .stats = .{ .min_value = &zero, .max_value = &top, .null_count = 0 }, .why = null },
        .{ .stats = .{ .min_value = &zero, .max_value = &past, .null_count = 0 }, .why = .over_bigint },
        .{ .stats = .{ .null_count = 10 }, .why = null }, // nothing but NULLs
        .{ .stats = null, .why = .no_statistics },
        // The deprecated pair was written in signed order, which says nothing of an unsigned column.
        .{ .stats = .{ .min = &zero, .max = &top, .null_count = 0 }, .why = .no_statistics },
    };
    for (cases) |c| for ([_]Col{ .int32, .int64 }) |signed| for ([_]bool{ true, false }) |first| {
        const u: Col = .uint64(c.stats);
        const order: [2]Col = if (first) .{ u, signed } else .{ signed, u };
        const metas = [_]schema.FileMetaData{ try order[0].meta(a), try order[1].meta(a) };
        const out = try settle(a, &metas);
        var diag: Diag = .{};
        const got = refuse(out, try readsValue(a, true), &two_names, &diag, .one_query);
        if (c.why) |why| {
            try testing.expectError(error.SchemaMismatch, got);
            try testing.expectEqual(why, diag.detail.column_types.why);
            // A query that needs no value of it still answers.
            try refuse(out, try readsValue(a, false), &two_names, null, .one_query);
        } else {
            try got;
            for (out) |*m| try testing.expect(Kind.of(&m.schema.items[1]).int.signed);
        }
    };
}

test "column types: an unsigned column that starts narrower keeps its arithmetic while UBIGINT values fit BIGINT" {
    var state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const zero: [8]u8 = @splat(0);
    const top = std.mem.toBytes(std.mem.nativeToLittle(u64, std.math.maxInt(i64)));
    const past = std.mem.toBytes(std.mem.nativeToLittle(u64, @as(u64, std.math.maxInt(i64)) + 1));
    const fits: Col = .uint64(.{ .min_value = &zero, .max_value = &top, .null_count = 0 });
    const over: Col = .uint64(.{ .min_value = &zero, .max_value = &past, .null_count = 0 });
    for ([_]struct { x: Col, y: Col, to: []const u8 }{
        .{ .x = .uint32, .y = fits, .to = "BIGINT" },
        .{ .x = fits, .y = .uint32, .to = "UBIGINT" },
        .{ .x = .uint32, .y = over, .to = "UBIGINT" },
        .{ .x = over, .y = .uint32, .to = "UBIGINT" },
    }) |c| {
        const metas = [_]schema.FileMetaData{ try c.x.meta(a), try c.y.meta(a) };
        const out = try settle(a, &metas);
        for (out) |*m| try testing.expectEqualStrings(c.to, Kind.of(&m.schema.items[1]).name(&m.schema.items[1]));
        try refuse(out, try readsValue(a, true), &two_names, null, .one_query);
    }
}

test "column types: unlike types are refused by name, and fan-out partials differ where their text would" {
    var state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const metas = [_]schema.FileMetaData{ try Col.meta(.millis, a), try Col.meta(.micros, a) };
    var diag: Diag = .{};
    const reads = try readsValue(a, true);
    try testing.expectError(error.SchemaMismatch, refuse(try settle(a, &metas), reads, &two_names, &diag, .one_query));
    try testing.expectEqualStrings("h", diag.column.get());
    try testing.expectEqualStrings("b.parquet", diag.input.?);
    const d = diag.detail.column_types;
    try testing.expectEqualStrings("a.parquet", d.first_input);
    try testing.expectEqualStrings("TIMESTAMP (milliseconds)", d.first_type);
    try testing.expectEqualStrings("TIMESTAMP (microseconds)", d.other_type);

    const base: [16]u8 = @splat(7);
    const of = struct {
        fn of(arena: std.mem.Allocator, b: [16]u8, c: Col, r: Reads) ![16]u8 {
            const m = try c.meta(arena);
            return fingerprint(b, &m, r);
        }
    }.of;
    const whole = try of(a, base, .int32, reads);
    try testing.expectEqual(whole, try of(a, base, .int64, reads));
    try testing.expectEqual(whole, try of(a, base, .uint64(null), reads));
    const apart = [_]Col{
        .millis,
        .micros,
        .{ .physical = .FLOAT },
        .{ .physical = .DOUBLE },
        .{ .physical = .BYTE_ARRAY },
    };
    for (apart, 0..) |x, i| {
        try testing.expect(!std.meta.eql(whole, try of(a, base, x, reads)));
        for (apart, 0..) |y, j|
            try testing.expectEqual(i == j, std.meta.eql(try of(a, base, x, reads), try of(a, base, y, reads)));
    }
    const none = try readsValue(a, false);
    try testing.expectEqual(try of(a, base, .millis, none), try of(a, base, .micros, none));
    const floats = [_]schema.FileMetaData{
        try Col.meta(.{ .physical = .FLOAT }, a),
        try Col.meta(.{ .physical = .DOUBLE }, a),
    };
    try testing.expectError(error.SchemaMismatch, refuse(&floats, reads, &two_names, &diag, .fanout));
    const ints = [_]schema.FileMetaData{ try Col.meta(.uint32, a), try Col.meta(.int64, a) };
    try refuse(&ints, reads, &two_names, null, .fanout);
}

test "column types: a DECIMAL holds the digits of every file's DECIMALs and integers, up to 38" {
    var state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const dec = struct {
        fn dec(physical: schema.Type, precision: i32, scale: i32) Col {
            return .{ .physical = physical, .logical = .{ .DECIMAL = .{ .precision = precision, .scale = scale } } };
        }
    }.dec;
    const bytes: schema.Type = .FIXED_LEN_BYTE_ARRAY;
    const cases = [_]struct { x: Col, y: Col, to: ?struct { schema.Type, i32, i32 } }{
        .{ .x = dec(.INT32, 4, 2), .y = dec(.INT32, 9, 2), .to = .{ .INT32, 9, 2 } },
        .{ .x = dec(.INT32, 9, 2), .y = dec(.INT64, 18, 2), .to = .{ .INT64, 18, 2 } },
        .{ .x = dec(.INT32, 9, 2), .y = dec(.INT32, 9, 3), .to = .{ .INT64, 10, 3 } },
        .{ .x = dec(.INT64, 18, 2), .y = dec(bytes, 18, 2), .to = .{ bytes, 18, 2 } },
        .{ .x = dec(.INT64, 18, 2), .y = dec(.INT32, 9, 3), .to = .{ bytes, 19, 3 } },
        .{ .x = dec(.INT32, 4, 2), .y = .signed16, .to = .{ .INT64, 7, 2 } },
        .{ .x = dec(.INT32, 9, 2), .y = .uint32, .to = .{ .INT64, 12, 2 } },
        .{ .x = dec(.INT32, 9, 2), .y = .int64, .to = .{ bytes, 21, 2 } },
        .{ .x = dec(.INT32, 9, 2), .y = .uint64(null), .to = .{ bytes, 22, 2 } },
        .{ .x = dec(bytes, 38, 2), .y = dec(bytes, 38, 3), .to = null },
        .{ .x = dec(.INT32, 9, 2), .y = .{ .physical = .DOUBLE }, .to = null },
        .{ .x = .{ .physical = .DOUBLE }, .y = .int64, .to = .{ .DOUBLE, 0, 0 } },
        .{ .x = .{ .physical = .FLOAT }, .y = .signed16, .to = .{ .DOUBLE, 0, 0 } },
        .{ .x = .{ .physical = .FLOAT }, .y = .int32, .to = null },
        .{ .x = .{ .physical = .BOOLEAN }, .y = .int64, .to = null },
    };
    const reads = try readsValue(a, true);
    for (cases) |c| for ([_][2]Col{ .{ c.x, c.y }, .{ c.y, c.x } }) |order| {
        const metas = [_]schema.FileMetaData{ try order[0].meta(a), try order[1].meta(a) };
        const out = try settle(a, &metas);
        const to = c.to orelse {
            try testing.expectError(error.SchemaMismatch, refuse(out, reads, &two_names, null, .one_query));
            // count(*), count(h) and IS NULL read no value.
            try refuse(out, try readsValue(a, false), &two_names, null, .one_query);
            continue;
        };
        try refuse(out, reads, &two_names, null, .one_query);
        for (out) |*m| {
            const e = &m.schema.items[1];
            try testing.expectEqual(to[0], e.type.?);
            const k = decimal.kindFromSchema(e) orelse continue;
            try testing.expectEqual([2]i32{ to[1], to[2] }, .{ k.precision, k.scale });
        }
        try testing.expectEqual(out.ptr, (try settle(a, out)).ptr);
    };
}
