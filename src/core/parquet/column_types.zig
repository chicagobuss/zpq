//! One type per column across a query's files. Files of one table drift: a column is INTEGER in one and BIGINT in the
//! next. A query binds each column once, so `settle` picks the type before anything binds, and every later step reads
//! it from the schema it already reads.
const std = @import("std");
const schema = @import("../schema.zig");
const decimal = @import("decimal.zig");
const metadata = @import("metadata.zig");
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
    time: Clock,
    timestamp: Clock,
    /// The old timestamps, whose range no INT64 of nanoseconds holds.
    int96,
    bytes: enum { text, blob, uuid, interval },
    /// An annotation zpq does not read, or the null type of a column that holds nothing.
    unknown,

    const Clock = struct {
        unit: Unit,
        /// Null where only the old annotation says: writers gave it to local times too.
        utc: ?bool,

        fn of(e: *const schema.SchemaElement, t: anytype) Clock {
            return .{ .unit = t.unit, .utc = if (e.logical_type == null) null else t.isAdjustedToUTC };
        }

        fn alike(a: Clock, b: Clock) bool {
            return a.unit == b.unit and (a.utc orelse b.utc) == (b.utc orelse a.utc);
        }
    };

    fn of(e: *const schema.SchemaElement) Kind {
        const physical = e.type orelse return .unknown;
        if (e.isNullType()) return .unknown;
        if (decimal.kindFromSchema(e)) |k| return .{ .decimal = k.scale };
        if (schema.isFloat16(e.*)) return .float;
        switch (physical) {
            .BOOLEAN => return .boolean,
            .FLOAT, .DOUBLE => return .float,
            .INT96 => return .int96,
            .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => return .{
                .bytes = if (e.converted_type == .INTERVAL) .interval else switch (e.effectiveLogicalType() orelse
                    return .{ .bytes = .blob }) {
                    .STRING, .ENUM, .JSON => .text,
                    .UUID => .uuid,
                    else => .blob,
                },
            },
            .INT32, .INT64 => {},
        }
        const bits: u8 = if (physical == .INT64) 64 else 32;
        return switch (e.effectiveLogicalType() orelse return .{ .int = .{ .bits = bits, .signed = true } }) {
            .INTEGER => |i| .{ .int = .{ .bits = if (bits == 64) 64 else @intCast(i.bitWidth), .signed = i.isSigned } },
            .DATE => .date,
            .TIME => |t| .{ .time = .of(e, t) },
            .TIMESTAMP => |t| .{ .timestamp = .of(e, t) },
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
            .time => |t| switch (t.unit) {
                .MILLIS => if (t.utc orelse true) "TIME (milliseconds, UTC)" else "TIME (milliseconds)",
                .MICROS => if (t.utc orelse true) "TIME (microseconds, UTC)" else "TIME (microseconds)",
                .NANOS => if (t.utc orelse true) "TIME (nanoseconds, UTC)" else "TIME (nanoseconds)",
            },
            .timestamp => |t| switch (t.unit) {
                .MILLIS => if (t.utc orelse true) "TIMESTAMP (milliseconds, UTC)" else "TIMESTAMP (milliseconds)",
                .MICROS => if (t.utc orelse true) "TIMESTAMP (microseconds, UTC)" else "TIMESTAMP (microseconds)",
                .NANOS => if (t.utc orelse true) "TIMESTAMP (nanoseconds, UTC)" else "TIMESTAMP (nanoseconds)",
            },
            .int96 => "INT96 TIMESTAMP",
            .bytes => |b| switch (b) {
                .text => "VARCHAR",
                .blob => "BLOB",
                .uuid => "UUID",
                .interval => "INTERVAL",
            },
            .unknown => "an unknown type",
        };
    }
};

/// `metas` with every column whose files store unlike numbers declared at the one type that holds every value of them
/// all. Integers: the wider where the signs agree, else BIGINT; unless the footers show that every UBIGINT value
/// fits, each is checked as it decodes. Integers and floats: DOUBLE. DECIMALs, with integers or without: the DECIMAL
/// of enough digits on both sides of the point, up to 38 in all. A column that has no such type stays as it is, for
/// `refuse`. A field some file may leave empty is OPTIONAL in them all (`settleLevels`). Returns `metas` itself when
/// the files agree; settling twice changes nothing.
pub fn settle(arena: std.mem.Allocator, metas: []const schema.FileMetaData) ![]const schema.FileMetaData {
    return settleAs(arena, metas, &.{});
}

/// What a column, by leaf, settled at over every file of a query, for a process that reads only some of them.
pub const Settled = struct { column: usize, element: schema.SchemaElement };

/// `settle` over some of a query's files, with the types that all of them settled at.
pub fn settleAs(
    arena: std.mem.Allocator,
    metas: []const schema.FileMetaData,
    types: []const Settled,
) ![]const schema.FileMetaData {
    return settleLevels(arena, try settleTypes(arena, metas, types));
}

/// What `metas`, `declared` once settled, say of the columns whose values the query reads and some file declares
/// otherwise.
pub fn changed(
    arena: std.mem.Allocator,
    declared: []const schema.FileMetaData,
    metas: []const schema.FileMetaData,
    reads: Reads,
) ![]const Settled {
    var out: std.ArrayList(Settled) = .empty;
    if (agree(declared)) return out.items;
    var it: schema.LeafIterator = .init(metas[0].schema.items);
    while (it.next()) |leaf| {
        if (leaf.index >= reads.values.len or !reads.values[leaf.index]) continue;
        for (declared) |*m| {
            if (sameType(&m.schema.items[it.pos - 1], leaf.element)) continue;
            try out.append(arena, .{ .column = leaf.index, .element = leaf.element.* });
            break;
        }
    }
    return out.items;
}

/// What `metas` have to settle at if they are only some of a query's files, and all of them settled at the schema of `to`:
/// its types, where one of these stores another. A column that can't be read as that stays, for `refuse`.
pub fn towards(arena: std.mem.Allocator, metas: []const schema.FileMetaData, to: *const schema.FileMetaData) ![]const Settled {
    var out: std.ArrayList(Settled) = .empty;
    for (metas) |*m| if (m.schema.items.len != to.schema.items.len) return out.items;
    var it: schema.LeafIterator = .init(to.schema.items);
    while (it.next()) |leaf| {
        const at = it.pos - 1;
        for (metas) |*m| {
            if (!sameType(&m.schema.items[at], leaf.element)) break;
        } else continue;
        const one: Settled = .{ .column = leaf.index, .element = leaf.element.* };
        _ = given(arena, metas, &.{one}, leaf.index, at) catch |err| if (err == error.SchemaMismatch) continue else return err;
        try out.append(arena, one);
    }
    return out.items;
}

/// The type `types` give a leaf, which must be one that each file's own settles at beside it: another process sent it.
fn given(
    arena: std.mem.Allocator,
    metas: []const schema.FileMetaData,
    types: []const Settled,
    leaf: usize,
    at: usize,
) !?schema.SchemaElement {
    const to = for (types) |t| {
        if (t.column == leaf) break t.element;
    } else return null;
    // A file without rows that stores the column so.
    var other = metas[0];
    other.row_groups = .empty;
    other.schema = .fromOwnedSlice(try arena.dupe(schema.SchemaElement, metas[0].schema.items));
    retype(&other.schema.items[at], &to);
    const k = Kind.of(&to);
    for (metas) |*m| {
        const own = Kind.of(&m.schema.items[at]);
        // Alone with it, a narrower unsigned type would settle at BIGINT.
        if (k == .int and own == .int and !k.int.signed and !own.int.signed and own.int.bits <= k.int.bits) continue;
        const both = settled(&.{ m.*, other }, leaf, at) orelse return error.SchemaMismatch;
        if (!sameType(&both, &to)) return error.SchemaMismatch;
    }
    return other.schema.items[at];
}

fn settleTypes(
    arena: std.mem.Allocator,
    metas: []const schema.FileMetaData,
    types: []const Settled,
) ![]const schema.FileMetaData {
    if (metas.len == 0 or (types.len == 0 and agree(metas))) return metas;
    if (types.len != 0) {
        // The scan refuses files of unlike shapes.
        for (metas[1..]) |*m| if (m.schema.items.len != metas[0].schema.items.len) return metas;
        const leaves = metadata.leafCount(&metas[0]);
        for (types) |t| if (t.column >= leaves) return error.SchemaMismatch;
    }
    const out = try arena.dupe(schema.FileMetaData, metas);
    var it: schema.LeafIterator = .init(metas[0].schema.items);
    while (it.next()) |leaf| {
        const at = it.pos - 1;
        const to = try given(arena, metas, types, leaf.index, at) orelse settled(metas, leaf.index, at) orelse continue;
        for (out, metas) |*m, *from| {
            const e = &from.schema.items[at];
            if (same(e, &to)) continue;
            if (m.schema.items.ptr == from.schema.items.ptr) {
                m.schema = .fromOwnedSlice(try arena.dupe(schema.SchemaElement, from.schema.items));
                m.schema_bytes = &.{};
            }
            retype(&m.schema.items[at], &to);
            // Another spelling of one type, or a UBIGINT chunk whose values all fit BIGINT, is read as it is.
            if (m.stored == null and readsApart(e, &to) and
                (e.type != to.type or bigintFit(from, leaf.index, at) != .fits or !schema.isUnsignedInt64(e.*)))
                m.stored = from.schema.items;
        }
    }
    return out;
}

/// Whether a chunk of `e` is to be read by `e` itself rather than by the element its column was settled at.
fn readsApart(e: *const schema.SchemaElement, to: *const schema.SchemaElement) bool {
    if (e.converts(to)) return true;
    // A narrow type's decoder refuses a value past it.
    const k = Kind.of(e);
    return k == .int and k.int.bits < 32 and !std.meta.eql(k, Kind.of(to));
}

/// Whether some file's elements are kept apart from the settled ones: nothing converts where none are.
pub fn anyStored(metas: []const schema.FileMetaData) bool {
    for (metas) |*m| if (m.stored != null) return true;
    return false;
}

/// Whether some column of `read` (by leaf) in `m` is read by its file's own element and then converted, in its values
/// or in its levels.
pub fn converted(m: *const schema.FileMetaData, read: ?[]const bool) bool {
    if (m.stored == null) return false;
    var it: schema.LeafIterator = .init(m.schema.items);
    while (it.next()) |leaf| {
        if (read) |r| if (leaf.index >= r.len or !r[leaf.index]) continue;
        if (m.widened(leaf.path) != null) return true;
    }
    return false;
}

fn retype(e: *schema.SchemaElement, to: *const schema.SchemaElement) void {
    e.type = to.type;
    e.type_length = to.type_length;
    e.scale = to.scale;
    e.precision = to.precision;
    e.converted_type = to.converted_type;
    e.logical_type = to.logical_type;
    e.logical_type_raw = to.logical_type_raw;
}

/// A query binds its columns once, so a field that only some files require may be NULL for all of them, and their rows
/// share one set of definition levels. A REPEATED field stays as each file has it.
fn settleLevels(arena: std.mem.Allocator, metas: []const schema.FileMetaData) ![]const schema.FileMetaData {
    if (metas.len < 2) return metas;
    const first = metas[0].schema.items;
    for (metas[1..]) |*m| if (m.schema.items.len != first.len) return metas;
    if (for (metas[1..]) |*m| {
        if (!m.sameSchemaBytes(&metas[0])) break false;
    } else true) return metas;
    // What a field the files disagree on becomes; null where they agree, which keeps their chunks fit to copy.
    const spelled = try arena.alloc(?schema.FieldRepetitionType, first.len);
    for (first, spelled, 0..) |*e, *to, at| {
        to.* = for (metas[1..]) |*m| {
            if (m.schema.items[at].repetition_type != e.repetition_type) break .REQUIRED;
        } else null;
        if (to.* != null) for (metas) |*m| if (m.schema.items[at].repetition_type) |rep| if (rep != .REQUIRED) {
            to.* = if (to.* == .REPEATED) .REPEATED else rep;
        };
    }
    var out: ?[]schema.FileMetaData = null;
    for (metas, 0..) |*from, i| {
        // The root is the writer's.
        const at = for (from.schema.items[1..], spelled[1..], 1..) |*e, rep, at| {
            if (lifts(e, rep)) break at;
        } else continue;
        if (out == null) out = try arena.dupe(schema.FileMetaData, metas);
        const m = &out.?[i];
        if (m.stored == null) m.stored = from.schema.items;
        m.schema = .fromOwnedSlice(try arena.dupe(schema.SchemaElement, from.schema.items));
        m.schema_bytes = &.{};
        for (m.schema.items[at..], spelled[at..]) |*e, rep| if (lifts(e, rep)) {
            e.repetition_type = rep.?;
        };
        if (from.leaf_index) |ix| {
            m.stored_index = ix;
            try m.indexLeaves(arena);
        }
    }
    return out orelse metas;
}

fn lifts(e: *const schema.SchemaElement, to: ?schema.FieldRepetitionType) bool {
    const rep = to orelse return false;
    return rep != .REPEATED and e.repetition_type != rep;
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
    const x = decimal.kindFromSchema(a) orelse
        return a.type != .FIXED_LEN_BYTE_ARRAY or a.type_length == b.type_length;
    const y = decimal.kindFromSchema(b) orelse return true;
    return x.scale == y.scale and x.precision == y.precision and a.type_length == b.type_length;
}

/// `same`, or an integer or text that two writers spell apart: BIGINT is INT64 with an annotation or without.
fn sameType(a: *const schema.SchemaElement, b: *const schema.SchemaElement) bool {
    if (same(a, b)) return true;
    const k = Kind.of(a);
    return (k == .int or k == .bytes) and a.type == b.type and a.type_length == b.type_length and
        std.meta.eql(k, Kind.of(b));
}

fn settled(metas: []const schema.FileMetaData, leaf: usize, at: usize) ?schema.SchemaElement {
    var widest: [2]?struct { bits: u8, elem: schema.SchemaElement } = .{ null, null };
    var float: ?schema.SchemaElement = null;
    var dec: ?Digits = null;
    const numbers = for (metas) |*m| switch (Kind.of(&m.schema.items[at])) {
        .unknown => {},
        .int, .float, .decimal => break true,
        else => break false,
    } else return null;
    if (!numbers) return settledOther(metas, at);
    for (metas) |*m| {
        const e = &m.schema.items[at];
        switch (Kind.of(e)) {
            .int => |i| {
                const w = &widest[@intFromBool(i.signed)];
                if (w.* == null or i.bits > w.*.?.bits) w.* = .{ .bits = i.bits, .elem = e.* };
            },
            .float => if (float == null or e.type == .DOUBLE or float.?.type == .FIXED_LEN_BYTE_ARRAY) {
                float = e.*;
            },
            .decimal => {
                const k = decimal.kindFromSchema(e).?;
                if (k.scale < 0 or k.precision < k.scale) return null;
                if (dec) |*d| d.add(e, k) else dec = .of(e, k);
            },
            .unknown => if (!e.isNullType() and e.type != .INT32 and e.type != .INT64) return null,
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
        if (bits == 0) return f;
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
    if (unsigned.bits == 64) for (metas) |*m| if (bigintFit(m, leaf, at) == .over) return null;
    // Also for the narrow ones, which decode to 64 bits where they are unsigned.
    return bare(unsigned.elem, .INT64);
}

/// As `settled`, for a column that stores no numbers: the one type its files store, however each spells it. Text
/// beside bytes is bytes, as DuckDB reads it.
fn settledOther(metas: []const schema.FileMetaData, at: usize) ?schema.SchemaElement {
    var out: ?schema.SchemaElement = null;
    for (metas) |*m| {
        const e = &m.schema.items[at];
        const k = Kind.of(e);
        if (k == .unknown) {
            if (!e.isNullType()) return null;
            continue;
        }
        const o = &(out orelse {
            out = e.*;
            continue;
        });
        const k0 = Kind.of(o);
        if (std.meta.activeTag(k) != std.meta.activeTag(k0)) return null;
        const alike = e.type == o.type and e.type_length == o.type_length and e.sameAnnotation(o);
        switch (k) {
            .boolean, .date, .int96 => {},
            inline .time, .timestamp => |t, tag| {
                const t0 = @field(k0, @tagName(tag));
                if (!t.alike(t0)) return null;
                if (t0.utc == null) out = e.*;
            },
            .bytes => |b| {
                if (alike) continue;
                const fixed = b == .uuid or b == .interval;
                if (fixed or k0.bytes == .uuid or k0.bytes == .interval) return null;
                out = bare(o.*, .BYTE_ARRAY);
                if (b == .text and k0.bytes == .text) {
                    out.?.logical_type = .{ .STRING = .{} };
                    out.?.converted_type = .UTF8;
                }
            },
            else => return null,
        }
    }
    return out;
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
    any: []const bool,
    values: []const bool,

    /// `bound` is the whole bound aggregate: a column read only by the WHERE clause counts too.
    pub fn init(arena: std.mem.Allocator, leaves: usize, bound: anytype) !Reads {
        const r: Marks = .{ .any = try arena.alloc(bool, leaves), .values = try arena.alloc(bool, leaves) };
        @memset(r.any, false);
        @memset(r.values, false);
        for (bound.calls) |call| {
            if (call.arg) |e| if (call.func == .count and e == .col_ref) {
                e.collectColumns(r.any);
            } else r.expr(e);
            if (call.arg2) |e| r.expr(e);
            if (call.where) |f| r.predicate(f);
        }
        if (bound.keys) |ks| for (ks) |k| r.expr(k);
        if (bound.filter) |f| r.predicate(f);
        return .{ .any = r.any, .values = r.values };
    }
};

const Marks = struct {
    any: []bool,
    values: []bool,

    fn expr(r: Marks, e: expr_ast.Expr) void {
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

    fn predicate(r: Marks, f: filter_ast.Filter) void {
        filter_ast.markColumns(f, r.any);
        switch (f) {
            .null_check => {},
            .and_filter, .or_filter => |c| for (c.children) |child| r.predicate(child),
            .expr => |e| {
                r.expr(e.left.*);
                r.expr(e.right.*);
            },
            .expr_like => |m| r.expr(m.expr.*),
            .expr_in => |e| r.expr(e.expr.*),
            .expr_null_check => |m| r.expr(m.expr.*),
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
            const e = &m.schema.items[it.pos - 1];
            e.* = stored[it.pos - 1];
            e.repetition_type = leaf.element.repetition_type;
        }
    }
    return out;
}

/// What fan-out partials of a column can merge with, as a byte to compare. Each worker binds the query to its own
/// files, and an expression overflows, a filter compares and a value prints by the type it finds there. Types that
/// differ are settled by a preparation, which reads every footer (`changed`). A join has none, so under one (`joined`)
/// integers merge whatever their width, as whole numbers do.
fn mergeClass(e: *const schema.SchemaElement, joined: bool) u8 {
    const k = Kind.of(e);
    return switch (k) {
        .int => |i| if (joined) 0 else 10 + i.bits / 4 + @intFromBool(i.signed),
        .unknown => if (joined) 0 else @backingInt(std.meta.activeTag(k)),
        .float => if (e.type == .FLOAT) 'f' else if (e.type == .DOUBLE or joined) 'd' else 'h',
        // The old annotation alone is UTC by the format: `sameAnnotation` takes it for that.
        .time, .timestamp => |t| @as(u8, if (k == .time) 130 else 140) + 2 * @as(u8, @backingInt(t.unit)) +
            @intFromBool(t.utc orelse true),
        .bytes => |b| switch (b) {
            .text => 't',
            .blob => 'b',
            .uuid => 'x',
            .interval => 'y',
        },
        .boolean, .decimal, .date, .int96 => @backingInt(std.meta.activeTag(k)),
    };
}

/// `base` with the types of the columns whose values the query reads, so that workers whose partials would merge two
/// types as one answer different fingerprints.
pub fn fingerprint(base: [16]u8, meta: *const schema.FileMetaData, reads: Reads, joined: bool) [16]u8 {
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    h.update(&base);
    var it: schema.LeafIterator = .init(meta.schema.items);
    while (it.next()) |leaf| if (leaf.index < reads.values.len and reads.values[leaf.index]) {
        h.update(&.{mergeClass(leaf.element, joined)});
        if (decimal.kindFromSchema(leaf.element)) |k| {
            const digits = [_]i32{ k.scale, if (joined) 0 else k.precision };
            for (digits) |d| h.update(std.mem.asBytes(&std.mem.nativeToLittle(i32, d)));
        }
    };
    return h.finalResult()[0..16].*;
}

/// Refuses a query that reads the values of a column two files store as types it cannot read as one: one file's values
/// would be taken for another type's.
pub fn refuse(
    metas: []const schema.FileMetaData,
    reads: Reads,
    names: anytype,
    diag: ?*Diag,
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
            else switch (k) {
                .int, .bytes => std.meta.eql(k, k0),
                inline .time, .timestamp => |t, tag| k0 == tag and t.alike(@field(k0, @tagName(tag))),
                else => std.meta.activeTag(k) == std.meta.activeTag(k0),
            };
            if (alike) {
                // The next file's times are compared with one that says whether its own are in UTC.
                switch (k0) {
                    .time, .timestamp => |t| if (t.utc == null) {
                        known = file;
                    },
                    else => {},
                }
                continue;
            }
            const why: @FieldType(@FieldType(@import("../diag.zig").Detail, "column_types"), "why") = why: {
                if (k == .time and k0 == .time) break :why .times;
                if (decimals(metas, at)) break :why .too_many_digits;
                if (k != .int or k0 != .int) break :why .types;
                for (metas) |*u| if (bigintFit(u, leaf.index, at) == .over) break :why .over_bigint;
                break :why .types;
            };
            Diag.setInput(diag, names[file].name, null);
            Diag.set(diag, leaf.element.name, .{ .column_types = .{
                .first_input = @import("../remote_url.zig").stripQuery(names[first].name),
                .first_type = .of(k0.name(e0)),
                .other_type = .of(k.name(e)),
                .why = why,
            } });
            return error.SchemaMismatch;
        }
    }
}

pub const Parting = struct { file: usize, element: usize };

/// As `refuse`, for a query that writes rows of the leaves `fetch`: they must be declared alike throughout, as one
/// output footer describes every file's. The element where a file's schema parts from the first's is left in `at`.
pub fn refuseRows(
    metas: []const schema.FileMetaData,
    fetch: []const bool,
    names: anytype,
    diag: ?*Diag,
    at: *?Parting,
) error{SchemaMismatch}!void {
    if (metas.len < 2) return;
    const first = metas[0].schema.items;
    for (metas[1..], 1..) |*m, file| {
        if (m.sameSchemaBytes(&metas[0])) continue;
        const i = metadata.schemaMismatch(first, m.schema.items, .values) orelse continue;
        at.* = .{ .file = file, .element = i };
        return error.SchemaMismatch;
    }
    try refuse(metas, .{ .any = fetch, .values = fetch }, names, diag);
    for (metas[1..], 1..) |*m, file| {
        if (m.sameSchemaBytes(&metas[0])) continue;
        var leaf: usize = 0;
        for (first, m.schema.items, 0..) |*a, *b, i| {
            const group = (a.num_children orelse 0) > 0;
            defer leaf += @intFromBool(i != 0 and !group);
            if (i == 0 or metadata.sameDeclaration(a, b)) continue;
            if (!group and (leaf >= fetch.len or !fetch[leaf])) continue;
            at.* = .{ .file = file, .element = i };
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
    width: ?i32 = null,
    logical: ?schema.LogicalType = null,
    stats: ?schema.Statistics = null,
    converted: ?schema.ConvertedType = null,

    const signed16: Col = .{ .physical = .INT32, .logical = .{ .INTEGER = .{ .bitWidth = 16, .isSigned = true } } };
    const uint16: Col = .{ .physical = .INT32, .logical = .{ .INTEGER = .{ .bitWidth = 16, .isSigned = false } } };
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
        leaf.type_length = c.width;
        leaf.repetition_type = .OPTIONAL;
        leaf.name = "h";
        leaf.num_children = null;
        leaf.logical_type = c.logical;
        leaf.converted_type = c.converted;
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
    const any = try a.dupe(bool, &.{true});
    return .{ .any = any, .values = try a.dupe(bool, &.{yes}) };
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
        .{ .x = .signed16, .y = .uint16, .to = "BIGINT", .widens = true },
        .{ .x = .uint16, .y = .int64, .to = "BIGINT", .widens = true },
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
        try refuse(out, reads, &two_names, null);
        // The caller's footers are untouched, and a second settling changes nothing.
        try testing.expectEqual(order[0].physical, metas[0].schema.items[1].type.?);
        try testing.expectEqual(out.ptr, (try settle(a, out)).ptr);
    };
}

test "column types: another spelling of a type is read as it is, and a column of NULLs takes the others' type" {
    var state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const bigint: Col = .{ .physical = .INT64, .logical = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = true } } };
    const nulls: Col = .{ .physical = .INT32, .logical = .{ .UNKNOWN = .{} } };
    const date: Col = .{ .physical = .INT32, .logical = .{ .DATE = .{} } };
    const text: Col = .{ .physical = .BYTE_ARRAY, .logical = .{ .STRING = .{} } };
    const blob: Col = .{ .physical = .BYTE_ARRAY };
    const fixed: Col = .{ .physical = .FIXED_LEN_BYTE_ARRAY, .width = 4 };
    const fixed8: Col = .{ .physical = .FIXED_LEN_BYTE_ARRAY, .width = 8 };
    const uuid: Col = .{ .physical = .FIXED_LEN_BYTE_ARRAY, .logical = .{ .UUID = .{} } };
    const utc: Col = .{ .physical = .INT64, .logical = .{ .TIMESTAMP = .{
        .isAdjustedToUTC = true,
        .unit = .{ .MICROS = .{} },
    } } };
    const nanos: Col = .{ .physical = .INT64, .logical = .{ .TIMESTAMP = .{
        .isAdjustedToUTC = false,
        .unit = .{ .NANOS = .{} },
    } } };
    const old: Col = .{ .physical = .INT64, .converted = .TIMESTAMP_MICROS };
    const int96: Col = .{ .physical = .INT96 };
    const cents: Col = .{ .physical = .INT32, .logical = .{ .DECIMAL = .{ .precision = 9, .scale = 2 } } };
    const cases = [_]struct { x: Col, y: Col, to: ?[]const u8, converted: bool = false }{
        .{ .x = bigint, .y = .int64, .to = "BIGINT" },
        .{ .x = nulls, .y = date, .to = "DATE", .converted = true }, // both INT32
        .{ .x = nulls, .y = cents, .to = "DECIMAL", .converted = true },
        .{ .x = nulls, .y = text, .to = "VARCHAR", .converted = true },
        .{ .x = nulls, .y = .micros, .to = "TIMESTAMP (microseconds)", .converted = true },
        .{ .x = text, .y = blob, .to = "BLOB" },
        .{ .x = fixed, .y = fixed8, .to = "BLOB", .converted = true },
        .{ .x = text, .y = uuid, .to = null },
        .{ .x = date, .y = .micros, .to = null },
        .{ .x = nulls, .y = int96, .to = "INT96 TIMESTAMP", .converted = true },
        .{ .x = int96, .y = nanos, .to = null },
        .{ .x = utc, .y = .micros, .to = null },
        .{ .x = old, .y = .micros, .to = "TIMESTAMP (microseconds)" },
        .{ .x = old, .y = utc, .to = "TIMESTAMP (microseconds, UTC)" },
    };
    const reads = try readsValue(a, true);
    for (cases) |c| for ([_][2]Col{ .{ c.x, c.y }, .{ c.y, c.x } }) |order| {
        const metas = [_]schema.FileMetaData{ try order[0].meta(a), try order[1].meta(a) };
        const out = try settle(a, &metas);
        const got = refuse(out, reads, &two_names, null);
        const to = c.to orelse {
            try testing.expectError(error.SchemaMismatch, got);
            continue;
        };
        try got;
        for (out) |*m| try testing.expectEqualStrings(to, Kind.of(&m.schema.items[1]).name(&m.schema.items[1]));
        // What is not converted keeps the paths that copy, cache or prune a chunk as its file wrote it.
        try testing.expectEqual(c.converted, converted(&out[0], null) or converted(&out[1], null));
    };
    // An old annotation beside both says nothing of the other two, whichever file has it.
    for ([_][3]Col{ .{ old, .micros, utc }, .{ .micros, old, utc }, .{ utc, .micros, old } }) |order| {
        const metas = [_]schema.FileMetaData{ try order[0].meta(a), try order[1].meta(a), try order[2].meta(a) };
        const names = two_names ++ [_]Name{.{ .name = "c.parquet" }};
        try testing.expectError(error.SchemaMismatch, refuse(try settle(a, &metas), reads, &names, null));
    }
}

test "column types: UBIGINT joins signed integers unless its statistics show a value that does not fit" {
    var state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const zero: [8]u8 = @splat(0);
    const top = std.mem.toBytes(std.mem.nativeToLittle(u64, std.math.maxInt(i64)));
    const past = std.mem.toBytes(std.mem.nativeToLittle(u64, @as(u64, std.math.maxInt(i64)) + 1));
    const Why = @FieldType(@FieldType(@import("../diag.zig").Detail, "column_types"), "why");
    const cases = [_]struct { stats: ?schema.Statistics, why: ?Why = null, checked: bool = false }{
        .{ .stats = .{ .min_value = &zero, .max_value = &top, .null_count = 0 } },
        .{ .stats = .{ .min_value = &zero, .max_value = &past, .null_count = 0 }, .why = .over_bigint },
        .{ .stats = .{ .null_count = 10 } }, // nothing but NULLs
        .{ .stats = null, .checked = true },
        // The deprecated pair was written in signed order, which says nothing of an unsigned column.
        .{ .stats = .{ .min = &zero, .max = &top, .null_count = 0 }, .checked = true },
    };
    for (cases) |c| for ([_]Col{ .int32, .int64 }) |signed| for ([_]bool{ true, false }) |first| {
        const u: Col = .uint64(c.stats);
        const order: [2]Col = if (first) .{ u, signed } else .{ signed, u };
        const metas = [_]schema.FileMetaData{ try order[0].meta(a), try order[1].meta(a) };
        const out = try settle(a, &metas);
        var diag: Diag = .{};
        const got = refuse(out, try readsValue(a, true), &two_names, &diag);
        if (c.why) |why| {
            try testing.expectError(error.SchemaMismatch, got);
            try testing.expectEqual(why, diag.detail.column_types.why);
            // A query that needs no value of it still answers.
            try refuse(out, try readsValue(a, false), &two_names, null);
        } else {
            try got;
            for (out) |*m| try testing.expect(Kind.of(&m.schema.items[1]).int.signed);
            const file = &out[if (first) 0 else 1];
            const converts = file.stored != null and file.stored.?[1].converts(&file.schema.items[1]);
            try testing.expectEqual(c.checked, converts);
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
        try refuse(out, try readsValue(a, true), &two_names, null);
    }
}

test "column types: unlike types are refused by name, and fan-out partials differ where their text would" {
    var state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const metas = [_]schema.FileMetaData{ try Col.meta(.millis, a), try Col.meta(.micros, a) };
    var diag: Diag = .{};
    const reads = try readsValue(a, true);
    try testing.expectError(error.SchemaMismatch, refuse(try settle(a, &metas), reads, &two_names, &diag));
    try testing.expectEqualStrings("h", diag.column.get());
    try testing.expectEqualStrings("b.parquet", diag.input.?);
    const d = diag.detail.column_types;
    try testing.expectEqualStrings("a.parquet", d.first_input);
    try testing.expectEqualStrings("TIMESTAMP (milliseconds)", d.first_type.get());
    try testing.expectEqualStrings("TIMESTAMP (microseconds)", d.other_type.get());

    const base: [16]u8 = @splat(7);
    const of = struct {
        fn of(arena: std.mem.Allocator, b: [16]u8, c: Col, r: Reads) ![16]u8 {
            const m = try c.meta(arena);
            return fingerprint(b, &m, r, false);
        }
    }.of;
    // Integers merge whatever their width only where no preparation can settle them.
    const narrow = try Col.meta(.int32, a);
    const wide = try Col.meta(.int64, a);
    try testing.expectEqual(fingerprint(base, &narrow, reads, true), fingerprint(base, &wide, reads, true));
    const spelled: Col = .{ .physical = .INT64, .logical = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = true } } };
    try testing.expectEqual(try of(a, base, .int64, reads), try of(a, base, spelled, reads));
    const apart = [_]Col{
        .int32,
        .int64,
        .uint64(null),
        .{ .physical = .INT32, .logical = .{ .UNKNOWN = .{} } },
        .{ .physical = .INT32, .logical = .{ .DECIMAL = .{ .precision = 9, .scale = 2 } } },
        .{ .physical = .INT64, .logical = .{ .DECIMAL = .{ .precision = 18, .scale = 2 } } },
        .millis,
        .micros,
        .{ .physical = .FLOAT },
        .{ .physical = .DOUBLE },
        .{ .physical = .BYTE_ARRAY },
        .{ .physical = .BYTE_ARRAY, .logical = .{ .STRING = .{} } },
        .{ .physical = .INT96 },
        .{ .physical = .INT64, .converted = .TIMESTAMP_MICROS },
    };
    for (apart, 0..) |x, i| {
        for (apart, 0..) |y, j|
            try testing.expectEqual(i == j, std.meta.eql(try of(a, base, x, reads), try of(a, base, y, reads)));
    }
    const none = try readsValue(a, false);
    try testing.expectEqual(try of(a, base, .millis, none), try of(a, base, .micros, none));
}

test "column types: files read apart settle at the types all the files did" {
    var state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const dec9: Col = .{ .physical = .INT32, .logical = .{ .DECIMAL = .{ .precision = 9, .scale = 2 } } };
    const dec22: Col = .{
        .physical = .FIXED_LEN_BYTE_ARRAY,
        .width = 10,
        .logical = .{ .DECIMAL = .{ .precision = 22, .scale = 3 } },
    };
    const nulls: Col = .{ .physical = .INT32, .logical = .{ .UNKNOWN = .{} } };
    const text: Col = .{ .physical = .BYTE_ARRAY, .logical = .{ .STRING = .{} } };
    const past = std.mem.toBytes(std.mem.nativeToLittle(u64, std.math.maxInt(u64)));
    const over: Col = .uint64(.{ .min_value = &past, .max_value = &past, .null_count = 0 });
    const cases = [_][2]Col{
        .{ .int32, .int64 },
        .{ .signed16, .uint16 },
        .{ .uint32, over },
        .{ .{ .physical = .FLOAT }, .{ .physical = .DOUBLE } },
        .{ .int64, .{ .physical = .DOUBLE } },
        .{ dec9, dec22 },
        .{ dec9, .int64 },
        .{ nulls, text },
        .{ nulls, .micros },
        .{ nulls, dec9 },
        .{ text, .{ .physical = .BYTE_ARRAY } },
    };
    const reads = try readsValue(a, true);
    for (cases) |c| for ([_][2]Col{ .{ c[0], c[1] }, .{ c[1], c[0] } }) |order| {
        const metas = [_]schema.FileMetaData{ try order[0].meta(a), try order[1].meta(a) };
        const all = try settle(a, &metas);
        const types = try changed(a, &metas, all, reads);
        try testing.expectEqual(1, types.len);
        for (&metas, all) |*alone, *with| {
            const got = try settleAs(a, alone[0..1], types);
            try testing.expect(same(&got[0].schema.items[1], &with.schema.items[1]));
            try testing.expectEqual(with.stored == null, got[0].stored == null);
        }
        try testing.expectEqual(0, (try changed(a, &metas, all, try readsValue(a, false))).len);
        // Types no settling gives these files, and a column they do not have.
        const flag: Col = .{ .physical = .BOOLEAN };
        const bad = [_]Settled{
            .{ .column = 1, .element = types[0].element },
            .{ .column = 0, .element = (try flag.meta(a)).schema.items[1] },
            .{ .column = 0, .element = (try Col.meta(.signed16, a)).schema.items[1] },
        };
        for (bad) |b| try testing.expectError(error.SchemaMismatch, settleAs(a, &metas, &.{b}));
    };
    // BIGINT as two writers spell it: nothing to send, and either spelling is the other's type.
    const spelled: Col = .{ .physical = .INT64, .logical = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = true } } };
    const metas = [_]schema.FileMetaData{ try Col.meta(.int64, a), try spelled.meta(a) };
    try testing.expectEqual(0, (try changed(a, &metas, try settle(a, &metas), reads)).len);
    for (metas, [_]usize{ 1, 0 }) |m, other| {
        const sent: Settled = .{ .column = 0, .element = metas[other].schema.items[1] };
        _ = try settleAs(a, &.{m}, &.{sent});
    }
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
            try testing.expectError(error.SchemaMismatch, refuse(out, reads, &two_names, null));
            // count(*), count(h) and IS NULL read no value.
            try refuse(out, try readsValue(a, false), &two_names, null);
            continue;
        };
        try refuse(out, reads, &two_names, null);
        for (out) |*m| {
            const e = &m.schema.items[1];
            try testing.expectEqual(to[0], e.type.?);
            const k = decimal.kindFromSchema(e) orelse continue;
            try testing.expectEqual([2]i32{ to[1], to[2] }, .{ k.precision, k.scale });
        }
        try testing.expectEqual(out.ptr, (try settle(a, out)).ptr);
    };
}

test "column types: rows of files that require a field and files that may leave it empty share one set of levels" {
    var state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const Rep = schema.FieldRepetitionType;
    const file = struct {
        /// k INT64, g { h { v INT32 } }, each as `reps` says.
        fn file(arena: std.mem.Allocator, reps: [4]Rep) !schema.FileMetaData {
            var m: schema.FileMetaData = .{
                .version = 2,
                .schema = .empty,
                .num_rows = 0,
                .created_by = null,
                .row_groups = .empty,
            };
            const names = [_][]const u8{ "root", "k", "g", "h", "v" };
            const types = [_]?schema.Type{ null, .INT64, null, null, .INT32 };
            const children = [_]?i32{ 2, null, 1, 1, null };
            for (names, types, children, 0..) |name, ty, n, i| try m.schema.append(arena, .{
                .type = ty,
                .type_length = null,
                .repetition_type = if (i == 0) null else reps[i - 1],
                .name = name,
                .num_children = n,
                .scale = null,
                .precision = null,
                .field_id = null,
            });
            try m.indexLeaves(arena);
            return m;
        }
    }.file;
    const r: Rep = .REQUIRED;
    const o: Rep = .OPTIONAL;
    const metas = [_]schema.FileMetaData{ try file(a, .{ r, r, o, r }), try file(a, .{ o, o, r, o }) };
    const out = try settle(a, &metas);
    const flat = [_][]const u8{"k"};
    const deep = [_][]const u8{ "g", "h", "v" };
    for (out, &metas) |*m, *from| {
        try testing.expectEqual(@as(i32, 1), m.settledLevels(&flat).max_def);
        try testing.expectEqual(@as(i32, 3), m.settledLevels(&deep).max_def);
        // The pages keep the levels their file declares.
        try testing.expectEqual(from.storedLevels(&flat), m.storedLevels(&flat));
        try testing.expectEqual(from.storedLevels(&deep), m.storedLevels(&deep));
    }
    try testing.expectEqual(@as(u8, 1), out[0].widened(&flat).?.lift.?.map[0]);
    try testing.expect(out[1].widened(&flat) == null);
    // h empty: g is there all the same. v there: all three are.
    try testing.expectEqualSlices(u8, &.{ 1, 3 }, out[0].widened(&deep).?.lift.?.map[0..2]);
    // g empty, v empty, v there, where h is always there.
    try testing.expectEqualSlices(u8, &.{ 0, 2, 3 }, out[1].widened(&deep).?.lift.?.map[0..3]);
    try testing.expectEqual(out.ptr, (try settle(a, out)).ptr);
    // Files that agree are left as they are.
    const alike = [_]schema.FileMetaData{ metas[0], metas[0] };
    try testing.expectEqual(@as([]const schema.FileMetaData, &alike).ptr, (try settle(a, &alike)).ptr);
}
