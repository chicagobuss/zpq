//! The rebuild plan: typed relations, joins and the shipping finisher's inputs. Binding writes it; execution reads it.
//! Expressions stay the existing `ast.Expr` / `ast.PostExpr` trees and `agg.AggCall`; this file adds no evaluator.

const ast = @import("../../core/expr/ast.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const bound_key = @import("../../core/join/bound_key.zig");
const schema = @import("../../core/schema.zig");
const scan = @import("../../core/scan.zig");

pub const Source = enum(u16) { _ };
pub const Rel = enum(u8) { _ };
/// Index into one root-owned, topological `Plan.stages` list: only the root plan's
/// `stages` is filled, and a child references only earlier entries.
pub const StageId = enum(u16) { _ };

pub const Type = union(enum) {
    int: ast.IntType,
    decimal: ast.Dec,
    text,
    float,
    double,
    // Keep the source annotation, including temporal unit and UTC adjustment or fixed byte length.
    temporal: *const schema.SchemaElement,
    binary: *const schema.SchemaElement,
    boolean: *const schema.SchemaElement,

    pub fn eql(a: Type, b: Type) bool {
        return switch (a) {
            .int => |t| b == .int and b.int == t,
            .decimal => |d| b == .decimal and d.precision == b.decimal.precision and d.scale == b.decimal.scale,
            .text => b == .text,
            .float => b == .float,
            .double => b == .double,
            inline .temporal, .binary, .boolean => |e, tag| blk: {
                if (b != tag) break :blk false;
                const other = @field(b, @tagName(tag));
                break :blk e.type == other.type and e.type_length == other.type_length and e.sameAnnotation(other);
            },
        };
    }
};

pub const Const = union(enum) {
    int: i64,
    decimal: struct { unscaled: i128, spec: ast.Dec },
    text: []const u8,
    double: f64,
    boolean: bool,
    null,
};

pub const Value = union(enum) {
    leaf: u32,
    constant: Const,
    cast: struct { leaf: u32, to: Type },
};

pub const Arm = struct {
    source: Source,
    path: []const u8,
    values: []const Value,
    /// A glob can give this source a different schema than another binding of the same file.
    settled: ?*const schema.FileMetaData = null,
    filter: ?filter_ast.Filter,
    empty: bool = false,
};

/// Materialized child-plan input (CTE or derived table) for one relation binding.
/// `filter` applies only to this binding, so a self-joined CTE materializes once.
pub const StageRef = struct {
    id: StageId,
    filter: ?filter_ast.Filter = null,
};

pub const Relation = struct {
    id: Rel,
    qualifier: []const u8,
    names: []const []const u8,
    types: []const Type,
    /// Parquet or UNION ALL input arms; empty when `stage` is set.
    arms: []const Arm = &.{},
    /// Materialized child stage backing this relation instead of `arms`.
    stage: ?StageRef = null,
    /// True when this relation is the null-supplying side of a LEFT (or normalized two-table RIGHT) join.
    outer: bool = false,
    /// Bitmask of `Rel` indices that must be placed in the tuple before this relation joins.
    deps: u64 = 0,
    /// Non-equality or cross-table ON conjuncts for an outer join, bound against `Plan.row`.
    /// Evaluated per candidate match before deciding whether a probe row is unmatched.
    on_residual: ?filter_ast.Filter = null,
};

pub const Ref = struct { rel: Rel, pos: u32 };

/// Keep the SQL type through join ordering. Only the physical reader needs the stored width of a temporal.
pub const Key = struct {
    producer: bound_key.BindingId,
    col_idx: u32,
    sql: Type,
    op: bound_key.Op,
};

/// One ON equality between two relations' keys, its sides as written. The joins are the query's join graph: which
/// relation is streamed, and so which side of each join is probed and which built, is the runtime's to pick.
pub const Join = struct {
    left: Key,
    right: Key,
    /// Records which ON clause this equality came from (true for a LEFT/outer ON), for the ordering
    /// helper's dependency direction; never inferred from an endpoint being outer.
    is_left: bool = false,
};

pub const Mode = enum { aggregate, rows };

pub const Plan = struct {
    mode: Mode = .aggregate,
    /// One root-owned, topological list of deduplicated child plans (CTEs and derived tables):
    /// only the root plan's `stages` is filled, and a child references only earlier entries.
    stages: []const *const Plan = &.{},
    relations: []const Relation,
    joins: []const Join,
    /// Joined row: the relations' columns in FROM order. Keys, aggregate arguments,
    /// `Relation.on_residual`, and `aggregate.filter` (the joined-row predicate in both modes,
    /// consumed once before row output or aggregation) index it.
    row: *const schema.FileMetaData,
    keys: []const ast.Expr,
    aggregate: scan.scan_types.BoundAggregate,
    agg_sources: []const ?schema.SchemaElement,
    select: []const ast.SelectColumn,
    result_order: ast.ResultOrder,
    order_total: bool,
};

/// Runtime implements this. Plan only reads. Tests supply a stand-in of the same shape.
pub const Sources = struct {
    ptr: *anyopaque,
    identity_fn: *const fn (*anyopaque, []const u8) anyerror!Source,
    meta_fn: *const fn (*anyopaque, Source) *const schema.FileMetaData,
    opens_fn: *const fn (*anyopaque) usize,
    footers_fn: *const fn (*anyopaque) usize,

    pub fn identity(self: Sources, path: []const u8) !Source {
        return self.identity_fn(self.ptr, path);
    }
    pub fn meta(self: Sources, id: Source) *const schema.FileMetaData {
        return self.meta_fn(self.ptr, id);
    }
    pub fn file_opens(self: Sources) usize {
        return self.opens_fn(self.ptr);
    }
    pub fn footer_reads(self: Sources) usize {
        return self.footers_fn(self.ptr);
    }
};

pub fn relIndex(id: Rel) usize {
    return @backingInt(id);
}

pub fn bindingId(id: Rel) bound_key.BindingId {
    return @fromBackingInt(@backingInt(id));
}
