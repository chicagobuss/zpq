//! The rebuild plan: typed relations, joins and the shipping finisher's inputs. Binding writes it; execution reads it.
//! Expressions stay the existing `ast.Expr` / `ast.PostExpr` trees and `agg.AggCall`; this file adds no evaluator.

const ast = @import("../../core/expr/ast.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const bound_key = @import("../../core/join/bound_key.zig");
const schema = @import("../../core/schema.zig");
const scan = @import("../../core/scan.zig");

pub const Source = enum(u16) { _ };
pub const Rel = enum(u8) { _ };

pub const Type = union(enum) {
    int: ast.IntType,
    decimal: ast.Dec,
    text,
    double,

    pub fn eql(a: Type, b: Type) bool {
        return switch (a) {
            .int => |t| b == .int and b.int == t,
            .decimal => |d| b == .decimal and d.precision == b.decimal.precision and d.scale == b.decimal.scale,
            .text => b == .text,
            .double => b == .double,
        };
    }
};

pub const Const = union(enum) {
    int: i64,
    decimal: struct { unscaled: i128, spec: ast.Dec },
    text: []const u8,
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
    filter: ?filter_ast.Filter,
    empty: bool = false,
};

pub const Relation = struct {
    id: Rel,
    qualifier: []const u8,
    names: []const []const u8,
    types: []const Type,
    arms: []const Arm,
};

pub const Ref = struct { rel: Rel, pos: u32 };

pub const Join = struct { probe: bound_key.Binding, build: bound_key.Binding, selective: bool };

pub const Plan = struct {
    relations: []const Relation,
    fact: Rel,
    joins: []const Join,
    /// Joined row: fact first, then FROM order. Keys and aggregate arguments index it.
    row: *const schema.FileMetaData,
    keys: []const ast.Expr,
    aggregate: scan.scan_types.BoundAggregate,
    agg_sources: []const ?schema.SchemaElement,
    select: []const ast.SelectColumn,
    result_order: ast.ResultOrder,
    order_total: bool,
    /// Shipping re-roots a two-file INNER join whose build repeats a key. After that bind, an unaliased
    /// select item may need AS (`JoinColumnNeedsAlias`). Binding sees only footers, so execution raises it.
    reroot_needs_alias: bool = false,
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
