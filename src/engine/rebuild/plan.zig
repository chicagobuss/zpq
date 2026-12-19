//! The rebuild plan: typed relations, joins and outputs that binding writes and execution reads.
//! Expressions stay the existing `ast.Expr` / `ast.PostExpr` trees and `agg.AggCall`; this file adds no evaluator.

const std = @import("std");
const ast = @import("../../core/expr/ast.zig");
const agg = @import("../../core/expr/agg.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const bound_key = @import("../../core/join/bound_key.zig");
const schema = @import("../../core/schema.zig");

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

    pub fn print(self: Type, w: *std.Io.Writer) std.Io.Writer.Error!void {
        switch (self) {
            .int => |t| try w.writeAll(switch (t) {
                .i8 => "TINYINT",
                .i16 => "SMALLINT",
                .i32 => "INTEGER",
                .i64 => "BIGINT",
                .i128 => "HUGEINT",
                .u8 => "UTINYINT",
                .u16 => "USMALLINT",
                .u32 => "UINTEGER",
                .u64 => "UBIGINT",
            }),
            .decimal => |d| try w.print("DECIMAL({d},{d})", .{ d.precision, d.scale }),
            .text => try w.writeAll("VARCHAR"),
            .double => try w.writeAll("DOUBLE"),
        }
    }
};

pub const Const = union(enum) {
    int: i64,
    decimal: struct { unscaled: i128, spec: ast.Dec },
    text: []const u8,
    null,

    pub fn print(self: Const, w: *std.Io.Writer) std.Io.Writer.Error!void {
        switch (self) {
            .int => |v| try w.print("{d}", .{v}),
            .decimal => |d| {
                const scale = d.spec.scale;
                const pow: u128 = @intCast(ast.pow10(scale));
                if (d.unscaled < 0) try w.writeByte('-');
                const mag: u128 = @abs(d.unscaled);
                if (scale == 0) try w.print("{d}", .{mag}) else {
                    try w.print("{d}.", .{mag / pow});
                    var frac = mag % pow;
                    var digits: u8 = scale;
                    var div = pow / 10;
                    while (digits > 0) : (digits -= 1) {
                        try w.print("{d}", .{frac / div});
                        frac %= div;
                        if (div > 1) div /= 10;
                    }
                }
            },
            .text => |t| try w.print("'{s}'", .{t}),
            .null => try w.writeAll("NULL"),
        }
    }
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

pub const Output = struct { name: []const u8, type: Type, expr: ast.PostExpr };

pub const OrderKey = struct { output: u32, desc: bool };

pub const Plan = struct {
    relations: []const Relation,
    fact: Rel,
    joins: []const Join,
    group: []const Ref,
    aggs: []const agg.AggCall,
    having: ?*const ast.Having,
    outputs: []const Output,
    order: []const OrderKey,
    limit: ?u64,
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

pub fn print(p: *const Plan, w: *std.Io.Writer, sources: Sources) !void {
    try w.writeAll("relations\n");
    for (p.relations) |rel| {
        try w.print("  {s}   (Rel {d}", .{ rel.qualifier, relIndex(rel.id) });
        if (rel.id == p.fact) try w.writeAll(", fact");
        try w.writeAll(")  names ");
        try joinNames(w, rel.names);
        try w.writeAll("   types ");
        for (rel.types, 0..) |t, i| {
            if (i != 0) try w.writeAll(", ");
            try t.print(w);
        }
        try w.writeByte('\n');
        if (rel.arms.len == 1) {
            try w.print("      one arm, {s}", .{baseName(rel.arms[0].path)});
            if (rel.arms[0].empty) try w.writeAll("   empty");
            if (rel.arms[0].filter) |f| {
                try w.writeAll("   filter ");
                try printFilter(w, f, sources.meta(rel.arms[0].source));
            }
            try w.writeByte('\n');
        } else {
            for (rel.arms, 0..) |arm, i| {
                try w.print("      arm {d}  {s}    ", .{ i, baseName(arm.path) });
                for (arm.values, 0..) |v, j| {
                    if (j != 0) try w.writeAll(", ");
                    try printValue(w, v, sources.meta(arm.source));
                }
                if (arm.empty) try w.writeAll("   empty");
                if (arm.filter) |f| {
                    try w.writeAll("   filter ");
                    try printFilter(w, f, sources.meta(arm.source));
                }
                try w.writeByte('\n');
            }
        }
    }
    try w.writeAll("joins  ");
    for (p.joins, 0..) |j, i| {
        if (i != 0) try w.writeAll(", ");
        try printBinding(w, p, j.probe);
        try w.writeAll(" = ");
        try printBinding(w, p, j.build);
        if (j.selective) try w.writeAll(" (selective)");
    }
    if (p.joins.len != 0) {
        try w.writeAll("; ");
        const sql = p.relations[relOf(p, p.joins[0].probe)].types[p.joins[0].probe.col_idx];
        try sql.print(w);
        try w.writeAll(", op .column");
    }
    try w.writeByte('\n');
    try w.writeAll("group  ");
    if (p.group.len == 0) try w.writeAll("(none)") else {
        for (p.group, 0..) |g, i| {
            if (i != 0) try w.writeAll(", ");
            const rel = p.relations[relIndex(g.rel)];
            try w.print("{s}.{s} (", .{ rel.qualifier, rel.names[g.pos] });
            try rel.types[g.pos].print(w);
            try w.writeByte(')');
        }
    }
    try w.writeByte('\n');
    try w.writeAll("aggs   ");
    for (p.aggs, 0..) |call, i| {
        if (i != 0) try w.writeAll(", ");
        try w.writeAll(@tagName(call.func));
        try w.writeByte('(');
        if (call.arg) |arg| try printExpr(w, p, arg) else try w.writeByte('*');
        try w.writeByte(')');
        if (call.arg) |arg| if (arg.decSpec()) |d| if (call.func == .sum or call.func == .avg or call.func == .min or call.func == .max) {
            if (arg == .binop) try w.print("      inner type DECIMAL({d},{d})", .{ d.precision, d.scale });
        };
    }
    try w.writeByte('\n');
    try w.writeAll("outputs ");
    for (p.outputs, 0..) |o, i| {
        if (i != 0) try w.writeAll(", ");
        try w.print("{s} ", .{o.name});
        try o.type.print(w);
    }
    try w.writeByte('\n');
    try w.writeAll("order  ");
    if (p.order.len == 0) try w.writeAll("(none)") else {
        for (p.order, 0..) |k, i| {
            if (i != 0) try w.writeAll(", ");
            try w.print("{s} {s}", .{ p.outputs[k.output].name, if (k.desc) "descending" else "ascending" });
        }
    }
    if (p.limit) |n| try w.print("; limit {d}", .{n});
    try w.print("; order_total = {s}\n", .{if (p.order_total) "true" else "false"});
    if (p.having) |h| {
        try w.writeAll("having ");
        try printHaving(w, h.*);
        try w.writeByte('\n');
    }
}

fn joinNames(w: *std.Io.Writer, names: []const []const u8) !void {
    for (names, 0..) |n, i| {
        if (i != 0) try w.writeAll(", ");
        try w.writeAll(n);
    }
}

fn baseName(path: []const u8) []const u8 {
    return std.fs.path.basename(path);
}

fn printValue(w: *std.Io.Writer, v: Value, meta: *const schema.FileMetaData) !void {
    switch (v) {
        .leaf => |leaf| try w.print("leaf {s}", .{leafName(meta, leaf)}),
        .constant => |c| {
            try w.writeAll("constant ");
            try c.print(w);
        },
        .cast => |c| {
            try w.print("cast leaf {s} to ", .{leafName(meta, c.leaf)});
            try c.to.print(w);
        },
    }
}

fn leafName(meta: *const schema.FileMetaData, leaf: u32) []const u8 {
    var walk: schema.LeafIterator = undefined;
    const got = meta.leafAt(leaf, &walk) orelse return "?";
    return got.path[got.path.len - 1];
}

fn printBinding(w: *std.Io.Writer, p: *const Plan, b: bound_key.Binding) !void {
    const rel = p.relations[@backingInt(b.producer)];
    try w.print("{s}.{s}", .{ rel.qualifier, rel.names[b.col_idx] });
}

fn relOf(p: *const Plan, b: bound_key.Binding) usize {
    _ = p;
    return @backingInt(b.producer);
}

fn printExpr(w: *std.Io.Writer, p: *const Plan, e: ast.Expr) !void {
    switch (e) {
        .col_ref => |c| {
            // Aggregate args are bound against a synthetic schema whose leaf index is the relation position of the
            // fact, then of each joined relation in FROM order: the printer recovers the qualifier from that layout.
            var at: usize = 0;
            for (p.relations) |rel| {
                if (c.col_idx < at + rel.names.len) {
                    try w.print("{s}.{s}", .{ rel.qualifier, rel.names[c.col_idx - at] });
                    return;
                }
                at += rel.names.len;
            }
            try w.print("col{d}", .{c.col_idx});
        },
        .literal => |l| switch (l) {
            .i64 => |v| try w.print("{d}", .{v}),
            .dec => |d| try (Const{ .decimal = .{ .unscaled = d.unscaled, .spec = d.spec } }).print(w),
            .str => |s| try w.print("'{s}'", .{s}),
            else => try w.writeAll("lit"),
        },
        .binop => |b| {
            try printExpr(w, p, b.left.*);
            try w.writeAll(switch (b.op) {
                .add => " + ",
                .sub => " - ",
                .mul => " * ",
                .div => " / ",
                else => " ? ",
            });
            try printExpr(w, p, b.right.*);
        },
        .call => try w.writeAll("call"),
        .case_ => try w.writeAll("case"),
    }
}

fn printFilter(w: *std.Io.Writer, f: filter_ast.Filter, meta: *const schema.FileMetaData) !void {
    switch (f) {
        .and_filter => |c| {
            for (c.children, 0..) |child, i| {
                if (i != 0) try w.writeAll(" AND ");
                try printFilter(w, child, meta);
            }
        },
        .or_filter => |c| {
            for (c.children, 0..) |child, i| {
                if (i != 0) try w.writeAll(" OR ");
                try printFilter(w, child, meta);
            }
        },
        .int64 => |l| try w.print("{s} {s} {d}", .{ leafName(meta, @intCast(l.col_idx)), opName(l.op), l.value }),
        .int32 => |l| try w.print("{s} {s} {d}", .{ leafName(meta, @intCast(l.col_idx)), opName(l.op), l.value }),
        .decimal => |l| try w.print("{s} {s} {d}", .{ leafName(meta, @intCast(l.col_idx)), opName(l.op), l.value }),
        else => try w.writeAll("pred"),
    }
}

fn opName(op: filter_ast.Operator) []const u8 {
    return switch (op) {
        .Eq => "=",
        .NotEq => "<>",
        .Lt => "<",
        .LtEq => "<=",
        .Gt => ">",
        .GtEq => ">=",
    };
}

fn printHaving(w: *std.Io.Writer, h: ast.Having) !void {
    switch (h) {
        .cmp => |c| {
            try w.print("col{d} {s} ", .{ c.column, @tagName(c.op) });
            switch (c.literal) {
                .number => |n| try w.writeAll(n),
                else => try w.writeAll("lit"),
            }
        },
        else => try w.writeAll("having"),
    }
}
