//! The expressions of one query. The binder and the chooser look inside them; a step only evaluates them, by id.
//!
//! What an operator means, and what type it gives, is decided by the expression code zpq already has. This file turns
//! a tile into the batch that code reads, and its result back into a column.

const std = @import("std");
const c = @import("../contract.zig");
const lp = @import("liteparser_c");
const ast = @import("../../core/expr/ast.zig");
const eval = @import("../../core/expr/eval.zig");
const expressions = @import("../../core/expr/parser.zig");
const Lower = @import("../../core/expr/sql_lower.zig").Lower;
const filters = @import("../../core/filter/parser.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const filter_eval = @import("../../core/filter/eval.zig");
const Selection = @import("../../core/filter/selection.zig").SelectionVector;
const schema = @import("../../core/schema.zig");
const Diag = @import("../../core/diag.zig").Diag;
const tree = @import("tree.zig");

pub const Program = struct {
    does: union(enum) {
        /// The input column itself, passed on as it is: a dictionary stays a dictionary.
        column: usize,
        value: ast.Expr,
        /// True where the row passes. False and unknown are the same to a filter.
        condition: filter_ast.Filter,
    },
    /// Its result. The name is the expression as a person would write it.
    field: c.Field,
    /// The input columns it reads, in ascending order.
    reads: []const usize,
};

pub const Programs = struct {
    arena: std.mem.Allocator,
    parse: *lp.arena_t,
    diag: ?*Diag = null,
    list: std.ArrayList(Program) = .empty,

    pub fn evaluator(p: *const Programs) c.Evaluator {
        return .{ .ctx = p, .evaluate = evaluate };
    }

    pub fn of(p: *const Programs, id: c.ProgramId) Program {
        return p.list.items[id.index()];
    }

    pub fn column(p: *Programs, fields: c.Schema, slot: usize) !c.ProgramId {
        return p.add(.{ .does = .{ .column = slot }, .field = fields[slot], .reads = try p.arena.dupe(usize, &.{slot}) });
    }

    /// `node`, whose column references are slot names (`slotName`) of an input with these `fields`.
    pub fn value(p: *Programs, fields: c.Schema, node: *const tree.Node, reads: []const usize) !c.ProgramId {
        if (node.kind == lp.LP_EXPR_COLUMN_REF) return p.column(fields, reads[0]);
        var lower: Lower = .{ .arena = p.arena, .lp_arena = p.parse };
        const meta = try p.footerFor(fields);
        const bound = try expressions.bindSyntax(p.arena, try lower.expression(node, 0), meta, p.diag);
        const ty: c.Type = switch (bound.typeOf()) {
            .i64 => .int,
            .f64 => .double,
            .str => .text,
            .dec => return error.UnsupportedType,
        };
        return p.add(.{ .does = .{ .value = bound }, .field = .{ .name = try p.nameOf(node, fields), .ty = ty, .nullable = true }, .reads = reads });
    }

    pub fn condition(p: *Programs, fields: c.Schema, node: *const tree.Node, reads: []const usize) !c.ProgramId {
        var lower: Lower = .{ .arena = p.arena, .lp_arena = p.parse };
        const meta = try p.footerFor(fields);
        const bound = try filters.bindSyntax(p.arena, try lower.predicate(node, 0), meta, p.diag);
        return p.add(.{ .does = .{ .condition = bound }, .field = .{ .name = try p.nameOf(node, fields), .ty = .boolean }, .reads = reads });
    }

    /// What a condition asks of single columns, one demand for each comparison.
    pub const Demands = struct {
        list: std.ArrayList(Demand) = .empty,
        /// Every row that passes the condition meets all demands. If this is set, every other row fails one.
        exact: bool = true,
    };
    pub const Demand = struct { slot: usize, set: c.KeySet, keep_null: bool };

    /// Whether there can be a row it fails on, as a division by zero does. There is none if it only passes a column on,
    /// or compares columns with constants.
    pub fn canFail(p: *const Programs, id: c.ProgramId) bool {
        return switch (p.of(id).does) {
            .column => false,
            .value => true,
            .condition => |filter| computes(filter),
        };
    }

    fn computes(filter: filter_ast.Filter) bool {
        return switch (filter) {
            .and_filter, .or_filter => |all| for (all.children) |one| {
                if (computes(one)) break true;
            } else false,
            .int64, .double, .string, .boolean, .null_check, .like => false,
            else => true,
        };
    }

    pub fn demands(p: *const Programs, a: std.mem.Allocator, id: c.ProgramId) !Demands {
        var all: Demands = .{};
        try collect(a, p.of(id).does.condition, &all);
        return all;
    }

    fn collect(a: std.mem.Allocator, filter: filter_ast.Filter, all: *Demands) !void {
        const one: Demand = switch (filter) {
            .and_filter => |every| {
                for (every.children) |child| try collect(a, child, all);
                if (every.null_member) all.exact = false;
                return;
            },
            .or_filter => |any| try oneOf(a, any) orelse {
                all.exact = false;
                return;
            },
            .null_check => |check| .{
                .slot = check.col_idx,
                .set = if (check.is_not) .all else .none,
                .keep_null = !check.is_not,
            },
            inline .int64, .double, .string, .boolean => |leaf| one: {
                const set = try compared(a, leaf);
                if (set == .all) all.exact = false;
                break :one .{ .slot = leaf.col_idx, .set = set, .keep_null = false };
            },
            else => {
                all.exact = false;
                return;
            },
        };
        try all.list.append(a, one);
    }

    /// The values that pass a comparison with a constant. All of them, if there is no better way to say it.
    fn compared(a: std.mem.Allocator, leaf: anytype) !c.KeySet {
        const v = leaf.value;
        const T = @TypeOf(v);
        if (leaf.op == .Eq) return .{ .keys = @unionInit(c.Plain, kindOf(T), try a.dupe(T, &.{v})) };
        if (T == bool) return if (leaf.op == .NotEq) .{ .keys = .{ .boolean = try a.dupe(bool, &.{!v}) } } else .all;
        return if (leaf.op == .NotEq) .all else .{ .range = @unionInit(c.Range, kindOf(T), switch (leaf.op) {
            .Eq, .NotEq => unreachable,
            .Gt, .GtEq => .{ .lower = v, .lower_inclusive = leaf.op == .GtEq },
            .Lt, .LtEq => .{ .upper = v, .upper_inclusive = leaf.op == .LtEq },
        }) };
    }

    /// `x IN (...)`, or the same written with OR. Null if the alternatives are anything but values of one column.
    fn oneOf(a: std.mem.Allocator, any: filter_ast.Composite) !?Demand {
        if (any.children.len == 0) return null;
        switch (any.children[0]) {
            inline .int64, .double, .string => |first, tag| {
                const T = @TypeOf(first.value);
                const keys = try a.alloc(T, any.children.len);
                for (keys, any.children) |*key, child| {
                    if (child != tag) return null;
                    const leaf = @field(child, @tagName(tag));
                    if (leaf.op != .Eq or leaf.col_idx != first.col_idx) return null;
                    key.* = leaf.value;
                }
                std.mem.sortUnstable(T, keys, {}, less(T));
                var n: usize = 1;
                for (keys[1..]) |key| if (less(T)({}, keys[n - 1], key)) {
                    keys[n] = key;
                    n += 1;
                };
                const set: c.KeySet = .{ .keys = @unionInit(c.Plain, kindOf(T), keys[0..n]) };
                return .{ .slot = first.col_idx, .set = set, .keep_null = false };
            },
            else => return null,
        }
    }

    fn kindOf(comptime T: type) []const u8 {
        return switch (T) {
            i64 => "int",
            f64 => "double",
            bool => "boolean",
            c.Text => "text",
            else => comptime unreachable,
        };
    }

    /// The order a filter compares in: NaN is above every number.
    fn less(comptime T: type) fn (void, T, T) bool {
        return struct {
            fn less(_: void, x: T, y: T) bool {
                return if (T == c.Text) std.mem.lessThan(u8, x, y) else filter_ast.applyOp(T, x, .Lt, y);
            }
        }.less;
    }

    fn nameOf(p: *Programs, node: *const tree.Node, fields: c.Schema) ![]const u8 {
        return tree.readable(p.arena, p.parse, node, fields);
    }

    fn add(p: *Programs, program: Program) !c.ProgramId {
        try p.list.append(p.arena, program);
        return .of(p.list.items.len - 1);
    }

    /// On loan: the expression code binds against a Parquet file's metadata, so an input is made to look like one. Its
    /// columns go by slot, so nothing in there can be confused by what a query calls them.
    fn footerFor(p: *Programs, fields: c.Schema) !*const schema.FileMetaData {
        var elements: std.ArrayList(schema.SchemaElement) = try .initCapacity(p.arena, fields.len + 1);
        elements.appendAssumeCapacity(element("schema", null, null, @intCast(fields.len)));
        for (fields, 0..) |field, slot| {
            var one = element(try tree.slotName(p.arena, slot), switch (field.ty) {
                .boolean => .BOOLEAN,
                .int => .INT64,
                .double => .DOUBLE,
                .text => .BYTE_ARRAY,
            }, if (field.nullable) .OPTIONAL else .REQUIRED, null);
            if (field.ty == .text) one.converted_type = .UTF8;
            elements.appendAssumeCapacity(one);
        }
        const meta = try p.arena.create(schema.FileMetaData);
        meta.* = .{ .version = 2, .schema = elements, .num_rows = 0, .row_groups = .empty, .created_by = null };
        return meta;
    }
};

fn element(name: []const u8, ty: ?schema.Type, repetition: ?schema.FieldRepetitionType, children: ?i32) schema.SchemaElement {
    return .{
        .type = ty,
        .type_length = null,
        .repetition_type = repetition,
        .name = name,
        .num_children = children,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
}

fn evaluate(ctx: *const anyopaque, id: c.ProgramId, tile: c.Tile, scratch: c.Lease) anyerror!c.Column {
    const p: *const Programs = @ptrCast(@alignCast(ctx));
    const program = p.of(id);
    if (program.does == .column) return tile.columns[program.does.column];
    const a = scratch.allocator;

    const columns = try a.alloc(filter_eval.Batch.Column, tile.columns.len);
    const lookup = try a.alloc(?usize, tile.columns.len);
    @memset(lookup, null);
    for (program.reads) |slot| {
        columns[slot] = try batchColumn(a, tile.columns[slot], tile.len);
        lookup[slot] = slot;
    }
    var kept = try Selection.init(a, tile.len);
    if (tile.keep.len > 0) for (kept.mask, tile.keep) |*word, keep| {
        word.* &= keep;
    };
    const batch: filter_eval.Batch = .{ .cols = columns, .num_rows = tile.len, .sel = &kept };
    switch (program.does) {
        .column => unreachable,
        .value => |expr| return tileColumn(a, try eval.evalGroupKeyExpr(a, &batch, lookup, expr), tile.len),
        .condition => |filter| {
            var passes = try Selection.init(a, tile.len);
            @memcpy(passes.mask, kept.mask);
            try filter_eval.evaluate(filter, &batch, &passes, lookup, a);
            const rows = try a.alloc(bool, tile.len);
            for (rows, 0..) |*row, i| row.* = c.isSet(passes.mask, i);
            return .{ .data = .{ .boolean = rows } };
        },
    }
}

/// A batch says which rows are present with one level per row, and has no dictionaries of its own here.
fn batchColumn(a: std.mem.Allocator, column: c.Column, n: usize) !filter_eval.Batch.Column {
    const levels: ?[]u32 = if (column.valid.len == 0) null else try a.alloc(u32, n);
    if (levels) |all| for (all, 0..) |*level, i| {
        level.* = @intFromBool(c.isSet(column.valid, i));
    };
    return switch (column.data) {
        .dictionary => |dictionary| switch (dictionary.values) {
            inline else => |values, tag| view(@field(c.Type, @tagName(tag)), try spread(a, values, dictionary.codes, column.valid), levels),
        },
        // The reader left it out because no one but a filter it has settled reads it.
        .omitted => error.ColumnNotRead,
        inline else => |values, tag| view(@field(c.Type, @tagName(tag)), values, levels),
    };
}

fn view(comptime ty: c.Type, values: anytype, levels: ?[]const u32) filter_eval.Batch.Column {
    const flat: filter_eval.ColumnT(@typeInfo(@TypeOf(values)).pointer.child) = .{
        .values = values,
        .def_levels = levels,
        .max_def = if (levels == null) 0 else 1,
        .has_nulls = levels != null,
    };
    return switch (ty) {
        .boolean => .{ .boolean = flat },
        .int => .{ .i64 = flat },
        .double => .{ .f64 = flat },
        .text => .{ .string = flat },
    };
}

fn spread(a: std.mem.Allocator, values: anytype, codes: []const u32, valid: []const u64) !@TypeOf(values) {
    const T = @typeInfo(@TypeOf(values)).pointer.child;
    const rows = try a.alloc(T, codes.len);
    for (rows, codes, 0..) |*row, code, i| row.* = if (c.isSet(valid, i)) values[code] else switch (T) {
        c.Text => "",
        bool => false,
        else => 0,
    };
    return rows;
}

fn tileColumn(a: std.mem.Allocator, column: filter_eval.Batch.Column, n: usize) !c.Column {
    switch (column) {
        .i64, .f64, .string, .boolean => {},
        else => return error.UnsupportedType,
    }
    return switch (column) {
        inline .i64, .f64, .string, .boolean => |flat, tag| result: {
            var valid: []u64 = &.{};
            if (flat.def_levels) |levels| {
                valid = try a.alloc(u64, (n + 63) / 64);
                @memset(valid, 0);
                for (levels, 0..) |level, i| if (level >= flat.max_def) {
                    valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                };
            }
            const values = if (flat.codes) |codes| try spread(a, flat.dict, codes, valid) else flat.values;
            break :result .{ .valid = valid, .data = switch (tag) {
                .i64 => .{ .int = values },
                .f64 => .{ .double = values },
                .string => .{ .text = values },
                .boolean => .{ .boolean = values },
                else => comptime unreachable,
            } };
        },
        else => unreachable,
    };
}
