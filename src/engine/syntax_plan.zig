//! Bind schema-independent frontend projection syntax once for engine row consumers.
//! Aggregates bind through `engine/meaning_plan.zig` (`core/meaning.zig`).
const std = @import("std");
const syntax = @import("../core/expr/syntax.zig");
const expr = @import("../core/expr/ast.zig");
const parser = @import("../core/expr/parser.zig");
const filters = @import("../core/filter/parser.zig");
const schema = @import("../core/schema.zig");
const metadata = @import("../core/parquet/metadata.zig");
const plans = @import("bound_plan.zig");
const projection = @import("projection.zig");
const Diag = @import("../core/diag.zig").Diag;

pub fn source(query: *const syntax.Query) plans.Source {
    std.debug.assert(!query.aggregate);
    return .{
        .context = query,
        .kind = .rows,
        .bind_fn = bind,
        .join = if (query.join) |*j| j else null,
    };
}

/// The frontend syntax a source was made from, or null when another frontend made it.
pub fn syntaxOf(src: plans.Source) ?*const syntax.Query {
    return if (src.bind_fn == &bind) @ptrCast(@alignCast(src.context)) else null;
}

fn bind(raw: *const anyopaque, arena: std.mem.Allocator, meta: *const schema.FileMetaData, diag: ?*Diag, options: plans.Options) !plans.Query {
    const query: *const syntax.Query = @ptrCast(@alignCast(raw));
    if (query.aggregate) return error.InvalidBoundPlan;
    const cols = try arena.alloc(expr.SelectColumn, query.columns.len);
    for (query.columns, cols) |spec, *col| col.* = .{ .expr = spec.display, .alias = spec.alias };
    const kept_set = if (options.nested_output)
        try projection.nestedProjection(arena, meta, cols, metadata.leafCount(meta))
    else
        null;
    const items = if (kept_set == null) if (query.select) |select| blk: {
        const out = try arena.alloc(expr.SelectItem, select.len);
        for (select, out) |item, *o| o.* = .{ .expr = try parser.bindSyntax(arena, item.expr, meta, diag), .alias = item.alias };
        break :blk out;
    } else null else null;
    const filter = if (query.filter) |node| try filters.bindSyntax(arena, node, meta, diag) else null;
    const row_keys = try arena.alloc(plans.RowSortKey, query.row_keys.len);
    for (query.row_keys, row_keys, 0..) |key, *out, n|
        out.* = try projection.rowSortKey(arena, meta, try parser.bindSyntax(arena, key.expr, meta, diag), key.descending, key.nulls_first, n, key.display, diag);
    return .{ .projection = .{ .select_items = items, .filter = filter, .row_keys = row_keys, .kept_set = kept_set } };
}
