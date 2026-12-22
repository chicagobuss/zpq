//! Engine `bound_plan.Source` adapter over `core/meaning.zig`.
const std = @import("std");
const schema = @import("../core/schema.zig");
const syntax = @import("../core/expr/syntax.zig");
const expr_ast = @import("../core/expr/ast.zig");
const meaning = @import("../core/meaning.zig");
const Diag = @import("../core/diag.zig").Diag;
const plans = @import("bound_plan.zig");
const syntax_plan = @import("syntax_plan.zig");

pub fn source(parsed: *const meaning.ParsedQuery) plans.Source {
    return .{
        .context = parsed,
        .kind = switch (parsed.kind()) {
            .rows => .rows,
            .scalar => .scalar,
            .grouped => .grouped,
        },
        .bind_fn = bind,
        .join = parsed.join,
    };
}

pub fn fromSyntax(
    arena: std.mem.Allocator,
    query: *const syntax.Query,
    rules: meaning.Rules,
    result_order: expr_ast.ResultOrder,
    column_order: ?[]const u8,
) error{OutOfMemory}!plans.Source {
    const parsed = try arena.create(meaning.ParsedQuery);
    parsed.* = meaning.ParsedQuery.fromSyntax(query, rules, result_order, column_order);
    return source(parsed);
}

/// Route SQL aggregates through `core/meaning.zig` with `Rules.sql` and projections through `syntax_plan`.
pub fn sqlSource(
    arena: std.mem.Allocator,
    query: *const syntax.Query,
    result_order: expr_ast.ResultOrder,
) error{OutOfMemory}!plans.Source {
    if (query.aggregate) return fromSyntax(arena, query, meaning.Rules.sql, result_order, null);
    return syntax_plan.source(query);
}

/// Route decoded EC6/fanout plans through `core/meaning.zig` (preserving `sql_temporals` dialect selection).
pub fn decodedPlanSource(
    arena: std.mem.Allocator,
    query: *const syntax.Query,
    result_order: expr_ast.ResultOrder,
) error{OutOfMemory}!plans.Source {
    if (!query.aggregate) return syntax_plan.source(query);
    const has_sql_temporals = for (query.calls) |call| {
        if (call.sql_temporals) break true;
    } else false;
    const rules = if (has_sql_temporals) meaning.Rules.sql else meaning.Rules.flags;
    return fromSyntax(arena, query, rules, result_order, null);
}

/// The parsed query a `meaning_plan` source wraps, or null for any other frontend source.
pub fn parsedOf(src: plans.Source) ?*const meaning.ParsedQuery {
    return if (src.bind_fn == &bind) @ptrCast(@alignCast(src.context)) else null;
}

fn bind(
    raw: *const anyopaque,
    arena: std.mem.Allocator,
    meta: *const schema.FileMetaData,
    diag: ?*Diag,
    options: plans.Options,
) !plans.Query {
    const parsed: *const meaning.ParsedQuery = @ptrCast(@alignCast(raw));
    const str = meaning.SingleTableResolver.init(meta);
    const bound = try meaning.bindAggregate(arena, parsed, str.resolver(), .{
        .trust_stats = options.trust_stats,
        .ledger = options.ledger,
        .tree_plans = options.tree_plans,
        .attach_program = options.attach_program,
        .diag = diag,
    });
    return .{ .aggregate = bound };
}
