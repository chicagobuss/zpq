//! Engine `bound_plan.Source` adapter over `core/meaning.zig`.
const std = @import("std");
const schema = @import("../core/schema.zig");
const meaning = @import("../core/meaning.zig");
const Diag = @import("../core/diag.zig").Diag;
const plans = @import("bound_plan.zig");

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
