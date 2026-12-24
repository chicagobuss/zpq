//! Why there is no program for an expression, as a sentence, where the name of the error alone leads astray.

const std = @import("std");
const c = @import("../contract.zig");
const lp = @import("liteparser_c");
const bind = @import("bind.zig");
const tree = @import("tree.zig");
const syntax = @import("../../core/expr/syntax.zig");
const Lower = @import("../../core/expr/sql_lower.zig").Lower;
const Diag = @import("../../core/diag.zig").Diag;

const Node = tree.Node;
const Walk = tree.Walk;

/// `fields` and `scalars`: what the slots in `node` stand for. Nothing is added to what `diag` already says.
pub fn say(diag: *Diag, arena: std.mem.Allocator, memory: tree.Memory, node: *Node, fields: c.Schema, scalars: c.Schema, err: anyerror) !void {
    if (diag.detail != .none) return;
    var look: Look = .{ .diag = diag, .arena = arena, .memory = memory, .fields = fields, .scalars = scalars, .at = switch (err) {
        error.UnknownFunction => .function,
        error.UnexpectedChar => .condition,
        else => return,
    } };
    try tree.walk(node, &look);
}

/// Finds the outermost part that is at fault.
const Look = struct {
    diag: *Diag,
    arena: std.mem.Allocator,
    memory: tree.Memory,
    fields: c.Schema,
    scalars: c.Schema,
    at: enum { function, condition },

    pub fn enter(l: *Look, node: *Node) anyerror!Walk {
        if (l.diag.detail != .none) return .stop;
        var lower: Lower = .{ .arena = l.arena, .lp_arena = l.memory };
        switch (l.at) {
            .function => {
                if (node.kind != lp.LP_EXPR_FUNCTION and node.kind != lp.LP_EXPR_CAST) return .children;
                const read = lower.expression(node, 0) catch return .children;
                if (read != .call or syntax.resolveFunc(read.call.name) != null) return .children;
                if (node.kind == lp.LP_EXPR_CAST) {
                    Diag.refuse(l.diag, "zpq has no CAST to {s}", .{std.mem.span(node.u.cast.type_name)});
                } else if (bind.isAggregate(node)) {
                    Diag.refuse(l.diag, "an aggregate can't stand here: {s}", .{try l.text(node)});
                } else {
                    Diag.refuse(l.diag, "zpq has no function {s}", .{read.call.name});
                }
                return .stop;
            },
            .condition => {
                if (node.kind == lp.LP_EXPR_CASE) {
                    // What follows its WHENs is in its place.
                    const case = node.u.case_;
                    for (tree.list(case.when_exprs), 0..) |part, i| if (i % 2 == 1) try tree.walk(part, l);
                    if (case.else_expr != null) try tree.walk(case.else_expr, l);
                    return .skip;
                }
                _ = lower.expression(node, 0) catch |err| {
                    if (err != error.UnexpectedChar) return .children;
                    _ = lower.predicate(node, 0) catch return .children;
                    Diag.refuse(l.diag, "`{s}` is a condition, and none can be a value yet: " ++
                        "write CASE WHEN ... THEN TRUE ELSE FALSE END", .{try l.text(node)});
                    return .stop;
                };
                return .skip;
            },
        }
    }

    fn text(l: *const Look, node: *const Node) ![]const u8 {
        return tree.readable(l.arena, l.memory, node, l.fields, l.scalars);
    }
};
