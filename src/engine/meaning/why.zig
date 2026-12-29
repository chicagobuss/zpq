//! Why there is no program for an expression, as a sentence, where the name of the error alone leads astray.

const std = @import("std");
const c = @import("../contract.zig");
const lp = @import("liteparser_c");
const bind = @import("bind.zig");
const tree = @import("tree.zig");
const Programs = @import("programs.zig").Programs;
const syntax = @import("../../core/expr/syntax.zig");
const Lower = @import("../../core/expr/sql_lower.zig").Lower;
const ast = @import("../../core/expr/ast.zig");
const Comparand = ast.Comparand;
const Operator = @import("../../core/filter/ast.zig").Operator;
const diag_mod = @import("../../core/diag.zig");
const Diag = diag_mod.Diag;

const Node = tree.Node;
const Walk = tree.Walk;

/// `fields` and `scalars`: what the slots in `node` stand for. Nothing is added to what `diag` already says.
pub fn say(diag: *Diag, arena: std.mem.Allocator, p: *const Programs, node: *Node, fields: c.Schema, scalars: c.Schema, err: anyerror) !void {
    if (diag.detail != .none) return;
    var look: Look = .{ .diag = diag, .arena = arena, .programs = p, .fields = fields, .scalars = scalars, .at = switch (err) {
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
    programs: *const Programs,
    fields: c.Schema,
    scalars: c.Schema,
    at: enum { function, condition },

    pub fn enter(l: *Look, node: *Node) anyerror!Walk {
        if (l.diag.detail != .none) return .stop;
        var lower: Lower = .{ .arena = l.arena, .lp_arena = l.programs.parse, .report = l.programs.report };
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
        return tree.readable(l.arena, l.programs.parse, node, l.fields, l.scalars);
    }
};

/// Two values that `op` doesn't compare. Nothing is added to what is said already.
pub fn incomparable(diag: ?*Diag, op: Operator, l: Unfit, r: Unfit) error{TypeMismatch} {
    const d = diag orelse return error.TypeMismatch;
    if (d.detail != .none) return error.TypeMismatch;
    var what: diag_mod.Text = .{};
    l.show(&what);
    for ([_][]const u8{ " ", op.text(), " " }) |part| what.append(part);
    r.show(&what);
    mismatch(d, what, l.is().instead(r.is()));
    return error.TypeMismatch;
}

/// A value whose type doesn't fit where it stands. A text that the query writes is shown as itself.
pub const Unfit = struct {
    meaning: c.Meaning,
    text: ?[]const u8 = null,

    fn show(one: Unfit, what: *diag_mod.Text) void {
        const text = one.text orelse return appendType(what, one.meaning);
        for ([_][]const u8{ "'", text, "'" }) |part| what.append(part);
    }

    fn is(one: Unfit) Comparand {
        return .ofMeaning(one.meaning);
    }
};

pub fn unfitOperands(d: *Diag, op: ast.Op, l: Unfit, r: Unfit) void {
    var what: diag_mod.Text = .{};
    l.show(&what);
    for ([_][]const u8{ " ", op.text(), " " }) |part| what.append(part);
    r.show(&what);
    mismatch(d, what, Comparand.arithmetic(op, l.is(), r.is()));
}

pub fn unfitSigned(d: *Diag, sign: []const u8, x: Unfit) void {
    var what: diag_mod.Text = .of(sign);
    x.show(&what);
    mismatch(d, what, Comparand.negation(x.is()));
}

/// `name` as the parser calls it, so also a CAST's.
pub fn unfitCall(d: *Diag, name: []const u8, args: []const Unfit) void {
    const func = syntax.resolveFunc(name) orelse
        if (std.ascii.eqlIgnoreCase(name, "concat")) ast.Func.concat_ws else return;
    var what: diag_mod.Text = .{};
    var unfit: ast.Unfit = .{};
    const target = func.castTarget();
    what.append(if (target == null) name else if (syntax.isTryCast(name)) "TRY_CAST" else "CAST");
    what.append("(");
    // The digits of a DECIMAL are arguments of its CAST.
    for (if (target == null) args else args[0..@min(1, args.len)], 0..) |arg, i| {
        if (i > 0) what.append(", ");
        arg.show(&what);
        unfit.add(arg.is(), arg.text != null, arg.meaning == .int and arg.meaning.lane() == .int);
    }
    if (target) |ty| for ([_][]const u8{ " AS ", ty }) |part| what.append(part);
    what.append(")");
    mismatch(d, what, unfit.hint(func));
}

/// The values of a CASE without its NULLs. Nothing is said if they go together.
pub fn unfitBranches(d: *Diag, values: []const Unfit) void {
    var int96, var uuid = .{ false, false };
    for (values) |one| {
        if (one.meaning == .interval) return mismatch(d, .of("CASE with INTERVAL"), Comparand.interval_hint);
        if (one.meaning == .float_list) return mismatch(d, .of("CASE with list"), Comparand.list_hint);
        if (one.meaning == .int96) int96 = true;
        if (one.meaning == .uuid) uuid = true;
    }
    for (values) |one| {
        const first = values[0];
        if (int96 and one.meaning != .int96) {
            var what: diag_mod.Text = .of("CASE mixes INT96 and ");
            one.show(&what);
            return mismatch(d, what, "");
        }
        if (uuid and one.meaning != .uuid) return mismatch(d, .of("CASE mixes UUID with another type"), "use CAST(u AS VARCHAR)");
        if ((first.is().isTime() or one.is().isTime()) and !std.meta.eql(first.meaning, one.meaning))
            return mismatch(d, .of("CASE branches have different temporal types"), "");
    }
}

fn mismatch(d: *Diag, what: diag_mod.Text, hint: []const u8) void {
    d.detail = .{ .type_mismatch = .{ .what = what, .hint = hint } };
}

/// The type as a query writes it, with what tells it from others of that name.
pub fn appendType(what: *diag_mod.Text, meaning: c.Meaning) void {
    what.append(meaning.name());
    var buf: [16]u8 = undefined;
    switch (meaning) {
        .decimal => |d| what.append(std.fmt.bufPrint(&buf, "({d},{d})", .{ d.precision, d.scale }) catch unreachable),
        .time, .timestamp => |clock| {
            what.append(switch (clock.unit) {
                .millis => if (meaning == .timestamp) "_MS" else "",
                .micros => "",
                .nanos => "_NS",
            });
            if (clock.utc) what.append(" WITH TIME ZONE");
        },
        else => {},
    }
}
