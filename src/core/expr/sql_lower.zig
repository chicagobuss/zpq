//! Copy the SQL parser's borrowed C nodes into owned, schema-independent syntax.
const std = @import("std");
const build_options = @import("build_options");
const ast = @import("ast.zig");
const Report = @import("../remote_url.zig").Report;
const Diag = @import("../diag.zig").Diag;
const c = @import("liteparser_c");
const syntax = @import("syntax.zig");
const parser = @import("parser.zig");
const constants = @import("../filter/constants.zig");
const limits = @import("../limits.zig");
const filter = @import("../filter/ast.zig");
const metadata = @import("../parquet/metadata.zig");
const lits = @import("sql_literals.zig");
const Error = parser.Error || error{ SqlParseError, UnparseError, BadInterval, IntervalNotSupported, ExpressionInPredicate, WrongArity, UnsupportedColumnType, ModuloNotSupported };

/// Whether `node` reads a column anywhere beneath it.
pub fn readsColumn(node: *const c.LpNode) !bool {
    const Find = struct {
        hit: bool = false,
        fn enter(v: [*c]c.LpVisitor, x: [*c]c.LpNode) callconv(.c) c_int {
            if (x.*.kind != c.LP_EXPR_COLUMN_REF) return 0;
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            self.hit = true;
            return 2;
        }
    };
    var find: Find = .{};
    var visitor: c.LpVisitor = .{ .user_data = &find, .enter = Find.enter, .leave = null };
    if (c.lp_ast_walk(@constCast(node), &visitor) != 0) return error.OutOfMemory;
    return find.hit;
}

/// Whether `node` contains an `LP_EXPR_INTERVAL` anywhere beneath it (or is one).
fn hasInterval(node: *const c.LpNode) !bool {
    const Find = struct {
        hit: bool = false,
        fn enter(v: [*c]c.LpVisitor, x: [*c]c.LpNode) callconv(.c) c_int {
            if (x.*.kind != c.LP_EXPR_INTERVAL) return 0;
            const self: *@This() = @ptrCast(@alignCast(v.*.user_data));
            self.hit = true;
            return 2;
        }
    };
    var find: Find = .{};
    var visitor: c.LpVisitor = .{ .user_data = &find, .enter = Find.enter, .leave = null };
    if (c.lp_ast_walk(@constCast(node), &visitor) != 0) return error.OutOfMemory;
    return find.hit;
}

pub const Lower = struct {
    arena: std.mem.Allocator,
    lp_arena: *c.arena_t,
    /// Where it is said what is the matter, beside the error.
    report: Report = .{},
    diag: ?*Diag = null,
    hidden: std.ArrayList(*const c.LpNode) = .empty,
    rows: std.ArrayList(syntax.RowKey) = .empty,

    fn refuseInterval(self: *const Lower) error{IntervalNotSupported} {
        self.report.print("sql: INTERVAL is supported only added to or subtracted from a DATE or TIMESTAMP\n", .{});
        return error.IntervalNotSupported;
    }

    fn copy(self: *Lower, text: []const u8) ![]const u8 {
        return self.arena.dupe(u8, text);
    }

    /// Identifiers use the metadata resolver's quoted-path representation, never an expression parser.
    pub fn name(self: *Lower, node: *const c.LpNode) ![]const u8 {
        if (node.kind != c.LP_EXPR_COLUMN_REF) return error.ExpressionInPredicate;
        const col = node.u.column_ref;
        var parts: std.ArrayList([]const u8) = .empty;
        if (col.schema) |v| try parts.append(self.arena, std.mem.span(v));
        if (col.table) |v| try parts.append(self.arena, std.mem.span(v));
        try parts.append(self.arena, std.mem.span(col.column));
        // Bare a.b still prefers a top-level column so named. Quoted segments force the nested path.
        return if (col.quoted == 0) std.mem.join(self.arena, ".", parts.items) else metadata.quotePath(self.arena, parts.items);
    }

    fn ptr(self: *Lower, node: *const c.LpNode, depth: u32) Error!*const syntax.Expr {
        const out = try self.arena.create(syntax.Expr);
        out.* = try self.expression(node, depth);
        return out;
    }

    const Binary = struct {
        op: ast.Op,
        left: ?*const c.LpNode,
        right: ?*const c.LpNode,
    };

    fn binary(node: *const c.LpNode) Error!?Binary {
        if (node.kind == c.LP_EXPR_BINARY_OP) return .{
            .op = switch (node.u.binary.op) {
                c.LP_OP_ADD => .add,
                c.LP_OP_SUB => .sub,
                c.LP_OP_MUL => .mul,
                c.LP_OP_DIV => .div,
                c.LP_OP_CONCAT => .concat,
                c.LP_OP_MOD => .mod,
                else => return error.UnexpectedChar,
            },
            .left = node.u.binary.left,
            .right = node.u.binary.right,
        };
        if (node.kind != c.LP_EXPR_FUNCTION) return null;
        const f = node.u.function;
        if (f.args.count != 2 or f.over != null or f.distinct != 0 or f.filter != null or f.order_by.count != 0)
            return null;
        const name_ = std.mem.span(f.name);
        const op: ast.Op = if (std.mem.eql(u8, name_, "//") or
            std.mem.eql(u8, name_, "\"//\"")) .intdiv else if (std.ascii.eqlIgnoreCase(name_, "mod")) .mod else return null;
        return .{ .op = op, .left = f.args.items[0], .right = f.args.items[1] };
    }

    fn binarySpine(self: *Lower, root: *const c.LpNode, initial_depth: u32) Error!syntax.Expr {
        const Frame = struct {
            bin: Binary,
            left: *syntax.Expr,
            right: ?*syntax.Expr = null,
            depth: u32,
        };
        var frames: std.ArrayList(Frame) = .empty;
        defer frames.deinit(self.arena);
        var node = root;
        var depth = initial_depth;
        while (true) {
            if (depth > parser.MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
            if (node.kind == c.LP_EXPR_BINARY_OP and try hasInterval(node) and !(try readsColumn(node))) {
                const folded_val = self.constant(node) catch |err| switch (err) {
                    error.NullConstant => null,
                    error.BadValue, error.BadInterval, error.IntervalNotSupported, error.OutOfMemory => |e| return e,
                };
                if (folded_val) |cv| {
                    var result: syntax.Expr = switch (cv) {
                        .timestamp => |m| blk: {
                            const args = try self.arena.alloc(*const syntax.Expr, 1);
                            const str = try self.arena.create(syntax.Expr);
                            str.* = .{ .string = try lits.formatTimestamp(self.arena, m) };
                            args[0] = str;
                            break :blk .{ .call = .{ .name = "cast$timestamp", .args = args } };
                        },
                        .interval => return self.refuseInterval(),
                        else => return error.BadValue,
                    };
                    while (frames.items.len != 0) {
                        const frame = &frames.items[frames.items.len - 1];
                        if (frame.right) |right| {
                            right.* = result;
                            result = .{ .binary = .{ .op = frame.bin.op, .left = frame.left, .right = right } };
                            _ = frames.pop();
                        } else {
                            frame.left.* = result;
                            node = frame.bin.right orelse return error.SqlParseError;
                            frame.right = try self.arena.create(syntax.Expr);
                            depth = frame.depth + 1;
                            break;
                        }
                    } else return result;
                    continue;
                }
            }
            if (try binary(node)) |bin| {
                const left_node = bin.left orelse return error.SqlParseError;
                const left = try self.arena.create(syntax.Expr);
                try frames.append(self.arena, .{ .bin = bin, .left = left, .depth = depth });
                node = left_node;
                depth += 1;
                continue;
            }
            var result = try self.expression(node, depth);
            while (frames.items.len != 0) {
                const frame = &frames.items[frames.items.len - 1];
                if (frame.right) |right| {
                    right.* = result;
                    result = .{ .binary = .{ .op = frame.bin.op, .left = frame.left, .right = right } };
                    _ = frames.pop();
                } else {
                    frame.left.* = result;
                    node = frame.bin.right orelse return error.SqlParseError;
                    frame.right = try self.arena.create(syntax.Expr);
                    depth = frame.depth + 1;
                    break;
                }
            } else return result;
        }
    }

    pub fn expression(self: *Lower, node: *const c.LpNode, depth: u32) Error!syntax.Expr {
        if (depth > parser.MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
        return switch (node.kind) {
            c.LP_RESULT_COLUMN => self.expression(node.u.result_column.expr orelse return error.SqlParseError, depth),
            c.LP_EXPR_COLUMN_REF => .{ .column = try self.name(node) },
            c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT => .{ .number = .{
                .token = try self.copy(std.mem.span(node.u.literal.value)),
                .floating = node.kind == c.LP_EXPR_LITERAL_FLOAT,
            } },
            c.LP_EXPR_LITERAL_STRING => .{ .string = try self.copy(std.mem.span(node.u.literal.value)) },
            c.LP_EXPR_LITERAL_NULL => .null_,
            c.LP_EXPR_LITERAL_BOOL => .{ .bool_ = std.ascii.eqlIgnoreCase(std.mem.span(node.u.literal.value), "true") },
            c.LP_EXPR_UNARY_OP => switch (node.u.unary.op) {
                c.LP_UOP_MINUS => .{ .negate = try self.ptr(node.u.unary.operand orelse return error.SqlParseError, depth + 1) },
                c.LP_UOP_PLUS => .{ .plus = try self.ptr(node.u.unary.operand orelse return error.SqlParseError, depth + 1) },
                else => error.UnexpectedChar,
            },
            c.LP_EXPR_BINARY_OP => self.binarySpine(node, depth),
            c.LP_EXPR_FUNCTION => blk: {
                const f = node.u.function;
                const name_ = std.mem.span(f.name);
                // The parser represents integer division and modulo calls as binary expressions here.
                if (try binary(node) != null) break :blk try self.binarySpine(node, depth);
                if (try self.sugarCall(f, name_, depth)) |rewritten| break :blk rewritten;
                if (parser.resolveFunc(name_) != null) {
                    if (f.order_by.count != 0) return error.ExpectedRParen;
                    if (f.filter != null) return error.TrailingTokens;
                }
                // Unknown functions refuse in the schema binder, after input errors, as the fragment route does.
                const args = try self.arena.alloc(*const syntax.Expr, if (parser.resolveFunc(name_) != null) @intCast(f.args.count) else 0);
                for (args, 0..) |*out, i| out.* = try self.ptr(f.args.items[i] orelse return error.SqlParseError, depth + 1);
                break :blk .{ .call = .{ .name = try self.copy(name_), .args = args } };
            },
            c.LP_EXPR_CASE => blk: {
                const cs = node.u.case_;
                if (@mod(cs.when_exprs.count, 2) != 0) return error.UnsupportedCase;
                const whens = try self.arena.alloc(syntax.Expr.When, @intCast(@divExact(cs.when_exprs.count, 2)));
                for (whens, 0..) |*w, i| {
                    const when = cs.when_exprs.items[i * 2] orelse return error.SqlParseError;
                    w.* = .{
                        // `CASE x WHEN v` is `CASE WHEN x = v`: a column against a literal, as a predicate is.
                        .cond = if (cs.operand) |operand_node| .{ .comparison = .{
                            .operand = self.operand(operand_node) catch return error.UnsupportedCase,
                            .op = .Eq,
                            .value = try self.literal(when),
                        } } else try self.caseCondition(when, depth),
                        .then = try self.nullable(cs.when_exprs.items[i * 2 + 1], depth + 1),
                    };
                }
                break :blk .{ .case_ = .{ .whens = whens, .else_ = try self.nullable(cs.else_expr, depth + 1) } };
            },
            c.LP_EXPR_CAST => if (numericTarget(node.u.cast.type_name, node.u.cast.is_try != 0)) |target| try self.castCall(node, target, depth) else try self.unsupportedCast(node, depth),
            c.LP_EXPR_INTERVAL => blk: {
                const cv = self.constant(node) catch |err| switch (err) {
                    error.NullConstant => return self.refuseInterval(),
                    error.BadValue, error.BadInterval, error.IntervalNotSupported, error.OutOfMemory => |e| return e,
                };
                const iv = switch (cv) {
                    .interval => |v| v,
                    else => return self.refuseInterval(),
                };
                const args = try self.arena.alloc(*const syntax.Expr, 3);
                for ([_]i64{ iv.months, iv.days, iv.micros }, 0..) |part, i| {
                    const num = try self.arena.create(syntax.Expr);
                    num.* = .{ .number = .{ .token = try std.fmt.allocPrint(self.arena, "{d}", .{part}), .floating = false } };
                    args[i] = num;
                }
                break :blk .{ .call = .{ .name = "interval$", .args = args } };
            },
            else => error.UnexpectedChar,
        };
    }

    /// The condition of a CASE at `depth`: a predicate one level below it, so the two trees share one count. A CASE with
    /// no level left below it is nested too deep as an expression, not as a filter.
    fn caseCondition(self: *Lower, node: *const c.LpNode, depth: u32) Error!syntax.Predicate {
        if (depth + 1 > parser.MAX_EXPR_DEPTH) return error.ExpressionTooDeep;
        return self.predicate(node, depth + 1);
    }

    /// A function that is a spelling of a CASE, which the binder, the batch evaluator and every strategy already run:
    /// `nullif(x, v)` is `CASE WHEN x = v THEN NULL ELSE x END`.
    fn sugarCall(self: *Lower, f: anytype, func: []const u8, depth: u32) Error!?syntax.Expr {
        if (std.ascii.eqlIgnoreCase(func, "if")) {
            if (f.args.count != 3) return error.WrongArity;
            if (f.over != null or f.distinct != 0 or f.filter != null or f.order_by.count != 0) return error.ExpectedRParen;
            const whens = try self.arena.alloc(syntax.Expr.When, 1);
            whens[0] = .{ .cond = try self.caseCondition(f.args.items[0] orelse return error.SqlParseError, depth), .then = try self.nullable(f.args.items[1], depth + 1) };
            return .{ .case_ = .{ .whens = whens, .else_ = try self.nullable(f.args.items[2], depth + 1) } };
        }
        const is_concat = std.ascii.eqlIgnoreCase(func, "concat");
        const is_ifnull = std.ascii.eqlIgnoreCase(func, "ifnull");
        const part = datePartAlias(func);
        if (!is_concat and !is_ifnull and part == null and !std.ascii.eqlIgnoreCase(func, "nullif")) return null;
        if (f.over != null or f.distinct != 0 or f.filter != null or f.order_by.count != 0) return error.ExpectedRParen;
        if (part) |part_name| {
            if (f.args.count != 1) return error.WrongArity;
            const args = try self.arena.alloc(*const syntax.Expr, 2);
            const text = try self.arena.create(syntax.Expr);
            text.* = .{ .string = part_name };
            args[0] = text;
            args[1] = try self.ptr(f.args.items[0] orelse return error.SqlParseError, depth + 1);
            return .{ .call = .{ .name = "date_part", .args = args } };
        }
        if (is_concat) return try self.concatCall(f, depth);
        if (f.args.count != 2) return error.WrongArity;
        if (is_ifnull) {
            const args = try self.arena.alloc(*const syntax.Expr, 2);
            for (args, 0..) |*out, i| out.* = try self.ptr(f.args.items[i] orelse return error.SqlParseError, depth + 1);
            return .{ .call = .{ .name = "coalesce", .args = args } };
        }
        const arg_node: *const c.LpNode = f.args.items[0] orelse return error.SqlParseError;
        const other: *const c.LpNode = f.args.items[1] orelse return error.SqlParseError;
        if (arg_node.kind == c.LP_EXPR_LITERAL_NULL) {
            _ = try self.side(other, depth + 1);
            return .null_;
        }
        const value = try self.ptr(arg_node, depth + 1);
        if (other.kind == c.LP_EXPR_LITERAL_NULL) return value.*;
        const whens = try self.arena.alloc(syntax.Expr.When, 1);
        const condition: syntax.Predicate = if (other.kind == c.LP_EXPR_LITERAL_STRING) blk: {
            if (self.operand(arg_node)) |column|
                break :blk .{ .comparison = .{ .operand = column, .op = .Eq, .value = try self.literal(other) } }
            else |_|
                break :blk .{ .expr_compare = .{ .left = value, .op = .Eq, .right = try self.ptr(other, depth + 1) } };
        } else .{ .expr_compare = .{ .left = value, .op = .Eq, .right = try self.ptr(other, depth + 1) } };
        whens[0] = .{ .cond = condition, .then = null };
        return .{ .case_ = .{ .whens = whens, .else_ = value } };
    }

    /// The part `year(x)`, `month(x)`, ... name: each is `date_part('<part>', x)`, which DuckDB answers as a BIGINT too.
    fn datePartAlias(func: []const u8) ?[]const u8 {
        const aliases = [_]struct { name: []const u8, part: []const u8 }{
            .{ .name = "year", .part = "year" },
            .{ .name = "quarter", .part = "quarter" },
            .{ .name = "month", .part = "month" },
            .{ .name = "week", .part = "week" },
            .{ .name = "weekofyear", .part = "week" },
            .{ .name = "day", .part = "day" },
            .{ .name = "dayofmonth", .part = "day" },
            .{ .name = "hour", .part = "hour" },
            .{ .name = "minute", .part = "minute" },
            .{ .name = "second", .part = "second" },
            .{ .name = "dayofweek", .part = "dow" },
            .{ .name = "isodow", .part = "isodow" },
            .{ .name = "dayofyear", .part = "doy" },
        };
        for (aliases) |a| if (std.ascii.eqlIgnoreCase(func, a.name)) return a.part;
        return null;
    }

    /// `concat(a, b, ...)` joins its arguments and reads a NULL as the empty text (unlike `||`, where it makes the result
    /// NULL). Keep it as a `concat` call so the binder maps it straight to `concat_ws('', ...)` in one buffered loop
    /// instead of per-argument `coalesce`.
    fn concatCall(self: *Lower, f: anytype, depth: u32) Error!syntax.Expr {
        if (f.args.count == 0) return error.WrongArity;
        const args = try self.arena.alloc(*const syntax.Expr, @intCast(f.args.count));
        for (args, 0..) |*out, i| {
            out.* = try self.ptr(f.args.items[i] orelse return error.SqlParseError, depth + 1);
        }
        return .{ .call = .{ .name = "concat", .args = args } };
    }

    /// What a cast to a number or a DATE is called to the binder, and a DECIMAL's precision and scale.
    const CastTarget = struct { name: []const u8, precision: u8 = 0, scale: u8 = 0, lenient: bool = false };

    /// `CAST(x AS type)` for the types zpq casts to: the integers, DOUBLE, DECIMAL(p, s), DATE and TIMESTAMP, by every
    /// spelling DuckDB has for them. Anything else (FLOAT, UBIGINT, TIMESTAMPTZ, ...) is no cast zpq makes, and refuses.
    fn numericTarget(type_name: ?[*:0]const u8, lenient: bool) ?CastTarget {
        var target = numericTargetOf(std.mem.span(type_name orelse return null)) orelse return null;
        target.lenient = lenient;
        return target;
    }

    fn numericTargetOf(t: []const u8) ?CastTarget {
        const open = std.mem.indexOfScalar(u8, t, '(') orelse t.len;
        var buf: [32]u8 = undefined;
        const base = std.mem.trim(u8, t[0..open], " ");
        if (base.len > buf.len) return null;
        const upper = std.ascii.upperString(&buf, base);
        const names = [_]struct { spelling: []const u8, name: []const u8 }{
            .{ .spelling = "TINYINT", .name = "cast$tinyint" },
            .{ .spelling = "INT1", .name = "cast$tinyint" },
            .{ .spelling = "SMALLINT", .name = "cast$smallint" },
            .{ .spelling = "INT2", .name = "cast$smallint" },
            .{ .spelling = "SHORT", .name = "cast$smallint" },
            .{ .spelling = "INTEGER", .name = "cast$integer" },
            .{ .spelling = "INT", .name = "cast$integer" },
            .{ .spelling = "INT4", .name = "cast$integer" },
            .{ .spelling = "SIGNED", .name = "cast$integer" },
            .{ .spelling = "BIGINT", .name = "cast$bigint" },
            .{ .spelling = "INT8", .name = "cast$bigint" },
            .{ .spelling = "LONG", .name = "cast$bigint" },
            .{ .spelling = "DOUBLE", .name = "cast$double" },
            .{ .spelling = "DOUBLE PRECISION", .name = "cast$double" },
            .{ .spelling = "FLOAT8", .name = "cast$double" },
            .{ .spelling = "VARCHAR", .name = "cast$varchar" },
            .{ .spelling = "TEXT", .name = "cast$varchar" },
            .{ .spelling = "STRING", .name = "cast$varchar" },
            .{ .spelling = "DATE", .name = "cast$date" },
            .{ .spelling = "TIMESTAMP", .name = "cast$timestamp" },
            .{ .spelling = "DATETIME", .name = "cast$timestamp" },
            .{ .spelling = "BOOLEAN", .name = "cast$boolean" },
            .{ .spelling = "BOOL", .name = "cast$boolean" },
        };
        for (names) |n| if (std.mem.eql(u8, upper, n.spelling)) return .{ .name = n.name };
        if (!std.mem.eql(u8, upper, "DECIMAL") and !std.mem.eql(u8, upper, "NUMERIC") and !std.mem.eql(u8, upper, "DEC"))
            return null;
        // DECIMAL alone is DECIMAL(18, 3), DECIMAL(p) is DECIMAL(p, 0).
        if (open == t.len) return .{ .name = "cast$decimal", .precision = 18, .scale = 3 };
        const close = std.mem.indexOfScalar(u8, t, ')') orelse return null;
        var parts = std.mem.splitScalar(u8, t[open + 1 .. close], ',');
        const p = std.fmt.parseInt(u8, std.mem.trim(u8, parts.next() orelse return null, " "), 10) catch return null;
        const sc = if (parts.next()) |text| std.fmt.parseInt(u8, std.mem.trim(u8, text, " "), 10) catch return null else 0;
        if (parts.next() != null) return null;
        return .{ .name = "cast$decimal", .precision = p, .scale = sc };
    }

    fn castCall(self: *Lower, node: *const c.LpNode, target: CastTarget, depth: u32) Error!syntax.Expr {
        const decimal = target.precision != 0;
        const args = try self.arena.alloc(*const syntax.Expr, if (decimal) 3 else 1);
        args[0] = try self.ptr(node.u.cast.expr orelse return error.SqlParseError, depth + 1);
        const call_name = if (target.lenient) try std.fmt.allocPrint(self.arena, "try_{s}", .{target.name}) else target.name;
        if (decimal) for ([_]u8{ target.precision, target.scale }, 1..) |v, i| {
            const digits = try self.arena.create(syntax.Expr);
            digits.* = .{ .number = .{ .token = try std.fmt.allocPrint(self.arena, "{d}", .{v}), .floating = false } };
            args[i] = digits;
        };
        return .{ .call = .{ .name = call_name, .args = args } };
    }

    fn unsupportedCast(self: *Lower, node: *const c.LpNode, depth: u32) Error!syntax.Expr {
        const lenient = node.u.cast.is_try != 0;
        const args = try self.arena.alloc(*const syntax.Expr, 2);
        args[0] = try self.ptr(node.u.cast.expr orelse return error.SqlParseError, depth + 1);
        const type_name = try self.arena.create(syntax.Expr);
        type_name.* = .{ .string = try self.arena.dupe(u8, std.mem.span(node.u.cast.type_name orelse return error.SqlParseError)) };
        args[1] = type_name;
        return .{ .call = .{ .name = if (lenient) "TRY_CAST" else "CAST", .args = args } };
    }

    fn nullable(self: *Lower, node: ?*c.LpNode, depth: u32) !?*const syntax.Expr {
        const n = node orelse return null;
        return if (n.kind == c.LP_EXPR_LITERAL_NULL) null else try self.ptr(n, depth);
    }

    fn operand(self: *Lower, node: *const c.LpNode) !syntax.Operand {
        if (node.kind == c.LP_EXPR_BINARY_OP and node.u.binary.op == c.LP_OP_MOD)
            return error.ModuloNotSupported;
        if (node.kind == c.LP_EXPR_COLUMN_REF) return .{ .column = try self.name(node) };
        if (node.kind == c.LP_EXPR_FUNCTION) {
            const f = node.u.function;
            if (std.ascii.eqlIgnoreCase(std.mem.span(f.name), "make_date") and f.args.count == 1)
                return .{ .column = try self.name(f.args.items[0] orelse return error.BadOperator), .make_date = true };
        }
        return error.ExpressionInPredicate;
    }

    /// Keep column leaves for pruning and set lookup. Other left sides use expression comparisons.
    fn leafOperand(self: *Lower, node: *const c.LpNode) Error!?syntax.Operand {
        return self.operand(node) catch |err| switch (err) {
            error.ExpressionInPredicate, error.ModuloNotSupported => null,
            else => |e| return e,
        };
    }

    /// Only a standalone literal is spelled for the shared exact/temporal value converters; no query is rebuilt. A
    /// constant (`CAST('1998-09-02' AS date)`, `0.06 - 0.01`) is folded to the literal it equals first, a typed one
    /// spelled `DATE '..'` so the filter binder compares it with the column's own kind.
    fn literal(self: *Lower, node: *const c.LpNode) !syntax.Literal {
        return (try self.literalOrNull(node)) orelse error.BadValue;
    }

    fn sqlIntOrNumber(text: []const u8) syntax.Literal {
        return if (std.fmt.parseInt(i64, text, 10)) |_| .{ .sql_int = text } else |_| .{ .sql_number = text };
    }

    /// `literal`, or null for a constant DuckDB makes NULL (`TRY_CAST('2024-13-01' AS DATE)`), which no filter literal
    /// spells: a comparison binds that side as the expression it is instead.
    fn literalOrNull(self: *Lower, node: *const c.LpNode) !?syntax.Literal {
        switch (node.kind) {
            c.LP_EXPR_FLAG_TOKEN => return .{ .flag = try self.copy(std.mem.span(node.u.literal.value)) },
            c.LP_EXPR_LITERAL_NULL => return .sql_null,
            c.LP_EXPR_LITERAL_BOOL => return .{
                .sql_bool = std.ascii.eqlIgnoreCase(std.mem.span(node.u.literal.value), "true"),
            },
            c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT, c.LP_EXPR_LITERAL_STRING => {},
            c.LP_EXPR_UNARY_OP => {
                if (node.u.unary.op != c.LP_UOP_MINUS and node.u.unary.op != c.LP_UOP_PLUS) return error.BadValue;
                const value: *const c.LpNode = node.u.unary.operand orelse return error.BadValue;
                if (value.kind != c.LP_EXPR_LITERAL_INT and value.kind != c.LP_EXPR_LITERAL_FLOAT) return self.folded(node);
            },
            c.LP_EXPR_BINARY_OP, c.LP_EXPR_CAST, c.LP_EXPR_INTERVAL => return self.folded(node),
            else => return error.BadValue,
        }
        const value = c.lp_ast_to_sql(@constCast(node), self.lp_arena);
        if (value == null) return error.UnparseError;
        const text = try self.copy(std.mem.span(value));
        return switch (node.kind) {
            c.LP_EXPR_LITERAL_STRING => .{ .sql_string = text },
            c.LP_EXPR_LITERAL_FLOAT => .{ .sql_number = text },
            c.LP_EXPR_LITERAL_INT => sqlIntOrNumber(text),
            c.LP_EXPR_UNARY_OP => if (node.u.unary.operand.*.kind == c.LP_EXPR_LITERAL_INT)
                sqlIntOrNumber(text)
            else
                .{ .sql_number = text },
            else => unreachable,
        };
    }

    /// An integer constant's DuckDB type: INTEGER, BIGINT or HUGEINT.
    const Width = enum {
        i32,
        i64,
        i128,

        /// The narrowest type holding `v`, as DuckDB types an integer literal, signed ones after their sign.
        fn of(v: i128) Width {
            if (v >= std.math.minInt(i32) and v <= std.math.maxInt(i32)) return .i32;
            if (v >= std.math.minInt(i64) and v <= std.math.maxInt(i64)) return .i64;
            return .i128;
        }

        fn holds(self: Width, v: i128) bool {
            return switch (self) {
                .i32 => v >= std.math.minInt(i32) and v <= std.math.maxInt(i32),
                .i64 => v >= std.math.minInt(i64) and v <= std.math.maxInt(i64),
                .i128 => true,
            };
        }
    };

    /// A constant tree's value. Integers keep DuckDB's width (INTEGER, BIGINT, HUGEINT) so an overflow DuckDB would
    /// raise is refused here, not folded to a value; a number with a fraction is an exact decimal; `%` is no operator
    /// here and refuses.
    const ConstError = error{ BadValue, BadInterval, IntervalNotSupported, NullConstant, OutOfMemory };

    const Const = union(enum) {
        int: struct { v: i128, width: Width },
        dec: lits.Dec,
        text: []const u8,
        date: lits.Moment,
        timestamp: lits.Moment,
        interval: lits.Interval,
        /// `CAST(.. AS DECIMAL(p, s))`: the value at its scale.
        typed_dec: struct { v: lits.Dec, precision: u8 },
        /// `CAST(.. AS BIGINT)` and the other integer types, the unsigned ones too.
        typed_int: struct { v: i128, type: IntType },
        /// `CAST(1.5e0 AS DOUBLE)`: the literal as written.
        double: []const u8,
        boolean: bool,
    };
    const IntType = ast.IntType;

    fn number(c_: Const) ?lits.Dec {
        return switch (c_) {
            .int => |i| .{ .mant = i.v, .scale = 0 },
            .dec => |d| d,
            else => null,
        };
    }

    /// The value of a constant tree. The tree is as deep as the query writes it, so it is folded from a stack of the
    /// operations still waiting for an operand, in memory, never by recursion: the left operand before the right, and an
    /// error is the first the evaluation order would raise.
    pub fn constant(self: *Lower, root: *const c.LpNode) ConstError!Const {
        const Op = struct { node: *const c.LpNode, step: u2 = 0, left: Const = undefined };
        var waiting: std.ArrayList(Op) = .empty;
        defer waiting.deinit(self.arena);
        try waiting.append(self.arena, .{ .node = root });
        var value: Const = undefined; // what the operand just folded came to
        while (waiting.items.len != 0) {
            const at = waiting.items.len - 1;
            const node = waiting.items[at].node;
            const step = waiting.items[at].step;
            switch (node.kind) {
                c.LP_EXPR_LITERAL_INT => {
                    const token = std.mem.span(node.u.literal.value);
                    value = if (std.fmt.parseInt(i128, token, 10)) |v| .{ .int = .{ .v = v, .width = Width.of(v) } } else |_| .{
                        .dec = lits.Dec.parse(token, false) orelse return error.BadValue,
                    };
                    _ = waiting.pop();
                },
                c.LP_EXPR_LITERAL_FLOAT => {
                    // An exponent makes a DOUBLE, whose arithmetic this does not fold: the comparison binds as the
                    // expression it is, which computes it as DuckDB does.
                    if (std.mem.indexOfAny(u8, std.mem.span(node.u.literal.value), "eE") != null) return error.NullConstant;
                    value = .{ .dec = lits.Dec.parse(std.mem.span(node.u.literal.value), false) orelse return error.BadValue };
                    _ = waiting.pop();
                },
                c.LP_EXPR_LITERAL_STRING => {
                    value = .{ .text = std.mem.span(node.u.literal.value) };
                    _ = waiting.pop();
                },
                c.LP_EXPR_INTERVAL => {
                    const amt: *const c.LpNode = node.u.interval.amount orelse return error.BadInterval;
                    const text = switch (amt.kind) {
                        c.LP_EXPR_LITERAL_STRING, c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT => std.mem.span(amt.u.literal.value),
                        else => {
                            self.report.print("sql: INTERVAL takes a literal amount; an expression is not folded\n", .{});
                            return error.IntervalNotSupported;
                        },
                    };
                    const unit: ?[]const u8 = if (node.u.interval.unit) |u| std.mem.span(u) else null;
                    var report: lits.Report = .{};
                    const iv = lits.parseInterval(text, unit, &report) catch |err| {
                        if (report.len > 0) self.report.print("sql: {s}\n", .{report.text()});
                        return err;
                    };
                    value = .{ .interval = iv };
                    _ = waiting.pop();
                },
                // A NULL under a cast or an operator: the comparison binds as the expression it is, at its type.
                c.LP_EXPR_LITERAL_NULL => return error.NullConstant,
                c.LP_EXPR_UNARY_OP, c.LP_EXPR_CAST => if (try self.castLiteral(node)) |cast| {
                    value = cast;
                    _ = waiting.pop();
                } else if (step == 0) {
                    waiting.items[at].step = 1;
                    const inner = if (node.kind == c.LP_EXPR_CAST) node.u.cast.expr else node.u.unary.operand;
                    try waiting.append(self.arena, .{ .node = inner orelse return error.BadValue });
                } else {
                    value = if (node.kind == c.LP_EXPR_CAST) try self.castConstant(node, value) else try self.signed(node.u.unary.op, value);
                    _ = waiting.pop();
                },
                c.LP_EXPR_BINARY_OP => switch (step) {
                    0 => {
                        const op = node.u.binary.op;
                        // A quotient is a DOUBLE, whose arithmetic is the expression's.
                        if (op == c.LP_OP_DIV) return error.NullConstant;
                        if (op != c.LP_OP_ADD and op != c.LP_OP_SUB and op != c.LP_OP_MUL) return error.BadValue;
                        waiting.items[at].step = 1;
                        try waiting.append(self.arena, .{ .node = node.u.binary.left orelse return error.BadValue });
                    },
                    1 => {
                        waiting.items[at].step = 2;
                        waiting.items[at].left = value;
                        try waiting.append(self.arena, .{ .node = node.u.binary.right orelse return error.BadValue });
                    },
                    else => {
                        value = try self.arithmetic(node.u.binary.op, waiting.items[at].left, value);
                        _ = waiting.pop();
                    },
                },
                else => return error.BadValue,
            }
        }
        return value;
    }

    /// Whether arithmetic over `v` is not folded: its type decides the result's, and where it overflows, so it binds as
    /// the expression it is.
    fn typed(v: Const) bool {
        return v == .typed_int or v == .typed_dec or v == .double;
    }

    /// A unary plus or minus of a folded number.
    fn signed(self: *const Lower, op: anytype, inner: Const) ConstError!Const {
        const negate = switch (op) {
            c.LP_UOP_MINUS => true,
            c.LP_UOP_PLUS => false,
            else => return error.BadValue,
        };
        if (inner == .interval) return self.refuseInterval();
        if (!negate) return switch (inner) {
            .int, .dec, .typed_int, .typed_dec, .double => inner,
            else => error.BadValue, // DuckDB's `+` takes no text, date or timestamp
        };
        if (typed(inner)) return error.NullConstant;
        return switch (inner) {
            // `-2147483648` is an INTEGER though `2147483648` is a BIGINT: the type follows the signed value.
            .int => |i| blk: {
                const v = std.math.negate(i.v) catch return error.BadValue;
                break :blk .{ .int = .{ .v = v, .width = Width.of(v) } };
            },
            .dec => |d| .{ .dec = .{ .mant = -d.mant, .scale = d.scale } },
            else => error.BadValue,
        };
    }

    /// `l + r`, `l - r` or `l * r` of two folded values.
    fn arithmetic(self: *const Lower, op: anytype, l: Const, r: Const) ConstError!Const {
        // `DATE - DATE` is the BIGINT number of days between them.
        if (op == c.LP_OP_SUB and l == .date and r == .date)
            return .{ .int = .{ .v = l.date.days - r.date.days, .width = .i64 } };
        if (l == .interval or r == .interval) {
            const sign: i64 = if (op == c.LP_OP_ADD) 1 else if (op == c.LP_OP_SUB) -1 else return self.refuseInterval();
            if ((l == .date or l == .timestamp) and r == .interval) {
                const base = if (l == .date) l.date else l.timestamp;
                const moved = lits.addInterval(base, r.interval, sign) orelse {
                    self.report.print("sql: the date arithmetic leaves TIMESTAMP's supported range\n", .{});
                    return error.BadValue;
                };
                return .{ .timestamp = moved };
            }
            if (op == c.LP_OP_ADD and l == .interval and (r == .date or r == .timestamp)) {
                const base = if (r == .date) r.date else r.timestamp;
                const moved = lits.addInterval(base, l.interval, 1) orelse {
                    self.report.print("sql: the date arithmetic leaves TIMESTAMP's supported range\n", .{});
                    return error.BadValue;
                };
                return .{ .timestamp = moved };
            }
            return self.refuseInterval();
        }
        if (typed(l) or typed(r)) return error.NullConstant;
        if (l == .int and r == .int) {
            const v = (switch (op) {
                c.LP_OP_ADD => std.math.add(i128, l.int.v, r.int.v),
                c.LP_OP_SUB => std.math.sub(i128, l.int.v, r.int.v),
                else => std.math.mul(i128, l.int.v, r.int.v),
            }) catch return error.BadValue;
            // The result type is the wider operand's: past it DuckDB raises an overflow error.
            const width: Width = @fromBackingInt(@intCast(@max(@backingInt(l.int.width), @backingInt(r.int.width))));
            if (!width.holds(v)) return error.BadValue;
            return .{ .int = .{ .v = v, .width = width } };
        }
        const x = number(l) orelse return error.BadValue;
        const y = number(r) orelse return error.BadValue;
        return .{ .dec = (switch (op) {
            c.LP_OP_ADD => x.add(y),
            c.LP_OP_SUB => x.sub(y),
            else => x.mul(y),
        }) orelse return error.BadValue };
    }

    /// The cast of a literal that only its own type takes: `CAST(-1.5e0 AS DOUBLE)`, `CAST(TRUE AS BOOLEAN)`.
    fn castLiteral(self: *Lower, node: *const c.LpNode) error{OutOfMemory}!?Const {
        if (node.kind != c.LP_EXPR_CAST or node.u.cast.is_try != 0 or node.u.cast.type_name == null) return null;
        const type_text = std.mem.trim(u8, std.mem.span(node.u.cast.type_name), " ");
        var child: *const c.LpNode = node.u.cast.expr orelse return null;
        if (child.kind == c.LP_EXPR_LITERAL_BOOL and std.ascii.eqlIgnoreCase(type_text, "BOOLEAN"))
            return .{ .boolean = std.ascii.eqlIgnoreCase(std.mem.span(child.u.literal.value), "true") };
        const minus = child.kind == c.LP_EXPR_UNARY_OP and child.u.unary.op == c.LP_UOP_MINUS;
        if (minus) child = child.u.unary.operand orelse return null;
        if (child.kind != c.LP_EXPR_LITERAL_FLOAT or !std.ascii.eqlIgnoreCase(type_text, "DOUBLE")) return null;
        const token = std.mem.span(child.u.literal.value);
        if (std.mem.indexOfAny(u8, token, "eE") == null) return null;
        return .{ .double = try std.fmt.allocPrint(self.arena, "{s}{s}", .{ if (minus) "-" else "", token }) };
    }

    /// `CAST(child AS type)` of the folded `child`.
    fn castConstant(self: *const Lower, node: *const c.LpNode, child: Const) ConstError!Const {
        const lenient = node.u.cast.is_try != 0;
        const type_text = std.mem.trim(u8, std.mem.span(node.u.cast.type_name orelse return error.BadValue), " ");
        const open = std.mem.indexOfScalar(u8, type_text, '(');
        const base = std.mem.trim(u8, type_text[0 .. open orelse type_text.len], " ");
        const is_date = std.ascii.eqlIgnoreCase(base, "date");
        const is_ms = std.ascii.eqlIgnoreCase(base, "timestamp_ms");
        if (is_date or is_ms or std.ascii.eqlIgnoreCase(base, "timestamp") or std.ascii.eqlIgnoreCase(base, "datetime")) {
            if (open != null) return error.BadValue;
            const at: lits.Moment = switch (child) {
                // A TRY_CAST of text that is no time is NULL, which no literal spells.
                .text => |t| lits.parseMoment(t, is_date) catch {
                    if (lenient) return error.NullConstant;
                    self.report.print("sql: invalid {s} literal '{s}'\n", .{ if (is_date) "DATE" else "TIMESTAMP", t });
                    return error.BadValue;
                },
                .date, .timestamp => |m| .{ .days = m.days, .micros = if (is_date) 0 else m.micros },
                else => return error.BadValue,
            };
            // A DATE past TIMESTAMP's range does not convert to one. Microseconds do not fit a TIMESTAMP_MS.
            if (!is_date and !lits.inTimestampRange(at)) return error.BadValue;
            if (is_ms and @mod(at.micros, 1000) != 0) return error.BadValue;
            return if (is_date) .{ .date = at } else .{ .timestamp = at };
        }
        if (std.ascii.eqlIgnoreCase(base, "timestamptz") or
            std.ascii.eqlIgnoreCase(base, "timestamptz_ns") or
            std.ascii.eqlIgnoreCase(base, "timestamp with time zone"))
        {
            self.report.print(
                "sql: zpq has no TIMESTAMPTZ literal; write a UTC TIMESTAMP without an offset, " ++
                    "e.g. TIMESTAMP '2024-01-05 00:00:00'\n",
                .{},
            );
            return error.BadValue;
        }
        // A TRY_CAST to a number folds to no literal here.
        if (lenient) return error.BadValue;
        if (intTarget(type_text)) |t| return if (child == .int and t.holds(child.int.v))
            .{ .typed_int = .{ .v = child.int.v, .type = t } }
        else
            error.BadValue;
        if (child == .text and std.ascii.eqlIgnoreCase(type_text, "VARCHAR")) return child;
        if (floatCastKind(base)) |fc| {
            if (child == .text) {
                const trimmed = std.mem.trim(u8, child.text, " \t\r\n");
                if (isSpecialFloat(trimmed, "nan", "nan")) {
                    self.report.print(
                        "sql: a filter does not fold NaN casts; test NaN with col > 1e400, " ++
                            "CAST(col AS VARCHAR) = 'nan', or --filter 'col = nan'\n",
                        .{},
                    );
                    return error.BadValue;
                }
                if (isSpecialFloat(trimmed, "inf", "infinity")) {
                    self.report.print(
                        "sql: a filter does not fold Inf casts; use 1e400 or -1e400, " ++
                            "CAST(col AS VARCHAR) = 'inf', or --filter 'col = inf'\n",
                        .{},
                    );
                    return error.BadValue;
                }
            }
            self.report.print("{s}\n", .{switch (fc) {
                .float32 => "sql: a filter does not fold CAST(... AS FLOAT); " ++
                    "compare a FLOAT column with the plain number, such as 0.1",
                .float64 => "sql: a filter does not fold CAST(... AS DOUBLE); " ++
                    "write a number literal such as 1.5e0",
            }});
            return error.BadValue;
        }
        const target = decTarget(type_text) orelse return error.BadValue;
        // A string takes an exponent; a bare literal with one is a DOUBLE in DuckDB, and no exact decimal.
        const source = switch (child) {
            .text => |t| lits.Dec.parse(t, true) orelse return error.BadValue,
            else => number(child) orelse return error.BadValue,
        };
        const at_scale = source.rescale(target.scale) orelse return error.BadValue;
        if (at_scale.digits() > target.precision) return error.BadValue;
        return .{ .typed_dec = .{ .v = at_scale, .precision = target.precision } };
    }

    const FloatCast = enum { float32, float64 };

    fn floatCastKind(base: []const u8) ?FloatCast {
        for ([_][]const u8{ "DOUBLE", "DOUBLE PRECISION", "FLOAT8" }) |n| {
            if (std.ascii.eqlIgnoreCase(base, n)) return .float64;
        }
        for ([_][]const u8{ "FLOAT", "FLOAT4", "REAL" }) |n| {
            if (std.ascii.eqlIgnoreCase(base, n)) return .float32;
        }
        return null;
    }

    fn isSpecialFloat(text: []const u8, short: []const u8, long: []const u8) bool {
        const body = if (text.len > 0 and (text[0] == '+' or text[0] == '-')) text[1..] else text;
        return std.ascii.eqlIgnoreCase(body, short) or std.ascii.eqlIgnoreCase(body, long);
    }

    fn decTarget(type_text: []const u8) ?ast.Dec {
        const t = numericTargetOf(type_text) orelse return null;
        return if (ast.Dec.valid(t.precision, t.scale)) .{ .precision = t.precision, .scale = t.scale } else null;
    }

    fn intTarget(type_text: []const u8) ?IntType {
        const names = .{
            .{ "TINYINT", .i8 },  .{ "SMALLINT", .i16 }, .{ "INTEGER", .i32 },   .{ "INT", .i32 },
            .{ "BIGINT", .i64 },  .{ "UTINYINT", .u8 },  .{ "USMALLINT", .u16 }, .{ "UINTEGER", .u32 },
            .{ "UBIGINT", .u64 },
        };
        inline for (names) |n| if (std.ascii.eqlIgnoreCase(type_text, n[0])) return n[1];
        return null;
    }

    fn folded(self: *Lower, node: *const c.LpNode) !?syntax.Literal {
        const value = self.constant(node) catch |err| switch (err) {
            error.NullConstant => return null,
            error.BadValue, error.BadInterval, error.IntervalNotSupported, error.OutOfMemory => |e| return e,
        };
        return switch (value) {
            inline .int, .typed_int => |i| sqlIntOrNumber(try std.fmt.allocPrint(self.arena, "{d}", .{i.v})),
            .dec => |d| .{ .sql_number = try d.format(self.arena) },
            .typed_dec => |d| blk: {
                const text = try d.v.format(self.arena);
                break :blk .{ .sql_typed = try std.fmt.allocPrint(self.arena, "DECIMAL '{s}'", .{text}) };
            },
            .date => |m| .{ .sql_typed = try std.fmt.allocPrint(
                self.arena,
                "DATE '{s}'",
                .{try lits.formatDate(self.arena, m.days)},
            ) },
            .timestamp => |m| .{ .sql_typed = try std.fmt.allocPrint(
                self.arena,
                "TIMESTAMP '{s}'",
                .{try lits.formatTimestamp(self.arena, m)},
            ) },
            .interval => return self.refuseInterval(),
            .double => |text| .{ .sql_number = text },
            .boolean => |b| .{ .sql_bool = b },
            .text => |s| .{ .sql_string = try std.fmt.allocPrint(
                self.arena,
                "'{s}'",
                .{try std.mem.replaceOwned(u8, self.arena, s, "'", "''")},
            ) },
        };
    }

    /// Whether a literal, or a NULL cast to a type of `constant`'s, is NULL; null for anything else.
    pub fn constantIsNull(node: *const c.LpNode) ?bool {
        var at = node;
        var cast = false;
        while (at.kind == c.LP_EXPR_CAST and at.u.cast.is_try == 0) : (cast = true) {
            const type_text = std.mem.trim(u8, std.mem.span(at.u.cast.type_name orelse return null), " ");
            for ([_][]const u8{ "DOUBLE", "VARCHAR", "BOOLEAN", "DATE", "TIMESTAMP", "TIMESTAMP_MS" }) |n| {
                if (std.ascii.eqlIgnoreCase(type_text, n)) break;
            } else if (intTarget(type_text) == null and decTarget(type_text) == null) return null;
            at = at.u.cast.expr orelse return null;
        }
        return switch (at.kind) {
            c.LP_EXPR_LITERAL_NULL => true,
            c.LP_EXPR_LITERAL_INT, c.LP_EXPR_LITERAL_FLOAT, c.LP_EXPR_LITERAL_STRING, c.LP_EXPR_LITERAL_BOOL => if (cast) null else false,
            else => null,
        };
    }

    /// One side of a comparison. A constant of an unsigned type or TIMESTAMP_MS, which no expression casts to, is the
    /// same value in the wider type that one does, and only its value matters here.
    fn side(self: *Lower, node: *const c.LpNode, depth: u32) Error!syntax.Expr {
        if (node.kind == c.LP_EXPR_CAST and numericTarget(node.u.cast.type_name, false) == null) {
            if (constantIsNull(node) == true) return .null_;
            if (try self.foldsToValue(node)) switch (self.constant(node) catch unreachable) {
                .timestamp => return self.castCall(node, .{ .name = "cast$timestamp" }, depth),
                .typed_int => |i| if (std.math.cast(i64, i.v) != null) return self.castCall(node, .{ .name = "cast$bigint" }, depth),
                else => {},
            };
        }
        return self.expression(node, depth);
    }

    /// Whether `node` is the cast of a literal, to a value.
    fn foldsToValue(self: *Lower, node: *const c.LpNode) error{OutOfMemory}!bool {
        if (node.kind != c.LP_EXPR_CAST) return false;
        var silent = self.*;
        silent.report = .{ .write = struct {
            fn ignore(_: ?*anyopaque, _: []const u8) void {}
        }.ignore };
        _ = silent.constant(node) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory else false;
        return true;
    }

    /// A predicate that keeps every row, or none; or for null one that is neither true nor false, under NOT too.
    fn always(self: *Lower, keep: ?bool) Error!syntax.Predicate {
        const sides = try self.arena.alloc(syntax.Expr, 2);
        @memset(sides, .{ .number = .{ .token = "1", .floating = false } });
        if (keep == null) sides[1] = .null_;
        return .{ .expr_compare = .{ .left = &sides[0], .op = if (keep orelse true) .Eq else .NotEq, .right = &sides[1] } };
    }

    pub fn predicate(self: *Lower, node: *const c.LpNode, depth: u32) Error!syntax.Predicate {
        if (depth > limits.default.filter_group_depth) return error.FilterTooDeep;
        if (node.kind == c.LP_EXPR_UNARY_OP) {
            // However many NOTs there are in a row, they are one or none.
            var of = node;
            var flips = false;
            while (of.kind == c.LP_EXPR_UNARY_OP) : (flips = !flips) {
                if (of.u.unary.op != c.LP_UOP_NOT) return error.BadOperator;
                of = of.u.unary.operand orelse return error.BadOperator;
            }
            if (!flips) return self.predicate(of, depth + 1);
            const out = try self.arena.create(syntax.Predicate);
            out.* = try self.predicate(of, depth + 1);
            return .{ .not_ = out };
        }
        if (node.kind == c.LP_EXPR_BINARY_OP and (node.u.binary.op == c.LP_OP_AND or node.u.binary.op == c.LP_OP_OR))
            return self.chain(node, node.u.binary.op, depth);
        return self.singlePredicate(node, depth);
    }

    /// A predicate of no others. Never inlined: predicates nest, and this frame need not.
    noinline fn singlePredicate(self: *Lower, node: *const c.LpNode, depth: u32) Error!syntax.Predicate {
        return switch (node.kind) {
            c.LP_EXPR_COLUMN_REF => .{ .boolean = try self.name(node) },
            // Reuse the constant-comparison path (`1 = 1` / `1 <> 1`) rather than adding a second constant filter.
            c.LP_EXPR_LITERAL_BOOL => self.always(std.ascii.eqlIgnoreCase(std.mem.span(node.u.literal.value), "true")),
            c.LP_EXPR_CAST => blk: {
                if (try self.castLiteral(node)) |value| if (value == .boolean) break :blk try self.always(value.boolean);
                break :blk if (constantIsNull(node) == true) try self.always(null) else error.BadOperator;
            },
            c.LP_EXPR_BINARY_OP => blk: {
                const b = node.u.binary;
                const left: *const c.LpNode = b.left orelse return error.BadOperator;
                const right: *const c.LpNode = b.right orelse return error.BadOperator;
                if (b.op == c.LP_OP_IS or b.op == c.LP_OP_ISNOT) {
                    if (right.kind != c.LP_EXPR_LITERAL_NULL) {
                        // The parser gives each pair of spellings the same operator.
                        const op = if (b.op == c.LP_OP_IS) "IS NOT DISTINCT FROM (or IS)" else "IS DISTINCT FROM (or IS NOT)";
                        Diag.refuse(self.diag, "{s} requires NULL on the right", .{op});
                        return error.BadOperator;
                    }
                    const is_null = constantIsNull(left) orelse if (try self.foldsToValue(left)) false else null;
                    if (is_null) |yes| break :blk try self.always(yes == (b.op == c.LP_OP_IS));
                    if (left.kind == c.LP_EXPR_COLUMN_REF)
                        break :blk .{ .null_check = .{ .column = try self.name(left), .is_not = b.op == c.LP_OP_ISNOT } };
                    if (left.kind == c.LP_EXPR_BINARY_OP and (left.u.binary.op == c.LP_OP_IS or left.u.binary.op == c.LP_OP_ISNOT))
                        return error.ExpressionInPredicate;
                    const lhs_expr = try self.arena.create(syntax.Expr);
                    lhs_expr.* = try self.side(left, depth + 1);
                    break :blk .{ .expr_null_check = .{ .expr = lhs_expr, .is_not = b.op == c.LP_OP_ISNOT } };
                }
                if (b.op == c.LP_OP_LIKE or b.op == c.LP_OP_ILIKE) {
                    if (b.escape != null) return error.BadValue;
                    const fold = b.op == c.LP_OP_ILIKE;
                    const pattern = self.literal(right) catch |err| {
                        if (err == error.BadValue and fold)
                            self.report.print("sql: ILIKE takes a string literal pattern\n", .{});
                        return err;
                    };
                    if (fold and pattern != .sql_string) {
                        self.report.print("sql: ILIKE takes a string literal pattern\n", .{});
                        return error.BadValue;
                    }
                    if (pattern == .sql_typed) return error.BadValue;
                    if (left.kind == c.LP_EXPR_COLUMN_REF)
                        break :blk .{ .like = .{ .column = try self.name(left), .pattern = pattern, .negate = false, .fold = fold } };
                    const lhs_expr = try self.arena.create(syntax.Expr);
                    lhs_expr.* = try self.side(left, depth + 1);
                    break :blk .{ .expr_like = .{ .expr = lhs_expr, .pattern = pattern, .negate = false, .fold = fold } };
                }
                const op: filter.Operator = switch (b.op) {
                    c.LP_OP_EQ => .Eq,
                    c.LP_OP_NE => .NotEq,
                    c.LP_OP_LT => .Lt,
                    c.LP_OP_LE => .LtEq,
                    c.LP_OP_GT => .Gt,
                    c.LP_OP_GE => .GtEq,
                    else => return error.BadOperator,
                };
                // A constant side folds as it always has, refusing what DuckDB refuses (`i > 2147483647 + 1`); a column
                // against it keeps the leaf whose statistics prune.
                if (!(try readsColumn(right))) if (try self.literalOrNull(right)) |value| {
                    if (try self.leafOperand(left)) |column|
                        break :blk .{ .comparison = .{ .operand = column, .op = op, .value = value } };
                };
                if (!(try readsColumn(left))) if (try self.literalOrNull(left)) |value| {
                    if (right.kind == c.LP_EXPR_COLUMN_REF) {
                        break :blk .{ .comparison = .{ .operand = try self.operand(right), .op = op.mirror(), .value = value } };
                    }
                };
                const sides = try self.arena.alloc(syntax.Expr, 2);
                sides[0] = try self.side(left, depth + 1);
                sides[1] = try self.side(right, depth + 1);
                break :blk .{ .expr_compare = .{ .left = &sides[0], .op = op, .right = &sides[1] } };
            },
            // A function that is a BOOLEAN (`starts_with(s, 'x')`) is true where it is: a comparison of the expression with 1.
            c.LP_EXPR_FUNCTION => blk: {
                const f = node.u.function;
                const name_ = std.mem.span(f.name);
                if (parser.resolveFunc(name_)) |func| {
                    if (func != .str_test and func != .regexp_matches) return error.BadOperator;
                } else return error.BadOperator;
                if (f.over != null or f.distinct != 0 or f.filter != null or f.order_by.count != 0) return error.ExpectedRParen;
                const sides = try self.arena.alloc(syntax.Expr, 2);
                sides[0] = try self.expression(node, depth + 1);
                sides[1] = .{ .number = .{ .token = "1", .floating = false } };
                break :blk .{ .expr_compare = .{ .left = &sides[0], .op = .Eq, .right = &sides[1] } };
            },
            c.LP_EXPR_IN => blk: {
                const list = node.u.in;
                const x = list.expr orelse return error.BadOperator;
                const not = list.is_not != 0;
                const column = try self.leafOperand(x) orelse {
                    const n: usize = @intCast(list.values.count);
                    var all_const = n >= 2;
                    if (all_const) {
                        for (0..n) |i| {
                            const member = list.values.items[i] orelse return error.BadValue;
                            if (try readsColumn(member)) {
                                all_const = false;
                                break;
                            }
                        }
                    }
                    if (!all_const) break :blk try self.comparisons(x, list.values, not, depth);
                    const sides = try self.arena.alloc(syntax.Expr, 1 + n);
                    sides[0] = try self.side(x, depth + 1);
                    for (sides[1..], 0..) |*member, i|
                        member.* = try self.side(list.values.items[i] orelse return error.BadValue, depth + 1);
                    try self.sidesInOneType(list.values.items[0..n], sides[1..]);
                    break :blk .{ .expr_in = .{ .expr = &sides[0], .values = sides[1..], .negate = not } };
                };
                const values = try self.arena.alloc(syntax.Literal, @intCast(list.values.count));
                for (values, 0..) |*out, i| {
                    const member = list.values.items[i] orelse return error.BadValue;
                    out.* = (if (try readsColumn(member)) null else try self.literalOrNull(member)) orelse
                        break :blk try self.comparisons(x, list.values, not, depth);
                }
                try self.inOneType(values);
                break :blk .{ .in_list = .{ .operand = column, .values = values, .negate = not } };
            },
            c.LP_EXPR_BETWEEN => blk: {
                const b = node.u.between;
                const x = b.expr orelse return error.BadOperator;
                const column = try self.leafOperand(x);
                const low_node = b.low orelse return error.BadValue;
                const high_node = b.high orelse return error.BadValue;
                // Computed operands need expression bounds too. Division, for instance, is no filter literal.
                const low = if (column != null and !(try readsColumn(low_node))) try self.literalOrNull(low_node) else null;
                const high = if (column != null and !(try readsColumn(high_node))) try self.literalOrNull(high_node) else null;
                if (low == null or high == null) {
                    // `x >= low AND x <= high`, or for NOT the other way round.
                    const sides = try self.arena.alloc(syntax.Expr, 3);
                    sides[0] = try self.side(x, depth + 1);
                    sides[1] = try self.side(low_node, depth + 1);
                    sides[2] = try self.side(high_node, depth + 1);
                    try self.sidesInOneType(&.{ low_node, high_node }, sides[1..]);
                    const not = b.is_not != 0;
                    const terms = try self.arena.alloc(syntax.Predicate, 2);
                    terms[0] = .{ .expr_compare = .{ .left = &sides[0], .op = if (not) .Lt else .GtEq, .right = &sides[1] } };
                    terms[1] = .{ .expr_compare = .{ .left = &sides[0], .op = if (not) .Gt else .LtEq, .right = &sides[2] } };
                    break :blk if (not) .{ .or_ = terms } else .{ .and_ = terms };
                }
                var bounds = [_]syntax.Literal{ low.?, high.? };
                try self.inOneType(&bounds);
                break :blk .{ .between = .{
                    .operand = column.?,
                    .low = bounds[0],
                    .high = bounds[1],
                    .negate = b.is_not != 0,
                } };
            },
            else => error.BadOperator,
        };
    }

    /// The members of one IN list, or the bounds of one BETWEEN, compare in one type in DuckDB: a DOUBLE among them
    /// makes DOUBLEs of the other numbers (`f IN (0.1, 5e0)` finds no FLOAT 0.1).
    fn inOneType(self: *Lower, values: []syntax.Literal) error{OutOfMemory}!void {
        for (values) |v| {
            if (constants.isDoubleNumber(numberOf(v) orelse continue)) break;
        } else return;
        for (values) |*v| {
            const text = numberOf(v.*) orelse continue;
            v.* = .{ .sql_number = try self.doubled(text) };
        }
    }

    /// `inOneType` of the `members` that are bound as the expressions `sides`.
    fn sidesInOneType(self: *Lower, members: []const [*c]c.LpNode, sides: []syntax.Expr) error{OutOfMemory}!void {
        const values = try self.arena.alloc(syntax.Literal, members.len);
        for (members, values) |m, *v| v.* = (self.literalOrNull(m) catch |err|
            if (err == error.OutOfMemory) return error.OutOfMemory else null) orelse .sql_null;
        for (values) |v| {
            if (constants.isDoubleNumber(numberOf(v) orelse continue)) break;
        } else return;
        for (values, sides) |v, *s| {
            const text = numberOf(v) orelse continue;
            s.* = try constants.numberExpr(self.arena, try self.doubled(text));
        }
    }

    fn numberOf(v: syntax.Literal) ?[]const u8 {
        return switch (v) {
            .sql_int, .sql_number => |s| s,
            .sql_typed => |s| if (constants.typedLiteral(s)) |t| (if (t.kind == .decimal) t.text else null) else null,
            else => null,
        };
    }

    /// The number `text` as the DOUBLE constant of its value.
    fn doubled(self: *Lower, text: []const u8) error{OutOfMemory}![]const u8 {
        return if (constants.isDoubleNumber(text)) text else std.fmt.allocPrint(self.arena, "{s}e0", .{text});
    }

    /// `x IN (m, ...)` as comparisons where a set lookup cannot apply: an OR of `x = m`,
    /// or for NOT IN an AND of `x <> m`, which is NULL where DuckDB's list is.
    fn comparisons(self: *Lower, x: *const c.LpNode, members: anytype, not: bool, depth: u32) Error!syntax.Predicate {
        const n: usize = @intCast(members.count);
        const sides = try self.arena.alloc(syntax.Expr, 1 + n);
        sides[0] = try self.side(x, depth + 1);
        const terms = try self.arena.alloc(syntax.Predicate, n);
        for (sides[1..], 0..) |*member, i|
            member.* = try self.side(members.items[i] orelse return error.BadValue, depth + 1);
        if (n > 0) try self.sidesInOneType(members.items[0..n], sides[1..]);
        for (terms, 0..) |*term, i| {
            term.* = .{ .expr_compare = .{ .left = &sides[0], .op = if (not) .NotEq else .Eq, .right = &sides[1 + i] } };
        }
        return if (not) .{ .and_ = terms } else .{ .or_ = terms };
    }

    fn chain(self: *Lower, root: *const c.LpNode, op: c.LpBinOp, depth: u32) Error!syntax.Predicate {
        // The C tree is left-deep even for a flat chain. Preserve the fragment grammar's unbounded chain length.
        var pending: std.ArrayList(*const c.LpNode) = .empty;
        var terms: std.ArrayList(syntax.Predicate) = .empty;
        try pending.append(self.arena, root);
        while (pending.pop()) |node| {
            if (node.kind == c.LP_EXPR_BINARY_OP and node.u.binary.op == op) {
                try pending.append(self.arena, node.u.binary.right orelse return error.BadOperator);
                try pending.append(self.arena, node.u.binary.left orelse return error.BadOperator);
            } else {
                // Only an OR inside an AND needs parentheses when spelling this predicate in the legacy grammar.
                const grouped = op == c.LP_OP_AND and node.kind == c.LP_EXPR_BINARY_OP and node.u.binary.op == c.LP_OP_OR;
                try terms.append(self.arena, try self.predicate(node, depth + @as(u32, @intFromBool(grouped))));
            }
        }
        return if (op == c.LP_OP_AND) .{ .and_ = terms.items } else .{ .or_ = terms.items };
    }
};

/// The constant `text` names, folded, from the first select item.
fn foldedFirst(a: std.mem.Allocator, lp_arena: *c.arena_t, text: [:0]const u8) !?[]const u8 {
    if (comptime !build_options.enable_sql) unreachable;
    var message: [*c]const u8 = null;
    const stmts = c.lp_parse_all(text, lp_arena, &message);
    if (stmts == null) return error.SqlParseError;
    const item = stmts.*.items[0].*.u.select.result_columns.items[0];
    var lower: Lower = .{ .arena = a, .lp_arena = lp_arena };
    return if (try lower.folded(item.*.u.result_column.expr)) |lit| lit.text() else null;
}

test "binary spine lowering preserves depth boundary and operand order" {
    if (comptime !build_options.enable_sql) return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var sql: std.ArrayList(u8) = .empty;
    defer sql.deinit(gpa);
    try sql.appendSlice(gpa, "SELECT x");
    for (0..parser.MAX_EXPR_DEPTH) |_| try sql.appendSlice(gpa, " - 1");
    try sql.append(gpa, 0);
    var message: [*c]const u8 = null;
    const stmts = c.lp_parse_all(sql.items[0 .. sql.items.len - 1 :0], lp_arena, &message) orelse return error.SqlParseError;
    const item = stmts.*.items[0].*.u.select.result_columns.items[0];
    var lower: Lower = .{ .arena = a, .lp_arena = lp_arena };
    var expr = try lower.expression(item.*.u.result_column.expr, 0);
    for (0..parser.MAX_EXPR_DEPTH) |_| {
        try std.testing.expectEqual(.sub, expr.binary.op);
        try std.testing.expectEqualStrings("1", expr.binary.right.number.token);
        expr = expr.binary.left.*;
    }
    try std.testing.expectEqualStrings("x", expr.column);
    try std.testing.expectError(error.ExpressionTooDeep, lower.expression(item.*.u.result_column.expr, 1));
}

test "binary spine lowering preserves mixed operands, errors and ownership" {
    if (comptime !build_options.enable_sql) return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const lp = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    var arena: std.heap.ArenaAllocator = .init(gpa);
    defer arena.deinit();
    var message: [*c]const u8 = null;
    const stmts = c.lp_parse_all("SELECT (x - 12) * mod(17, 8 + y)", lp, &message) orelse return error.SqlParseError;
    const root: *c.LpNode = stmts.*.items[0].*.u.select.result_columns.items[0].*.u.result_column.expr orelse
        return error.SqlParseError;
    var lower: Lower = .{ .arena = arena.allocator(), .lp_arena = lp };
    const expr = try lower.expression(root, 0);
    const left: *c.LpNode = root.u.binary.left orelse return error.SqlParseError;
    const saved_op = left.u.binary.op;
    const saved_right = root.u.binary.right;
    left.u.binary.op = c.LP_OP_EQ;
    root.u.binary.right = null;
    try std.testing.expectError(error.UnexpectedChar, lower.expression(root, 0));
    left.u.binary.op = saved_op;
    try std.testing.expectError(error.SqlParseError, lower.expression(root, 0));
    root.u.binary.right = saved_right;
    const function: *c.LpNode = root.u.binary.right orelse return error.SqlParseError;
    const saved_name = function.u.function.name;
    var division_name: [4:0]u8 = .{ '"', '/', '/', '"' };
    function.u.function.name = &division_name;
    const division = try lower.expression(root, 0);
    try std.testing.expectEqual(.intdiv, division.binary.right.binary.op);
    try std.testing.expectEqualStrings("17", division.binary.right.binary.left.number.token);
    try std.testing.expectEqual(.add, division.binary.right.binary.right.binary.op);
    function.u.function.name = saved_name;
    c.arena_destroy(lp);
    try std.testing.expectEqual(.mul, expr.binary.op);
    try std.testing.expectEqual(.sub, expr.binary.left.binary.op);
    try std.testing.expectEqualStrings("x", expr.binary.left.binary.left.column);
    try std.testing.expectEqualStrings("12", expr.binary.left.binary.right.number.token);
    try std.testing.expectEqual(.mod, expr.binary.right.binary.op);
    try std.testing.expectEqualStrings("17", expr.binary.right.binary.left.number.token);
    try std.testing.expectEqual(.add, expr.binary.right.binary.right.binary.op);
    try std.testing.expectEqualStrings("8", expr.binary.right.binary.right.binary.left.number.token);
    try std.testing.expectEqualStrings("y", expr.binary.right.binary.right.binary.right.column);
}

test "binary spine lowering uses bounded stack" {
    if (comptime !build_options.enable_sql) return error.SkipZigTest;
    const builtin = @import("builtin");
    if (!builtin.link_libc or (builtin.os.tag != .linux and !builtin.os.tag.isDarwin())) return;
    const guard = @import("../stack_guard.zig");
    const Probe = struct {
        fn lower(l: *Lower, node: *const c.LpNode, result: *?anyerror) void {
            result.* = if (l.expression(node, 0)) |_| null else |err| err;
        }
        fn recursive(node: *const c.LpNode, mode: u8) usize {
            var frame: [128]u8 = undefined;
            @memset(&frame, 1);
            std.mem.doNotOptimizeAway(&frame);
            const next = switch (mode) {
                0 => if (node.kind == c.LP_EXPR_BINARY_OP) node.u.binary.left else null,
                1 => if (node.kind == c.LP_EXPR_BINARY_OP) node.u.binary.right else null,
                else => if (node.kind == c.LP_EXPR_FUNCTION) node.u.function.args.items[1] else null,
            };
            const n = if (next) |child|
                @call(.never_inline, recursive, .{ child, mode })
            else
                0;
            return n + frame[0];
        }
        fn control(node: *const c.LpNode, mode: u8, result: *usize) void {
            result.* = recursive(node, mode);
        }
        fn run(marks: *[3][4]?usize, result: *?anyerror) void {
            const lp = c.arena_create(64 * 1024) orelse return;
            defer c.arena_destroy(lp);
            var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
            defer arena.deinit();
            const a = arena.allocator();
            var sql: std.ArrayList(u8) = .empty;
            for (0..3) |mode_index| {
                const mode: u8 = @intCast(mode_index);
                sql.clearRetainingCapacity();
                sql.appendSlice(a, "SELECT ") catch return;
                if (mode == 0) {
                    sql.appendSlice(a, "x") catch return;
                    for (0..parser.MAX_EXPR_DEPTH) |_| sql.appendSlice(a, " - 1") catch return;
                } else {
                    for (0..parser.MAX_EXPR_DEPTH) |_| sql.appendSlice(a, if (mode == 1) "(1 - " else "mod(1, ") catch return;
                    sql.appendSlice(a, "x") catch return;
                    for (0..parser.MAX_EXPR_DEPTH) |_| sql.append(a, ')') catch return;
                }
                sql.append(a, 0) catch return;
                var message: [*c]const u8 = null;
                const stmts = c.lp_parse_all(sql.items[0 .. sql.items.len - 1 :0], lp, &message) orelse return;
                const long: *const c.LpNode = stmts.*.items[0].*.u.select.result_columns.items[0].*.u.result_column.expr.?;
                var short: *const c.LpNode = long;
                for (0..parser.MAX_EXPR_DEPTH - 12) |_| short = switch (mode) {
                    0 => short.u.binary.left.?,
                    1 => short.u.binary.right.?,
                    else => short.u.function.args.items[1].?,
                };
                var l: Lower = .{ .arena = a, .lp_arena = lp };
                if (l.expression(long, 1)) |_| {
                    result.* = error.TestUnexpectedResult;
                    return;
                } else |err| if (err != error.ExpressionTooDeep) {
                    result.* = err;
                    return;
                }
                marks[mode][0] = guard.highWater(lower, .{ &l, short, result });
                if (result.* != null) return;
                marks[mode][1] = guard.highWater(lower, .{ &l, long, result });
                if (result.* != null) return;
                var control_result: usize = 0;
                marks[mode][2] = guard.highWater(control, .{ short, mode, &control_result });
                marks[mode][3] = guard.highWater(control, .{ long, mode, &control_result });
                std.mem.doNotOptimizeAway(control_result);
            }
        }
    };
    var marks: [3][4]?usize = @splat(.{ null, null, null, null });
    var result: ?anyerror = error.TestUnexpectedResult;
    const thread = try std.Thread.spawn(.{ .stack_size = 16 << 20 }, Probe.run, .{ &marks, &result });
    thread.join();
    if (std.c.getenv("ZPQ_STACK_REPORT") != null) std.debug.print("spine stack: {any}\n", .{marks});
    try std.testing.expectEqual(@as(?anyerror, null), result);
    for (marks) |row| {
        for (row) |mark| try std.testing.expect(mark != null);
        try std.testing.expect(row[1].? -| row[0].? < 1024);
        try std.testing.expect(row[3].? > row[2].? + 128);
    }
}

test "a deep constant tree folds from a worklist, left operand first, with the same values and refusals" {
    if (comptime !build_options.enable_sql) return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    var out: std.heap.ArenaAllocator = .init(gpa);
    defer out.deinit();
    const a = out.allocator();

    // The parser builds `1 + 1 + ...` as one left-deep tree without recursing, and the fold used to recurse a frame per link.
    var long: std.ArrayList(u8) = .empty;
    defer long.deinit(gpa);
    try long.appendSlice(gpa, "SELECT 1");
    for (0..20_000) |_| try long.appendSlice(gpa, " + 1");
    try long.append(gpa, 0);
    try std.testing.expectEqualStrings("20001", (try foldedFirst(a, lp_arena, long.items[0 .. long.items.len - 1 :0])).?);

    // Right operands, unary signs and casts nest through the same worklist.
    try std.testing.expectEqualStrings("-13", (try foldedFirst(a, lp_arena, "SELECT 1 - (2 * (3 + 2)) + - + 4")).?);
    try std.testing.expectEqualStrings("DATE '2024-02-29'", (try foldedFirst(a, lp_arena, "SELECT CAST(CAST('2024-02-29' AS timestamp) AS date)")).?);
    // Integers keep DuckDB's width: INTEGER overflows, a BIGINT operand widens the sum, and BIGINT overflows in turn.
    try std.testing.expectError(error.BadValue, foldedFirst(a, lp_arena, "SELECT 2147483647 + 1"));
    try std.testing.expectEqualStrings("2147483649", (try foldedFirst(a, lp_arena, "SELECT 2147483648 + 1")).?);
    try std.testing.expectError(error.BadValue, foldedFirst(a, lp_arena, "SELECT 9223372036854775807 + 1"));

    // The left operand is read first, so its NULL (a TRY_CAST that is no date) answers before the right operand's refusal.
    try std.testing.expectEqual(@as(?[]const u8, null), try foldedFirst(a, lp_arena, "SELECT TRY_CAST('x' AS DATE) + (1 || 2)"));
    try std.testing.expectError(error.BadValue, foldedFirst(a, lp_arena, "SELECT (1 || 2) + TRY_CAST('x' AS DATE)"));
}

test "sql_lower: constant date arithmetic is DuckDB's, and what has no such value is a named error" {
    if (comptime !build_options.enable_sql) return error.SkipZigTest;
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const lp_arena = c.arena_create(64 * 1024) orelse return error.OutOfMemory;
    defer c.arena_destroy(lp_arena);
    // A DATE and an interval make a TIMESTAMP: the months first with the day clamped, then the days, then the rest.
    for ([_][2][:0]const u8{
        .{ "DATE '1994-01-01' + INTERVAL '1' YEAR", "1995-01-01 00:00:00" },
        .{ "date '1998-12-01' - interval '90' day (3)", "1998-09-02 00:00:00" },
        .{ "DATE '2000-01-31' + INTERVAL 1 MONTH", "2000-02-29 00:00:00" },
        .{ "DATE '2000-03-31' - INTERVAL '1' MONTH", "2000-02-29 00:00:00" },
        .{ "DATE '2000-02-29' + INTERVAL '1' YEAR", "2001-02-28 00:00:00" },
        .{ "DATE '1999-12-31' + INTERVAL '1 year 2 months 3 days'", "2001-03-03 00:00:00" },
        .{ "DATE '2020-01-01' + INTERVAL '36' HOUR", "2020-01-02 12:00:00" },
        .{ "TIMESTAMP '2020-01-01 00:00:00' - INTERVAL '1.5' SECOND", "2019-12-31 23:59:58.500000" },
        .{ "DATE '1994-01-01' + INTERVAL '1' YEAR - INTERVAL '1' DAY", "1994-12-31 00:00:00" },
        .{ "CAST('1994-01-01' AS date) + INTERVAL '2' WEEK", "1994-01-15 00:00:00" },
        .{ "'1994-01-01'::DATE + INTERVAL '3' MONTH", "1994-04-01 00:00:00" },
        // The last microsecond that a TIMESTAMP has.
        .{ "TIMESTAMP '294247-01-10 04:00:54.775805' + INTERVAL 1 MICROSECOND", "294247-01-10 04:00:54.775806" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        const text = try std.fmt.allocPrintSentinel(a, "SELECT {s}", .{case[0]}, 0);
        const want = try std.fmt.allocPrint(a, "TIMESTAMP '{s}'", .{case[1]});
        try std.testing.expectEqualStrings(want, (try foldedFirst(a, lp_arena, text)).?);
    }
    for ([_]struct { [:0]const u8, anyerror }{
        .{ "DATE '2020-01-01' + INTERVAL '1.5' DAY", error.BadInterval },
        .{ "DATE '2020-01-01' + INTERVAL '5'", error.BadInterval },
        .{ "DATE '2020-01-01' + INTERVAL (1 + 1) DAY", error.IntervalNotSupported },
        // Each part has the width of DuckDB's field and is checked as it is read: no later part can cancel it.
        .{ "DATE '2024-01-01' + INTERVAL '9223372036854775807' DAY", error.BadInterval },
        .{ "DATE '2024-01-01' + INTERVAL '9223372036854775807 days 1 day'", error.BadInterval },
        .{ "DATE '2024-01-01' + INTERVAL '2147483648 days -2147483648 days'", error.BadInterval },
        .{ "DATE '2024-01-01' + INTERVAL '2147483647 days 1 day'", error.BadInterval },
        .{ "DATE '2024-01-01' + INTERVAL '178956971 years'", error.BadInterval },
        .{ "DATE '2024-01-01' + INTERVAL '2562047789 hours'", error.BadInterval },
        // An interval that there is, but no TIMESTAMP that far away.
        .{ "DATE '2024-01-01' + INTERVAL '2147483647 days'", error.BadValue },
        .{ "DATE '2024-01-01' + INTERVAL '178956970 years'", error.BadValue },
        .{ "DATE '294247-01-01' + INTERVAL '1' YEAR", error.BadValue },
        .{ "TIMESTAMP '294247-01-10 04:00:54.775806' + INTERVAL '1' MICROSECOND", error.BadValue },
        .{ "TIMESTAMP '294247-01-10 04:00:54.775807' + INTERVAL '0' DAY", error.BadValue },
        .{ "DATE '1998-13-02' + INTERVAL '1' DAY", error.BadValue },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        try std.testing.expectError(case[1], foldedFirst(a, lp_arena, try std.fmt.allocPrintSentinel(a, "SELECT {s}", .{case[0]}, 0)));
    }
}
