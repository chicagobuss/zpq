//! SQL over columns called slot0, slot1 and so on, bound as a query's is. For tests.

const std = @import("std");
const c = @import("../contract.zig");
const lp = @import("liteparser_c");
const bound_expr = @import("bound_expr.zig");
const flags = @import("flags.zig");
const Lower = @import("../../core/expr/sql_lower.zig").Lower;
const Rules = @import("../../core/rules.zig").Rules;
const Diag = @import("../../core/diag.zig").Diag;
const SchemaResolver = @import("../../core/resolver.zig").SchemaResolver;

pub const Sql = struct {
    arena: std.mem.Allocator,
    memory: *lp.arena_t,
    slots: []const c.Meaning,
    rules: Rules = .sql,
    diag: ?*Diag = null,
    /// Which slots are results of a GROUP BY.
    post_agg: []const bool = &.{},

    pub fn init(arena: std.mem.Allocator, slots: []const c.Meaning) !Sql {
        return .{ .arena = arena, .memory = lp.arena_create(64 * 1024) orelse return error.OutOfMemory, .slots = slots };
    }

    /// What was bound stays as it is, except for a text in it.
    pub fn deinit(sql: Sql) void {
        lp.arena_destroy(sql.memory);
    }

    pub fn value(sql: Sql, text: []const u8) !bound_expr.BoundExpr {
        const select = try sql.parsed("SELECT {s}", text);
        const node: *lp.LpNode = @ptrCast(@alignCast(select.u.select.result_columns.items[0]));
        var lower: Lower = .{ .arena = sql.arena, .lp_arena = sql.memory };
        const syn = try lower.expression(node.u.result_column.expr, 0);
        const sr = try sql.resolver();
        return bound_expr.bindSyntaxWith(sql.arena, syn, sr, sql.slots, sql.rules, sql.diag, sql.post_agg);
    }

    pub fn condition(sql: Sql, text: []const u8) !bound_expr.BoundFilter {
        const node = try sql.where(text);
        var lower: Lower = .{ .arena = sql.arena, .lp_arena = sql.memory };
        const pred = try lower.predicate(node, 0);
        const sr = try sql.resolver();
        return bound_expr.bindPredicate(sql.arena, pred, sr, sql.slots, sql.rules, sql.diag, sql.post_agg);
    }

    /// The condition as it is parsed.
    pub fn where(sql: Sql, text: []const u8) !*const lp.LpNode {
        const select = try sql.parsed("SELECT 1 FROM t WHERE {s}", text);
        return select.u.select.where;
    }

    /// As `--filter` takes it.
    pub fn flag(sql: Sql, text: []const u8) !bound_expr.BoundFilter {
        const built = try flags.build(sql.arena, sql.memory, .{ .inputs = &.{"t"}, .columns = "slot0", .filter = text }, sql.diag);
        var lower: Lower = .{ .arena = sql.arena, .lp_arena = sql.memory };
        const pred = try lower.predicate(built.node.u.select.where, 0);
        return bound_expr.bindPredicate(sql.arena, pred, try sql.resolver(), sql.slots, .flags, sql.diag, &.{});
    }

    fn parsed(sql: Sql, comptime around: []const u8, text: []const u8) !*lp.LpNode {
        const whole = try std.fmt.allocPrintSentinel(sql.arena, around, .{text}, 0);
        var message: [*c]const u8 = null;
        return lp.lp_parse(whole.ptr, sql.memory, &message) orelse error.SqlSyntaxError;
    }

    fn resolver(sql: Sql) !*const SchemaResolver {
        const fields = try sql.arena.alloc(c.Field, sql.slots.len);
        const reads = try sql.arena.alloc(usize, sql.slots.len);
        for (sql.slots, fields, reads, 0..) |meaning, *field, *read, i| {
            field.* = .{ .name = try std.fmt.allocPrint(sql.arena, "col{d}", .{i}), .meaning = meaning, .nullable = true };
            read.* = i;
        }
        const out = try sql.arena.create(SchemaResolver);
        out.* = .initSlots(fields, reads);
        return out;
    }
};
