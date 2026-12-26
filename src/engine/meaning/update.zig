//! UPDATE asks for the positions that pass WHERE. SET accepts only stored constants, so the
//! caller can use each bound comparison's value once for every position.
const std = @import("std");
const lp = @import("liteparser_c");
const c = @import("../contract.zig");
const Programs = @import("programs.zig").Programs;
const bind = @import("bind.zig");
const tree = @import("tree.zig");
const admission = @import("../../core/expr/parse_admit.zig");
const Diag = @import("../../core/diag.zig").Diag;
const sql_lower = @import("../../core/expr/sql_lower.zig");
pub const Resolver = @import("../../core/resolver.zig").Resolver;

pub const Parsed = struct {
    target: []const u8,
    where: *tree.Node,
    sets: []const Set,
};

pub const Set = struct {
    column: []const u8,
    assignment: ?*tree.Node,

    /// For the message when SET fails. The left side always names a column.
    pub fn readsColumn(s: Set) bool {
        const eq = s.assignment orelse return false;
        return sql_lower.readsColumn(eq.u.binary.right) catch false;
    }
};

/// Leave other statements, including malformed ones, to the ordinary SQL entry point.
pub fn starts(sql: []const u8) bool {
    var i: usize = 0;
    while (i < sql.len) {
        const end = admission.commentEnd(sql, i) orelse return false;
        if (end == i and !std.ascii.isWhitespace(sql[i]) and sql[i] != ';') break;
        i = @max(end, i + 1);
    }
    const word = sql[i..@min(i + 6, sql.len)];
    if (!std.ascii.eqlIgnoreCase(word, "update")) return false;
    if (i + 6 == sql.len) return true;
    const ch = sql[i + 6];
    return !std.ascii.isAlphanumeric(ch) and ch != '_' and ch != '$';
}

pub fn parse(p: *Programs, sql: []const u8, admit: admission.Admit) !?Parsed {
    var message: [*c]const u8 = null;
    const z = try p.arena.dupeSentinel(u8, sql, 0);
    const list = try admission.parseAll(z, p.parse, &message, admit, admit.report, lp.LP_ALL_FORMS);
    if (list == null or list.*.count != 1) return null;
    const root = list.*.items[0] orelse return null;
    if (root.*.kind != lp.LP_STMT_UPDATE) return null;
    const u = root.*.u.update;
    if (u.from != null or u.order_by.count > 0 or u.limit != null or u.returning.count > 0 or u.or_conflict != 0) {
        admission.emitRedacted(admit.report, "sql: UPDATE takes SET and WHERE only (no FROM, ORDER BY, LIMIT, RETURNING or OR ...)\n", .{});
        return error.UnsupportedStatement;
    }
    const name = std.mem.span(u.table orelse return error.MissingTableName);
    const where = u.where orelse {
        admission.emitRedacted(admit.report, "sql: UPDATE needs a WHERE clause; to rewrite a whole column, use a SELECT written with -o\n", .{});
        return error.UpdateWithoutWhere;
    };
    const sets = try p.arena.alloc(Set, @intCast(u.set_clauses.count));
    for (sets, 0..) |*set, i| {
        const node = u.set_clauses.items[i] orelse return error.SqlParseError;
        const sc = node.*.u.set_clause;
        if (sc.column == null) {
            admission.emitRedacted(admit.report, "sql: UPDATE sets one column per assignment\n", .{});
            return error.UnsupportedStatement;
        }
        const expr = sc.expr orelse return error.SqlParseError;
        const column = std.mem.span(sc.column);
        set.* = .{ .column = column, .assignment = null };
        if (expr.*.kind == lp.LP_EXPR_LITERAL_NULL) continue;
        const eq = lp.lp_node_alloc(p.parse, lp.LP_EXPR_BINARY_OP) orelse return error.OutOfMemory;
        eq.*.u = .{ .binary = .{
            .op = lp.LP_OP_EQ,
            .left = try tree.columnRef(p.parse, p.arena, column),
            .right = expr,
            .escape = null,
        } };
        set.assignment = eq;
    }
    const quoted = name.len >= 2 and (name[0] == '\'' or name[0] == '"') and name[0] == name[name.len - 1];
    return .{ .target = if (quoted) name[1 .. name.len - 1] else name, .where = where, .sets = sets };
}

pub const Condition = struct {
    columns: []const c.ColumnId,
    fields: c.Schema,
    id: c.ProgramId,
};

/// Preserve the single-file rules for dotted and quoted leaf names. Only columns actually
/// mentioned in the condition take a slot, even when the file has thousands. `path`: that of the file, if a SELECT from
/// it has to take the names for the same columns.
pub fn condition(p: *Programs, source: c.Source, resolver: Resolver, path: ?[]const u8, node: *tree.Node) !Condition {
    var names: struct {
        resolver: Resolver,
        select: ?bind.OneFile,
        lower: sql_lower.Lower,
        diag: ?*Diag,
        schema: c.Schema,
        columns: std.ArrayList(c.ColumnId) = .empty,

        pub fn enter(self: *@This(), n: *tree.Node) !tree.Walk {
            switch (n.kind) {
                lp.LP_EXPR_COLUMN_REF => {},
                lp.LP_EXPR_FUNCTION => {
                    if (n.u.function.over != null) return error.WindowNotSupported;
                    if (bind.isAggregate(n)) return error.AggregateInWhere;
                    return .children;
                },
                lp.LP_EXPR_SUBQUERY, lp.LP_EXPR_EXISTS, lp.LP_STMT_SELECT => return error.SubqueryNotSupported,
                else => return .children,
            }
            const name = try self.lower.name(n);
            const col = try self.resolver.resolveName(name, self.diag);
            if (col.repeated) {
                Diag.setColumn(self.diag, self.schema[col.slot].name);
                return error.NestedFilterNotSupported;
            }
            const id = c.ColumnId.of(col.slot);
            if (self.select) |*file| try file.check(n, name, id);
            const slot = std.mem.indexOfScalar(c.ColumnId, self.columns.items, id) orelse blk: {
                try self.columns.append(self.lower.arena, id);
                break :blk self.columns.items.len - 1;
            };
            try tree.setSlot(self.lower.arena, n, slot);
            return .skip;
        }
    } = .{
        .resolver = resolver,
        .select = if (path) |file| try .init(p, &source, file) else null,
        .lower = .{ .arena = p.arena, .lp_arena = p.parse, .report = p.report },
        .diag = p.diag,
        .schema = source.schema,
    };
    try tree.walk(node, &names);
    const columns = names.columns.items;
    const fields = try p.arena.alloc(c.Field, columns.len);
    const reads = try p.arena.alloc(usize, columns.len);
    for (columns, fields, reads, 0..) |col, *field, *slot, i| {
        for (source.unsupported) |bad| if (bad.column == col) {
            Diag.set(p.diag, source.schema[col.index()].name, .{ .unsupported_type = .of(bad.type) });
            return error.UnsupportedColumn;
        };
        field.* = source.schema[col.index()];
        slot.* = i;
    }
    return .{ .columns = columns, .fields = fields, .id = try p.condition(fields, node, reads) };
}

pub fn positions(p: *Programs, source: c.Source, where: Condition) !c.Bound {
    const a = p.arena;
    const position: c.Field = .{ .name = "position", .meaning = .int64 };
    const fields = try std.mem.concat(a, c.Field, &.{ where.fields, &.{position} });
    const columns = try a.alloc(c.ReadSlot, fields.len);
    for (where.columns, 0..) |id, i| columns[i] = .{ .column = .{ .id = id } };
    columns[where.columns.len] = .position;
    const project = try p.column(fields, where.columns.len);
    return .{
        .sources = try a.dupe(c.Source, &.{source}),
        .relations = try a.dupe(c.Bound.Relation, &.{
            .{ .inputs = &.{}, .schema = fields, .does = .{ .source = .{
                .id = .of(0),
                .columns = columns,
                .pruning = .row_groups,
            } } },
            .{
                .inputs = &.{.of(0)},
                .schema = fields[where.columns.len..],
                .does = .{ .rows = .{ .filter = where.id, .project = try a.dupe(c.ProgramId, &.{project}) } },
            },
        }),
        .evaluator = p.evaluator(),
        .root = .of(1),
    };
}

test "an UPDATE is told from other statements by its first word, and other errors belong to their statements" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const memory = lp.arena_create(16384) orelse return error.OutOfMemory;
    defer lp.arena_destroy(memory);
    var programs: Programs = .{ .arena = arena.allocator(), .parse = memory };
    for ([_][]const u8{
        "UPDATE 'f' SET a = 1, b = NULL WHERE k = 2",
        "-- UPDATE\n/* /* a */ comment */ ; update/**/'f' SET a = 1, b = NULL WHERE k = 2; -- SELECT",
    }) |sql| {
        try std.testing.expect(starts(sql));
        const update = (try parse(&programs, sql, .{ .report = .{ .write = unexpectedDiagnostic } })).?;
        try std.testing.expectEqualStrings("f", update.target);
        try std.testing.expectEqual(2, update.sets.len);
        try std.testing.expect(update.sets[0].assignment != null and update.sets[1].assignment == null);
    }
    for ([_][]const u8{
        "",
        "/* never closed: UPDATE 'f' SET a = 1 WHERE k = 2",
        "SELECT update FROM 'f' /* never closed",
        "SELECT INTERVAL '1' nothing FROM 'update'",
        "update_id",
        "'UPDATE'",
        "UPDATE 'f' SET a = 1 WERE k = 2",
        "UPDATE 'f' SET a = 1 WHERE k = 2; SELECT k FROM 'f'",
    }) |sql| if (starts(sql)) {
        try std.testing.expectEqual(null, try parse(&programs, sql, .{ .report = .{ .write = unexpectedDiagnostic } }));
    };
}

fn unexpectedDiagnostic(_: ?*anyopaque, text: []const u8) void {
    std.debug.panic("nobody asked for: {s}", .{text});
}
