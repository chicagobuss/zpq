//! Query text admission and single-statement parsing for `engine/meaning`.
//!
//! `core/expr/parse_admit.zig` holds the text to the thread's stack, the memory of its parse and the depth of its
//! expressions, once, at the entry.

const std = @import("std");
const build_options = @import("build_options");
const parse_admit = @import("../../core/expr/parse_admit.zig");
const lp = @import("liteparser_c");
const tree = @import("tree.zig");

pub const countBlock = parse_admit.countBlock;
pub const Admit = parse_admit.Admit;

pub fn parseOne(arena: std.mem.Allocator, memory: tree.Memory, sql: []const u8, admit: ?Admit) !*tree.Node {
    if (comptime !build_options.enable_sql) {
        _ = .{ arena, memory, sql, admit };
        return error.SqlNotCompiledIn;
    }
    const report: parse_admit.Report = if (admit) |a| a.report else .{};
    var message: [*c]const u8 = null;
    const statements = try parse_admit.parseAll(
        try arena.dupeSentinel(u8, sql, 0),
        memory,
        &message,
        admit,
        report,
        lp.LP_ALL_FORMS,
    );
    if (statements == null or statements.*.count == 0) {
        if (message) |m| {
            const msg = std.mem.span(m);
            if (std.mem.endsWith(u8, msg, ": near \".\": syntax error"))
                parse_admit.emitRedacted(
                    report,
                    "sql parse error: {s}\n  a name takes at most two dots; quote a longer name, " ++
                        "as in `t.\"a.b.c\"` behind a table or `\"a.b.c.d\"` without one\n",
                    .{msg},
                )
            else
                parse_admit.emitRedacted(report, "sql parse error: {s}\n", .{msg});
        } else parse_admit.emitRedacted(report, "sql: the query is empty\n", .{});
        return error.SqlParseError;
    }
    if (statements.*.count != 1) {
        parse_admit.emitRedacted(report, "sql: only a single statement is supported (found {d})\n", .{statements.*.count});
        return error.MultipleStatements;
    }
    return statements.*.items[0].?;
}

test "admit: a parse error near a dot hints how to quote paths with more than two dots" {
    if (comptime !build_options.enable_sql) return;
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const memory = lp.arena_create(16384) orelse return error.OutOfMemory;
    defer lp.arena_destroy(memory);
    var said: std.ArrayList(u8) = .empty;
    defer said.deinit(t.allocator);
    const report: parse_admit.Report = .{ .context = &said, .write = struct {
        fn write(ctx: ?*anyopaque, text: []const u8) void {
            const out: *std.ArrayList(u8) = @ptrCast(@alignCast(ctx.?));
            out.appendSlice(t.allocator, text) catch @panic("out of memory");
        }
    }.write };

    try t.expectError(
        error.SqlParseError,
        parseOne(arena.allocator(), memory, "SELECT q.a.b.v FROM 'f.parquet' q", .{ .report = report }),
    );
    const want = "a name takes at most two dots; quote a longer name, " ++
        "as in `t.\"a.b.c\"` behind a table or `\"a.b.c.d\"` without one";
    try t.expect(std.mem.indexOf(u8, said.items, want) != null);

    said.clearRetainingCapacity();
    try t.expectError(
        error.SqlParseError,
        parseOne(arena.allocator(), memory, "SELECT FROM 'f.parquet'", .{ .report = report }),
    );
    try t.expect(std.mem.indexOf(u8, said.items, "at most two dots") == null);
}
