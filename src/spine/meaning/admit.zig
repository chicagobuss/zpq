//! Query text admission and single-statement parsing for `spine/meaning`.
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
pub const Knob = parse_admit.Admit.Knob;

pub fn parseOne(arena: std.mem.Allocator, memory: tree.Memory, sql: []const u8, admit: ?Admit) !*tree.Node {
    if (comptime !build_options.enable_sql) {
        _ = .{ arena, memory, sql, admit };
        return error.SqlNotCompiledIn;
    }
    const report = if (admit) |a| a.report else null;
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
        if (message) |m|
            parse_admit.emitRedacted(report, "sql parse error: {s}\n", .{std.mem.span(m)})
        else
            parse_admit.emitRedacted(report, "sql: the query is empty\n", .{});
        return error.SqlParseError;
    }
    if (statements.*.count != 1) {
        parse_admit.emitRedacted(report, "sql: only a single statement is supported (found {d})\n", .{statements.*.count});
        return error.MultipleStatements;
    }
    return statements.*.items[0].?;
}
