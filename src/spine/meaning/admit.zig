//! Query text admission and single-statement parsing for `spine/meaning`.
//!
//! Uses `core/expr/parse_admit.zig` directly (without pulling in `sql_parser.zig`) so thread stack headroom,
//! C-arena memory budget, and expression nesting depth are enforced once at entry.

const std = @import("std");
const parse_admit = @import("../../core/expr/parse_admit.zig");
const tree = @import("tree.zig");

pub const Admit = parse_admit.Admit;
pub const Knob = parse_admit.Admit.Knob;

pub fn parseOne(arena: std.mem.Allocator, memory: tree.Memory, sql: []const u8, admit: ?Admit) !*tree.Node {
    var message: [*c]const u8 = null;
    const statements = try parse_admit.parseAll(
        try arena.dupeSentinel(u8, sql, 0),
        memory,
        &message,
        admit,
        if (admit) |a| a.report else null,
    );
    if (statements == null or statements.*.count != 1) return error.SqlParseError;
    return statements.*.items[0].?;
}
