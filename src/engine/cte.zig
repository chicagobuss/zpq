//! A query with CTEs or derived tables, for the CLI: the stages `sql_cte.zig` planned, each an ordinary query into a
//! scratch Parquet file, and then the user's own query, with their output and flags, over those files.
const std = @import("std");
const zpq = @import("../zpq.zig");
const sql_cte = zpq.core.expr.sql_cte;
const sql_parser = zpq.core.expr.sql_parser;
const setops = @import("setops.zig");
const Pipe = @import("group_pipe.zig").Pipe;

/// The scratch directory a query's stages go in: `.zpq-cte-PID` where a set operation would put its own.
pub fn scratchDir(arena: std.mem.Allocator, sql: []const u8, dir_hint: ?[]const u8) ![]const u8 {
    return setops.scratchDirPath(arena, &.{sql}, dir_hint, ".zpq-cte-");
}

/// `pipe`: how a query's text is admitted, where a stage's groups may be folded into the query that reads them.
pub fn run(gpa: std.mem.Allocator, io: std.Io, plan: sql_cte.Plan, dir: []const u8, stager: setops.Stager, pipe: ?sql_parser.Admit, limit: ?usize) !void {
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    // Every CTE inlined: nothing to stage.
    if (plan.stages.len == 0) return stager.finish(stager.ptr, plan.sql, .user);
    // The directory's name goes into queries as a quoted path.
    if (std.mem.indexOfAny(u8, dir, "'*\"") != null) {
        stager.say("sql: CTEs and subqueries in FROM keep their scratch files beside the output; its directory name may not contain a quote or a *\n");
        return error.BadArgs;
    }
    if (stager.mem_store == null) try setops.createScratch(io, dir);
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    // The last stage's groups may go straight into the query. Declared before the query runs, which reads its answer.
    var last: ?Pipe = null;
    defer if (last) |*p| p.deinit();
    for (plan.stages, 1..) |s, n| {
        if (s.columns.len == 0) {
            const store = stager.mem_store;
            const outer = if (store) |st| st.pipe else null;
            if (n == plan.stages.len) if (store) |st| if (pipe) |admit| {
                last = .init(st, s.out, plan.sql, admit, limit);
                st.pipe = &last.?;
            };
            defer if (store) |st| {
                st.pipe = outer;
            };
            try stager.stage(stager.ptr, s.sql, s.out, true);
            continue;
        }
        // A column list renames the stage's first columns: zero-copy when the stage stayed in memory,
        // else one pass over its rows on disk.
        const raw = try std.fmt.allocPrint(arena, "{s}.raw.parquet", .{s.out});
        try stager.stage(stager.ptr, s.sql, raw, true);
        if (stager.mem_store) |store| {
            if (try store.renameColumns(raw, s.out, s.columns)) continue;
        }
        const cols = try setops.readColumns(arena, raw);
        var select: std.ArrayList(u8) = .empty;
        for (cols, 0..) |c, i| {
            if (i > 0) try select.appendSlice(arena, ", ");
            try select.appendSlice(arena, try setops.quoted(arena, c.name));
            if (i < s.columns.len) try select.print(arena, " AS {s}", .{try setops.quoted(arena, s.columns[i])});
        }
        try stager.stage(stager.ptr, try std.fmt.allocPrint(arena, "SELECT {s} FROM '{s}'", .{ select.items, raw }), s.out, false);
    }
    // The outer query is the user's, over the scratch files (or in-memory tables) their CTEs and derived tables produced.
    try stager.finish(stager.ptr, plan.sql, .user);
}
