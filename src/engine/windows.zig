//! A query with window functions, for the CLI: the stages `sql_windows.zig` planned. The input query runs into a scratch
//! Parquet file, each pass reads the file before it, sorts a view of the rows for its own PARTITION BY / ORDER BY, and writes
//! one with its columns added (`engine/window.zig`), and the user's own query, with their output and flags, reads the last.
const std = @import("std");
const zpq = @import("../zpq.zig");
const wp = zpq.core.expr.window_plan;
const sql_windows = zpq.core.expr.sql_windows;
const setops = @import("setops.zig");
const window = zpq.engine.window;

var next_window_dir: std.atomic.Value(u32) = .init(0);

pub fn run(
    gpa: std.mem.Allocator,
    io: std.Io,
    env: std.process.Environ,
    plan: wp.Plan,
    dir_hint: ?[]const u8,
    stager: setops.Stager,
    max_memory: usize,
) !void {
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const seq = next_window_dir.fetchAdd(1, .monotonic);
    const prefix = try std.fmt.allocPrint(arena, ".zpq-window-{d}-", .{seq});
    const dir = try setops.makeScratchDir(
        arena,
        io,
        &.{plan.input_sql},
        dir_hint,
        prefix,
        "sql: window functions keep their scratch files beside the output; " ++
            "its directory name may not contain a quote or a *\n",
        stager,
    );
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    const trace = zpq.core.system.winEnvValue(env, "ZPQ_WINDOW_TRACE") != null;
    var current = if (@import("builtin").os.tag == .windows)
        try setops.windowsScratchJoin(arena, dir, "input.parquet")
    else
        try std.fmt.allocPrint(arena, "{s}/input.parquet", .{dir});
    // Traces go to stderr, never through `say`: a service folds what `say` gets into its client's error message.
    if (trace) zpq.core.remote_url.tracePrint("window input: {s}\n", .{plan.input_sql});
    try stager.stage(stager.ptr, plan.input_sql, current, true);

    // Track current in-memory table key so temporary window intermediates are released as soon as
    // the final stage completes or unwinds.
    var live_mem_key: ?[]const u8 = if (stager.mem_store) |store|
        (if (store.get(current) != null) current else null)
    else
        null;
    defer if (live_mem_key) |k| if (stager.mem_store) |store| store.remove(k);

    // Each pass sorts the rows for itself and returns them in input order, staying in query-owned
    // memory when the input staged in memory, or falling back cleanly to disk otherwise.
    for (plan.passes, 0..) |pass, i| {
        const out = if (@import("builtin").os.tag == .windows)
            try setops.windowsScratchJoin(arena, dir, try std.fmt.allocPrint(arena, "pass{d}.parquet", .{i}))
        else
            try std.fmt.allocPrint(arena, "{s}/pass{d}.parquet", .{ dir, i });
        if (live_mem_key != null) {
            const store = stager.mem_store.?;
            try window.runToMem(gpa, store, current, out, pass, stager.threads, trace);
            store.remove(current);
            current = out;
            live_mem_key = out;
        } else {
            try setops.ensureScratchDir(io, dir);
            try window.run(gpa, .{
                .input = current,
                .output = out,
                .pass = pass,
                .max_memory = max_memory,
                .threads = stager.threads,
                .trace = trace,
            });
            current = out;
        }
    }
    const where = if (plan.final_where.len > 0) try std.fmt.allocPrint(arena, " WHERE {s}", .{plan.final_where}) else "";
    const sql = try std.fmt.allocPrint(arena, "SELECT {s} FROM '{s}'{s} {s}", .{ plan.final_items, current, where, plan.final_tail });
    if (trace) zpq.core.remote_url.tracePrint("window final: {s}\n", .{sql});
    // Written from the query `sql_windows.build` admitted: its select items, QUALIFY and ORDER BY were parsed there.
    try stager.finish(stager.ptr, sql, .generated);
}
