//! The browser's ABI: a SELECT over one Parquet file, `input`, that is in memory. All input bytes belong to the caller.
const std = @import("std");
const builtin = @import("builtin");
const zpq = @import("zpq");
const reactor = @import("reactor");
const spine = @import("wasm_spine.zig");
const ledger = zpq.core.memory;

const gpa = std.heap.c_allocator;
pub const os = struct {
    pub const heap = struct {
        pub const page_allocator = gpa;
    };
};

/// One engine is in the program: the one that every other query has too, or the new one where somebody asked for it.
const engine: zpq.route.Engine = if (reactor.spine) .spine else zpq.route.default;

var response: []u8 = &.{};
/// What a response may take up while it is written. It isn't part of what the query holds.
var room: ledger.SharedBudget = .{ .limit = 0 };
var responses: ledger.Charged = .{ .child = gpa, .budget = &room };

export fn zpq_alloc(len: usize) usize {
    const bytes = gpa.alloc(u8, len) catch return 0;
    return @intFromPtr(bytes.ptr);
}
export fn zpq_free(ptr: usize, len: usize) void {
    gpa.free(@as([*]u8, @ptrFromInt(ptr))[0..len]);
}
export fn zpq_pool_threads() usize {
    return if (builtin.single_threaded) 0 else zpq.core.spawn.Pool.threadCount();
}
export fn zpq_response_ptr() usize {
    return @intFromPtr(response.ptr);
}
export fn zpq_response_len() usize {
    return response.len;
}

export fn zpq_run(file: [*]const u8, file_len: usize, request: [*]const u8, request_len: usize) c_int {
    return respond(run, .{ file[0..file_len], request[0..request_len] });
}

/// A SELECT over several files, with the format of the answer in the request. Only for comparing the engines.
fn zpq_spine_run(request: [*]const u8, request_len: usize) callconv(.c) c_int {
    return respond(spine.run, .{ responses.allocator(), &room, request[0..request_len] });
}
comptime {
    if (reactor.spine) @export(&zpq_spine_run, .{ .name = "zpq_spine_run" });
}

fn respond(comptime answer: anytype, asked: anytype) c_int {
    const memory = responses.allocator();
    memory.free(response);
    response = &.{};
    responses.refused = .init(false);
    response = @call(.auto, answer, asked) catch |err| {
        const why = if (responses.refused.load(.monotonic)) error.ResultTooLarge else err;
        // There is always room for this.
        room.limit = std.math.maxInt(usize);
        response = std.fmt.allocPrint(memory, "{{\"error\":\"{s}\"}}", .{@errorName(why)}) catch return -1;
        return 1;
    };
    return 0;
}

fn run(file: []const u8, request: []const u8) ![]u8 {
    const Request = struct { sql: []const u8, max_memory: usize = 256 << 20, threads: usize = 1 };
    const req = try std.json.parseFromSlice(Request, gpa, request, .{});
    defer req.deinit();
    const asked = req.value;
    try spine.checked(asked.max_memory, asked.threads);
    room.limit = asked.max_memory;
    const memory = responses.allocator();
    return switch (engine) {
        .spine => spine.answer(memory, file, asked.sql, asked.threads, asked.max_memory),
        .today => today(memory, file, asked.sql, asked.threads, asked.max_memory),
    };
}

fn today(memory: std.mem.Allocator, file: []const u8, sql: []const u8, threads: usize, max_memory: usize) ![]u8 {
    // The parse draws on the request's own budget, as every entry's does.
    const query = try zpq.core.expr.sql_parser.parseSqlPlanWith(
        gpa,
        sql,
        .{ .max_memory = max_memory },
    );
    defer query.deinit(gpa);
    if (!std.mem.eql(u8, query.table_name, "input")) return error.ExpectedInputTable;
    if (!query.is_aggregate) return error.AggregateSqlOnly;
    const syn = query.syntax orelse return error.AggregateSqlOnly;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const meta = zpq.core.parquet.metadata.open(a, file) catch |err| return switch (err) {
        error.EncryptedFile => error.EncryptedFile,
        error.ExternalColumnChunk => error.ExternalColumnChunk,
        error.InvalidDecimalType => error.InvalidDecimalType,
        else => error.NotParquet,
    };
    var held: ledger.SharedBudget = .{ .limit = max_memory };
    const parsed = zpq.core.meaning.ParsedQuery.fromSyntax(syn, zpq.core.rules.Rules.wasm, query.result_order, null);
    const str = zpq.core.resolver.SingleTableResolver.init(&meta);
    const bound = try zpq.core.meaning.bindAggregate(a, &parsed, str.resolver(), .{ .ledger = &held });
    defer held.release(bound.program_charged);
    const layout = bound.layout.?;
    var result = try zpq.core.scan.runMultiAggregate(gpa, a, .{
        .inputs = &.{.{ .name = "input", .bytes = file }},
        .metas = (&meta)[0..1],
        .bound_aggregate = &bound,
        .select_cols = if (layout.select_cols.len > 0) layout.select_cols else null,
        .result_order = layout.cut_order,
        .post_order = if (layout.semantic_order.post) layout.semantic_order else null,
        .result_width = if (layout.post_plan) |*pp| pp.width else 0,
        .max_memory = max_memory,
        .ledger = &held,
        .parallelism = threads,
    });
    defer result.deinit(gpa);
    if (layout.semantic_order.post and result.output.group_rows == null) try scalarAsRows(gpa, &result);
    const program: zpq.core.result_program.ResultProgram = .{
        .order = layout.semantic_order,
        .visible = result.visible_cols,
        .select = layout.select_cols,
        .calls = result.state.agg_calls,
        .sources = result.state.agg_sources,
        .workers = threads,
        .budget = &held,
        .post_plan = if (layout.post_plan) |*pp| pp else null,
        .post_plan_err = layout.post_plan_err,
    };
    try program.finish(gpa, &result.output, &result.state.group_col_types);
    const kinds = try zpq.engine.answerTextKinds(gpa, result.output, result.state, true, null);
    defer gpa.free(kinds);
    const types = try zpq.engine.answerTypes(gpa, result.output, result.state);
    defer gpa.free(types);
    var ndjson: std.Io.Writer.Allocating = .init(gpa);
    defer ndjson.deinit();
    try zpq.engine.writeAggregateText(&ndjson.writer, result.output, kinds, types, result.output.rowCount(), .jsonl);
    var out: std.Io.Writer.Allocating = .init(memory);
    defer out.deinit();
    try out.writer.writeAll("{\"ok\":true,\"ndjson\":");
    try zpq.engine.writeJsonQuoted(&out.writer, ndjson.written());
    try out.writer.writeByte('}');
    return out.toOwnedSlice();
}

/// Pure-core counterpart to `engine.scalarAsRows` so WASM avoids pulling native I/O.
fn scalarAsRows(alloc: std.mem.Allocator, r: *zpq.core.scan.MultiAggResult) !void {
    const out = &r.output;
    const aggs = out.aggs;
    std.debug.assert(aggs.len == r.state.agg_calls.len);
    const types = try alloc.alloc(zpq.core.scan.GroupColType, aggs.len);
    errdefer alloc.free(types);
    for (types, r.state.agg_calls, r.state.agg_sources) |*ty, call, source| ty.* = .ofAgg(call, source);
    const names = try alloc.alloc([]const u8, aggs.len);
    errdefer alloc.free(names);
    const slab = try alloc.alloc(zpq.core.scan.AggValue, aggs.len);
    errdefer alloc.free(slab);
    const rows = try alloc.alloc([]const zpq.core.scan.AggValue, 1);
    for (aggs, names, slab) |item, *name, *cell| {
        name.* = item.alias;
        cell.* = item.value;
    }
    rows[0] = slab;
    alloc.free(aggs);
    out.aggs = &.{};
    out.group_cols = names;
    out.group_rows = rows;
    out.slab = slab;
    out.owned_types = types;
    r.state.group_col_types = types;
}
