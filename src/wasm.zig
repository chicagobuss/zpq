//! The browser's ABI: a SELECT over one Parquet file, `input`, that is in memory. All input bytes belong to the caller.
const std = @import("std");
const builtin = @import("builtin");
const zpq = @import("zpq");
const reactor = @import("reactor");
const query = @import("wasm_query.zig");
const ledger = zpq.core.memory;

const gpa = std.heap.c_allocator;
pub const os = struct {
    pub const heap = struct {
        pub const page_allocator = gpa;
    };
};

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

/// A SELECT over several files, with the format of the answer in the request, exported for the WASI smoke test.
fn zpq_query_run(request: [*]const u8, request_len: usize) callconv(.c) c_int {
    return respond(query.run, .{ responses.allocator(), &room, request[0..request_len] });
}
comptime {
    if (reactor.with_run) @export(&zpq_query_run, .{ .name = "zpq_query_run" });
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
    try query.checked(asked.max_memory, asked.threads);
    room.limit = asked.max_memory;
    const memory = responses.allocator();
    return query.answer(memory, file, asked.sql, asked.threads, asked.max_memory);
}
