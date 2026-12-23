//! WASI reactor and type-check entry for the new spine engine (serial and threaded).
//!
//! `src/wasm.zig` still drives the old engine and never imports `src/spine/`, so `zig build wasm-compile`
//! compiles this module alongside `src/wasm.zig` to type-check `bind`, `choose`, `drive`, `read`, every step
//! in `work.zig`, `explain`, and all four output sinks against a 32-bit `usize`. `zig build zpq-wasm-spine`
//! links the same module as a WASI reactor for in-memory SQL execution (serial or shared-memory threaded).
const std = @import("std");
const builtin = @import("builtin");
const zpq = @import("zpq");
const spine = zpq.spine;

const gpa = std.heap.c_allocator;
pub const os = struct {
    pub const heap = struct {
        pub const page_allocator = gpa;
    };
};

var response: []u8 = &.{};

// WASI libc++ omits `__cxa_thread_atexit`, which `vendor/snappy` references for its `thread_local`
// `ThreadWorkingMemory` destructor when the Parquet sink links `snappy::Compress`.
export fn __cxa_thread_atexit(_: ?*anyopaque, _: ?*anyopaque, _: ?*anyopaque) c_int {
    return 0;
}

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

const BufTarget = struct {
    buf: *std.ArrayList(u8),
    fn write(ctx: *anyopaque, bytes: []const u8) anyerror!void {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        try self.buf.appendSlice(gpa, bytes);
    }
};

export fn zpq_spine_run(request_ptr: [*]const u8, request_len: usize) c_int {
    gpa.free(response);
    response = &.{};
    response = runRequest(request_ptr[0..request_len]) catch |err| {
        response = std.fmt.allocPrint(gpa, "{{\"error\":\"{s}\"}}", .{@errorName(err)}) catch return -1;
        return 1;
    };
    return 0;
}

fn runRequest(request: []const u8) ![]u8 {
    const FileSpec = struct {
        name: []const u8,
        ptr: usize,
        len: usize,
    };
    const Request = struct {
        sql: []const u8,
        files: []const FileSpec,
        workers: usize = 1,
        max_memory: usize = 256 << 20,
        format: []const u8 = "jsonl",
    };

    const parsed = try std.json.parseFromSlice(Request, gpa, request, .{});
    defer parsed.deinit();
    const req = parsed.value;

    if (req.max_memory == 0 or req.max_memory > 512 << 20) return error.BadMaxMemory;
    if (req.workers == 0 or req.workers > 8) return error.BadThreadCount;
    if (!builtin.cpu.has(.wasm, .atomics) and req.workers != 1) return error.ThreadsUnavailable;

    const files = try gpa.alloc(spine.MemoryFile, req.files.len);
    defer gpa.free(files);
    for (files, req.files) |*dst, src| {
        const bytes: []const u8 = if (src.len == 0) &.{} else @as([*]const u8, @ptrFromInt(src.ptr))[0..src.len];
        dst.* = .{ .name = src.name, .bytes = bytes };
    }

    var diag: zpq.core.diag.Diag = .{};
    var q: spine.Query = undefined;
    try q.initMemory(gpa, req.sql, files, .{
        .workers = req.workers,
        .all_workers = req.workers > 1,
        .memory = req.max_memory,
    }, &diag);
    defer q.deinit();

    var aw: std.Io.Writer.Allocating = .init(gpa);
    defer aw.deinit();

    if (std.mem.eql(u8, req.format, "explain")) {
        const exp: spine.Explain = .{ .out = &aw.writer, .programs = &q.programs };
        try exp.meaning(q.bound);
        try exp.planned(q.plan);
        return jsonOkText(aw.written());
    }

    const out_schema = q.schema();
    if (std.mem.eql(u8, req.format, "jsonl")) {
        var s = spine.jsonl.Sink.init(out_schema, &aw.writer, &diag);
        _ = try q.run(gpa, s.sink());
        return jsonOkText(aw.written());
    }
    if (std.mem.eql(u8, req.format, "json")) {
        var s = spine.json.Sink.init(out_schema, &aw.writer, &diag);
        _ = try q.run(gpa, s.sink());
        return jsonOkText(aw.written());
    }
    if (std.mem.eql(u8, req.format, "csv")) {
        var s = spine.csv.Sink.init(out_schema, &aw.writer, &diag);
        _ = try q.run(gpa, s.sink());
        return jsonOkText(aw.written());
    }
    if (std.mem.eql(u8, req.format, "parquet")) {
        var pq_buf: std.ArrayList(u8) = .empty;
        defer pq_buf.deinit(gpa);
        var bt: BufTarget = .{ .buf = &pq_buf };
        var s = spine.parquet.ParquetSink.initTarget(out_schema, q.parquetLayout(), .{ .ctx = &bt, .write = BufTarget.write });
        defer s.deinit();
        s.options.cuts = s.options.cuts.under(req.max_memory);
        _ = try q.run(gpa, s.sink());
        return std.fmt.allocPrint(gpa, "{{\"ok\":true,\"bytes\":{d}}}", .{pq_buf.items.len});
    }
    return error.BadFormat;
}

fn jsonOkText(text: []const u8) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(gpa);
    defer out.deinit();
    try out.writer.writeAll("{\"ok\":true,\"text\":");
    try std.json.Stringify.encodeJsonString(text, .{}, &out.writer);
    try out.writer.writeByte('}');
    return out.toOwnedSlice();
}
