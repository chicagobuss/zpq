//! Browser query execution behind the WASI ABI in `src/wasm.zig`.
const std = @import("std");
const builtin = @import("builtin");
const zpq = @import("zpq");
const engine = zpq.engine;
const Response = @import("service/quoting.zig").Response;

const gpa = std.heap.c_allocator;

// WASI libc++ omits `__cxa_thread_atexit`, which `vendor/snappy` references for its `thread_local`
// `ThreadWorkingMemory` destructor when the Parquet sink links `snappy::Compress`.
export fn __cxa_thread_atexit(_: ?*anyopaque, _: ?*anyopaque, _: ?*anyopaque) c_int {
    return 0;
}

/// What a browser may give a query.
pub fn checked(max_memory: usize, threads: usize) !void {
    if (max_memory == 0 or max_memory > 512 << 20) return error.BadMaxMemory;
    if (threads == 0 or threads > 8) return error.BadThreadCount;
    if (!builtin.cpu.has(.wasm, .atomics) and threads != 1) return error.ThreadsUnavailable;
}

/// The answer to a SELECT over `file`, which it calls `input`: `{"ok":true,"ndjson":"{\"n\":1}\n"}`, built in `memory`.
pub fn answer(memory: std.mem.Allocator, file: []const u8, sql: []const u8, threads: usize, max_memory: usize) ![]u8 {
    var q: engine.Query = undefined;
    q.initMemory(gpa, sql, &.{.{ .name = "input", .bytes = file }}, .{
        .workers = threads,
        .memory = max_memory,
    }, null) catch |err| return switch (err) {
        error.FileNotFound => error.ExpectedInputTable,
        error.TooSmall, error.BadMagic, error.FooterTooLarge => error.NotParquet,
        else => err,
    };
    defer q.deinit();
    var response: Response = undefined;
    try response.begin(memory);
    defer response.out.deinit();
    var sink = engine.jsonl.Sink.initShape(q.schema(), q.shape(), &response.rows.writer, null);
    sink.restart = response.restart();
    _ = q.run(gpa, sink.sink()) catch |err| return Response.noRoom(err);
    const w = response.end() catch |err| return Response.noRoom(err);
    w.writeByte('}') catch |err| return Response.noRoom(err);
    return response.out.toOwnedSlice();
}

const BufTarget = struct {
    buf: *std.ArrayList(u8),
    fn write(ctx: *anyopaque, bytes: []const u8) anyerror!void {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        try self.buf.appendSlice(gpa, bytes);
    }
};

/// A request for `zpq_query_run`, which tests use to run what `zpq query` runs too.
pub fn run(memory: std.mem.Allocator, room: *zpq.core.memory.SharedBudget, request: []const u8) ![]u8 {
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

    try checked(req.max_memory, req.workers);
    room.limit = req.max_memory;

    const files = try gpa.alloc(engine.MemoryFile, req.files.len);
    defer gpa.free(files);
    for (files, req.files) |*dst, src| {
        const bytes: []const u8 = if (src.len == 0) &.{} else @as([*]const u8, @ptrFromInt(src.ptr))[0..src.len];
        dst.* = .{ .name = src.name, .bytes = bytes };
    }

    var diag: zpq.core.diag.Diag = .{};
    var q: engine.Query = undefined;
    try q.initMemory(gpa, req.sql, files, .{
        .workers = req.workers,
        .all_workers = req.workers > 1,
        .memory = req.max_memory,
        .copies = std.mem.eql(u8, req.format, "parquet"),
    }, &diag);
    defer q.deinit();

    var aw: std.Io.Writer.Allocating = .init(gpa);
    defer aw.deinit();

    if (std.mem.eql(u8, req.format, "explain")) {
        const exp: engine.Explain = .{ .out = &aw.writer, .programs = &q.programs };
        try exp.meaning(q.bound);
        try exp.planned(q.plan);
        return jsonOkText(memory, aw.written());
    }

    const out_schema = q.schema();
    if (std.mem.eql(u8, req.format, "jsonl")) {
        var s = engine.jsonl.Sink.init(out_schema, &aw.writer, &diag);
        _ = try q.run(gpa, s.sink());
        return jsonOkText(memory, aw.written());
    }
    if (std.mem.eql(u8, req.format, "json")) {
        var s = engine.json.Sink.init(out_schema, &aw.writer, &diag);
        _ = try q.run(gpa, s.sink());
        return jsonOkText(memory, aw.written());
    }
    if (std.mem.eql(u8, req.format, "csv")) {
        var s = engine.csv.Sink.init(out_schema, &aw.writer, &diag);
        _ = try q.run(gpa, s.sink());
        return jsonOkText(memory, aw.written());
    }
    if (std.mem.eql(u8, req.format, "parquet")) {
        var pq_buf: std.ArrayList(u8) = .empty;
        defer pq_buf.deinit(gpa);
        var bt: BufTarget = .{ .buf = &pq_buf };
        var s = engine.parquet.ParquetSink.initTarget(out_schema, q.parquetLayout(), .{ .ctx = &bt, .write = BufTarget.write });
        defer s.deinit();
        s.options.cuts = s.options.cuts.under(req.max_memory);
        _ = try q.run(gpa, s.sink());
        return std.fmt.allocPrint(memory, "{{\"ok\":true,\"bytes\":{d}}}", .{pq_buf.items.len});
    }
    return error.BadFormat;
}

fn jsonOkText(memory: std.mem.Allocator, text: []const u8) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(memory);
    defer out.deinit();
    try out.writer.writeAll("{\"ok\":true,\"text\":");
    try std.json.Stringify.encodeJsonString(text, .{}, &out.writer);
    try out.writer.writeByte('}');
    return out.toOwnedSlice();
}
