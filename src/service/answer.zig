//! Requests that the new engine answers (`route.zig` sends them here). What every request needs whichever engine
//! answers it stays in `handler.zig`: reading it, its share of the memory, the cap on its answer, errors and profiles.

const std = @import("std");
const zpq = @import("zpq");
const spine = zpq.spine;
const engine = zpq.engine;
const Diag = zpq.core.diag.Diag;
const JsonQuoting = @import("quoting.zig").JsonQuoting;

/// What a request needs to run, whatever it asks for.
pub const Setting = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    env: std.process.Environ,
    /// The connections of whoever answers many requests, and what it knows of the files they read.
    connections: *spine.Transport.Pool,
    known: *zpq.io.meta_cache.MetaCache,
    /// For the whole query, granted already.
    memory: usize,
    workers: usize,
    scan_all: bool,
    admit: spine.Admit,
    diag: *Diag,
};

/// One query on its way to an answer.
const Running = struct {
    transport: spine.Transport,
    q: spine.Query,

    fn init(r: *Running, setting: Setting, asked: spine.Query.Source) !void {
        r.transport = .{
            .gpa = setting.gpa,
            .io = setting.io,
            .env = setting.env,
            .lent = setting.connections,
            .known = setting.known,
        };
        errdefer r.transport.deinit();
        try r.q.initSource(setting.gpa, asked, null, .{
            .workers = setting.workers,
            .memory = setting.memory,
            .scan_all = setting.scan_all,
            .admit = setting.admit,
        }, &r.transport, setting.diag);
    }

    fn deinit(r: *Running) void {
        r.q.deinit();
        r.transport.deinit();
    }
};

/// The answer in columns, for whoever takes them as they come. The response is an empty object.
pub fn arrow(setting: Setting, memory: std.mem.Allocator, asked: spine.Query.Source, out: spine.arrow.Out) ![]u8 {
    var running: Running = undefined;
    try running.init(setting, asked);
    defer running.deinit();
    const q = &running.q;
    var names: std.heap.ArenaAllocator = .init(setting.gpa);
    defer names.deinit();
    const columns: spine.arrow.Columns = try .of(names.allocator(), q.schema(), q.shape());
    var sink: spine.arrow.Sink = .init(columns, out, setting.diag);
    _ = try q.run(setting.gpa, sink.sink());
    return memory.dupe(u8, "{}");
}

/// The answer to one SQL text as a response, built in `memory`:
/// `{"ok":true,"ndjson":"{\"n\":1}\n"}`, and `"decimal"` with the names of the columns that are DECIMAL.
pub fn sql(setting: Setting, memory: std.mem.Allocator, text: []const u8) ![]u8 {
    var running: Running = undefined;
    try running.init(setting, .{ .sql = text });
    defer running.deinit();
    const q = &running.q;
    var response: Response = undefined;
    try response.begin(memory);
    defer response.out.deinit();
    var sink = spine.jsonl.Sink.initShape(q.schema(), q.shape(), &response.rows.writer, setting.diag);
    sink.restart = response.restart();
    _ = q.run(setting.gpa, sink.sink()) catch |err| return noRoom(err);
    return response.finish(q.schema()) catch |err| return noRoom(err);
}

/// All that can go wrong when a response is written is that there is no more memory for it.
fn noRoom(err: anyerror) anyerror {
    return if (err == error.WriteFailed) error.OutOfMemory else err;
}

/// A response with the rows inside, quoted as they are written, so that they're never there twice.
const Response = struct {
    out: std.Io.Writer.Allocating,
    buffer: [4096]u8,
    rows: JsonQuoting,

    const before = "{\"ok\":true,\"ndjson\":\"";

    fn begin(r: *Response, memory: std.mem.Allocator) !void {
        r.out = .init(memory);
        errdefer r.out.deinit();
        try r.out.writer.writeAll(before);
        r.rows = .init(&r.out.writer, &r.buffer);
    }

    /// An attempt that is given up leaves nothing: the next one begins with the first row.
    fn restart(r: *Response) spine.Restart {
        return .{ .ctx = r, .run = again };
    }

    fn again(ctx: *anyopaque) anyerror!void {
        const r: *Response = @ptrCast(@alignCast(ctx));
        r.out.shrinkRetainingCapacity(before.len);
        r.rows = .init(&r.out.writer, &r.buffer);
    }

    fn finish(r: *Response, schema: spine.contract.Schema) ![]u8 {
        try r.rows.finish();
        const w = &r.out.writer;
        try w.writeByte('"');
        var between: []const u8 = ",\"decimal\":[";
        for (schema) |field| if (field.meaning == .decimal) {
            try w.writeAll(between);
            between = ",";
            try engine.writeJsonQuoted(w, field.name);
        };
        if (between.len == 1) try w.writeByte(']');
        try w.writeByte('}');
        return r.out.toOwnedSlice();
    }
};
