//! `zpq query --spine`: the query through src/spine. The help doesn't mention it: until the new path answers everything
//! the old one does, it is there to compare the two.

const std = @import("std");
const zpq = @import("zpq");
const spine = zpq.spine;

pub const Options = struct {
    sql: []const u8,
    /// A Parquet file. Without one, the rows go to standard output as JSON lines.
    output: ?[]const u8,
    workers: usize,
    memory: ?usize,
    /// Print what the query means and how it would run, and stop there.
    explain: bool,
    /// `--summary=json`: say on standard error which attempt of the plan gave the answer.
    summary: bool,
};

pub fn run(
    gpa: std.mem.Allocator,
    io: std.Io,
    options: Options,
    transport: ?*spine.Transport,
    diag: *zpq.core.diag.Diag,
) !void {
    var q: spine.Query = undefined;
    try q.init(gpa, options.sql, .{
        .workers = options.workers,
        .memory = options.memory,
        .copies = options.output != null,
    }, transport, diag);
    defer q.deinit();

    if (options.explain) {
        var buffer: [4096]u8 = undefined;
        var out = std.Io.File.stdout().writer(io, &buffer);
        const explain: spine.Explain = .{ .out = &out.interface, .programs = &q.programs };
        try explain.meaning(q.bound);
        try explain.planned(q.plan);
        return out.interface.flush();
    }
    const attempt = if (options.output) |path| try toFile(gpa, io, &q, path) else try toStdout(gpa, &q);
    if (options.summary) std.debug.print("{{\"attempt\":{d}}}\n", .{attempt});
}

fn toStdout(gpa: std.mem.Allocator, q: *const spine.Query) !usize {
    var out: spine.jsonl.Stdout = .{};
    return q.run(gpa, out.open(q.schema()));
}

/// The file is there in full or not at all.
fn toFile(gpa: std.mem.Allocator, io: std.Io, q: *const spine.Query, path: []const u8) !usize {
    var publication: zpq.output_publication.OutputPublication = .{};
    defer publication.abort();
    _ = try publication.prepare(io, path, &.{});
    const file = try spine.parquet.ParquetSink.init(gpa, q.schema());
    defer file.deinit();
    const attempt = try q.run(gpa, file.sink());
    try zpq.local_fs.writeAll(publication.fd orelse return error.BadOutputUrl, file.committed);
    try publication.commit(io);
    return attempt;
}
