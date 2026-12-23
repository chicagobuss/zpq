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
};

pub fn run(gpa: std.mem.Allocator, io: std.Io, options: Options, transport: ?*spine.Transport) !void {
    var q: spine.Query = undefined;
    try q.init(gpa, options.sql, .{ .workers = options.workers, .memory = options.memory }, transport);
    defer q.deinit();

    if (options.explain) {
        var buffer: [4096]u8 = undefined;
        var out = std.Io.File.stdout().writer(io, &buffer);
        const explain: spine.Explain = .{ .out = &out.interface, .programs = &q.programs };
        try explain.meaning(q.bound);
        try explain.planned(q.plan);
        return out.interface.flush();
    }
    const path = options.output orelse {
        var out: spine.jsonl.Stdout = .{};
        return q.run(gpa, out.open(q.schema()));
    };
    var publication: zpq.output_publication.OutputPublication = .{};
    defer publication.abort();
    _ = try publication.prepare(io, path, &.{});
    const file = try spine.parquet.ParquetSink.init(gpa, q.schema());
    defer file.deinit();
    try q.run(gpa, file.sink());
    try zpq.local_fs.writeAll(publication.fd orelse return error.BadOutputUrl, file.committed);
    try publication.commit(io);
}
