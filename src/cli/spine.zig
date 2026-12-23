//! `zpq query --spine`: the query through src/spine. The help doesn't mention it: until the new path answers everything
//! the old one does, it is there to compare the two.

const std = @import("std");
const zpq = @import("zpq");
const spine = zpq.spine;

pub const Options = struct {
    sql: []const u8,
    /// A Parquet file. Without one, the rows go to standard output as JSON lines.
    output: ?[]const u8,
    fsync: bool = zpq.output_publication.default_fsync,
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
    transport: *spine.Transport,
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
    const attempt = if (options.output) |path| try toFile(gpa, io, &q, path, options.fsync) else try toStdout(gpa, &q);
    if (options.summary) std.debug.print("{{\"attempt\":{d}}}\n", .{attempt});
}

fn toStdout(gpa: std.mem.Allocator, q: *const spine.Query) !usize {
    var out: spine.jsonl.Stdout = .{};
    return q.run(gpa, out.open(q.schema()));
}

fn collectInputs(gpa: std.mem.Allocator, sources: anytype) !std.ArrayList([]const u8) {
    var list: std.ArrayList([]const u8) = .empty;
    errdefer list.deinit(gpa);
    for (sources) |src| {
        if (src.paths.len == 0) {
            try list.append(gpa, src.name);
        } else {
            try list.appendSlice(gpa, src.paths);
        }
    }
    return list;
}

/// The file is there in full or not at all.
fn toFile(gpa: std.mem.Allocator, io: std.Io, q: *const spine.Query, path: []const u8, fsync: bool) !usize {
    var inputs = try collectInputs(gpa, q.bound.sources);
    defer inputs.deinit(gpa);
    var publication: zpq.output_publication.OutputPublication = .{ .fsync = fsync };
    defer publication.abort();
    _ = publication.prepare(io, path, inputs.items) catch |err| {
        switch (err) {
            error.InputOutputSame => std.debug.print("zpq query: input and output must be different files\n", .{}),
            error.OutputNotRegular => std.debug.print("zpq query: output must be a regular file\n", .{}),
            else => {},
        }
        return err;
    };
    const file = try spine.parquet.ParquetSink.init(gpa, q.schema());
    defer file.deinit();
    const attempt = try q.run(gpa, file.sink());
    try zpq.local_fs.writeAll(publication.fd orelse return error.BadOutputUrl, file.committed);
    try publication.commit(io);
    return attempt;
}

test "spine cli: collectInputs uses name when paths is empty" {
    const FakeSource = struct { name: []const u8, paths: []const []const u8 = &.{} };
    const sources = [_]FakeSource{
        .{ .name = "one.parquet" },
        .{ .name = "*.parquet", .paths = &.{ "a.parquet", "b.parquet" } },
    };
    var got = try collectInputs(std.testing.allocator, &sources);
    defer got.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 3), got.items.len);
    try std.testing.expectEqualStrings("one.parquet", got.items[0]);
    try std.testing.expectEqualStrings("a.parquet", got.items[1]);
    try std.testing.expectEqualStrings("b.parquet", got.items[2]);
}

test "spine cli: toFile refuses input-is-output (direct and symlink) and directory targets before writing" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir_path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(dir_path);
    const in_path = try std.fs.path.join(a, &.{ dir_path, "in.parquet" });
    defer a.free(in_path);
    const link_path = try std.fs.path.join(a, &.{ dir_path, "link.parquet" });
    defer a.free(link_path);

    // Use tracked local Parquet test fixture copied into tmpDir so bytes stay isolated.
    const src_bytes = try std.Io.Dir.cwd().readFileAlloc(io, "packaging/fixtures/tiny.parquet", a, .limited(16 << 20));
    defer a.free(src_bytes);
    try tmp.dir.writeFile(io, .{ .sub_path = "in.parquet", .data = src_bytes });
    try tmp.dir.symLink(io, in_path, "link.parquet", .{});

    const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}'", .{in_path});
    defer a.free(sql);
    var transport: spine.Transport = .{ .gpa = a, .io = io, .env = .empty };
    defer transport.deinit();
    var diag: zpq.core.diag.Diag = .{};
    try std.testing.expectError(error.InputOutputSame, run(a, io, .{
        .sql = sql,
        .output = in_path,
        .fsync = false,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &transport, &diag));
    try std.testing.expectError(error.InputOutputSame, run(a, io, .{
        .sql = sql,
        .output = link_path,
        .fsync = false,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &transport, &diag));
    try std.testing.expectError(error.OutputNotRegular, run(a, io, .{
        .sql = sql,
        .output = dir_path,
        .fsync = false,
        .workers = 1,
        .memory = null,
        .explain = false,
        .summary = false,
    }, &transport, &diag));

    const after_bytes = try tmp.dir.readFileAlloc(io, "in.parquet", a, .limited(16 << 20));
    defer a.free(after_bytes);
    try std.testing.expectEqualSlices(u8, src_bytes, after_bytes);

    var it = tmp.dir.iterate();
    while (try it.next(io)) |entry| {
        try std.testing.expect(!std.mem.endsWith(u8, entry.name, ".zpq-tmp"));
    }
}
