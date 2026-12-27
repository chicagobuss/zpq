//! The test runner of `-Dtest-parts=N`: Zig's own, for a process that has some of the tests to run and not all.
//!
//!     test --part=K/N --ran=FILE --listen=-    says it has every Nth test, from the Kth on, and notes in FILE which
//!                                              ones came to an end and how long each took
//!     test --all-ran FILE...                   fails unless the files together have each test of this binary once
//!
//! The build runner asks each process for its tests and runs them one by one. So a test that fails, leaks, crashes or
//! hangs is reported by its name as ever, and the tests after a crash still run, in a new process.
const builtin = @import("builtin");
const std = @import("std");
const Io = std.Io;
const testing = std.testing;
const panic = std.debug.panic;

pub const std_options: std.Options = .{ .logFn = log };

/// All tests of this binary, which the linker lists: known only once it runs.
var tests: []const std.lang.TestFn = &.{};
const own_io: Io = Io.Threaded.global_single_threaded.io();
var log_err_count: usize = 0;
var is_fuzz_test: bool = false;

const Part = struct {
    k: usize = 0,
    n: usize = 1,

    fn parse(text: []const u8) ?Part {
        const slash = std.mem.indexOfScalar(u8, text, '/') orelse return null;
        const p: Part = .{
            .k = std.fmt.parseInt(usize, text[0..slash], 10) catch return null,
            .n = std.fmt.parseInt(usize, text[slash + 1 ..], 10) catch return null,
        };
        return if (p.k < p.n) p else null;
    }
    fn len(p: Part) usize {
        return if (tests.len <= p.k) 0 else (tests.len - p.k - 1) / p.n + 1;
    }
    /// The place among all tests of this part's test `i`.
    fn at(p: Part, i: usize) usize {
        return p.k + i * p.n;
    }
};

pub fn main(init: std.process.Init.Minimal) void {
    tests = builtin.test_functions;
    var buffer: [64 << 10]u8 = undefined;
    var fixed: std.heap.FixedBufferAllocator = .init(&buffer);
    const args = init.args.toSlice(fixed.allocator()) catch |err| panic("can't read the arguments: {t}", .{err});
    var part: Part = .{};
    var ran: ?[]const u8 = null;
    for (args[1..], 1..) |arg, i| {
        if (std.mem.eql(u8, arg, "--all-ran")) {
            return allRan(args[i + 1 ..]) catch |err| panic("can't tell whether all tests ran: {t}", .{err});
        } else if (std.mem.startsWith(u8, arg, "--part=")) {
            part = Part.parse(arg["--part=".len..]) orelse panic("not a part: {s}", .{arg});
        } else if (std.mem.startsWith(u8, arg, "--ran=")) {
            ran = arg["--ran=".len..];
        } else if (std.mem.startsWith(u8, arg, "--seed=")) {
            const seed = arg["--seed=".len..];
            testing.random_seed = std.fmt.parseUnsigned(u32, seed, 0) catch panic("not a seed: {s}", .{arg});
        } else if (!std.mem.eql(u8, arg, "--listen=-") and !std.mem.startsWith(u8, arg, "--cache-dir=")) {
            panic("unknown argument: {s}", .{arg});
        }
    }
    const notes = ran orelse panic("--ran=FILE is missing", .{});
    serve(init, part, notes) catch |err| panic("the test runner failed: {t}", .{err});
}

fn serve(init: std.process.Init.Minimal, part: Part, ran: []const u8) !void {
    var in_buffer: [4096]u8 = undefined;
    var out_buffer: [4096]u8 = undefined;
    var in: Io.File.Reader = .initStreaming(.stdin(), own_io, &in_buffer);
    var out: Io.File.Writer = .initStreaming(.stdout(), own_io, &out_buffer);
    var server: std.zig.Server = .{ .in = &in.interface, .out = &out.interface };
    try server.serveStringMessage(.zig_version, builtin.zig_version_string);

    while (true) {
        const message = try server.receiveMessage();
        switch (message.tag) {
            .exit => std.process.exit(0),
            .query_test_metadata => {
                // Asked of the first process only: one that takes over after a crash adds to its notes.
                (try Io.Dir.cwd().createFile(own_io, ran, .{})).close(own_io);
                try serveNames(&server, part);
            },
            .run_test => {
                const i = try server.receiveBody_u32();
                const index = part.at(i);
                testing.environ = init.environ;
                testing.allocator_instance = .init(std.heap.page_allocator, .{
                    .canary = 0xc3a701ba,
                    .check_write_after_free = true,
                });
                testing.io_instance = .init(testing.allocator, .{ .argv0 = .init(init.args), .environ = init.environ });
                testing.log_level = .warn;
                log_err_count = 0;
                is_fuzz_test = false;
                try server.serveStringMessage(.test_started, &.{});

                const Results = std.zig.Server.Message.TestResults;
                const start = Io.Clock.awake.now(own_io);
                const status: Results.Status = if (tests[index].func()) |_| .pass else |err| switch (err) {
                    error.SkipZigTest => .skip,
                    else => blk: {
                        if (@errorReturnTrace()) |trace| std.debug.dumpErrorReturnTrace(trace);
                        break :blk .fail;
                    },
                };
                const took = start.durationTo(Io.Clock.awake.now(own_io));
                testing.io_instance.deinit();
                const leaks = testing.allocator_instance.deinit();
                try note(ran, index, status, took.toMilliseconds());
                try server.serveTestResults(.{ .index = i, .flags = .{
                    .status = status,
                    .fuzz = is_fuzz_test,
                    .log_err_count = std.math.lossyCast(@FieldType(Results.Flags, "log_err_count"), log_err_count),
                    .leak_count = std.math.lossyCast(@FieldType(Results.Flags, "leak_count"), leaks),
                } });
            },
            else => panic("unknown message: {x}", .{@backingInt(message.tag)}),
        }
    }
}

fn serveNames(server: *std.zig.Server, part: Part) !void {
    const a = std.heap.page_allocator;
    const names = try a.alloc(u32, part.len());
    defer a.free(names);
    const panics = try a.alloc(u32, names.len);
    defer a.free(panics);
    @memset(panics, 0);
    var text: std.ArrayList(u8) = .empty;
    defer text.deinit(a);
    try text.append(a, 0); // place 0 stands for no text
    for (names, 0..) |*name, i| {
        name.* = @intCast(text.items.len);
        try text.appendSlice(a, tests[part.at(i)].name);
        try text.append(a, 0);
    }
    try server.serveTestMetadata(.{ .names = names, .expected_panic_msgs = panics, .string_bytes = text.items });
}

/// One line for each test that came to an end: its place, how it ended, milliseconds, its name.
fn note(ran: []const u8, index: usize, status: anytype, ms: i64) !void {
    const file = try Io.Dir.cwd().openFile(own_io, ran, .{ .mode = .read_write });
    defer file.close(own_io);
    var line: [4096]u8 = undefined;
    const name = tests[index].name[0..@min(tests[index].name.len, 4000)];
    const text = try std.fmt.bufPrint(&line, "{d} {t} {d} {s}\n", .{ index, status, ms, name });
    try file.writePositionalAll(own_io, text, (try file.stat(own_io)).size);
}

fn allRan(files: []const []const u8) !void {
    var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
    const a = arena.allocator();
    const times = try a.alloc(u32, tests.len);
    @memset(times, 0);
    var passed: usize = 0;
    var skipped: usize = 0;
    for (files) |path| {
        const text = try Io.Dir.cwd().readFileAlloc(own_io, path, a, .unlimited);
        var lines = std.mem.tokenizeScalar(u8, text, '\n');
        while (lines.next()) |line| {
            var words = std.mem.splitScalar(u8, line, ' ');
            const index = try std.fmt.parseInt(usize, words.first(), 10);
            if (index >= tests.len) return error.UnknownTest;
            times[index] += 1;
            const status = words.next() orelse return error.BadNote;
            if (std.mem.eql(u8, status, "pass")) passed += 1;
            if (std.mem.eql(u8, status, "skip")) skipped += 1;
        }
    }
    var incorrect: usize = 0;
    for (tests, times) |one, n| if (n != 1) {
        std.debug.print("ran {d} times, not once: {s}\n", .{ n, one.name });
        incorrect += 1;
    };
    if (incorrect > 0 or passed + skipped != tests.len) {
        const all = .{ tests.len, passed, skipped, files.len };
        std.debug.print("{d} tests; {d} passed and {d} skipped in {d} parts\n", all);
        std.process.exit(1);
    }
}

pub fn log(
    comptime level: std.log.Level,
    comptime scope: @EnumLiteral(),
    comptime format: []const u8,
    args: anytype,
) void {
    if (@backingInt(level) <= @backingInt(std.log.Level.err)) log_err_count +|= 1;
    if (@backingInt(level) <= @backingInt(testing.log_level))
        std.debug.print("[" ++ @tagName(scope) ++ "] (" ++ @tagName(level) ++ "): " ++ format ++ "\n", args);
}

/// `std.testing.fuzz` in a binary that isn't built to fuzz: the given inputs, and the empty one.
pub fn fuzz(
    context: anytype,
    comptime testOne: fn (context: @TypeOf(context), *testing.Smith) anyerror!void,
    options: testing.FuzzInputOptions,
) anyerror!void {
    if (builtin.fuzz) @compileError("build with -Dtest-parts=1 to fuzz");
    is_fuzz_test = true;
    for (options.corpus) |input| {
        var smith: testing.Smith = .{ .in = input };
        try testOne(context, &smith);
    }
    var smith: testing.Smith = .{ .in = "" };
    try testOne(context, &smith);
}
