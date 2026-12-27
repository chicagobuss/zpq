const std = @import("std");
const zpq = @import("zpq");
const help = @import("help.zig");

/// The options that take a value.
const Option = enum { endpoint, input, function, region, sql, aggregate, @"group-by", filter, @"order-by", request, limit, workers, concurrency, counts, @"max-memory" };

/// The command line can't be run as it is. That is said here, and the program ends with 2.
fn wrong(comptime text: []const u8, args: anytype) error{BadArgs} {
    zpq.core.remote_url.stderrPrint("zpq fanout: " ++ text ++ "\n", args);
    return error.BadArgs;
}

fn number(comptime T: type, option: []const u8, value: []const u8) error{BadArgs}!T {
    return std.fmt.parseInt(T, value, 10) catch wrong("{s} takes a whole number, not `{s}`", .{ option, value });
}

/// The answer as JSON. `error.BadArgs` has been explained on stderr.
fn parse(a: std.mem.Allocator, bytes: []const u8) !std.json.Value {
    return std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{ .parse_numbers = false });
}

pub fn run(init: std.process.Init, iter: *std.process.Args.Iterator, gpa: std.mem.Allocator) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    var urls: std.ArrayList([]const u8) = .empty;
    var inputs: std.ArrayList([]const u8) = .empty;
    var counts: std.ArrayList(u64) = .empty;
    var function: []const u8 = "zpq-worker";
    var region: ?[]const u8 = null;
    var sign_endpoints = false;
    var scan_all = false;
    var sql: ?[]const u8 = null;
    var aggregate: ?[]const u8 = null;
    var group_by: ?[]const u8 = null;
    var filter: ?[]const u8 = null;
    var order_by: ?[]const u8 = null;
    var limit: ?usize = null;
    var workers: ?usize = null;
    var max_memory: ?usize = null;
    var concurrency: usize = 128;
    var raw_request: ?[]const u8 = null;
    while (iter.next()) |arg| {
        if (help.asked(arg)) return gpa.dupe(u8, std.mem.trimEnd(u8, help.text(.fanout), "\n"));
        if (std.mem.eql(u8, arg, "--sign-endpoints")) {
            sign_endpoints = true;
            continue;
        }
        if (std.mem.eql(u8, arg, "--scan-all")) {
            scan_all = true;
            continue;
        }
        const option = (if (std.mem.startsWith(u8, arg, "--")) std.meta.stringToEnum(Option, arg[2..]) else null) orelse
            return wrong("unrecognized option: {s}", .{arg});
        const value = iter.next() orelse return wrong("{s} requires a value", .{arg});
        switch (option) {
            .endpoint => try urls.append(a, value),
            .input => try inputs.append(a, value),
            .function => function = value,
            .region => region = value,
            .sql => sql = value,
            .aggregate => aggregate = value,
            .@"group-by" => group_by = value,
            .filter => filter = value,
            .@"order-by" => order_by = value,
            .request => raw_request = value,
            .limit => limit = try number(usize, arg, value),
            .workers => workers = try number(usize, arg, value),
            .concurrency => concurrency = try number(usize, arg, value),
            .counts => {
                var parts = std.mem.splitScalar(u8, value, ',');
                while (parts.next()) |part| try counts.append(a, try number(u64, arg, part));
            },
            .@"max-memory" => {
                max_memory = zpq.core.system.parseSizeString(value) catch 0;
                if (max_memory == 0) return wrong("--max-memory takes a size such as 2GB, not `{s}`", .{value});
            },
        }
    }
    if (workers == 0) return wrong("--workers takes at least 1", .{});
    if (concurrency == 0 or concurrency > 256) return wrong("--concurrency takes 1 to 256", .{});
    if (sql != null and (raw_request != null or inputs.items.len != 0 or aggregate != null or
        filter != null or group_by != null or order_by != null))
        return wrong("--sql names its files and says everything itself; leave out --request, --input, --aggregate, --filter, --group-by and --order-by", .{});
    var request = if (raw_request) |text|
        parse(a, text) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return wrong("--request is no JSON", .{}),
        }
    else if (sql) |text|
        try parse(a, try std.json.Stringify.valueAlloc(a, .{ .sql = text }, .{}))
    else blk: {
        if (aggregate == null) return wrong("give --sql, or --input and --aggregate", .{});
        if (inputs.items.len == 0) return wrong("--aggregate needs at least one --input", .{});
        break :blk try parse(a, try std.json.Stringify.valueAlloc(a, .{
            .inputs = inputs.items,
            .aggregate = aggregate,
            .group_by = group_by,
            .filter = filter,
        }, .{ .emit_null_optional_fields = false }));
    };
    if (scan_all) {
        if (request != .object) return wrong("--request is no JSON object", .{});
        try request.object.put(a, "scan_all", .{ .bool = true });
    }
    const body = try std.json.Stringify.valueAlloc(a, zpq.fanout.Event{
        .function = function,
        .region = region,
        .sign_endpoints = sign_endpoints,
        .endpoints = urls.items,
        .workers = workers,
        .concurrency = concurrency,
        .request = request,
        .counts = if (counts.items.len > 0) counts.items else null,
        .order_by = order_by,
        .limit = limit,
    }, .{});
    var pool: zpq.io.invoke.Pool = undefined;
    try pool.init(gpa);
    defer pool.deinit();
    return zpq.fanout.handleLimited(init.io, gpa, init.minimal.environ, &pool, body, max_memory) catch |err| {
        var detail: [256]u8 = undefined;
        zpq.core.remote_url.stderrPrint("zpq fanout: {s}\n", .{pool.errorMessage(init.io, err, &detail)});
        return if (err == error.BrokenPipe) err else error.FanoutFailed;
    };
}
