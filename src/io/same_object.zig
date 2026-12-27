//! Whether two addresses name one object in S3 or Azure. Nothing is asked of the store.

const std = @import("std");
const remote_url = @import("../core/remote_url.zig");
const system = @import("../core/system.zig");
const s3 = @import("s3.zig");
const azure_auth = @import("azure_auth.zig");

/// Refuse when what a query writes to a store names the same live object as any of `inputs`: the same provider,
/// bucket or container, and decoded key. Two Azure addresses like that are only told apart by their accounts, if both are
/// known.
/// Historical `?snapshot=` / `?versionid=` inputs are distinct read targets and remain allowed.
pub fn checkNotInput(
    gpa: std.mem.Allocator,
    env: std.process.Environ,
    output_url: []const u8,
    inputs: []const []const u8,
) !void {
    if (!remote_url.isRemoteUrl(output_url)) return;
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();

    const parsed_out = s3.Url.parse(output_url) catch return;
    const out_url = try parsed_out.decode(a);
    const default_account = if (out_url.provider == .azure) defaultAzureAccount(env) else null;
    const out_account = if (out_url.account.len > 0) out_url.account else default_account;

    for (inputs) |in_path| {
        if (!remote_url.isRemoteUrl(in_path)) continue;
        const parsed_in = s3.Url.parse(in_path) catch continue;
        const in_url = try parsed_in.decode(a);
        if (in_url.provider != out_url.provider) continue;
        if (hasHistoricalParam(in_url.query) or hasHistoricalParam(in_url.sas)) continue;
        if (out_url.provider == .azure) {
            const in_account = if (in_url.account.len > 0) in_url.account else default_account;
            if (in_account) |one| if (out_account) |other| if (!std.ascii.eqlIgnoreCase(one, other)) continue;
        }
        if (std.mem.eql(u8, in_url.bucket, out_url.bucket) and std.mem.eql(u8, in_url.key, out_url.key)) {
            return error.InputOutputSame;
        }
    }
}

/// The account of an address without one. Where an endpoint is configured, those addresses go there, whatever account the
/// other settings name, so it isn't known.
fn defaultAzureAccount(env: std.process.Environ) ?[]const u8 {
    const connection: azure_auth.ConnectionString = .parse(setting(env, "AZURE_STORAGE_CONNECTION_STRING") orelse "");
    if (setting(env, "AZURE_STORAGE_ENDPOINT") != null or connection.blob_endpoint != null) return null;
    return setting(env, "AZURE_STORAGE_ACCOUNT") orelse setting(env, "AZURE_STORAGE_ACCOUNT_NAME") orelse connection.account_name;
}

fn setting(env: std.process.Environ, name: []const u8) ?[]const u8 {
    const value = system.winEnvValue(env, name) orelse return null;
    return if (value.len > 0) value else null;
}

fn hasHistoricalParam(qs: []const u8) bool {
    if (qs.len == 0) return false;
    var it = std.mem.splitScalar(u8, qs, '&');
    while (it.next()) |part| {
        const eq = std.mem.indexOfScalar(u8, part, '=') orelse continue;
        const k = part[0..eq];
        if (std.ascii.eqlIgnoreCase(k, "snapshot") or std.ascii.eqlIgnoreCase(k, "versionid")) return true;
    }
    return false;
}

test "two Azure addresses of one blob are the same unless both accounts are known and differ" {
    const t = std.testing;
    const web = "https://one.blob.core.windows.net/c/a%20b";
    for ([_]struct { env: []const [:0]const u8, other: []const u8, same: bool }{
        // The account of `az://` is known.
        .{ .env = &.{"AZURE_STORAGE_ACCOUNT=one"}, .other = "az://c/a b", .same = true },
        .{ .env = &.{"AZURE_STORAGE_ACCOUNT_NAME=two"}, .other = "az://c/a b", .same = false },
        .{ .env = &.{"AZURE_STORAGE_CONNECTION_STRING=AccountName=two;AccountKey=a2V5"}, .other = "az://c/a b", .same = false },
        // It isn't, or an endpoint decides where it goes.
        .{ .env = &.{}, .other = "az://c/a b", .same = true },
        .{ .env = &.{"AZURE_STORAGE_ENDPOINT=http://127.0.0.1:1/one"}, .other = "az://c/a b", .same = true },
        .{ .env = &.{ "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:1/one", "AZURE_STORAGE_ACCOUNT=two" }, .other = "az://c/a b", .same = true },
        .{ .env = &.{"AZURE_STORAGE_CONNECTION_STRING=AccountName=two;BlobEndpoint=https://one.blob.core.windows.net"}, .other = "az://c/a b", .same = true },
        // Both addresses say it themselves.
        .{ .env = &.{}, .other = "abfss://c@one.dfs.core.windows.net/a b", .same = true },
        .{ .env = &.{"AZURE_STORAGE_ENDPOINT=http://127.0.0.1:1/one"}, .other = "https://two.blob.core.windows.net/c/a%20b", .same = false },
        // Another container, blob or store.
        .{ .env = &.{}, .other = "az://d/a b", .same = false },
        .{ .env = &.{}, .other = "az://c/a%20b", .same = false },
        .{ .env = &.{}, .other = "s3://c/a b", .same = false },
    }) |case| {
        var lines: [2:null]?[*:0]const u8 = @splat(null);
        for (case.env, lines[0..case.env.len]) |line, *to| to.* = line.ptr;
        const env: std.process.Environ = .{ .block = .{ .slice = lines[0..case.env.len :null] } };
        errdefer std.debug.print("{s}\n", .{case.other});
        for ([_][2][]const u8{ .{ web, case.other }, .{ case.other, web } }) |pair| {
            const got = checkNotInput(t.allocator, env, pair[0], &.{pair[1]});
            if (case.same) try t.expectError(error.InputOutputSame, got) else try got;
        }
    }
}
