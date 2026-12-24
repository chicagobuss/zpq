//! Whether two addresses name one object in S3 or Azure. Nothing is asked of the store.

const std = @import("std");
const remote_url = @import("../core/remote_url.zig");
const system = @import("../core/system.zig");
const s3 = @import("s3.zig");
const azure_auth = @import("azure_auth.zig");

/// Refuse when what a query writes to a store names the same live object as any of `inputs`
/// (compared by parsed provider, Azure account, bucket/container, and decoded key).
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
    const default_account = if (out_url.provider == .azure) defaultAzureAccount(env) else "";
    const out_account = if (out_url.account.len > 0) out_url.account else default_account;

    for (inputs) |in_path| {
        if (!remote_url.isRemoteUrl(in_path)) continue;
        const parsed_in = s3.Url.parse(in_path) catch continue;
        const in_url = try parsed_in.decode(a);
        if (in_url.provider != out_url.provider) continue;
        if (hasHistoricalParam(in_url.query) or hasHistoricalParam(in_url.sas)) continue;
        if (out_url.provider == .azure) {
            const in_account = if (in_url.account.len > 0) in_url.account else default_account;
            if (!std.ascii.eqlIgnoreCase(in_account, out_account)) continue;
        }
        if (std.mem.eql(u8, in_url.bucket, out_url.bucket) and std.mem.eql(u8, in_url.key, out_url.key)) {
            return error.InputOutputSame;
        }
    }
}

fn defaultAzureAccount(env: std.process.Environ) []const u8 {
    if (system.winEnvValue(env, "AZURE_STORAGE_ACCOUNT")) |v| if (v.len > 0) return v;
    if (system.winEnvValue(env, "AZURE_STORAGE_ACCOUNT_NAME")) |v| if (v.len > 0) return v;
    if (system.winEnvValue(env, "AZURE_STORAGE_CONNECTION_STRING")) |raw| {
        if (azure_auth.ConnectionString.parse(raw).account_name) |v| if (v.len > 0) return v;
    }
    return "";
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
