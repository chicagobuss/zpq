//! Remote object-store URL classification (sans-I/O).
//!
//! Lives under `core/` so scan, engine, CLI and I/O modules share one predicate without inverting the module graph.

const std = @import("std");

pub const Provider = enum {
    s3,
    azure,
};

/// Whether `path` uses the `s3://` scheme.
pub fn isS3Url(path: []const u8) bool {
    return std.mem.startsWith(u8, path, "s3://");
}

/// Whether `path` addresses Azure Blob Storage:
///   - `az://<container>/<blob>`
///   - `az://<container>@<account>.blob.core.<suffix>/<blob>`
///   - `az://<account>.blob.core.<suffix>/<container>/<blob>`
///   - `azure://...` (alias for `az://`)
///   - `abfs://` or `abfss://<container>@<account>.dfs.core.<suffix>/<blob>` (or `.blob.core.`)
///   - `https://<account>.blob.core.<suffix>/<container>/<blob>[?<sas>]`
pub fn isAzureUrl(path: []const u8) bool {
    if (std.mem.startsWith(u8, path, "az://")) return true;
    if (std.mem.startsWith(u8, path, "azure://")) return true;
    if (std.mem.startsWith(u8, path, "abfs://")) return true;
    if (std.mem.startsWith(u8, path, "abfss://")) return true;
    return isAzureHttpsUrl(path);
}

/// Narrow check for native Azure Blob HTTPS URLs so ordinary `https://` strings are not misclassified.
pub fn isAzureHttpsUrl(path: []const u8) bool {
    const prefix = "https://";
    if (!std.mem.startsWith(u8, path, prefix)) return false;
    const rest = path[prefix.len..];
    const slash = std.mem.indexOfScalar(u8, rest, '/') orelse return false;
    const authority = rest[0..slash];
    const host = if (std.mem.lastIndexOfScalar(u8, authority, ':')) |c| authority[0..c] else authority;
    return isAzureBlobHost(host);
}

/// Whether `host` is a recognized Azure Blob / ADLS endpoint host (public or sovereign clouds).
pub fn isAzureBlobHost(host: []const u8) bool {
    const suffixes = [_][]const u8{
        ".blob.core.windows.net",
        ".blob.core.usgovcloudapi.net",
        ".blob.core.chinacloudapi.cn",
        ".blob.core.cloudapi.de",
        ".dfs.core.windows.net",
        ".dfs.core.usgovcloudapi.net",
        ".dfs.core.chinacloudapi.cn",
        ".dfs.core.cloudapi.de",
    };
    for (suffixes) |sfx| {
        if (host.len > sfx.len and std.ascii.endsWithIgnoreCase(host, sfx)) return true;
    }
    return false;
}

pub fn providerOf(path: []const u8) ?Provider {
    if (isS3Url(path)) return .s3;
    if (isAzureUrl(path)) return .azure;
    return null;
}

/// True for any remote object-store URL handled by the remote I/O layer (S3 or Azure Blob).
pub fn isRemoteUrl(path: []const u8) bool {
    return providerOf(path) != null;
}

/// Strip any query string from an Azure Blob URL so inline SAS credentials are never printed in diagnostics,
/// service responses, traces, or explain output. Non-Azure paths are returned unchanged.
pub fn stripQuery(path: []const u8) []const u8 {
    if (!isAzureUrl(path)) return path;
    return if (std.mem.indexOfScalar(u8, path, '?')) |q| path[0..q] else path;
}

const testing = std.testing;

test "remote URL classification covers S3 and Azure Blob schemes" {
    try testing.expectEqual(@as(?Provider, .s3), providerOf("s3://bucket/key.parquet"));
    try testing.expectEqual(@as(?Provider, .azure), providerOf("az://container/dir/file.parquet"));
    try testing.expectEqual(@as(?Provider, .azure), providerOf("azure://container/file.parquet"));
    try testing.expectEqual(@as(?Provider, .azure), providerOf("abfs://c@acct.dfs.core.windows.net/a.parquet"));
    try testing.expectEqual(@as(?Provider, .azure), providerOf("abfss://c@acct.dfs.core.windows.net/a.parquet"));
    try testing.expectEqual(@as(?Provider, .azure), providerOf("https://acct.blob.core.windows.net/c/a.parquet"));
    try testing.expectEqual(@as(?Provider, .azure), providerOf("https://acct.blob.core.usgovcloudapi.net/c/a.parquet?sv=2023"));
    try testing.expectEqual(@as(?Provider, null), providerOf("https://example.com/a.parquet"));
    try testing.expectEqual(@as(?Provider, null), providerOf("/local/path/a.parquet"));
    try testing.expectEqual(@as(?Provider, null), providerOf("data/*.parquet"));
    try testing.expect(isRemoteUrl("s3://b/k"));
    try testing.expect(isRemoteUrl("az://c/k"));
    try testing.expect(!isRemoteUrl("local.parquet"));

    try testing.expectEqualStrings(
        "https://exampleaccount.blob.core.windows.net/c/a.parquet",
        stripQuery("https://exampleaccount.blob.core.windows.net/c/a.parquet?sv=2023-11-03&sig=SECRET"),
    );
    try testing.expectEqualStrings(
        "https://exampleaccount.blob.core.windows.net/c/a.parquet",
        stripQuery("https://exampleaccount.blob.core.windows.net/c/a.parquet"),
    );
    try testing.expectEqualStrings("az://c/a.parquet", stripQuery("az://c/a.parquet?sv=1&sig=SECRET"));
    try testing.expectEqualStrings("s3://b/k?v=1", stripQuery("s3://b/k?v=1"));
    try testing.expectEqualStrings("local?name.parquet", stripQuery("local?name.parquet"));
}
