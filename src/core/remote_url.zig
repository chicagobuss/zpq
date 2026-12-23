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

/// Strip any query string from an Azure Blob or HTTP(S) URL so inline SAS credentials (including on unrecognized
/// `https://` addresses) are never printed in diagnostics, service responses, traces, or explain output.
/// Non-matching paths (such as `s3://` or local files) are returned unchanged.
pub fn stripQuery(path: []const u8) []const u8 {
    if (!isAzureUrl(path) and !std.ascii.startsWithIgnoreCase(path, "https://") and !std.ascii.startsWithIgnoreCase(path, "http://")) {
        return path;
    }
    return if (std.mem.indexOfScalar(u8, path, '?')) |q| path[0..q] else path;
}

/// Yields consecutive slices of `text` with `?query` omitted from every embedded HTTP(S) or Azure Blob URL
/// (`https://`, `http://`, `az://`, `azure://`, `abfs://`, `abfss://`). Used to scrub free-form strings such as
/// profile metadata (`meta.query`) without allocating.
pub const RedactedSlices = struct {
    text: []const u8,
    pos: usize = 0,

    const schemes = [_][]const u8{ "https://", "http://", "az://", "azure://", "abfs://", "abfss://" };

    fn isStop(c: u8) bool {
        return c <= 0x20 or switch (c) {
            '"', '\'', '`', '<', '>', ')', ']', '}', ',', ';' => true,
            else => false,
        };
    }

    fn isQueryStop(c: u8) bool {
        return c <= 0x20 or switch (c) {
            '"', '\'', '`' => true,
            else => false,
        };
    }

    fn isBackslashStop(s: []const u8, idx: usize) bool {
        if (s[idx] != '\\') return false;
        // Keep scanning across JSON `\uXXXX` and `\/` escapes inside a URL query, but stop before `\"`, `\'`, `\\`, etc.
        return idx + 1 >= s.len or (s[idx + 1] != 'u' and s[idx + 1] != '/');
    }

    fn matchScheme(s: []const u8, idx: usize) ?usize {
        for (schemes) |scheme| {
            if (idx + scheme.len <= s.len and std.ascii.startsWithIgnoreCase(s[idx..], scheme)) return scheme.len;
        }
        return null;
    }

    pub fn next(self: *RedactedSlices) ?[]const u8 {
        if (self.pos >= self.text.len) return null;
        const start = self.pos;
        const s = self.text;
        var i = start;
        while (i < s.len) {
            if (matchScheme(s, i)) |slen| {
                var j = i + slen;
                while (j < s.len and !isStop(s[j]) and !isBackslashStop(s, j)) {
                    const is_q = s[j] == '?';
                    const is_u_q = s[j] == '\\' and j + 6 <= s.len and std.ascii.startsWithIgnoreCase(s[j..], "\\u003f");
                    if (is_q or is_u_q) {
                        var end = if (is_u_q) j + 6 else j + 1;
                        while (end < s.len and !isQueryStop(s[end]) and !isBackslashStop(s, end)) : (end += 1) {}
                        self.pos = end;
                        return s[start..j];
                    }
                    j += 1;
                }
                i = j;
                continue;
            }
            i += 1;
        }
        self.pos = s.len;
        return s[start..];
    }
};

/// Return a copy of `text` with `?query` removed from every embedded HTTP(S) or Azure Blob URL.
pub fn redactQueriesAlloc(allocator: std.mem.Allocator, text: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    var it: RedactedSlices = .{ .text = text };
    while (it.next()) |chunk| try out.appendSlice(allocator, chunk);
    return out.toOwnedSlice(allocator);
}

/// Write `text` into `buf` with `?query` removed from every embedded HTTP(S) or Azure Blob URL, truncating if needed.
pub fn redactQueriesBuf(buf: []u8, text: []const u8) []const u8 {
    var len: usize = 0;
    var it: RedactedSlices = .{ .text = text };
    while (it.next()) |chunk| {
        const n = @min(chunk.len, buf.len - len);
        @memcpy(buf[len..][0..n], chunk[0..n]);
        len += n;
        if (len == buf.len) break;
    }
    return buf[0..len];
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
    try testing.expectEqualStrings(
        "https://evil.example/c/a.parquet",
        stripQuery("https://evil.example/c/a.parquet?sv=2023-11-03&sig=SECRET"),
    );
    try testing.expectEqualStrings(
        "http://127.0.0.1:10000/acct/c/a.parquet",
        stripQuery("http://127.0.0.1:10000/acct/c/a.parquet?sv=2023-11-03&sig=SECRET"),
    );
    try testing.expectEqualStrings("az://c/a.parquet", stripQuery("az://c/a.parquet?sv=1&sig=SECRET"));
    try testing.expectEqualStrings("s3://b/k?v=1", stripQuery("s3://b/k?v=1"));
    try testing.expectEqualStrings("local?name.parquet", stripQuery("local?name.parquet"));

    const redacted = try redactQueriesAlloc(
        testing.allocator,
        "{\"inputs\":[\"https://exampleaccount.blob.core.windows.net/c/a.parquet?sv=2023-11-03&spr=https,http\\u0026sig=SECRET\"]," ++
            "\"sql\":\"SELECT * FROM 'https://evil.example/b.parquet?spr=https,http;a)b]c}d<e>&sig=SECRET2'\",\"keep\":\"s3://b/k?v=1\"}",
    );
    defer testing.allocator.free(redacted);
    try testing.expectEqualStrings(
        "{\"inputs\":[\"https://exampleaccount.blob.core.windows.net/c/a.parquet\"]," ++
            "\"sql\":\"SELECT * FROM 'https://evil.example/b.parquet'\",\"keep\":\"s3://b/k?v=1\"}",
        redacted,
    );

    const repro = try redactQueriesAlloc(
        testing.allocator,
        "FROM 'https://exampleaccount.blob.core.windows.net/c/a.parquet?sv=2023-11-03&spr=https,http&sig=SECRET' x",
    );
    defer testing.allocator.free(repro);
    try testing.expectEqualStrings("FROM 'https://exampleaccount.blob.core.windows.net/c/a.parquet' x", repro);
}
