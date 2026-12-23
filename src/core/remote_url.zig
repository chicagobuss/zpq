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

fn hexNibble(ch: u8) ?u8 {
    return switch (ch) {
        '0'...'9' => ch - '0',
        'a'...'f' => ch - 'a' + 10,
        'A'...'F' => ch - 'A' + 10,
        else => null,
    };
}

fn nextDecodedByte(s: []const u8, pos: usize) ?struct { ch: u8, next: usize } {
    if (pos >= s.len) return null;
    if (s[pos] == '%' and pos + 2 < s.len) {
        if (hexNibble(s[pos + 1])) |hi| if (hexNibble(s[pos + 2])) |lo| {
            return .{ .ch = (hi << 4) | lo, .next = pos + 3 };
        };
    }
    if (s[pos] == '\\' and pos + 6 <= s.len and
        (s[pos + 1] == 'u' or s[pos + 1] == 'U') and s[pos + 2] == '0' and s[pos + 3] == '0')
    {
        if (hexNibble(s[pos + 4])) |hi| if (hexNibble(s[pos + 5])) |lo| {
            return .{ .ch = (hi << 4) | lo, .next = pos + 6 };
        };
    }
    return .{ .ch = s[pos], .next = pos + 1 };
}

/// Generous predicate for hiding and refusal: true whenever `s` contains `sig=` anywhere (case-insensitive,
/// including percent-encoded `%XX` and JSON `\u00XX` spellings). Hiding uses this so damaged, partially encoded,
/// or incomplete SAS tokens are never printed.
pub fn containsSigParam(s: []const u8) bool {
    const needle = "sig=";
    var i: usize = 0;
    while (i < s.len) : (i += 1) {
        var cur = i;
        var matched = true;
        for (needle) |want| {
            const step = nextDecodedByte(s, cur) orelse {
                matched = false;
                break;
            };
            if (std.ascii.toLower(step.ch) != want) {
                matched = false;
                break;
            }
            cur = step.next;
        }
        if (matched) return true;
    }
    return false;
}

/// Strict predicate for opening: true iff `query` (the slice after `?`) is a complete, well-formed Azure Storage SAS
/// token — non-empty `&`-delimited `key=value` pairs with no whitespace, control bytes, or `/`, non-empty keys and
/// values, and containing both `sv` and `sig` (required on every Account, Service, and User Delegation SAS).
pub fn looksLikeAzureSas(query: []const u8) bool {
    if (query.len == 0) return false;
    var has_sv = false;
    var has_sig = false;
    var it = std.mem.splitScalar(u8, query, '&');
    while (it.next()) |part| {
        if (part.len == 0) return false;
        const eq = std.mem.indexOfScalar(u8, part, '=') orelse return false;
        const key = part[0..eq];
        const val = part[eq + 1 ..];
        if (key.len == 0 or val.len == 0) return false;
        for (key) |c| {
            if (!(std.ascii.isAlphanumeric(c) or c == '_' or c == '-')) return false;
        }
        for (val) |c| {
            if (c <= 0x20 or c == 0x7f or c == '/') return false;
        }
        if (std.mem.eql(u8, key, "sv")) has_sv = true;
        if (std.mem.eql(u8, key, "sig")) has_sig = true;
    }
    return has_sv and has_sig;
}

pub const AzureQuerySplit = struct {
    path: []const u8,
    query: []const u8,
};

pub const AzureOpenQuery = union(enum) {
    /// Complete valid SAS query string (without leading `?`).
    sas: AzureQuerySplit,
    /// No `sig=` in any query portion; `?` on `az://`/`abfs://` stays part of the literal blob name.
    literal: []const u8,
    /// Contains `sig=` after a `?`, but is not a complete valid SAS (for example unencoded `/` in base64,
    /// trailing `&`, `&&`, empty parameter value, or missing `sv`). Carries the secret-free prefix before `?`.
    damaged_sas: []const u8,
};

/// Strict opening classification for Azure / HTTP(S) addresses:
/// - `https://` / `http://`: splits at the first `?` (RFC 3986); if the query contains `sig=` without forming a
///   complete SAS, returns `.damaged_sas` so damaged signatures are refused rather than sent on the wire.
/// - `az://`, `azure://`, `abfs://`, `abfss://`:
///   - complete valid SAS after the last `?` (and no `sig=` before it) -> `.sas`,
///   - any `?` followed anywhere by `sig=` that is not a complete valid SAS -> `.damaged_sas`,
///   - no `sig=` after any `?` -> `.literal` (`?` stays part of the blob name).
/// - All other paths (`s3://`, local files) -> `.literal`.
pub fn classifyAzureOpenQuery(path: []const u8) AzureOpenQuery {
    if (std.ascii.startsWithIgnoreCase(path, "https://") or std.ascii.startsWithIgnoreCase(path, "http://")) {
        const q = std.mem.indexOfScalar(u8, path, '?') orelse return .{ .literal = path };
        const query = path[q + 1 ..];
        if (query.len == 0) return .{ .sas = .{ .path = path[0..q], .query = "" } };
        if (containsSigParam(query) and !looksLikeAzureSas(query)) {
            return .{ .damaged_sas = path[0..q] };
        }
        return .{ .sas = .{ .path = path[0..q], .query = query } };
    }
    if (isAzureUrl(path)) {
        const first_q = std.mem.indexOfScalar(u8, path, '?') orelse return .{ .literal = path };
        const last_q = std.mem.lastIndexOfScalar(u8, path, '?').?;
        const tail = path[last_q + 1 ..];
        if (looksLikeAzureSas(tail) and !containsSigParam(path[0..last_q])) {
            return .{ .sas = .{ .path = path[0..last_q], .query = tail } };
        }
        if (containsSigParam(path[first_q + 1 ..])) {
            return .{ .damaged_sas = path[0..first_q] };
        }
        return .{ .literal = path };
    }
    return .{ .literal = path };
}

/// Generous hiding rule for diagnostics, summaries, responses, traces, and explain output:
/// - `https://` and `http://`: cuts at the first `?`.
/// - `az://`, `azure://`, `abfs://`, `abfss://`: cuts at the first `?` whenever `sig=` appears anywhere after it
///   (any case, percent-encoded, or JSON-escaped), even if the SAS is damaged or incomplete; preserves literal `?`
///   only when no `sig=` follows.
/// - Non-matching paths (`s3://`, local files) are returned unchanged.
pub fn stripQuery(path: []const u8) []const u8 {
    if (std.ascii.startsWithIgnoreCase(path, "https://") or std.ascii.startsWithIgnoreCase(path, "http://")) {
        return if (std.mem.indexOfScalar(u8, path, '?')) |q| path[0..q] else path;
    }
    if (isAzureUrl(path)) {
        if (std.mem.indexOfScalar(u8, path, '?')) |q| {
            if (containsSigParam(path[q + 1 ..])) return path[0..q];
        }
    }
    return path;
}

/// Yields consecutive slices of `text` with secrets omitted:
/// 1. Signature-driven (generous, no scheme required): inside any quote-delimited span (`'...'` with SQL `''`
///    ignored, `"..."`, `` `...` ``, or JSON `\"...\"`, or unquoted text), if `sig=` (`containsSigParam`) occurs
///    anywhere after a `?` (or JSON `\u003f`), everything from that first `?` up to the next quote (or end of text)
///    is omitted. This catches blob names containing spaces, parentheses, commas, or other punctuation, as well as
///    spaces inside a damaged signature.
/// 2. HTTP(S) without `sig=`: keeps cutting `?query` from `https://` / `http://` URLs up to whitespace or quote.
/// Used to scrub free-form strings such as SQL diagnostics and profile metadata (`meta.query`) without allocating.
pub const RedactedSlices = struct {
    text: []const u8,
    pos: usize = 0,
    in_single: bool = false,

    fn quoteLen(s: []const u8, idx: usize, in_single: bool) usize {
        if (s[idx] == '\\' and idx + 1 < s.len and s[idx + 1] == '"') return 2;
        if (s[idx] == '"' or s[idx] == '`') return 1;
        if (s[idx] == '\'') {
            if (in_single and idx + 1 < s.len and s[idx + 1] == '\'') return 0;
            return 1;
        }
        return 0;
    }

    fn questionLen(s: []const u8, idx: usize) usize {
        if (s[idx] == '?') return 1;
        if (s[idx] == '\\' and idx + 6 <= s.len and std.ascii.startsWithIgnoreCase(s[idx..], "\\u003f")) return 6;
        return 0;
    }

    fn isHttpStop(c: u8) bool {
        return c <= 0x20 or switch (c) {
            '"', '\'', '`' => true,
            else => false,
        };
    }

    fn isBackslashStop(s: []const u8, idx: usize) bool {
        if (s[idx] != '\\') return false;
        // Keep scanning across JSON `\uXXXX` and `\/` escapes inside a URL query, but stop before `\"`, `\'`, `\\`, etc.
        return idx + 1 >= s.len or (s[idx + 1] != 'u' and s[idx + 1] != 'U' and s[idx + 1] != '/');
    }

    fn matchHttpScheme(s: []const u8, idx: usize) ?usize {
        for ([_][]const u8{ "https://", "http://" }) |scheme| {
            if (idx + scheme.len <= s.len and std.ascii.startsWithIgnoreCase(s[idx..], scheme)) return scheme.len;
        }
        return null;
    }

    pub fn next(self: *RedactedSlices) ?[]const u8 {
        const s = self.text;
        if (self.pos >= s.len) return null;
        const start = self.pos;
        var i = start;
        while (i < s.len) {
            const qlen = quoteLen(s, i, self.in_single);
            if (qlen > 0) {
                if (qlen == 1 and s[i] == '\'') {
                    self.in_single = !self.in_single;
                } else {
                    self.in_single = false;
                }
                i += qlen;
                continue;
            }

            // Scan one quote-delimited segment `[seg_start, seg_end)`.
            const seg_start = i;
            var seg_end = i;
            while (seg_end < s.len) {
                if (self.in_single and s[seg_end] == '\'' and seg_end + 1 < s.len and s[seg_end + 1] == '\'') {
                    seg_end += 2;
                    continue;
                }
                if (quoteLen(s, seg_end, self.in_single) > 0) break;
                seg_end += 1;
            }

            // 1. Signature-driven hiding: any `?` followed anywhere in this segment by `sig=` cuts to `seg_end`.
            var j = seg_start;
            while (j < seg_end) : (j += 1) {
                const ql = questionLen(s, j);
                if (ql > 0 and containsSigParam(s[j + ql .. seg_end])) {
                    self.pos = seg_end;
                    return s[start..j];
                }
            }

            // 2. HTTP(S) without `sig=`: cut `?query` up to whitespace or quote.
            j = seg_start;
            while (j < seg_end) {
                if (matchHttpScheme(s, j)) |slen| {
                    var k = j + slen;
                    while (k < seg_end and !isHttpStop(s[k]) and !isBackslashStop(s, k)) {
                        const ql = questionLen(s, k);
                        if (ql > 0) {
                            var end = k + ql;
                            while (end < seg_end and !isHttpStop(s[end]) and !isBackslashStop(s, end)) : (end += 1) {}
                            self.pos = end;
                            return s[start..k];
                        }
                        k += 1;
                    }
                    j = k;
                    continue;
                }
                j += 1;
            }

            i = seg_end;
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

    // Literal `?` in `az://` / `abfs://` blob names is preserved unless `sig=` follows.
    try testing.expect(looksLikeAzureSas("sv=2023-11-03&spr=https,http&sig=abc%3D"));
    try testing.expect(!looksLikeAzureSas("v2.parquet"));
    try testing.expect(!looksLikeAzureSas("version=2.parquet"));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03"));
    try testing.expect(!looksLikeAzureSas("sig=only"));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&sig=ab/cd=MARKER"));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&sig=MARKER&"));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&&sig=MARKER"));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&sp=&sig=MARKER"));
    try testing.expect(!looksLikeAzureSas(""));

    // Generous hiding cuts from the FIRST `?` whenever `sig=` appears anywhere after it (any case,
    // percent-encoded, JSON-escaped, or damaged SAS), while literal `?` without `sig=` is preserved.
    const damaged_forms = [_][]const u8{
        "az://ctr/f.parquet?sv=2023-11-03&sig=ab/cd=MARKER",
        "az://ctr/f.parquet?sv=2023-11-03&sig=MARKER&",
        "az://ctr/f.parquet?sv=2023-11-03&&sig=MARKER",
        "az://ctr/f.parquet?sv=2023-11-03&sp=&sig=MARKER",
        "az://ctr/f.parquet?sig=MARKER",
        "az://ctr/f.parquet?SIG=MARKER",
        "az://ctr/f.parquet?%73ig=MARKER",
        "az://ctr/f.parquet?sv=2023-11-03&%53%49%47%3DMARKER",
    };
    for (damaged_forms) |u| {
        try testing.expectEqualStrings("az://ctr/f.parquet", stripQuery(u));
        switch (classifyAzureOpenQuery(u)) {
            .damaged_sas => |clean| try testing.expectEqualStrings("az://ctr/f.parquet", clean),
            else => return error.TestUnexpectedResult,
        }
        const wrapped = try std.fmt.allocPrint(testing.allocator, "FROM '{s}' x", .{u});
        defer testing.allocator.free(wrapped);
        const scrubbed = try redactQueriesAlloc(testing.allocator, wrapped);
        defer testing.allocator.free(scrubbed);
        try testing.expectEqualStrings("FROM 'az://ctr/f.parquet' x", scrubbed);
        try testing.expect(std.mem.indexOf(u8, scrubbed, "MARKER") == null);
    }

    try testing.expectEqualStrings("az://c/report?v2.parquet", stripQuery("az://c/report?v2.parquet"));
    try testing.expectEqualStrings("az://c/report?version=2.parquet", stripQuery("az://c/report?version=2.parquet"));
    // Generous hiding cuts at the FIRST `?` when `sig=` appears anywhere after it.
    try testing.expectEqualStrings(
        "az://c/report",
        stripQuery("az://c/report?v2.parquet?sv=2023-11-03&sig=SECRET"),
    );
    switch (classifyAzureOpenQuery("az://c/report?v2.parquet?sv=2023-11-03&sig=SECRET")) {
        .sas => |sp| {
            try testing.expectEqualStrings("az://c/report?v2.parquet", sp.path);
            try testing.expectEqualStrings("sv=2023-11-03&sig=SECRET", sp.query);
        },
        else => return error.TestUnexpectedResult,
    }
    try testing.expectEqualStrings(
        "abfss://c@exampleaccount.dfs.core.windows.net/a?b.parquet",
        stripQuery("abfss://c@exampleaccount.dfs.core.windows.net/a?b.parquet"),
    );

    const az_redacted = try redactQueriesAlloc(
        testing.allocator,
        "{\"literal\":\"az://c/report?v2.parquet\",\"signed\":\"az://c/f.parquet?sv=2023-11-03\\u0026\\u0073ig\\u003dSECRET\",\"u3f\":\"az://c/f.parquet\\u003f%73ig=SECRET2\"}",
    );
    defer testing.allocator.free(az_redacted);
    try testing.expectEqualStrings(
        "{\"literal\":\"az://c/report?v2.parquet\",\"signed\":\"az://c/f.parquet\",\"u3f\":\"az://c/f.parquet\"}",
        az_redacted,
    );

    // Signature-driven hiding in free text: blob names with parens, commas, spaces, and spaces inside the signature,
    // tested in single quotes, double quotes, JSON (including escaped `\"`), unquoted at end of text, SQL `''`, and two addresses.
    const free_cases = [_]struct { addr: []const u8, clean: []const u8 }{
        .{
            .addr = "https://exampleaccount.blob.core.windows.net/c/a.parquet?sv=1&sig=MARKER",
            .clean = "https://exampleaccount.blob.core.windows.net/c/a.parquet",
        },
        .{
            .addr = "https://exampleaccount.blob.core.windows.net/c/a(1).parquet?sv=1&sig=MARKER",
            .clean = "https://exampleaccount.blob.core.windows.net/c/a(1).parquet",
        },
        .{
            .addr = "https://exampleaccount.blob.core.windows.net/c/a,b.parquet?sv=1&sig=MARKER",
            .clean = "https://exampleaccount.blob.core.windows.net/c/a,b.parquet",
        },
        .{
            .addr = "az://c/my dir/a.parquet?sv=1&sig=MARKER",
            .clean = "az://c/my dir/a.parquet",
        },
        .{
            .addr = "az://c/a.parquet?sv=1&sig=AB MARKER",
            .clean = "az://c/a.parquet",
        },
    };
    for (free_cases) |fc| {
        // 1. Single quotes (SQL)
        {
            const in = try std.fmt.allocPrint(testing.allocator, "SELECT id FROM 'f' WHERE id = 1 '{s}'", .{fc.addr});
            defer testing.allocator.free(in);
            const want = try std.fmt.allocPrint(testing.allocator, "SELECT id FROM 'f' WHERE id = 1 '{s}'", .{fc.clean});
            defer testing.allocator.free(want);
            const got = try redactQueriesAlloc(testing.allocator, in);
            defer testing.allocator.free(got);
            try testing.expectEqualStrings(want, got);
            try testing.expect(std.mem.indexOf(u8, got, "MARKER") == null);
        }
        // 2. Double quotes
        {
            const in = try std.fmt.allocPrint(testing.allocator, "path=\"{s}\" ok", .{fc.addr});
            defer testing.allocator.free(in);
            const want = try std.fmt.allocPrint(testing.allocator, "path=\"{s}\" ok", .{fc.clean});
            defer testing.allocator.free(want);
            const got = try redactQueriesAlloc(testing.allocator, in);
            defer testing.allocator.free(got);
            try testing.expectEqualStrings(want, got);
            try testing.expect(std.mem.indexOf(u8, got, "MARKER") == null);
        }
        // 3. JSON (both plain JSON string and JSON-escaped `\"` inside a string)
        {
            const in = try std.fmt.allocPrint(testing.allocator, "{{\"url\":\"{s}\",\"sql\":\"FROM \\\"{s}\\\"\"}}", .{ fc.addr, fc.addr });
            defer testing.allocator.free(in);
            const want = try std.fmt.allocPrint(testing.allocator, "{{\"url\":\"{s}\",\"sql\":\"FROM \\\"{s}\\\"\"}}", .{ fc.clean, fc.clean });
            defer testing.allocator.free(want);
            const got = try redactQueriesAlloc(testing.allocator, in);
            defer testing.allocator.free(got);
            try testing.expectEqualStrings(want, got);
            try testing.expect(std.mem.indexOf(u8, got, "MARKER") == null);
        }
        // 4. Unquoted at end of text
        {
            const in = try std.fmt.allocPrint(testing.allocator, "failed on {s}", .{fc.addr});
            defer testing.allocator.free(in);
            const want = try std.fmt.allocPrint(testing.allocator, "failed on {s}", .{fc.clean});
            defer testing.allocator.free(want);
            const got = try redactQueriesAlloc(testing.allocator, in);
            defer testing.allocator.free(got);
            try testing.expectEqualStrings(want, got);
            try testing.expect(std.mem.indexOf(u8, got, "MARKER") == null);
        }
    }
    // 5. SQL `''` does not end a single-quoted string; two signed addresses in one text are both hidden.
    {
        const got_sq = try redactQueriesAlloc(
            testing.allocator,
            "SELECT * FROM 'az://c/it''s.parquet?sv=1&sig=AB''MARKER'",
        );
        defer testing.allocator.free(got_sq);
        try testing.expectEqualStrings("SELECT * FROM 'az://c/it''s.parquet'", got_sq);
        try testing.expect(std.mem.indexOf(u8, got_sq, "MARKER") == null);

        const got_two = try redactQueriesAlloc(
            testing.allocator,
            "SELECT * FROM 'https://exampleaccount.blob.core.windows.net/c/a(1).parquet?sv=1&sig=MARKER1' JOIN 'az://c/my dir/a,b.parquet?sv=1&sig=AB MARKER2'",
        );
        defer testing.allocator.free(got_two);
        try testing.expectEqualStrings(
            "SELECT * FROM 'https://exampleaccount.blob.core.windows.net/c/a(1).parquet' JOIN 'az://c/my dir/a,b.parquet'",
            got_two,
        );
        try testing.expect(std.mem.indexOf(u8, got_two, "MARKER") == null);
    }
}
