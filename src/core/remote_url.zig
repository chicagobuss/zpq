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

/// Whether `path` uses the `gs://` scheme (Google Cloud Storage).
pub fn isGsUrl(path: []const u8) bool {
    return std.mem.startsWith(u8, path, "gs://");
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

/// Whether `val` (a `sig=` value containing a literal `/`) is a complete 32-byte HMAC-SHA256 base64 signature:
/// 44 characters after decoding `%2F`, `%2B`, and `%3D` (`43` base64 characters in `[A-Za-z0-9+/]` followed by `=`).
fn isWholeSignature(val: []const u8) bool {
    var i: usize = 0;
    var n: usize = 0;
    while (i < val.len) {
        const ch: u8 = if (val[i] == '%') blk: {
            if (i + 2 >= val.len) return false;
            const hi = hexNibble(val[i + 1]) orelse return false;
            const lo = hexNibble(val[i + 2]) orelse return false;
            const decoded = (hi << 4) | lo;
            if (decoded != '/' and decoded != '+' and decoded != '=') return false;
            i += 3;
            break :blk decoded;
        } else blk: {
            const b = val[i];
            i += 1;
            break :blk b;
        };
        if (n < 43) {
            if (!(std.ascii.isAlphanumeric(ch) or ch == '+' or ch == '/')) return false;
        } else if (n == 43) {
            if (ch != '=') return false;
        } else {
            return false;
        }
        n += 1;
    }
    return n == 44;
}

/// Strict predicate for opening: true iff `query` (the slice after `?`) is a complete, well-formed Azure Storage SAS
/// token — non-empty `&`-delimited `key=value` pairs with no whitespace or control bytes, non-empty keys and values,
/// and containing both `sv` and `sig` (required on every Account, Service, and User Delegation SAS). A literal `/` is
/// forbidden in every parameter except `sig`, where Azure CLI leaves `/` unencoded; a `sig` containing a literal `/`
/// must be a single whole 32-byte base64 signature (44 characters ending in `=` after decoding `%2F`, `%2B`, `%3D`).
pub fn looksLikeAzureSas(query: []const u8) bool {
    if (query.len == 0) return false;
    var has_sv = false;
    var sig_count: usize = 0;
    var slash_in_sig = false;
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
        const is_sig = std.mem.eql(u8, key, "sig");
        var has_slash = false;
        for (val) |c| {
            if (c <= 0x20 or c == 0x7f) return false;
            if (c == '/') {
                if (!is_sig) return false;
                has_slash = true;
            }
        }
        if (has_slash) {
            if (!isWholeSignature(val)) return false;
            slash_in_sig = true;
        }
        if (std.mem.eql(u8, key, "sv")) has_sv = true;
        if (is_sig) sig_count += 1;
    }
    if (slash_in_sig and sig_count != 1) return false;
    return has_sv and sig_count > 0;
}

pub const AzureQuerySplit = struct {
    path: []const u8,
    query: []const u8,
};

pub const AzureOpenQuery = union(enum) {
    /// Complete valid SAS query string (without leading `?`).
    sas: AzureQuerySplit,
    /// Non-SAS query parameters on an `https://` / `http://` URL (e.g. `snapshot=...` or `versionid=...`),
    /// forwarded and signed on read requests while keeping configured credentials active.
    params: AzureQuerySplit,
    /// No `sig=` in any query portion; `?` on `az://`/`abfs://` stays part of the literal blob name.
    literal: []const u8,
    /// Contains `sig=` after a `?`, but is not a complete valid SAS (for example `/` outside `sig`, a `sig` with `/`
    /// that is not a whole 44-char base64 signature ending in `=`, whitespace or control bytes, trailing `&`, `&&`,
    /// empty parameter value, or missing `sv`). Carries the secret-free prefix before `?`.
    damaged_sas: []const u8,
};

/// Strict opening classification for Azure / HTTP(S) addresses:
/// - `https://` / `http://`: splits at the first `?` (RFC 3986); a complete valid SAS returns `.sas`, a query
///   containing `sig=` without forming a complete SAS returns `.damaged_sas`, and any other non-empty query
///   (such as `?snapshot=...` or `?versionid=...`) returns `.params` so it is forwarded and signed (never dropped)
///   while keeping configured credentials active.
/// - `az://`, `azure://`, `abfs://`, `abfss://`:
///   - complete valid SAS after the last `?` (and no `sig=` before it) -> `.sas`,
///   - any `?` followed anywhere by `sig=` that is not a complete valid SAS -> `.damaged_sas`,
///   - no `sig=` after any `?` -> `.literal` (`?` stays part of the blob name).
/// - All other paths (`s3://`, local files) -> `.literal`.
pub fn classifyAzureOpenQuery(path: []const u8) AzureOpenQuery {
    if (std.ascii.startsWithIgnoreCase(path, "https://") or std.ascii.startsWithIgnoreCase(path, "http://")) {
        const q = std.mem.indexOfScalar(u8, path, '?') orelse return .{ .literal = path };
        const query = path[q + 1 ..];
        if (query.len == 0) return .{ .literal = path[0..q] };
        if (looksLikeAzureSas(query)) return .{ .sas = .{ .path = path[0..q], .query = query } };
        if (containsSigParam(query)) return .{ .damaged_sas = path[0..q] };
        return .{ .params = .{ .path = path[0..q], .query = query } };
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

fn encodedQuestionLen(s: []const u8, idx: usize) usize {
    if (s[idx] == '\\' and idx + 6 <= s.len and std.ascii.startsWithIgnoreCase(s[idx..], "\\u003f")) return 6;
    if (s[idx] == '%' and idx + 3 <= s.len and std.ascii.startsWithIgnoreCase(s[idx..], "%3f")) return 3;
    return 0;
}

/// The address without its opening query string, for table naming and wildcard detection: uses `classifyAzureOpenQuery`
/// so a literal `?` in an `az://` / `abfs://` blob name stays intact when a valid SAS follows the last `?`, and falls
/// back to `stripQuery` on `.literal` so no part of a key can enter a name.
pub fn openPath(path: []const u8) []const u8 {
    return switch (classifyAzureOpenQuery(path)) {
        .sas => |sp| sp.path,
        .params => |sp| sp.path,
        .literal => |p| stripQuery(p),
        .damaged_sas => |clean| clean,
    };
}

/// Generous hiding rule for diagnostics, summaries, responses, traces, and explain output:
/// - `https://` and `http://`: cuts at the first `?` (or at `%3f` / `\u003f` followed by `sig=`).
/// - Any other path, regardless of scheme or prefix (`az://`, `AZ://`, `wasbs://`, bare keys, etc.): cuts at
///   the first `?` (or `%3f` / `\u003f`) whenever `sig=` appears anywhere after it (any case, percent-encoded,
///   or JSON-escaped), even if the SAS is damaged or incomplete; preserves literal `?` when no `sig=` follows.
pub fn stripQuery(path: []const u8) []const u8 {
    if (std.ascii.startsWithIgnoreCase(path, "https://") or std.ascii.startsWithIgnoreCase(path, "http://")) {
        return withoutEncodedQuery(if (std.mem.indexOfScalar(u8, path, '?')) |q| path[0..q] else path);
    }
    if (std.mem.indexOfScalar(u8, path, '?')) |q| {
        if (containsSigParam(path[q + 1 ..])) return path[0..q];
    }
    return withoutEncodedQuery(path);
}

/// Up to the first `%3f` or `\u003f` if `sig=` follows it. If none does, none follows a later one either.
fn withoutEncodedQuery(path: []const u8) []const u8 {
    for (0..path.len) |i| {
        const ql = encodedQuestionLen(path, i);
        if (ql > 0) return if (containsSigParam(path[i + ql ..])) path[0..i] else path;
    }
    return path;
}

/// Yields consecutive slices of `text` with secrets omitted:
/// 1. Signature-driven: from any `?`, JSON `\u003f`, or percent-encoded `%3f` up to the next whitespace, quote
///    (`'`, `"`, `` ` ``), or backslash escape other than `\uXXXX`/`\/`, omit that query whenever `sig=`
///    (`containsSigParam`) appears inside it. Works regardless of scheme, characters in the blob name before `?`,
///    or trailing query parameters, and preserves error details that follow the address.
/// 2. HTTP(S) without `sig=`: keeps cutting `?query` from `https://` / `http://` URLs up to whitespace or quote.
pub const RedactedSlices = struct {
    text: []const u8,
    pos: usize = 0,

    fn questionLen(s: []const u8, idx: usize) usize {
        if (s[idx] == '?') return 1;
        return encodedQuestionLen(s, idx);
    }

    fn isStop(c: u8) bool {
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

    fn scanTokenEnd(s: []const u8, from: usize) usize {
        var k = from;
        while (k < s.len and !isStop(s[k]) and !isBackslashStop(s, k)) : (k += 1) {}
        return k;
    }

    fn isHttpScheme(s: []const u8) bool {
        return std.ascii.startsWithIgnoreCase(s, "https://") or std.ascii.startsWithIgnoreCase(s, "http://");
    }

    pub fn next(self: *RedactedSlices) ?[]const u8 {
        const s = self.text;
        if (self.pos >= s.len) return null;
        const start = self.pos;
        var i = start;
        // Whether an HTTP(S) address has begun in the token that `i` is in. Every token is looked at once, however many
        // `?` it has: where no signature follows one of them, none follows a later one, up to the token's end.
        var is_http = false;
        var token_end = start;
        while (i < s.len) {
            const ql = questionLen(s, i);
            if (ql == 0) {
                if (isStop(s[i]) or isBackslashStop(s, i)) is_http = false else is_http = is_http or isHttpScheme(s[i..]);
                i += 1;
                continue;
            }
            const first = i >= token_end;
            if (first) token_end = scanTokenEnd(s, i + ql);
            if ((is_http and ql != 3) or (first and containsSigParam(s[i + ql .. token_end]))) {
                self.pos = token_end;
                return s[start..i];
            }
            i += ql;
        }
        self.pos = s.len;
        return s[start..];
    }
};

/// Redact `buf` in place using `RedactedSlices` (redaction only preserves or shrinks length).
pub fn redactInPlace(buf: []u8) []u8 {
    var out_len: usize = 0;
    var it: RedactedSlices = .{ .text = buf };
    while (it.next()) |chunk| {
        if (out_len != @intFromPtr(chunk.ptr) - @intFromPtr(buf.ptr)) {
            std.mem.copyForwards(u8, buf[out_len..][0..chunk.len], chunk);
        }
        out_len += chunk.len;
    }
    return buf[0..out_len];
}

/// Redact a buffer that was truncated at its capacity: apply normal redaction, then cut the trailing token
/// at its first `?`, `\u003f`, or `%3f` (even if `sig=` fell past the buffer edge) so a signature straddling
/// the truncation boundary can never leak.
pub fn redactTruncatedInPlace(buf: []u8) []u8 {
    const base = redactInPlace(buf);
    var start: usize = base.len;
    while (start > 0) : (start -= 1) {
        const c = base[start - 1];
        if (RedactedSlices.isStop(c) or RedactedSlices.isBackslashStop(base, start - 1)) break;
    }
    var j = start;
    while (j < base.len) : (j += 1) {
        if (RedactedSlices.questionLen(base, j) > 0) return base[0..j];
    }
    for ([_][]const u8{ "\\u003", "\\u00", "\\u0", "\\u", "%3", "%" }) |pfx| {
        if (base.len >= start + pfx.len and std.ascii.endsWithIgnoreCase(base, pfx)) {
            return base[0 .. base.len - pfx.len];
        }
    }
    return base;
}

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

/// Where messages go. Each request has its own, so what one says never ends up with another. Without `write` they are
/// printed to stderr.
pub const Report = struct {
    context: ?*anyopaque = null,
    write: ?*const fn (context: ?*anyopaque, text: []const u8) void = null,

    /// Every message goes this way, without its signatures.
    pub fn print(to: Report, comptime fmt: []const u8, args: anytype) void {
        redactPrintTo(to, fmt, args);
    }

    /// `text` as it stands, for whoever has redacted it.
    pub fn pass(to: Report, text: []const u8) void {
        if (to.write) |write| return write(to.context, text);
        if (@import("builtin").is_test) if (test_stderr_sink) |sink| return sink(text);
        std.debug.print("{s}", .{text});
    }
};

/// Validate the path portion of a glob pattern: at most one `*`, and only after the last `/`.
/// Plain paths (no `*`) return `null`; valid patterns return the index of the single `*`.
pub fn globStar(path: []const u8) error{BadArgs}!?usize {
    const star = std.mem.indexOfScalar(u8, path, '*') orelse return null;
    if (std.mem.indexOfScalarPos(u8, path, star + 1, '*') != null) return error.BadArgs;
    if (std.mem.lastIndexOfScalar(u8, path, '/')) |slash| {
        if (star <= slash) return error.BadArgs;
    }
    return star;
}

/// Report a refused glob pattern with one wording across local files, S3 and Azure.
pub fn reportUnsupportedGlob(to: Report, command: []const u8, pattern: []const u8) void {
    to.print("{s}: unsupported glob pattern {s}: only one `*` is allowed, and only in the file name\n", .{
        command, stripQuery(pattern),
    });
}

const OUTLET_STACK_BYTES: usize = 16 * 1024;

/// Test-only stderr hook so CLI / trace / log tests can assert on real outlet output without spawning subprocesses.
pub threadlocal var test_stderr_sink: ?*const fn ([]const u8) void = null;

const PrefixWriter = struct {
    buf: []u8,
    len: usize = 0,
    truncated: bool = false,
    stage: [256]u8 = undefined,
    writer: std.Io.Writer = undefined,

    fn init(self: *PrefixWriter, buf: []u8) void {
        self.* = .{
            .buf = buf,
            .writer = .{ .buffer = &self.stage, .vtable = &.{ .drain = drain } },
        };
    }

    fn copy(self: *PrefixWriter, slice: []const u8) void {
        if (slice.len == 0) return;
        const room = self.buf.len - self.len;
        const take = @min(slice.len, room);
        if (take > 0) {
            @memcpy(self.buf[self.len..][0..take], slice[0..take]);
            self.len += take;
        }
        if (take < slice.len) self.truncated = true;
    }

    fn finish(self: *PrefixWriter) void {
        if (self.writer.end > 0) {
            self.copy(self.writer.buffered());
            self.writer.end = 0;
        }
    }

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *PrefixWriter = @fieldParentPtr("writer", w);
        if (w.end > 0) {
            self.copy(w.buffered());
            w.end = 0;
        }
        var n: usize = 0;
        for (data[0 .. data.len - 1]) |slice| {
            self.copy(slice);
            n += slice.len;
        }
        const last = data[data.len - 1];
        for (0..splat) |_| {
            self.copy(last);
            n += last.len;
        }
        return n;
    }
};

/// The single redacting diagnostic / stderr / trace / log outlet.
/// Formats up to 16 KiB on the stack and redacts in place. A longer text is formatted again on the heap, so that it
/// is printed whole. Where there is no room for that it is cut, its final token at its first `?`, so that no signature
/// leaks at the buffer's edge. Never inlined so its 16 KiB buffer stays out of recursive callers' stack frames.
pub noinline fn redactPrintTo(report: Report, comptime fmt: []const u8, args: anytype) void {
    var stack_buf: [OUTLET_STACK_BYTES]u8 = undefined;
    var pw: PrefixWriter = undefined;
    pw.init(&stack_buf);
    pw.writer.print(fmt, args) catch {};
    pw.finish();
    if (pw.truncated) if (std.fmt.allocPrint(std.heap.page_allocator, fmt, args)) |whole| {
        defer std.heap.page_allocator.free(whole);
        return report.pass(redactInPlace(whole));
    } else |_| {};
    const raw = stack_buf[0..pw.len];
    const out = if (pw.truncated) redactTruncatedInPlace(raw) else redactInPlace(raw);
    report.pass(out);
}

/// Redacting stderr print for CLI, Lambda, and runtime notices.
pub fn stderrPrint(comptime fmt: []const u8, args: anytype) void {
    redactPrintTo(.{}, fmt, args);
}

/// Redacting `std_options.logFn` shared across binaries so every `std.log` call hides signatures automatically.
pub fn logFn(
    comptime level: std.log.Level,
    comptime scope: @EnumLiteral(),
    comptime fmt: []const u8,
    args: anytype,
) void {
    const level_txt = comptime level.asText();
    const prefix2 = if (scope == .default) ": " else "(" ++ @tagName(scope) ++ "): ";
    redactPrintTo(.{}, level_txt ++ prefix2 ++ fmt ++ "\n", args);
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
    // Literal `/` is allowed in `sig` only when the whole value is a 44-char base64 signature of 32 bytes ending in
    // `=` (after decoding `%2F`, `%2B`, `%3D`), and never in other SAS parameters.
    const whole_slash_sigs = [_][]const u8{
        "Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE=",
        "Hd4/vTnYq/Wm9RzKc/Pf6LsXb/Gj2QtNe8/UwBoZaVE=",
        "/Zp5RxCvLm7TqWnYd3KsHfBg8JtPzUeNoAwXiQr6MbE=",
        "Vb3NkTz//Rq8WxYmLd5PsCf/HgJt7UeZoAaQwKi2M/E=",
        "T9+kVz/Wq2%2BRmXp%2FYd7LnCs5/HfGbJt8+UeZoAwQi1E=",
        "T9%2BkVz/Wq2%2BRmXp/Yd7LnCs5/HfGbJt8%2BUeZoAwQi1E%3D",
    };
    for (whole_slash_sigs) |sig| {
        const q = try std.fmt.allocPrint(testing.allocator, "sv=2023-11-03&sig={s}", .{sig});
        defer testing.allocator.free(q);
        try testing.expect(looksLikeAzureSas(q));
    }
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&sig=ab/cd=MARKER"));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&sig=PART1/PART2/x.parquet"));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&sig=/LEAD_A/MID_B/TAIL_C="));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&sig=Kq7ZtWbX3mPdRv/"));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&sig=Kq7ZtWbX3mPdRv/Ny8Lh"));
    try testing.expect(!looksLikeAzureSas(
        "sv=2023-11-03&sig=Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE%3D/f.parquet",
    ));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&sig=Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE=/"));
    try testing.expect(!looksLikeAzureSas(
        "sv=2023-11-03&sig=Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE%3D/*.parquet",
    ));
    try testing.expect(!looksLikeAzureSas(
        "sv=2023-11-03&sig=Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE=" ++
            "&sig=Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE=",
    ));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03/bad&sig=Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE="));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&sp=r/w&sig=Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE="));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&sig=MARKER&"));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&&sig=MARKER"));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&sp=&sig=MARKER"));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&sig="));
    try testing.expect(!looksLikeAzureSas("sv=2023-11-03&sig=ab cd"));
    try testing.expect(!looksLikeAzureSas(""));

    // Valid SAS tokens with `/` in `sig` open across schemes and never leak any slash-delimited piece.
    const slash_bases = [_][]const u8{
        "https://exampleaccount.blob.core.windows.net/ctr/f.parquet",
        "az://ctr/f.parquet",
        "abfss://ctr@exampleaccount.dfs.core.windows.net/f.parquet",
    };
    for (whole_slash_sigs) |sig| {
        const query = try std.fmt.allocPrint(testing.allocator, "sv=2023-11-03&sp=r&sig={s}", .{sig});
        defer testing.allocator.free(query);
        for (slash_bases) |base| {
            const full = try std.fmt.allocPrint(testing.allocator, "{s}?{s}", .{ base, query });
            defer testing.allocator.free(full);
            switch (classifyAzureOpenQuery(full)) {
                .sas => |sp| {
                    try testing.expectEqualStrings(base, sp.path);
                    try testing.expectEqualStrings(query, sp.query);
                },
                else => return error.TestUnexpectedResult,
            }
            try testing.expectEqualStrings(base, openPath(full));
            const stripped = stripQuery(full);
            try testing.expectEqualStrings(base, stripped);
            const wrapped = try std.fmt.allocPrint(testing.allocator, "FROM '{s}' x", .{full});
            defer testing.allocator.free(wrapped);
            const scrubbed = try redactQueriesAlloc(testing.allocator, wrapped);
            defer testing.allocator.free(scrubbed);
            const want_wrapped = try std.fmt.allocPrint(testing.allocator, "FROM '{s}' x", .{base});
            defer testing.allocator.free(want_wrapped);
            try testing.expectEqualStrings(want_wrapped, scrubbed);
            // Also verify JSON-escaped `\/` inside `sig=`.
            const escaped_sig = try std.mem.replaceOwned(u8, testing.allocator, sig, "/", "\\/");
            defer testing.allocator.free(escaped_sig);
            const json_in = try std.fmt.allocPrint(
                testing.allocator,
                "{{\"url\":\"{s}?sv=2023-11-03&sp=r&sig={s}\"}}",
                .{ base, escaped_sig },
            );
            defer testing.allocator.free(json_in);
            const json_scrubbed = try redactQueriesAlloc(testing.allocator, json_in);
            defer testing.allocator.free(json_scrubbed);
            var pieces = std.mem.splitScalar(u8, sig, '/');
            while (pieces.next()) |piece| {
                if (piece.len < 3) continue;
                try testing.expect(std.mem.indexOf(u8, stripped, piece) == null);
                try testing.expect(std.mem.indexOf(u8, scrubbed, piece) == null);
                try testing.expect(std.mem.indexOf(u8, json_scrubbed, piece) == null);
            }
        }
        // Literal `?` in `az://` blob names stays intact in `openPath` while `stripQuery` hides from the first `?`.
        const qblob = try std.fmt.allocPrint(testing.allocator, "az://ctr/q?sv=1/f.parquet?{s}", .{query});
        defer testing.allocator.free(qblob);
        try testing.expectEqualStrings("az://ctr/q?sv=1/f.parquet", openPath(qblob));
        try testing.expectEqualStrings("az://ctr/q", stripQuery(qblob));
        const qblob2 = try std.fmt.allocPrint(testing.allocator, "az://ctr/a?b.parquet?{s}", .{query});
        defer testing.allocator.free(qblob2);
        try testing.expectEqualStrings("az://ctr/a?b.parquet", openPath(qblob2));
        try testing.expectEqualStrings("az://ctr/a", stripQuery(qblob2));
    }

    // Generous hiding cuts from the FIRST `?` whenever `sig=` appears anywhere after it (any case,
    // percent-encoded, JSON-escaped, or damaged SAS), while literal `?` without `sig=` is preserved.
    const damaged_forms = [_][]const u8{
        "az://ctr/f.parquet?sv=2023-11-03&sig=ab/cd=MARKER",
        "az://ctr/f.parquet?sv=2023-11-03&sig=Kq7ZtWbX3mPdRv/MARKER",
        "az://ctr/f.parquet?sv=2023-11-03&sig=Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE%3D/MARKER.parquet",
        "az://ctr/f.parquet?sv=2023-11-03/bad&sig=MARKER",
        "az://ctr/f.parquet?sv=2023-11-03&sp=r/w&sig=MARKER",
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
        // 4. Unquoted with trailing error cause preserved
        {
            const in = try std.fmt.allocPrint(testing.allocator, "PUT {s}: 403 AccessDenied", .{fc.addr});
            defer testing.allocator.free(in);
            const got = try redactQueriesAlloc(testing.allocator, in);
            defer testing.allocator.free(got);
            try testing.expect(std.mem.indexOf(u8, got, fc.clean) != null);
            try testing.expect(std.mem.indexOf(u8, got, "403 AccessDenied") != null);
            try testing.expect(std.mem.indexOf(u8, got, "MARKER") == null);
        }
    }
    // 5. Two signed addresses in one text are both hidden.
    {
        const got_two = try redactQueriesAlloc(
            testing.allocator,
            "SELECT * FROM 'https://exampleaccount.blob.core.windows.net/c/a(1).parquet?sv=1&sig=MARKER1' JOIN 'az://c/my dir/a,b.parquet?sv=1&sig=MARKER2'",
        );
        defer testing.allocator.free(got_two);
        try testing.expectEqualStrings(
            "SELECT * FROM 'https://exampleaccount.blob.core.windows.net/c/a(1).parquet' JOIN 'az://c/my dir/a,b.parquet'",
            got_two,
        );
        try testing.expect(std.mem.indexOf(u8, got_two, "MARKER") == null);
    }

    // 6. `stripQuery` hides `?` + `sig=` regardless of scheme/prefix, plus percent-encoded `%3F` + `sig=`.
    try testing.expectEqualStrings("AZ://c/a.parquet", stripQuery("AZ://c/a.parquet?sv=2023-11-03&sig=MARKER"));
    try testing.expectEqualStrings(
        "wasbs://c@exampleaccount.blob.core.windows.net/a.parquet",
        stripQuery("wasbs://c@exampleaccount.blob.core.windows.net/a.parquet?sv=2023-11-03&sig=MARKER"),
    );
    try testing.expectEqualStrings(
        "exampleaccount.blob.core.windows.net/c/a.parquet",
        stripQuery("exampleaccount.blob.core.windows.net/c/a.parquet?sv=2023-11-03&sig=MARKER"),
    );
    try testing.expectEqualStrings("a.parquet", stripQuery("a.parquet?sv=2023-11-03&sig=MARKER"));
    try testing.expectEqualStrings(
        "https://exampleaccount.blob.core.windows.net/c/a.parquet",
        stripQuery("https://exampleaccount.blob.core.windows.net/c/a.parquet%3Fsv=2023-11-03&sig=MARKER"),
    );
    try testing.expectEqualStrings(
        "https://exampleaccount.blob.core.windows.net/c/a%3Fv2.parquet",
        stripQuery("https://exampleaccount.blob.core.windows.net/c/a%3Fv2.parquet?sv=2023-11-03&sig=MARKER"),
    );
    // Percent-encoded `%3F` carrying `sig=` followed by a later `?snapshot=...` hides everything from `%3F` onward.
    {
        var pct_buf: [256]u8 = undefined;
        const pct_in = "SELECT * 'az://c/a.parquet%3Fsv=1&sig=MARKER?snapshot=2024' -- tail";
        const pct_got = redactQueriesBuf(&pct_buf, pct_in);
        try testing.expectEqualStrings("SELECT * 'az://c/a.parquet' -- tail", pct_got);
        try testing.expect(std.mem.indexOf(u8, pct_got, "MARKER") == null);
    }

    // 7. `https://` with `?` but without `sig=` (e.g. `?snapshot=...`) returns `.params` so it is forwarded and signed.
    switch (classifyAzureOpenQuery("https://exampleaccount.blob.core.windows.net/c/a.parquet?snapshot=2026-01-01T00:00:00.0000000Z")) {
        .params => |sp| {
            try testing.expectEqualStrings("https://exampleaccount.blob.core.windows.net/c/a.parquet", sp.path);
            try testing.expectEqualStrings("snapshot=2026-01-01T00:00:00.0000000Z", sp.query);
        },
        else => return error.TestUnexpectedResult,
    }

    // 8. Outlet prints messages longer than the 16 KiB stack buffer whole, without leaking at its edge.
    {
        const pad = try testing.allocator.alloc(u8, OUTLET_STACK_BYTES - 30);
        defer testing.allocator.free(pad);
        @memset(pad, 'x');
        const Capture = struct {
            var alloc: std.mem.Allocator = undefined;
            var out: std.ArrayList(u8) = .empty;
            fn write(_: ?*anyopaque, s: []const u8) void {
                out.appendSlice(alloc, s) catch unreachable;
            }
        };
        Capture.alloc = testing.allocator;
        Capture.out = .empty;
        defer Capture.out.deinit(testing.allocator);

        redactPrintTo(
            .{ .write = Capture.write },
            "{s}'az://c/edge.parquet?sv=2023-11-03&spr=https,http&sig=EDGE_MARKER' tail",
            .{pad},
        );
        try testing.expect(std.mem.startsWith(u8, Capture.out.items, pad));
        try testing.expectEqualStrings("'az://c/edge.parquet' tail", Capture.out.items[pad.len..]);

        // A megabyte of `?` that no signature follows is looked through once, not once for each.
        const marks = try testing.allocator.alloc(u8, 1 << 20);
        defer testing.allocator.free(marks);
        @memset(marks, '?');
        try testing.expectEqual(marks.len, redactInPlace(marks).len);

        // Truncated fallback: even when `sig=` was cut off past the buffer edge, the trailing `?` is cut.
        const trunc = try testing.allocator.dupe(u8, "ok 'az://c/edge.parquet?sv=2023-11-03&sp=r&si");
        defer testing.allocator.free(trunc);
        try testing.expectEqualStrings("ok 'az://c/edge.parquet", redactTruncatedInPlace(trunc));
    }
}
