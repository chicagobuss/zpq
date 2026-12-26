//! Native Azure Blob Storage authentication, URL parsing and token caching.
//!
//! Supports the full Azure credential surface without external SDKs:
//!   - URL inline SAS (`https://<acct>.blob.core.windows.net/<container>/<blob>?<sas>`)
//!   - Anonymous access (`AZURE_STORAGE_ANONYMOUS=1` / `AZURE_NO_SIGN_REQUEST=1`)
//!   - Explicit Bearer token (`AZURE_STORAGE_ACCESS_TOKEN` / `AZURE_ACCESS_TOKEN`)
//!   - SAS token (`AZURE_STORAGE_SAS_TOKEN` or `SharedAccessSignature=` in connection string)
//!   - SharedKey HMAC-SHA256 (`AZURE_STORAGE_KEY` / `AZURE_STORAGE_ACCOUNT_KEY` or connection string)
//!   - Entra ID Service Principal (`AZURE_TENANT_ID` + `AZURE_CLIENT_ID` + `AZURE_CLIENT_SECRET`)
//!   - Managed Identity via Azure IMDS (`169.254.169.254`) or App Service / Functions (`IDENTITY_ENDPOINT`)
//!
//! OAuth tokens from IMDS and Entra ID are cached process-wide and refreshed ahead of expiry so concurrent workers
//! share one token exchange.

const std = @import("std");
const Io = std.Io;
const winEnvValue = @import("../core/system.zig").winEnvValue;
const remote_url = @import("../core/remote_url.zig");
const clock = @import("../clock.zig");
const http = @import("http.zig");
const tls = @import("tls.zig");

pub const API_VERSION = "2023-11-03";
const STORAGE_SCOPE = "https://storage.azure.com/.default";
const IMDS_DEFAULT_HOST = "169.254.169.254";
const IMDS_DEFAULT_PATH = "/metadata/identity/oauth2/token";
const TOKEN_REFRESH_LEAD_S: i64 = 300;

pub const AuthKind = enum {
    bearer,
    shared_key,
    sas,
    anonymous,
    imds,
    service_principal,
};

pub const ParsedUrl = struct {
    container: []const u8,
    blob: []const u8,
    account: []const u8 = "",
    /// Normalized `.blob.core.<suffix>` host when the URL carried one (empty for `az://<container>/<blob>`).
    host: []const u8 = "",
    /// Raw SAS query string without leading `?`, if carried on an `https://` URL or as a SAS on an `az://` URL.
    sas: []const u8 = "",
    /// Non-SAS address query parameters (e.g. `snapshot=...`, `versionid=...`) on an `https://` URL.
    query: []const u8 = "",
    /// True when `blob` came from an `https://` URL and is already percent-encoded per RFC 3986.
    percent_encoded: bool = false,
};

pub const ParseError = error{ BadAzureUrl, DamagedAzureSas };

/// Parse an Azure Blob URL in any supported scheme:
///   - `az://<container>/<blob>[?<sas>]` (or `azure://`)
///   - `az://<container>@<account>.<host>/<blob>[?<sas>]`
///   - `az://<account>.blob.core.<suffix>/<container>/<blob>[?<sas>]`
///   - `abfs[s]://<container>@<account>.dfs.core.<suffix>/<blob>[?<sas>]` (normalized to `.blob.`)
///   - `https://<account>.blob.core.<suffix>/<container>/<blob>[?<sas>]`
///
/// Strict opening rule:
///   - A complete valid SAS is split off into `sas`.
///   - On `az://`/`azure://`/`abfs://`/`abfss://`, a `?` with no `sig=` stays part of the literal blob name.
///   - Any `?` followed by `sig=` that is not a complete valid SAS is refused with `error.DamagedAzureSas`.
pub fn parseUrl(s: []const u8) ParseError!ParsedUrl {
    if (std.mem.startsWith(u8, s, "https://")) return parseHttpsUrl(s);
    const base, const sas = switch (remote_url.classifyAzureOpenQuery(s)) {
        .sas => |sp| .{ sp.path, sp.query },
        .params => return error.BadAzureUrl,
        .literal => |p| .{ p, "" },
        .damaged_sas => return error.DamagedAzureSas,
    };
    const rest = if (std.mem.startsWith(u8, base, "az://"))
        base["az://".len..]
    else if (std.mem.startsWith(u8, base, "azure://"))
        base["azure://".len..]
    else if (std.mem.startsWith(u8, base, "abfss://"))
        base["abfss://".len..]
    else if (std.mem.startsWith(u8, base, "abfs://"))
        base["abfs://".len..]
    else
        return error.BadAzureUrl;

    const abfs = std.mem.startsWith(u8, base, "abfs://") or std.mem.startsWith(u8, base, "abfss://");
    const slash = std.mem.indexOfScalar(u8, rest, '/') orelse return error.BadAzureUrl;
    if (slash == 0 or slash + 1 >= rest.len) return error.BadAzureUrl;
    const authority = rest[0..slash];
    const after_auth = rest[slash + 1 ..];

    if (std.mem.indexOfScalar(u8, authority, '@')) |at| {
        const container = authority[0..at];
        const raw_host = authority[at + 1 ..];
        try validateContainer(container);
        const host = try validateAzureHostAuthority(raw_host);
        try validateBlob(after_auth);
        const dot = std.mem.indexOfScalar(u8, host, '.') orelse return error.BadAzureUrl;
        return .{
            .container = container,
            .blob = after_auth,
            .account = host[0..dot],
            .host = host,
            .sas = sas,
        };
    }

    // Azure container names cannot contain dots; a dotted authority in `az://` is `<host>/<container>/<blob>`.
    if (!abfs and std.mem.indexOfScalar(u8, authority, '.') != null) {
        const host = try validateAzureHostAuthority(authority);
        const slash2 = std.mem.indexOfScalar(u8, after_auth, '/') orelse return error.BadAzureUrl;
        if (slash2 == 0 or slash2 + 1 >= after_auth.len) return error.BadAzureUrl;
        const container = after_auth[0..slash2];
        const blob = after_auth[slash2 + 1 ..];
        try validateContainer(container);
        try validateBlob(blob);
        const dot = std.mem.indexOfScalar(u8, host, '.') orelse return error.BadAzureUrl;
        return .{
            .container = container,
            .blob = blob,
            .account = host[0..dot],
            .host = host,
            .sas = sas,
        };
    }

    // `az://<container>/<blob>` (or `abfs://<container>/<blob>` with account from environment).
    try validateContainer(authority);
    try validateBlob(after_auth);
    return .{ .container = authority, .blob = after_auth, .sas = sas };
}

fn parseHttpsUrl(s: []const u8) ParseError!ParsedUrl {
    const base, const sas, const query = switch (remote_url.classifyAzureOpenQuery(s)) {
        .sas => |sp| .{ sp.path, sp.query, "" },
        .params => |sp| .{ sp.path, "", sp.query },
        .literal => |p| .{ p, "", "" },
        .damaged_sas => return error.DamagedAzureSas,
    };
    if (base.len < s.len) {
        for (s[base.len + 1 ..]) |ch| if (ch < 0x20 or ch == 0x7f or ch == ' ') return error.BadAzureUrl;
    }

    const path_part = base["https://".len..];
    const slash1 = std.mem.indexOfScalar(u8, path_part, '/') orelse return error.BadAzureUrl;
    if (slash1 == 0 or slash1 + 1 >= path_part.len) return error.BadAzureUrl;
    const host = try validateAzureHostAuthority(path_part[0..slash1]);

    const after_host = path_part[slash1 + 1 ..];
    const slash2 = std.mem.indexOfScalar(u8, after_host, '/') orelse return error.BadAzureUrl;
    if (slash2 == 0 or slash2 + 1 >= after_host.len) return error.BadAzureUrl;
    const container = after_host[0..slash2];
    const blob = after_host[slash2 + 1 ..];
    try validateContainer(container);
    try validatePercentEncodedBlob(blob);

    const dot = std.mem.indexOfScalar(u8, host, '.') orelse return error.BadAzureUrl;
    return .{
        .container = container,
        .blob = blob,
        .account = host[0..dot],
        .host = host,
        .sas = sas,
        .query = query,
        .percent_encoded = true,
    };
}

fn validateContainer(container: []const u8) ParseError!void {
    if (container.len == 0) return error.BadAzureUrl;
    // Allow `$root` / `$web` system containers as well as standard `[a-z0-9-]` names.
    for (container, 0..) |ch, i| {
        const ok = std.ascii.isLower(ch) or std.ascii.isDigit(ch) or ch == '-' or (i == 0 and ch == '$');
        if (!ok) return error.BadAzureUrl;
    }
}

/// Require URL-embedded hosts to be genuine Azure Blob/ADLS hostnames on port 443 (or default) so query-supplied
/// URLs cannot redirect credentials or managed identity tokens to arbitrary or internal endpoints.
/// Azurite and custom domains remain supported via operator-configured `AZURE_STORAGE_ENDPOINT`.
fn validateAzureHostAuthority(authority: []const u8) ParseError![]const u8 {
    if (authority.len == 0) return error.BadAzureUrl;
    var host = authority;
    if (std.mem.indexOfScalar(u8, authority, ':')) |colon| {
        if (std.mem.indexOfScalarPos(u8, authority, colon + 1, ':') != null) return error.BadAzureUrl;
        const port_str = authority[colon + 1 ..];
        if (!std.mem.eql(u8, port_str, "443")) return error.BadAzureUrl;
        host = authority[0..colon];
    }
    if (host.len == 0) return error.BadAzureUrl;
    for (host) |ch| {
        const ok = std.ascii.isAlphanumeric(ch) or ch == '.' or ch == '-';
        if (!ok) return error.BadAzureUrl;
    }
    if (!remote_url.isAzureBlobHost(host)) return error.BadAzureUrl;
    const dot = std.mem.indexOfScalar(u8, host, '.') orelse return error.BadAzureUrl;
    if (dot == 0) return error.BadAzureUrl;
    for (host[0..dot]) |ch| {
        if (!(std.ascii.isLower(ch) or std.ascii.isDigit(ch))) return error.BadAzureUrl;
    }
    return host;
}

fn validateBlob(blob: []const u8) ParseError!void {
    if (blob.len == 0) return error.BadAzureUrl;
    for (blob) |ch| if (ch < 0x20 or ch == 0x7f) return error.BadAzureUrl;
}

/// Validate a percent-encoded HTTPS blob path segment (may be empty for glob prefixes/tails when checked directly).
/// Rejects malformed `%` escapes and raw or decoded control characters.
pub fn validatePercentEncodedSegment(segment: []const u8) ParseError!void {
    var i: usize = 0;
    while (i < segment.len) {
        const ch = segment[i];
        if (ch < 0x20 or ch == 0x7f) return error.BadAzureUrl;
        if (ch == '%') {
            if (i + 2 >= segment.len) return error.BadAzureUrl;
            const hi = hexNibble(segment[i + 1]) orelse return error.BadAzureUrl;
            const lo = hexNibble(segment[i + 2]) orelse return error.BadAzureUrl;
            const decoded = (hi << 4) | lo;
            if (decoded < 0x20 or decoded == 0x7f) return error.BadAzureUrl;
            i += 3;
            continue;
        }
        i += 1;
    }
}

fn validatePercentEncodedBlob(blob: []const u8) ParseError!void {
    if (blob.len == 0) return error.BadAzureUrl;
    return validatePercentEncodedSegment(blob);
}

/// Validate and decode a percent-encoded HTTPS blob path or glob fragment into its raw Azure blob bytes.
pub fn decodeBlobPath(arena: std.mem.Allocator, segment: []const u8) (ParseError || std.mem.Allocator.Error)![]u8 {
    try validatePercentEncodedSegment(segment);
    return urlDecode(arena, segment);
}

/// Normalize an ADLS `.dfs.core.` hostname to `.blob.core.` so Blob REST API calls hit the Blob endpoint.
pub fn normalizeBlobHost(arena: std.mem.Allocator, host: []const u8) ![]const u8 {
    if (std.mem.indexOf(u8, host, ".dfs.core.")) |pos| {
        return std.fmt.allocPrint(arena, "{s}.blob.core.{s}", .{
            host[0..pos],
            host[pos + ".dfs.core.".len ..],
        });
    }
    return arena.dupe(u8, host);
}

/// Parsed fields from `AZURE_STORAGE_CONNECTION_STRING`.
pub const ConnectionString = struct {
    account_name: ?[]const u8 = null,
    account_key: ?[]const u8 = null,
    sas_token: ?[]const u8 = null,
    blob_endpoint: ?[]const u8 = null,
    endpoint_suffix: ?[]const u8 = null,
    protocol: ?[]const u8 = null,

    pub fn parse(raw: []const u8) ConnectionString {
        var out: ConnectionString = .{};
        var it = std.mem.splitScalar(u8, raw, ';');
        while (it.next()) |part| {
            const trimmed = std.mem.trim(u8, part, " \t\r\n");
            if (trimmed.len == 0) continue;
            const eq = std.mem.indexOfScalar(u8, trimmed, '=') orelse continue;
            const k = std.mem.trim(u8, trimmed[0..eq], " \t");
            const v = std.mem.trim(u8, trimmed[eq + 1 ..], " \t");
            if (v.len == 0) continue;
            if (std.ascii.eqlIgnoreCase(k, "AccountName")) {
                out.account_name = v;
            } else if (std.ascii.eqlIgnoreCase(k, "AccountKey")) {
                out.account_key = v;
            } else if (std.ascii.eqlIgnoreCase(k, "SharedAccessSignature")) {
                out.sas_token = trimLeadingQuestion(v);
            } else if (std.ascii.eqlIgnoreCase(k, "BlobEndpoint")) {
                out.blob_endpoint = v;
            } else if (std.ascii.eqlIgnoreCase(k, "EndpointSuffix")) {
                out.endpoint_suffix = v;
            } else if (std.ascii.eqlIgnoreCase(k, "DefaultEndpointsProtocol")) {
                out.protocol = v;
            }
        }
        return out;
    }
};

fn trimLeadingQuestion(s: []const u8) []const u8 {
    return if (s.len > 0 and s[0] == '?') s[1..] else s;
}

pub const EndpointParts = struct {
    authority: []const u8,
    host: []const u8,
    port: u16,
    use_tls: bool,
    path_prefix: []const u8,
};

/// Split `http[s]://host[:port][/prefix]` into connection parameters.
pub fn parseEndpoint(ep: []const u8) ?EndpointParts {
    var rest = ep;
    var use_tls = true;
    if (std.mem.startsWith(u8, rest, "https://")) {
        rest = rest["https://".len..];
    } else if (std.mem.startsWith(u8, rest, "http://")) {
        rest = rest["http://".len..];
        use_tls = false;
    }
    if (rest.len == 0) return null;
    const slash = std.mem.indexOfScalar(u8, rest, '/');
    const authority = if (slash) |i| rest[0..i] else rest;
    if (authority.len == 0) return null;
    var path_prefix: []const u8 = if (slash) |i| rest[i..] else "";
    while (path_prefix.len > 0 and path_prefix[path_prefix.len - 1] == '/') {
        path_prefix = path_prefix[0 .. path_prefix.len - 1];
    }
    var host = authority;
    var port: u16 = if (use_tls) 443 else 80;
    if (authority[0] == '[') {
        const close = std.mem.indexOfScalar(u8, authority, ']') orelse return null;
        host = authority[1..close];
        if (close + 1 < authority.len and authority[close + 1] == ':') {
            port = std.fmt.parseInt(u16, authority[close + 2 ..], 10) catch return null;
        }
    } else if (std.mem.lastIndexOfScalar(u8, authority, ':')) |colon| {
        host = authority[0..colon];
        port = std.fmt.parseInt(u16, authority[colon + 1 ..], 10) catch return null;
    }
    if (host.len == 0) return null;
    return .{
        .authority = authority,
        .host = host,
        .port = port,
        .use_tls = use_tls,
        .path_prefix = path_prefix,
    };
}

pub const Config = struct {
    account: []const u8,
    /// HTTP `Host:` header value (`host` or `host:port`).
    host: []const u8,
    /// DNS hostname or IPv4 literal (no port).
    connect_host: []const u8,
    /// Optional path prefix for path-style emulators (e.g. `"/devstoreaccount1"` on Azurite).
    path_prefix: []const u8 = "",
    port: u16 = 443,
    use_tls: bool = true,
    auth: AuthKind,
    bearer_token: []const u8 = "",
    shared_key: []const u8 = "",
    sas_token: []const u8 = "",
    /// Non-SAS address query parameters (e.g. `snapshot=...`, `versionid=...`) sent and signed on blob reads.
    blob_query: []const u8 = "",
    client_id: ?[]const u8 = null,
    tenant_id: []const u8 = "",
    client_secret: []const u8 = "",
    /// Override for IMDS (`AZURE_IMDS_ENDPOINT` or App Service `IDENTITY_ENDPOINT`).
    imds_endpoint: ?[]const u8 = null,
    identity_header: ?[]const u8 = null,
    /// True when `imds_endpoint` comes from `IDENTITY_ENDPOINT` (uses `X-IDENTITY-HEADER` and `2019-08-01`).
    app_service_msi: bool = false,
    /// Entra authority base URL (defaults to `https://login.microsoftonline.com`, overridable for sovereign/tests).
    authority_host: []const u8 = "https://login.microsoftonline.com",
    timeouts: tls.Timeouts = .{},

    pub fn fromEnvForUrl(
        arena: std.mem.Allocator,
        env: std.process.Environ,
        url_account: []const u8,
        url_host: []const u8,
        url_sas: []const u8,
    ) error{ NoCredentials, BadAzureUrl, OutOfMemory }!Config {
        const conn_raw = envGet(env, "AZURE_STORAGE_CONNECTION_STRING");
        const conn = if (conn_raw) |c| ConnectionString.parse(c) else ConnectionString{};
        const ep_raw = envGet(env, "AZURE_STORAGE_ENDPOINT") orelse conn.blob_endpoint;

        const env_account = envGet(env, "AZURE_STORAGE_ACCOUNT") orelse
            envGet(env, "AZURE_STORAGE_ACCOUNT_NAME") orelse
            conn.account_name;

        const ep_parts: ?EndpointParts = if (ep_raw) |ep| parseEndpoint(ep) orelse return error.BadAzureUrl else null;
        const ep_host_account: ?[]const u8 = if (ep_parts) |p| blk: {
            if (remote_url.isAzureBlobHost(p.host)) {
                if (std.mem.indexOfScalar(u8, p.host, '.')) |dot| {
                    if (dot > 0) break :blk p.host[0..dot];
                }
            }
            break :blk null;
        } else null;
        const ep_path_account: ?[]const u8 = if (ep_parts) |p| blk: {
            if (p.path_prefix.len > 1 and p.path_prefix[0] == '/') {
                const trimmed = p.path_prefix[1..];
                const slash = std.mem.indexOfScalar(u8, trimmed, '/') orelse trimmed.len;
                if (slash > 0) break :blk trimmed[0..slash];
            }
            break :blk null;
        } else null;
        const ep_account = ep_host_account orelse ep_path_account;

        // When both a URL host and a configured endpoint are present, refuse unless they name the same account so a
        // dev endpoint override can never silently redirect a URL targeting a different storage account.
        if (ep_parts != null and url_host.len > 0) {
            const configured = ep_account orelse env_account orelse return error.BadAzureUrl;
            if (!std.ascii.eqlIgnoreCase(configured, url_account)) return error.BadAzureUrl;
        }
        if (ep_host_account) |eha| if (env_account) |ea| {
            if (!std.ascii.eqlIgnoreCase(eha, ea)) return error.BadAzureUrl;
        };

        const account = if (url_account.len > 0)
            url_account
        else
            env_account orelse ep_account orelse return error.BadAzureUrl;

        var host: []const u8 = undefined;
        var connect_host: []const u8 = undefined;
        var path_prefix: []const u8 = "";
        var port: u16 = 443;
        var use_tls: bool = true;

        if (ep_parts) |ep| {
            host = ep.authority;
            connect_host = ep.host;
            path_prefix = ep.path_prefix;
            port = ep.port;
            use_tls = ep.use_tls;
        } else if (url_host.len > 0) {
            const norm = try normalizeBlobHost(arena, url_host);
            const parts = parseEndpoint(norm) orelse return error.BadAzureUrl;
            host = parts.authority;
            connect_host = parts.host;
            port = parts.port;
            use_tls = true;
        } else {
            // Portal connection strings specify `EndpointSuffix=core.windows.net` (already including `core.`).
            const suffix = conn.endpoint_suffix orelse "core.windows.net";
            const built = try std.fmt.allocPrint(arena, "{s}.blob.{s}", .{ account, suffix });
            host = built;
            connect_host = built;
            if (conn.protocol) |proto| use_tls = !std.ascii.eqlIgnoreCase(proto, "http");
            port = if (use_tls) 443 else 80;
        }

        const timeouts = timeoutsFromEnv(env);
        const anon = isTruthy(envGet(env, "AZURE_STORAGE_ANONYMOUS")) or
            isTruthy(envGet(env, "AZURE_NO_SIGN_REQUEST"));
        const bearer = envGet(env, "AZURE_STORAGE_ACCESS_TOKEN") orelse envGet(env, "AZURE_ACCESS_TOKEN");
        const env_sas = envGet(env, "AZURE_STORAGE_SAS_TOKEN") orelse conn.sas_token;
        const shared_key = envGet(env, "AZURE_STORAGE_KEY") orelse
            envGet(env, "AZURE_STORAGE_ACCOUNT_KEY") orelse
            conn.account_key;
        const tenant_id = envGet(env, "AZURE_TENANT_ID");
        const client_id = envGet(env, "AZURE_CLIENT_ID");
        const client_secret = envGet(env, "AZURE_CLIENT_SECRET");
        const identity_ep = envGet(env, "IDENTITY_ENDPOINT");
        const identity_hdr = envGet(env, "IDENTITY_HEADER");
        const imds_override = envGet(env, "AZURE_IMDS_ENDPOINT");
        const authority = envGet(env, "AZURE_AUTHORITY_HOST") orelse "https://login.microsoftonline.com";

        var cfg: Config = .{
            .account = account,
            .host = host,
            .connect_host = connect_host,
            .path_prefix = path_prefix,
            .port = port,
            .use_tls = use_tls,
            .auth = .imds,
            .client_id = client_id,
            .imds_endpoint = imds_override orelse identity_ep,
            .identity_header = identity_hdr,
            .app_service_msi = imds_override == null and identity_ep != null,
            .authority_host = authority,
            .timeouts = timeouts,
        };

        if (url_sas.len > 0) {
            cfg.auth = .sas;
            cfg.sas_token = trimLeadingQuestion(url_sas);
        } else if (anon) {
            cfg.auth = .anonymous;
        } else if (bearer) |tok| {
            cfg.auth = .bearer;
            cfg.bearer_token = tok;
        } else if (env_sas) |sas| {
            cfg.auth = .sas;
            cfg.sas_token = trimLeadingQuestion(sas);
        } else if (shared_key) |key| {
            cfg.auth = .shared_key;
            cfg.shared_key = key;
        } else if (tenant_id != null and client_id != null and client_secret != null) {
            cfg.auth = .service_principal;
            cfg.tenant_id = tenant_id.?;
            cfg.client_secret = client_secret.?;
        } else {
            cfg.auth = .imds;
        }
        // Refuse sending OAuth Bearer tokens over unencrypted HTTP except to loopback test endpoints.
        if (!cfg.use_tls and isBearerAuth(cfg.auth) and !isLoopbackHost(cfg.connect_host)) {
            return error.BadAzureUrl;
        }
        return cfg;
    }
};

fn isBearerAuth(auth: AuthKind) bool {
    return auth == .bearer or auth == .imds or auth == .service_principal;
}

pub fn isLoopbackHost(host: []const u8) bool {
    if (std.ascii.eqlIgnoreCase(host, "localhost")) return true;
    if (std.mem.eql(u8, host, "::1")) return true;
    if (parseIpv4Literal(host)) |ip| return ip[0] == 127;
    return false;
}

fn envGet(env: std.process.Environ, name: []const u8) ?[]const u8 {
    const v = winEnvValue(env, name) orelse return null;
    if (v.len == 0) return null;
    return v;
}

fn isTruthy(val: ?[]const u8) bool {
    const v = val orelse return false;
    return v.len > 0 and !std.mem.eql(u8, v, "0") and !std.ascii.eqlIgnoreCase(v, "false");
}

fn timeoutsFromEnv(env: std.process.Environ) tls.Timeouts {
    var t = tls.Timeouts.fromEnv(env);
    inline for (.{
        .{ "connect_ms", "ZPQ_AZURE_CONNECT_TIMEOUT_MS" },
        .{ "handshake_ms", "ZPQ_AZURE_HANDSHAKE_TIMEOUT_MS" },
        .{ "first_byte_ms", "ZPQ_AZURE_FIRST_BYTE_TIMEOUT_MS" },
        .{ "idle_ms", "ZPQ_AZURE_IDLE_TIMEOUT_MS" },
        .{ "request_ms", "ZPQ_AZURE_REQUEST_TIMEOUT_MS" },
        .{ "complete_ms", "ZPQ_AZURE_COMPLETE_TIMEOUT_MS" },
    }) |f| {
        if (envGet(env, f[1])) |v| {
            const n = std.fmt.parseInt(u32, std.mem.trim(u8, v, " "), 10) catch 0;
            if (n > 0) @field(t, f[0]) = n;
        }
    }
    if (envGet(env, "ZPQ_AZURE_MIN_RATE_KIBS")) |v| {
        if (std.fmt.parseInt(u32, std.mem.trim(u8, v, " "), 10)) |kib| t.min_rate = kib *| 1024 else |_| {}
    }
    return t;
}

// ============================================================
// Request authorization (SharedKey, Bearer/IMDS/SP, SAS, Anon)
// ============================================================

pub const AuthorizedRequest = struct {
    headers: []const http.Header,
    /// Request target (`path` or `path?query`, with SAS merged when `.sas`).
    target: []const u8,
    /// Dynamic secret (e.g. IMDS Bearer token) for error-message redaction.
    secret: ?[]const u8 = null,
};

pub const AuthOptions = struct {
    /// Fixed Unix timestamp in seconds for deterministic signing tests.
    timestamp: ?i64 = null,
};

/// Build headers and request target for an Azure Blob REST API call.
/// `path` is the already-encoded URI path (e.g. `/container/blob` or `/devstoreaccount1/container/blob`).
/// `query` is the already-encoded query string without leading `?` (or null).
pub fn authorizeRequest(
    arena: std.mem.Allocator,
    io: ?Io,
    cfg: Config,
    method: []const u8,
    path: []const u8,
    query: ?[]const u8,
    extra_headers: []const http.Header,
    body_len: usize,
    opts: AuthOptions,
) !AuthorizedRequest {
    const now = opts.timestamp orelse clock.realtimeS();
    var date_buf: [32]u8 = undefined;
    const rfc1123 = fmtRfc1123(now, &date_buf);

    var hdrs: std.ArrayList(http.Header) = .empty;
    try hdrs.append(arena, .{ .name = "Host", .value = cfg.host });
    try hdrs.append(arena, .{ .name = "x-ms-date", .value = try arena.dupe(u8, rfc1123) });
    try hdrs.append(arena, .{ .name = "x-ms-version", .value = API_VERSION });
    for (extra_headers) |h| try hdrs.append(arena, h);

    const effective_query: ?[]const u8 = if (query) |q|
        if (q.len > 0) q else (if (cfg.blob_query.len > 0) cfg.blob_query else null)
    else if (cfg.blob_query.len > 0)
        cfg.blob_query
    else
        null;
    var final_query: ?[]const u8 = effective_query;
    var secret: ?[]const u8 = null;

    switch (cfg.auth) {
        .anonymous => {},
        .sas => {
            final_query = if (effective_query) |q|
                if (q.len > 0)
                    try std.fmt.allocPrint(arena, "{s}&{s}", .{ q, cfg.sas_token })
                else
                    cfg.sas_token
            else
                cfg.sas_token;
            secret = cfg.sas_token;
        },
        .bearer => {
            if (!cfg.use_tls and !isLoopbackHost(cfg.connect_host)) return error.SignFailed;
            try hdrs.append(arena, .{
                .name = "Authorization",
                .value = try std.fmt.allocPrint(arena, "Bearer {s}", .{cfg.bearer_token}),
            });
            secret = cfg.bearer_token;
        },
        .imds, .service_principal => {
            if (!cfg.use_tls and !isLoopbackHost(cfg.connect_host)) return error.SignFailed;
            const token = try fetchCachedToken(io, arena, cfg);
            try hdrs.append(arena, .{
                .name = "Authorization",
                .value = try std.fmt.allocPrint(arena, "Bearer {s}", .{token}),
            });
            secret = token;
        },
        .shared_key => {
            const sig = try signSharedKey(arena, cfg, method, path, effective_query, hdrs.items, body_len);
            try hdrs.append(arena, .{
                .name = "Authorization",
                .value = try std.fmt.allocPrint(arena, "SharedKey {s}:{s}", .{ cfg.account, sig }),
            });
            secret = sig;
        },
    }

    const target = if (final_query) |q|
        if (q.len > 0)
            try std.fmt.allocPrint(arena, "{s}?{s}", .{ path, q })
        else
            path
    else
        path;

    return .{ .headers = hdrs.items, .target = target, .secret = secret };
}

/// Format Unix epoch seconds as RFC 1123 GMT (`Tue, 23 Dec 2026 00:15:00 GMT`).
pub fn fmtRfc1123(ts: i64, buf: *[32]u8) []const u8 {
    const weekdays = [_][]const u8{ "Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat" };
    const months = [_][]const u8{
        "Jan", "Feb", "Mar", "Apr", "May", "Jun",
        "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    };
    const es = std.time.epoch.EpochSeconds{ .secs = @intCast(@max(ts, 0)) };
    const day = es.getEpochDay();
    const yd = day.calculateYearDay();
    const md = yd.calculateMonthDay();
    const ds = es.getDaySeconds();
    // 1970-01-01 was Thursday (index 4 in Sun=0..Sat=6).
    const wday = weekdays[@intCast((day.day + 4) % 7)];
    const mon = months[md.month.numeric() - 1];
    return std.fmt.bufPrint(buf, "{s}, {d:0>2} {s} {d:0>4} {d:0>2}:{d:0>2}:{d:0>2} GMT", .{
        wday,
        md.day_index + 1,
        mon,
        yd.year,
        ds.getHoursIntoDay(),
        ds.getMinutesIntoHour(),
        ds.getSecondsIntoMinute(),
    }) catch unreachable;
}

/// Azure Blob SharedKey HMAC-SHA256 signature (`2015-02-21`+ rules: empty Content-Length when 0).
pub fn signSharedKey(
    arena: std.mem.Allocator,
    cfg: Config,
    method: []const u8,
    path: []const u8,
    query: ?[]const u8,
    headers: []const http.Header,
    body_len: usize,
) ![]const u8 {
    const key_len = std.base64.standard.Decoder.calcSizeForSlice(cfg.shared_key) catch return error.SignFailed;
    const decoded_key = try arena.alloc(u8, key_len);
    std.base64.standard.Decoder.decode(decoded_key, cfg.shared_key) catch return error.SignFailed;

    const sts = try buildSharedKeyStringToSign(arena, cfg, method, path, query, headers, body_len);
    var mac: [32]u8 = undefined;
    std.crypto.auth.hmac.sha2.HmacSha256.create(&mac, sts, decoded_key);
    const out = try arena.alloc(u8, std.base64.standard.Encoder.calcSize(mac.len));
    _ = std.base64.standard.Encoder.encode(out, &mac);
    return out;
}

pub fn buildSharedKeyStringToSign(
    arena: std.mem.Allocator,
    cfg: Config,
    method: []const u8,
    path: []const u8,
    query: ?[]const u8,
    headers: []const http.Header,
    body_len: usize,
) ![]const u8 {
    var sts: std.ArrayList(u8) = .empty;
    var clen_buf: [24]u8 = undefined;
    // Per Azure REST API >= 2015-02-21, Content-Length 0 MUST be empty string in StringToSign.
    const clen_str: []const u8 = if (body_len > 0)
        std.fmt.bufPrint(&clen_buf, "{d}", .{body_len}) catch unreachable
    else
        "";

    try sts.appendSlice(arena, method);
    try sts.append(arena, '\n');
    try sts.appendSlice(arena, findHeader(headers, "Content-Encoding"));
    try sts.append(arena, '\n');
    try sts.appendSlice(arena, findHeader(headers, "Content-Language"));
    try sts.append(arena, '\n');
    try sts.appendSlice(arena, clen_str);
    try sts.append(arena, '\n');
    try sts.appendSlice(arena, findHeader(headers, "Content-MD5"));
    try sts.append(arena, '\n');
    try sts.appendSlice(arena, findHeader(headers, "Content-Type"));
    try sts.append(arena, '\n');
    // Date is left empty because `x-ms-date` is always supplied in CanonicalizedHeaders.
    try sts.append(arena, '\n');
    try sts.appendSlice(arena, findHeader(headers, "If-Modified-Since"));
    try sts.append(arena, '\n');
    try sts.appendSlice(arena, findHeader(headers, "If-Match"));
    try sts.append(arena, '\n');
    try sts.appendSlice(arena, findHeader(headers, "If-None-Match"));
    try sts.append(arena, '\n');
    try sts.appendSlice(arena, findHeader(headers, "If-Unmodified-Since"));
    try sts.append(arena, '\n');
    try sts.appendSlice(arena, findHeader(headers, "Range"));
    try sts.append(arena, '\n');

    // CanonicalizedHeaders: lowercase `x-ms-*` headers sorted lexicographically.
    const Pair = struct { k: []const u8, v: []const u8 };
    var ms_hdrs: std.ArrayList(Pair) = .empty;
    for (headers) |h| {
        if (!std.ascii.startsWithIgnoreCase(h.name, "x-ms-")) continue;
        const lower = try allocLower(arena, h.name);
        try ms_hdrs.append(arena, .{ .k = lower, .v = std.mem.trim(u8, h.value, " \t") });
    }
    std.sort.pdq(Pair, ms_hdrs.items, {}, struct {
        fn lt(_: void, a: Pair, b: Pair) bool {
            return std.mem.lessThan(u8, a.k, b.k);
        }
    }.lt);
    for (ms_hdrs.items) |h| {
        try sts.appendSlice(arena, h.k);
        try sts.append(arena, ':');
        try sts.appendSlice(arena, h.v);
        try sts.append(arena, '\n');
    }

    // CanonicalizedResource: `/<account><path>` unless path-style emulator already prefixed `/<account>`.
    const acct_prefix = try std.fmt.allocPrint(arena, "/{s}", .{cfg.account});
    const has_acct_prefix = cfg.path_prefix.len > 0 and
        std.mem.startsWith(u8, path, acct_prefix) and
        (path.len == acct_prefix.len or path[acct_prefix.len] == '/');
    if (!has_acct_prefix) {
        try sts.appendSlice(arena, acct_prefix);
    }
    if (path.len == 0 or path[0] != '/') try sts.append(arena, '/');
    try sts.appendSlice(arena, path);

    // Query parameters: URL-decoded, lowercased names, sorted lexicographically, `\nname:value`.
    if (query) |q| if (q.len > 0) {
        var params: std.ArrayList(Pair) = .empty;
        var it = std.mem.splitScalar(u8, q, '&');
        while (it.next()) |kv| {
            if (kv.len == 0) continue;
            const eq = std.mem.indexOfScalar(u8, kv, '=');
            const raw_k = if (eq) |i| kv[0..i] else kv;
            const raw_v = if (eq) |i| kv[i + 1 ..] else "";
            const dec_k = try urlDecode(arena, raw_k);
            const dec_v = try urlDecode(arena, raw_v);
            try params.append(arena, .{ .k = try allocLower(arena, dec_k), .v = dec_v });
        }
        std.sort.pdq(Pair, params.items, {}, struct {
            fn lt(_: void, a: Pair, b: Pair) bool {
                const ord = std.mem.order(u8, a.k, b.k);
                return if (ord != .eq) ord == .lt else std.mem.lessThan(u8, a.v, b.v);
            }
        }.lt);
        var i: usize = 0;
        while (i < params.items.len) {
            try sts.append(arena, '\n');
            try sts.appendSlice(arena, params.items[i].k);
            try sts.append(arena, ':');
            try sts.appendSlice(arena, params.items[i].v);
            i += 1;
            while (i < params.items.len and std.mem.eql(u8, params.items[i].k, params.items[i - 1].k)) : (i += 1) {
                try sts.append(arena, ',');
                try sts.appendSlice(arena, params.items[i].v);
            }
        }
    };

    return sts.items;
}

fn findHeader(headers: []const http.Header, name: []const u8) []const u8 {
    for (headers) |h| {
        if (std.ascii.eqlIgnoreCase(h.name, name)) return std.mem.trim(u8, h.value, " \t");
    }
    return "";
}

fn allocLower(arena: std.mem.Allocator, s: []const u8) ![]u8 {
    const out = try arena.alloc(u8, s.len);
    _ = std.ascii.lowerString(out, s);
    return out;
}

pub fn urlDecode(arena: std.mem.Allocator, s: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    var i: usize = 0;
    while (i < s.len) {
        if (s[i] == '%' and i + 2 < s.len) {
            if (hexNibble(s[i + 1])) |hi| if (hexNibble(s[i + 2])) |lo| {
                try out.append(arena, (hi << 4) | lo);
                i += 3;
                continue;
            };
        }
        try out.append(arena, s[i]);
        i += 1;
    }
    return out.items;
}

fn hexNibble(ch: u8) ?u8 {
    return switch (ch) {
        '0'...'9' => ch - '0',
        'a'...'f' => ch - 'a' + 10,
        'A'...'F' => ch - 'A' + 10,
        else => null,
    };
}

// ============================================================
// Process-wide OAuth token cache (IMDS & Service Principal)
// ============================================================

const TokenEntry = struct {
    next: ?*TokenEntry = null,
    auth: AuthKind,
    key: []const u8,
    refreshing: bool = false,
    done: Io.Condition = .init,
    token: ?[]u8 = null,
    expires_on: i64 = 0,
    failure: anyerror = error.NoCredentials,
};

var token_mutex: Io.Mutex = .init;
var token_entries: ?*TokenEntry = null;
const token_io = @import("../core/blocking.zig").io;
const token_alloc = std.heap.page_allocator;

fn cacheKeyFor(arena: std.mem.Allocator, cfg: Config) ![]const u8 {
    return switch (cfg.auth) {
        .imds => std.fmt.allocPrint(arena, "imds|{s}|{s}", .{
            cfg.imds_endpoint orelse IMDS_DEFAULT_HOST,
            cfg.client_id orelse "",
        }),
        .service_principal => std.fmt.allocPrint(arena, "sp|{s}|{s}|{s}", .{
            cfg.authority_host,
            cfg.tenant_id,
            cfg.client_id orelse "",
        }),
        else => "",
    };
}

fn fetchCachedToken(caller_io: ?Io, arena: std.mem.Allocator, cfg: Config) ![]const u8 {
    const io = caller_io orelse token_io;
    const key = try cacheKeyFor(arena, cfg);

    token_mutex.lockUncancelable(io);
    const entry: *TokenEntry = blk: {
        var cur = token_entries;
        while (cur) |e| : (cur = e.next) {
            if (e.auth == cfg.auth and std.mem.eql(u8, e.key, key)) break :blk e;
        }
        const made = token_alloc.create(TokenEntry) catch {
            token_mutex.unlock(io);
            return error.OutOfMemory;
        };
        const owned_key = token_alloc.dupe(u8, key) catch {
            token_alloc.destroy(made);
            token_mutex.unlock(io);
            return error.OutOfMemory;
        };
        made.* = .{ .next = token_entries, .auth = cfg.auth, .key = owned_key };
        token_entries = made;
        break :blk made;
    };

    const now = clock.realtimeS();
    while (true) {
        if (entry.token) |tok| {
            if (now + TOKEN_REFRESH_LEAD_S < entry.expires_on) {
                const copy = arena.dupe(u8, tok);
                token_mutex.unlock(io);
                return copy;
            }
        }
        if (!entry.refreshing) {
            entry.refreshing = true;
            token_mutex.unlock(io);
            break;
        }
        entry.done.waitUncancelable(io, &token_mutex);
        if (entry.token) |tok| {
            if (clock.realtimeS() < entry.expires_on) {
                const copy = arena.dupe(u8, tok);
                token_mutex.unlock(io);
                return copy;
            }
        }
        if (!entry.refreshing) {
            const err = entry.failure;
            token_mutex.unlock(io);
            return err;
        }
    }

    var scratch = std.heap.ArenaAllocator.init(token_alloc);
    defer scratch.deinit();
    const fetched = switch (cfg.auth) {
        .imds => fetchImdsToken(scratch.allocator(), cfg),
        .service_principal => fetchServicePrincipalToken(scratch.allocator(), cfg),
        else => error.NoCredentials,
    };

    token_mutex.lockUncancelable(io);
    entry.refreshing = false;
    if (fetched) |tok_res| {
        const owned = token_alloc.dupe(u8, tok_res.access_token) catch {
            entry.failure = error.OutOfMemory;
            entry.done.broadcast(io);
            token_mutex.unlock(io);
            return error.OutOfMemory;
        };
        if (entry.token) |old| token_alloc.free(old);
        entry.token = owned;
        entry.expires_on = tok_res.expires_on;
        const copy = arena.dupe(u8, owned);
        entry.done.broadcast(io);
        token_mutex.unlock(io);
        return copy;
    } else |err| {
        entry.failure = err;
        // If an older unexpired token is still valid, return it rather than failing on a transient refresh blip.
        if (entry.token) |tok| {
            if (clock.realtimeS() < entry.expires_on) {
                const copy = arena.dupe(u8, tok);
                entry.done.broadcast(io);
                token_mutex.unlock(io);
                return copy;
            }
        }
        entry.done.broadcast(io);
        token_mutex.unlock(io);
        return err;
    }
}

const FetchedToken = struct {
    access_token: []const u8,
    expires_on: i64,
};

fn fetchImdsToken(arena: std.mem.Allocator, cfg: Config) !FetchedToken {
    var host: []const u8 = IMDS_DEFAULT_HOST;
    var connect_host: []const u8 = IMDS_DEFAULT_HOST;
    var base_path: []const u8 = IMDS_DEFAULT_PATH;
    var port: u16 = 80;
    var use_tls = false;

    if (cfg.imds_endpoint) |ep| {
        const parts = parseEndpoint(ep) orelse return error.NoCredentials;
        host = parts.authority;
        connect_host = parts.host;
        port = parts.port;
        use_tls = parts.use_tls;
        base_path = if (parts.path_prefix.len > 0) parts.path_prefix else IMDS_DEFAULT_PATH;
    }

    const api_ver = if (cfg.app_service_msi) "2019-08-01" else "2018-02-01";
    const path = if (cfg.client_id) |cid|
        try std.fmt.allocPrint(
            arena,
            "{s}?api-version={s}&resource=https%3A%2F%2Fstorage.azure.com%2F&client_id={s}",
            .{ base_path, api_ver, try urlEncodeQuery(arena, cid) },
        )
    else
        try std.fmt.allocPrint(
            arena,
            "{s}?api-version={s}&resource=https%3A%2F%2Fstorage.azure.com%2F",
            .{ base_path, api_ver },
        );

    const addrs = try resolveHostIpv4(arena, connect_host);
    const peer: tls.Peer = .{ .addrs = addrs, .port = port, .timeouts = cfg.timeouts };
    var conn = if (use_tls)
        tls.Connection.connect(arena, peer, host) catch return error.NoCredentials
    else
        tls.Connection.connectPlain(arena, peer) catch return error.NoCredentials;
    defer conn.deinit();

    var hdrs: std.ArrayList(http.Header) = .empty;
    if (cfg.app_service_msi) {
        if (cfg.identity_header) |ih| try hdrs.append(arena, .{ .name = "X-IDENTITY-HEADER", .value = ih });
    } else {
        try hdrs.append(arena, .{ .name = "Metadata", .value = "true" });
    }
    try hdrs.append(arena, .{ .name = "Connection", .value = "close" });

    const resp = http.sendRequest(arena, &conn, .{
        .method = .GET,
        .host = host,
        .path = path,
        .headers = hdrs.items,
    }) catch return error.NoCredentials;
    if (resp.status != 200) return error.NoCredentials;
    return parseOAuthTokenJson(arena, resp.body, clock.realtimeS());
}

fn fetchServicePrincipalToken(arena: std.mem.Allocator, cfg: Config) !FetchedToken {
    const parts = parseEndpoint(cfg.authority_host) orelse return error.NoCredentials;
    const path = try std.fmt.allocPrint(arena, "{s}/{s}/oauth2/v2.0/token", .{ parts.path_prefix, cfg.tenant_id });
    const body = try std.fmt.allocPrint(
        arena,
        "grant_type=client_credentials&client_id={s}&client_secret={s}&scope={s}",
        .{
            try urlEncodeQuery(arena, cfg.client_id orelse ""),
            try urlEncodeQuery(arena, cfg.client_secret),
            try urlEncodeQuery(arena, STORAGE_SCOPE),
        },
    );

    const addrs = try resolveHostIpv4(arena, parts.host);
    const peer: tls.Peer = .{ .addrs = addrs, .port = parts.port, .timeouts = cfg.timeouts };
    var conn = if (parts.use_tls)
        tls.Connection.connect(arena, peer, parts.authority) catch return error.NoCredentials
    else
        tls.Connection.connectPlain(arena, peer) catch return error.NoCredentials;
    defer conn.deinit();

    const hdrs = [_]http.Header{
        .{ .name = "Content-Type", .value = "application/x-www-form-urlencoded" },
        .{ .name = "Connection", .value = "close" },
    };
    const resp = http.sendRequest(arena, &conn, .{
        .method = .POST,
        .host = parts.authority,
        .path = path,
        .headers = &hdrs,
        .body = body,
    }) catch return error.NoCredentials;
    if (resp.status != 200) return error.NoCredentials;
    return parseOAuthTokenJson(arena, resp.body, clock.realtimeS());
}

pub fn parseOAuthTokenJson(arena: std.mem.Allocator, body: []const u8, now_s: i64) !FetchedToken {
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, body, .{}) catch return error.NoCredentials;
    if (parsed != .object) return error.NoCredentials;
    const tok_val = parsed.object.get("access_token") orelse return error.NoCredentials;
    if (tok_val != .string or tok_val.string.len == 0) return error.NoCredentials;

    const expires_on: i64 = if (parsed.object.get("expires_on")) |eo|
        parseJsonInt(eo) orelse (now_s + 3600)
    else if (parsed.object.get("expires_in")) |ei|
        now_s + (parseJsonInt(ei) orelse 3600)
    else
        now_s + 3600;

    return .{ .access_token = tok_res_slice(tok_val.string), .expires_on = expires_on };
}

fn tok_res_slice(s: []const u8) []const u8 {
    return s;
}

fn parseJsonInt(v: std.json.Value) ?i64 {
    return switch (v) {
        .integer => |n| n,
        .string => |s| std.fmt.parseInt(i64, s, 10) catch null,
        else => null,
    };
}

fn urlEncodeQuery(arena: std.mem.Allocator, s: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    for (s) |b| {
        const ok = std.ascii.isAlphanumeric(b) or b == '-' or b == '_' or b == '.' or b == '~';
        if (ok) {
            try out.append(arena, b);
        } else {
            try out.print(arena, "%{X:0>2}", .{b});
        }
    }
    return out.items;
}

/// Resolve an IPv4 dotted quad or DNS hostname for token endpoints.
fn resolveHostIpv4(arena: std.mem.Allocator, host: []const u8) ![]const tls.Ipv4 {
    if (parseIpv4Literal(host)) |ip| {
        const out = try arena.alloc(tls.Ipv4, 1);
        out[0] = ip;
        return out;
    }
    return @import("s3.zig").resolveIpv4(arena, host) catch return error.NoCredentials;
}

fn parseIpv4Literal(host: []const u8) ?tls.Ipv4 {
    var parts: [4]u8 = undefined;
    var count: usize = 0;
    var it = std.mem.splitScalar(u8, host, '.');
    while (it.next()) |seg| {
        if (count >= 4 or seg.len == 0) return null;
        parts[count] = std.fmt.parseInt(u8, seg, 10) catch return null;
        count += 1;
    }
    if (count != 4) return null;
    return parts;
}

// ============================================================
// Tests
// ============================================================

const testing = std.testing;

test "parseUrl handles all supported Azure Blob URL forms" {
    const p1 = try parseUrl("az://example-container/dir/file.parquet");
    try testing.expectEqualStrings("example-container", p1.container);
    try testing.expectEqualStrings("dir/file.parquet", p1.blob);
    try testing.expectEqualStrings("", p1.account);
    try testing.expectEqualStrings("", p1.host);

    const p2 = try parseUrl("az://example-container@exampleaccount.blob.core.windows.net/a/b.parquet");
    try testing.expectEqualStrings("example-container", p2.container);
    try testing.expectEqualStrings("a/b.parquet", p2.blob);
    try testing.expectEqualStrings("exampleaccount", p2.account);
    try testing.expectEqualStrings("exampleaccount.blob.core.windows.net", p2.host);

    const p3 = try parseUrl("abfss://example-container@exampleaccount.dfs.core.windows.net/a/b.parquet");
    try testing.expectEqualStrings("example-container", p3.container);
    try testing.expectEqualStrings("a/b.parquet", p3.blob);
    try testing.expectEqualStrings("exampleaccount", p3.account);
    try testing.expectEqualStrings("exampleaccount.dfs.core.windows.net", p3.host);

    const p4 = try parseUrl("az://exampleaccount.blob.core.windows.net/example-container/x.parquet");
    try testing.expectEqualStrings("example-container", p4.container);
    try testing.expectEqualStrings("x.parquet", p4.blob);
    try testing.expectEqualStrings("exampleaccount", p4.account);

    const p5 = try parseUrl("https://exampleaccount.blob.core.windows.net/example-container/dir/x.parquet?sv=2023-11-03&sig=abc%3D");
    try testing.expectEqualStrings("example-container", p5.container);
    try testing.expectEqualStrings("dir/x.parquet", p5.blob);
    try testing.expectEqualStrings("exampleaccount", p5.account);
    try testing.expectEqualStrings("exampleaccount.blob.core.windows.net", p5.host);
    try testing.expectEqualStrings("sv=2023-11-03&sig=abc%3D", p5.sas);

    try testing.expectError(error.BadAzureUrl, parseUrl("https://example.com/c/b"));
    try testing.expectError(error.BadAzureUrl, parseUrl("az://container"));
    try testing.expectError(error.BadAzureUrl, parseUrl("az:///blob"));
    try testing.expectError(error.BadAzureUrl, parseUrl("az://BadUpper/blob"));
    try testing.expectError(error.BadAzureUrl, parseUrl("az://c/a\nb"));

    // P0-1: non-Azure hosts and non-443 ports in URLs must be refused so tokens cannot be exfiltrated.
    try testing.expectError(error.BadAzureUrl, parseUrl("az://c@evil.example/x.parquet"));
    try testing.expectError(error.BadAzureUrl, parseUrl("az://evil.example/c/x.parquet"));
    try testing.expectError(error.BadAzureUrl, parseUrl("abfss://c@evil.example:8443/x.parquet"));
    try testing.expectError(error.BadAzureUrl, parseUrl("az://c@acct.blob.core.windows.net.evil.example/x"));
    try testing.expectError(error.BadAzureUrl, parseUrl("az://c@10.0.0.5:9200/x"));
    try testing.expectError(error.BadAzureUrl, parseUrl("az://c@exampleaccount.blob.core.windows.net:8443/x.parquet"));
    try testing.expectError(error.BadAzureUrl, parseUrl("https://exampleaccount.blob.core.windows.net:8443/c/x.parquet"));
    const p443 = try parseUrl("az://c@exampleaccount.blob.core.windows.net:443/x.parquet");
    try testing.expectEqualStrings("exampleaccount.blob.core.windows.net", p443.host);

    // Percent-encoded HTTPS blob names stay marked as percent-encoded and malformed escapes / control bytes fail.
    const p_enc = try parseUrl("https://exampleaccount.blob.core.windows.net/ctr/my%20dir/a%2B1%25%3Fv.parquet?sv=2023-11-03&sig=abc%3D");
    try testing.expect(p_enc.percent_encoded);
    try testing.expectEqualStrings("my%20dir/a%2B1%25%3Fv.parquet", p_enc.blob);
    try testing.expectEqualStrings("sv=2023-11-03&sig=abc%3D", p_enc.sas);
    var dec_arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer dec_arena.deinit();
    try testing.expectEqualStrings("my dir/a+1%?v.parquet", try decodeBlobPath(dec_arena.allocator(), p_enc.blob));
    try testing.expectError(error.BadAzureUrl, parseUrl("https://exampleaccount.blob.core.windows.net/ctr/bad%2.parquet"));
    try testing.expectError(error.BadAzureUrl, parseUrl("https://exampleaccount.blob.core.windows.net/ctr/bad%ZZ.parquet"));
    try testing.expectError(error.BadAzureUrl, parseUrl("https://exampleaccount.blob.core.windows.net/ctr/bad%0D%0A.parquet"));
    try testing.expectError(error.BadAzureUrl, parseUrl("https://exampleaccount.blob.core.windows.net/ctr/bad%00.parquet"));

    // Literal `?` in `az://` / `abfss://` blob names stays part of the blob unless followed by a real Azure SAS.
    const p_q_lit = try parseUrl("az://ctr/report?v2.parquet");
    try testing.expect(!p_q_lit.percent_encoded);
    try testing.expectEqualStrings("report?v2.parquet", p_q_lit.blob);
    try testing.expectEqualStrings("", p_q_lit.sas);

    const p_q_kv = try parseUrl("az://ctr/report?version=2.parquet");
    try testing.expectEqualStrings("report?version=2.parquet", p_q_kv.blob);
    try testing.expectEqualStrings("", p_q_kv.sas);

    const p_q_sas = try parseUrl("az://ctr/report.parquet?sv=2023-11-03&sig=abc%3D");
    try testing.expectEqualStrings("report.parquet", p_q_sas.blob);
    try testing.expectEqualStrings("sv=2023-11-03&sig=abc%3D", p_q_sas.sas);

    const p_q_both = try parseUrl("az://ctr/report?v2.parquet?sv=2023-11-03&sig=abc%3D");
    try testing.expectEqualStrings("report?v2.parquet", p_q_both.blob);
    try testing.expectEqualStrings("sv=2023-11-03&sig=abc%3D", p_q_both.sas);

    // Complete 44-char base64 SAS with literal `/` in `sig` (including leading `/`, `//`, several `/`, and `/` near
    // the end) is accepted across schemes.
    for ([_][]const u8{
        "sv=2023-11-03&sp=r&sig=Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE=",
        "sv=2023-11-03&sp=r&sig=Hd4/vTnYq/Wm9RzKc/Pf6LsXb/Gj2QtNe8/UwBoZaVE=",
        "sv=2023-11-03&sp=r&sig=/Zp5RxCvLm7TqWnYd3KsHfBg8JtPzUeNoAwXiQr6MbE=",
        "sv=2023-11-03&sp=r&sig=Vb3NkTz//Rq8WxYmLd5PsCf/HgJt7UeZoAaQwKi2M/E=",
        "sv=2023-11-03&sp=r&sig=T9+kVz/Wq2%2BRmXp%2FYd7LnCs5/HfGbJt8+UeZoAwQi1E=",
    }) |sas| {
        const u_https = try std.fmt.allocPrint(
            testing.allocator,
            "https://exampleaccount.blob.core.windows.net/ctr/dir/f.parquet?{s}",
            .{sas},
        );
        defer testing.allocator.free(u_https);
        const ph = try parseUrl(u_https);
        try testing.expectEqualStrings("dir/f.parquet", ph.blob);
        try testing.expectEqualStrings(sas, ph.sas);

        const u_az = try std.fmt.allocPrint(testing.allocator, "az://ctr/dir/f.parquet?{s}", .{sas});
        defer testing.allocator.free(u_az);
        const pa = try parseUrl(u_az);
        try testing.expectEqualStrings("dir/f.parquet", pa.blob);
        try testing.expectEqualStrings(sas, pa.sas);

        const u_abfs = try std.fmt.allocPrint(
            testing.allocator,
            "abfss://ctr@exampleaccount.dfs.core.windows.net/dir/f.parquet?{s}",
            .{sas},
        );
        defer testing.allocator.free(u_abfs);
        const pf = try parseUrl(u_abfs);
        try testing.expectEqualStrings("dir/f.parquet", pf.blob);
        try testing.expectEqualStrings(sas, pf.sas);

        const u_q = try std.fmt.allocPrint(testing.allocator, "az://ctr/report?v2.parquet?{s}", .{sas});
        defer testing.allocator.free(u_q);
        const pq = try parseUrl(u_q);
        try testing.expectEqualStrings("report?v2.parquet", pq.blob);
        try testing.expectEqualStrings(sas, pq.sas);
    }

    // Damaged SAS queries (containing `sig=` but not a complete valid SAS) are refused with DamagedAzureSas.
    for ([_][]const u8{
        "az://ctr/f.parquet?sv=2023-11-03&sig=ab/cd=",
        "az://ctr/f.parquet?sv=2023-11-03&sig=Kq7ZtWbX3mPdRv/",
        "az://ctr/f.parquet?sv=2023-11-03&sig=Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE%3D/f.parquet",
        "az://ctr/f.parquet?sv=2023-11-03/bad&sig=abc",
        "az://ctr/f.parquet?sv=2023-11-03&sp=r/w&sig=abc",
        "az://ctr/f.parquet?sv=2023-11-03&sig=abc&",
        "az://ctr/f.parquet?sv=2023-11-03&&sig=abc",
        "az://ctr/f.parquet?sv=2023-11-03&sp=&sig=abc",
        "az://ctr/f.parquet?sig=abc",
        "https://exampleaccount.blob.core.windows.net/ctr/f.parquet?sv=2023-11-03&sig=Kq7ZtWbX3mPdRv/",
        "https://exampleaccount.blob.core.windows.net/ctr/f.parquet" ++
            "?sv=2023-11-03&sig=Kq7ZtWbX3mPdRv/Ny8LhGcTf5JsQw2BkUeAzVoIxMrE%3D/f.parquet",
        "https://exampleaccount.blob.core.windows.net/ctr/f.parquet?sv=2023-11-03/bad&sig=abc",
        "https://exampleaccount.blob.core.windows.net/ctr/f.parquet?sig=abc",
    }) |bad| {
        try testing.expectError(error.DamagedAzureSas, parseUrl(bad));
    }

    // `https://` with `?` but without `sig=` (e.g. `?snapshot=...`) keeps configured credentials AND preserves `query`
    // so blob reads forward and sign the parameter instead of silently dropping it.
    const p_snap = try parseUrl("https://exampleaccount.blob.core.windows.net/ctr/f.parquet?snapshot=2026-01-01T00:00:00.0000000Z");
    try testing.expectEqualStrings("f.parquet", p_snap.blob);
    try testing.expectEqualStrings("", p_snap.sas);
    try testing.expectEqualStrings("snapshot=2026-01-01T00:00:00.0000000Z", p_snap.query);
    {
        var cfg_arena = std.heap.ArenaAllocator.init(testing.allocator);
        defer cfg_arena.deinit();
        const env_lines = [_:null]?[*:0]const u8{
            "AZURE_STORAGE_ACCOUNT=exampleaccount",
            "AZURE_STORAGE_KEY=dGVzdGtleQ==",
        };
        const env: std.process.Environ = .{ .block = .{ .slice = &env_lines } };
        var cfg = try Config.fromEnvForUrl(cfg_arena.allocator(), env, p_snap.account, p_snap.host, p_snap.sas);
        cfg.blob_query = p_snap.query;
        try testing.expectEqual(AuthKind.shared_key, cfg.auth);
        try testing.expectEqualStrings("dGVzdGtleQ==", cfg.shared_key);
        const auth = try authorizeRequest(cfg_arena.allocator(), null, cfg, "HEAD", "/ctr/f.parquet", null, &.{}, 0, .{ .timestamp = 1797984900 });
        try testing.expectEqualStrings("/ctr/f.parquet?snapshot=2026-01-01T00:00:00.0000000Z", auth.target);
    }
}

test "fmtRfc1123 formats known epoch timestamps" {
    var buf: [32]u8 = undefined;
    try testing.expectEqualStrings("Thu, 01 Jan 1970 00:00:00 GMT", fmtRfc1123(0, &buf));
    try testing.expectEqualStrings("Fri, 24 May 2013 00:00:00 GMT", fmtRfc1123(1369353600, &buf));
    try testing.expectEqualStrings("Wed, 23 Dec 2026 00:15:00 GMT", fmtRfc1123(1797984900, &buf));
}

test "SharedKey StringToSign URL-decodes query params, omits Content-Length 0, and sorts x-ms headers" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const cfg: Config = .{
        .account = "myaccount",
        .host = "myaccount.blob.core.windows.net",
        .connect_host = "myaccount.blob.core.windows.net",
        .auth = .shared_key,
        // Base64 of "testkey"
        .shared_key = "dGVzdGtleQ==",
    };
    const hdrs = [_]http.Header{
        .{ .name = "x-ms-version", .value = API_VERSION },
        .{ .name = "x-ms-date", .value = "Fri, 24 May 2013 00:00:00 GMT" },
        .{ .name = "Range", .value = "bytes=0-99" },
    };
    const sts = try buildSharedKeyStringToSign(
        a,
        cfg,
        "GET",
        "/mycontainer/myblob.parquet",
        null,
        &hdrs,
        0,
    );
    const want =
        "GET\n\n\n\n\n\n\n\n\n\n\nbytes=0-99\n" ++
        "x-ms-date:Fri, 24 May 2013 00:00:00 GMT\n" ++
        "x-ms-version:2023-11-03\n" ++
        "/myaccount/mycontainer/myblob.parquet";
    try testing.expectEqualStrings(want, sts);

    // Put Block with percent-encoded Base64 blockid and non-zero body:
    const put_hdrs = [_]http.Header{
        .{ .name = "x-ms-date", .value = "Fri, 24 May 2013 00:00:00 GMT" },
        .{ .name = "x-ms-version", .value = API_VERSION },
    };
    const put_sts = try buildSharedKeyStringToSign(
        a,
        cfg,
        "PUT",
        "/mycontainer/myblob.parquet",
        "comp=block&blockid=abc%2B123%2F%3D%3D",
        &put_hdrs,
        4096,
    );
    const want_put =
        "PUT\n\n\n4096\n\n\n\n\n\n\n\n\n" ++
        "x-ms-date:Fri, 24 May 2013 00:00:00 GMT\n" ++
        "x-ms-version:2023-11-03\n" ++
        "/myaccount/mycontainer/myblob.parquet\n" ++
        "blockid:abc+123/==\n" ++
        "comp:block";
    try testing.expectEqualStrings(want_put, put_sts);

    // Azurite path-style endpoint does not double the `/<account>` prefix in CanonicalizedResource:
    var azurite_cfg = cfg;
    azurite_cfg.path_prefix = "/myaccount";
    const az_sts = try buildSharedKeyStringToSign(
        a,
        azurite_cfg,
        "GET",
        "/myaccount/mycontainer/myblob.parquet",
        "restype=container&comp=list",
        &put_hdrs,
        0,
    );
    try testing.expect(std.mem.endsWith(u8, az_sts, "/myaccount/mycontainer/myblob.parquet\ncomp:list\nrestype:container"));
}

test "ConnectionString parses Azurite and standard Azure strings" {
    const cs = ConnectionString.parse(
        "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vdM02xNOcq==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;",
    );
    try testing.expectEqualStrings("devstoreaccount1", cs.account_name.?);
    try testing.expectEqualStrings("Eby8vdM02xNOcq==", cs.account_key.?);
    try testing.expectEqualStrings("http://127.0.0.1:10000/devstoreaccount1", cs.blob_endpoint.?);
    try testing.expectEqualStrings("http", cs.protocol.?);
}

test "parseOAuthTokenJson parses IMDS string and Entra integer expiry" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const imds = try parseOAuthTokenJson(
        a,
        "{\"access_token\":\"tok-imds\",\"expires_on\":\"1800086400\",\"expires_in\":\"86400\"}",
        1800000000,
    );
    try testing.expectEqualStrings("tok-imds", imds.access_token);
    try testing.expectEqual(@as(i64, 1800086400), imds.expires_on);

    const sp = try parseOAuthTokenJson(
        a,
        "{\"access_token\":\"tok-sp\",\"expires_in\":3599,\"token_type\":\"Bearer\"}",
        1000,
    );
    try testing.expectEqualStrings("tok-sp", sp.access_token);
    try testing.expectEqual(@as(i64, 4599), sp.expires_on);
}

test "Azure Config: portal connection string builds account.blob.core.windows.net (P1-3)" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const portal_lines = [_:null]?[*:0]const u8{
        "AZURE_STORAGE_CONNECTION_STRING=DefaultEndpointsProtocol=https;AccountName=exampleaccount;AccountKey=dGVzdGtleQ==;EndpointSuffix=core.windows.net",
    };
    const portal_env: std.process.Environ = .{ .block = .{ .slice = &portal_lines } };
    const cfg = try Config.fromEnvForUrl(a, portal_env, "", "", "");
    try testing.expectEqualStrings("exampleaccount", cfg.account);
    try testing.expectEqualStrings("exampleaccount.blob.core.windows.net", cfg.host);
    try testing.expectEqualStrings("exampleaccount.blob.core.windows.net", cfg.connect_host);
    try testing.expect(cfg.use_tls);
    try testing.expectEqual(@as(u16, 443), cfg.port);

    // Without EndpointSuffix, default suffix also produces `<account>.blob.core.windows.net`.
    const plain_lines = [_:null]?[*:0]const u8{
        "AZURE_STORAGE_ACCOUNT=exampleaccount",
        "AZURE_STORAGE_KEY=dGVzdGtleQ==",
    };
    const plain_env: std.process.Environ = .{ .block = .{ .slice = &plain_lines } };
    const plain_cfg = try Config.fromEnvForUrl(a, plain_env, "", "", "");
    try testing.expectEqualStrings("exampleaccount.blob.core.windows.net", plain_cfg.host);
}

test "Azure Config: refuses endpoint/URL account mismatch (P1-2) and non-loopback HTTP Bearer" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "POSIX environment fixture");
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // P1-2: dev endpoint must not silently serve a prod URL.
    const dev_ep_lines = [_:null]?[*:0]const u8{
        "AZURE_STORAGE_ENDPOINT=https://devacct.blob.core.windows.net",
        "AZURE_STORAGE_ACCESS_TOKEN=tok",
    };
    const dev_ep_env: std.process.Environ = .{ .block = .{ .slice = &dev_ep_lines } };
    try testing.expectError(
        error.BadAzureUrl,
        Config.fromEnvForUrl(a, dev_ep_env, "prodacct", "prodacct.blob.core.windows.net", ""),
    );

    // P1-2: local endpoint with no matching AZURE_STORAGE_ACCOUNT also refuses a host-bearing URL.
    const local_no_acct = [_:null]?[*:0]const u8{
        "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:10000",
        "AZURE_STORAGE_ACCESS_TOKEN=tok",
    };
    try testing.expectError(
        error.BadAzureUrl,
        Config.fromEnvForUrl(a, .{ .block = .{ .slice = &local_no_acct } }, "prodacct", "prodacct.blob.core.windows.net", ""),
    );

    // P1-2: local endpoint with matching AZURE_STORAGE_ACCOUNT is accepted.
    const local_same_acct = [_:null]?[*:0]const u8{
        "AZURE_STORAGE_ENDPOINT=http://127.0.0.1:10000",
        "AZURE_STORAGE_ACCOUNT=testacct",
        "AZURE_STORAGE_ACCESS_TOKEN=tok",
    };
    const ok_cfg = try Config.fromEnvForUrl(a, .{ .block = .{ .slice = &local_same_acct } }, "testacct", "testacct.blob.core.windows.net", "");
    try testing.expectEqualStrings("127.0.0.1:10000", ok_cfg.host);

    // Plain HTTP with Bearer/IMDS/SP must be refused for non-loopback hosts, allowed for loopback.
    const non_loopback_bearer = [_:null]?[*:0]const u8{
        "AZURE_STORAGE_ENDPOINT=http://10.0.0.5:10000",
        "AZURE_STORAGE_ACCOUNT=testacct",
        "AZURE_STORAGE_ACCESS_TOKEN=secret-bearer",
    };
    try testing.expectError(
        error.BadAzureUrl,
        Config.fromEnvForUrl(a, .{ .block = .{ .slice = &non_loopback_bearer } }, "", "", ""),
    );
    const non_loopback_imds = [_:null]?[*:0]const u8{
        "AZURE_STORAGE_ENDPOINT=http://storage.internal:10000",
        "AZURE_STORAGE_ACCOUNT=testacct",
    };
    try testing.expectError(
        error.BadAzureUrl,
        Config.fromEnvForUrl(a, .{ .block = .{ .slice = &non_loopback_imds } }, "", "", ""),
    );
    const loopback_bearer = [_:null]?[*:0]const u8{
        "AZURE_STORAGE_ENDPOINT=http://localhost:10000",
        "AZURE_STORAGE_ACCOUNT=testacct",
        "AZURE_STORAGE_ACCESS_TOKEN=secret-bearer",
    };
    const lb_cfg = try Config.fromEnvForUrl(a, .{ .block = .{ .slice = &loopback_bearer } }, "", "", "");
    try testing.expectEqual(AuthKind.bearer, lb_cfg.auth);
}
