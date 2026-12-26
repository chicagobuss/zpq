//! Objects in Azure Blob Storage (`az://`, `azure://`, `abfs://`, `abfss://`, and `https://<acct>.blob.core.*`).
//!
//! Azure Blob Storage rejects HTTP suffix byte ranges (`Range: bytes=-N`), so `get(.last)` performs one `HEAD` to
//! learn the blob's length and ETag, followed by one bounded `GET` pinned to that ETag. That adds one `HEAD` per
//! `Object.open` compared with S3 (and zero extra requests for data ranges); objects smaller than `t.tail` come back
//! whole from that single `GET` just like HTTP suffix ranges, and empty blobs return an empty `Part` after `HEAD`
//! without sending a 416 `GET`.
const std = @import("std");
const s3 = @import("../../io/s3.zig");
const azure_auth = @import("../../io/azure_auth.zig");
const http = @import("../../io/http.zig");
const tls = @import("../../io/tls.zig");
const remote_url = @import("../../core/remote_url.zig");
const S3Failure = @import("../../core/diag.zig").S3Failure;
const store = @import("object.zig");
const A = std.mem.Allocator;

pub const Object = struct {
    transport: *store.Transport,
    name: []const u8,
    io: std.Io,
    pool: s3.AnyPool,
    credentials: s3.Credentials,
    url: s3.Url,

    pub fn owns(path: []const u8) bool {
        return remote_url.isAzureUrl(path);
    }

    /// Strip any inline SAS query string so secrets never leave `read/`.
    pub fn publicName(path: []const u8) []const u8 {
        return remote_url.stripQuery(path);
    }

    pub fn open(t: *store.Transport, addr: store.Address) !Object {
        const url = try s3.Url.parse(addr.open);
        const creds = blk: {
            t.lock.lockUncancelable(t.io);
            defer t.lock.unlock(t.io);
            const a = t.storeAllocatorLocked();
            break :blk try s3.Credentials.fromEnvForUrl(a, t.env, url);
        };
        return .{
            .transport = t,
            .name = addr.public,
            .io = t.io,
            .pool = try t.connections(),
            .credentials = creds,
            .url = url,
        };
    }

    fn refused(o: Object, op: S3Failure.Op, resp: http.Response) anyerror {
        const why = s3.refusal(op, o.url.bucket, o.url.key, resp, o.credentials);
        return o.transport.refused(o.name, why.err, why.failure);
    }

    const HeadInfo = struct { version: []const u8, len: usize };

    fn sendRequest(
        o: Object,
        a: A,
        method: http.Method,
        range: ?s3.Range,
        into: []const []u8,
    ) !http.Response {
        const az = o.credentials.azure orelse return error.NoCredentials;
        const host = try s3.hostFor(a, o.credentials, o.url.bucket);
        const criteria = try s3.poolCriteria(a, o.credentials, o.url.bucket);
        const path = try s3.pathForUrl(a, o.credentials, o.url);
        const Send = struct {
            io: std.Io,
            az: azure_auth.Config,
            host: []const u8,
            path: []const u8,
            method: http.Method,
            range: ?s3.Range,
            into: []const []u8,

            fn send(self: @This(), ra: A, conn: *tls.Connection) !http.Response {
                var range_buf: [64]u8 = undefined;
                var extra: [1]http.Header = undefined;
                var n_extra: usize = 0;
                if (self.range) |r| {
                    extra[n_extra] = .{
                        .name = "Range",
                        .value = std.fmt.bufPrint(&range_buf, "bytes={d}-{d}", .{ r.start, r.end }) catch return error.BadResponse,
                    };
                    n_extra += 1;
                }
                const auth = azure_auth.authorizeRequest(
                    ra,
                    self.io,
                    self.az,
                    @tagName(self.method),
                    self.path,
                    null,
                    extra[0..n_extra],
                    0,
                    .{},
                ) catch |err| return s3.mapAzureAuthError(err);
                const request: http.Request = .{
                    .method = self.method,
                    .host = self.host,
                    .path = auth.target,
                    .headers = auth.headers,
                    .keep_error_status = self.range != null,
                };
                const resp = if (self.into.len > 0)
                    try http.sendRequestIntoMany(ra, conn, request, self.into, null)
                else
                    try http.sendRequest(ra, conn, request);
                return s3.withAzureSecret(resp, auth.secret);
            }
        };
        const op: S3Failure.Op = if (method == .HEAD) .HeadObject else .GetObject;
        return s3.requestViaPool(o.io, o.pool, a, criteria, .{
            .idempotent = true,
            .method = method,
            // A HEAD counts as a GET, as it does on the bill.
            .prof = o.transport.recorder(),
            .tag = if (range) |r| .{ r.start, r.end + 1 } else .{ 0, 0 },
            .bytes = if (range) |r| r.end + 1 - r.start else 0,
        }, Send{
            .io = o.io,
            .az = az,
            .host = host,
            .path = path,
            .method = method,
            .range = range,
            .into = into,
        }, Send.send) catch |err| {
            if (err == error.NoCredentials) return err;
            return o.transport.refused(o.name, err, s3.transportFailureFor(op, .azure, o.url.bucket, o.url.key, err));
        };
    }

    fn headProperties(o: Object, a: A, expected: ?[]const u8) !HeadInfo {
        const resp = try o.sendRequest(a, .HEAD, null, &.{});
        if (expected != null and resp.status == 404) return error.SourceChanged;
        if (resp.status != 200) return o.refused(.HeadObject, resp);
        const clen = resp.header("Content-Length") orelse return error.BadResponse;
        const len = std.fmt.parseInt(usize, std.mem.trim(u8, clen, " \t"), 10) catch return error.BadResponse;
        return .{ .version = try a.dupe(u8, try store.versionOf(a, resp, len, expected)), .len = len };
    }

    pub fn get(o: Object, a: A, range: store.Range, version: ?[]const u8, into: []const []u8) !store.Part {
        switch (range) {
            .span => |r| {
                if (r.len == 0) return error.BadRange;
                const resp = try o.sendRequest(a, .GET, .span(r.start, r.start + r.len - 1), into);
                // Gone, or shorter than it was.
                if (version != null and (resp.status == 404 or resp.status == 416)) return error.SourceChanged;
                if (resp.status != 206) return o.refused(.GetObject, resp);
                return .from(a, resp, version);
            },
            .last => |n| return o.last(a, n, try o.headProperties(a, version), into),
        }
    }

    /// The last `n` bytes, or null if the blob is still at `version`. That takes the one request that says how long it is.
    pub fn newer(o: Object, a: A, n: usize, version: []const u8, len: usize) !?store.Part {
        const head = try o.headProperties(a, null);
        return if (head.len == len and store.isStill(head.version, version)) null else try o.last(a, n, head, &.{});
    }

    /// How many bytes `get(.last)` brings of an object that has `len`. They are asked for once that is known.
    pub fn lastOf(o: Object, n: usize, len: usize) usize {
        return if (len <= n) len else @min(o.transport.first(len, n), len);
    }

    fn last(o: Object, a: A, n: usize, head: HeadInfo, into: []const []u8) !store.Part {
        if (n == 0) return error.BadRange;
        if (head.len == 0) return .{
            .bytes = if (into.len == 1) into[0][0..0] else &.{},
            .len = 0,
            .start = 0,
            .total = 0,
            .version = head.version,
        };
        const take = o.lastOf(n, head.len);
        if (into.len > 1) return error.BadRange;
        var one: [1][]u8 = undefined;
        const span_into: []const []u8 = if (into.len == 1) blk: {
            if (into[0].len < take) return error.BadRange;
            one[0] = into[0][0..take];
            break :blk &one;
        } else &.{};
        return o.get(a, .{ .span = .{ .start = head.len - take, .len = take } }, head.version, span_into);
    }

    /// One address as given, without expanding `*`.
    pub fn literal(a: A, path: []const u8) !store.Address {
        const pat_path = switch (remote_url.classifyAzureOpenQuery(path)) {
            .sas => |sp| sp.path,
            .params => |sp| sp.path,
            .literal => |p| p,
            .damaged_sas => return error.DamagedAzureSas,
        };
        _ = try s3.Url.parse(path);
        return .{
            .public = try a.dupe(u8, remote_url.stripQuery(pat_path)),
            .open = try a.dupe(u8, path),
        };
    }

    /// Match the CLI's single star in the last part of the name, returning an `Address` per blob whose `public` face
    /// is secret-free and whose `open` face carries the full URL (including any inline SAS or snapshot/version query).
    pub fn expand(t: *store.Transport, a: A, path: []const u8) ![]const store.Address {
        const pat_path, const pat_query, const has_params = switch (remote_url.classifyAzureOpenQuery(path)) {
            .sas => |sp| .{ sp.path, if (sp.query.len > 0) path[sp.path.len..] else "", false },
            .params => |sp| .{ sp.path, "", true },
            .literal => |p| .{ p, "", false },
            .damaged_sas => return error.DamagedAzureSas,
        };
        const star = std.mem.indexOfScalar(u8, pat_path, '*') orelse {
            const one = try a.alloc(store.Address, 1);
            one[0] = try literal(a, path);
            return one;
        };
        if (has_params) return error.BadS3Url;
        const slash = std.mem.lastIndexOfScalar(u8, pat_path, '/') orelse return error.BadArgs;
        if (star <= slash) return error.BadArgs;
        if (std.mem.indexOfScalarPos(u8, pat_path, star + 1, '*') != null) return error.BadArgs;

        const base_prefix = pat_path[0 .. slash + 1];
        const placeholder_url = try std.fmt.allocPrint(a, "{s}placeholder{s}", .{ base_prefix, pat_query });
        const url_raw = try s3.Url.parse(placeholder_url);
        const url = try url_raw.decode(a);
        const dir_key_prefix = url.key[0 .. url.key.len - "placeholder".len];
        const raw_name_prefix = pat_path[slash + 1 .. star];
        const raw_tail = pat_path[star + 1 ..];
        const name_prefix: []const u8 = if (url_raw.percent_encoded)
            azure_auth.decodeBlobPath(a, raw_name_prefix) catch return error.BadS3Url
        else
            raw_name_prefix;
        const tail: []const u8 = if (url_raw.percent_encoded)
            azure_auth.decodeBlobPath(a, raw_tail) catch return error.BadS3Url
        else
            raw_tail;
        const list_prefix = try std.fmt.allocPrint(a, "{s}{s}", .{ dir_key_prefix, name_prefix });

        const creds = try s3.Credentials.fromEnvForUrl(a, t.env, url);
        var out: std.ArrayList(store.Address) = .empty;
        var failure: ?S3Failure = null;
        const pool = try t.connections();
        const found = listBlobsViaPool(t.io, pool, a, creds, url.bucket, list_prefix, &failure) catch |err|
            return if (failure) |why| t.refused(publicName(path), err, why) else err;
        for (found) |key| {
            if (key.len < list_prefix.len + tail.len or !std.mem.startsWith(u8, key, list_prefix)) continue;
            if (std.mem.indexOfScalar(u8, key[list_prefix.len..], '/') != null or !std.mem.endsWith(u8, key, tail)) continue;
            if (key.len == 0 or key[key.len - 1] == '/') continue;
            const rel = key[dir_key_prefix.len..];
            const formatted_rel = if (url_raw.percent_encoded) (try s3.buildEncodedPath(a, rel))[1..] else rel;
            const raw_pub = try std.fmt.allocPrint(a, "{s}{s}", .{ base_prefix, formatted_rel });
            const open_url = if (pat_query.len > 0)
                try std.fmt.allocPrint(a, "{s}{s}", .{ raw_pub, pat_query })
            else
                raw_pub;
            try out.append(a, .{
                .public = remote_url.stripQuery(raw_pub),
                .open = open_url,
            });
        }
        if (out.items.len == 0) return error.NoFiles;
        std.mem.sort(store.Address, out.items, {}, struct {
            fn less(_: void, left: store.Address, right: store.Address) bool {
                return std.mem.lessThan(u8, left.public, right.public);
            }
        }.less);
        return out.items;
    }
};

fn listBlobsViaPool(
    io: std.Io,
    pool: s3.AnyPool,
    arena: A,
    creds: s3.Credentials,
    container: []const u8,
    prefix: []const u8,
    failure: *?S3Failure,
) ![]const []const u8 {
    const List = struct {
        io: std.Io,
        creds: s3.Credentials,
        host: []const u8,
        container: []const u8,
        prefix: []const u8,
        marker: ?[]const u8,

        fn send(self: @This(), a: A, conn: *tls.Connection) !http.Response {
            const az = self.creds.azure.?;
            const list_path: []const u8 = if (az.path_prefix.len > 0)
                try std.fmt.allocPrint(a, "{s}/{s}", .{ az.path_prefix, self.container })
            else
                try std.fmt.allocPrint(a, "/{s}", .{self.container});

            var q: std.ArrayList(u8) = .empty;
            try q.appendSlice(a, "comp=list");
            if (self.marker) |tok| {
                try q.appendSlice(a, "&marker=");
                try q.appendSlice(a, try urlEncodeQuery(a, tok));
            }
            try q.appendSlice(a, "&maxresults=5000");
            if (self.prefix.len > 0) {
                try q.appendSlice(a, "&prefix=");
                try q.appendSlice(a, try urlEncodeQuery(a, self.prefix));
            }
            try q.appendSlice(a, "&restype=container");

            const auth = azure_auth.authorizeRequest(a, self.io, az, "GET", list_path, q.items, &.{}, 0, .{}) catch |err|
                return s3.mapAzureAuthError(err);
            const resp = try http.sendRequest(a, conn, .{
                .method = .GET,
                .host = self.host,
                .path = auth.target,
                .headers = auth.headers,
            });
            return s3.withAzureSecret(resp, auth.secret);
        }
    };

    var req: List = .{
        .io = io,
        .creds = creds,
        .host = try s3.hostFor(arena, creds, container),
        .container = container,
        .prefix = prefix,
        .marker = null,
    };
    const criteria = try s3.poolCriteria(arena, creds, container);
    var all: std.ArrayList([]const u8) = .empty;
    while (true) {
        const opts: s3.RequestOpts = .{ .idempotent = true, .method = .GET };
        const resp = s3.requestViaPool(io, pool, arena, criteria, opts, req, List.send) catch |err| {
            if (err != error.NoCredentials) failure.* = s3.transportFailureFor(.ListObjectsV2, .azure, container, prefix, err);
            return err;
        };
        if (resp.status != 200) {
            const why = s3.refusal(.ListObjectsV2, container, prefix, resp, creds);
            failure.* = why.failure;
            return why.err;
        }
        var pos: usize = 0;
        while (std.mem.indexOfPos(u8, resp.body, pos, "<Blob>")) |start| {
            const block_end = std.mem.indexOfPos(u8, resp.body, start, "</Blob>") orelse break;
            const block = resp.body[start..block_end];
            if (extractTag(block, "<Name>", "</Name>")) |name| {
                try all.append(arena, try arena.dupe(u8, try s3.xmlUnescape(arena, name)));
            }
            pos = block_end + "</Blob>".len;
        }
        const next_marker = if (extractTag(resp.body, "<NextMarker>", "</NextMarker>")) |tok| blk: {
            const trimmed = std.mem.trim(u8, tok, " \t\r\n");
            break :blk if (trimmed.len > 0) try arena.dupe(u8, try s3.xmlUnescape(arena, trimmed)) else null;
        } else null;
        req.marker = next_marker orelse return all.items;
    }
}

fn extractTag(xml: []const u8, open_tag: []const u8, close_tag: []const u8) ?[]const u8 {
    const start = std.mem.indexOf(u8, xml, open_tag) orelse return null;
    const val_start = start + open_tag.len;
    const end = std.mem.indexOfPos(u8, xml, val_start, close_tag) orelse return null;
    return xml[val_start..end];
}

fn urlEncodeQuery(a: A, s: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    for (s) |b| {
        const ok = (b >= 'A' and b <= 'Z') or
            (b >= 'a' and b <= 'z') or
            (b >= '0' and b <= '9') or
            b == '-' or b == '_' or b == '.' or b == '~';
        if (ok) try out.append(a, b) else try out.print(a, "%{X:0>2}", .{b});
    }
    return out.items;
}
