//! Driver-owned transport. A range lives in its segment arena until consumption or cancellation.
const std = @import("std");
const s3 = @import("../../io/s3.zig");
const http = @import("../../io/http.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const schema = @import("../../core/schema.zig");
const A = std.mem.Allocator;

pub const Transport = struct {
    io: std.Io,
    pool: s3.AnyPool,
    credentials: s3.Credentials,

    fn get(t: *const Transport, a: A, url: s3.Url, r: s3.Range, tag: ?[]const u8, into: ?[]u8) !http.Response {
        const opts: s3.GetOpts = .{ .range = r, .if_match = tag, .into = into };
        const resp = try s3.getViaPoolWithOpts(t.io, t.pool, a, t.credentials, url, opts);
        if (tag) |etag| {
            if (resp.status == 404) return error.SourceChanged;
            // It fails for another version alone: any other status passes here and is refused below.
            (s3.ReadPin{ .etag = etag }).verify(resp) catch return error.SourceChanged;
        }
        if (resp.status != 206) return error.BadResponse;
        return resp;
    }
};

pub const Object = struct {
    transport: *const Transport,
    url: s3.Url,
    etag: []const u8,
    len: usize,

    pub fn open(t: *const Transport, a: A, path: []const u8, meta: *schema.FileMetaData, expected: ?[]const u8) !Object {
        const url = try s3.Url.parse(path);
        const suffix = try t.get(a, url, .suffix(8), expected, null);
        const tag = suffix.header("ETag") orelse return error.MissingETag;
        if (tag.len < 3 or tag[0] != '"' or tag[tag.len - 1] != '"') return error.BadETag;
        const range = suffix.header("Content-Range") orelse return error.BadResponse;
        const slash = std.mem.lastIndexOfScalar(u8, range, '/') orelse return error.BadResponse;
        const len = try std.fmt.parseInt(usize, range[slash + 1 ..], 10);
        if (len < 12) return error.TooSmall;
        const obj = Object{ .transport = t, .url = url, .etag = tag, .len = len };
        const tail = try obj.checked(suffix, len - 8, 8);
        if (metadata.hasEncryptedFooter(tail)) return error.EncryptedFile;
        if (!std.mem.eql(u8, tail[4..], "PAR1")) return error.BadMagic;
        const n = std.mem.readInt(u32, tail[0..4], .little);
        if (n > len - 12 or n == 0) return error.BadMetadata;
        meta.* = try metadata.openFooter(a, try obj.fetch(a, len - 8 - n, try a.alloc(u8, n)));
        return obj;
    }
    /// Fill `into` with the bytes from `start` on. The request itself lives in `a`.
    pub fn fetch(obj: Object, a: A, start: usize, into: []u8) ![]const u8 {
        if (into.len == 0 or start >= obj.len or into.len > obj.len - start) return error.BadRange;
        const response = try obj.transport.get(a, obj.url, .span(start, start + into.len - 1), obj.etag, into);
        return obj.checked(response, start, into.len);
    }
    fn checked(obj: Object, resp: http.Response, start: usize, n: usize) ![]const u8 {
        var buf: [96]u8 = undefined;
        const expected = try std.fmt.bufPrint(&buf, "bytes {d}-{d}/{d}", .{ start, start + n - 1, obj.len });
        if (resp.body.len != n or !std.mem.eql(u8, resp.header("Content-Range") orelse "", expected)) return error.BadResponse;
        return resp.body;
    }
};

// Use the driver's endpoint for listing too. Match the CLI's single basename star.
pub fn expand(t: *const Transport, a: A, path: []const u8) ![]const []const u8 {
    const star = std.mem.indexOfScalar(u8, path, '*') orelse {
        const one = try a.alloc([]const u8, 1);
        one[0] = try a.dupe(u8, path);
        return one;
    };
    const slash = std.mem.lastIndexOfScalar(u8, path, '/') orelse return error.BadArgs;
    if (star <= slash) return error.BadArgs;
    const url = try s3.Url.parse(path);
    const tail = path[star + 1 ..];
    const prefix = url.key[0 .. url.key.len - tail.len - 1];
    var client = try s3.Client.init(a, t.credentials, url.bucket);
    defer client.deinit();
    var out: std.ArrayList([]const u8) = .empty;
    for (try s3.listAll(a, &client, prefix)) |entry| {
        const key = entry.key;
        if (key.len < prefix.len + tail.len or !std.mem.startsWith(u8, key, prefix)) continue;
        if (std.mem.indexOfScalar(u8, key[prefix.len..], '/') != null or !std.mem.endsWith(u8, key, tail)) continue;
        if (key.len == 0 or key[key.len - 1] == '/') continue;
        try out.append(a, try std.fmt.allocPrint(a, "s3://{s}/{s}", .{ url.bucket, key }));
    }
    if (out.items.len == 0) return error.NoFiles;
    std.mem.sort([]const u8, out.items, {}, struct {
        fn less(_: void, left: []const u8, right: []const u8) bool {
            return std.mem.lessThan(u8, left, right);
        }
    }.less);
    return out.items;
}
