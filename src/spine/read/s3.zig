//! Objects in S3, and in what speaks its protocol.
const std = @import("std");
const s3 = @import("../../io/s3.zig");
const store = @import("object.zig");
const A = std.mem.Allocator;

// One set of keys for every bucket, for now. A bucket with its own is settled here and nowhere else.
fn credentialsFor(t: *const store.Transport, _: s3.Url) !s3.Credentials {
    return .fromEnv(t.env);
}

pub const Object = struct {
    io: std.Io,
    pool: s3.AnyPool,
    credentials: s3.Credentials,
    url: s3.Url,

    pub fn owns(path: []const u8) bool {
        return std.mem.startsWith(u8, path, "s3://");
    }

    /// An s3:// name has no room for a secret.
    pub fn publicName(path: []const u8) []const u8 {
        return path;
    }

    pub fn open(t: *store.Transport, addr: store.Address) !Object {
        const url = try s3.Url.parse(addr.open);
        return .{ .io = t.io, .pool = try t.connections(), .credentials = try credentialsFor(t, url), .url = url };
    }

    pub fn get(o: Object, a: A, range: store.Range, version: ?[]const u8, into: ?[]u8) !store.Part {
        const resp = try s3.getViaPoolWithOpts(o.io, o.pool, a, o.credentials, o.url, .{
            .range = switch (range) {
                .last => |n| .suffix(n),
                .span => |r| .span(r.start, r.start + r.len - 1),
            },
            .if_match = version,
            .into = into,
        });
        if (version) |etag| {
            // Gone, or replaced since. `verify` looks at nothing else; `Part.from` refuses all other failures.
            if (resp.status == 404) return error.SourceChanged;
            (s3.ReadPin{ .etag = etag }).verify(resp) catch return error.SourceChanged;
        }
        return .from(resp);
    }

    /// Match the CLI's single star in the last part of the name.
    pub fn expand(t: *store.Transport, a: A, path: []const u8) ![]const store.Address {
        const star = std.mem.indexOfScalar(u8, path, '*') orelse {
            const one = try a.alloc(store.Address, 1);
            const own = try a.dupe(u8, path);
            one[0] = .{ .public = own, .open = own };
            return one;
        };
        const slash = std.mem.lastIndexOfScalar(u8, path, '/') orelse return error.BadArgs;
        if (star <= slash) return error.BadArgs;
        const url = try s3.Url.parse(path);
        const tail = path[star + 1 ..];
        const prefix = url.key[0 .. url.key.len - tail.len - 1];
        var out: std.ArrayList(store.Address) = .empty;
        for (try s3.listViaPool(t.io, try t.connections(), a, try credentialsFor(t, url), url.bucket, prefix)) |entry| {
            const key = entry.key;
            if (key.len < prefix.len + tail.len or !std.mem.startsWith(u8, key, prefix)) continue;
            if (std.mem.indexOfScalar(u8, key[prefix.len..], '/') != null or !std.mem.endsWith(u8, key, tail)) continue;
            if (key.len == 0 or key[key.len - 1] == '/') continue;
            const own = try std.fmt.allocPrint(a, "s3://{s}/{s}", .{ url.bucket, key });
            try out.append(a, .{ .public = own, .open = own });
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
