//! Objects in S3, and in what speaks its protocol.
const std = @import("std");
const s3 = @import("../../io/s3.zig");
const store = @import("object.zig");
const S3Failure = @import("../../core/diag.zig").S3Failure;
const remote_url = @import("../../core/remote_url.zig");
const system = @import("../../core/system.zig");
const A = std.mem.Allocator;

// One set of keys for every bucket, for now. A bucket with its own is settled here and nowhere else.
fn credentialsFor(t: *const store.Transport, _: s3.Url) !s3.Credentials {
    return fromEnv(t.env);
}

/// The Lambda opens connections to the region's host before it knows a bucket. Requests go there too if they name the
/// bucket in their path.
fn fromEnv(env: std.process.Environ) !s3.Credentials {
    var creds = try s3.Credentials.fromEnv(env);
    if (system.onLambda(env)) creds.path_style = true;
    return creds;
}

test "in the Lambda every bucket is asked for at the region's host" {
    if (@import("builtin").os.tag == .windows) return error.SkipZigTest;
    const keys = .{ "AWS_REGION=us-east-1", "AWS_ACCESS_KEY_ID=a", "AWS_SECRET_ACCESS_KEY=sk" };
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const lambda = try fromEnv(s3.testEnviron(&(keys ++ .{"AWS_LAMBDA_FUNCTION_MEMORY_SIZE=1024"})));
    try std.testing.expectEqualStrings("s3.us-east-1.amazonaws.com", try s3.hostFor(a, lambda, "bkt"));
    const elsewhere = try fromEnv(s3.testEnviron(&keys));
    try std.testing.expectEqualStrings("bkt.s3.us-east-1.amazonaws.com", try s3.hostFor(a, elsewhere, "bkt"));
}

pub const Object = struct {
    transport: *store.Transport,
    name: []const u8,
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
        return .{
            .transport = t,
            .name = addr.public,
            .io = t.io,
            .pool = try t.connections(),
            .credentials = try credentialsFor(t, url),
            .url = url,
        };
    }

    pub fn get(o: Object, a: A, range: store.Range, version: ?[]const u8, into: []const []u8) !store.Part {
        const resp = s3.getViaPoolWithOpts(o.io, o.pool, a, o.credentials, o.url, .{
            .range = switch (range) {
                .last => |n| .suffix(n),
                .span => |r| .span(r.start, r.start + r.len - 1),
            },
            .into_many = into,
            .prof = o.transport.recorder(),
        }) catch |err| return o.unanswered(err);
        // Gone, or shorter than it was.
        if (version != null and (resp.status == 404 or resp.status == 416)) return error.SourceChanged;
        // An empty object has no last bytes.
        if (range == .last and resp.status == 416) return error.TooSmall;
        return o.partOf(a, resp, version);
    }

    fn partOf(o: Object, a: A, resp: anytype, version: ?[]const u8) !store.Part {
        if (resp.status == 206) return .from(a, resp, version);
        const why = s3.refusal(.GetObject, o.url.bucket, o.url.key, resp, o.credentials);
        return o.transport.refused(o.name, why.err, why.failure);
    }

    fn unanswered(o: Object, err: anyerror) anyerror {
        return o.transport.refused(o.name, err, s3.transportFailure(.GetObject, o.url.bucket, o.url.key, err));
    }

    /// How many bytes `get(.last)` brings of an object that has `len`, which nobody knows before.
    pub fn lastOf(_: Object, n: usize, len: usize) usize {
        return @min(n, len);
    }

    /// The last `n` bytes, or null if the object is still at `version`. For one that changed some stores send the range
    /// (206), and others the whole object, as if no range had been asked for (200). A large one is refused as soon as
    /// its length is known, and the connection is closed. Then the end is asked for by itself.
    pub fn newer(o: Object, a: A, n: usize, version: []const u8, _: usize) !?store.Part {
        const ask: s3.GetOpts = .{ .range = .suffix(n), .if_none_match = version, .prof = o.transport.recorder() };
        const answer = s3.getViaPoolWithOpts(o.io, o.pool, a, o.credentials, o.url, ask) catch |err| switch (err) {
            error.BodyTooLarge => null,
            else => return o.unanswered(err),
        };
        if (answer) |resp| switch (resp.status) {
            // The store compares as if both tags were weak, so it has to say that this one is the same strong one.
            304 => if (store.isStill(std.mem.trim(u8, resp.header("ETag") orelse "", " \t"), version)) return null,
            200 => {},
            416 => return error.TooSmall,
            else => return try o.partOf(a, resp, null),
        };
        return try o.get(a, .{ .last = n }, null, &.{});
    }

    /// One address as given, without expanding `*`.
    pub fn literal(a: A, path: []const u8) !store.Address {
        const own = try a.dupe(u8, path);
        return .{ .public = own, .open = own };
    }

    /// Match the CLI's single star in the last part of the name.
    pub fn expand(t: *store.Transport, a: A, path: []const u8) ![]const store.Address {
        const star = (try remote_url.globStar(path)) orelse {
            const one = try a.alloc(store.Address, 1);
            one[0] = try literal(a, path);
            return one;
        };
        if (std.mem.lastIndexOfScalar(u8, path, '/') == null) return error.BadArgs;
        const url = try s3.Url.parse(path);
        const tail = path[star + 1 ..];
        const prefix = url.key[0 .. url.key.len - tail.len - 1];
        const list_prefix = if (s3.directoryBucketZone(url.bucket) != null)
            if (std.mem.lastIndexOfScalar(u8, prefix, '/')) |slash| prefix[0 .. slash + 1] else ""
        else
            prefix;
        var out: std.ArrayList(store.Address) = .empty;
        var failure: ?S3Failure = null;
        const pool = try t.connections();
        const found = s3.listViaPool(t.io, pool, a, try credentialsFor(t, url), url.bucket, list_prefix, &failure) catch |err|
            return if (failure) |why| t.refused(path, err, why) else err;
        for (found) |entry| {
            const key = entry.key;
            if (key.len < prefix.len + tail.len or !std.mem.startsWith(u8, key, prefix)) continue;
            if (std.mem.indexOfScalar(u8, key[prefix.len..], '/') != null or !std.mem.endsWith(u8, key, tail)) continue;
            if (key.len == 0 or key[key.len - 1] == '/') continue;
            const own = try std.fmt.allocPrint(a, "s3://{s}/{s}", .{ url.bucket, key });
            try out.append(a, .{ .public = own, .open = own, .len = std.math.cast(usize, entry.size) });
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
