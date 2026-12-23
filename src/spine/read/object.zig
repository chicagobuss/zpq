//! A file in a store across the network, at one version. The reader (remote.zig) and describe.zig see only this.
//! A new store is a file like s3.zig and a line in `Store`: say which names are its own, list a pattern, open a name
//! with the credentials that name needs, and answer a range with the version it came from.
const std = @import("std");
const s3 = @import("s3.zig");
const io_s3 = @import("../../io/s3.zig");
const http = @import("../../io/http.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const schema = @import("../../core/schema.zig");
const A = std.mem.Allocator;

/// What every request shares, lent by the caller for the whole query. The contract passes it as `?*anyopaque`.
pub const Transport = struct {
    io: std.Io,
    /// Connections are kept by host, so one pool serves every store and account.
    pool: io_s3.AnyPool,
    /// What the environment says about S3. A store works out each object's own credentials when it opens the name.
    credentials: io_s3.Credentials,

    pub fn of(ctx: ?*anyopaque) !*const Transport {
        return @ptrCast(@alignCast(ctx orelse return error.NoTransport));
    }
};

const Store = union(enum) {
    s3: s3.Object,

    /// The store whose names look like `path`; null for a local file.
    fn of(path: []const u8) ?std.meta.Tag(Store) {
        if (s3.owns(path)) return .s3;
        return null;
    }
    /// Settles the name and its credentials, and sends nothing.
    fn open(t: *const Transport, path: []const u8) !Store {
        return switch (Store.of(path) orelse return error.UnknownStore) {
            .s3 => .{ .s3 = try .open(t, path) },
        };
    }
};

pub fn isRemote(path: []const u8) bool {
    return Store.of(path) != null;
}

/// The objects a name with at most one `*` stands for, in name order.
pub fn expand(t: *const Transport, a: A, path: []const u8) ![]const []const u8 {
    return switch (Store.of(path) orelse return error.UnknownStore) {
        .s3 => s3.expand(t, a, path),
    };
}

pub const Range = union(enum) { last: usize, span: struct { start: usize, len: usize } };
/// Part of an object. All of it borrows from the request's allocator, or `bytes` from the buffer it was given.
pub const Part = struct {
    bytes: []const u8,
    start: usize,
    /// The whole object's length.
    total: usize,
    version: []const u8,

    /// From a 206 whose headers follow HTTP, as those of the stores do.
    pub fn from(resp: http.Response) !Part {
        if (resp.status != 206) return error.BadResponse;
        const tag = resp.header("ETag") orelse return error.MissingETag;
        // A weak tag (W/"...") promises the same meaning, not the same bytes.
        if (tag.len < 3 or tag[0] != '"' or tag[tag.len - 1] != '"') return error.BadETag;
        const text = resp.header("Content-Range") orelse return error.BadResponse;
        if (!std.mem.startsWith(u8, text, "bytes ")) return error.BadResponse;
        const dash = std.mem.indexOfScalar(u8, text, '-') orelse return error.BadResponse;
        const slash = std.mem.indexOfScalarPos(u8, text, dash, '/') orelse return error.BadResponse;
        const start = std.fmt.parseInt(usize, text[6..dash], 10) catch return error.BadResponse;
        const last = std.fmt.parseInt(usize, text[dash + 1 .. slash], 10) catch return error.BadResponse;
        const total = std.fmt.parseInt(usize, text[slash + 1 ..], 10) catch return error.BadResponse;
        if (last < start or last >= total or resp.body.len != last - start + 1) return error.BadResponse;
        return .{ .bytes = resp.body, .start = start, .total = total, .version = tag };
    }
};

pub const Object = struct {
    store: Store,
    version: []const u8,
    len: usize,

    /// Read the footer. With `expected`, any other version is SourceChanged, from the first request on.
    pub fn open(
        t: *const Transport,
        a: A,
        path: []const u8,
        meta: *schema.FileMetaData,
        expected: ?[]const u8,
    ) !Object {
        const store: Store = try .open(t, path);
        const tail = switch (store) {
            inline else => |o| try o.get(a, .{ .last = 8 }, expected, null),
        };
        const len = tail.total;
        if (len < 12) return error.TooSmall;
        if (tail.start != len - 8) return error.BadResponse;
        if (metadata.hasEncryptedFooter(tail.bytes)) return error.EncryptedFile;
        if (!std.mem.eql(u8, tail.bytes[4..], "PAR1")) return error.BadMagic;
        const n = std.mem.readInt(u32, tail.bytes[0..4], .little);
        if (n > len - 12 or n == 0) return error.BadMetadata;
        const obj: Object = .{ .store = store, .version = tail.version, .len = len };
        meta.* = try metadata.openFooter(a, try obj.fetch(a, len - 8 - n, try a.alloc(u8, n)));
        return obj;
    }

    /// An object whose footer was read before. It asks for nothing yet.
    pub fn reopen(t: *const Transport, path: []const u8, version: []const u8, len: usize) !Object {
        return .{ .store = try .open(t, path), .version = version, .len = len };
    }

    /// Fill `into` with the bytes from `start` on. The request itself lives in `a`.
    pub fn fetch(obj: Object, a: A, start: usize, into: []u8) ![]const u8 {
        if (into.len == 0 or start >= obj.len or into.len > obj.len - start) return error.BadRange;
        const range: Range = .{ .span = .{ .start = start, .len = into.len } };
        const part = switch (obj.store) {
            inline else => |o| try o.get(a, range, obj.version, into),
        };
        if (part.start != start or part.bytes.len != into.len or part.total != obj.len) return error.BadResponse;
        return part.bytes;
    }
};
