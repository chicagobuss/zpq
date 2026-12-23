//! A file in a store across the network, at one version. The reader (remote.zig) and describe.zig see only this.
//! A new store is a file like s3.zig and a line in `Store`: say which names are its own, list a pattern, open a name
//! with the credentials that name needs, and answer a range with the version it came from.
//!
//! A secret that is part of an address, such as a signature, ends here. Outside, a source goes by its `publicName`,
//! and `expand` returns only such names, so whoever prints one has nothing to cut. A store that takes signed addresses
//! keeps the signature in `Transport`, where its `open` finds it by the public name.
const std = @import("std");
const s3 = @import("s3.zig");
const azure = @import("azure.zig");
const io_s3 = @import("../../io/s3.zig");
const http = @import("../../io/http.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const A = std.mem.Allocator;

/// How a query reaches files that are not on this machine. Nothing is set up until one is opened, so a query that has
/// none pays nothing. The contract passes it as `?*anyopaque`.
pub const Transport = struct {
    gpa: A,
    io: std.Io,
    /// Each store reads its own keys and endpoints from here, for the names it owns.
    env: std.process.Environ,
    /// Local input format hint (`--input-format`).
    input_format: @import("snapshot.zig").InputFormat = .auto,
    /// Local CSV reader options (`--csv-*`).
    csv: @import("../../engine/csv_write.zig").Options = .{},
    /// How much of an object's end to ask for at first. Nearly every footer fits in this, and a small object does as a
    /// whole. A longer footer costs a second request.
    tail: usize = 64 << 10,
    lock: std.Io.Mutex = .init,
    pool: ?*Pool = null,
    arena: ?std.heap.ArenaAllocator = null,
    secrets: std.StringHashMapUnmanaged([]const u8) = .empty,
    queries: std.StringHashMapUnmanaged([]const u8) = .empty,
    /// Footers between the look at a file's schema and the one at its row groups, by name and version. One that finds
    /// no room here is asked for again.
    footers: std.StringHashMapUnmanaged([]const u8) = .empty,
    room: usize = 16 << 20,

    const Pool = io_s3.Pool(io_s3.S3_IN_FLIGHT_MAX);

    pub fn deinit(t: *Transport) void {
        var footers = t.footers.iterator();
        while (footers.next()) |one| {
            t.gpa.free(one.key_ptr.*);
            t.gpa.free(one.value_ptr.*);
        }
        t.footers.deinit(t.gpa);
        if (t.arena) |*arena| arena.deinit();
        const pool = t.pool orelse return;
        pool.deinit();
        t.gpa.destroy(pool);
    }

    pub fn of(ctx: ?*anyopaque) !*Transport {
        return @ptrCast(@alignCast(ctx orelse return error.NoTransport));
    }

    /// Allocator owned by this transport. Caller must hold `t.lock`.
    pub fn storeAllocatorLocked(t: *Transport) A {
        if (t.arena == null) t.arena = .init(t.gpa);
        return t.arena.?.allocator();
    }

    /// Remember an address secret (such as a SAS query) under its secret-free `public_name`.
    pub fn rememberSecret(t: *Transport, public_name: []const u8, secret: []const u8) !void {
        t.lock.lockUncancelable(t.io);
        defer t.lock.unlock(t.io);
        if (t.secrets.get(public_name)) |existing| {
            if (std.mem.eql(u8, existing, secret)) return;
        }
        const a = t.storeAllocatorLocked();
        const key = try a.dupe(u8, public_name);
        const val = try a.dupe(u8, secret);
        try t.secrets.put(a, key, val);
    }

    /// Look up the secret remembered for `public_name`, if any.
    pub fn lookupSecret(t: *Transport, public_name: []const u8) ?[]const u8 {
        t.lock.lockUncancelable(t.io);
        defer t.lock.unlock(t.io);
        return t.secrets.get(public_name);
    }

    pub fn keepFooter(t: *Transport, path: []const u8, version: []const u8, footer: []const u8) !void {
        t.lock.lockUncancelable(t.io);
        defer t.lock.unlock(t.io);
        if (footer.len > t.room) return;
        const key = try footerKey(t.gpa, path, version);
        errdefer t.gpa.free(key);
        if (t.footers.contains(key)) return t.gpa.free(key);
        const own = try t.gpa.dupe(u8, footer);
        errdefer t.gpa.free(own);
        try t.footers.put(t.gpa, key, own);
        t.room -= own.len;
    }

    /// A copy, since another query may drop it at any time.
    pub fn keptFooter(t: *Transport, a: A, path: []const u8, version: []const u8) !?[]const u8 {
        t.lock.lockUncancelable(t.io);
        defer t.lock.unlock(t.io);
        const key = try footerKey(t.gpa, path, version);
        defer t.gpa.free(key);
        return try a.dupe(u8, t.footers.get(key) orelse return null);
    }

    pub fn dropFooter(t: *Transport, path: []const u8, version: []const u8) !void {
        t.lock.lockUncancelable(t.io);
        defer t.lock.unlock(t.io);
        const key = try footerKey(t.gpa, path, version);
        defer t.gpa.free(key);
        const gone = t.footers.fetchRemove(key) orelse return;
        t.room += gone.value.len;
        t.gpa.free(gone.key);
        t.gpa.free(gone.value);
    }

    fn footerKey(a: A, path: []const u8, version: []const u8) ![]u8 {
        return std.mem.concat(a, u8, &.{ path, &.{0}, version });
    }

    /// Remember non-SAS address query parameters (e.g. `snapshot=...`, `versionid=...`) under `public_name`.
    /// Refuses conflicting parameters on the same `public_name` so snapshots are never silently mixed.
    pub fn rememberQuery(t: *Transport, public_name: []const u8, query: []const u8) !void {
        t.lock.lockUncancelable(t.io);
        defer t.lock.unlock(t.io);
        if (t.queries.get(public_name)) |existing| {
            if (std.mem.eql(u8, existing, query)) return;
            return error.BadS3Url;
        }
        const a = t.storeAllocatorLocked();
        const key = try a.dupe(u8, public_name);
        const val = try a.dupe(u8, query);
        try t.queries.put(a, key, val);
    }

    /// Look up non-SAS query parameters remembered for `public_name`, if any.
    pub fn lookupQuery(t: *Transport, public_name: []const u8) ?[]const u8 {
        t.lock.lockUncancelable(t.io);
        defer t.lock.unlock(t.io);
        return t.queries.get(public_name);
    }

    /// Connections are kept by host, so one pool serves every store and account.
    pub fn connections(t: *Transport) !io_s3.AnyPool {
        t.lock.lockUncancelable(t.io);
        defer t.lock.unlock(t.io);
        if (t.pool == null) {
            const pool = try t.gpa.create(Pool);
            errdefer t.gpa.destroy(pool);
            try pool.init(t.gpa);
            t.pool = pool;
        }
        return .of(t.pool.?);
    }
};

/// One line for each store: its objects. The first store that owns a name gets it.
const Store = union(enum) {
    s3: s3.Object,
    azure: azure.Object,

    /// Settles the name and its credentials, and sends nothing.
    fn open(t: *Transport, path: []const u8) !Store {
        inline for (@typeInfo(Store).@"union".field_names, stores) |name, store| {
            if (store.owns(path)) return @unionInit(Store, name, try store.open(t, path));
        }
        return error.UnknownStore;
    }
};
const stores = @typeInfo(Store).@"union".field_types;

pub fn isRemote(path: []const u8) bool {
    inline for (stores) |store| if (store.owns(path)) return true;
    return false;
}

/// The name without anything secret, for errors, plans and traces.
pub fn publicName(path: []const u8) []const u8 {
    inline for (stores) |store| if (store.owns(path)) return store.publicName(path);
    return path;
}

/// The objects a name with at most one `*` stands for, in name order.
pub fn expand(t: *Transport, a: A, path: []const u8) ![]const []const u8 {
    inline for (stores) |store| if (store.owns(path)) return store.expand(t, a, path);
    return error.UnknownStore;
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
    /// All of it, if it was small enough to come with its footer.
    whole: ?[]const u8 = null,

    /// Fetch the footer, without its trailer. It lives in `brief`. With `expected`, any other version is SourceChanged,
    /// from the first request on. An object that came whole with it is kept if it has at most `keep` bytes.
    pub fn open(
        t: *Transport,
        a: A,
        brief: A,
        path: []const u8,
        expected: ?[]const u8,
        keep: usize,
    ) !struct { Object, []const u8 } {
        const store: Store = try .open(t, path);
        const tail = switch (store) {
            inline else => |o| try o.get(brief, .{ .last = @max(8, t.tail) }, expected, null),
        };
        const len = tail.total;
        if (len < 12) return error.TooSmall;
        const bytes = tail.bytes;
        if (bytes.len < 8 or tail.start != len - bytes.len) return error.BadResponse;
        const end = bytes[bytes.len - 8 ..];
        if (metadata.hasEncryptedFooter(end)) return error.EncryptedFile;
        if (!std.mem.eql(u8, end[4..], "PAR1")) return error.BadMagic;
        const n = std.mem.readInt(u32, end[0..4], .little);
        if (n > len - 12 or n == 0) return error.BadMetadata;
        var obj: Object = .{ .store = store, .version = try a.dupe(u8, tail.version), .len = len };
        if (bytes.len == len and len <= keep) obj.whole = try a.dupe(u8, bytes);
        const footer = if (bytes.len >= n + 8)
            bytes[bytes.len - 8 - n ..][0..n]
        else
            try obj.fetch(brief, len - 8 - n, try brief.alloc(u8, n));
        return .{ obj, footer };
    }

    /// An object whose footer was read before. It asks for nothing yet.
    pub fn reopen(t: *Transport, path: []const u8, version: []const u8, len: usize, whole: ?[]const u8) !Object {
        return .{ .store = try .open(t, path), .version = version, .len = len, .whole = whole };
    }

    /// Fill `into` with the bytes from `start` on. What the request itself needs beyond its usual size comes from `a`.
    pub fn fetch(obj: Object, a: A, start: usize, into: []u8) ![]const u8 {
        if (into.len == 0 or start >= obj.len or into.len > obj.len - start) return error.BadRange;
        if (obj.whole) |all| {
            @memcpy(into, all[start..][0..into.len]);
            return into;
        }
        // The headers may arrive with 16 KB of the body behind them or alone. A request that was sent must not fail for
        // want of that little memory: it would have to be sent again.
        var usual: [64 << 10]u8 = undefined;
        var request: std.heap.BufferFirstAllocator = .init(&usual, a);
        const range: Range = .{ .span = .{ .start = start, .len = into.len } };
        const part = switch (obj.store) {
            inline else => |o| try o.get(request.allocator(), range, obj.version, into),
        };
        if (part.start != start or part.bytes.len != into.len or part.total != obj.len) return error.BadResponse;
        return part.bytes;
    }
};
