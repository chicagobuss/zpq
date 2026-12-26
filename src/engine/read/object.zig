//! A file in a store across the network, at one version. The reader (remote.zig) and describe.zig see only this.
//! A new store is a file like s3.zig and a line in `Store`: say which names are its own, list a pattern, open a name
//! with the credentials that name needs, and answer a range with the version it came from.
//!
//! A secret that is part of an address, such as a signature, ends here. `expand` returns an `Address` carrying both
//! its secret-free `public` name (for `Source.paths`, errors, plans and traces) and its full `open` address (for
//! `End.fetch` and `Object.open`). Formatting an `Address` always writes
//! `public`, so a secret cannot slip into a message by mistake.
const std = @import("std");
const s3 = @import("s3.zig");
const azure = @import("azure.zig");
const disk = @import("disk.zig");
const io_s3 = @import("../../io/s3.zig");
const http = @import("../../io/http.zig");
const system = @import("../../core/system.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const MetaCache = @import("../../io/meta_cache.zig").MetaCache;
const profile = @import("../../profile.zig");
const Endings = @import("tail_cache.zig").Endings;
const diag_mod = @import("../../core/diag.zig");
const Diag = diag_mod.Diag;
const S3Failure = diag_mod.S3Failure;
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
    csv: @import("../../core/csv/plan.zig").Options = .{},
    /// How much of an object's end to ask for at first, if nothing is known about it. One request brings the footer of
    /// most files up to a few GB, and a small object as a whole. A longer footer costs a second request, and that takes
    /// longer than all of this.
    tail: usize = 1 << 20,
    /// What a connection brings in the time that a request takes, until one has been timed:
    /// 25 ms, and 80 MB/s.
    request: usize = 2 << 20,
    /// How much of the files' ends a query keeps at most while nobody needs the memory. With none, nothing is asked for
    /// ahead of time either.
    room: usize = Endings.usual,
    /// The ends of objects that earlier queries read, of somebody who runs many. The store is asked whether an object is
    /// still at that version before any of it is used. Who has it frees it after the last query.
    known: ?*MetaCache = null,
    lock: std.Io.Mutex = .init,
    /// The connections of somebody who runs many queries and keeps them open. Without any, it opens its own.
    lent: ?*Pool = null,
    pool: ?*Pool = null,
    arena: ?std.heap.ArenaAllocator = null,
    /// What a store answered instead of an object, or why no answer came: the last of each name. The files are asked
    /// for side by side, so whoever reports an error looks here for the file that it is about.
    refusals: std.StringHashMapUnmanaged(Refusal) = .empty,
    /// What records the query that asks, if anything does. The query sets it, and it holds only until that query ends:
    /// queries that share a `Transport` run one after another.
    profiler: ?*profile.Profiler = null,

    /// So much of an object's end is hardly slower to come than one byte of it.
    const little = 64 << 10;

    const Refusal = struct { err: anyerror, failure: S3Failure };

    pub const Pool = io_s3.Pool(io_s3.S3_IN_FLIGHT_MAX);

    pub fn deinit(t: *Transport) void {
        if (t.arena) |*arena| arena.deinit();
        const pool = t.pool orelse return;
        pool.deinit();
        t.gpa.destroy(pool);
    }

    /// Where a request is recorded, for the thread that sends it.
    pub fn recorder(t: *const Transport) ?*profile.Thread {
        return profile.threadOf(t.profiler, .fetch);
    }

    pub fn of(ctx: ?*anyopaque) !*Transport {
        return @ptrCast(@alignCast(ctx orelse return error.NoTransport));
    }

    /// Allocator owned by this transport. Caller must hold `t.lock`.
    pub fn storeAllocatorLocked(t: *Transport) A {
        if (t.arena == null) t.arena = .init(t.gpa);
        return t.arena.?.allocator();
    }

    /// Keep `failure` for the object or pattern `name`, which has no secret in it. Returns `err`.
    pub fn refused(t: *Transport, name: []const u8, err: anyerror, failure: S3Failure) anyerror {
        if (err == error.OutOfMemory or err == error.Canceled) return err;
        t.lock.lockUncancelable(t.io);
        defer t.lock.unlock(t.io);
        const a = t.storeAllocatorLocked();
        // Without memory the error is still right, and only says less.
        const place = t.refusals.getOrPut(a, name) catch return err;
        if (!place.found_existing) place.key_ptr.* = a.dupe(u8, name) catch {
            t.refusals.removeByPtr(place.key_ptr);
            return err;
        };
        place.value_ptr.* = .{ .err = err, .failure = failure };
        return err;
    }

    /// Add what the store said about `diag.input`, if `err` comes from that.
    pub fn explain(t: *Transport, err: anyerror, diag: *Diag) void {
        const name = publicName(diag.input orelse return);
        t.lock.lockUncancelable(t.io);
        defer t.lock.unlock(t.io);
        const said = t.refusals.getPtr(name) orelse return;
        if (said.err == err) diag_mod.setS3Failure(diag, said.failure);
    }

    /// What the environment can ask for, each a whole number.
    const Setting = struct { name: []const u8, least: usize, most: usize };
    const at_once: Setting = .{ .name = "ZPQ_S3_IN_FLIGHT", .least = 1, .most = io_s3.S3_IN_FLIGHT_MAX };
    const window_kib: Setting = .{ .name = "ZPQ_S3_WINDOW_KIB", .least = 1, .most = std.math.maxInt(usize) >> 10 };
    const probe: Setting = .{ .name = "ZPQ_S3_FOOTER_PROBE", .least = 8, .most = 16 << 20 };

    /// Refuse what can't be done as the environment asks for it. To be called before anything is asked for.
    pub fn check(t: *const Transport, diag: ?*Diag) !void {
        for ([_]Setting{ at_once, window_kib, probe }) |one| _ = t.setting(one) catch |err| {
            Diag.set(diag, "", .{ .setting = .{ .name = one.name, .least = one.least, .most = one.most } });
            return err;
        };
    }
    fn setting(t: *const Transport, one: Setting) !?usize {
        const text = system.winEnvValue(t.env, one.name) orelse return null;
        const n = std.fmt.parseInt(usize, text, 10) catch return error.BadSetting;
        return if (n < one.least or n > one.most) error.BadSetting else n;
    }
    fn asked(t: *const Transport, one: Setting) ?usize {
        return t.setting(one) catch null; // `check` has seen it
    }

    /// How many requests to send at once.
    pub fn atOnce(t: *const Transport) usize {
        return t.asked(at_once) orelse io_s3.inFlight(t.env);
    }

    /// Whether the environment says so, and not the kind of machine.
    pub fn saysAtOnce(t: *const Transport) bool {
        return t.asked(at_once) != null;
    }

    /// How much of the end of an object of `len` bytes to ask for at first, if the environment doesn't say. A footer
    /// that is more than a thousandth of its file is nearly always a short one. Never more than `most`, unless that is
    /// less than `little`.
    pub fn first(t: *const Transport, len: ?usize, most: usize) usize {
        if (t.asked(probe)) |n| return @max(8, n);
        const least = @min(little, t.tail);
        return std.math.clamp(if (len) |n| n / 1024 else t.tail, least, std.math.clamp(most, least, t.tail));
    }

    /// How many bytes to hold of files that are fetched and decoded, if the environment says so.
    pub fn window(t: *const Transport) ?usize {
        return (t.asked(window_kib) orelse return null) << 10;
    }

    /// The memory there is, for a query without a limit.
    pub fn memory(t: *const Transport) usize {
        return system.discoverAvailableMemory(t.env);
    }

    /// Connections are kept by host, so one pool serves every store and account.
    pub fn connections(t: *Transport) !io_s3.AnyPool {
        if (t.lent) |pool| return .of(pool);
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

/// A remote object's two faces: `public` has no secrets and is what `Source.paths`, errors, plans and traces see;
/// `open` carries the full address (including any SAS or snapshot/version query) and stays inside `src/engine/read/`.
/// Formatting always writes `public`, so a secret cannot get into a message by mistake.
pub const Address = struct {
    public: []const u8,
    open: []const u8,
    /// How long a listing says it is. It may have been replaced since, so this is good only to choose what to ask for.
    len: ?usize = null,

    pub fn of(path: []const u8) Address {
        return .{ .public = publicName(path), .open = path };
    }

    pub fn dupe(own: Address, a: A) !Address {
        const open = try a.dupe(u8, own.open);
        const same = own.public.ptr == own.open.ptr;
        const public = if (same) open[0..own.public.len] else try a.dupe(u8, own.public);
        return .{ .public = public, .open = open, .len = own.len };
    }

    pub fn format(self: Address, w: *std.Io.Writer) std.Io.Writer.Error!void {
        return w.writeAll(self.public);
    }

    pub fn jsonStringify(self: Address, jws: anytype) !void {
        try jws.write(self.public);
    }
};

/// One line for each store: its objects. The first store that owns a name gets it.
const Store = union(enum) {
    s3: s3.Object,
    azure: azure.Object,
    disk: disk.Object,

    /// Settles the name and its credentials, and sends nothing.
    fn open(t: *Transport, addr: Address) !Store {
        inline for (@typeInfo(Store).@"union".field_names, stores) |name, store| {
            if (store.owns(addr.open)) return @unionInit(Store, name, try store.open(t, addr));
        }
        return .{ .disk = try .open(t, addr) };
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

/// The objects a name with at most one `*` stands for, in public-name order. `a` also takes the whole listing, which
/// can have many more.
pub fn expand(t: *Transport, a: A, path: []const u8) ![]const Address {
    inline for (stores) |store| if (store.owns(path)) return store.expand(t, a, path);
    return error.UnknownStore;
}

/// One remote address as given, without expanding `*`.
pub fn literal(a: A, path: []const u8) !Address {
    inline for (stores) |store| if (store.owns(path)) return store.literal(a, path);
    return error.UnknownStore;
}

pub const Range = union(enum) { last: usize, span: struct { start: usize, len: usize } };
/// Part of an object. All of it borrows from the request's allocator, or `bytes` from the buffer it was given.
pub const Part = struct {
    bytes: []const u8,
    len: usize,
    start: usize,
    /// The whole object's length.
    total: usize,
    version: []const u8,

    /// From a 206 whose headers follow HTTP, as those of the stores do. Any version but `expected` is SourceChanged.
    pub fn from(a: A, resp: http.Response, expected: ?[]const u8) !Part {
        if (resp.status != 206) return error.BadResponse;
        const text = resp.header("Content-Range") orelse return error.BadResponse;
        if (!std.mem.startsWith(u8, text, "bytes ")) return error.BadResponse;
        const dash = std.mem.indexOfScalar(u8, text, '-') orelse return error.BadResponse;
        const slash = std.mem.indexOfScalarPos(u8, text, dash, '/') orelse return error.BadResponse;
        const start = std.fmt.parseInt(usize, text[6..dash], 10) catch return error.BadResponse;
        const last = std.fmt.parseInt(usize, text[dash + 1 .. slash], 10) catch return error.BadResponse;
        const total = std.fmt.parseInt(usize, text[slash + 1 ..], 10) catch return error.BadResponse;
        // First: of another version any part may come.
        const version = try versionOf(a, resp, total, expected);
        const body_len = resp.bodyLen();
        if (last < start or last >= total or body_len != last - start + 1) return error.BadResponse;
        return .{ .bytes = resp.body, .len = body_len, .start = start, .total = total, .version = version };
    }
};

/// What tells the version of an object that answers from others: its ETag as the store writes it, quoted or not, weak or
/// not. If the store sends none, that is the object's length and when it was modified. Then one that is replaced within
/// the same second by another of the same length looks the same. `isExact` says which are more than such a hint. An answer
/// with another kind of tag than expected, or suddenly with one or without, is of another version.
///
/// No request says which version it wants (If-Match): some stores refuse to hear it, and a weak tag never matches there.
/// Each answer says which it is of, and that shows the same changes.
pub fn versionOf(a: A, resp: http.Response, total: usize, expected: ?[]const u8) ![]const u8 {
    const tag = std.mem.trim(u8, resp.header("ETag") orelse "", " \t");
    if (!io_s3.sameEtag(tag, "")) {
        if (expected) |one| if (!isStill(tag, one)) return error.SourceChanged;
        return tag;
    }
    const modified = std.mem.trim(u8, resp.header("Last-Modified") orelse "", " \t");
    const version = try std.fmt.allocPrint(a, "\x00{d} {s}", .{ total, modified });
    if (expected) |one| if (!std.mem.eql(u8, version, one)) return error.SourceChanged;
    return version;
}

/// Whether an object at version `known` still is, if it now has `tag`. From an exact one only the very same tag will do:
/// which answer came first must not decide what is proven. Otherwise quotes make no difference, but `W/` does.
pub fn isStill(tag: []const u8, known: []const u8) bool {
    if (isExact(known)) return std.mem.eql(u8, tag, known);
    return std.mem.startsWith(u8, tag, "W/") == std.mem.startsWith(u8, known, "W/") and io_s3.sameEtag(tag, known);
}

/// Whether no other content of the object has this version: it is one strong ETag, written as HTTP says. Anything else
/// may be shared, and in a request it may mean something else, as `*` does.
pub fn isExact(version: []const u8) bool {
    if (version.len < 3 or version[0] != '"' or version[version.len - 1] != '"') return false;
    return for (version[1 .. version.len - 1]) |char| {
        if (char <= ' ' or char == '"' or char == 0x7f) break false;
    } else true;
}

test "only a single strong tag says that nothing changed" {
    for ([_][]const u8{ "\"a\"", "\"d41d8cd9-3\"", "\"W/a\"" }) |tag| try std.testing.expect(isExact(tag));
    for ([_][]const u8{ "", "*", "a", "\"\"", "\"", "W/\"a\"", "\"a\", \"b\"", "\"a", "\"a\nb\"", "\x0012 " }) |tag|
        try std.testing.expect(!isExact(tag));
    // The tag now, and the one that is known.
    for ([_][2][]const u8{ .{ "\"a\"", "\"a\"" }, .{ "a", "a" }, .{ "\"a\"", "a" }, .{ "W/\"a\"", "W/\"a\"" }, .{ "*", "*" } }) |two|
        try std.testing.expect(isStill(two[0], two[1]));
    for ([_][2][]const u8{
        .{ "a", "\"a\"" },       .{ "W/\"a\"", "\"a\"" }, .{ "", "\"a\"" }, .{ "\"b\"", "\"a\"" },
        .{ "\"a\"", "W/\"a\"" }, .{ "W/\"a\"", "a" },     .{ "b", "a" },    .{ "a", "\x0012 " },
    }) |two| try std.testing.expect(!isStill(two[0], two[1]));
}

/// The end of an object: its footer, and what came along before it.
pub const End = struct {
    a: A,
    /// The bytes, and before them the version if nobody knew it. In one block, since it can be large: an arena would
    /// take half as much again.
    block: []u8,
    version: []const u8,
    /// The object's bytes from `start` to its end.
    bytes: []const u8,
    start: usize,
    footer_len: usize,

    /// Ask for the last bytes of an object, as many as `Transport.first` says with `most`, and for the rest of its
    /// footer if that is longer. With `expected`, any other version is SourceChanged, from the first request on.
    /// Without, what an earlier query read will do if the object is still the same.
    pub fn fetch(t: *Transport, a: A, addr: Address, most: usize, expected: ?[]const u8) !End {
        const store: Store = try .open(t, addr);
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        var names: std.heap.ArenaAllocator = .init(a);
        defer names.deinit();
        const cache = if (store == .disk) null else t.known;
        const memory: ?Memory = if (cache) |known| try .of(known, t.io, names.allocator(), store) else null;
        const last = t.first(addr.len, most);
        const before = if (expected != null) null else if (memory) |m| try m.recall(a, store, last) else null;
        const part = if (before) |end| changed: {
            errdefer end.deinit();
            const now = switch (store) {
                inline else => |o| try o.newer(arena.allocator(), last, end.version, end.len()),
            } orelse {
                memory.?.cache.noteRevalidated(t.io);
                return end;
            };
            end.deinit();
            break :changed now;
        } else switch (store) {
            inline else => |o| try o.get(arena.allocator(), .{ .last = last }, expected, &.{}),
        };
        const total = part.total;
        if (total < 12) return error.TooSmall;
        const got = part.bytes;
        if (got.len < 8 or part.start != total - got.len) return error.BadResponse;
        const trailer = got[got.len - 8 ..];
        if (metadata.hasEncryptedFooter(trailer)) return error.EncryptedFile;
        if (!std.mem.eql(u8, trailer[4..], "PAR1")) return error.BadMagic;
        const n = std.mem.readInt(u32, trailer[0..4], .little);
        if (n == 0) return error.BadMetadata;
        if (n > total - 12) return error.FooterTooLarge;
        const size = @max(got.len, @as(usize, n) + 8);
        const block = try a.alloc(u8, part.version.len + size);
        errdefer a.free(block);
        const version = block[0..part.version.len];
        @memcpy(version, part.version);
        const bytes = block[version.len..];
        const missing = size - got.len;
        @memcpy(bytes[missing..], got);
        if (missing > 0) {
            _ = arena.reset(.free_all);
            const obj: Object = .{ .store = store, .version = version, .len = total };
            _ = try obj.fetch(arena.allocator(), total - size, bytes[0..missing]);
        }
        const start = total - size;
        const end: End = .{ .a = a, .block = block, .version = version, .bytes = bytes, .start = start, .footer_len = n };
        if (memory) |m| m.remember(end);
        return end;
    }

    /// Ask for the footer once more, now that its length is known. It goes straight to its place.
    pub fn again(t: *Transport, a: A, addr: Address, version: []const u8, total: usize, footer_len: usize) !End {
        const obj: Object = try .open(t, addr, version, total, null);
        const block = try a.alloc(u8, footer_len + 8);
        errdefer a.free(block);
        var arena: std.heap.ArenaAllocator = .init(a);
        defer arena.deinit();
        const start = total - block.len;
        _ = try obj.fetch(arena.allocator(), start, block);
        return .{ .a = a, .block = block, .version = version, .bytes = block, .start = start, .footer_len = footer_len };
    }

    pub fn deinit(e: End) void {
        e.a.free(e.block);
    }

    /// Give back what came before the footer, if there is memory to do so.
    pub fn trim(e: *End) void {
        const from = e.footerAt();
        if (from == e.start) return;
        const block = std.mem.concat(e.a, u8, &.{ e.version, e.bytes[from - e.start ..] }) catch return;
        e.deinit();
        e.* = .{
            .a = e.a,
            .block = block,
            .version = block[0..e.version.len],
            .bytes = block[e.version.len..],
            .start = from,
            .footer_len = e.footer_len,
        };
    }

    /// Where in the object the footer begins.
    pub fn footerAt(e: End) usize {
        return e.len() - 8 - e.footer_len;
    }

    /// Without its trailer.
    pub fn footer(e: End) []const u8 {
        return e.bytes[e.footerAt() - e.start ..][0..e.footer_len];
    }

    /// The whole object's length.
    pub fn len(e: End) usize {
        return e.start + e.bytes.len;
    }
};

/// What earlier queries left of one object's end.
const Memory = struct {
    cache: *MetaCache,
    io: std.Io,
    scope: []const u8,
    key: []const u8,

    /// The object under a name that no other has which this process can reach, and that has no secret in it. The host is
    /// part of it: the environment can name another endpoint for every query.
    fn of(cache: *MetaCache, on: std.Io, a: A, store: Store) !Memory {
        switch (store) {
            .disk => unreachable, // nothing is kept of it
            inline else => |o| {
                const url = try o.url.decode(a);
                const host = try io_s3.hostFor(a, o.credentials, url.bucket);
                var bucket: [512]u8 = undefined;
                const scope = try std.fmt.allocPrint(a, "{s}/{s}", .{ host, url.cacheBucket(&bucket) });
                return .{ .cache = cache, .io = on, .scope = scope, .key = url.key };
            },
        }
    }

    /// Not more of the object than the query would ask for itself, which are the `last` bytes, unless its footer is
    /// longer. Null if it was less that came: nobody knows what is in the rest. It may be the page index, or all rows.
    fn recall(m: Memory, a: A, store: Store, last: usize) !?End {
        const own = try m.cache.copyEnd(m.io, m.scope, m.key, last, a) orelse return null;
        const bytes = own.block[own.etag_len..];
        const due = switch (store) {
            inline else => |o| o.lastOf(last, @intCast(own.total_size)),
        };
        if (own.came < due) {
            a.free(own.block);
            return null;
        }
        return .{
            .a = a,
            .block = own.block,
            .version = own.block[0..own.etag_len],
            .bytes = bytes,
            .start = own.total_size - bytes.len,
            .footer_len = own.footer - 8,
        };
    }

    /// All that came is of use again: the page index, small filters, and the last rows. An end that finds no room is
    /// not kept. Nor is one whose version may stand for other bytes too: that nothing changed would say nothing.
    fn remember(m: Memory, end: End) void {
        if (!isExact(end.version)) return m.cache.invalidate(m.io, m.scope, m.key);
        const footer = end.footer_len + 8;
        m.cache.put(m.io, m.scope, m.key, .{
            .etag = end.version,
            .total_size = end.len(),
            .bytes = end.bytes,
            .footer = footer,
            // All objects share the room, so of most only the footer lasts, and what is little before it. One that came
            // whole does so again with one request. However many there are, no footer goes for them.
            .lasting = if (end.start == 0) 0 else @max(footer, @min(end.bytes.len, Transport.little)),
        }) catch {};
    }

    /// Of an object that was opened. Null if there is nothing that outlives the query, or if the object's version may
    /// stand for other bytes too. No allocator is asked, so a query takes as much memory with a cache as without: a
    /// name that has no room in `names` is one that nothing is kept of.
    fn ofVersion(obj: Object, t: *const Transport, names: []u8) ?Memory {
        const cache = t.known orelse return null;
        if (obj.store == .disk or !isExact(obj.version)) return null;
        var own: std.heap.FixedBufferAllocator = .init(names);
        return of(cache, t.io, own.allocator(), obj.store) catch null;
    }

    /// Twice the longest name of an object, and its host.
    const most_names = 4 << 10;
};

pub const Object = struct {
    store: Store,
    version: []const u8,
    len: usize,
    /// What is kept of its end, if anything.
    kept: ?Endings.Kept = null,

    /// An object whose footer was read. It asks for nothing yet.
    pub fn open(t: *Transport, addr: Address, version: []const u8, len: usize, kept: ?Endings.Kept) !Object {
        return .{ .store = try .open(t, addr), .version = version, .len = len, .kept = kept };
    }

    pub const most_into = 32;

    /// Fill `into` with the bytes from `start` on. What the request itself needs beyond its usual size comes from `a`.
    pub fn fetch(obj: Object, a: A, start: usize, into: []u8) ![]const u8 {
        try obj.fetchMany(a, start, &.{into});
        return into;
    }

    /// Fill the slices in `into` one after another with the bytes from `start` on.
    pub fn fetchMany(obj: Object, a: A, start: usize, into: []const []u8) !void {
        var total: usize = 0;
        for (into) |buf| total +|= buf.len;
        if (total == 0 or into.len > most_into or start >= obj.len or total > obj.len - start) return error.BadRange;
        // What came with the footer needn't come again. Walk backwards so an eviction mid-walk leaves a single prefix.
        var trimmed: [most_into][]u8 = undefined;
        @memcpy(trimmed[0..into.len], into);
        var count = into.len;
        var due_len = total;
        if (obj.kept) |kept| {
            var pos = start + total;
            while (count > 0) {
                const buf = trimmed[count - 1];
                pos -= buf.len;
                const missing = kept.endings.copyEnd(kept.ending, pos, buf);
                due_len -= buf.len - missing;
                if (missing == 0) {
                    count -= 1;
                    continue;
                }
                trimmed[count - 1] = buf[0..missing];
                break;
            }
        }
        if (due_len == 0) return;
        // The headers may arrive with 16 KB of the body behind them or alone. A request that was sent must not fail for
        // want of that little memory: it would have to be sent again.
        var usual: [64 << 10]u8 = undefined;
        var request: std.heap.BufferFirstAllocator = .init(&usual, a);
        const range: Range = .{ .span = .{ .start = start, .len = due_len } };
        const part = switch (obj.store) {
            inline else => |o| try o.get(request.allocator(), range, obj.version, trimmed[0..count]),
        };
        if (part.total != obj.len) return error.SourceChanged;
        if (part.start != start or part.len != due_len) return error.BadResponse;
    }

    /// Keep `bytes`, which begin at `start`, for later queries: as long as the object has this version, and its footer
    /// is kept.
    pub fn keep(obj: Object, t: *const Transport, start: u64, bytes: []const u8) void {
        var names: [Memory.most_names]u8 = undefined;
        const m = Memory.ofVersion(obj, t, &names) orelse return;
        m.cache.keep(m.io, m.scope, m.key, obj.version, start, bytes);
    }

    /// How many bytes a query could `keep` now, none of its parts longer than `longest`.
    pub fn room(obj: Object, t: *const Transport, longest: u64) usize {
        var names: [Memory.most_names]u8 = undefined;
        const m = Memory.ofVersion(obj, t, &names) orelse return 0;
        return m.cache.room(m.io, m.scope, m.key, obj.version, longest);
    }

    /// Whether `recall` would find `len` bytes at `start`. Another query may take their room before it does.
    pub fn isKept(obj: Object, t: *const Transport, start: u64, len: usize) bool {
        var names: [Memory.most_names]u8 = undefined;
        const m = Memory.ofVersion(obj, t, &names) orelse return false;
        return m.cache.has(m.io, m.scope, m.key, obj.version, start, len);
    }

    /// Fill `into` with what a query kept from `start` on, of this version of the object. False if there is nothing.
    pub fn recall(obj: Object, t: *const Transport, start: u64, into: []u8) bool {
        var names: [Memory.most_names]u8 = undefined;
        const m = Memory.ofVersion(obj, t, &names) orelse return false;
        return m.cache.copy(m.io, m.scope, m.key, obj.version, start, into);
    }
};
