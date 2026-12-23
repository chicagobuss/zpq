//! In-process metadata cache for S3-like fetches.
//!
//! Holds a bounded LRU of `(bucket, key) → entry`, where each entry
//! captures enough information to reconstruct the sparse file_buf
//! that `engine.doFetchMeta` produces — total file size, the trailing
//! footer bytes, and the offset where they belong in the file. The
//! cache also carries the object's ETag so callers can issue
//! `If-None-Match` conditional GETs on hit.
//!
//! Lifetime model: the cache is owned by whoever runs many queries (the
//! warm Lambda container and libzpq's context, on the PersistentPool), and
//! entries live until evicted by LRU. Two limits hold: how many objects are
//! known, and how many bytes all that is kept of them may take.
//!
//! Concurrency: a single mutex guards the LRU. Cache hot path is one
//! lookup + one move-to-MRU per metadata fetch, which is negligible
//! next to network round trips.
//!
//! This module is sans-IO. It does not perform any HTTP calls or
//! validation — the caller is responsible for issuing the conditional
//! GET, deciding what to do with a 304 vs 200 response, and updating
//! the cache accordingly.

const std = @import("std");
const Io = std.Io;

pub const Stats = struct {
    hits: u64 = 0,
    misses: u64 = 0,
    revalidations: u64 = 0,
    invalidations: u64 = 0,
    inserts: u64 = 0,
    evictions: u64 = 0,
};

pub const Entry = struct {
    /// Owned: `<bucket>\0<key>`. The map's key is this same slice.
    name: []u8,
    /// Owned.
    etag: []u8,
    /// File size when the entry was captured. ETag is the source of
    /// truth for "is this still valid"; total_size is just rebuilt
    /// for the consumer's sparse buffer allocation.
    total_size: u64,
    /// Where `footer_bytes` sit in the source file: footer trailer
    /// (PAR1 + 4-byte length) lives at `[total_size - 8, total_size)`
    /// and the encoded thrift starts at `footer_offset`.
    footer_offset: u64,
    /// Owned. The contiguous bytes covering
    /// `[footer_offset, total_size)` — i.e. the thrift footer plus
    /// the trailing 4-byte length and PAR1 magic.
    footer_bytes: []u8,
    /// Owned. Byte ranges of this version of the object kept for reuse (whole Bloom filters), keyed by offset. The
    /// ETag that revalidates the footer vouches for them too.
    blobs: std.ArrayList(Blob) = .empty,
    /// LRU ordering — appended to the tail on insert/touch.
    lru_node: std.DoublyLinkedList.Node = .{},
};

pub const Blob = struct {
    offset: u64,
    bytes: []u8,
};

pub const MetaCache = struct {
    allocator: std.mem.Allocator,
    mutex: Io.Mutex = .init,
    entries: std.DoublyLinkedList = .{},
    /// Hot-path lookup, by the entries' names. Pointers stay stable
    /// across LRU moves because each entry is heap-allocated.
    by_key: std.StringHashMapUnmanaged(*Entry) = .empty,
    len: usize = 0,
    capacity: usize,
    stats: Stats = .{},
    /// Bytes that all entries may hold together, and hold: footers and blobs. No single piece gets more than a quarter.
    budget: usize = default_budget,
    held: usize = 0,

    pub const default_budget: usize = 64 << 20;

    pub fn init(self: *MetaCache, allocator: std.mem.Allocator, capacity: usize) void {
        self.* = .{
            .allocator = allocator,
            .mutex = .init,
            .entries = .{},
            .by_key = .empty,
            .len = 0,
            .capacity = capacity,
            .stats = .{},
        };
    }

    pub fn deinit(self: *MetaCache) void {
        while (self.entries.first) |n| self.remove(@alignCast(@fieldParentPtr("lru_node", n)));
        self.by_key.deinit(self.allocator);
    }

    fn remove(self: *MetaCache, e: *Entry) void {
        _ = self.by_key.remove(e.name);
        self.entries.remove(&e.lru_node);
        self.len -= 1;
        self.held -= e.footer_bytes.len;
        self.dropBlobs(e);
        self.allocator.free(e.name);
        self.allocator.free(e.etag);
        self.allocator.free(e.footer_bytes);
        self.allocator.destroy(e);
    }

    /// Build the lookup key in `out_buf`. An object whose name is too
    /// long for that is never kept.
    fn cacheKey(out_buf: []u8, bucket: []const u8, key: []const u8) ?[]const u8 {
        const need = bucket.len + 1 + key.len;
        if (need > out_buf.len) return null;
        @memcpy(out_buf[0..bucket.len], bucket);
        out_buf[bucket.len] = 0;
        @memcpy(out_buf[bucket.len + 1 ..][0..key.len], key);
        return out_buf[0..need];
    }

    /// What `get` copies out of an entry under the lock. Another reader of the same footer batch may `put` or
    /// `invalidate` as soon as the lock is released, freeing the entry. The caller owns both slices.
    pub const Hit = struct {
        etag: []u8,
        total_size: u64,
        footer_offset: u64,
        footer_bytes: []u8,

        pub fn deinit(self: Hit, gpa: std.mem.Allocator) void {
            gpa.free(self.etag);
            gpa.free(self.footer_bytes);
        }
    };

    /// Look up an entry and copy it into `gpa`, or null. On a hit, the entry moves to the MRU end.
    pub fn get(self: *MetaCache, io: Io, bucket: []const u8, key: []const u8, gpa: std.mem.Allocator) error{OutOfMemory}!?Hit {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const entry = self.find(bucket, key) orelse return null;
        const etag = try gpa.dupe(u8, entry.etag);
        errdefer gpa.free(etag);
        const footer_bytes = try gpa.dupe(u8, entry.footer_bytes);
        self.touch(entry);
        return .{
            .etag = etag,
            .total_size = entry.total_size,
            .footer_offset = entry.footer_offset,
            .footer_bytes = footer_bytes,
        };
    }

    /// The same in one block: the ETag, and behind it the bytes up to the object's end. The caller owns the block.
    pub const Copy = struct { block: []u8, etag_len: usize, total_size: u64 };

    /// `gpa` is only asked while the cache is not locked. Where it draws on a budget it may have to wait for others to
    /// give something back, and those may be waiting for this cache.
    pub fn copy(self: *MetaCache, io: Io, bucket: []const u8, key: []const u8, gpa: std.mem.Allocator) error{OutOfMemory}!?Copy {
        var block: []u8 = &.{};
        while (true) {
            const size = size: {
                self.mutex.lockUncancelable(io);
                defer self.mutex.unlock(io);
                const entry = self.find(bucket, key) orelse break;
                const size = entry.etag.len + entry.footer_bytes.len;
                // The entry can be another one than when its size was looked up, but this one fits.
                if (block.len != size) break :size size;
                @memcpy(block[0..entry.etag.len], entry.etag);
                @memcpy(block[entry.etag.len..], entry.footer_bytes);
                self.touch(entry);
                return .{ .block = block, .etag_len = entry.etag.len, .total_size = entry.total_size };
            };
            gpa.free(block);
            block = &.{};
            block = try gpa.alloc(u8, size);
        }
        gpa.free(block);
        return null;
    }

    fn find(self: *MetaCache, bucket: []const u8, key: []const u8) ?*Entry {
        var key_buf: [4096]u8 = undefined;
        if (cacheKey(&key_buf, bucket, key)) |name| if (self.by_key.get(name)) |entry| return entry;
        self.stats.misses += 1;
        return null;
    }

    /// It was used just now, so it goes last.
    fn touch(self: *MetaCache, entry: *Entry) void {
        self.entries.remove(&entry.lru_node);
        self.entries.append(&entry.lru_node);
        self.stats.hits += 1;
    }

    /// Record a successful 304 revalidation; only the statistics change.
    pub fn noteRevalidated(self: *MetaCache, io: Io) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        self.stats.revalidations += 1;
    }

    /// Insert (or replace) an entry. The slices passed in are duped;
    /// the cache owns the resulting allocations.
    ///
    /// Past either limit the least recently used entries go. More than a
    /// quarter of the budget is not kept for a single object.
    pub fn put(
        self: *MetaCache,
        io: Io,
        bucket: []const u8,
        key: []const u8,
        etag: []const u8,
        total_size: u64,
        footer_offset: u64,
        footer_bytes: []const u8,
    ) !void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);

        var key_buf: [4096]u8 = undefined;
        const looked_up = cacheKey(&key_buf, bucket, key) orelse return;
        // What was known of the object is out of date, whether or not the new version is kept.
        if (self.by_key.get(looked_up)) |old| {
            self.remove(old);
            self.stats.invalidations += 1;
        }
        if (footer_bytes.len > self.budget / 4) return;

        const name = try self.allocator.dupe(u8, looked_up);
        errdefer self.allocator.free(name);
        const etag_owned = try self.allocator.dupe(u8, etag);
        errdefer self.allocator.free(etag_owned);
        const footer_owned = try self.allocator.dupe(u8, footer_bytes);
        errdefer self.allocator.free(footer_owned);
        try self.by_key.ensureUnusedCapacity(self.allocator, 1);
        const entry = try self.allocator.create(Entry);

        // Nothing fails from here on.
        entry.* = .{
            .name = name,
            .etag = etag_owned,
            .total_size = total_size,
            .footer_offset = footer_offset,
            .footer_bytes = footer_owned,
        };
        self.by_key.putAssumeCapacity(name, entry);
        self.entries.append(&entry.lru_node);
        self.len += 1;
        self.held += footer_owned.len;
        self.stats.inserts += 1;
        while (self.len > self.capacity or self.held > self.budget) {
            self.remove(@alignCast(@fieldParentPtr("lru_node", self.entries.first.?)));
            self.stats.evictions += 1;
        }
    }

    /// Drop a known-stale entry. Called when a conditional GET
    /// returned 200 (object replaced) — caller will repopulate via
    /// `put` afterwards.
    pub fn invalidate(self: *MetaCache, io: Io, bucket: []const u8, key: []const u8) void {
        var key_buf: [4096]u8 = undefined;
        const ck = cacheKey(&key_buf, bucket, key) orelse return;

        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);

        if (self.by_key.get(ck)) |e| {
            self.remove(e);
            self.stats.invalidations += 1;
        }
    }

    fn dropBlobs(self: *MetaCache, e: *Entry) void {
        for (e.blobs.items) |b| {
            self.held -= b.bytes.len;
            self.allocator.free(b.bytes);
        }
        e.blobs.deinit(self.allocator);
        e.blobs = .empty;
    }

    fn entryFor(self: *MetaCache, bucket: []const u8, key: []const u8, etag: []const u8) ?*Entry {
        var key_buf: [4096]u8 = undefined;
        const ck = cacheKey(&key_buf, bucket, key) orelse return null;
        const e = self.by_key.get(ck) orelse return null;
        return if (std.mem.eql(u8, e.etag, etag)) e else null;
    }

    /// A copy, in `out`, of the `len` bytes at `offset` kept for this version (`etag`) of the object, or null.
    pub fn getBlob(
        self: *MetaCache,
        io: Io,
        bucket: []const u8,
        key: []const u8,
        etag: []const u8,
        offset: u64,
        len: usize,
        out: std.mem.Allocator,
    ) ?[]u8 {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const e = self.entryFor(bucket, key, etag) orelse return null;
        for (e.blobs.items) |b| {
            if (b.offset == offset and b.bytes.len == len) return out.dupe(u8, b.bytes) catch null;
        }
        return null;
    }

    /// Copy a cached blob into `dest` while the cache lock is held. A borrowed pointer would dangle: a later insert
    /// drops the least recently used blobs. The caller owns `dest` and frees it with the wave that charged it.
    pub fn copyBlob(
        self: *MetaCache,
        io: Io,
        bucket: []const u8,
        key: []const u8,
        etag: []const u8,
        offset: u64,
        dest: []u8,
    ) bool {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const e = self.entryFor(bucket, key, etag) orelse return false;
        for (e.blobs.items) |b| {
            if (b.offset == offset and b.bytes.len == dest.len) {
                @memcpy(dest, b.bytes);
                return true;
            }
        }
        return false;
    }

    /// Whether `copyBlob` would find this range. The check and the copy are separate: an insert between them can
    /// drop the blob, and the copy then misses.
    pub fn hasBlob(
        self: *MetaCache,
        io: Io,
        bucket: []const u8,
        key: []const u8,
        etag: []const u8,
        offset: u64,
        len: usize,
    ) bool {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const e = self.entryFor(bucket, key, etag) orelse return false;
        for (e.blobs.items) |b| {
            if (b.offset == offset and b.bytes.len == len) return true;
        }
        return false;
    }

    /// Keep `bytes`, read at `offset` from this version (`etag`) of an object whose footer is cached, for later
    /// queries. Best effort: past the budget, blobs of the least recently used objects go first, never a footer, and a
    /// blob that would need more than a quarter of the budget is not kept.
    pub fn putBlob(
        self: *MetaCache,
        io: Io,
        bucket: []const u8,
        key: []const u8,
        etag: []const u8,
        offset: u64,
        bytes: []const u8,
    ) void {
        if (bytes.len > self.budget / 4) return;
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const e = self.entryFor(bucket, key, etag) orelse return;
        for (e.blobs.items) |b| if (b.offset == offset) return;
        var node = self.entries.first;
        while (self.held + bytes.len > self.budget) {
            const n = node orelse return;
            node = n.next;
            const victim: *Entry = @alignCast(@fieldParentPtr("lru_node", n));
            if (victim != e) self.dropBlobs(victim);
        }
        const owned = self.allocator.dupe(u8, bytes) catch return;
        e.blobs.append(self.allocator, .{ .offset = offset, .bytes = owned }) catch {
            self.allocator.free(owned);
            return;
        };
        self.held += owned.len;
    }

    pub fn snapshotStats(self: *MetaCache) Stats {
        // No lock — Stats is POD and slightly stale reads are fine
        // for telemetry. Atomics aren't used elsewhere in pool.zig
        // either; same shape on purpose.
        return self.stats;
    }
};

// ============================================================
// Tests
// ============================================================

const testing = std.testing;

fn cached(cache: *MetaCache, io: Io, bucket: []const u8, key: []const u8) !bool {
    const hit = try cache.get(io, bucket, key, testing.allocator) orelse return false;
    hit.deinit(testing.allocator);
    return true;
}

test "MetaCache miss/insert/hit cycle" {
    var cache: MetaCache = undefined;
    cache.init(testing.allocator, 4);
    defer cache.deinit();

    const io = Io.Threaded.global_single_threaded.io();

    try testing.expect(!try cached(&cache, io, "b1", "k1"));
    try testing.expectEqual(@as(u64, 1), cache.snapshotStats().misses);

    const footer = "FOOTER_BYTES_FOR_TEST";
    try cache.put(io, "b1", "k1", "etag-v1", 1024, 1003, footer);
    try testing.expectEqual(@as(u64, 1), cache.snapshotStats().inserts);

    const e = try cache.get(io, "b1", "k1", testing.allocator) orelse return error.TestUnexpectedNull;
    defer e.deinit(testing.allocator);
    try testing.expectEqualStrings("etag-v1", e.etag);
    try testing.expectEqual(@as(u64, 1024), e.total_size);
    try testing.expectEqual(@as(u64, 1003), e.footer_offset);
    try testing.expectEqualStrings(footer, e.footer_bytes);
    try testing.expectEqual(@as(u64, 1), cache.snapshotStats().hits);
}

test "MetaCache LRU eviction at capacity" {
    var cache: MetaCache = undefined;
    cache.init(testing.allocator, 2);
    defer cache.deinit();

    const io = Io.Threaded.global_single_threaded.io();

    try cache.put(io, "b", "k1", "e1", 100, 90, "f1");
    try cache.put(io, "b", "k2", "e2", 200, 190, "f2");
    try cache.put(io, "b", "k3", "e3", 300, 290, "f3"); // evicts k1

    try testing.expect(!try cached(&cache, io, "b", "k1")); // evicted
    try testing.expect(try cached(&cache, io, "b", "k2"));
    try testing.expect(try cached(&cache, io, "b", "k3"));
    try testing.expectEqual(@as(u64, 1), cache.snapshotStats().evictions);
}

test "MetaCache invalidate drops entry" {
    var cache: MetaCache = undefined;
    cache.init(testing.allocator, 4);
    defer cache.deinit();

    const io = Io.Threaded.global_single_threaded.io();

    try cache.put(io, "b", "k", "e", 100, 90, "f");
    try testing.expect(try cached(&cache, io, "b", "k"));
    cache.invalidate(io, "b", "k");
    try testing.expect(!try cached(&cache, io, "b", "k"));
}

test "MetaCache blobs: kept per version, dropped with their entry, bounded by the budget" {
    var cache: MetaCache = undefined;
    cache.init(testing.allocator, 4);
    defer cache.deinit();
    cache.budget = 66; // with room for the two footers
    const io = Io.Threaded.global_single_threaded.io();

    // No footer cached, nothing kept.
    cache.putBlob(io, "b", "k", "e1", 10, "0123456789");
    try testing.expect(cache.getBlob(io, "b", "k", "e1", 10, 10, testing.allocator) == null);

    try cache.put(io, "b", "k", "e1", 100, 90, "f");
    cache.putBlob(io, "b", "k", "e1", 10, "0123456789");
    const got = cache.getBlob(io, "b", "k", "e1", 10, 10, testing.allocator) orelse return error.TestUnexpectedNull;
    defer testing.allocator.free(got);
    try testing.expectEqualStrings("0123456789", got);
    // Another version of the object, another offset or length: no hit.
    try testing.expect(cache.getBlob(io, "b", "k", "e2", 10, 10, testing.allocator) == null);
    try testing.expect(cache.getBlob(io, "b", "k", "e1", 11, 10, testing.allocator) == null);
    try testing.expect(cache.getBlob(io, "b", "k", "e1", 10, 9, testing.allocator) == null);
    // Too big for a quarter of the budget.
    cache.putBlob(io, "b", "k", "e1", 50, &@as([17]u8, @splat(0)));
    try testing.expectEqual(@as(usize, 11), cache.held);

    // Past the budget, the least recently used object's blobs go first.
    try cache.put(io, "b", "k2", "x", 100, 90, "f");
    cache.putBlob(io, "b", "k2", "x", 0, &@as([16]u8, @splat(1)));
    cache.putBlob(io, "b", "k2", "x", 16, &@as([16]u8, @splat(1)));
    cache.putBlob(io, "b", "k2", "x", 32, &@as([16]u8, @splat(1)));
    cache.putBlob(io, "b", "k2", "x", 48, &@as([16]u8, @splat(1)));
    try testing.expectEqual(@as(usize, 66), cache.held);
    try testing.expect(cache.getBlob(io, "b", "k", "e1", 10, 10, testing.allocator) == null);

    // Replacing an entry frees its blobs.
    try cache.put(io, "b", "k2", "y", 100, 90, "f");
    try testing.expectEqual(@as(usize, 2), cache.held);
}

test "MetaCache footers: the budget holds for them too, and a store without memory stays as it was" {
    var cache: MetaCache = undefined;
    cache.init(testing.allocator, 8);
    defer cache.deinit();
    cache.budget = 40;
    const io = Io.Threaded.global_single_threaded.io();
    const ten: [10]u8 = @splat(7);

    for ([_][]const u8{ "k1", "k2", "k3", "k4" }) |key| try cache.put(io, "b", key, "\"e\"", 100, 90, &ten);
    try testing.expectEqual(@as(usize, 40), cache.held);
    try testing.expect(try cached(&cache, io, "b", "k1")); // now the second is the one nobody asked for longest
    try cache.put(io, "b", "k5", "\"e\"", 100, 90, &ten);
    try testing.expect(!try cached(&cache, io, "b", "k2"));
    try testing.expect(try cached(&cache, io, "b", "k1"));

    // Too large for one object: the version before it goes all the same.
    try cache.put(io, "b", "k1", "\"f\"", 100, 89, &(ten ++ ten));
    try testing.expect(!try cached(&cache, io, "b", "k1"));
    try testing.expectEqual(@as(usize, 30), cache.held);

    const whole = (try cache.copy(io, "b", "k5", testing.allocator)).?;
    defer testing.allocator.free(whole.block);
    try testing.expectEqualStrings("\"e\"", whole.block[0..whole.etag_len]);
    try testing.expectEqualSlices(u8, &ten, whole.block[whole.etag_len..]);
    try testing.expectEqual(@as(u64, 100), whole.total_size);

    var name: [2]u8 = "x0".*;
    for (0..8) |n| {
        var few: std.testing.FailingAllocator = .init(testing.allocator, .{ .fail_index = n });
        cache.allocator = few.allocator();
        defer cache.allocator = testing.allocator;
        name[1] = '0' + @as(u8, @intCast(n));
        const before = cache.len;
        if (cache.put(io, "b", &name, "\"e\"", 100, 99, "f")) |_| {
            try testing.expect(try cached(&cache, io, "b", &name));
            break;
        } else |err| {
            try testing.expectEqual(error.OutOfMemory, err);
            try testing.expectEqual(before, cache.len);
            try testing.expect(!try cached(&cache, io, "b", &name));
        }
    } else return error.TestNeverSucceeded;
}

test "regression: a hit outlives its entry's replacement and invalidation" {
    // Footer readers of one batch share the cache: one's `put` or `invalidate` frees an entry another just got.
    var cache: MetaCache = undefined;
    cache.init(testing.allocator, 4);
    defer cache.deinit();
    const io = Io.Threaded.global_single_threaded.io();
    try cache.put(io, "b", "k", "etag-v1", 100, 90, "footer-v1");
    const e = try cache.get(io, "b", "k", testing.allocator) orelse return error.TestUnexpectedNull;
    defer e.deinit(testing.allocator);
    try cache.put(io, "b", "k", "etag-v2", 100, 90, "footer-v2");
    cache.invalidate(io, "b", "k");
    try testing.expectEqualStrings("etag-v1", e.etag);
    try testing.expectEqualStrings("footer-v1", e.footer_bytes);
}

test "MetaCache copy: nobody is asked for memory while the cache is locked" {
    // Uses the cache itself whenever it is asked, as others would that it has to wait for.
    const Budget = struct {
        cache: *MetaCache,
        asked: usize = 0,
        locked: usize = 0,
        /// What happens to the entry while the first block is made.
        meanwhile: enum { nothing, other_size, same_size, gone } = .nothing,

        fn look(b: *@This()) void {
            b.asked += 1;
            if (!b.cache.mutex.tryLock()) {
                b.locked += 1;
                return;
            }
            b.cache.mutex.unlock(testing.io);
        }
        fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
            const b: *@This() = @ptrCast(@alignCast(ctx));
            b.look();
            const now = b.meanwhile;
            b.meanwhile = .nothing;
            if (b.locked == 0) switch (now) {
                .nothing => {},
                .other_size => b.cache.put(testing.io, "b", "k", "longer", 200, 90, &@as([110]u8, @splat('B'))) catch return null,
                .same_size => b.cache.put(testing.io, "b", "k", "e23", 300, 201, &@as([99]u8, @splat('C'))) catch return null,
                .gone => b.cache.invalidate(testing.io, "b", "k"),
            };
            return testing.allocator.rawAlloc(len, alignment, ra);
        }
        fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
            const b: *@This() = @ptrCast(@alignCast(ctx));
            b.look();
            testing.allocator.rawFree(memory, alignment, ra);
        }
        fn allocator(b: *@This()) std.mem.Allocator {
            return .{ .ptr = b, .vtable = &.{
                .alloc = alloc,
                .free = free,
                .resize = std.mem.Allocator.noResize,
                .remap = std.mem.Allocator.noRemap,
            } };
        }
    };
    const Want = struct { @FieldType(Budget, "meanwhile"), ?struct { []const u8, u64, u8 } };
    for ([_]Want{
        .{ .nothing, .{ "e1", 1000, 'A' } },
        .{ .other_size, .{ "longer", 200, 'B' } },
        .{ .same_size, .{ "e23", 300, 'C' } },
        .{ .gone, null },
    }) |want| {
        errdefer std.debug.print("{t}\n", .{want[0]});
        var cache: MetaCache = undefined;
        cache.init(testing.allocator, 4);
        defer cache.deinit();
        try cache.put(testing.io, "b", "k", "e1", 1000, 900, &@as([100]u8, @splat('A')));
        var budget: Budget = .{ .cache = &cache, .meanwhile = want[0] };
        const got = try cache.copy(testing.io, "b", "k", budget.allocator());
        defer if (got) |one| budget.allocator().free(one.block);
        try testing.expect(budget.asked > 0);
        try testing.expectEqual(0, budget.locked);
        const expected = want[1] orelse {
            try testing.expectEqual(null, got);
            continue;
        };
        try testing.expectEqualStrings(expected[0], got.?.block[0..got.?.etag_len]);
        try testing.expectEqual(expected[1], got.?.total_size);
        for (got.?.block[got.?.etag_len..]) |byte| try testing.expectEqual(expected[2], byte);
    }
}
