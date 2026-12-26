//! What a process that runs many queries keeps of the remote objects that they read: the objects' ends, with footer
//! and page index, and whole Bloom filters. The warm Lambda container and libzpq's context own one each.
//!
//! All of it belongs to one version of an object, by its ETag. Nothing here talks to a store: whoever uses what is kept
//! asks the store first whether the object is still that version, and puts the new one here if it isn't.
//!
//! One limit holds for the bytes of all of it, names included, and none for how many objects that is. When there is no
//! room, what is worth least goes first (`Worth`), and of that what nobody asked for longest.
//!
//! One lock guards all of it. A query looks something up once per file and filter, which is nothing beside a request.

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

/// The end of an object, from anywhere before its footer on.
pub const End = struct {
    etag: []const u8,
    total_size: u64,
    bytes: []const u8,
    /// So many of the last bytes are the footer, with its trailer. A reader needs all of them.
    footer: usize,
    /// So many of the last bytes are `Worth.lasting`, and the others are spare. With none, the object came whole.
    lasting: usize,
};

/// What goes before what.
pub const Worth = enum {
    /// Objects that came whole. One request brings one of them again, and there can be any number, so they take no room
    /// from the others.
    whole,
    /// What else is kept beside a footer: Bloom filters, the page index and rows. Without it a query reads more.
    spare,
    /// Footers, and what little is before them. Every query needs them.
    lasting,
};

/// What is kept of one object. It owns all of its bytes.
pub const Entry = struct {
    /// `<bucket>\0<key>`. The map's key is this same slice.
    name: []u8,
    etag: []u8,
    total_size: u64,
    /// See `End.footer`.
    footer: usize,
    /// How long the end was when it was put here. Less can be left of it.
    came: usize,
    /// The object's last bytes, and those right before them. See `End.lasting`.
    lasting: []u8,
    before: []u8 = &.{},
    /// Other parts of the object, by where they begin: whole Bloom filters. They are spare too.
    parts: std.AutoHashMapUnmanaged(u64, []u8) = .empty,
    parts_bytes: usize = 0,
    node: std.DoublyLinkedList.Node = .{},
    /// While something of it is spare.
    spare_node: std.DoublyLinkedList.Node = .{},

    fn of(node: *std.DoublyLinkedList.Node) *Entry {
        return @alignCast(@fieldParentPtr("node", node));
    }

    fn isWhole(e: *const Entry) bool {
        return e.lasting.len == 0;
    }

    fn hasSpare(e: *const Entry) bool {
        return !e.isWhole() and (e.before.len > 0 or e.parts.count() > 0);
    }

    /// Spare bytes held by this entry (`before` and `parts`).
    fn spareBytes(e: *const Entry) usize {
        return if (e.isWhole()) 0 else e.before.len + e.parts_bytes;
    }

    /// What it takes beside its spare bytes.
    fn least(e: *const Entry) usize {
        return @sizeOf(Entry) + e.name.len + e.etag.len + e.lasting.len + if (e.isWhole()) e.before.len else 0;
    }

    /// How long the end is that is kept.
    fn len(e: *const Entry) usize {
        return e.before.len + e.lasting.len;
    }

    /// The object's `n` bytes from `offset` on, in two pieces, if they are kept.
    fn at(e: *const Entry, offset: u64, n: usize) ?[2][]const u8 {
        const start = e.total_size - e.len();
        if (offset < start) {
            const part = e.parts.get(offset) orelse return null;
            return if (part.len == n) .{ part, "" } else null;
        }
        if (offset - start > e.len() or n > e.len() - (offset - start)) return null;
        const from: usize = @intCast(offset - start);
        if (from >= e.before.len) return .{ e.lasting[from - e.before.len ..][0..n], "" };
        const first = @min(n, e.before.len - from);
        return .{ e.before[from..][0..first], e.lasting[0 .. n - first] };
    }
};

fn join(pieces: [2][]const u8, into: []u8) void {
    @memcpy(into[0..pieces[0].len], pieces[0]);
    @memcpy(into[pieces[0].len..], pieces[1]);
}

pub const MetaCache = struct {
    allocator: std.mem.Allocator,
    mutex: Io.Mutex = .init,
    /// By the entries' names. An entry stays where it is until it goes.
    by_key: std.StringHashMapUnmanaged(*Entry) = .empty,
    /// The objects that came whole, the others, and those of the others of which something is spare. In each list the
    /// one that nobody asked for longest comes first.
    whole: std.DoublyLinkedList = .{},
    large: std.DoublyLinkedList = .{},
    spare: std.DoublyLinkedList = .{},
    /// The bytes that may be kept, and those that are. Nothing gets more than a quarter at a time.
    budget: usize,
    held: std.EnumArray(Worth, usize) = .initFill(0),
    stats: Stats = .{},

    pub const default_budget: usize = 64 << 20;

    pub fn init(allocator: std.mem.Allocator, budget: usize) MetaCache {
        return .{ .allocator = allocator, .budget = budget };
    }

    pub fn deinit(self: *MetaCache) void {
        while (self.whole.first orelse self.large.first) |node| self.remove(.of(node));
        self.by_key.deinit(self.allocator);
    }

    /// All bytes that are kept.
    pub fn size(self: *const MetaCache) usize {
        var n: usize = 0;
        for (self.held.values) |bytes| n += bytes;
        return n;
    }

    fn listOf(self: *MetaCache, e: *const Entry) *std.DoublyLinkedList {
        return if (e.isWhole()) &self.whole else &self.large;
    }

    fn remove(self: *MetaCache, e: *Entry) void {
        if (e.hasSpare()) self.dropSpare(e);
        _ = self.by_key.remove(e.name);
        self.listOf(e).remove(&e.node);
        self.held.getPtr(if (e.isWhole()) .whole else .lasting).* -= e.least();
        for ([_][]u8{ e.name, e.etag, e.lasting, e.before }) |bytes| self.allocator.free(bytes);
        self.allocator.destroy(e);
    }

    fn dropSpare(self: *MetaCache, e: *Entry) void {
        self.spare.remove(&e.spare_node);
        var n = e.before.len;
        self.allocator.free(e.before);
        e.before = &.{};
        var parts = e.parts.valueIterator();
        while (parts.next()) |bytes| {
            n += bytes.len;
            self.allocator.free(bytes.*);
        }
        e.parts.deinit(self.allocator);
        e.parts = .empty;
        e.parts_bytes = 0;
        self.held.getPtr(.spare).* -= n;
    }

    /// Whether there is room for `bytes` more now. Nothing that is worth more goes for them, and nothing of `mine`.
    fn makeRoom(self: *MetaCache, bytes: usize, worth: Worth, mine: ?*Entry) bool {
        var staying: usize = bytes;
        for (std.enums.values(Worth)) |one| {
            if (@backingInt(one) > @backingInt(worth)) staying +|= self.held.get(one);
        }
        if (worth == .spare) if (mine) |e| {
            staying +|= e.spareBytes();
        };
        if (bytes > self.budget / 4 or staying > self.budget) return false;
        while (self.size() + bytes > self.budget) {
            if (self.whole.first) |node| {
                self.evict(.of(node));
                continue;
            }
            const first = self.spare.first;
            const next = if (mine != null and first == &mine.?.spare_node) first.?.next else first;
            if (next) |node| {
                self.dropSpare(@alignCast(@fieldParentPtr("spare_node", node)));
                continue;
            }
            if (worth != .lasting) return false;
            self.evict(.of(self.large.first orelse return false));
        }
        return true;
    }

    fn evict(self: *MetaCache, e: *Entry) void {
        self.remove(e);
        self.stats.evictions += 1;
    }

    /// It was used just now, so it goes last.
    fn touch(self: *MetaCache, e: *Entry) void {
        const list = self.listOf(e);
        list.remove(&e.node);
        list.append(&e.node);
        if (!e.hasSpare()) return;
        self.spare.remove(&e.spare_node);
        self.spare.append(&e.spare_node);
    }

    /// The name that an object has here. One that is too long is never kept.
    fn nameOf(buffer: *[4096]u8, bucket: []const u8, key: []const u8) ?[]const u8 {
        return std.fmt.bufPrint(buffer, "{s}\x00{s}", .{ bucket, key }) catch null;
    }

    /// An object's last bytes, and before them its ETag, in one block that the caller owns.
    pub const Copy = struct { block: []u8, etag_len: usize, total_size: u64, footer: usize, came: usize };

    /// The object's last bytes, not more than `most` of them if the footer isn't longer.
    ///
    /// `gpa` is only asked while the cache is not locked. Where it draws on a budget it may have to wait for others to
    /// give something back, and those may be waiting for this cache.
    pub fn copyEnd(
        self: *MetaCache,
        io: Io,
        bucket: []const u8,
        key: []const u8,
        most: usize,
        gpa: std.mem.Allocator,
    ) error{OutOfMemory}!?Copy {
        var block: []u8 = &.{};
        while (true) {
            const long = long: {
                self.mutex.lockUncancelable(io);
                defer self.mutex.unlock(io);
                var name: [4096]u8 = undefined;
                const e = self.by_key.get(nameOf(&name, bucket, key) orelse "") orelse {
                    self.stats.misses += 1;
                    break;
                };
                const n = @min(e.len(), @max(most, e.footer));
                // The entry can be another one than when its size was looked up, but this one fits.
                if (block.len != e.etag.len + n) break :long e.etag.len + n;
                @memcpy(block[0..e.etag.len], e.etag);
                join(e.at(e.total_size - n, n).?, block[e.etag.len..]);
                self.touch(e);
                self.stats.hits += 1;
                return .{
                    .block = block,
                    .etag_len = e.etag.len,
                    .total_size = e.total_size,
                    .footer = e.footer,
                    .came = e.came,
                };
            };
            gpa.free(block);
            block = &.{};
            block = try gpa.alloc(u8, long);
        }
        gpa.free(block);
        return null;
    }

    /// The store said that an object hasn't changed. This is only counted.
    pub fn noteRevalidated(self: *MetaCache, io: Io) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        self.stats.revalidations += 1;
    }

    /// Keep a copy of an object's end, as much as there is room for. Of any other version nothing stays.
    pub fn put(self: *MetaCache, io: Io, bucket: []const u8, key: []const u8, end: End) !void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        var buffer: [4096]u8 = undefined;
        const name = nameOf(&buffer, bucket, key) orelse return;
        if (self.by_key.get(name)) |old| {
            // Of several queries that asked at the same time, the first one put it here, and more may be with it now.
            if (std.mem.eql(u8, old.etag, end.etag) and old.len() >= end.bytes.len) return self.touch(old);
            self.remove(old);
            self.stats.invalidations += 1;
        }
        const whole = end.lasting == 0;
        const before = end.bytes[0 .. end.bytes.len - end.lasting];
        const lasting = end.bytes[before.len..];
        const least = @sizeOf(Entry) + name.len + end.etag.len + if (whole) before.len else lasting.len;
        if (!self.makeRoom(least, if (whole) .whole else .lasting, null)) return;

        const e = try self.allocator.create(Entry);
        errdefer self.allocator.destroy(e);
        const own_name = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(own_name);
        const etag = try self.allocator.dupe(u8, end.etag);
        errdefer self.allocator.free(etag);
        const own = try self.allocator.dupe(u8, if (whole) before else lasting);
        errdefer self.allocator.free(own);
        try self.by_key.putNoClobber(self.allocator, own_name, e);
        // Nothing fails from here on.
        e.* = .{
            .name = own_name,
            .etag = etag,
            .total_size = end.total_size,
            .footer = end.footer,
            .came = end.bytes.len,
            .lasting = &.{},
        };
        if (whole) e.before = own else e.lasting = own;
        self.listOf(e).append(&e.node);
        self.held.getPtr(if (whole) .whole else .lasting).* += least;
        self.stats.inserts += 1;
        if (whole or before.len == 0 or !self.makeRoom(before.len, .spare, e)) return;
        e.before = self.allocator.dupe(u8, before) catch return;
        self.held.getPtr(.spare).* += before.len;
        self.spare.append(&e.spare_node);
    }

    /// The object is known to have changed, and nothing is to be kept of what it is now.
    pub fn invalidate(self: *MetaCache, io: Io, bucket: []const u8, key: []const u8) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        var name: [4096]u8 = undefined;
        const e = self.by_key.get(nameOf(&name, bucket, key) orelse return) orelse return;
        self.remove(e);
        self.stats.invalidations += 1;
    }

    fn version(self: *MetaCache, bucket: []const u8, key: []const u8, etag: []const u8) ?*Entry {
        var name: [4096]u8 = undefined;
        const e = self.by_key.get(nameOf(&name, bucket, key) orelse return null) orelse return null;
        return if (std.mem.eql(u8, e.etag, etag)) e else null;
    }

    /// Whether `copy` would find `len` bytes at `offset`. Another query may take their room before it does.
    pub fn has(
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
        const e = self.version(bucket, key, etag) orelse return false;
        return e.at(offset, len) != null;
    }

    /// Fill `into` with the bytes from `offset` on of this version of the object. False if they aren't kept. They are
    /// copied while the cache is locked, since the next query may take their room.
    pub fn copy(
        self: *MetaCache,
        io: Io,
        bucket: []const u8,
        key: []const u8,
        etag: []const u8,
        offset: u64,
        into: []u8,
    ) bool {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const e = self.version(bucket, key, etag) orelse return false;
        join(e.at(offset, into.len) orelse return false, into);
        return true;
    }

    /// How many bytes `keep` would find room for, one part after another and none longer than `longest`, if nobody else
    /// needed any.
    pub fn room(
        self: *MetaCache,
        io: Io,
        bucket: []const u8,
        key: []const u8,
        etag: []const u8,
        longest: u64,
    ) usize {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (longest > self.budget / 4 or self.version(bucket, key, etag) == null) return 0;
        return self.budget -| self.held.get(.lasting);
    }

    /// Keep a copy of `bytes`, which stand at `offset` in this version of the object, for as long as the object is
    /// known and nobody needs the room. Does nothing if there is none, or if the object isn't known.
    pub fn keep(
        self: *MetaCache,
        io: Io,
        bucket: []const u8,
        key: []const u8,
        etag: []const u8,
        offset: u64,
        bytes: []const u8,
    ) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const e = self.version(bucket, key, etag) orelse return;
        if (e.parts.contains(offset) or e.at(offset, bytes.len) != null) return;
        if (e.isWhole() or !self.makeRoom(bytes.len, .spare, e)) return;
        const own = self.allocator.dupe(u8, bytes) catch return;
        const listed = e.hasSpare();
        e.parts.put(self.allocator, offset, own) catch return self.allocator.free(own);
        e.parts_bytes += own.len;
        self.held.getPtr(.spare).* += own.len;
        if (!listed) self.spare.append(&e.spare_node);
    }

    /// Not locked: the numbers are only shown, and may be a moment old.
    pub fn snapshotStats(self: *MetaCache) Stats {
        return self.stats;
    }
};

const testing = std.testing;
const tio = testing.io;

/// The end of an object of 1000 bytes that says of every byte where it stands. Its footer has ten.
fn endOf(etag: []const u8, comptime n: usize, lasting: usize) End {
    const bytes = comptime bytes: {
        @setEvalBranchQuota(4000);
        var bytes: [n]u8 = undefined;
        for (&bytes, 1000 - n..) |*b, at| b.* = at % 251;
        break :bytes bytes;
    };
    return .{ .etag = etag, .total_size = 1000, .bytes = &bytes, .footer = 10, .lasting = lasting };
}

/// How many of the object's last bytes are kept, all of them the right ones. Null if it isn't known.
fn endKept(cache: *MetaCache, key: []const u8, most: usize) !?usize {
    const got = try cache.copyEnd(tio, "b", key, most, testing.allocator) orelse return null;
    defer testing.allocator.free(got.block);
    const bytes = got.block[got.etag_len..];
    try testing.expectEqual(1000, got.total_size);
    try testing.expectEqual(10, got.footer);
    for (bytes, 1000 - bytes.len..) |b, at| try testing.expectEqual(@as(u8, @intCast(at % 251)), b);
    return bytes.len;
}

test "MetaCache: an object's end is kept for one version, and handed out as far as it's asked for" {
    var cache: MetaCache = .init(testing.allocator, 64 << 10);
    defer cache.deinit();
    try testing.expectEqual(null, try endKept(&cache, "k", 1000));
    try cache.put(tio, "b", "k", endOf("one", 100, 30));
    // The whole footer always, and the rest from its end on: spare bytes come before those that last.
    for ([_][2]usize{ .{ 0, 10 }, .{ 25, 25 }, .{ 30, 30 }, .{ 31, 31 }, .{ 1000, 100 } }) |case|
        try testing.expectEqual(case[1], try endKept(&cache, "k", case[0]));
    try testing.expectEqual(null, try endKept(&cache, "K", 1000));
    try testing.expectEqualDeep(Stats{ .hits = 5, .misses = 2, .inserts = 1 }, cache.snapshotStats());

    // Any part of it, of this version alone.
    var got: [100]u8 = undefined;
    for ([_]struct { []const u8, u64, usize, bool }{
        .{ "one", 900, 100, true }, .{ "one", 900, 70, true },  .{ "one", 920, 60, true },
        .{ "one", 970, 30, true },  .{ "one", 985, 15, true },  .{ "one", 1000, 0, true },
        .{ "one", 899, 10, false }, .{ "one", 990, 11, false }, .{ "one", 1001, 0, false },
        .{ "two", 900, 10, false },
    }) |case| {
        errdefer std.debug.print("{s} {d} {d}\n", .{ case[0], case[1], case[2] });
        try testing.expectEqual(case[3], cache.has(tio, "b", "k", case[0], case[1], case[2]));
        try testing.expectEqual(case[3], cache.copy(tio, "b", "k", case[0], case[1], got[0..case[2]]));
        if (case[3]) for (got[0..case[2]], case[1]..) |b, at| try testing.expectEqual(@as(u8, @intCast(at % 251)), b);
    }

    // Two that asked at once bring the same version twice. What is known of it stays, and more of it is taken.
    cache.keep(tio, "b", "k", "one", 5, "01234");
    try cache.put(tio, "b", "k", endOf("one", 50, 30));
    try testing.expect(cache.has(tio, "b", "k", "one", 5, 5));
    try testing.expectEqual(100, try endKept(&cache, "k", 1000));
    try cache.put(tio, "b", "k", endOf("one", 200, 30));
    try testing.expectEqual(200, try endKept(&cache, "k", 1000));
    // Of another one nothing stays.
    cache.keep(tio, "b", "k", "one", 5, "01234");
    try cache.put(tio, "b", "k", endOf("two", 50, 30));
    try testing.expectEqual(50, try endKept(&cache, "k", 1000));
    for ([_][]const u8{ "one", "two" }) |tag| try testing.expect(!cache.has(tio, "b", "k", tag, 5, 5));
    cache.invalidate(tio, "b", "k");
    try testing.expectEqual(null, try endKept(&cache, "k", 1000));
    try testing.expectEqual(0, cache.size() + cache.by_key.count());
}

/// What an entry with a name of one byte and a tag of three takes beside the bytes of its object.
const beside = @sizeOf(Entry) + 3 + 3;

test "MetaCache: parts are kept beside an end, each no more than once" {
    var cache: MetaCache = .init(testing.allocator, 4 * (beside + 30));
    defer cache.deinit();
    var got: [10]u8 = undefined;
    // Nothing is kept of an object that isn't known.
    cache.keep(tio, "b", "k", "one", 10, "0123456789");
    try testing.expectEqual(0, cache.room(tio, "b", "k", "one", 1));
    try testing.expect(!cache.copy(tio, "b", "k", "one", 10, &got));

    try cache.put(tio, "b", "k", endOf("one", 10, 10));
    try testing.expectEqual(3 * beside + 110, cache.room(tio, "b", "k", "one", beside + 30));
    try testing.expectEqual(0, cache.room(tio, "b", "k", "one", beside + 31));
    try testing.expectEqual(0, cache.room(tio, "b", "k", "two", 1));
    for ([_]u64{ 10, 10, 990 }) |at| cache.keep(tio, "b", "k", "one", at, "0123456789");
    try testing.expectEqual(beside + 20, cache.size());
    for ([_]struct { []const u8, u64, usize, bool }{
        .{ "one", 10, 10, true },
        .{ "two", 10, 10, false },
        .{ "one", 11, 9, false },
        .{ "one", 10, 9, false },
    }) |case| {
        try testing.expectEqual(case[3], cache.has(tio, "b", "k", case[0], case[1], case[2]));
        try testing.expectEqual(case[3], cache.copy(tio, "b", "k", case[0], case[1], got[0..case[2]]));
    }
    try testing.expectEqualStrings("0123456789", &got);
    // Nothing gets more than a quarter, and what an object has already doesn't go for more of it: beside its end there
    // is room for three such parts and not for four.
    const some: [beside + 31]u8 = @splat(0);
    cache.keep(tio, "b", "k", "one", 50, &some);
    try testing.expectEqual(beside + 20, cache.size());
    for ([_]u64{ 100, 200, 300, 400 }) |at| cache.keep(tio, "b", "k", "one", at, some[0 .. beside + 30]);
    for ([_]struct { u64, bool }{ .{ 100, true }, .{ 200, true }, .{ 300, true }, .{ 400, false } }) |case|
        try testing.expectEqual(case[1], cache.has(tio, "b", "k", "one", case[0], beside + 30));
    try testing.expect(cache.has(tio, "b", "k", "one", 10, 10));
}

test "MetaCache: whole objects go first, then what is spare, and footers last" {
    var cache: MetaCache = .init(testing.allocator, 1 << 20);
    defer cache.deinit();
    const some: [100]u8 = @splat(0);
    const Whole = struct {
        fn end(etag: []const u8, comptime n: usize) End {
            return .{ .etag = etag, .total_size = n, .bytes = &@as([n]u8, @splat(0)), .footer = 10, .lasting = 0 };
        }
        fn isHere(c: *MetaCache, key: []const u8) bool {
            var name: [4096]u8 = undefined;
            return c.by_key.contains(MetaCache.nameOf(&name, "b", key).?);
        }
    };
    // Two large ones, each with a filter and 100 bytes more than has to last.
    for ([_][]const u8{ "A", "B" }) |key| {
        try cache.put(tio, "b", key, endOf("one", 500, 400));
        cache.keep(tio, "b", key, "one", 0, &some);
    }
    try testing.expectEqual(2 * (beside + 600), cache.size());

    // There is room for one that came whole, and none has room for more than that, however many come.
    cache.budget = cache.size() + beside + 60;
    for ([_]struct { []const u8, End, []const u8 }{
        .{ "s", Whole.end("one", 50), "s" },
        .{ "t", Whole.end("one", 60), "t" },
        .{ "u", Whole.end("one", 61), "t" },
        .{ "t", Whole.end("two", 40), "t" },
    }) |case| {
        try cache.put(tio, "b", case[0], case[1]);
        for ([_][]const u8{ "s", "t", "u" }) |key|
            try testing.expectEqual(std.mem.eql(u8, key, case[2]), Whole.isHere(&cache, key));
        for ([_][]const u8{ "A", "B" }) |key| for ([_]u64{ 0, 500, 900 }) |at|
            try testing.expect(cache.has(tio, "b", key, "one", at, 100));
    }

    // It goes for a filter, and after that what is spare of the object that nobody asked for longest.
    cache.budget = cache.size();
    cache.keep(tio, "b", "B", "one", 200, &some);
    try testing.expect(!Whole.isHere(&cache, "t"));
    try testing.expect(cache.has(tio, "b", "A", "one", 0, 100));
    cache.budget = cache.size();
    cache.keep(tio, "b", "B", "one", 300, &some);
    for ([_]u64{ 0, 500 }) |at| try testing.expect(!cache.has(tio, "b", "A", "one", at, 100));
    for ([_]u64{ 0, 200, 300, 500 }) |at| try testing.expect(cache.has(tio, "b", "B", "one", at, 100));
    try testing.expectEqual(400, try endKept(&cache, "A", 1000));
    cache.budget = cache.size() + 10;
    try cache.put(tio, "b", "s", Whole.end("one", 11));
    try testing.expect(!Whole.isHere(&cache, "s"));
    try testing.expectEqual(500, try endKept(&cache, "B", 1000));

    // Footers go only for another one's, and what is spare before them.
    cache.budget = cache.size();
    try cache.put(tio, "b", "C", endOf("one", 100, 100));
    for ([_][]const u8{ "A", "B" }) |key| try testing.expectEqual(400, try endKept(&cache, key, 1000));
    try testing.expect(!cache.has(tio, "b", "B", "one", 0, 100));
    try testing.expectEqual(0, cache.held.get(.spare));
    cache.budget = cache.size();
    try cache.put(tio, "b", "D", endOf("one", 100, 100));
    // The first two were asked for after the third had come.
    for ([_]struct { []const u8, ?usize }{ .{ "A", 400 }, .{ "B", 400 }, .{ "C", null }, .{ "D", 100 } }) |case|
        try testing.expectEqual(case[1], try endKept(&cache, case[0], 1000));
}

test "MetaCache: without memory it stays as it was" {
    var cache: MetaCache = .init(testing.allocator, 1 << 20);
    defer cache.deinit();
    for ([_]usize{ 0, 10 }) |lasting| for (0..8) |n| {
        var few: std.testing.FailingAllocator = .init(testing.allocator, .{ .fail_index = n });
        cache.allocator = few.allocator();
        defer cache.allocator = testing.allocator;
        const before = cache.size();
        const key: [2]u8 = .{ 'a' + @as(u8, @intCast(lasting)), 'a' + @as(u8, @intCast(n)) };
        const got = cache.put(tio, "b", &key, endOf("one", 20, lasting));
        const kept = try endKept(&cache, &key, 1000);
        if (got) |_| {
            if (!few.has_induced_failure) break try testing.expectEqual(20, kept);
            try testing.expectEqual(10, kept);
        } else |err| {
            try testing.expectEqual(error.OutOfMemory, err);
            try testing.expectEqual(null, kept);
            try testing.expectEqual(before, cache.size());
        }
    } else return error.TestNeverSucceeded;
}

test "MetaCache: nobody is asked for memory while the cache is locked" {
    // Uses the cache itself whenever it is asked, as others would that it has to wait for.
    const Budget = struct {
        cache: *MetaCache,
        asked: usize = 0,
        locked: usize = 0,
        /// What happens to the entry while the first block is made.
        meanwhile: enum { nothing, other_size, same_size, gone } = .nothing,

        fn fill(b: *@This(), etag: []const u8, size: u64, bytes: []const u8) !void {
            const end: End = .{ .etag = etag, .total_size = size, .bytes = bytes, .footer = 10, .lasting = 20 };
            try b.cache.put(tio, "b", "k", end);
        }
        fn look(b: *@This()) void {
            b.asked += 1;
            if (!b.cache.mutex.tryLock()) {
                b.locked += 1;
                return;
            }
            b.cache.mutex.unlock(tio);
        }
        fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
            const b: *@This() = @ptrCast(@alignCast(ctx));
            b.look();
            const now = b.meanwhile;
            b.meanwhile = .nothing;
            if (b.locked == 0) switch (now) {
                .nothing => {},
                .other_size => b.fill("longer", 200, &@as([110]u8, @splat('B'))) catch return null,
                .same_size => b.fill("e23", 300, &@as([99]u8, @splat('C'))) catch return null,
                .gone => b.cache.invalidate(tio, "b", "k"),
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
        var cache: MetaCache = .init(testing.allocator, 64 << 10);
        defer cache.deinit();
        var budget: Budget = .{ .cache = &cache, .meanwhile = want[0] };
        try budget.fill("e1", 1000, &@as([100]u8, @splat('A')));
        const got = try cache.copyEnd(tio, "b", "k", 1000, budget.allocator());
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

test "MetaCache: an entry's part that cannot fit beside its own spare bytes evicts nothing else" {
    var cache: MetaCache = .init(testing.allocator, 100_000);
    defer cache.deinit();
    const whole_bytes: [5_000]u8 = @splat(0);
    const whole: End = .{ .etag = "one", .total_size = 5_000, .bytes = &whole_bytes, .footer = 10, .lasting = 0 };
    const large_bytes: [500]u8 = @splat(2);
    const large: End = .{ .etag = "one", .total_size = 1 << 20, .bytes = &large_bytes, .footer = 10, .lasting = 400 };
    const part: [20_000]u8 = @splat(1);

    try cache.put(tio, "b", "small", whole);
    try cache.put(tio, "b", "other", large);
    try cache.put(tio, "b", "mine", large);
    cache.keep(tio, "b", "other", "one", 0, part[0..10_000]);
    for (0..4) |i| cache.keep(tio, "b", "mine", "one", i * 20_000, &part);
    // `mine` holds 100 (`before`) + 80,000 (`parts`) = 80,100 spare bytes; adding 20,000 cannot fit in 100,000
    // even if `small` and `other`'s spare bytes were evicted, so neither may be touched.
    const size_before = cache.size();
    const evictions_before = cache.snapshotStats().evictions;
    cache.keep(tio, "b", "mine", "one", 80_000, &part);

    try testing.expect(!cache.has(tio, "b", "mine", "one", 80_000, part.len));
    try testing.expectEqual(size_before, cache.size());
    try testing.expectEqual(evictions_before, cache.snapshotStats().evictions);
    try testing.expect(cache.has(tio, "b", "small", "one", 0, whole_bytes.len));
    try testing.expect(cache.has(tio, "b", "other", "one", 0, 10_000));
    try testing.expect(cache.has(tio, "b", "other", "one", large.total_size - 500, 100));
    for (0..4) |i| try testing.expect(cache.has(tio, "b", "mine", "one", i * 20_000, part.len));

    // A smaller part that DOES fit once `small` and `other`'s spare bytes go still succeeds.
    cache.keep(tio, "b", "mine", "one", 80_000, part[0..10_000]);
    try testing.expect(cache.has(tio, "b", "mine", "one", 80_000, 10_000));
}
