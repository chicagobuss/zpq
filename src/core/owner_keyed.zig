//! The generalized owner's record layer: one owned, variable-length record per input row (hash, u64 source position,
//! key bytes of any length, one value slot per distinct aggregate argument), scattered by key hash into a chain per
//! (worker, partition). A worker that claims whole blocks of the work list tags the records it writes with the block,
//! so a chain is cut into block-tagged segments; the thread that owns a partition reads its segments in block order and
//! so sees every key's rows in input order, at any worker count. Every byte of storage is drawn from the query's
//! ledger before it is allocated. No fold, state row or result lives here.
const std = @import("std");
const builtin = @import("builtin");
const memory = @import("memory.zig");

/// The width and meaning of one value slot. A NULL argument is the slot's bit in `Fields.nulls`, never a payload.
pub const Slot = enum(u8) {
    i64,
    f64,
    i128,

    pub fn bytes(s: Slot) usize {
        return if (s == .i128) 16 else 8;
    }
};

pub const Error = error{ ExceededMemoryBudget, OutOfMemory, BadRecord };

pub const Shape = struct {
    /// Width of a fixed key image, or 0 for a key stored as a `u32` length and its bytes.
    key_stride: u8 = 0,
    slots: []const Slot = &.{},

    pub const max_slots = 32;
    const head = 4 + 8;

    pub fn valid(s: Shape) bool {
        return s.slots.len <= max_slots;
    }

    fn nullBytes(s: Shape) usize {
        return if (s.slots.len == 0) 0 else 4;
    }

    fn valueBytes(s: Shape) usize {
        var n: usize = 0;
        for (s.slots) |slot| n += slot.bytes();
        return n;
    }

    /// The most a stored record may take: chunk sizes and offsets are `u32`, and a record is never split.
    pub const max_record = std.math.maxInt(u32) / 2;

    /// The size of a record with a `key_len`-byte key; null when it cannot be stored, or the key breaks the stride.
    /// `key_len` is untrusted (a decoded header's): it is bounded before anything is added to it, and the sum is
    /// computed in u64, so no usize width can wrap.
    pub fn encodedLen(s: Shape, key_len: usize) ?usize {
        if (s.key_stride != 0 and key_len != s.key_stride) return null;
        if (key_len > max_record) return null;
        const key: u64 = if (s.key_stride != 0) key_len else 4 + @as(u64, key_len);
        const n: u64 = head + @as(u64, s.nullBytes()) + key + @as(u64, s.valueBytes());
        return if (n <= max_record) @intCast(n) else null;
    }
};

pub const Fields = struct {
    hash: u32,
    position: u64,
    nulls: u32 = 0,
    key: []const u8,
    /// One raw bit image per slot: the `i64` or `f64` bits in the low 64, or the whole `i128`.
    values: []const u128 = &.{},
};

/// Little-endian and unaligned, with NULL slots stored as zeros so equal records have equal bytes.
pub fn encode(s: Shape, dst: []u8, f: Fields) void {
    std.debug.assert(f.values.len == s.slots.len and dst.len == s.encodedLen(f.key.len).?);
    std.mem.writeInt(u32, dst[0..4], f.hash, .little);
    std.mem.writeInt(u64, dst[4..12], f.position, .little);
    var at: usize = Shape.head;
    if (s.slots.len != 0) {
        std.mem.writeInt(u32, dst[at..][0..4], f.nulls, .little);
        at += 4;
    }
    if (s.key_stride == 0) {
        std.mem.writeInt(u32, dst[at..][0..4], @intCast(f.key.len), .little);
        at += 4;
    }
    @memcpy(dst[at..][0..f.key.len], f.key);
    at += f.key.len;
    for (s.slots, f.values, 0..) |slot, bits, i| {
        const value: u128 = if (f.nulls >> @intCast(i) & 1 != 0) 0 else bits;
        switch (slot) {
            .i128 => std.mem.writeInt(u128, dst[at..][0..16], value, .little),
            else => std.mem.writeInt(u64, dst[at..][0..8], @truncate(value), .little),
        }
        at += slot.bytes();
    }
}

pub const Record = struct {
    hash: u32,
    position: u64,
    nulls: u32,
    key: []const u8,
    /// The slots' bytes, back to back.
    values: []const u8,
    /// The whole encoding, and its length: what a reader steps over.
    raw: []const u8,
    len: usize,

    pub fn isNull(r: Record, i: usize) bool {
        return r.nulls >> @intCast(i) & 1 != 0;
    }

    /// Slot `i`'s raw bits, zero-extended.
    pub fn bits(r: Record, s: Shape, i: usize) u128 {
        var at: usize = 0;
        for (s.slots[0..i]) |slot| at += slot.bytes();
        return switch (s.slots[i]) {
            .i128 => std.mem.readInt(u128, r.values[at..][0..16], .little),
            else => std.mem.readInt(u64, r.values[at..][0..8], .little),
        };
    }
};

/// The record at the start of `bytes`, every length checked against `bytes` before it is read.
pub fn decode(s: Shape, bytes: []const u8) error{BadRecord}!Record {
    var at: usize = Shape.head;
    const prefix = at + s.nullBytes() + (if (s.key_stride == 0) @as(usize, 4) else 0);
    if (bytes.len < prefix) return error.BadRecord;
    const nulls: u32 = if (s.slots.len != 0) std.mem.readInt(u32, bytes[at..][0..4], .little) else 0;
    at += s.nullBytes();
    var key_len: usize = s.key_stride;
    if (s.key_stride == 0) {
        key_len = std.mem.readInt(u32, bytes[at..][0..4], .little);
        at += 4;
    }
    const total = s.encodedLen(key_len) orelse return error.BadRecord;
    if (total > bytes.len or (s.slots.len < 32 and nulls >> @intCast(s.slots.len) != 0)) return error.BadRecord;
    return .{
        .hash = std.mem.readInt(u32, bytes[0..4], .little),
        .position = std.mem.readInt(u64, bytes[4..12], .little),
        .nulls = nulls,
        .key = bytes[at..][0..key_len],
        .values = bytes[at + key_len .. total],
        .raw = bytes[0..total],
        .len = total,
    };
}

/// Chunks are small so the partially filled tail every (writer, partition) pair keeps stays cheap at thousands of
/// partitions; a record larger than one gets a chunk of its own.
const chunk_bytes = 1024;
const slab_bytes = 64 << 10;

const Chunk = struct {
    next: ?*Chunk,
    len: u32,
    cap: u32,

    fn data(c: *Chunk) []u8 {
        return @as([*]u8, @ptrCast(c))[@sizeOf(Chunk)..][0..c.cap];
    }
};

/// A run of `count` records one writer appended to one partition while it held `block`, starting at `offset` in `chunk`
/// and continuing through the chunks after it.
pub const Segment = struct { block: u32, offset: u32, count: u64, chunk: *Chunk };

const Chain = struct {
    tail: ?*Chunk = null,
    segments: std.ArrayList(Segment) = .empty,
    records: u64 = 0,
};

/// One worker's private scatter. It must stay at the address it was initialized at: its allocator points back at it.
pub const Writer = struct {
    shape: Shape,
    shift: u6,
    funded: memory.Charged,
    /// Tags the records written until it changes.
    block: u32 = 0,
    chains: []Chain = &.{},
    slab: []u8 = &.{},
    slabs: std.ArrayList([]align(8) u8) = .empty,
    records: u64 = 0,
    /// A wrapping sum of a hash of every record's bytes in tests: equal to a reader's sum only if nothing was lost,
    /// repeated or changed in storage. Test-only once K2 folds the records directly.
    digest: if (builtin.is_test) u64 else void = if (builtin.is_test) 0 else {},

    pub fn init(
        w: *Writer,
        gpa: std.mem.Allocator,
        ledger: *memory.SharedBudget,
        shape: Shape,
        parts: usize,
    ) Error!void {
        w.* = .{
            .shape = shape,
            .shift = @intCast(@as(usize, 64) - std.math.log2_int(usize, parts)),
            .funded = .{ .child = gpa, .budget = ledger },
        };
        errdefer w.deinit();
        w.chains = w.funded.allocator().alloc(Chain, parts) catch |e| return w.funded.refusal(e);
        @memset(w.chains, .{});
    }

    pub fn deinit(w: *Writer) void {
        const a = w.funded.allocator();
        for (w.chains) |*c| c.segments.deinit(a);
        a.free(w.chains);
        for (w.slabs.items) |slab| a.free(slab);
        w.slabs.deinit(a);
        w.* = undefined;
    }

    pub fn setBlock(w: *Writer, block: u32) void {
        w.block = block;
    }

    pub fn partitionOf(w: *const Writer, hash: u64) usize {
        return @intCast(hash >> w.shift);
    }

    /// Append one record to the partition `hash` selects. A refusal leaves every earlier record readable.
    pub fn append(w: *Writer, hash: u64, position: u64, nulls: u32, key: []const u8, values: []const u128) Error!void {
        const len = w.shape.encodedLen(key.len) orelse return error.BadRecord;
        const a = w.funded.allocator();
        const chain = &w.chains[w.partitionOf(hash)];
        // A segment counts its records in a u64; one that cannot take another refuses before anything changes.
        if (chain.segments.getLastOrNull()) |open| {
            if (open.block == w.block and open.count == std.math.maxInt(u64)) return error.ExceededMemoryBudget;
        }
        var tail = chain.tail;
        if (tail == null or tail.?.cap - tail.?.len < len) {
            const fresh = w.chunk(len) catch |e| return w.funded.refusal(e);
            if (chain.tail) |t| t.next = fresh;
            chain.tail = fresh;
            tail = fresh;
        }
        const c = tail.?;
        const segments = &chain.segments;
        if (segments.items.len == 0 or segments.items[segments.items.len - 1].block != w.block) {
            segments.append(a, .{ .block = w.block, .offset = c.len, .count = 0, .chunk = c }) catch |e|
                return w.funded.refusal(e);
        }
        const encoded = c.data()[c.len..][0..len];
        encode(w.shape, encoded, .{
            .hash = @truncate(hash),
            .position = position,
            .nulls = nulls,
            .key = key,
            .values = values,
        });
        c.len += @intCast(len);
        segments.items[segments.items.len - 1].count += 1;
        chain.records += 1;
        w.records += 1;
        if (comptime builtin.is_test) w.digest +%= std.hash.Wyhash.hash(0, encoded);
    }

    fn chunk(w: *Writer, len: usize) !*Chunk {
        const a = w.funded.allocator();
        const own = len > chunk_bytes - @sizeOf(Chunk);
        const size: usize = if (own) std.mem.alignForward(usize, @sizeOf(Chunk) + len, 8) else chunk_bytes;
        var mem: []u8 = undefined;
        if (!own and w.slab.len >= size) {
            mem = w.slab[0..size];
            w.slab = w.slab[size..];
        } else {
            const fresh = try a.alignedAlloc(u8, .@"8", if (own) size else slab_bytes);
            errdefer a.free(fresh);
            try w.slabs.append(a, fresh);
            mem = fresh[0..size];
            if (!own) w.slab = fresh[size..];
        }
        const c: *Chunk = @ptrCast(@alignCast(mem.ptr));
        c.* = .{ .next = null, .len = 0, .cap = @intCast(size - @sizeOf(Chunk)) };
        return c;
    }
};

/// Partition `p`'s records across `writers`.
pub fn recordsIn(writers: []const Writer, p: usize) u64 {
    var n: u64 = 0;
    for (writers) |w| n += w.chains[p].records;
    return n;
}

/// Partition `p`'s segments across `writers`.
pub fn segmentsIn(writers: []const Writer, p: usize) usize {
    var n: usize = 0;
    for (writers) |w| n += w.chains[p].segments.items.len;
    return n;
}

/// The packed framework's layout for variable-length byte records (`owner_packed.Framework`): no typed record, no group
/// and no combining cache. Storage is `Writer`'s chains and the reader of a partition is a `Cursor`.
pub const Layout = struct {
    pub const byte_storage = true;
    pub const Record = @import("owner_keyed.zig").Record;
    pub const Group = void;
};

pub const Cursor = struct {
    shape: Shape,
    refs: []Ref,
    at: usize = 0,
    chunk: ?*Chunk = null,
    offset: u32 = 0,
    remaining: u64 = 0,

    pub const Ref = struct {
        block: u32,
        writer: u32,
        segment: *const Segment,

        fn before(_: void, x: Ref, y: Ref) bool {
            if (x.block != y.block) return x.block < y.block;
            return x.writer < y.writer;
        }
    };

    /// Bytes `init` draws for partition `p`.
    pub fn bytes(writers: []const Writer, p: usize) usize {
        return segmentsIn(writers, p) *| @sizeOf(Ref);
    }

    /// A reader of partition `p`'s records, segments in block order. `ordered`: blocks were claimed whole, so two
    /// writers holding segments of one block is refused. `a` should draw from the ledger.
    pub fn init(a: std.mem.Allocator, shape: Shape, writers: []const Writer, p: usize, ordered: bool) Error!Cursor {
        const refs = try a.alloc(Ref, segmentsIn(writers, p));
        errdefer a.free(refs);
        var n: usize = 0;
        for (writers, 0..) |w, wi| for (w.chains[p].segments.items) |*seg| {
            refs[n] = .{ .block = seg.block, .writer = @intCast(wi), .segment = seg };
            n += 1;
        };
        std.mem.sortUnstable(Ref, refs, {}, Ref.before);
        if (ordered and refs.len > 1) for (refs[0 .. refs.len - 1], refs[1..]) |x, y| {
            if (x.block == y.block) return error.BadRecord;
        };
        return .{ .shape = shape, .refs = refs };
    }

    pub fn deinit(c: *Cursor, a: std.mem.Allocator) void {
        a.free(c.refs);
        c.* = undefined;
    }

    /// The segment the last record came from.
    pub fn current(c: *const Cursor) ?*const Segment {
        return if (c.at == 0) null else c.refs[c.at - 1].segment;
    }

    pub fn next(c: *Cursor) error{BadRecord}!?Record {
        while (c.remaining == 0) {
            if (c.at == c.refs.len) return null;
            const seg = c.refs[c.at].segment;
            c.at += 1;
            c.chunk = seg.chunk;
            c.offset = seg.offset;
            c.remaining = seg.count;
        }
        var chunk = c.chunk orelse return error.BadRecord;
        // A record never straddles chunks, so an exhausted chunk means the next one holds the record.
        while (c.offset >= chunk.len) {
            chunk = chunk.next orelse return error.BadRecord;
            c.chunk = chunk;
            c.offset = 0;
        }
        const r = try decode(c.shape, chunk.data()[c.offset..chunk.len]);
        c.offset += @intCast(r.len);
        c.remaining -= 1;
        return r;
    }
};

/// What a forced scatter pass saw. `parts` is also an input: a test forces the partition count with it.
pub const Probe = struct {
    pub const Outcome = enum { none, declined, refused, folded };
    pub const Reason = enum {
        none,
        explain,
        inputs,
        keys,
        calls,
        slots,
        subgroups,
        positions,
        funding,
        scan,
    };

    /// Called with every record read back, in the order a fold would see them: a test's independent model of what the
    /// input's rows should have become.
    pub const Visit = struct {
        ctx: *anyopaque,
        call: *const fn (ctx: *anyopaque, shape: Shape, r: Record) anyerror!void,
    };

    /// Called as the pass starts and again once everything it drew is back in the ledger, with the effective ledger
    /// (supplied or private): a test's view of what the pass held and when it let go.
    pub const Tap = struct {
        pub const Phase = enum { enter, exit };
        ctx: *anyopaque,
        call: *const fn (ctx: *anyopaque, phase: Phase, ledger: *memory.SharedBudget) void,
    };

    parts: usize = 0,
    visit: if (builtin.is_test) ?Visit else void = if (builtin.is_test) null else {},
    tap: ?Tap = null,
    outcome: Outcome = .none,
    reason: Reason = .none,
    workers: usize = 0,
    blocks: usize = 0,
    ordered: bool = false,
    records: u64 = 0,
    segments: u64 = 0,
    /// Workers that wrote at least one record.
    writers: usize = 0,
    keys: u64 = 0,
    flushes: u64 = 0,
    arena_bytes: usize = 0,
    max_record_bytes: usize = 0,
};

const testing = std.testing;

fn hashOf(key: []const u8) u64 {
    return std.hash.Wyhash.hash(0, key);
}

test "keyed records: roundtrip every shape, extreme position, NULL slot and non-finite bit pattern" {
    const slots = [_]Slot{ .i64, .f64, .i128 };
    const nan: u64 = 0x7ff8_0000_0000_0042;
    const min64: u64 = @bitCast(@as(i64, std.math.minInt(i64)));
    const values = [_]u128{ min64, nan, @bitCast(@as(i128, std.math.minInt(i128))) };
    const shapes = [_]Shape{
        .{},
        .{ .key_stride = 9 },
        .{ .slots = &slots },
        .{ .key_stride = 18, .slots = &slots },
    };
    for (shapes) |shape| for ([_]u64{ 0, 1, 1 << 32, (1 << 63) + 5, std.math.maxInt(u64) }) |position| {
        const stride: usize = if (shape.key_stride != 0) shape.key_stride else 7;
        var key: [64]u8 = undefined;
        for (key[0..stride], 0..) |*b, i| b.* = @truncate(i * 37 + 1);
        for ([_]u32{ 0, 0b101, 0b111 }) |nulls| {
            if (shape.slots.len == 0 and nulls != 0) continue;
            var buf: [128]u8 = undefined;
            const len = shape.encodedLen(stride).?;
            encode(shape, buf[0..len], .{
                .hash = 0xdead_beef,
                .position = position,
                .nulls = nulls,
                .key = key[0..stride],
                .values = if (shape.slots.len == 0) &.{} else &values,
            });
            const r = try decode(shape, buf[0 .. len + 3]);
            try testing.expectEqual(len, r.len);
            try testing.expectEqual(@as(u32, 0xdead_beef), r.hash);
            try testing.expectEqual(position, r.position);
            try testing.expectEqual(nulls, r.nulls);
            try testing.expectEqualSlices(u8, key[0..stride], r.key);
            for (shape.slots, 0..) |slot, i| {
                const present = nulls >> @intCast(i) & 1 == 0;
                const want: u128 = if (!present) 0 else switch (slot) {
                    .i64 => values[0],
                    .f64 => values[1],
                    .i128 => values[2],
                };
                try testing.expectEqual(want, r.bits(shape, i));
                try testing.expectEqual(nulls >> @intCast(i) & 1 != 0, r.isNull(i));
            }
            // Every truncation is refused before a length is trusted.
            for (0..len) |cut| try testing.expectError(error.BadRecord, decode(shape, buf[0..cut]));
        }
    };
    var stray: [64]u8 = @splat(0);
    const shape: Shape = .{ .key_stride = 1, .slots = &.{.i64} };
    encode(shape, stray[0..shape.encodedLen(1).?], .{ .hash = 1, .position = 2, .key = "k", .values = &.{7} });
    std.mem.writeInt(u32, stray[12..16], 2, .little);
    try testing.expectError(error.BadRecord, decode(shape, &stray));
    try testing.expectEqual(@as(?usize, null), (Shape{ .key_stride = 9 }).encodedLen(8));
    try testing.expectEqual(@as(?usize, null), (Shape{}).encodedLen(std.math.maxInt(u32)));
}

fn writeKey(buf: []u8, id: usize, len: usize) []u8 {
    std.mem.writeInt(u64, buf[0..8], id, .little);
    for (buf[8..len], 8..) |*b, i| b.* = @truncate(id +% i *% 31);
    return buf[0..len];
}

const Keyed = @import("owner_packed.zig").Keyed;

const Check = struct {
    shape: Shape,
    state: *Keyed.State,
    /// Per key id: the last position seen, to prove input order.
    last: []?u64,
    seen: u64 = 0,
    digest: u64 = 0,

    fn partition(c: *Check, p: usize) !void {
        var cur = try c.state.reader(testing.allocator, p);
        defer cur.deinit(testing.allocator);
        var block: ?u32 = null;
        var n: u64 = 0;
        while (try cur.next()) |r| {
            const seg = cur.current().?;
            if (block) |b| try testing.expect(b <= seg.block);
            block = seg.block;
            try testing.expectEqual(p, c.state.writers[0].partitionOf(hashOf(r.key)));
            try testing.expectEqual(@as(u32, @truncate(hashOf(r.key))), r.hash);
            const id: usize = @intCast(std.mem.readInt(u64, r.key[0..8], .little));
            if (c.last[id]) |prev| try testing.expect(prev < r.position);
            c.last[id] = r.position;
            // The bytes a reader re-encodes must hash as the writer's did.
            var values: [Shape.max_slots]u128 = undefined;
            for (c.shape.slots, 0..) |_, i| values[i] = r.bits(c.shape, i);
            var buf: [256]u8 = undefined;
            const bytes = buf[0..c.shape.encodedLen(r.key.len).?];
            encode(c.shape, bytes, .{
                .hash = r.hash,
                .position = r.position,
                .nulls = r.nulls,
                .key = r.key,
                .values = values[0..c.shape.slots.len],
            });
            c.digest +%= std.hash.Wyhash.hash(0, bytes);
            c.seen += 1;
            n += 1;
        }
        try testing.expectEqual(c.state.recordsIn(p), n);
    }
};

/// Worker `w` of `workers` appends the rows of the blocks it claims, in block order: row `i` of the input has key
/// `i % ids` and position `i`, and block `b` holds rows `[b * per, (b + 1) * per)`.
fn scatterBlocks(state: *Keyed.State, w: usize, workers: usize, blocks: usize, per: usize, ids: usize) !void {
    var b = w;
    while (b < blocks) : (b += workers) {
        state.locals[w].setBlock(@intCast(b));
        for (b * per..(b + 1) * per) |row| {
            var buf: [128]u8 = undefined;
            const id = row % ids;
            const klen = if (state.shape.key_stride != 0) state.shape.key_stride else 12 + id % 3;
            const key = writeKey(buf[0..klen], id, klen);
            const as_int: u64 = @bitCast(@as(i64, @intCast(row)));
            const as_float: u64 = @bitCast(@as(f64, @floatFromInt(row)));
            const values = [_]u128{ as_int, as_float };
            try state.locals[w].appendRow(hashOf(key), row, @intCast(row % 4), key, &values);
        }
    }
}

test "keyed records: segments read in block order give every key's rows in input order at any worker count" {
    const blocks = 64;
    const per = 37;
    const ids = 23;
    for ([_]usize{ 1, 2, 3, 16, 64 }) |workers| for ([_]usize{ 2, 64 }) |parts| {
        var ledger: memory.SharedBudget = .{ .limit = 256 << 20 };
        const shape: Shape = .{ .slots = &.{ .i64, .f64 } };
        const rows = blocks * per;
        const state = (try Keyed.State.initBytes(testing.allocator, &ledger, shape, rows, workers, parts, true)).?;
        {
            defer state.deinit();
            var threads: [64]std.Thread = undefined;
            for (0..workers) |w| threads[w] = try std.Thread.spawn(.{}, struct {
                fn run(s: *Keyed.State, wi: usize, n: usize) void {
                    scatterBlocks(s, wi, n, blocks, per, ids) catch @panic("scatter");
                }
            }.run, .{ state, w, workers });
            for (threads[0..workers]) |t| t.join();
            var last: [ids]?u64 = @splat(null);
            var check: Check = .{ .shape = shape, .state = state, .last = &last };
            for (0..parts) |p| try check.partition(p);
            try testing.expectEqual(@as(u64, blocks * per), check.seen);
            var written: u64 = 0;
            var digest: u64 = 0;
            for (state.writers) |w| {
                written += w.records;
                digest +%= w.digest;
            }
            try testing.expectEqual(check.seen, written);
            try testing.expectEqual(digest, check.digest);
        }
        try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
    };
}

test "keyed records: byte storage keeps every row and has no combining cache; fixed records keep theirs" {
    try testing.expect(Keyed.storage == .ordered_bytes);
    try testing.expect(@FieldType(Keyed.Local, "hot") == void);
    try testing.expect(@FieldType(Keyed.Local, "frontier") == void);
    const Fixed = @import("owner_packed.zig").Owner(u64, &.{.sum}, u32);
    try testing.expect(Fixed.storage == .combining_records);
    try testing.expect(@FieldType(Fixed.Local, "hot") != void);
    var ledger: memory.SharedBudget = .{ .limit = 64 << 20 };
    const state = (try Keyed.State.initBytes(testing.allocator, &ledger, .{ .slots = &.{.f64} }, 100, 1, 2, true)).?;
    defer state.deinit();
    // The same key, the same value, a hundred times: a combining cache would hold one entry.
    for (0..100) |i| try state.locals[0].appendRow(7, i, 0, "same", &.{0x3ff0_0000_0000_0000});
    try testing.expectEqual(@as(u64, 100), state.writers[0].records);
    try testing.expectError(error.BadRecord, state.locals[0].appendRow(7, 100, 0, "same", &.{0}));
}

test "keyed records: whole-block claims are enforced: two writers holding one block is refused" {
    var ledger: memory.SharedBudget = .{ .limit = 64 << 20 };
    const state = (try Keyed.State.initBytes(testing.allocator, &ledger, .{}, 8, 2, 2, true)).?;
    defer state.deinit();
    for (state.locals) |*l| {
        l.setBlock(7);
        try l.appendRow(0, 1, 0, "k", &.{});
        try l.appendRow(std.math.maxInt(u64), 1, 0, "k", &.{});
    }
    try testing.expectError(error.BadRecord, state.reader(testing.allocator, 0));
    state.ordered = false;
    var cur = try state.reader(testing.allocator, 0);
    defer cur.deinit(testing.allocator);
    var n: usize = 0;
    while (try cur.next()) |_| n += 1;
    try testing.expectEqual(@as(usize, 2), n);
}

test "keyed records: keys from empty to larger than a slab cross every chunk boundary and stay whole" {
    var ledger: memory.SharedBudget = .{ .limit = 64 << 20 };
    const shape: Shape = .{ .slots = &.{.i64} };
    const state = (try Keyed.State.initBytes(testing.allocator, &ledger, shape, 100, 1, 2, false)).?;
    defer state.deinit();
    const lengths = [_]usize{ 8, 9, 100, 979, 980, 981, 1000, 1024, 5000, 70_000, 200_000 };
    var buf: [200_000]u8 = undefined;
    const w = &state.locals[0];
    for (lengths, 0..) |len, i| for (0..3) |rep| {
        const key = writeKey(buf[0..len], i, len);
        try w.appendRow(hashOf(key), i * 3 + rep, 0, key, &.{@as(u128, i)});
    };
    for (0..2) |p| {
        var cur = try state.reader(testing.allocator, p);
        defer cur.deinit(testing.allocator);
        var n: usize = 0;
        while (try cur.next()) |r| : (n += 1) {
            const id: usize = @intCast(std.mem.readInt(u64, r.key[0..8], .little));
            try testing.expectEqual(lengths[id], r.key.len);
            try testing.expectEqualSlices(u8, writeKey(buf[0..r.key.len], id, r.key.len), r.key);
            try testing.expectEqual(@as(u128, id), r.bits(shape, 0));
        }
        try testing.expectEqual(state.recordsIn(p), n);
    }
    try testing.expectEqual(@as(u64, lengths.len * 3), w.writer.records);
}

test "keyed records: a refused draw returns every byte and leaves earlier records readable" {
    var ledger: memory.SharedBudget = .{ .limit = 0 };
    const shape: Shape = .{ .slots = &.{.i64} };
    // Fund the shell alone, then add a little at a time until the whole run fits.
    var funded: usize = Keyed.State.chargeBytes(1) + 2 * @sizeOf(Chain);
    var refused: usize = 0;
    while (funded < 8 << 20) : (funded += 4096) {
        ledger.limit = funded;
        const maybe = try Keyed.State.initBytes(testing.allocator, &ledger, shape, 4000, 1, 2, false);
        const state = maybe orelse continue;
        defer testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic)) catch @panic("ledger leak");
        defer state.deinit();
        var wrote: u64 = 0;
        var buf: [32]u8 = undefined;
        const failed = for (0..4000) |i| {
            const key = writeKey(buf[0..16], i % 50, 16);
            state.locals[0].appendRow(hashOf(key), i, 0, key, &.{@as(u128, i)}) catch |e| {
                try testing.expect(e == error.ExceededMemoryBudget);
                break true;
            };
            wrote += 1;
        } else false;
        if (failed) refused += 1;
        var total: u64 = 0;
        for (0..2) |p| {
            var cur = try state.reader(testing.allocator, p);
            defer cur.deinit(testing.allocator);
            var prev: [50]?u64 = @splat(null);
            while (try cur.next()) |r| : (total += 1) {
                const id: usize = @intCast(std.mem.readInt(u64, r.key[0..8], .little));
                if (prev[id]) |x| try testing.expect(x < r.position);
                prev[id] = r.position;
            }
        }
        try testing.expectEqual(wrote, total);
        if (!failed) break;
    }
    try testing.expect(refused > 10);
}

test "keyed records: shell and writer funding survive every allocation failure without leaking" {
    const Trial = struct {
        fn run(a: std.mem.Allocator) !void {
            var ledger: memory.SharedBudget = .{ .limit = 64 << 20 };
            defer std.debug.assert(ledger.used.load(.monotonic) == 0);
            const shape: Shape = .{ .slots = &.{.i64} };
            const state = (try Keyed.State.initBytes(a, &ledger, shape, 40, 2, 4, true)) orelse return;
            defer state.deinit();
            var buf: [256]u8 = undefined;
            for (0..40) |i| {
                const l = &state.locals[i % 2];
                l.setBlock(@intCast(i % 2));
                const key = writeKey(buf[0..(8 + i * 3)], i, 8 + i * 3);
                try l.appendRow(hashOf(key), i, 0, key, &.{@as(u128, i)});
            }
        }
    };
    try testing.checkAllAllocationFailures(testing.allocator, Trial.run, .{});
}

test "keyed records: the last representable length and count are stored, the first past them is refused first" {
    // A record's length is bounded before anything is added to it, so no usize width can wrap: a key of 0xffffffff
    // bytes (a corrupt header's) and of usize's maximum both refuse, and the largest stored one is exact.
    const variable: Shape = .{ .slots = &.{.i64} };
    const largest = Shape.max_record - (12 + 4 + 4 + 8);
    try testing.expectEqual(@as(?usize, Shape.max_record), variable.encodedLen(largest));
    try testing.expectEqual(@as(?usize, null), variable.encodedLen(largest + 1));
    try testing.expectEqual(@as(?usize, null), variable.encodedLen(std.math.maxInt(u32)));
    try testing.expectEqual(@as(?usize, null), variable.encodedLen(std.math.maxInt(usize)));
    try testing.expectEqual(@as(?usize, null), (Shape{ .key_stride = 9 }).encodedLen(std.math.maxInt(usize)));
    var header: [32]u8 = @splat(0);
    std.mem.writeInt(u32, header[16..20], 0xffff_ffff, .little);
    try testing.expectError(error.BadRecord, decode(variable, &header));

    // A segment counts its records in a u64: one past u32's maximum is stored, and a full u64 counter refuses before
    // anything changes.
    var ledger: memory.SharedBudget = .{ .limit = 64 << 20 };
    const state = (try Keyed.State.initBytes(testing.allocator, &ledger, .{}, 8, 1, 2, true)).?;
    defer state.deinit();
    const l = &state.locals[0];
    try l.appendRow(0, 1, 0, "k", &.{});
    const chain = &l.writer.chains[0];
    chain.segments.items[0].count = std.math.maxInt(u32);
    try l.appendRow(0, 2, 0, "k", &.{});
    try testing.expectEqual(@as(u64, 1 << 32), chain.segments.items[0].count);
    chain.segments.items[0].count = std.math.maxInt(u64);
    const used = chain.tail.?.len;
    const digest = l.writer.digest;
    try testing.expectError(error.ExceededMemoryBudget, l.writer.append(0, 3, 0, "k", &.{}));
    try testing.expectEqual(used, chain.tail.?.len);
    try testing.expectEqual(digest, l.writer.digest);
    try testing.expectEqual(@as(u64, 2), chain.records);
    try testing.expectEqual(@as(u64, std.math.maxInt(u64)), chain.segments.items[0].count);

    // The reader keeps the whole count: it neither wraps at 2^32 nor stops early, it reports a segment that claims more
    // records than the chunks hold.
    chain.segments.items[0].count = (1 << 32) + 2;
    var cur = try state.reader(testing.allocator, 0);
    defer cur.deinit(testing.allocator);
    try testing.expect((try cur.next()) != null);
    try testing.expect((try cur.next()) != null);
    try testing.expectError(error.BadRecord, cur.next());
}
