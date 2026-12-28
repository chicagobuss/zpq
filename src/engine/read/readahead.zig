//! Tells the kernel which parts of a mapped file are read next. Otherwise a file that isn't in memory is read by one
//! page fault after another: each worker waits for the disk by itself, and around each fault the kernel reads what
//! nobody wants.
//!
//! A worker that begins a row group tells of its chunks, and then of those of the next ones, for all workers. What is
//! told and not yet begun stays below what the disk takes at once. Chunks that are only wanted once a row passes the
//! filter are told of when enough rows do, and ahead of time while most did in the row group before. Where a dictionary
//! may rule out the row group, that is told of first, and the rest once it hasn't. A file that is in memory costs one
//! question for each chunk, and nobody looks ahead in it. All of it is advice: what isn't told of is read all the same.
const std = @import("std");
const builtin = @import("builtin");
const parquet = @import("parquet.zig");
const counts = @import("counts.zig");
const fs = @import("host.zig").Fs;
const system = @import("../../core/system.zig");
const io = @import("../../core/blocking.zig").io;

const Coming = @This();
const Count = std.atomic.Value(usize);

pub const works = builtin.os.tag == .linux;

/// Of each segment, how many bytes were told of before it began, in whole pages. One that has begun has none. The
/// lowest bits say which of its chunks weren't in memory and were told of, so that nobody does it again. See `Which`.
early: []Count = &.{},
/// The segment up to which all have begun or been passed over, and the next one to tell of.
begun: Count = .init(0),
next: usize = 0,
/// Where in the file to go on with `next`, if there was no room for all of it, and with what of it.
from: usize = 0,
telling: enum { asked, deciding, all } = .deciding,
/// Told of, and not yet begun.
ahead: Count = .init(0),
workers: usize = 1,
/// Nothing from here on is told of before a worker has come this far. See `C.Reader.promising`.
promising: usize = std.math.maxInt(usize),
/// Nothing after this one is told of. See `C.Reader.VTable.until`.
last: Count = .init(std.math.maxInt(usize)),
/// Whether rows were left in most tiles of the row group that ended last.
stays: std.atomic.Value(bool) = .init(false),
/// Whether the last row group that a dictionary was asked about was left by it.
leaves: std.atomic.Value(bool) = .init(false),
/// One worker at a time looks ahead. The others go on with their own work.
busy: std.atomic.Value(bool) = .init(false),
/// What the disk says of itself: asked for with the first chunk that isn't in memory.
disk: std.atomic.Value(u64) = .init(0),
asking: std.Io.Mutex = .init,

/// At most this many segments ahead for each worker, and no more than have begun: with a small LIMIT that is one.
const reach = 2;

pub fn init(a: std.mem.Allocator, segments: usize, workers: usize) !Coming {
    if (!works) return .{};
    const early = try a.alloc(Count, segments);
    @memset(early, .init(0));
    return .{ .early = early, .workers = workers };
}

/// Segment `n` begins: what was told of it no longer waits. Whether anything was.
pub fn begin(c: *Coming, n: usize) bool {
    if (!works) return false;
    _ = c.begun.fetchMax(n + 1, .seq_cst);
    return c.giveBack(n);
}

fn giveBack(c: *Coming, n: usize) bool {
    const told = c.early[n].fetchAnd(Which.every, .seq_cst) & ~Which.every;
    if (told > 0) _ = c.ahead.fetchSub(told, .monotonic);
    return told > 0;
}

/// The next segments, for one worker to tell of. Null while another does. `done` has to follow.
pub fn look(c: *Coming) ?Look {
    if (!works or c.busy.swap(true, .acquire)) return null;
    const begun = c.begun.load(.monotonic);
    if (c.next < begun) {
        c.next = begun;
        c.from = 0;
    }
    const stop = @min(c.early.len, begun + @min(begun, reach * c.workers));
    return .{ .coming = c, .stop = if (begun <= c.promising) @min(stop, c.promising) else stop };
}

pub const Look = struct {
    coming: *Coming,
    stop: usize,

    pub fn segment(l: Look) ?usize {
        const next = l.coming.next;
        return if (next < l.stop and next <= l.coming.last.load(.monotonic)) next else null;
    }

    pub fn pass(l: Look) void {
        l.coming.next += 1;
        l.coming.from = 0;
    }

    /// Tell of the segment. False if there is no room for all of it now.
    pub fn tell(l: Look, file: fs.Mapped, spans: []const parquet.Span) bool {
        if (!works) return false;
        const c = l.coming;
        const n = c.next;
        // It may begin while it is told of. Whichever comes second gives its bytes back.
        defer if (c.begun.load(.seq_cst) > n) {
            _ = c.giveBack(n);
        };
        const others: @TypeOf(c.telling) = if (c.stays.load(.monotonic)) .all else .deciding;
        if (c.from == 0) c.telling = if (c.asksFirst(spans)) .asked else others;
        for (spans) |span| {
            const len = switch (c.telling) {
                .asked => span.asks,
                .deciding => if (span.decides) span.len else 0,
                .all => span.len,
            };
            if (len == 0) continue;
            const end = span.start + len;
            if (end <= c.from) continue;
            const start = @max(span.start, c.from);
            if (here(file, start, end)) continue;
            const until = c.chunk(file, start, end, &c.early[n]);
            // One that finds no room is looked at again, and one that finds some goes on later. It counts once.
            if (start == span.start and until > start) counts.add(.told_ahead);
            if (until < end) {
                c.from = until;
                return false;
            }
        }
        if (c.early[n].load(.monotonic) > Which.every) _ = c.early[n].fetchOr(switch (c.telling) {
            .asked => Which.asked.bit(),
            .deciding => Which.deciding.bit(),
            .all => Which.deciding.bit() | Which.others.bit(),
        }, .monotonic);
        l.pass();
        return true;
    }

    pub fn done(l: Look) void {
        l.coming.busy.store(false, .release);
    }
};

/// Whether to tell of parts of this length in a file of which everything is read. Where a page is missing the kernel
/// reads on by itself, so a part that isn't longer than that comes at once. What it is told of comes as single pages,
/// which take longer to map and to unmap.
pub fn pays(c: *Coming, file: fs.Mapped, len: usize) bool {
    if (!works) return false;
    const block, _ = c.limits(file);
    return len > block;
}

/// Whether a dictionary has to say first that the others are wanted.
pub fn asksFirst(c: *const Coming, spans: []const parquet.Span) bool {
    if (c.leaves.load(.monotonic)) return false;
    return for (spans) |span| {
        if (span.asks > 0) break true;
    } else false;
}

/// Tell of segment `n`, which a worker is in, unless somebody has. Whether something of it wasn't in memory. With
/// `again` some of it was told of before it began, and what the disk hasn't brought yet isn't counted a second time.
pub fn now(c: *Coming, n: usize, file: fs.Mapped, spans: []const parquet.Span, which: Which, again: bool) bool {
    if (!works) return false;
    if (c.early[n].load(.monotonic) & which.bit() != 0) return true;
    var missing = false;
    for (spans) |span| if (switch (which) {
        .asked => span.asks > 0,
        .deciding => span.decides,
        .others => !span.decides,
    }) {
        const end = span.start + if (which == .asked) span.asks else span.len;
        if (here(file, span.start, end)) continue;
        if (!missing and c.early[n].fetchOr(which.bit(), .monotonic) & which.bit() != 0) return true;
        missing = true;
        _ = c.chunk(file, span.start, end, null);
        if (!again) counts.add(.told_ahead);
    };
    return missing;
}

/// The dictionaries that are asked first, the chunks that decide which rows are wanted, or the others.
pub const Which = enum(u2) {
    asked,
    deciding,
    others,

    const every: usize = 7;
    fn bit(w: Which) usize {
        return @as(usize, 1) << @backingInt(w);
    }
};

/// A page header that somebody looks at before any chunk is read. The disk is asked for its page of the file alone:
/// a page fault there would wait, and bring a lot of what is around it.
pub fn header(file: fs.Mapped, at: usize) void {
    if (!works) return;
    const end = @min(at + longest_header, file.bytes.len);
    if (here(file, at, end)) return;
    const page = std.heap.pageSize();
    const start = std.mem.alignBackward(usize, at, page);
    willNeed(file.fd orelse -1, start, @intFromPtr(file.bytes.ptr) + start, end - start);
    counts.add(.header_told);
}

/// Few page headers are longer. One that is costs a page fault.
const longest_header = 256;

/// Whether all of that is in memory, as far as anybody can tell.
pub fn here(file: fs.Mapped, start: usize, stop: usize) bool {
    if (!works) return true;
    const page = std.heap.pageSize();
    const at = std.mem.alignBackward(usize, start, page);
    const end = std.mem.alignForward(usize, stop, page);
    return cached(file.fd orelse -1, at, @intFromPtr(file.bytes.ptr) + at, end - at, page);
}

/// Nobody reads these parts of the file any more: take them out of the mapping. Whoever unmaps all of it does that alone
/// and page by page, while everybody waits. This each worker does for itself. The system keeps the pages, so to read
/// one again is no error, and costs little.
pub fn over(file: fs.Mapped, spans: []const parquet.Span) void {
    if (!works or spans.len == 0) return;
    var from = spans[0].start;
    var to = from;
    for (spans) |span| {
        // Chunks that are near each other go together, and what is between them.
        if (span.start < from or span.start > to + near) {
            drop(file, from, to);
            from = span.start;
            to = span.start;
        }
        to = @max(to, span.start + span.len);
    }
    drop(file, from, to);
}

/// For less than this it isn't worth asking the kernel. In the tests everything is given back that can be.
const least_dropped = if (builtin.is_test) 1 else 128 << 10;
/// What lies between two chunks costs next to nothing if nobody has read it, and one call for both is cheaper than two.
const near = 1 << 20;

fn drop(file: fs.Mapped, start: usize, stop: usize) void {
    const page = std.heap.pageSize();
    const at = std.mem.alignForward(usize, start, page);
    const end = std.mem.alignBackward(usize, @min(stop, file.bytes.len), page);
    if (end <= at or end - at < least_dropped) return;
    counts.add(.dropped);
    _ = std.os.linux.madvise(@constCast(file.bytes.ptr + at), end - at, std.os.linux.MADV.DONTNEED);
}

/// Up to where in the file it was told of. With `early` only as far as there is room.
fn chunk(c: *Coming, file: fs.Mapped, start: usize, stop: usize, early: ?*Count) usize {
    const page = std.heap.pageSize();
    const fd: i32 = file.fd orelse -1;
    var at = std.mem.alignBackward(usize, start, page);
    const end = std.mem.alignForward(usize, stop, page);
    const base = @intFromPtr(file.bytes.ptr);
    const block, const window = c.limits(file);
    while (at < end) {
        const n = @min(block, end - at);
        if (early) |own| {
            if (c.ahead.load(.monotonic) + n > window) return at;
            _ = c.ahead.fetchAdd(n, .monotonic);
            _ = own.fetchAdd(n, .seq_cst);
        }
        willNeed(fd, at, base + at, n);
        counts.addMany(.bytes_told, n);
        at += n;
    }
    return stop;
}

/// The most that the kernel reads for one call, and how much may wait: what the disk takes at once, and no more than a
/// quarter of the memory there is, or it would push out what nobody has read yet. For all files as for the first.
fn limits(c: *Coming, file: fs.Mapped) struct { usize, usize } {
    var known: Limits = @bitCast(c.disk.load(.monotonic));
    if (known.block == 0) {
        // The system opens some twenty files for the answer. All workers come here at once, and one of them asks.
        c.asking.lockUncancelable(io);
        defer c.asking.unlock(io);
        known = @bitCast(c.disk.load(.monotonic));
        if (known.block == 0) {
            known = .of(file);
            c.disk.store(@bitCast(known), .monotonic);
        }
    }
    return .{ @as(usize, known.block) << 12, @as(usize, known.window) << 12 };
}

/// In units of 4 KiB.
const Limits = packed struct(u64) {
    block: u32,
    window: u32,

    fn of(file: fs.Mapped) Limits {
        var block: usize = fs.default_read_ahead;
        var window: usize = system.discoverAvailableMemory(null) / 4;
        if (fs.deviceOf(file.fd, "")) |both| {
            const dev: [2]u32 = .{ @intCast(both >> 32), @truncate(both) };
            block = fs.deviceReadAhead(dev);
            if (fs.deviceQueueBytes(dev)) |queue| window = @min(window, @max(queue, block));
        }
        block = std.mem.alignForward(usize, block, std.heap.pageSize());
        return .{
            .block = std.math.lossyCast(u32, block >> 12),
            .window = std.math.lossyCast(u32, window >> 12),
        };
    }
};

/// Whether every page of the `len` bytes at file offset `off` (mapped at page-aligned `addr`) is in the page cache:
/// `cachestat` through `fd`, else `mincore` on the mapping (no descriptor, or a kernel before 6.5).
fn cached(fd: i32, off: usize, addr: usize, len: usize, page: usize) bool {
    if (fd >= 0) {
        const linux = std.os.linux;
        const range: linux.cache_stat_range = .{ .off = off, .len = len };
        var cs: linux.cache_stat = undefined;
        if (linux.errno(linux.cachestat(fd, &range, &cs, 0)) == .SUCCESS) return cs.cache * page >= len;
    }
    return allResident(addr, len, page);
}

/// Advise the `len` bytes at file offset `off` (mapped at `addr`): `fadvise` through `fd`, else `madvise`. Advisory
/// only: a refusal keeps the ordinary fault path.
fn willNeed(fd: i32, off: usize, addr: usize, len: usize) void {
    const linux = std.os.linux;
    if (fd >= 0 and linux.errno(linux.fadvise(fd, @intCast(off), @intCast(len), linux.POSIX_FADV.WILLNEED)) == .SUCCESS)
        return;
    _ = linux.madvise(@ptrFromInt(addr), len, linux.MADV.WILLNEED);
}

/// Whether every page of the `len` bytes at `addr` (page-aligned) is in the page cache. A failed `mincore` says no.
fn allResident(addr: usize, len: usize, page: usize) bool {
    var vec: [256]u8 = undefined;
    var at = addr;
    const end = addr + len;
    while (at < end) {
        const n = @min(vec.len, (end - at + page - 1) / page);
        const rc = std.os.linux.mincore(@ptrFromInt(at), n * page, &vec);
        if (std.os.linux.errno(rc) != .SUCCESS) return false;
        for (vec[0..n]) |v| if (v & 1 == 0) return false;
        at += n * page;
    }
    return true;
}
