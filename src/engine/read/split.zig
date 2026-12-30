//! Where to divide a large row group, so that several workers can read it. All columns are divided at the same rows.
//!
//! Pages end at other rows in each column, and many writers put a small column into one page, however many rows it has.
//! So a part often begins inside a page. Whoever reads it unpacks that page and passes over the rows before its own,
//! and unpacks the dictionary too, just as the readers of the other parts do. A division is only made where that is
//! little next to the part's own bytes. How many row groups are already enough, and about how many parts to make of
//! them, goes by how many workers there are; the answers stay the same for any number of workers.
//!
//! Only page headers are looked at. Where a chunk isn't in memory each of them would wait for the disk, before anybody
//! has begun to read. So there it is the first page's alone, and the others are taken to be like it. Even those would
//! be a wait for each chunk of the file, one after the other, so the disk is asked for all of them first.
const std = @import("std");
const C = @import("../contract.zig");
const schema = @import("../../core/schema.zig");
const parquet = @import("parquet.zig");
const chosen = @import("chosen.zig");
const Page = @import("feed.zig").Page;
const HybridRleDecoder = @import("../../core/parquet/encoding/hybrid_rle.zig").HybridRleDecoder;
const writers = @import("../../core/parquet/writer_statistics.zig");
const Coming = @import("readahead.zig");
const Mapped = @import("host.zig").Fs.Mapped;
const A = std.mem.Allocator;

const testing = @import("builtin").is_test;
/// For tests: the least work in a part, so that small files are divided too. Null divides nothing.
pub threadlocal var tested: if (testing) ?u64 else void = if (testing) fewest else {};

/// For tests: take no chunk to be in memory.
pub threadlocal var absent: if (testing) bool else void = if (testing) false else {};

pub inline fn allowed() bool {
    return !testing or tested != null;
}

/// How much more than a fair share the slowest worker may get from whole row groups before dividing pays: 3/10 over.
/// 29 or 25 equal row groups on 16 workers sit at 1.10x and 1.28x (stay whole); 24 on 16, 9 on 4, 17 on 8, and any
/// single row group much larger than a worker's share sit at 1.33x or more (divided).
const extra_num = 13;
const extra_den = 10;
/// The least work in a part. On 8 idle cores less than this was the fastest, though all together do more than one would.
const fewest = C.worth_a_worker;
/// About so many parts are made of all that a read has, and at least four per worker on larger machines.
const wanted = 64;
/// Every part begins where a tile does in the row group.
const grid = C.Lease.most_rows;
/// Most grid blocks a row group may allocate work tables for (262,144 × 16,384 = 4.29 billion rows, 2 MiB per list).
/// Larger claims stay undivided so a damaged footer can't allocate gigabytes before a reader checks the pages.
const max_blocks = 1 << 18;
/// Target uncompressed bytes per tile and split step for repeated (list) columns.
const tile_bytes: u64 = 2 << 20;
/// What is done twice may be one part in so many of what is done.
const share = 4;
/// To read and use a value is about as much work as to unpack so many bytes.
const each_value = 4;

/// Whether whole row groups with `weights` (in read order) already spread cleanly across `workers`: true if greedy
/// work-stealing keeps every worker within 3/10 of a fair share.
pub fn enough(workers: usize, weights: []const u64, brief: A) error{OutOfMemory}!bool {
    if (workers <= 1) return true;
    var total: u64 = 0;
    var largest: u64 = 0;
    for (weights) |n| {
        total +|= n;
        largest = @max(largest, n);
    }
    if (total == 0) return true;
    const limit = @as(u128, total) * extra_num;
    // One row group alone exceeds the allowed share.
    if (@as(u128, largest) * workers * extra_den > limit) return false;
    // Even in the worst order a greedy worker starts the last row group when every worker is busy, so its share is at
    // most `(total - largest) / workers + largest`.
    if ((@as(u128, total) + @as(u128, workers - 1) * largest) * extra_den <= limit) return true;
    var stack: [64]u64 = undefined;
    const load = if (workers <= stack.len) stack[0..workers] else try brief.alloc(u64, workers);
    defer if (workers > stack.len) brief.free(load);
    @memset(load, 0);
    for (weights) |n| {
        if (n == 0) continue;
        var least_i: usize = 0;
        for (load[1..], 1..) |v, i| if (v < load[least_i]) {
            least_i = i;
        };
        load[least_i] +|= n;
        if (@as(u128, load[least_i]) * workers * extra_den > limit) return false;
    }
    return true;
}

/// About how much there is to do for the columns that are read of `g`, in bytes to unpack. It doesn't go by what they
/// take once decoded: texts that come as codes are never written out, however long they are.
pub fn work(g: parquet.RowGroup, plan: C.ReadPlan) u64 {
    var n: u64 = 0;
    for (plan.columns, 0..) |slot, i| {
        const id = (slot.physical() orelse continue).id.index();
        if (id >= g.rg.columns.items.len or (g.reads(plan, i) catch null) != i) continue;
        const cm = g.rg.columns.items[id].meta_data orelse continue;
        n +|= std.math.lossyCast(u64, cm.total_uncompressed_size) +| g.segment.rows *| each_value;
    }
    return n;
}

/// Tile and split grid in rows: `grid` for ordinary columns, and a power of two targeting `tile_bytes` for lists.
pub fn gridFor(has_list: bool, rows: usize, unpacked: u64) usize {
    if (!has_list or rows == 0 or unpacked == 0) return grid;
    const target = std.math.cast(usize, @max(1, tile_bytes / @max(1, unpacked / rows))) orelse return grid;
    return if (target >= grid) grid else @as(usize, 1) << @intCast(std.math.log2_int(usize, target));
}

/// Split grid in rows: `gridFor` for lists and large flat groups, and byte-sized for wide flat groups under `2 * grid`.
pub fn stepFor(has_list: bool, rows: usize, unpacked: u64) usize {
    return gridFor(has_list or rows < 2 * grid, rows, unpacked);
}

/// Whether `plan` actually reads any repeated (list) column of `meta`.
pub fn readsList(plan: C.ReadPlan, meta: *const schema.FileMetaData) bool {
    for (plan.columns) |slot| {
        const own = slot.physical() orelse continue;
        if (std.mem.indexOfScalar(C.ColumnId, plan.unread, own.id) != null) continue;
        if (meta.storedLevels(.of(own.id.index()))) |lv| if (lv.max_rep > 0) return true;
    }
    return false;
}

/// The most parts that `rows` rows can be divided into.
pub fn most(rows: usize, step: usize) usize {
    return @max(1, std.math.divCeil(usize, rows, step) catch std.math.maxInt(usize));
}

/// Grid blocks for a row group of `rows` rows at `step`, or null if the claim is too large to divide.
fn blocksOf(rows: usize, step: usize) ?usize {
    const n = most(rows, step);
    return if (n <= max_blocks) n else null;
}

/// Whether so many rows can be divided at all.
pub fn isLarge(rows: usize, step: usize) bool {
    return rows >= 2 * step;
}

/// The least work in a part, if the row groups of the read have `all` and `workers` share them.
pub fn least(all: u64, workers: usize) u64 {
    return @max(if (testing) tested.? else fewest, all / @max(wanted, 4 *| workers));
}

/// Whether so much work is enough for two parts, whatever else there is to read.
pub fn isWork(n: u64) bool {
    return n >= 2 * least(0, 1);
}

/// Ask the disk for the page headers of `g` that `starts` and `Some` look at, where a chunk isn't in memory: that of
/// the dictionary, and that of the first page behind it.
pub fn tell(g: parquet.RowGroup, mapped: Mapped, plan: C.ReadPlan) void {
    for (0..plan.columns.len) |i| {
        const span = (g.chunk(plan, i, mapped.bytes.len) catch return) orelse continue;
        Coming.header(mapped, span.start);
        const cm = g.rg.columns.items[plan.columns[i].physical().?.id.index()].meta_data.?;
        const first = std.math.cast(usize, cm.data_page_offset) orelse continue;
        if (first > span.start and first - span.start < span.len) Coming.header(mapped, first);
    }
}

/// The rows that the parts of `g` begin with, without row 0. None if it is better read whole, or if a page header can't
/// be read: what is the matter with it is said by whoever gets there. `bytes` is the file, and `each` the least
/// work in a part.
pub fn starts(
    a: A,
    brief: A,
    g: parquet.RowGroup,
    bytes: []const u8,
    mapped: ?Mapped,
    plan: C.ReadPlan,
    each: u64,
    step: usize,
) error{OutOfMemory}![]const usize {
    const rows = g.segment.rows;
    const all = work(g, plan);
    if (!isLarge(rows, step) or all < 2 * each) return &.{};
    const blocks = blocksOf(rows, step) orelse return &.{};
    // What has to be unpacked again to begin with a row, for each multiple of `step`.
    const again = try brief.alloc(u64, blocks);
    defer brief.free(again);
    @memset(again, 0);
    for (0..plan.columns.len) |i| {
        const span = (g.chunk(plan, i, bytes.len) catch return &.{}) orelse continue;
        const col_chunk = g.rg.columns.items[plan.columns[i].physical().?.id.index()];
        const cm = &col_chunk.meta_data.?;
        const list = if ((g.meta.storedLevels(cm.leaf) orelse return &.{}).max_rep > 0) cm else null;
        const there = !(testing and absent) and (mapped == null or if (list == null)
            Coming.here(mapped.?, span.start, span.start + span.len)
        else
            Some.isHere(mapped.?, span));
        if (plan.pruning == .full and (list != null or !there) and
            try walkIndex(brief, g, col_chunk, span, bytes, step, again, there, list != null))
            continue;
        if (plan.pruning == .full and list != null and there and
            (col_chunk.offset_index_offset == null or !writers.keepsListsWhole(g.meta.created_by)))
        {
            if (walkV2(brief, col_chunk, span, bytes, rows, step, again) catch |err| switch (err) {
                error.OutOfMemory => return error.OutOfMemory,
                error.InvalidV2 => return &.{},
            }) continue;
        }
        walk(bytes[span.start..][0..span.len], rows, step, again, there, list) catch return &.{};
    }
    var out: std.ArrayList(usize) = .empty;
    const size: Size = .{ .rows = rows, .work = all, .step = step };
    var from: usize = 0;
    var rem: usize = if (step < grid) @min(rows / step, std.math.cast(usize, all / each) orelse rows / step) else 0;
    while (true) {
        const min_n = size.rowsOf(each, if (from == 0) 0 else again[from / step]);
        const avg = if (rem > 1) (rows - from) / rem else 0;
        const n = if (rem > 1 and min_n <= avg + step) @max(step, (avg + step / 2) / step * step) else min_n;
        if (n >= rows - from) break;
        // Of the next few places the one that costs least, or else the first one after them that isn't too dear.
        const near = from + n + n / 2;
        var best: ?usize = null;
        var to = from + n;
        while (to < rows) : (to += step) {
            if (to > near and best != null) break;
            const pad: usize = if (rem > 1 and share *| again[to / step] <= each) step else 0;
            if (size.rowsOf(each, again[to / step]) > rows - to + pad) continue;
            if (best == null or again[to / step] < again[best.? / step]) best = to;
        }
        from = best orelse break;
        try out.append(a, from);
        if (rem > 0) rem -= 1;
    }
    return out.items;
}

const Size = struct {
    rows: usize,
    work: u64,
    step: usize = grid,

    /// How many rows a part has at least, if it begins with unpacking `again` bytes: a multiple of `step`.
    fn rowsOf(s: Size, each: u64, again: u64) usize {
        const bytes: u128 = @max(each, share *| again);
        const n = std.math.lossyCast(usize, bytes * s.rows / s.work);
        return std.mem.alignForward(usize, @min(@max(n, 1), s.rows), s.step);
    }
};

fn walkIndex(
    brief: A,
    g: parquet.RowGroup,
    chunk: schema.ColumnChunk,
    span: parquet.Span,
    bytes: []const u8,
    step: usize,
    again: []u64,
    all: bool,
    is_list: bool,
) error{OutOfMemory}!bool {
    var idx: std.heap.ArenaAllocator = .init(brief);
    defer idx.deinit();
    const file: parquet.Parts = .{ .spans = &.{}, .bytes = &.{}, .fallback = bytes };
    const pages = (chosen.pagesOf(idx.allocator(), g, chunk, span, file, true) catch |err|
        return if (err == error.OutOfMemory) error.OutOfMemory else false) orelse return false;
    const dict_len = pages[0].start - span.start;
    var dictionary: u64 = 0;
    if (dict_len > 0) {
        const dp = Page.read(bytes[span.start..][0..dict_len]) catch return false;
        if (!dp.dictionary or dp.size != dict_len) return false;
        dictionary = dp.unpacked;
    }
    if (all) for (pages) |pg| {
        const hdr = Page.read(bytes[pg.start..][0..pg.len]) catch return false;
        if (hdr.size != pg.len or hdr.dictionary) return false;
        if (is_list) {
            if (hdr.v2 and (hdr.rows != pg.rows or (hdr.values > 0 and
                !v2StartsNewRow(bytes[pg.start + hdr.header ..][0 .. pg.len - hdr.header], hdr.rep_len))))
                return false;
        } else if (!hdr.flat or hdr.rows != pg.rows) return false;
    };
    addPageWork(pages, &chunk.meta_data.?, dict_len, dictionary, step, again);
    return true;
}

fn addPageWork(pages: []const chosen.Located, cm: *const schema.ColumnMetaData, dict_len: usize,
    dictionary: u64, step: usize, again: []u64) void {
    const data_comp = std.math.lossyCast(u64, cm.total_compressed_size) -| dict_len;
    const data_unp = std.math.lossyCast(u64, cm.total_uncompressed_size) -| dictionary;
    var row: usize = 0;
    for (pages) |pg| {
        const end = row + pg.rows;
        const unp: u64 = if (data_comp > 0) @intCast(@as(u128, data_unp) * pg.len / data_comp) else 0;
        var at = std.mem.alignForward(usize, row + 1, step);
        while (at < end) : (at += step) again[at / step] +|= unp;
        row = end;
    }
    if (dictionary > 0) for (again) |*one| {
        one.* +|= dictionary;
    };
}

fn v2StartsNewRow(after_header: []const u8, rep_len: usize) bool {
    if (rep_len > after_header.len) return false;
    var d = HybridRleDecoder.init(after_header[0..rep_len], 1);
    var first: [1]u32 = undefined;
    return (d.decode(&first) catch return false) == 1 and first[0] == 0;
}

/// Count rows from a V2 list page's uncompressed repetition levels (`max_rep == 1`). Null if malformed or truncated.
fn v2RepRows(bytes: []const u8, values: usize) ?usize {
    if (values == 0) return 0;
    var d = HybridRleDecoder.init(bytes, 1);
    var left, var rows: usize, var first = .{ values, 0, true };
    while (left > 0) : (first = false) {
        if (d.takeRleRun(left) catch return null) |run| {
            if (run.value > 1 or (first and run.value != 0)) return null;
            if (run.value == 0) rows += run.count;
            left -= run.count;
            continue;
        }
        const take = @min(left, d.packedLeft());
        const nbytes = (take + 7) / 8;
        if (take == 0 or nbytes > d.bytes.len - d.pos) return null;
        const slice = d.bytes[d.pos..][0..nbytes];
        if (first and (slice[0] & 1) != 0) return null;
        for (slice[0 .. take / 8]) |b| rows += @popCount(~b);
        if (take % 8 > 0) rows += @popCount((~slice[take / 8]) & ((@as(u8, 1) << @intCast(take % 8)) - 1));
        d.pos += nbytes;
        d.remaining_in_run -= nbytes * 8;
        left -= take;
    }
    return rows;
}

/// Locate V2 data pages of a list chunk without an `OffsetIndex`, proving every page's row count from `rep_levels`.
pub fn v2Pages(
    a: A,
    chunk: []const u8,
    span_start: usize,
    rows: usize,
) error{ OutOfMemory, InvalidV2 }!?[]chosen.Located {
    var out: std.ArrayList(chosen.Located) = .empty;
    errdefer out.deinit(a);
    var off: usize, var sum_rows: usize, var saw_dict = .{ 0, 0, false };
    while (off < chunk.len) {
        const rest = chunk[off..];
        const pg = Page.read(rest) catch return if (out.items.len > 0) error.InvalidV2 else null;
        if (pg.size == 0 or pg.size > rest.len) return if (out.items.len > 0) error.InvalidV2 else null;
        if (pg.dictionary) {
            if (saw_dict or out.items.len > 0) return error.InvalidV2;
            saw_dict = true;
            off += pg.size;
            continue;
        }
        if (!pg.v2) return null;
        if (v2RepRows(rest[pg.header..][0..pg.rep_len], pg.values) != pg.rows) return error.InvalidV2;
        sum_rows = std.math.add(usize, sum_rows, pg.rows) catch return error.InvalidV2;
        try out.append(a, .{ .start = span_start + off, .len = pg.size, .rows = pg.rows, .fetched = true });
        off += pg.size;
    }
    if (out.items.len == 0 or sum_rows != rows) return error.InvalidV2;
    return try out.toOwnedSlice(a);
}

fn walkV2(brief: A, chunk: schema.ColumnChunk, span: parquet.Span, bytes: []const u8,
    rows: usize, step: usize, again: []u64) error{ OutOfMemory, InvalidV2 }!bool {
    var arena: std.heap.ArenaAllocator = .init(brief);
    defer arena.deinit();
    const raw = bytes[span.start..][0..span.len];
    const pages = (try v2Pages(arena.allocator(), raw, span.start, rows)) orelse return false;
    const dict_len = pages[0].start - span.start;
    const dictionary: u64 = if (dict_len > 0)
        (Page.read(raw[0..dict_len]) catch return error.InvalidV2).unpacked
    else
        0;
    addPageWork(pages, &chunk.meta_data.?, dict_len, dictionary, step, again);
    return true;
}

/// Add what a column's chunk costs again at each of the places. Without `all` only its first page of values is looked at.
fn walk(chunk: []const u8, rows: usize, step: usize, again: []u64, all: bool, cm: ?*const schema.ColumnMetaData) !void {
    var rest = chunk;
    var row: usize = 0;
    var dictionary: u64 = 0;
    var slow: u64 = 0;
    var max_slow: u64 = 0;
    while (if (cm != null) rest.len > 0 else row < rows) {
        const page = try Page.read(rest);
        if (page.size == 0 or page.size > rest.len) return error.BadPageHeader;
        rest = rest[page.size..];
        if (page.dictionary) {
            dictionary = page.unpacked;
            continue;
        }
        if (cm) |l| {
            if (l.codec != .UNCOMPRESSED or !page.raw) {
                slow +|= page.unpacked;
                max_slow = @max(max_slow, page.unpacked);
            }
            if (!all) break;
            continue;
        }
        if (page.rows > rows - row) return error.BadPageHeader;
        if (!all and page.rows > 0) {
            for (again, 0..) |*one, i| {
                if (i * step % page.rows != 0) one.* +|= page.unpacked;
            }
            break;
        }
        const end = row + page.rows;
        var at = std.mem.alignForward(usize, row + 1, step);
        while (at < end) : (at += step) again[at / step] +|= page.unpacked;
        row = end;
    }
    if (cm) |l| if (slow > 0) for (again[1..], 1..) |*one, i| {
        const est = if (all) slow else std.math.lossyCast(u64, l.total_uncompressed_size);
        one.* +|= @max(max_slow, @as(u64, @intCast(@as(u128, est) * (i * step) / rows)));
    };
    for (again) |*one| one.* +|= dictionary;
}

/// What there is to do in a row group of which only some rows are wanted, and those are known. Only the pages that have
/// one are unpacked.
pub const Some = struct {
    /// The bytes of the pages whose first wanted row is behind each multiple of `grid`, up to the next one.
    begun: []u64,
    /// The bytes that are unpacked again to begin there: of the pages with wanted rows on both sides.
    again: []u64,

    /// `places` are theirs, ascending, `before` rows more in each. Null if a page header can't be read:
    /// what is the matter with it is said by whoever gets there. `a` is for both lists.
    pub fn of(
        a: A,
        g: parquet.RowGroup,
        bytes: []const u8,
        mapped: ?Mapped,
        plan: C.ReadPlan,
        places: []const i64,
        before: i64,
    ) error{OutOfMemory}!?Some {
        if (readsList(plan, g.meta)) return null;
        const n = blocksOf(g.segment.rows, grid) orelse return null;
        const s: Some = .{ .begun = try a.alloc(u64, n), .again = try a.alloc(u64, n) };
        @memset(s.begun, 0);
        @memset(s.again, 0);
        for (0..plan.columns.len) |i| {
            const span = (g.chunk(plan, i, bytes.len) catch return null) orelse continue;
            const there = !(testing and absent) and (mapped == null or isHere(mapped.?, span));
            s.add(bytes[span.start..][0..span.len], g.segment.rows, places, before, there) catch return null;
        }
        return s;
    }

    /// Whether a chunk is in memory, by its two ends: to ask about all of it takes long if it is large.
    fn isHere(mapped: Mapped, span: parquet.Span) bool {
        const end = span.start + span.len;
        const some = @min(span.len, 64 << 10);
        return Coming.here(mapped, span.start, span.start + some) and Coming.here(mapped, end - some, end);
    }

    /// The same as `walk`, for the pages of the wanted rows.
    fn add(s: Some, chunk: []const u8, rows: usize, places: []const i64, before: i64, all: bool) !void {
        var rest = chunk;
        var row: usize = 0;
        var next: usize = 0;
        var dictionary: u64 = 0;
        var like: ?Page = null;
        while (next < places.len) {
            const page = like orelse try Page.read(rest);
            if (like == null) {
                if (page.size > rest.len) return error.BadPageHeader;
                rest = rest[page.size..];
                if (page.dictionary) {
                    dictionary = page.unpacked;
                    continue;
                }
                if (page.rows > rows - row) return error.BadPageHeader;
                if (!all and page.rows > 0) like = page;
            }
            row += page.rows;
            const first = next;
            while (next < places.len and places[next] - before < row) next += 1;
            if (next > first) s.between(places[first] - before, places[next - 1] - before, page.unpacked);
        }
        if (dictionary > 0) s.between(places[0] - before, places[places.len - 1] - before, dictionary);
    }

    /// So many bytes are for the wanted rows from `first` to `last`.
    fn between(s: Some, first: i64, last: i64, bytes: u64) void {
        const from = @as(usize, @intCast(first)) / grid;
        s.begun[from] +|= bytes;
        for (s.again[from + 1 .. @as(usize, @intCast(last)) / grid + 1]) |*one| one.* +|= bytes;
    }

    pub fn work(s: Some) u64 {
        var n: u64 = 0;
        for (s.begun) |one| n +|= one;
        return n;
    }

    /// See `split.starts`.
    pub fn starts(s: Some, a: A, each: u64) error{OutOfMemory}![]const usize {
        var out: std.ArrayList(usize) = .empty;
        var left = s.work();
        var own: u64 = 0;
        // What this part has to unpack again.
        var twice: u64 = 0;
        for (s.begun, s.again, 0..) |begun, again, i| {
            const enough_here = own +| twice >= @max(each, share *| twice);
            if (i > 0 and enough_here and left +| again >= @max(each, share *| again)) {
                try out.append(a, i * grid);
                own = 0;
                twice = again;
            }
            own +|= begun;
            left -|= begun;
        }
        return out.items;
    }
};

const t = std.testing;

test "engine read: a row group with some wanted rows is divided where the work for them is" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // Nothing in the first half, then the same for each multiple.
    var begun: [8]u64 = .{ 0, 0, 0, 0, 10, 10, 10, 10 };
    var again: [8]u64 = @splat(0);
    const s: Some = .{ .begun = &begun, .again = &again };
    try t.expectEqual(40, s.work());
    try t.expectEqualSlices(usize, &.{ 5 * grid, 6 * grid, 7 * grid }, try s.starts(a, 10));
    try t.expectEqualSlices(usize, &.{6 * grid}, try s.starts(a, 20));
    try t.expectEqualSlices(usize, &.{}, try s.starts(a, 21));
    // To begin at the sixth costs too much again, so the part before it goes on.
    again[6] = 8;
    try t.expectEqualSlices(usize, &.{ 5 * grid, 7 * grid }, try s.starts(a, 10));
    // A page of 10 bytes whose rows reach from the first place to the third.
    begun = @splat(0);
    again = @splat(0);
    s.between(5, 2 * grid, 10);
    try t.expectEqualSlices(u64, &.{ 10, 0, 0, 0, 0, 0, 0, 0 }, &begun);
    try t.expectEqualSlices(u64, &.{ 0, 10, 10, 0, 0, 0, 0, 0 }, &again);
}

fn sizesOf(rows: usize, all: u64) Size {
    return .{ .rows = rows, .work = all };
}

test "engine read: a part has at least its work, and more if much is unpacked again" {
    const size = sizesOf(1 << 20, 64 << 20); // 64 bytes a row
    try t.expectEqual(32 << 10, size.rowsOf(2 << 20, 0));
    try t.expectEqual(32 << 10, size.rowsOf(2 << 20, 512 << 10));
    try t.expectEqual(64 << 10, size.rowsOf(2 << 20, 1 << 20));
    try t.expectEqual(grid, size.rowsOf(1, 0));
    try t.expectEqual(1 << 20, size.rowsOf(2 << 20, 1 << 40));
}

test "engine read: how many parts there can be" {
    try t.expectEqual(1, most(0, grid));
    try t.expectEqual(1, most(grid, grid));
    try t.expectEqual(2, most(grid + 1, grid));
    try t.expectEqual(@as(?usize, max_blocks), blocksOf(max_blocks * grid, grid));
    try t.expectEqual(@as(?usize, null), blocksOf(max_blocks * grid + 1, grid));
    try t.expectEqual(@as(?usize, null), blocksOf(1 << 53, grid));
    try t.expectEqual(@as(?usize, max_blocks), blocksOf(max_blocks * 256, 256));
    try t.expectEqual(@as(?usize, null), blocksOf(max_blocks * 256 + 1, 256));
    try t.expectEqual(@as(?usize, null), blocksOf(max_blocks + 1, 1));
    try t.expectEqual(@as(?usize, null), blocksOf(1 << 53, 1));
    const eq = struct {
        fn ok(workers: usize, groups: usize) !bool {
            const w = try t.allocator.alloc(u64, groups);
            defer t.allocator.free(w);
            @memset(w, 1_000_000);
            return enough(workers, w, t.allocator);
        }
    }.ok;
    try t.expect(try eq(1, 1));
    try t.expect(!try eq(4, 9));
    try t.expect(try eq(4, 10));
    try t.expect(!try eq(8, 17));
    try t.expect(try eq(8, 25));
    try t.expect(try eq(16, 16));
    try t.expect(!try eq(16, 17));
    try t.expect(!try eq(16, 24));
    try t.expect(try eq(16, 25));
    try t.expect(try eq(16, 29));
    try t.expect(!try eq(32, 33));
    // Many tiny row groups beside one large one must still divide.
    var uneven: [201]u64 = @splat(1000);
    uneven[200] = 12_000_000;
    try t.expect(!try enough(16, &uneven, t.allocator));
    try t.expect(!try enough(16, uneven[176..], t.allocator));
    try t.expect(!try enough(16, uneven[169..], t.allocator));
}

test "engine read: gridFor and walkList size list work by bytes" {
    try t.expectEqual(grid, gridFor(false, 31_747, 196 << 20));
    try t.expectEqual(grid, stepFor(false, 32_768, 196 << 20));
    try t.expectEqual(@as(usize, 256), stepFor(false, 20_000, 80 << 20));
    try t.expectEqual(grid, gridFor(true, 0, 196 << 20));
    try t.expectEqual(grid, gridFor(true, 31_747, 0));
    try t.expectEqual(grid, gridFor(true, 10_000, 1 << 20)); // ~100 B/row stays on default grid
    try t.expectEqual(@as(usize, 256), gridFor(true, 31_747, 196 << 20)); // ~6 KiB/row
    try t.expectEqual(@as(usize, 1024), gridFor(true, 200_000, 320 << 20)); // ~1.6 KiB/row
    try t.expectEqual(@as(usize, 1), gridFor(true, 2, 16 << 20)); // > 2 MiB/row clamps to 1

    const mk = struct {
        fn push(out: *std.ArrayList(u8), a: A, ty: schema.PageType, enc: schema.Encoding, unp: i32, cmp: i32) !void {
            const h: schema.PageHeader = .{
                .type = ty,
                .uncompressed_page_size = unp,
                .compressed_page_size = cmp,
                .crc = null,
                .dictionary_page_header = if (ty == .DICTIONARY_PAGE)
                    .{ .num_values = 4, .encoding = .PLAIN, .is_sorted = null }
                else
                    null,
                .data_page_header = if (ty == .DATA_PAGE) .{
                    .num_values = 100,
                    .encoding = enc,
                    .definition_level_encoding = .RLE,
                    .repetition_level_encoding = .RLE,
                } else null,
                .data_page_header_v2 = null,
            };
            const thrift = @import("../../core/thrift.zig");
            var w: thrift.Writer = .init(a);
            defer w.deinit();
            try h.write(&w);
            try out.appendSlice(a, w.buffer.items);
            try out.appendNTimes(a, 0, @intCast(cmp));
        }
    }.push;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const cm = struct {
        fn of(codec: schema.CompressionCodec, unp: i64) schema.ColumnMetaData {
            return .{
                .type = .FLOAT,
                .encodings = .empty,
                .path_in_schema = .empty,
                .codec = codec,
                .num_values = 0,
                .total_uncompressed_size = unp,
                .total_compressed_size = unp,
                .data_page_offset = 0,
                .index_page_offset = null,
                .dictionary_page_offset = null,
            };
        }
    }.of;

    // Uncompressed PLAIN list charges 0 again.
    var plain: std.ArrayList(u8) = .empty;
    try mk(&plain, a, .DATA_PAGE, .PLAIN, 1000, 1000);
    var again: [4]u64 = @splat(0);
    const plain_cm = cm(.UNCOMPRESSED, 1000);
    try walk(plain.items, 1024, 256, &again, true, &plain_cm);
    try t.expectEqualSlices(u64, &.{ 0, 0, 0, 0 }, &again);

    // Dict + one RLE_DICTIONARY page + PLAIN pages charges dict + only that slow page.
    var mixed: std.ArrayList(u8) = .empty;
    try mk(&mixed, a, .DICTIONARY_PAGE, .PLAIN, 100, 100);
    try mk(&mixed, a, .DATA_PAGE, .RLE_DICTIONARY, 200, 200);
    try mk(&mixed, a, .DATA_PAGE, .PLAIN, 1000, 1000);
    again = @splat(0);
    const mixed_cm = cm(.UNCOMPRESSED, 1200);
    try walk(mixed.items, 1024, 256, &again, true, &mixed_cm);
    try t.expectEqualSlices(u64, &.{ 100, 300, 300, 300 }, &again);

    // Compressed 1-page charges max_slow (1000) across interior split points.
    again = @splat(0);
    const snappy_cm = cm(.SNAPPY, 1000);
    try walk(plain.items, 1024, 256, &again, true, &snappy_cm);
    try t.expectEqualSlices(u64, &.{ 0, 1000, 1000, 1000 }, &again);

    // Non-PLAIN encoding when !all falls back to total_unpacked prefix.
    again = @splat(0);
    try walk(mixed.items, 1024, 256, &again, false, &mixed_cm);
    try t.expectEqualSlices(u64, &.{ 100, 400, 700, 1000 }, &again);

    // Damaged header size returns BadPageHeader.
    var bad: std.ArrayList(u8) = .empty;
    try mk(&bad, a, .DATA_PAGE, .PLAIN, 50, 50);
    const bad_cm = cm(.UNCOMPRESSED, 50);
    try t.expectError(error.BadPageHeader, walk(bad.items[0 .. bad.items.len - 1], 1024, 256, &again, true, &bad_cm));
}

test "engine read: v2RepRows counts rows from RLE and bit-packed repetition levels" {
    try t.expectEqual(@as(?usize, 0), v2RepRows(&.{}, 0));
    try t.expectEqual(@as(?usize, 5), v2RepRows(&.{ 10, 0 }, 5)); // RLE 5x0
    try t.expectEqual(@as(?usize, 2), v2RepRows(&.{ 2, 0, 8, 1, 2, 0, 4, 1 }, 8)); // 0,1,1,1,1,0,1,1
    try t.expectEqual(@as(?usize, null), v2RepRows(&.{ 2, 1 }, 1)); // leading rep == 1
    try t.expectEqual(@as(?usize, null), v2RepRows(&.{ 2, 2 }, 1)); // rep > 1
    try t.expectEqual(@as(?usize, 2), v2RepRows(&.{ 3, 0b1111_0110 }, 5)); // low 5 bits: 0,1,1,0,1 (padding ignored)
    try t.expectEqual(@as(?usize, null), v2RepRows(&.{ 3, 0b0000_0001 }, 5)); // bit-packed leading rep == 1
    try t.expectEqual(@as(?usize, null), v2RepRows(&.{3}, 5)); // truncated bit-packed byte
    try t.expectEqual(@as(?usize, null), v2RepRows(&.{ 2, 0 }, 2)); // truncated stream
}
