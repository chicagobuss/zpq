//! Which pages of a row group to fetch from a store, where its page index says that the cuts leave no row of the
//! others.
//!
//! A page that isn't fetched keeps its place in the chunk: a header alone stands for it, with the number of its rows.
//! The column's reader passes over it by that, as it does over any page without a wanted row, and could not open it.
//!
//! The index is used only if it came along with the footer, so it never costs a request. What it says of each page that
//! was fetched has to agree with that page's own header (`agrees`). If it doesn't, the row group is fetched whole.
const std = @import("std");
const C = @import("../contract.zig");
const parquet = @import("parquet.zig");
const page_index = @import("pages.zig");
const Object = @import("object.zig").Object;
const Page = @import("feed.zig").Page;
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const stats = @import("../../core/parquet/statistics.zig");
const writers = @import("../../core/parquet/writer_statistics.zig");
const More = @import("../../core/parquet/page.zig").PageReader.More;
const counts = @import("counts.zig");
const testing = @import("builtin").is_test;
const A = std.mem.Allocator;

/// To leave out fewer bytes than this in a row isn't worth a request more: they are hardly slower to come than one.
const least = 64 << 10;
/// For the tests, whose files are small. With the most there is, everything is fetched whole.
pub threadlocal var least_here: if (testing) usize else void = if (testing) least else {};

/// Whether to look at the pages of a row group. Where a filter's values lie anywhere, that spares nothing in any row
/// group, and no footer says so. After some for nothing only one in several is looked at, until one spares something.
pub const Looks = struct {
    /// So many bytes may still be kept about pages. They are kept until the last row group is read, and a file can have
    /// millions of pages. Once one row group finds no room, the ones after it are fetched whole.
    room: usize,
    for_nothing: u8 = 0,
    without: u8 = 0,

    const enough = 4;
    const pause = 15;

    /// With `bytes` of memory for all that the reader does.
    pub fn within(bytes: usize) Looks {
        return .{ .room = bytes / 32 };
    }

    fn another(l: *Looks) bool {
        if (l.room == 0) return false;
        if (l.without == 0) return true;
        l.without -= 1;
        return false;
    }

    fn found(l: *Looks, any: bool) void {
        l.for_nothing = if (any) 0 else @min(enough, l.for_nothing + 1);
        if (l.for_nothing == enough) l.without = pause;
    }

    fn keep(l: *Looks, bytes: usize) bool {
        const fits = bytes <= l.room;
        l.room = if (fits) l.room - bytes else 0;
        return fits;
    }
};

test "engine read: pages that spare nothing are looked at in fewer row groups" {
    const t = std.testing;
    var l: Looks = .within(1 << 20);
    var looked: usize = 0;
    for (0..4 + 16 * 10) |_| if (l.another()) {
        looked += 1;
        l.found(false);
    };
    try t.expectEqual(4 + 10, looked);
    while (!l.another()) {}
    l.found(true);
    for (0..100) |_| {
        try t.expect(l.another());
        l.found(true);
    }
    try t.expect(l.keep(32 << 10) and !l.another());
}

pub inline fn fewest() usize {
    return if (testing) least_here else least;
}

pub const Chosen = struct {
    /// The rows that no tile has. Every page that isn't fetched lies in one of these.
    out: []const page_index.Range,
    /// For each slot of the plan. Null if it reads no chunk, or a whole one that ruled out nothing.
    chunks: []const ?Chunk,
    /// What to fetch, by offset, and what that would be without an index.
    spans: []const parquet.Span,
    whole: []const parquet.Span,

    /// Whether no page can have a wanted row, nor is there a dictionary. Then nothing is asked for, and the answer is
    /// that of the object whose footer was read, as where the footer alone rules out a row group.
    pub fn nothing(c: Chosen) bool {
        return c.spans.len == 0;
    }

    /// Whether every page in `file` is where the index has it, and has as many rows as the index says.
    pub fn agrees(c: Chosen, file: parquet.Parts) bool {
        for (c.chunks) |chunk| if (chunk) |one| if (!one.agrees(file)) return false;
        return true;
    }
};

pub const Located = struct { start: usize, len: usize, rows: usize, fetched: bool };

pub const Chunk = struct {
    start: usize,
    /// The size of the dictionary page. It is always fetched.
    dictionary: usize,
    pages: []const Located,
    /// Whether a page is left out. If not, the chunk is read as any other, and `pages` is there for `agrees` alone.
    parted: bool = true,
    list: bool = false,

    pub fn pageRows(c: Chunk, a: A) ![]const usize {
        const out = try a.alloc(usize, c.pages.len);
        for (out, c.pages) |*dst, one| dst.* = one.rows;
        return out;
    }

    fn agrees(c: Chunk, file: parquet.Parts) bool {
        if (c.dictionary > 0) {
            const page = pageAt(file, c.start, c.dictionary) orelse return false;
            if (!page.dictionary) return false;
        }
        for (c.pages) |one| if (one.fetched) {
            const page = pageAt(file, one.start, one.len) orelse return false;
            if (page.dictionary) return false;
            if (!c.list) {
                if (!page.flat or page.rows != one.rows) return false;
            } else if (page.v2 and page.rows != one.rows) return false;
        };
        return true;
    }

    fn pageAt(file: parquet.Parts, start: usize, len: usize) ?Page {
        const page = Page.read(file.get(.{ .start = start, .len = len }) catch return null) catch return null;
        return if (page.size == len) page else null;
    }

    /// The chunk as its reader sees it. `a` has to live as long as that does.
    pub fn source(c: Chunk, a: A, file: parquet.Parts) !More {
        var runs: std.ArrayList(Run) = .empty;
        var at: usize = 0;
        var i: usize = 0;
        if (c.dictionary > 0) {
            try runs.append(a, .{ .at = 0, .bytes = try file.get(.{ .start = c.start, .len = c.dictionary }) });
            at = c.dictionary;
        }
        while (i < c.pages.len) {
            const first = c.pages[i];
            var bytes: []const u8 = undefined;
            if (first.fetched) {
                var len: usize = 0;
                while (i < c.pages.len and c.pages[i].fetched) : (i += 1) len += c.pages[i].len;
                bytes = try file.get(.{ .start = first.start, .len = len });
            } else {
                var headers: thrift.Writer = .init(a);
                while (i < c.pages.len and !c.pages[i].fetched) : (i += 1) try standIn(c.pages[i].rows).write(&headers);
                bytes = headers.bytes();
            }
            try runs.append(a, .{ .at = at, .bytes = bytes });
            at += bytes.len;
        }
        const own = try a.create(Runs);
        own.* = .{ .all = runs.items };
        return .{ .ctx = own, .len = at, .get = Runs.get };
    }
};

/// No data page is written in this encoding, so whoever tries to open it fails, and never takes it for an empty one.
fn standIn(rows: usize) schema.PageHeader {
    return .{
        .type = .DATA_PAGE_V2,
        .uncompressed_page_size = 0,
        .compressed_page_size = 0,
        .crc = null,
        .dictionary_page_header = null,
        .data_page_header = null,
        .data_page_header_v2 = .{
            .num_values = @intCast(rows),
            .num_nulls = 0,
            .num_rows = @intCast(rows),
            .encoding = .BIT_PACKED,
            .definition_levels_byte_length = 0,
            .repetition_levels_byte_length = 0,
            .is_compressed = false,
        },
    };
}

/// Bytes that follow one another in what the reader sees, and lie apart in memory. Each begins and ends with a page.
const Run = struct { at: usize, bytes: []const u8 };
const Runs = struct {
    all: []const Run,

    fn get(ctx: *anyopaque, pos: usize) error{ PageNotFetched, OutOfMemory }![]const u8 {
        const r: *const Runs = @ptrCast(@alignCast(ctx));
        const next = std.sort.upperBound(Run, r.all, pos, struct {
            fn before(at: usize, run: Run) std.math.Order {
                return std.math.order(at, run.at);
            }
        }.before);
        const run = r.all[next - 1];
        return run.bytes[pos - run.at ..];
    }
};

/// Null if all of it has to be fetched as ever. What lasts comes from `a`.
pub fn choose(
    a: A,
    brief: A,
    g: parquet.RowGroup,
    plan: C.ReadPlan,
    cuts: []const C.Cut,
    object: *const Object,
    looks: *Looks,
) !?Chosen {
    // A copy takes all pages as they are.
    if (plan.pruning != .full or plan.mode == .raw or g.passed != null or g.size() < 2 *| fewest()) return null;
    const kept = object.kept orelse return null;
    var tail: Tail = .{ .a = brief, .kept = kept };
    for (cuts) |cut| if (cut == .column) {
        const id = cut.column.id.index();
        if (id >= g.rg.columns.items.len) continue;
        const chunk = g.rg.columns.items[id];
        try tail.add(chunk.column_index_offset, chunk.column_index_length);
        try tail.add(chunk.offset_index_offset, chunk.offset_index_length);
    };
    const wanted: ?[]const i64 = for (cuts) |cut| {
        if (cut == .positions) break cut.positions;
    } else null;
    if (wanted == null and tail.spans.items.len == 0 or !looks.another()) return null;
    const out = if (wanted) |all|
        try page_index.between(brief, all, g.segment.first orelse return null, g.segment.rows)
    else
        try page_index.ruledOut(brief, brief, g, tail.parts(), cuts, null);
    looks.found(out.len > 0);
    if (out.len == 0) return null;

    // What rules out rows has to be compared with its own pages. Whoever isn't read has none here.
    for (cuts) |cut| if (page_index.asks(cut)) {
        for (plan.columns) |slot| {
            if (slot.reads(cut.column.id)) break;
        } else if (try page_index.rulesOut(brief, g, tail.parts(), cut.column.id, cuts)) return null;
    };
    return selectWithTail(a, brief, g, plan, cuts, out, object, &tail, looks, fewest());
}

/// Select payload pages overlapping rows outside `out`, omitting already-fetched deciding columns.
pub fn selectPages(
    a: A,
    brief: A,
    g: parquet.RowGroup,
    plan: C.ReadPlan,
    out: []const page_index.Range,
    object: *const Object,
    min_gap: usize,
) !?Chosen {
    var tail: Tail = .{ .a = brief, .kept = object.kept orelse return null };
    return selectWithTail(a, brief, g, plan, &.{}, out, object, &tail, null, min_gap);
}

fn selectWithTail(
    a: A,
    brief: A,
    g: parquet.RowGroup,
    plan: C.ReadPlan,
    cuts: []const C.Cut,
    out: []const page_index.Range,
    object: *const Object,
    tail: *Tail,
    looks: ?*Looks,
    min_gap: usize,
) !?Chosen {
    const only_payload = looks == null;
    const chunks = try brief.alloc(?Chunk, plan.columns.len);
    var spans: std.ArrayList(parquet.Span) = .empty;
    var spared: usize = 0;
    for (chunks, 0..) |*to, i| {
        to.* = null;
        const span = try g.chunk(plan, i, object.len) orelse continue;
        if (span.len == 0) continue;
        if (only_payload and for (g.spans) |s| {
            if (s.start == span.start and s.len == span.len) break s.decides;
        } else false) continue;
        const id = plan.columns[i].column.id;
        const chunk = g.rg.columns.items[id.index()];
        try tail.add(chunk.offset_index_offset, chunk.offset_index_length);
        const asked = !only_payload and for (cuts) |cut| {
            if (page_index.asks(cut) and cut.column.id == id) break true;
        } else false;
        const cm = chunk.meta_data orelse {
            try spans.append(brief, span);
            continue;
        };
        const is_list = (g.meta.storedLevels(cm.leaf) orelse return null).max_rep == 1;
        const located = try pagesOf(brief, g, chunk, span, tail.parts(), asked) orelse {
            if (asked and try page_index.rulesOut(brief, g, tail.parts(), id, cuts)) return null;
            try spans.append(brief, span);
            continue;
        };
        const less = leaveOut(located, out, min_gap, is_list and plan.columns[i].column.wants == .value);
        const dictionary = located[0].start - span.start;
        if (less == 0) {
            if (asked) to.* = .{
                .start = span.start,
                .dictionary = dictionary,
                .pages = located,
                .parted = false,
                .list = is_list,
            };
            try spans.append(brief, span);
            continue;
        }
        spared += less;
        to.* = .{ .start = span.start, .dictionary = dictionary, .pages = located, .list = is_list };
        if (dictionary > 0) try spans.append(brief, .{ .start = span.start, .len = dictionary });
        for (located) |page| if (page.fetched) {
            if (spans.items.len > 0) {
                const last = &spans.items[spans.items.len - 1];
                if (last.start + last.len == page.start and last.start >= span.start) {
                    last.len += page.len;
                    continue;
                }
            }
            try spans.append(brief, .{ .start = page.start, .len = page.len });
        };
    }
    if (spared == 0) return null;
    var keeps = std.mem.sliceAsBytes(out).len + std.mem.sliceAsBytes(chunks).len;
    keeps += std.mem.sliceAsBytes(spans.items).len + std.mem.sliceAsBytes(g.spans).len;
    for (chunks) |chunk| if (chunk) |one| {
        keeps += std.mem.sliceAsBytes(one.pages).len;
    };
    if (looks) |l| if (!l.keep(keeps)) return null;
    for (chunks) |*chunk| if (chunk.*) |*one| {
        one.pages = try a.dupe(Located, one.pages);
    };
    counts.add(.fetched_in_part);
    std.mem.sort(parquet.Span, spans.items, {}, struct {
        fn before(_: void, x: parquet.Span, y: parquet.Span) bool {
            return x.start < y.start;
        }
    }.before);
    return .{
        .out = try a.dupe(page_index.Range, out),
        .chunks = try a.dupe(?Chunk, chunks),
        .spans = try a.dupe(parquet.Span, spans.items),
        .whole = try a.dupe(parquet.Span, g.spans),
    };
}

/// The chunk's data pages. Null if its index doesn't tell exactly where each byte of it belongs, or if there is only
/// one and nobody has `asked` its index for rows.
pub fn pagesOf(
    a: A,
    g: parquet.RowGroup,
    chunk: schema.ColumnChunk,
    span: parquet.Span,
    file: parquet.Parts,
    asked: bool,
) !?[]Located {
    const cm = chunk.meta_data orelse return null;
    const levels = g.meta.storedLevels(cm.leaf) orelse return null;
    if (levels.max_rep > 1 or (levels.max_rep == 0 and cm.num_values != g.rg.num_rows)) return null;
    if (levels.max_rep == 1 and (@import("../../core/parquet/meaning.zig").floatListAt(g.meta, cm.leaf) == null or
        !writers.keepsListsWhole(g.meta.created_by))) return null;
    const at, const long = .{ chunk.offset_index_offset, chunk.offset_index_length };
    const index = try page_index.indexOf(schema.OffsetIndex, a, file, at, long) orelse return null;
    const places = index.page_locations.items;
    if (places.len < @as(usize, if (asked) 1 else 2) or !stats.pagesInOrder(places, cm, g.rg.num_rows)) return null;
    const pages = try a.alloc(Located, places.len);
    var end = @as(usize, @intCast(places[0].offset));
    for (pages, places, 1..) |*page, place, next| {
        const start: usize = @intCast(place.offset);
        const until = if (next < places.len) places[next].first_row_index else g.rg.num_rows;
        const rows = until - place.first_row_index;
        if (start != end or rows > std.math.maxInt(i32)) return null;
        const len: usize = @intCast(place.compressed_page_size);
        page.* = .{ .start = start, .len = len, .rows = @intCast(rows), .fetched = true };
        end = start + len;
    }
    return if (end == span.start + span.len) pages else null;
}

/// Mark the pages that have nothing but rows of `out`, and return their size. For list values, also fetch the
/// page after any page whose last row may be wanted so `float_list` can verify the next row starts there.
fn leaveOut(pages: []Located, out: []const page_index.Range, min_gap: usize, is_list: bool) usize {
    var row: usize = 0;
    var next: usize = 0;
    var need_next = false;
    for (pages) |*page| {
        const end = row + page.rows;
        while (next < out.len and out[next].to < end) next += 1;
        page.fetched = need_next or next == out.len or out[next].from > row;
        need_next = is_list and ((need_next and page.rows == 0) or
            (page.rows > 0 and (next == out.len or out[next].from >= end)));
        row = end;
    }
    var spared: usize = 0;
    var i: usize = 0;
    while (i < pages.len) {
        const from = i;
        var bytes: usize = 0;
        while (i < pages.len and !pages[i].fetched) : (i += 1) bytes += pages[i].len;
        if (bytes < min_gap) {
            for (pages[from..i]) |*page| page.fetched = true;
        } else spared += bytes;
        if (i == from) i += 1;
    }
    return spared;
}

/// Parts of the file's end, as far as that is still here.
const Tail = struct {
    a: A,
    kept: @import("tail_cache.zig").Endings.Kept,
    spans: std.ArrayList(parquet.Span) = .empty,
    bytes: std.ArrayList(u8) = .empty,

    fn add(t: *Tail, offset: ?i64, length: ?i32) !void {
        const start = std.math.cast(usize, offset orelse return) orelse return;
        const len = std.math.cast(usize, length orelse return) orelse return;
        for (t.spans.items) |span| if (span.start == start and span.len == len) return;
        if (len == 0 or !t.kept.endings.reaches(t.kept.ending, start, len)) return;
        const into = try t.bytes.addManyAsSlice(t.a, len);
        if (t.kept.endings.copy(t.kept.ending, start, into)) {
            try t.spans.append(t.a, .{ .start = start, .len = len });
        } else t.bytes.items.len -= len;
    }

    fn parts(t: *const Tail) parquet.Parts {
        return .{ .spans = t.spans.items, .bytes = t.bytes.items };
    }
};
