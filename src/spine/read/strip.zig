//! A row group too large to hold, read a strip of rows at a time. Each column keeps its dictionary and a few whole
//! pages, which together are a column chunk of their own, so the ordinary decode reads them. The page headers say where
//! pages end and how many rows they hold; no page index is needed.
//!
//! Columns end their pages at different rows. A strip runs to the nearest end, and a column that has rows left keeps
//! them for the next one.
const std = @import("std");
const C = @import("../contract.zig");
const parquet = @import("parquet.zig");
const Object = @import("object.zig").Object;
const lanesKept = @import("cuts.zig").lanesKept;
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const A = std.mem.Allocator;

/// Where the pages come from. Only tests have them in memory; a local file is read by tiles.zig.
pub const From = union(enum) {
    object: Object,
    mapped: []const u8,

    fn len(f: From) usize {
        return switch (f) {
            .object => |o| o.len,
            .mapped => |bytes| bytes.len,
        };
    }
    fn read(f: From, a: A, start: usize, into: []u8) !void {
        switch (f) {
            .object => |o| {
                var request = std.heap.ArenaAllocator.init(a);
                defer request.deinit();
                _ = try o.fetch(request.allocator(), start, into);
            },
            .mapped => |bytes| @memcpy(into, bytes[start..][0..into.len]),
        }
    }
};

pub const Strip = struct {
    a: A,
    file: From,
    group: parquet.RowGroup,
    lanes: []Lane,
    /// The row group's chunks, changed to describe what a lane holds just before it is decoded.
    chunks: []schema.ColumnChunk,
    /// Bytes to hold at once over all lanes. One page of each is held even where that is more.
    goal: usize,
    total: usize,

    /// `room` is for a strip's pages and their decoded values together.
    pub fn init(a: A, file: From, group: parquet.RowGroup, plan: C.ReadPlan, room: usize) !*Strip {
        const s = try a.create(Strip);
        errdefer a.destroy(s);
        const chunks = try a.dupe(schema.ColumnChunk, group.rg.columns.items);
        errdefer a.free(chunks);
        const lanes = try a.alloc(Lane, plan.columns.len);
        errdefer a.free(lanes);
        var total: usize = 0;
        for (lanes, plan.columns) |*l, id| {
            const span = try group.chunk(plan, id, file.len()) orelse {
                l.* = .{ .start = 0, .len = 0, .omitted = true };
                continue;
            };
            l.* = .{
                .start = span.start,
                .len = span.len,
                .compressed = group.rg.columns.items[id.index()].meta_data.?.codec != .UNCOMPRESSED,
            };
            total = try std.math.add(usize, total, span.len);
        }
        s.* = .{
            .a = a,
            .file = file,
            .group = group,
            .lanes = lanes,
            .chunks = chunks,
            .goal = @intCast(@as(u128, room) * total / @max(1, total +| group.decoded(plan))),
            .total = total,
        };
        return s;
    }

    pub fn deinit(s: *Strip) void {
        for (s.lanes) |*l| l.held.deinit(s.a);
        s.a.free(s.lanes);
        s.a.free(s.chunks);
        s.a.destroy(s);
    }

    /// The rows from `from` on that every column has, at least one. `scratch` holds the tile, which also borrows from
    /// the lanes until the next call. After an error the same row can be asked for again.
    pub fn offer(s: *Strip, scratch: A, plan: C.ReadPlan, from: usize, cuts: []const C.Cut) !C.Offer {
        const rows = s.group.segment.rows;
        if (from >= rows) return error.BadCursor;
        var end = rows;
        for (s.lanes) |*l| if (!l.omitted) {
            // Each lane gets the part of the goal that its chunk is of all chunks, so that they advance together.
            const share: usize = @intCast(@as(u128, s.goal) * l.len / @max(1, s.total));
            try l.reach(s.a, s.file, from, share);
            end = @min(end, l.first + l.rows);
        };
        const cols = try scratch.alloc(C.Column, plan.columns.len);
        for (cols, s.lanes, plan.columns) |*col, *l, id| {
            if (l.omitted) {
                col.* = .{ .data = .omitted };
                continue;
            }
            const part = try l.cover(from, end);
            var rg = s.group.rg.*;
            rg.columns = .fromOwnedSlice(s.chunks);
            rg.num_rows = @intCast(part.rows);
            const cm = &s.chunks[id.index()].meta_data.?;
            cm.dictionary_page_offset = if (l.dictionary > 0) 0 else null;
            cm.data_page_offset = @intCast(l.dictionary);
            cm.total_compressed_size = @intCast(part.bytes);
            cm.num_values = @intCast(part.rows);
            cm.statistics = null; // they speak of the whole chunk
            const group: parquet.RowGroup = .{
                .meta = s.group.meta,
                .rg = &rg,
                .segment = s.group.segment,
                .spans = &.{.{ .start = 0, .len = part.bytes }},
            };
            col.* = try group.column(scratch, plan, &.{l.held.items[0..part.bytes]}, id, from - l.first, end - from);
        }
        const keep = try lanesKept(scratch, plan, cols, end - from, cuts);
        return .{ .tile = .{
            .columns = cols,
            .len = end - from,
            .segment = s.group.segment.n,
            .first = from,
            .keep = keep,
            .passed_filter = s.group.passed,
        } };
    }

    /// Keep no more than the page of row `from` in each column, and read less at once from now on. False when that is
    /// all there is already: then the pages themselves don't fit, and asking for them again would not help.
    pub fn shrink(s: *Strip, from: usize) bool {
        var any = false;
        for (s.lanes) |*l| any = l.trim(s.a, from) or any;
        // With nothing to give back, the read itself may have been too large. One last try asks for single pages.
        const goal = s.goal;
        s.goal = if (any) goal / 2 else 0;
        return any or goal > 0;
    }

    /// After `shrink` said false: the least memory row `from` can be read with, as far as the page headers seen so far
    /// tell. Every column holds its page and dictionary, and one at a time is decompressed beside them.
    pub fn need(s: *const Strip, from: usize) usize {
        var held: usize = 0;
        var opened: usize = 0;
        for (s.lanes) |*l| {
            const one = l.least(from);
            held +|= one.held;
            opened = @max(opened, one.opened);
        }
        return held +| opened;
    }
};

const Lane = struct {
    /// Where the chunk lies in the object.
    start: usize,
    len: usize,
    omitted: bool = false,
    compressed: bool = false,
    /// The dictionary page if there is one, then whole pages up to `whole`, then the beginning of the next.
    held: std.ArrayList(u8) = .empty,
    dictionary: usize = 0,
    whole: usize = 0,
    /// Bytes of the chunk asked for so far.
    read: usize = 0,
    /// The row the first held page begins with, and the rows in all whole pages held.
    first: usize = 0,
    rows: usize = 0,
    /// The last page's size: the next is likely to need as much.
    page: usize = 1024,

    /// Hold the page that has row `row`, and more pages after it up to `share` bytes.
    fn reach(l: *Lane, a: A, file: From, row: usize, share: usize) !void {
        if (row < l.first) {
            l.held.clearAndFree(a);
            l.* = .{ .start = l.start, .len = l.len, .compressed = l.compressed, .page = l.page };
        }
        var need = try l.count();
        while (l.first + l.rows <= row) {
            l.drop(l.whole - l.dictionary, l.rows);
            const left = l.len - l.read;
            if (left == 0) return error.ColumnRowCountMismatch;
            if (need > left) return error.UnexpectedEndOfChunk;
            const n = @min(left, @max(need, l.page, share -| l.held.items.len));
            try l.held.ensureTotalCapacityPrecise(a, l.held.items.len + n);
            // Room nothing was read into is no progress: `trim` must not find it and have the same read tried forever.
            errdefer l.held.shrinkAndFree(a, l.held.items.len);
            try file.read(a, l.start + l.read, l.held.unusedCapacitySlice()[0..n]);
            l.held.items.len += n;
            l.read += n;
            need = try l.count();
        }
    }

    /// Take in the pages that have arrived whole. Returns how many bytes the next one still lacks.
    fn count(l: *Lane) !usize {
        while (l.whole < l.held.items.len) {
            const rest = l.held.items[l.whole..];
            const last = l.read == l.len;
            // Not all of a header, it seems: twice as much then, or what there is.
            const p = Page.read(rest) catch return if (last) error.BadPageHeader else @min(rest.len, l.len - l.read);
            if (p.size > rest.len) return if (last) error.UnexpectedEndOfChunk else p.size - rest.len;
            if (p.dictionary) {
                if (l.whole != 0 or l.first != 0) return error.UnexpectedPage;
                l.dictionary = p.size;
            }
            l.whole += p.size;
            l.rows += p.rows;
            l.page = p.size;
        }
        return 0;
    }

    /// Let go of the pages before row `from`, and measure those up to row `end`.
    fn cover(l: *Lane, from: usize, end: usize) !struct { bytes: usize, rows: usize } {
        var size: usize = 0;
        var rows: usize = 0;
        while (true) {
            const p = try Page.read(l.held.items[l.dictionary + size .. l.whole]);
            if (l.first + rows + p.rows > from) break;
            size += p.size;
            rows += p.rows;
        }
        l.drop(size, rows);
        size = 0;
        rows = 0;
        while (l.first + rows < end) {
            const p = try Page.read(l.held.items[l.dictionary + size .. l.whole]);
            size += p.size;
            rows += p.rows;
        }
        return .{ .bytes = l.dictionary + size, .rows = rows };
    }

    /// Forget the first `size` bytes of pages, which hold `rows` rows.
    fn drop(l: *Lane, size: usize, rows: usize) void {
        if (size == 0) return;
        const items = l.held.items;
        std.mem.copyForwards(u8, items[l.dictionary..], items[l.dictionary + size ..]);
        l.held.items.len -= size;
        l.whole -= size;
        l.first += rows;
        l.rows -= rows;
    }

    /// Let go of all but the page of row `from`. What follows it is read again when it is due. False if there was
    /// nothing to give back.
    fn trim(l: *Lane, a: A, from: usize) bool {
        const before = l.held.capacity;
        var size: usize = 0;
        var rows: usize = 0;
        const page: ?Page = while (l.dictionary + size < l.whole) {
            const p = Page.read(l.held.items[l.dictionary + size .. l.whole]) catch return false;
            if (l.first + rows + p.rows > from) break p;
            size += p.size;
            rows += p.rows;
        } else null;
        l.drop(size, rows);
        if (page) |p| {
            l.whole = l.dictionary + p.size;
            l.rows = p.rows;
            l.page = p.size;
            l.read -= l.held.items.len - l.whole;
            l.held.items.len = l.whole;
        } else l.page = 1024; // enough for the header, which says what the page takes
        l.held.shrinkAndFree(a, l.held.items.len);
        return l.held.capacity < before;
    }

    /// What it holds for row `from` at the least, and what that takes decompressed.
    fn least(l: *const Lane, from: usize) struct { held: usize = 0, opened: usize = 0 } {
        const items = l.held.items;
        var held: usize = 0;
        var opened: usize = 0;
        for ([_][]const u8{ items[0..l.dictionary], items[l.dictionary..] }) |bytes| {
            const p = Page.read(bytes) catch continue;
            if (!p.dictionary and l.first + p.rows <= from) continue;
            held +|= p.size;
            if (l.compressed) opened +|= p.opened;
        }
        return .{ .held = held, .opened = opened };
    }
};

pub const Page = struct {
    /// Header and payload.
    size: usize,
    /// What decompressing it takes.
    opened: usize,
    rows: usize,
    dictionary: bool,
    /// Its values are there themselves, not as codes.
    plain: bool,

    pub fn read(bytes: []const u8) !Page {
        var r = thrift.Reader.init(bytes);
        const h = schema.PageHeader.read(&r) catch return error.BadPageHeader;
        const payload = std.math.cast(usize, h.compressed_page_size) orelse return error.NegativeSize;
        // Columns are flat here, so a value is a row.
        const rows: i32 = switch (h.type) {
            .DATA_PAGE => (h.data_page_header orelse return error.BadPageHeader).num_values,
            .DATA_PAGE_V2 => (h.data_page_header_v2 orelse return error.BadPageHeader).num_rows,
            .DICTIONARY_PAGE, .INDEX_PAGE => 0,
        };
        const encoding: ?schema.Encoding = if (h.data_page_header) |x|
            x.encoding
        else if (h.data_page_header_v2) |x| x.encoding else null;
        var opened = std.math.cast(usize, h.uncompressed_page_size) orelse return error.NegativeSize;
        if (h.data_page_header_v2) |v2| {
            // Levels are never compressed.
            const levels = @as(i64, v2.definition_levels_byte_length) + v2.repetition_levels_byte_length;
            opened -|= std.math.cast(usize, levels) orelse return error.NegativeSize;
            if (!v2.is_compressed) opened = 0;
        }
        return .{
            .size = r.pos + payload,
            .opened = opened,
            .rows = std.math.cast(usize, rows) orelse return error.BadPageCount,
            .dictionary = h.type == .DICTIONARY_PAGE,
            .plain = if (encoding) |e| e != .RLE_DICTIONARY and e != .PLAIN_DICTIONARY else false,
        };
    }
};

test "spine read: the last page is found wherever a read ended in its header" {
    const t = std.testing;
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(t.allocator);
    // Its payload is shorter than its header, so what is left can be less than what has arrived.
    for ([_]i32{ 30, 1 }) |size| {
        var w: thrift.Writer = .init(t.allocator);
        defer w.deinit();
        const h: schema.PageHeader = .{
            .type = .DATA_PAGE,
            .uncompressed_page_size = size,
            .compressed_page_size = size,
            .crc = null,
            .dictionary_page_header = null,
            .data_page_header_v2 = null,
            .data_page_header = .{
                .num_values = 5,
                .encoding = .RLE_DICTIONARY,
                .definition_level_encoding = .RLE,
                .repetition_level_encoding = .RLE,
            },
        };
        try h.write(&w);
        try out.appendSlice(t.allocator, w.buffer.items);
        try out.appendNTimes(t.allocator, 0, @intCast(size));
    }
    for (1..out.items.len + 1) |first| {
        var l: Lane = .{ .start = 0, .len = out.items.len, .page = first };
        defer l.held.deinit(t.allocator);
        try l.reach(t.allocator, .{ .mapped = out.items }, 0, first);
        try l.reach(t.allocator, .{ .mapped = out.items }, 9, first);
        try t.expectEqual(10, l.first + l.rows);
        // A chunk that does end there is still an error.
        var cut: Lane = .{ .start = 0, .len = out.items.len - 1, .page = first };
        defer cut.held.deinit(t.allocator);
        try t.expectError(error.UnexpectedEndOfChunk, cut.reach(t.allocator, .{ .mapped = out.items }, 9, first));
    }
}
