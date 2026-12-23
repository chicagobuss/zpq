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
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const chunkRange = @import("../../core/writer/fastpath.zig").chunkRange;
const lanesKept = @import("cuts.zig").lanesKept;
const A = std.mem.Allocator;

pub const Strip = struct {
    a: A,
    object: Object,
    group: parquet.Group,
    lanes: []Lane,
    /// The row group's chunks, changed to describe what a lane holds just before it is decoded.
    chunks: []schema.ColumnChunk,
    /// Bytes to hold at once over all lanes. One page of each is held even where that is more.
    goal: usize,
    total: usize,

    pub fn init(a: A, object: Object, group: parquet.Group, plan: C.ReadPlan) !*Strip {
        const s = try a.create(Strip);
        errdefer a.destroy(s);
        const chunks = try a.dupe(schema.ColumnChunk, group.rg.columns.items);
        errdefer a.free(chunks);
        const lanes = try a.alloc(Lane, plan.columns.len);
        errdefer a.free(lanes);
        var total: usize = 0;
        for (lanes, plan.columns) |*l, id| {
            if (id.index() >= chunks.len) return error.BadColumn;
            l.* = .{ .start = 0, .len = 0, .omitted = true };
            if (group.omits(plan, id)) continue;
            const cm = chunks[id.index()].meta_data orelse return error.BadMetadata;
            const span = chunkRange(&cm, object.len) orelse return error.InvalidColumnOffsets;
            l.* = .{ .start = span.start, .len = span.len };
            total = try std.math.add(usize, total, span.len);
        }
        s.* = .{
            .a = a,
            .object = object,
            .group = group,
            .lanes = lanes,
            .chunks = chunks,
            .goal = plan.window.bytes,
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
            try l.reach(s.a, s.object, from, share);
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
            const group: parquet.Group = .{
                .meta = s.group.meta,
                .rg = &rg,
                .segment = s.group.segment,
                .bytes = .{ .start = 0, .len = part.bytes },
            };
            col.* = try group.column(scratch, plan, l.held.items[0..part.bytes], id, from - l.first, end - from);
        }
        const keep = try lanesKept(scratch, plan, cols, end - from, cuts);
        return .{ .tile = .{
            .columns = cols,
            .len = end - from,
            .first = from,
            .keep = keep,
            .passed_filter = s.group.passed,
        } };
    }

    /// Keep no more than the page each column is at, and read less at once from now on. False when that is all there is
    /// already: then the page itself doesn't fit, and asking for it again would not help.
    pub fn shrink(s: *Strip) bool {
        var any = false;
        for (s.lanes) |*l| any = l.trim(s.a) or any;
        s.goal /= 2;
        return any;
    }
};

const Lane = struct {
    /// Where the chunk lies in the object.
    start: usize,
    len: usize,
    omitted: bool = false,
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
    fn reach(l: *Lane, a: A, object: Object, row: usize, share: usize) !void {
        if (row < l.first) {
            l.held.clearAndFree(a);
            l.* = .{ .start = l.start, .len = l.len, .page = l.page };
        }
        var need = try l.count();
        while (l.first + l.rows <= row) {
            l.drop(l.whole - l.dictionary, l.rows);
            const left = l.len - l.read;
            if (left == 0) return error.ColumnRowCountMismatch;
            if (need > left) return error.UnexpectedEndOfChunk;
            const n = @min(left, @max(need, l.page, share -| l.held.items.len));
            try l.held.ensureTotalCapacityPrecise(a, l.held.items.len + n);
            var request = std.heap.ArenaAllocator.init(a);
            defer request.deinit();
            _ = try object.fetch(request.allocator(), l.start + l.read, l.held.unusedCapacitySlice()[0..n]);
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
            const p = Page.read(rest) catch return if (last) error.BadPageHeader else rest.len; // twice as much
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

    /// Let go of all that follows the first held page. It is read again when it is due.
    fn trim(l: *Lane, a: A) bool {
        if (l.rows == 0) return false;
        const p = Page.read(l.held.items[l.dictionary..l.whole]) catch return false;
        const keep = l.dictionary + p.size;
        if (l.held.items.len == keep) return false;
        l.read -= l.held.items.len - keep;
        l.held.shrinkAndFree(a, keep);
        l.whole = keep;
        l.rows = p.rows;
        l.page = p.size;
        return true;
    }
};

const Page = struct {
    /// Header and payload.
    size: usize,
    rows: usize,
    dictionary: bool,

    fn read(bytes: []const u8) !Page {
        var r = thrift.Reader.init(bytes);
        const h = schema.PageHeader.read(&r) catch return error.BadPageHeader;
        const payload = std.math.cast(usize, h.compressed_page_size) orelse return error.NegativeSize;
        // Columns are flat here, so a value is a row.
        const rows: i32 = switch (h.type) {
            .DATA_PAGE => (h.data_page_header orelse return error.BadPageHeader).num_values,
            .DATA_PAGE_V2 => (h.data_page_header_v2 orelse return error.BadPageHeader).num_rows,
            .DICTIONARY_PAGE, .INDEX_PAGE => 0,
        };
        return .{
            .size = r.pos + payload,
            .rows = std.math.cast(usize, rows) orelse return error.BadPageCount,
            .dictionary = h.type == .DICTIONARY_PAGE,
        };
    }
};
