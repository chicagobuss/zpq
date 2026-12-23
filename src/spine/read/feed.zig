//! The pages of a column that is too large to be fetched whole. They come from the store in the order they are read,
//! and each is let go once the next one is asked for. Its dictionary stays.
//!
//! The page headers say where pages end and how many rows they hold; no page index is needed.
const std = @import("std");
const C = @import("../contract.zig");
const parquet = @import("parquet.zig");
const Object = @import("object.zig").Object;
const thrift = @import("../../core/thrift.zig");
const schema = @import("../../core/schema.zig");
const PageReader = @import("../../core/parquet/page.zig").PageReader;
const A = std.mem.Allocator;

/// What the pages are read from. Outside of tests it is an object.
pub const File = union(enum) {
    object: Object,
    mapped: []const u8,

    fn len(f: File) usize {
        return switch (f) {
            .object => |o| o.len,
            .mapped => |bytes| bytes.len,
        };
    }
    fn read(f: File, a: A, start: usize, into: []u8) !void {
        switch (f) {
            .object => |o| {
                var request: std.heap.ArenaAllocator = .init(a);
                defer request.deinit();
                _ = try o.fetch(request.allocator(), start, into);
            },
            .mapped => |bytes| @memcpy(into, bytes[start..][0..into.len]),
        }
    }
};

/// The feeds of a row group, one for each column of the plan. Null for one that nobody will look at.
pub const Feeds = struct {
    a: A,
    columns: []?Feed,

    /// About `room` bytes are held at once over all columns, but always a page of each.
    pub fn init(a: A, file: File, g: parquet.RowGroup, plan: C.ReadPlan, room: usize) !*Feeds {
        const f = try a.create(Feeds);
        errdefer a.destroy(f);
        const columns = try a.alloc(?Feed, plan.columns.len);
        errdefer a.free(columns);
        const total: u128 = @max(1, g.size());
        for (columns, plan.columns) |*col, id| {
            const span = try g.chunk(plan, id, file.len()) orelse {
                col.* = null;
                continue;
            };
            // Each gets the part that its chunk is of all chunks, so they run out about together.
            col.* = .{ .a = a, .file = file, .span = span, .share = @intCast(@as(u128, room) * span.len / total) };
        }
        f.* = .{ .a = a, .columns = columns };
        return f;
    }

    pub fn deinit(f: *Feeds) void {
        for (f.columns) |*col| if (col.*) |*one| one.deinit();
        f.a.free(f.columns);
        f.a.destroy(f);
    }

    /// What kept a page from being fetched, if that is why a reader failed.
    pub fn failure(f: *const Feeds) ?anyerror {
        for (f.columns) |col| if (col) |one| if (one.err) |err| return err;
        return null;
    }
};

/// More bytes than any page header takes, also one that repeats two long texts as its least and greatest value.
const longest = 16 << 20;

/// Where a page begins in its chunk, and the row it begins with.
const Place = struct { at: usize = 0, row: usize = 0 };

pub const Feed = struct {
    a: A,
    file: File,
    span: parquet.Span,
    /// What it reads ahead at most.
    share: usize,
    /// The dictionary page if there is one: header and payload.
    dictionary: []u8 = &.{},
    /// The chunk's bytes from `first.at` on: whole pages, and the beginning of one more.
    held: std.ArrayList(u8) = .empty,
    first: Place = .{},
    /// The page that has the first row of the last tile. A tile that failed begins there again.
    mark: Place = .{},
    /// The place in the chunk that a reader which began at `mark` takes for the end of the dictionary.
    from: usize = 0,
    /// The size of the last page. The next is likely to need as much.
    page: usize = 1024,
    err: ?anyerror = null,

    fn deinit(f: *Feed) void {
        f.a.free(f.dictionary);
        f.held.deinit(f.a);
    }

    /// Get ready for a new reader, which finds the dictionary and then the page that has row `row`. Returns the row
    /// that page begins with. Pages before the last tile's are fetched again only if `row` is one of theirs.
    pub fn open(f: *Feed, row: usize) !usize {
        f.err = null;
        if (row < f.mark.row) f.mark = .{ .at = f.dictionary.len };
        if (f.mark.at < f.first.at) {
            f.held.clearRetainingCapacity();
            f.first = f.mark;
        }
        _ = try f.begin(row);
        f.from = f.mark.at;
        return f.mark.row;
    }

    pub fn source(f: *Feed) PageReader.More {
        return .{ .ctx = f, .len = f.dictionary.len + f.span.len - f.from, .get = get };
    }

    fn get(ctx: *anyopaque, pos: usize) error{ PageNotFetched, OutOfMemory }![]const u8 {
        const f: *Feed = @ptrCast(@alignCast(ctx));
        if (pos >= f.dictionary.len) _ = f.reach(pos - f.dictionary.len + f.from) catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            f.err = err;
            return error.PageNotFetched;
        };
        // It may just have turned out to be the dictionary.
        return if (pos < f.dictionary.len) f.dictionary[pos..] else f.held.items;
    }

    /// Let go of all pages before the one that begins at `at`, and hold that one whole. Null if it is damaged, or cut
    /// short by the end of the chunk; then what there is of it is held.
    fn reach(f: *Feed, at: usize) !?Page {
        if (at < f.first.at) return error.BadCursor;
        while (f.first.at < at) {
            const p = Page.read(f.held.items) catch break; // never: it was given out whole
            f.drop(p.size);
            f.first = .{ .at = f.first.at + p.size, .row = f.first.row + p.rows };
        }
        while (true) {
            const read = f.first.at + f.held.items.len;
            const left = f.span.len - read;
            const more = if (Page.read(f.held.items)) |p| more: {
                if (p.size <= f.held.items.len) {
                    if (p.dictionary and f.first.at == 0) try f.keep(p.size);
                    f.page = p.size;
                    return p;
                }
                break :more p.size - f.held.items.len;
            } else |_| more: {
                // Not all of a header, it seems: twice as much then. But a damaged one never ends.
                if (f.held.items.len >= longest) return null;
                break :more @max(1, f.held.items.len);
            };
            if (left == 0) return null;
            const n = @min(left, @max(more, f.page, f.share -| f.held.items.len));
            try f.held.ensureTotalCapacityPrecise(f.a, f.held.items.len + n);
            try f.file.read(f.a, f.span.start + read, f.held.unusedCapacitySlice()[0..n]);
            f.held.items.len += n;
        }
    }

    /// The dictionary is what `held` begins with. It stays where it is, and what follows it moves.
    fn keep(f: *Feed, size: usize) !void {
        var rest: std.ArrayList(u8) = .empty;
        try rest.appendSlice(f.a, f.held.items[size..]);
        errdefer rest.deinit(f.a);
        f.held.shrinkRetainingCapacity(size);
        f.dictionary = try f.held.toOwnedSlice(f.a);
        f.held = rest;
        f.first = .{ .at = size };
        f.from = size;
        f.mark = f.first;
    }

    fn drop(f: *Feed, size: usize) void {
        const items = f.held.items;
        std.mem.copyForwards(u8, items, items[size..]);
        f.held.items.len -= size;
    }

    /// A tile begins with row `row`, and none before it is wanted any more. The page that has it is held then. Returns
    /// where that ends if it is a plain one.
    pub fn begin(f: *Feed, row: usize) !?usize {
        var at = f.first.at;
        while (true) {
            const p = try f.reach(at);
            // Whoever opens a damaged page says what is the matter with it.
            const end = f.first.row +| if (p) |one| one.rows else 0;
            if (p == null or end > row) {
                f.mark = f.first;
                return if (p != null and p.?.plain) end else null;
            }
            // `reach` has gone past a dictionary by itself.
            at = if (f.first.at != at) f.first.at else at + p.?.size;
        }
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

test "spine read: a page is found wherever a read ended in its header" {
    const t = std.testing;
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(t.allocator);
    // The second payload is shorter than its header, so what is left can be less than what has arrived.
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
                .encoding = .PLAIN,
                .definition_level_encoding = .RLE,
                .repetition_level_encoding = .RLE,
            },
        };
        try h.write(&w);
        try out.appendSlice(t.allocator, w.buffer.items);
        try out.appendNTimes(t.allocator, 0, @intCast(size));
    }
    const all = out.items;
    for (1..all.len + 1) |first| for ([_]usize{ 0, first }) |share| {
        var f: Feed = .{
            .a = t.allocator,
            .file = .{ .mapped = all },
            .span = .{ .start = 0, .len = all.len },
            .share = share,
            .page = first,
        };
        defer f.deinit();
        for (0..10) |row| try t.expectEqual(if (row < 5) 5 else 10, try f.begin(row));
        try t.expectEqual(0, try f.open(3)); // back to the first
        try t.expectEqual(5, try f.open(9));
        try t.expectEqual(null, try f.begin(10));
        // A chunk that ends too soon has no such page.
        var cut: Feed = .{
            .a = t.allocator,
            .file = .{ .mapped = all[0 .. all.len - 1] },
            .span = .{ .start = 0, .len = all.len - 1 },
            .share = share,
            .page = first,
        };
        defer cut.deinit();
        try t.expectEqual(5, try cut.begin(0));
        try t.expectEqual(null, try cut.begin(9));
    };
}
