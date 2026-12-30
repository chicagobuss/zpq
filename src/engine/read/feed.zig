//! The pages of a column that is too large to be fetched whole. They come from the store in the order they are read,
//! and each is let go once the next one is asked for. Its dictionary stays until the reader has unpacked it.
//!
//! The page headers say where pages end and how many rows they hold; no page index is needed.
//!
//! What follows is on its way while a page is decoded, as far as the column's share has room for it. That only saves
//! time: a page that wasn't sent for, or that is larger than the share, is fetched when it is due.
const std = @import("std");
const C = @import("../contract.zig");
const parquet = @import("parquet.zig");
const thrift = @import("../../core/thrift.zig");
const schema = @import("../../core/schema.zig");
const ledger = @import("../../core/ledger.zig");
const PageReader = @import("../../core/parquet/page.zig").PageReader;
const A = std.mem.Allocator;

/// Bytes of a file on their way to one place, in as many requests as whoever fetches them likes.
pub const Load = struct {
    start: usize,
    into: []u8,
    /// See `Fetcher.piece`.
    piece: usize,
    /// Bytes asked for so far, and requests that haven't ended.
    asked: usize = 0,
    active: usize = 0,
    /// Of several requests that fail, the one with the lowest offset is reported, whichever ends first.
    err: ?anyerror = null,
    err_at: usize = std.math.maxInt(usize),
    /// While somebody else may ask for more of it.
    listed: bool = false,
    node: std.DoublyLinkedList.Node = .{},

    /// Whether nothing more will happen to it.
    pub fn done(l: *const Load) bool {
        return l.active == 0 and (l.err != null or l.asked == l.into.len);
    }
};

/// Whoever fetches for all feeds of a source.
pub const Fetcher = struct {
    ctx: *anyopaque,
    /// Which of its row groups they are for, and how long the file is.
    piece: usize,
    len: usize,
    /// Fetch it sooner or later. It has to stay where it is until `wait` or `drop` returns.
    ask: Ask,
    /// Until all of it is here, or can't be had. One that nobody has been asked for is fetched now.
    wait: *const fn (*anyopaque, *Load) anyerror!void,
    /// Nobody wants it any more.
    drop: *const fn (*anyopaque, *Load) void,
    /// Optional callback invoked once a growing feed advances past its initial pages.
    widen: ?*const fn (*anyopaque, usize) void = null,

    pub const Ask = *const fn (*anyopaque, *Load) void;
};

/// What the pages are read from. Outside of tests somebody fetches them.
pub const File = union(enum) {
    far: Fetcher,
    mapped: []const u8,

    fn len(f: File) usize {
        return switch (f) {
            .far => |far| far.len,
            .mapped => |bytes| bytes.len,
        };
    }
    fn read(f: File, start: usize, into: []u8) !void {
        switch (f) {
            .far => |far| {
                var load: Load = .{ .start = start, .into = into, .piece = far.piece };
                far.ask(far.ctx, &load);
                try far.wait(far.ctx, &load);
            },
            .mapped => |bytes| @memcpy(into, bytes[start..][0..into.len]),
        }
    }
};

/// The feeds of a row group, one for each column of the plan. Null for one that nobody will look at.
pub const Feeds = struct {
    a: A,
    columns: []?Feed,

    pub const Room = enum { full, least, grow };

    /// About `room` bytes are held at once over all columns, but always a page of each. `least`: only the first rows
    /// are wanted, so what is sent for is the first two pages of each. `grow`: start with the first two pages like
    /// `least`, and widen to `room` once a feed advances past its initial step.
    pub fn init(a: A, file: File, g: parquet.RowGroup, plan: C.ReadPlan, room: usize, mode: Room) !*Feeds {
        const f = try a.create(Feeds);
        errdefer a.destroy(f);
        const columns = try a.alloc(?Feed, plan.columns.len);
        errdefer a.free(columns);
        const ahead = file == .far and plan.window.part > 0;
        const each: usize = if (mode == .full) 1 else 2;
        // With room for it each column has the page that is decoded for itself.
        const least = if (ahead) try pagesOf(g, plan, each) else 0;
        const enough = ahead and least <= room;
        const total: u128 = @max(1, if (enough) g.size() -| least else g.size());
        for (columns, 0..) |*col, i| {
            const span = try g.chunk(plan, i, file.len()) orelse {
                col.* = null;
                continue;
            };
            const own = if (enough) someOf(g, plan, i, span.len, each) else 0;
            // Of the rest each gets the part that its chunk is of all chunks, so none keeps the others waiting.
            const rest: usize = @intCast(@as(u128, if (enough) room - least else room) * (span.len - own) / total);
            const most = own + rest;
            const start_share = if (mode == .grow and enough) own else most;
            const cm = g.rg.columns.items[plan.columns[i].column.id.index()].meta_data;
            const repeated = if (cm) |m| if (g.meta.storedLevels(m.leaf)) |lv| lv.max_rep > 0 else false else false;
            col.* = .{ .a = a, .file = file, .span = span, .share = start_share, .most = most, .repeated = repeated };
            const one = &col.*.?;
            const page = g.pageSize(plan.columns[i].column.id.index());
            const one_page = someOf(g, plan, i, span.len, 1);
            // The first page then comes with one request too, if the footer is right.
            one.page = @min(span.len, page orelse one.page);
            if (ahead) {
                one.step = stepFor(start_share, span.len, page, plan, one_page, enough);
                if (mode == .least) one.step = @min(one.step, @max(page orelse span.len, plan.window.part));
                one.full_step = if (mode == .grow)
                    @min(stepFor(most, span.len, page, plan, one_page, enough), @max(page orelse span.len, plan.window.part))
                else
                    one.step;
                one.grow_at = if (mode == .grow) one.step else std.math.maxInt(usize);
            }
        }
        f.* = .{ .a = a, .columns = columns };
        return f;
    }

    /// Replace feeds whose spans are already in `kept` with in-memory mapped slices so they are not re-fetched.
    pub fn pin(f: *Feeds, g: parquet.RowGroup, plan: C.ReadPlan, kept: parquet.Parts) void {
        for (f.columns, 0..) |*col, i| if (col.*) |*one| {
            const span = (g.chunk(plan, i, one.file.len()) catch continue) orelse continue;
            const bytes = kept.get(span) catch continue;
            one.* = .{ .a = f.a, .file = .{ .mapped = bytes }, .span = .{ .start = 0, .len = bytes.len }, .share = 0 };
        };
    }

    /// Nothing of it may be on its way any more.
    pub fn deinit(f: *Feeds) void {
        for (f.columns) |*col| if (col.*) |*one| one.deinit();
        f.a.free(f.columns);
        f.a.destroy(f);
    }

    /// The page that there was no memory for as it is stored, if that is why a reader failed.
    pub fn refused(f: *const Feeds, plan: C.ReadPlan) ?parquet.Stored {
        for (f.columns, plan.columns) |col, slot| if (col) |one| if (one.refused > 0) return .{
            .column = slot.column.id.index(),
            .page = one.refused,
            .dictionary = if (Page.read(one.here())) |p| p.dictionary else |_| false,
        };
        return null;
    }

    /// Of the pages whose headers are here, but for dictionaries, the one that takes the most unpacked.
    pub fn largest(f: *const Feeds, plan: C.ReadPlan) ?parquet.Stored {
        var most: parquet.Stored = .{ .column = 0, .page = 0, .dictionary = false };
        for (f.columns, plan.columns) |col, slot| if (col) |one| {
            const p = Page.read(one.here()) catch continue;
            if (!p.dictionary and p.opened > most.page) most = .{
                .column = slot.column.id.index(),
                .page = p.opened,
                .dictionary = false,
            };
        };
        return if (most.page > 0) most else null;
    }

    /// What kept a page from being fetched, if that is why a reader failed.
    pub fn failure(f: *const Feeds) ?anyerror {
        for (f.columns) |col| if (col) |one| if (one.err) |err| return err;
        return null;
    }
};

/// What to ask for at least at a time, if a column has so much: writers like to end a page there.
fn leastPage(plan: C.ReadPlan) usize {
    return @min(1 << 20, plan.window.part);
}

fn stepFor(share: usize, span_len: usize, page: ?usize, plan: C.ReadPlan, one_page: usize, enough: bool) usize {
    var step = @max(1, @min(share, @max(page orelse span_len, leastPage(plan), share / 4)));
    // More has to have room beside the page that is held.
    if (enough and share < span_len) {
        const beside = share - @min(share, one_page);
        step = @min(step, @max(beside, leastPage(plan) / 8, 1));
    }
    return step;
}

/// The room that so many pages of a column's chunk of `len` bytes take. All of it if the footer doesn't say how many it
/// has: some writers make only one.
fn someOf(g: parquet.RowGroup, plan: C.ReadPlan, i: usize, len: usize, pages: usize) usize {
    const page = g.pageSize(plan.columns[i].column.id.index()) orelse return len;
    return @min(len, pages *| @max(page, leastPage(plan)));
}

/// The same for all columns of a row group.
fn pagesOf(g: parquet.RowGroup, plan: C.ReadPlan, pages: usize) !usize {
    var n: usize = 0;
    for (0..plan.columns.len) |i| if (try g.chunk(plan, i, std.math.maxInt(usize))) |span| {
        n +|= someOf(g, plan, i, span.len, pages);
    };
    return n;
}

/// The least room for a row group that comes page by page, so that a page can be on its way while another is decoded.
pub fn leastRoom(g: parquet.RowGroup, plan: C.ReadPlan) !usize {
    return pagesOf(g, plan, 2);
}

/// Enough for almost every page header.
const beginning = 1024;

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
    /// Ceiling `share` may widen to when `mode == .grow`.
    most: usize = 0,
    /// How much of that it sends for at a time. With none, each page is asked for when it is due.
    step: usize = 0,
    /// Step size to adopt when widened.
    full_step: usize = 0,
    /// Data bytes past the dictionary after which a growing feed widens (maxInt disables).
    grow_at: usize = std.math.maxInt(usize),
    /// The dictionary page if there is one: header and payload. It goes once a reader has `unpacked` it. The next reader
    /// gets it from the file again.
    dictionary: []u8 = &.{},
    /// How long it is, whether or not it's here.
    head: usize = 0,
    /// The chunk's bytes from `first.at` on: whole pages, and the beginning of one more. Before them are `past` bytes
    /// that nobody wants any more.
    held: std.ArrayList(u8) = .empty,
    past: usize = 0,
    /// What comes after those, in order, and how many bytes it is.
    coming: std.ArrayList(*Load) = .empty,
    ahead: usize = 0,
    first: Place = .{},
    /// The page that has the first row of the last tile. A tile that failed begins there again.
    mark: Place = .{},
    /// The place in the chunk that a reader which began at `mark` takes for the end of the dictionary.
    from: usize = 0,
    /// The size of the last page, or at first what they have on average. The next is likely to need as much.
    page: usize = beginning,
    err: ?anyerror = null,
    /// The size of a page that there was no memory for.
    refused: usize = 0,
    repeated: bool = false,

    fn deinit(f: *Feed) void {
        for (f.coming.items) |load| f.free(load);
        f.coming.deinit(f.a);
        f.a.free(f.dictionary);
        f.held.deinit(f.a);
    }

    fn free(f: *Feed, load: *Load) void {
        f.a.free(load.into);
        f.a.destroy(load);
    }

    /// Get ready for a new reader, which finds the dictionary and then the page that has row `row`. Returns the row
    /// that page begins with. Pages before the last tile's are fetched again only if `row` is one of theirs.
    pub fn open(f: *Feed, row: usize) !usize {
        f.err = null;
        if (f.dictionary.len < f.head) {
            const own = try f.a.alloc(u8, f.head);
            errdefer f.a.free(own);
            try f.file.read(f.span.start, own);
            f.dictionary = own;
        }
        if (f.repeated or row < f.mark.row) f.mark = .{ .at = f.head };
        if (f.mark.at < f.first.at) {
            for (f.coming.items) |load| {
                f.file.far.drop(f.file.far.ctx, load);
                f.free(load);
            }
            f.coming.clearRetainingCapacity();
            f.ahead = 0;
            f.held.clearRetainingCapacity();
            f.past = 0;
            f.first = f.mark;
        }
        if (f.repeated) {
            f.from = f.head;
            return 0;
        }
        _ = try f.begin(row);
        f.from = f.mark.at;
        return f.mark.row;
    }

    pub fn source(f: *Feed) PageReader.More {
        return .{ .ctx = f, .len = f.head + f.span.len - f.from, .get = get, .unpacked = unpacked };
    }

    fn unpacked(ctx: *anyopaque) void {
        const f: *Feed = @ptrCast(@alignCast(ctx));
        f.a.free(f.dictionary);
        f.dictionary = &.{};
    }

    fn get(ctx: *anyopaque, pos: usize) error{ PageNotFetched, OutOfMemory }![]const u8 {
        const f: *Feed = @ptrCast(@alignCast(ctx));
        if (pos >= f.head) _ = f.reach(pos - f.head + f.from) catch |err| {
            if (err == error.OutOfMemory) return error.OutOfMemory;
            f.err = err;
            return error.PageNotFetched;
        };
        // It may just have turned out to be the dictionary.
        return if (pos < f.head) f.dictionary[pos..] else f.here();
    }

    fn here(f: *const Feed) []u8 {
        return f.held.items[f.past..];
    }

    /// Let go of all pages before the one that begins at `at`, and hold that one whole. Null if it is damaged, or cut
    /// short by the end of the chunk; then what there is of it is held.
    fn reach(f: *Feed, at: usize) !?Page {
        if (at < f.first.at) return error.BadCursor;
        while (f.first.at < at) {
            const p = Page.read(f.here()) catch break; // never: it was given out whole
            f.past += p.size;
            f.first = .{ .at = f.first.at + p.size, .row = f.first.row + p.rows };
        }
        if (f.first.row > 0 and f.first.at -| f.head >= f.grow_at) {
            f.grow_at = std.math.maxInt(usize);
            if (f.file == .far) {
                if (f.file.far.widen) |cb| cb(f.file.far.ctx, f.file.far.piece) else f.widen(f.file.far.ask);
            }
        }
        f.refused = 0;
        while (true) {
            const n = f.here().len;
            var size = f.page; // as far as anybody knows, before its header is here
            var known = false;
            const more = if (Page.read(f.here())) |p| more: {
                if (p.size <= n) {
                    if (p.dictionary and f.first.at == 0) f.keep(p.size) catch |err| {
                        f.refused = p.size;
                        return err;
                    };
                    f.page = p.size;
                    if (f.file == .far) f.sendFor(f.file.far.ask);
                    return p;
                }
                size = p.size;
                known = true;
                break :more size - n;
            } else |_| more: {
                // Not all of a header, it seems: twice as much then. But a damaged one never ends.
                if (n >= longest) return null;
                break :more @max(1, n);
            };
            const went = f.goOn(more) catch |err| {
                if (err == error.OutOfMemory and known) f.refused = size;
                return err;
            };
            if (!went) return null;
        }
    }

    /// Hold more of the chunk: what was sent for next, or else at least `n` bytes, if there are so many. False if there
    /// is nothing left.
    fn goOn(f: *Feed, n: usize) !bool {
        if (f.coming.items.len > 0) {
            const load = f.coming.items[0];
            try f.file.far.wait(f.file.far.ctx, load);
            const all = load.into.len;
            f.close();
            if (f.held.items.len == 0) {
                f.held.deinit(f.a);
                f.held = .fromOwnedSlice(load.into);
                load.into = &.{};
            } else {
                // A page that is larger than all that was sent for grows only once.
                const most = f.held.items.len + @max(n, all);
                try f.held.ensureTotalCapacityPrecise(f.a, @min(f.span.len - f.first.at, most));
                f.held.appendSliceAssumeCapacity(load.into);
            }
            f.ahead -= all;
            f.free(f.coming.orderedRemove(0));
            return true;
        }
        const read = f.first.at + f.here().len;
        const left = f.span.len - read;
        if (left == 0) return false;
        f.close();
        var m = @min(left, @max(n, f.page, f.share -| f.held.items.len));
        f.held.ensureTotalCapacityPrecise(f.a, f.held.items.len + m) catch {
            // More than what is due is only to save requests, and it may have been a guess. A page's beginning says how
            // large it is.
            m = @min(left, @max(n, @min(f.page, beginning)));
            try f.held.ensureTotalCapacityPrecise(f.a, f.held.items.len + m);
        };
        try f.file.read(f.span.start + read, f.held.unusedCapacitySlice()[0..m]);
        f.held.items.len += m;
        return true;
    }

    /// Move what is held to where the bytes were that nobody wants any more.
    fn close(f: *Feed) void {
        if (f.past == 0) return;
        const rest = f.here();
        std.mem.copyForwards(u8, f.held.items, rest);
        f.held.items.len = rest.len;
        f.past = 0;
    }

    /// Widen this feed to its full room and queue any remaining requests within `most`.
    pub fn widen(f: *Feed, ask: Fetcher.Ask) void {
        f.grow_at = std.math.maxInt(usize);
        if (f.share < f.most) f.share = f.most;
        if (f.step < f.full_step) f.step = f.full_step;
        f.sendFor(ask);
    }

    /// Send for what comes next, as far as there is room for it. Without the memory it is asked for when it is due.
    pub fn sendFor(f: *Feed, ask: Fetcher.Ask) void {
        if (f.step == 0) return;
        while (true) {
            const at = f.first.at + f.here().len + f.ahead;
            const n = @min(f.step, f.span.len - at);
            if (n == 0 or f.held.capacity + f.ahead + n > f.share) return;
            f.coming.ensureUnusedCapacity(f.a, 1) catch return;
            const load = f.a.create(Load) catch return;
            const into = f.a.alloc(u8, n) catch return f.a.destroy(load);
            load.* = .{ .start = f.span.start + at, .into = into, .piece = f.file.far.piece };
            f.coming.appendAssumeCapacity(load);
            f.ahead += n;
            ask(f.file.far.ctx, load);
        }
    }

    /// The dictionary is what `held` begins with. It gets memory of its own, or what follows it does if that is less.
    fn keep(f: *Feed, size: usize) !void {
        const rest = f.held.items[size..];
        if (rest.len < size) {
            var own: std.ArrayList(u8) = .empty;
            try own.appendSlice(f.a, rest);
            errdefer own.deinit(f.a);
            f.held.shrinkRetainingCapacity(size);
            f.dictionary = try f.held.toOwnedSlice(f.a);
            f.held = own;
        } else {
            f.dictionary = try f.a.dupe(u8, f.held.items[0..size]);
            f.past = size;
        }
        f.head = size;
        f.first = .{ .at = size };
        f.from = size;
        f.mark = f.first;
    }

    /// A tile begins with row `row`, and none before it is wanted any more. The page that has it is held then, and
    /// returned if it is a plain one.
    pub fn begin(f: *Feed, row: usize) !?struct { page: Page, end: usize } {
        var at = f.first.at;
        while (true) {
            const p = try f.reach(at);
            // Whoever opens a damaged page says what is the matter with it.
            const end = f.first.row +| if (p) |one| one.rows else 0;
            if (p == null or end > row) {
                f.mark = f.first;
                return if (p) |page| if (page.plain) .{ .page = page, .end = end } else null else null;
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
    /// How long its payload is once it is decompressed.
    unpacked: usize,
    rows: usize,
    header: usize = 0,
    values: usize = 0,
    rep_len: usize = 0,
    dictionary: bool,
    /// How many a dictionary has.
    entries: usize,
    /// Its values are there themselves, not as codes; `raw` is strictly PLAIN.
    plain: bool,
    raw: bool,
    /// It has a value for each row, as every page of a flat column does. Only V2 says how many it has of both.
    flat: bool,
    v2: bool,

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
        const unpacked = std.math.cast(usize, h.uncompressed_page_size) orelse return error.NegativeSize;
        var opened = unpacked;
        var rep_len: usize = 0;
        var values: usize = std.math.cast(usize, rows) orelse return error.BadPageCount;
        if (h.data_page_header_v2) |v2| {
            // Levels are never compressed.
            rep_len = std.math.cast(usize, v2.repetition_levels_byte_length) orelse return error.NegativeSize;
            const def = std.math.cast(usize, v2.definition_levels_byte_length) orelse return error.NegativeSize;
            if (rep_len > payload) return error.BadPageHeader;
            values = std.math.cast(usize, v2.num_values) orelse return error.BadPageCount;
            opened = if (!v2.is_compressed) 0 else opened -| (rep_len +| def);
        }
        return .{
            .size = r.pos + payload,
            .opened = opened,
            .unpacked = unpacked,
            .rows = std.math.cast(usize, rows) orelse return error.BadPageCount,
            .header = r.pos,
            .values = values,
            .rep_len = rep_len,
            .dictionary = h.type == .DICTIONARY_PAGE,
            .entries = if (h.dictionary_page_header) |x| std.math.cast(usize, x.num_values) orelse 0 else 0,
            .plain = if (encoding) |e| e != .RLE_DICTIONARY and e != .PLAIN_DICTIONARY else false,
            .raw = if (encoding) |e| e == .PLAIN else false,
            .flat = if (h.data_page_header_v2) |v2| v2.num_values == v2.num_rows else true,
            .v2 = h.type == .DATA_PAGE_V2,
        };
    }
};

test "engine read: a page is found wherever a read ended in its header" {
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
        for (0..10) |row| try t.expectEqual(row - row % 5 + 5, (try f.begin(row)).?.end);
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
        try t.expectEqual(5, (try cut.begin(0)).?.end);
        try t.expectEqual(null, try cut.begin(9));
    };
}

test "engine read: a small dictionary before a large page takes no more than its own size" {
    const t = std.testing;
    var chunk: std.ArrayList(u8) = .empty;
    defer chunk.deinit(t.allocator);
    for ([_]schema.PageType{ .DICTIONARY_PAGE, .DATA_PAGE }, [_]i32{ 100, 1_000_000 }) |kind, size| {
        var w: thrift.Writer = .init(t.allocator);
        defer w.deinit();
        const h: schema.PageHeader = .{
            .type = kind,
            .uncompressed_page_size = size,
            .compressed_page_size = size,
            .crc = null,
            .dictionary_page_header = if (kind == .DATA_PAGE) null else .{
                .num_values = 5,
                .encoding = .PLAIN,
                .is_sorted = null,
            },
            .data_page_header_v2 = null,
            .data_page_header = if (kind != .DATA_PAGE) null else .{
                .num_values = 5,
                .encoding = .RLE_DICTIONARY,
                .definition_level_encoding = .RLE,
                .repetition_level_encoding = .RLE,
            },
        };
        try h.write(&w);
        try chunk.appendSlice(t.allocator, w.buffer.items);
        try chunk.appendNTimes(t.allocator, 7, @intCast(size));
    }
    const all = chunk.items;
    // All at once, and in the smallest steps: then the dictionary comes alone.
    for ([_]usize{ all.len, 0 }) |share| for ([_]usize{ all.len + 400, all.len / 2 }) |room| {
        var budget: ledger.SharedBudget = .{ .limit = room };
        var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
        var f: Feed = .{
            .a = charged.allocator(),
            .file = .{ .mapped = all },
            .span = .{ .start = 0, .len = all.len },
            .share = share,
            .page = 120,
        };
        defer f.deinit();
        if (room > all.len) {
            try t.expectEqual(null, try f.begin(0)); // its values are codes
            try t.expect(f.dictionary.len > 100 and f.here().len > 1_000_000);
            try t.expectEqualSlices(u8, all[0..f.dictionary.len], f.dictionary);
            try t.expectEqualSlices(u8, all[f.dictionary.len..], f.here());
            // It isn't held twice, and the next reader gets it again.
            const more = f.source();
            more.unpacked.?(more.ctx);
            try t.expectEqual(0, f.dictionary.len);
            try t.expectEqual(0, try f.open(0));
            try t.expectEqualSlices(u8, all[0..f.head], try more.get(more.ctx, 0));
        } else {
            try t.expectError(error.OutOfMemory, f.begin(0));
            try t.expect(f.refused > 1_000_000);
        }
    };
}

test "engine read: growing feed stays at two pages until past initial step, including after a dictionary" {
    const t = std.testing;
    var chunk: std.ArrayList(u8) = .empty;
    defer chunk.deinit(t.allocator);
    try chunk.appendSlice(t.allocator, "PAR1");
    // One 256 KiB dictionary page followed by ten 64 KiB plain data pages (640 KiB of data, > 128 KiB initial step).
    for (0..11) |page_i| {
        const kind: schema.PageType = if (page_i == 0) .DICTIONARY_PAGE else .DATA_PAGE;
        const size: i32 = if (page_i == 0) 256 << 10 else 64 << 10;
        const rows: i32 = if (page_i == 0) 0 else 10;
        var w: thrift.Writer = .init(t.allocator);
        defer w.deinit();
        const h: schema.PageHeader = .{
            .type = kind,
            .uncompressed_page_size = size,
            .compressed_page_size = size,
            .crc = null,
            .dictionary_page_header = if (kind == .DATA_PAGE) null else .{
                .num_values = 5,
                .encoding = .PLAIN,
                .is_sorted = null,
            },
            .data_page_header_v2 = null,
            .data_page_header = if (kind != .DATA_PAGE) null else .{
                .num_values = rows,
                .encoding = .RLE_DICTIONARY,
                .definition_level_encoding = .RLE,
                .repetition_level_encoding = .RLE,
            },
        };
        try h.write(&w);
        try chunk.appendSlice(t.allocator, w.buffer.items);
        try chunk.appendNTimes(t.allocator, 3, @intCast(size));
    }
    const all = chunk.items;
    const data_len = all.len - 4;

    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var encoding_stats: std.ArrayList(schema.PageEncodingStats) = .empty;
    try encoding_stats.append(a, .{
        .page_type = @backingInt(schema.PageType.DATA_PAGE),
        .encoding = @backingInt(schema.Encoding.RLE_DICTIONARY),
        .count = 10,
    });
    const col_chunk: schema.ColumnChunk = .{
        .file_path = null,
        .file_offset = 4,
        .meta_data = .{
            .type = .BYTE_ARRAY,
            .encodings = .empty,
            .path_in_schema = .empty,
            .codec = .UNCOMPRESSED,
            .num_values = 100,
            .total_uncompressed_size = @intCast(data_len),
            .total_compressed_size = @intCast(data_len),
            .data_page_offset = 4,
            .index_page_offset = null,
            .dictionary_page_offset = null,
            .encoding_stats = encoding_stats,
        },
    };
    var rg: schema.RowGroup = .{
        .columns = .empty,
        .total_byte_size = @intCast(data_len),
        .num_rows = 100,
    };
    try rg.columns.append(a, col_chunk);
    var meta: schema.FileMetaData = .{
        .version = 1,
        .schema = .empty,
        .num_rows = 100,
        .created_by = null,
        .row_groups = .empty,
    };
    const col_slots = [_]C.ReadSlot{.of(0)};
    const plan: C.ReadPlan = .{
        .source = .of(0),
        .columns = &col_slots,
        .window = .{ .bytes = data_len, .segments = 1, .jobs = 4, .part = 256 << 10 },
    };
    const span = [_]parquet.Span{.{ .start = 4, .len = data_len }};
    const g: parquet.RowGroup = .{
        .meta = &meta,
        .rg = &rg,
        .segment = .{ .n = 0, .rows = 100, .footer = .{ .meta = &meta, .rg = &rg } },
        .to = 100,
        .spans = &span,
    };

    const Fake = struct {
        bytes: []const u8,
        feeds: ?*Feeds = null,
        queued: usize = 0,
        queued_bytes: usize = 0,
        widens: usize = 0,

        fn ask(ctx: *anyopaque, load: *Load) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.queued += 1;
            self.queued_bytes += load.into.len;
        }
        fn wait(ctx: *anyopaque, load: *Load) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            @memcpy(load.into, self.bytes[load.start..][0..load.into.len]);
            load.asked = load.into.len;
        }
        fn drop(_: *anyopaque, _: *Load) void {}
        fn widen(ctx: *anyopaque, _: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.widens += 1;
            if (self.feeds) |fs| for (fs.columns) |*col| if (col.*) |*one| one.widen(ask);
        }
    };

    // `.least`: stays capped at initial two-page share and never widens (remote.zig passes `leastRoom`).
    {
        var fake: Fake = .{ .bytes = all };
        const least = try leastRoom(g, plan);
        try t.expect(least < data_len);
        const feeds: *Feeds = try .init(t.allocator, .{ .far = .{
            .ctx = &fake,
            .piece = 0,
            .len = all.len,
            .ask = Fake.ask,
            .wait = Fake.wait,
            .drop = Fake.drop,
            .widen = Fake.widen,
        } }, g, plan, least, .least);
        defer feeds.deinit();
        fake.feeds = feeds;
        const one = &feeds.columns[0].?;
        one.sendFor(Fake.ask);
        const start_share = one.share;
        for ([_]usize{ 0, 10, 20, 40, 70 }) |row| {
            _ = try one.begin(row);
        }
        try t.expectEqual(@as(usize, 0), fake.widens);
        try t.expectEqual(start_share, one.share);
        try t.expect(one.share < data_len);
    }

    // `.grow`: starts below `data_len`, does NOT widen on the dictionary page or row 0, and widens once past `grow_at`.
    {
        var fake: Fake = .{ .bytes = all };
        const feeds: *Feeds = try .init(t.allocator, .{ .far = .{
            .ctx = &fake,
            .piece = 0,
            .len = all.len,
            .ask = Fake.ask,
            .wait = Fake.wait,
            .drop = Fake.drop,
            .widen = Fake.widen,
        } }, g, plan, data_len, .grow);
        defer feeds.deinit();
        fake.feeds = feeds;
        const one = &feeds.columns[0].?;
        one.sendFor(Fake.ask);
        try t.expect(one.share < data_len);
        const initial_bytes = fake.queued_bytes;
        try t.expect(initial_bytes <= one.share);
        // Opening row 0 reads the dictionary (which must NOT trigger widen since first.row == 0).
        _ = try one.begin(0);
        try t.expectEqual(@as(usize, 0), fake.widens);
        try t.expect(one.share < data_len);
        // Stepping past grow_at (in data bytes past the dictionary) triggers widen and queues the remainder.
        var row: usize = 10;
        while (row < 100 and fake.widens == 0) : (row += 10) _ = try one.begin(row);
        try t.expectEqual(@as(usize, 1), fake.widens);
        try t.expectEqual(data_len, one.share);
        try t.expect(fake.queued_bytes > initial_bytes);
        try t.expectEqual(data_len, fake.queued_bytes);
    }
}
