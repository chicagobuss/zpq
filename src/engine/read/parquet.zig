//! A row group is a source tile. Its bytes and any dictionary share the same lifetime.
const std = @import("std");
const C = @import("../contract.zig");
const schema = @import("../../core/schema.zig");
const column_types = @import("../../core/parquet/column_types.zig");
const decimal = @import("../../core/parquet/decimal.zig");
const frame = @import("../../core/parquet/frame.zig");
const bloom = @import("../../core/parquet/bloom.zig");
const Segment = @import("cuts.zig").Segment;
const forFilterOnly = @import("cuts.zig").forFilterOnly;
const decidesOrTests = @import("cuts.zig").decidesOrTests;
const covers = @import("../../core/filter/membership.zig").dictionaryCoversChunk;
const fast = @import("../../core/writer/fastpath.zig");
const consumer = @import("../../core/consumer/types.zig");
const RGSrc = consumer.RGSrc;
const A = std.mem.Allocator;

pub const Span = struct {
    start: usize,
    len: usize,
    /// Whether it takes these bytes to say which rows are wanted. If not, they are only wanted once a row is left.
    decides: bool = true,
    /// So many bytes at its start are a dictionary that may rule out the row group. Zero if there is none that could.
    asks: usize = 0,
};

/// Which file of its source a raw copy is from. The descriptor is only lent.
pub const Origin = struct {
    file: usize,
    len: usize,
    fd: ?std.posix.fd_t = null,
    stamp: ?frame.RawRowGroup.Stamp = null,
    next: frame.RawRowGroup.Next = .unknown,
    /// Asks a store for bytes that `RowGroup.beside` couldn't name.
    ask: ?struct {
        ctx: *const anyopaque,
        get: *const fn (ctx: *const anyopaque, a: A, start: usize, len: usize) anyerror![]const u8,
    } = null,

    /// `Parts.filter` for a file that isn't here: its header says how long it is.
    fn filter(o: Origin, a: A, cm: *const schema.ColumnMetaData) !?[]const u8 {
        const ask = o.ask orelse return null;
        if (cm.bloom_filter_length != null) return null;
        const from = std.math.cast(usize, cm.bloom_filter_offset orelse return null) orelse return null;
        if (from >= o.len) return null;
        const most = o.len - from;
        const header = bloom.parseHeader(try ask.get(ask.ctx, a, from, @min(most, 64))) orelse return null;
        const len = header.len + @as(usize, header.num_bytes);
        return if (len > most) null else try ask.get(ask.ctx, a, from, len);
    }
};

fn placed(start: ?i64, len: ?i32) ?Span {
    const from = std.math.cast(usize, start orelse return null) orelse return null;
    const n = std.math.cast(usize, len orelse return null) orelse return null;
    return if (n == 0) null else .{ .start = from, .len = n };
}

/// The parts of a file that have what is wanted, one after another in `bytes`. A mapped file is one part, or sits in
/// `fallback` behind spans copied out of it.
pub const Parts = struct {
    spans: []const Span,
    bytes: []const u8,
    fallback: []const u8 = &.{},

    /// The bytes of the part that has `want`, and where in the file they begin.
    pub fn with(p: Parts, want: Span) !RGSrc {
        var at: usize = 0;
        for (p.spans) |span| {
            if (span.start <= want.start and want.start - span.start +| want.len <= span.len)
                return .{ .bytes = p.bytes[at..][0..span.len], .byte_origin = span.start };
            at += span.len;
        }
        if (want.start <= p.fallback.len and want.len <= p.fallback.len - want.start)
            return .{ .bytes = p.fallback, .byte_origin = 0 };
        return error.BadRange;
    }

    pub fn get(p: Parts, want: Span) ![]const u8 {
        const part = try p.with(want);
        return part.bytes[want.start - @as(usize, @intCast(part.byte_origin)) ..][0..want.len];
    }

    /// Null if the footer has no such place, or none that is in the file.
    pub fn stated(p: Parts, start: ?i64, len: ?i32) ?[]const u8 {
        return p.get(placed(start, len) orelse return null) catch null;
    }

    /// Older writers say where a Bloom filter begins, but not how long it is. That is in its header.
    fn filter(p: Parts, cm: *const schema.ColumnMetaData) ?[]const u8 {
        if (cm.bloom_filter_length) |len| return p.stated(cm.bloom_filter_offset, len);
        const from = std.math.cast(usize, cm.bloom_filter_offset orelse return null) orelse return null;
        const part = p.with(.{ .start = from, .len = 1 }) catch return null;
        const rest = part.bytes[from - @as(usize, @intCast(part.byte_origin)) ..];
        const header = bloom.parseHeader(rest) orelse return null;
        const len = header.len + @as(usize, header.num_bytes);
        return if (len > rest.len) null else rest[0..len];
    }
};

pub const RowGroup = struct {
    meta: *const schema.FileMetaData,
    rg: *const schema.RowGroup,
    segment: Segment,
    /// The segment has the rows from this one on, and up to `to`. All others count from the row group's first one.
    from: usize = 0,
    to: usize,
    /// The filter every row is known to pass. The columns only it needs are then neither fetched nor decoded.
    passed: ?C.ProgramId = null,
    /// The parts of the file that hold what the plan wants, by offset: at first each column's chunk by itself. A reader
    /// that pays for each request joins some of them (remote.zig). A copy of all columns wants one piece.
    spans: []const Span,

    pub fn init(
        a: A,
        meta: *const schema.FileMetaData,
        n: usize,
        rg: *const schema.RowGroup,
        len: usize,
        plan: C.ReadPlan,
    ) !RowGroup {
        const rows = std.math.cast(usize, rg.num_rows) orelse return error.BadMetadata;
        const segment: Segment = .{ .n = n, .rows = rows, .footer = .{ .meta = meta, .rg = rg } };
        const passed = segment.passes(plan);
        var g: RowGroup = .{ .meta = meta, .rg = rg, .segment = segment, .to = rows, .passed = passed, .spans = &.{} };
        if (g.copiesAll(plan)) {
            const all = try fast.rowGroupByteRange(rg, len) orelse return error.InvalidColumnOffsets;
            g.spans = try a.dupe(Span, &.{.{ .start = all.start, .len = all.len }});
            return g;
        }
        // A list of positions says by itself which rows are wanted, so that no column has to.
        const choosy = for (plan.cuts) |cut| {
            if (cut == .keys_of and cut.keys_of.at == .position) break true;
        } else for (plan.columns) |slot| {
            if (decidesOrTests(plan, (slot.physical() orelse continue).id, passed != null)) break true;
        } else false;
        var spans: std.ArrayList(Span) = try .initCapacity(a, plan.columns.len);
        for (0..plan.columns.len) |i| {
            var span = try g.chunk(plan, i, len) orelse continue;
            span.decides = !choosy or decidesOrTests(plan, plan.columns[i].column.id, passed != null);
            span.asks = g.asked(plan, plan.columns[i].column.id);
            if (span.len > 0) spans.appendAssumeCapacity(span);
        }
        std.mem.sort(Span, spans.items, {}, struct {
            fn before(_: void, x: Span, y: Span) bool {
                return x.start < y.start;
            }
        }.before);
        g.spans = spans.items;
        return g;
    }

    /// Where the file of `len` bytes holds what slot `i` of the plan reads. Null when it reads nothing.
    pub fn chunk(g: RowGroup, plan: C.ReadPlan, i: usize, len: usize) !?Span {
        const id = (plan.columns[i].physical() orelse return null).id.index();
        if (id >= g.rg.columns.items.len) return error.BadColumn;
        if (try g.reads(plan, i) != i) return null;
        consumer.enterChunk(g.rg, id);
        const cm = g.rg.columns.items[id].meta_data orelse return error.BadMetadata;
        const all = fast.chunkRange(&cm, len) orelse return error.InvalidColumnOffsets;
        return .{ .start = all.start, .len = all.len };
    }

    /// The size of the dictionary page of column `id`, if a cut can be decided by it and enough of the chunk comes
    /// after it that the disk needn't read then.
    fn asked(g: RowGroup, plan: C.ReadPlan, id: C.ColumnId) usize {
        const cut = for (plan.cuts) |cut| {
            if (cut == .column and cut.column.id == id and !cut.column.keep_null and !cut.column.seen and cut.column.set != .all) break true;
        } else false;
        if (g.passed != null or !cut) return 0;
        const cm = &(g.rg.columns.items[id.index()].meta_data orelse return 0);
        const len = g.dictionaryOf(id.index()) orelse return 0;
        return if (covers(cm) and g.storedOf(id.index()) - len >= 64 << 10) len else 0;
    }

    pub fn size(g: RowGroup) usize {
        var n: usize = 0;
        for (g.spans) |span| n +|= span.len;
        return n;
    }

    /// How large the data pages of column `id` are on average, as they are stored. Null if the footer doesn't say how
    /// many there are.
    pub fn pageSize(g: RowGroup, id: usize) ?usize {
        return g.storedOf(id) / (g.pageCount(id) orelse return null);
    }

    /// The size of a column's dictionary page as it is stored, if the footer says that there is one before the others.
    fn dictionaryOf(g: RowGroup, id: usize) ?usize {
        const cm = g.rg.columns.items[id].meta_data orelse return null;
        const from = cm.dictionary_page_offset orelse return null;
        const len = std.math.cast(usize, cm.data_page_offset -| from) orelse return null;
        return if (len > 0 and len <= g.storedOf(id)) len else null;
    }

    fn pageCount(g: RowGroup, id: usize) ?usize {
        const cm = if (g.rg.columns.items[id].meta_data) |*cm| cm else return null;
        const stats = cm.encoding_stats orelse return null;
        var n: usize = 0;
        for (stats.items) |one| switch (one.page_type) {
            @backingInt(schema.PageType.DATA_PAGE), @backingInt(schema.PageType.DATA_PAGE_V2) => {
                n +|= std.math.cast(usize, one.count) orelse return null;
            },
            else => {},
        };
        return if (n == 0) null else n;
    }

    /// About how much memory the wanted columns take once decoded: their pages, decompressed, and a value for each row.
    pub fn decoded(g: RowGroup, plan: C.ReadPlan) usize {
        var n: usize = 0;
        for (plan.columns, 0..) |slot, i| {
            const own = slot.physical() orelse {
                n +|= g.segment.rows *| @sizeOf(i64);
                continue;
            };
            const id = own.id.index();
            if (own.wants != .value) n +|= g.segment.rows / 8; // the bits that are its answer
            if (id >= g.rg.columns.items.len or (g.reads(plan, i) catch null) != i) continue;
            const cm = g.rg.columns.items[id].meta_data orelse continue;
            const se = g.meta.settledSchema(cm.leaf);
            const value: usize = if (own.wants != .value) 0 else if (se != null and decimal.kindFromSchema(&se.?) != null) blk: {
                const k = decimal.kindFromSchema(&se.?).?;
                const narrow = k.precision <= 18;
                const dst: usize = if (narrow) 8 else @sizeOf(i128);
                if (g.meta.widened(cm.leaf) != null) {
                    // Widened/rescaled decimals keep f64 view + exact i128 + tile storage.
                    break :blk 8 + @sizeOf(i128) + dst;
                }
                break :blk switch (cm.type) {
                    .INT32 => 4 + dst,
                    .INT64 => if (narrow) 8 else 8 + dst,
                    .FIXED_LEN_BYTE_ARRAY => if (narrow) @as(usize, @sizeOf(i128) + 8) else @sizeOf(i128),
                    .BYTE_ARRAY => @sizeOf(C.Text) + if (narrow) @as(usize, @sizeOf(i128) + 8) else @sizeOf(i128),
                    else => @sizeOf(i128),
                };
            } else switch (cm.type) {
                .BOOLEAN => 1,
                .INT32, .FLOAT => 4 + 8, // as it is stored, then widened
                .INT64 => if (se != null and schema.isUnsignedInt64(se.?)) 8 + @sizeOf(i128) else 8,
                .DOUBLE => 8,
                .INT96 => @sizeOf(i128),
                .FIXED_LEN_BYTE_ARRAY => blk: {
                    const width: usize = if (se) |e| if (e.type_length) |l| if (l > 0) @intCast(l) else 0 else 0 else 0;
                    break :blk @max(@sizeOf(i128), @sizeOf(C.Text) +| width);
                },
                else => @sizeOf(C.Text),
            };
            const nulls_too = 4; // whether it is NULL
            n +|= std.math.lossyCast(usize, cm.total_uncompressed_size) +| g.segment.rows *| (value + nulls_too);
        }
        return n;
    }

    /// What the pages of the wanted columns take unpacked, as the footer says.
    pub fn unpacked(g: RowGroup, plan: C.ReadPlan) usize {
        var n: usize = 0;
        for (plan.columns, 0..) |slot, i| {
            if ((g.reads(plan, i) catch null) != i) continue;
            n +|= g.unpackedOf(slot.column.id.index());
        }
        return n;
    }

    fn storedOf(g: RowGroup, id: usize) usize {
        if (id >= g.rg.columns.items.len) return 0;
        const cm = g.rg.columns.items[id].meta_data orelse return 0;
        return std.math.lossyCast(usize, cm.total_compressed_size);
    }

    fn unpackedOf(g: RowGroup, id: usize) usize {
        if (id >= g.rg.columns.items.len) return 0;
        const cm = g.rg.columns.items[id].meta_data orelse return 0;
        return std.math.lossyCast(usize, cm.total_uncompressed_size);
    }

    fn dictionaryUnpackedOf(g: RowGroup, id: usize) usize {
        const stored = g.dictionaryOf(id) orelse return 0;
        return std.math.lossyCast(usize, @as(u128, stored) * g.unpackedOf(id) / @max(1, g.storedOf(id)));
    }

    /// About how much a worker holds of it at a time: a tile of at most `rows` rows, a page of each column, and its
    /// dictionary as it is stored, unpacked and as values. If the footer doesn't say how many pages a column has, it
    /// may be a single one: some writers make no more.
    pub fn held(g: RowGroup, plan: C.ReadPlan, rows: usize) usize {
        const all = g.decoded(plan);
        if (g.segment.rows <= rows) return all;
        var pages: usize = 0;
        var dictionaries: usize = 0;
        for (plan.columns, 0..) |slot, i| {
            const id = (slot.physical() orelse continue).id.index();
            if (id >= g.rg.columns.items.len or (g.reads(plan, i) catch null) != i) continue;
            const cm = g.rg.columns.items[id].meta_data orelse continue;
            if (g.dictionaryOf(id)) |stored| {
                const opened = @as(u128, stored) * g.unpackedOf(id) / @max(1, g.storedOf(id));
                dictionaries +|= stored +| 2 *| std.math.lossyCast(usize, opened);
            }
            const page = if (cm.codec == .UNCOMPRESSED) 0 else g.unpackedOf(id) / (g.pageCount(id) orelse 1);
            pages +|= @min(g.unpackedOf(id), @max(1 << 20, page));
        }
        return dictionaries +| @min(all, pages +| @as(usize, @intCast(@as(u128, all) * rows / g.segment.rows)));
    }

    /// The columns that a raw copy hands out, in the order of the plan's slots: those whose values somebody looks at.
    fn copied(g: RowGroup, plan: C.ReadPlan, i: usize) ?usize {
        const slot = plan.columns[i].physical() orelse return null;
        return if (slot.wants != .value or g.omits(plan, slot)) null else slot.id.index();
    }

    /// Whether a raw copy hands out all columns of the file, in the file's order.
    fn copiesAll(g: RowGroup, plan: C.ReadPlan) bool {
        if (plan.mode != .raw) return false;
        var n: usize = 0;
        for (0..plan.columns.len) |i| if (g.copied(plan, i)) |id| {
            if (id != n) return false;
            n += 1;
        };
        return n == g.rg.columns.items.len;
    }

    /// Whether `whole` copies it. Nobody filters a copy, so the footer has to prove that every row passes the whole
    /// filter.
    pub fn copyable(g: RowGroup, plan: C.ReadPlan, cuts: []const C.Cut) bool {
        if (plan.filter != null and g.passed == null) return false;
        return g.segment.judge(cuts) == .every and canCopyMeta(g.meta);
    }

    /// For a raw copy: the row group's chunks as they are in the file, if every row of it is wanted and its storage can
    /// be copied faithfully alongside encoded rows. `file` has the pages, and also the
    /// indexes and Bloom filters that go with them. A frame with all columns has its pages in one piece too.
    pub fn whole(g: RowGroup, a: A, plan: C.ReadPlan, file: Parts, cuts: []const C.Cut, its: Origin) !?C.Offer {
        if (!g.copyable(plan, cuts)) return null;
        const chunks = try a.alloc(frame.RawRowGroup.Chunk, plan.columns.len);
        var n: usize = 0;
        for (0..plan.columns.len) |i| if (g.copied(plan, i)) |id| {
            if (id >= g.rg.columns.items.len) return error.BadColumn;
            consumer.enterChunk(g.rg, id);
            const own = &g.rg.columns.items[id];
            const cm = if (own.meta_data) |*cm| cm else return error.BadMetadata;
            const at = fast.chunkRange(cm, its.len) orelse return error.InvalidColumnOffsets;
            chunks[n] = .{
                .leaf = id,
                .origin = at.start,
                .bytes = if (at.len == 0) "" else try file.get(.{ .start = at.start, .len = at.len }),
                .column_index = file.stated(own.column_index_offset, own.column_index_length),
                .offset_index = file.stated(own.offset_index_offset, own.offset_index_length),
                .bloom = file.filter(cm) orelse try its.filter(a, cm),
            };
            n += 1;
        };
        const all: Span = if (g.copiesAll(plan)) g.spans[0] else .{ .start = 0, .len = 0 };
        const bytes = if (all.len == 0) "" else try file.get(all);
        const raw = try a.create(frame.RawRowGroup);
        raw.* = .{
            .meta = g.meta,
            .rg = g.rg,
            .byte_origin = all.start,
            .chunks = chunks[0..n],
            .source_id = plan.source.index(),
            .file_id = its.file,
            .fd = its.fd,
            .stamp = its.stamp,
            .next = its.next,
        };
        return .{ .frame = .{
            .segment = g.segment.n,
            .rows = g.segment.rows,
            .format = frame.format,
            .metadata = raw,
            .bytes = bytes,
            .retain = retain,
        } };
    }

    /// The spans, and if `whole` will copy them, the places of the indexes and Bloom filters. The file has `len` bytes.
    /// Older writers don't say how long a filter is, so it is asked for by itself (`Origin.filter`).
    pub fn beside(g: RowGroup, a: A, plan: C.ReadPlan, cuts: []const C.Cut, len: usize) ![]const Span {
        if (plan.mode != .raw or !g.copyable(plan, cuts)) return a.dupe(Span, g.spans);
        var spans: std.ArrayList(Span) = try .initCapacity(a, g.spans.len + 3 * plan.columns.len);
        spans.appendSliceAssumeCapacity(g.spans);
        for (0..plan.columns.len) |i| if (g.copied(plan, i)) |id| {
            const own = &g.rg.columns.items[id];
            const cm = if (own.meta_data) |*cm| cm else continue;
            for ([_]?Span{
                placed(own.column_index_offset, own.column_index_length),
                placed(own.offset_index_offset, own.offset_index_length),
                placed(cm.bloom_filter_offset, cm.bloom_filter_length),
            }) |place| {
                const span = place orelse continue;
                if (span.start < len and span.len <= len - span.start) spans.appendAssumeCapacity(span);
            }
        };
        return spans.items;
    }

    /// The slot that reads the column's chunk for slot `i`, often itself. Null if it takes no reading to answer that
    /// slot, or nobody will look at it.
    pub fn reads(g: RowGroup, plan: C.ReadPlan, i: usize) !?usize {
        const slot = plan.columns[i].physical() orelse return null;
        if (try g.full(slot)) return null;
        if (g.omits(plan, slot)) return null;
        if (slot.wants != .group) return i;
        var first: ?usize = null;
        for (plan.columns, 0..) |another, k| if (another.reads(slot.id)) {
            const other = another.column;
            if (other.wants == .group) {
                if (first == null and !try g.full(other)) first = k;
            } else if (!g.omits(plan, other) and !try g.full(other)) return k;
        };
        return first;
    }

    /// Whether nobody will look at the slot. The filter never asks for a group.
    fn omits(g: RowGroup, plan: C.ReadPlan, slot: C.ReadSlot.Physical) bool {
        if (std.mem.indexOfScalar(C.ColumnId, plan.unread, slot.id) != null) return true;
        return g.passed != null and forFilterOnly(plan, slot.id);
    }

    /// Whether this file's schema already says that every row has what the slot asks for.
    pub fn full(g: RowGroup, slot: C.ReadSlot.Physical) !bool {
        return slot.wants != .value and try g.level(slot) == 0;
    }

    /// The definition level from which on a row of this file has what the slot asks for.
    pub fn level(g: RowGroup, slot: C.ReadSlot.Physical) !u32 {
        const id = slot.id.index();
        if (id >= g.rg.columns.items.len) return error.BadColumn;
        const names = switch (slot.wants) {
            .value, .presence => {
                const cm = g.rg.columns.items[id].meta_data orelse return error.BadMetadata;
                const lv = g.meta.storedLevels(cm.leaf) orelse return error.BadMetadata;
                if (slot.wants == .presence and lv.max_rep == 1)
                    if (@import("../../core/parquet/meaning.zig").floatListAt(g.meta, cm.leaf)) |fl|
                        if (!fl.outer_opt) return 0;
                return @intCast(lv.max_def);
            },
            .group => |names| names,
        };
        var leaves: schema.LeafIterator = .init(g.meta.stored orelse g.meta.schema.items);
        while (leaves.next()) |leaf| if (leaf.index == id) {
            if (names == 0 or names >= leaf.path.len or leaf.max_rep > 0) return error.BadColumn;
            return leaves.group_levels[names - 1][0];
        };
        return error.BadMetadata;
    }
};

/// Where this thread failed with `err`: in row group `at` of file `file`. What decodes marks which column it is at.
pub fn placeOf(err: anyerror, file: usize, at: usize) C.Place {
    const in_group: C.Place = .{ .file = file, .row_group = at };
    if (!consumer.isDecodeError(err)) return in_group;
    const site = consumer.decodeFailure() orelse return in_group;
    return .{
        .file = file,
        .row_group = at,
        .column = .of(site.column),
        .page = site.page,
        .encoding = if (site.encoding) |encoding| @backingInt(encoding) else null,
        .value = site.value,
    };
}

/// What of a row group takes memory beside the pages that are unpacked: nothing, or the pages as they are stored too. A
/// page may not have had room even like that. `largest`: of all pages at hand, unpacked.
pub const Beside = union(enum) { nothing, stored: struct { refused: ?Stored, largest: ?Stored } };
pub const Stored = struct { column: usize, page: usize, dictionary: bool };

/// The same for a reader that has the row group at hand. It also knows of a page that there was no memory for. `rows`:
/// the most in a tile.
pub fn placeIn(
    g: RowGroup,
    plan: C.ReadPlan,
    rows: usize,
    err: anyerror,
    file: usize,
    at: usize,
    beside: Beside,
) C.Place {
    var place = placeOf(err, file, at);
    if (err != error.OutOfMemory) return place;
    const all = g.unpacked(plan) +| if (beside == .stored) g.size() else 0;
    var page: usize = 0;
    var own: usize = 0;
    if (beside == .stored) if (beside.stored.refused) |one| {
        place.column = .of(one.column);
        page = one.page;
        own = if (one.dictionary)
            page *| (g.pageCount(one.column) orelse 1)
        else
            g.storedOf(one.column) -| (g.dictionaryOf(one.column) orelse 0);
    };
    if (page == 0) {
        page = consumer.refusedPage() orelse return place;
        const site = consumer.decodeFailure() orelse return place;
        if (page == 0) return place;
        place.column = .of(site.column);
        place.page = site.page;
        const dictionary = site.page == 0 and g.dictionaryOf(site.column) != null;
        own = if (dictionary)
            page *| (g.pageCount(site.column) orelse 1)
        else
            g.unpackedOf(site.column) -| g.dictionaryUnpackedOf(site.column);
    }
    // One that did have room may be what took it.
    if (beside == .stored) if (beside.stored.largest) |one| if (one.page > page) {
        place.column = .of(one.column);
        place.page = null;
        page = one.page;
        own = if (one.dictionary)
            page *| (g.pageCount(one.column) orelse 1)
        else
            g.unpackedOf(one.column) -| g.dictionaryUnpackedOf(one.column);
    };
    // Whoever wrote the file has cut all columns alike, as far as anybody can tell without reading them. A dictionary
    // says nothing about that.
    const each = std.math.lossyCast(usize, @as(u128, all) * page / @max(page, own));
    // Decoded dictionaries stay live across the row group alongside the data pages (matching `RowGroup.held`).
    var dictionaries: usize = 0;
    for (plan.columns, 0..) |slot, i| {
        const id = (slot.physical() orelse continue).id.index();
        if (id >= g.rg.columns.items.len or (g.reads(plan, i) catch null) != i) continue;
        dictionaries +|= 2 *| g.dictionaryUnpackedOf(id);
    }
    // The texts of a tile that takes several pages are copied.
    const tile: usize = @intCast(@as(u128, g.decoded(plan)) * @min(rows, g.segment.rows) / @max(1, g.segment.rows));
    place.room = .{ .page = page, .all = @max(page, each) +| dictionaries +| tile };
    return place;
}

/// What `placeOf` goes by, for whoever reads something else before the error is said.
pub const failedAt = consumer.decodeFailure;
pub const setFailedAt = consumer.setDecodeFailure;

/// This thread begins on another row group.
pub fn forgetPlace() void {
    consumer.setDecodeFailure(null);
}

/// Whether `kept_columns` (ascending, unique) equals the exact set of columns a raw copy emits.
/// When true, `footer.Group.kept_unpacked` equals the copied frame's uncompressed bytes.
pub fn keptMatchesCopied(plan: C.ReadPlan, kept_columns: []const u32) bool {
    var idx: usize = 0;
    for (plan.columns) |slot| {
        const own = slot.physical() orelse continue;
        if (own.wants != .value) continue;
        if (std.mem.indexOfScalar(C.ColumnId, plan.unread, own.id) != null) continue;
        if (plan.filter != null and forFilterOnly(plan, own.id)) continue;
        if (idx >= kept_columns.len or kept_columns[idx] != @as(u32, @intCast(own.id.index()))) return false;
        idx += 1;
    }
    return idx == kept_columns.len;
}

/// Whether a read has a column that may leave the file only with its whole row group. Then it hands out frames alone.
/// INT96 is such a column where all rows are copied: nobody writes one from its values.
pub fn mustCopy(source: C.Source, plan: C.ReadPlan) !bool {
    for (source.unsupported) |one| if (one.reason == .copy_only) for (plan.columns) |slot| {
        if (slot.reads(one.column)) return if (plan.mode == .raw) true else error.UnsupportedColumn;
    };
    if (plan.mode != .raw or plan.filter != null or plan.cuts.len > 0) return false;
    return for (plan.columns) |slot| {
        const own = slot.physical() orelse continue;
        const id = own.id.index();
        if (id >= source.schema.len or source.schema[id].meaning != .int96 or own.wants != .value) continue;
        if (std.mem.indexOfScalar(C.ColumnId, plan.unread, own.id) == null) break true;
    } else false;
}

/// Whether every row group of such a file can be written as it is, next to rows that were encoded.
pub fn canCopyMeta(meta: *const schema.FileMetaData) bool {
    if (column_types.converted(meta, null)) return false;
    var leaves: schema.LeafIterator = .init(meta.schema.items);
    while (leaves.next()) |leaf| {
        const e = leaf.element;
        if (decimal.kindFromSchema(e) != null) {
            if (e.type == .BYTE_ARRAY) return false;
            if (e.type == .FIXED_LEN_BYTE_ARRAY and ((e.type_length orelse 0) < 1 or (e.type_length orelse 0) > 16))
                return false;
        }
        if (e.isNullType() and e.type != .INT32) return false;
    }
    return true;
}

/// The values of a column that only says which rows have one.
pub fn trues(n: usize) []const bool {
    return all_true[0..n];
}
const all_true: [C.Lease.most_rows]bool = @splat(true);

/// `n` rows that are all NULL.
pub fn nulls(a: A, lane: C.Lane, n: usize) !C.Column {
    const valid = try a.alloc(u64, (n + 63) / 64);
    @memset(valid, 0);
    switch (lane) {
        inline else => |tag| {
            const values = try a.alloc(@typeInfo(@FieldType(C.Plain, @tagName(tag))).pointer.child, n);
            @memset(values, switch (tag) {
                .boolean => false,
                .bytes => "",
                else => 0,
            });
            return .{ .valid = valid, .data = @unionInit(@FieldType(C.Column, "data"), @tagName(tag), values) };
        },
    }
}

/// A raw row group that needs neither the file nor the reader any more.
pub fn retain(f: C.Frame, a: A) !C.Frame {
    const raw: *const frame.RawRowGroup = @ptrCast(@alignCast(f.metadata orelse return error.BadMetadata));
    const own = try a.create(frame.RawRowGroup);
    var kept = f;
    kept.bytes = if (f.bytes.len == 0) "" else try a.dupe(u8, f.bytes);
    own.* = try raw.cloneWithSpan(a, f.bytes, kept.bytes);
    kept.metadata = own;
    return kept;
}

/// The levels of most columns that may be NULL say that no row is. Then nobody needs bits.
pub fn validity(a: A, levels: ?[]const u32, present: u32, n: usize) ![]const u64 {
    const def = levels orelse return &.{};
    if (def.len != n) return error.BadColumn;
    const Lanes = @Vector(64, u32);
    var bits: []u64 = &.{};
    for (0..(n + 63) / 64) |k| {
        const rest = def[k * 64 ..];
        var some: [64]u32 = @splat(0);
        const all = rest.len >= 64;
        if (!all) @memcpy(some[0..rest.len], rest);
        const lanes: Lanes = if (all) rest[0..64].* else some;
        const word: u64 = @bitCast(lanes >= @as(Lanes, @splat(present)));
        if (bits.len == 0) {
            // The first with a NULL in it. Before it there was none.
            if (@popCount(word) == @min(64, rest.len)) continue;
            bits = try a.alloc(u64, (n + 63) / 64);
            @memset(bits[0..k], ~@as(u64, 0));
        }
        bits[k] = word;
    }
    return bits;
}

test "engine read: a column gets bits only if one of its rows is NULL" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    var levels: [130]u32 = @splat(2);
    for ([_]usize{ 0, 1, 63, 64, 65, 130 }) |n| {
        try t.expectEqual(0, (try validity(arena.allocator(), levels[0..n], 2, n)).len);
        for (0..n) |absent| {
            levels[absent] = @intCast(absent % 2); // NULL itself, or something around it is
            defer levels[absent] = 2;
            const bits = try validity(arena.allocator(), levels[0..n], 2, n);
            try t.expectEqual((n + 63) / 64, bits.len);
            for (0..n) |i| try t.expectEqual(i != absent, C.isSet(bits, i));
        }
    }
    try t.expectError(error.BadColumn, validity(arena.allocator(), &levels, 2, 129));
}
