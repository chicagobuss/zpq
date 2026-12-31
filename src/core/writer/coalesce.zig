//! Whole-source-group compaction, parquet-format 2.14.0. Only dictionary index payloads are reencoded.
const std = @import("std");
const schema = @import("../schema.zig");
const thrift = @import("../thrift.zig");
const fast = @import("fastpath.zig");
const enc = @import("encoder.zig");
const index = @import("page_index.zig");
const compression = @import("../parquet/compression.zig");
const rle = @import("../parquet/encoding/hybrid_rle.zig");
const bloom = @import("../parquet/bloom.zig");
const patch = @import("thrift_patch.zig");
const page_header = @import("page_header.zig");
const statistics = @import("../parquet/statistics.zig");
pub const Source = struct {
    bytes: []const u8,
    meta: *const schema.FileMetaData,
    rg: *const schema.RowGroup,
    fd: ?std.posix.fd_t = null,
    file_offsets: bool = false,
    /// Restore original file placement after owned staging rebases chunk offsets.
    file_offset_delta: usize = 0,
};
pub const Options = struct {
    dictionary_limit: ?usize = null,
    filter_fpp: []const ?f64 = &.{},
    strip_carried_claims: bool = false,
};
const Page = struct {
    source: usize,
    offset: usize,
    size: usize,
    header_len: usize,
    header: schema.PageHeader,
    first_row: u64,
    rows: u64,
    stats: ?schema.Statistics,
    header_has_stats: bool = false,
    drop_header_stats: bool = false,
};
const Column = struct {
    elem: schema.SchemaElement,
    codec: schema.CompressionCodec,
    /// The pages' definition levels, the same in every source. Each source was asked by its own name for the column:
    /// files that go together may spell it `s` and `S`.
    max_def: i32,
    maps: [][]const u32,
    pages: std.ArrayList(Page) = .empty,
    dictionary: std.ArrayList(u8) = .empty,
    entries: std.ArrayList([]const u8) = .empty,
    has_dictionary: bool = false,
    all_dictionary: bool = true,
    bounds_usable: bool = true,
    statistics: ?schema.Statistics = null,
    filter: []const u8 = &.{},
};
pub const Plan = struct {
    sources: []const Source,
    columns: []Column,
    rows: u64,
    strip_carried_claims: bool = false,
    /// Null ends a run early; all admission precedes output. Callers retain whole-group copy for a single source.
    pub fn init(a: std.mem.Allocator, sources: []const Source, opts: Options) !?Plan {
        if (sources.len < 2) return null;
        const first = sources[0];
        const columns = try a.alloc(Column, first.rg.columns.items.len);
        var rows: u64 = 0;
        for (sources) |s| {
            if (s.rg.num_rows < 0 or s.rg.columns.items.len != first.rg.columns.items.len) return null;
            rows += @intCast(s.rg.num_rows);
        }
        for (columns, 0..) |*col, ci| {
            const cm0 = first.rg.columns.items[ci].meta_data orelse return null;
            const elem = (first.meta.storedSchema(cm0.leaf) orelse return null).element;
            if (schema.isFloat16(elem)) return null;
            col.* = .{
                .elem = elem,
                .codec = cm0.codec,
                .max_def = (first.meta.storedLevels(cm0.leaf) orelse return null).max_def,
                .maps = try a.alloc([]const u32, sources.len),
            };
            @memset(col.maps, &.{});
            var intern: std.StringHashMap(u32) = .init(a);
            defer intern.deinit();
            // Page headers give exact upper bounds before decompression. Reserve once: growing and rehashing the
            // dictionary table dominated the sampled CPU time, while retired arena buffers stayed live as well.
            var entry_bound: usize = 0;
            var byte_bound: usize = 0;
            for (sources) |s| {
                const cm = s.rg.columns.items[ci].meta_data orelse return null;
                const range = fast.chunkRange(&cm, s.bytes.len) orelse return error.InvalidColumnOffsets;
                if (range.len == 0) return null;
                var r = thrift.Reader.init(s.bytes[range.start..][0..range.len]);
                const h = try schema.PageHeader.read(&r);
                if (h.type != .DICTIONARY_PAGE) continue;
                switch (cm.codec) {
                    .UNCOMPRESSED, .SNAPPY, .GZIP, .ZSTD, .LZ4_RAW => {},
                    else => return null,
                }
                const dh = h.dictionary_page_header orelse return error.BadPageHeader;
                if (dh.num_values < 0 or h.uncompressed_page_size < 0 or h.compressed_page_size < 0)
                    return error.BadPageHeader;
                if (@as(usize, @intCast(h.compressed_page_size)) > range.len - r.pos) return error.TruncatedPage;
                entry_bound = try std.math.add(usize, entry_bound, @intCast(dh.num_values));
                byte_bound = try std.math.add(usize, byte_bound, @intCast(h.uncompressed_page_size));
            }
            const numeric = cm0.type == .INT32 or cm0.type == .INT64 or cm0.type == .FLOAT or cm0.type == .DOUBLE or
                (cm0.type == .FIXED_LEN_BYTE_ARRAY and elem.type_length != null and elem.type_length.? > 0 and elem.type_length.? <= 8);
            var fixed: ?enc.Interner(u64) = null;
            var general: ?enc.MapInterner(u64) = null;
            if (numeric and entry_bound > 0) fixed = try enc.Interner(u64).init(a, entry_bound) else try intern.ensureTotalCapacity(std.math.cast(u32, entry_bound) orelse return null);
            try col.entries.ensureTotalCapacity(a, entry_bound);
            try col.dictionary.ensureTotalCapacity(a, byte_bound);
            var first_row: u64 = 0;
            var stats_complete = !opts.strip_carried_claims;
            var bounds_usable = !opts.strip_carried_claims and elem.boundOrder().hasOrder() and !elem.boundOrder().isFloat();
            var filter_bits: ?[]u8 = null;
            var filters_complete = !opts.strip_carried_claims;
            var has_filter = false;
            for (sources, 0..) |s, si| {
                const chunk = &s.rg.columns.items[ci];
                const cm = chunk.meta_data orelse return null;
                const se = (s.meta.storedSchema(cm.leaf) orelse return null).element;
                const levels = s.meta.storedLevels(cm.leaf) orelse return null;
                if (chunk.encrypted or chunk.file_path != null or levels.max_rep != 0 or
                    levels.max_def != col.max_def or cm.num_values != s.rg.num_rows or
                    cm.type != cm0.type or cm.codec != col.codec or
                    !fast.writerPolicy(chunk, s.meta).isTrust() or !compatible(elem, se)) return null;
                if (s.meta.columnOrderOf(cm.leaf)) |order| {
                    if (order != schema.COLUMN_ORDER_TYPE_DEFINED) bounds_usable = false;
                }
                if (s.meta.widened(cm.leaf)) |w| if (w.converts()) {
                    bounds_usable = false;
                };
                if (!opts.strip_carried_claims) {
                    if (cm.statistics) |st| {
                        const norm = normalizeStats(st, elem, cm.num_values);
                        if (si == 0) {
                            col.statistics = norm;
                        } else if (col.statistics) |*acc| mergeStats(acc, norm, &elem);
                    } else stats_complete = false;
                }
                const chunk_has_type_bounds = if (!opts.strip_carried_claims)
                    (if (cm.statistics) |cs| cs.typeOrderedBounds(elem) != null else false)
                else
                    false;
                if (!opts.strip_carried_claims) {
                    const filter = if (chunk.bloom_out.len > 0) chunk.bloom_out else fast.carriedFilter(s.bytes, chunk);
                    if (bloom.bitset(filter)) |bits| {
                        has_filter = true;
                        if (filter_bits) |dst| {
                            if (dst.len == bits.len) {
                                for (dst, bits) |*d, b| d.* |= b;
                            } else filters_complete = false;
                        } else filter_bits = try a.dupe(u8, bits);
                    } else filters_complete = false;
                }
                const range = fast.chunkRange(&cm, s.bytes.len) orelse return error.InvalidColumnOffsets;
                var pos = range.start;
                var row: u64 = 0;
                const first_page = col.pages.items.len;
                var seen_dict = false;
                while (pos < range.start + range.len) {
                    var r = thrift.Reader.init(s.bytes[pos..][0 .. range.start + range.len - pos]);
                    const h = try schema.PageHeader.read(&r);
                    if (h.compressed_page_size < 0 or h.uncompressed_page_size < 0) return error.BadPageHeader;
                    const len = r.pos + @as(usize, @intCast(h.compressed_page_size));
                    if (len > range.start + range.len - pos) return error.TruncatedPage;
                    if (h.type == .DICTIONARY_PAGE) {
                        if (seen_dict or pos != range.start) return error.BadPageHeader;
                        seen_dict = true;
                        col.has_dictionary = true;
                        const dh = h.dictionary_page_header orelse return error.BadPageHeader;
                        if (dh.num_values < 0 or dh.encoding != .PLAIN or cm.type == .BOOLEAN) return null;
                        const plain = try compression.decompress(a, s.bytes[pos + r.pos ..][0 .. len - r.pos], cm.codec, @intCast(h.uncompressed_page_size));
                        const map = try a.alloc(u32, @intCast(dh.num_values));
                        var at: usize = 0;
                        for (map) |*mapped| {
                            const entry = try dictionaryEntry(plain, &at, &elem);
                            var id: u32 = undefined;
                            var fresh: bool = undefined;
                            if (fixed) |*lookup| {
                                const key = numericKey(entry);
                                const slot = if (general) |*g| g.find(key).? else blk: {
                                    if (lookup.find(key)) |slot| break :blk slot;
                                    // The encoder's bounded-probe interner has the same adversarial fallback here.
                                    general = try enc.MapInterner(u64).init(a, entry_bound);
                                    for (col.entries.items, 0..) |old, i| general.?.find(numericKey(old)).?.* = @intCast(i + 1);
                                    break :blk general.?.find(key).?;
                                };
                                fresh = slot.* == 0;
                                if (fresh) slot.* = std.math.cast(u32, col.entries.items.len + 1) orelse return null;
                                id = slot.* - 1;
                            } else {
                                const gop = intern.getOrPutAssumeCapacity(entry);
                                fresh = !gop.found_existing;
                                if (fresh) gop.value_ptr.* = std.math.cast(u32, col.entries.items.len) orelse return null;
                                id = gop.value_ptr.*;
                            }
                            if (fresh) {
                                col.entries.appendAssumeCapacity(entry);
                                col.dictionary.appendSliceAssumeCapacity(entry);
                            }
                            mapped.* = id;
                        }
                        if (at != plain.len) return error.BadPageHeader;
                        col.maps[si] = map;
                    } else if (h.type == .DATA_PAGE or h.type == .DATA_PAGE_V2) {
                        const nv = if (h.data_page_header) |d| d.num_values else (h.data_page_header_v2 orelse return error.BadPageHeader).num_values;
                        if (nv < 0) return error.BadPageHeader;
                        if (h.data_page_header_v2) |d| {
                            if (d.num_rows < 0 or d.definition_levels_byte_length < 0 or
                                d.repetition_levels_byte_length != 0)
                                return error.BadPageHeader;
                            if (d.num_rows != d.num_values) return null;
                        }
                        const count: u64 = @intCast(nv);
                        const encoding = if (h.data_page_header) |d| d.encoding else h.data_page_header_v2.?.encoding;
                        const coded = encoding == .RLE_DICTIONARY or encoding == .PLAIN_DICTIONARY;
                        if (coded and !seen_dict) return error.BadPageHeader;
                        if (coded and levels.max_def > 0) if (h.data_page_header) |dh| {
                            if (dh.definition_level_encoding != .RLE) return null;
                        };
                        col.all_dictionary = col.all_dictionary and coded;
                        var raw_st: ?schema.Statistics = null;
                        const fields = try patch.fieldsOf(a, s.bytes[pos..][0..r.pos]);
                        if (patch.find(fields, if (h.type == .DATA_PAGE) 5 else 8)) |dh| {
                            const inner = try patch.fieldsOf(a, dh.raw);
                            if (patch.find(inner, if (h.type == .DATA_PAGE) 5 else 8)) |raw| {
                                var sr = thrift.Reader.init(raw.raw);
                                raw_st = try schema.Statistics.read(&sr);
                            }
                        }
                        const st: ?schema.Statistics = if (chunk_has_type_bounds) raw_st else null;
                        const drop_hdr_stats = if (raw_st) |rs| opts.strip_carried_claims or !chunk_has_type_bounds or hasUnmirroredDeprecated(rs, elem) else false;
                        try col.pages.append(a, .{
                            .source = si,
                            .offset = pos,
                            .size = len,
                            .header_len = r.pos,
                            .header = h,
                            .first_row = first_row + row,
                            .rows = count,
                            .stats = st,
                            .header_has_stats = raw_st != null,
                            .drop_header_stats = drop_hdr_stats,
                        });
                        row += count;
                    } else return null;
                    pos += len;
                }
                if (row != @as(u64, @intCast(s.rg.num_rows))) return error.BadPageHeader;
                if (!opts.strip_carried_claims) {
                    const raw_ix = if (chunk.column_index_out.len > 0)
                        chunk.column_index_out
                    else
                        indexed(s.bytes, chunk.column_index_offset, chunk.column_index_length) orelse &.{};
                    if (raw_ix.len > 0) {
                        const pages = col.pages.items[first_page..];
                        const locs = try a.alloc(schema.PageLocation, pages.len);
                        for (pages, locs) |pg, *loc| loc.* = .{
                            .offset = @intCast(pg.offset),
                            .compressed_page_size = @intCast(pg.size),
                            .first_row_index = @intCast(pg.first_row - first_row),
                        };
                        const oi: schema.OffsetIndex = .{ .page_locations = .fromOwnedSlice(locs) };
                        if (try statistics.validColumnIndex(
                            a,
                            raw_ix,
                            .{ .parsed = &oi },
                            cm,
                            .{ .element = se },
                            levels,
                            s.rg.num_rows,
                        )) |x| {
                            for (pages, 0..) |*pg, k| pg.stats = .{
                                .min_value = if (x.null_pages.items[k]) null else x.min_values.items[k],
                                .max_value = if (x.null_pages.items[k]) null else x.max_values.items[k],
                                .null_count = if (x.null_counts) |nc|
                                    nc.items[k]
                                else if (x.null_pages.items[k])
                                    @intCast(pg.rows)
                                else
                                    null,
                                .nan_count = if (x.nan_counts) |nc| nc.items[k] else null,
                            };
                        } else for (pages) |*pg| {
                            pg.stats = null;
                        }
                    }
                }
                first_row += row;
            }
            if (col.dictionary.items.len > (opts.dictionary_limit orelse enc.dictPageMaxBytes()) or col.entries.items.len > std.math.maxInt(i32)) return null;
            col.bounds_usable = bounds_usable;
            if (!stats_complete) col.statistics = null;
            if (col.statistics) |*st| {
                st.distinct_count = null;
                const ord = elem.boundOrder();
                if (!bounds_usable or !ord.hasOrder() or ord.isFloat()) st.stripBounds();
            }
            if (ci < opts.filter_fpp.len and opts.filter_fpp[ci] != null) {
                if (elem.supportsBloom()) {
                    const fpp = opts.filter_fpp[ci].?;
                    if (col.has_dictionary and col.all_dictionary) {
                        var b = try bloom.Builder.init(a, col.entries.items.len, fpp);
                        defer b.deinit(a);
                        for (col.entries.items) |entry| b.insert(bloom.hashBytes(if (cm0.type == .BYTE_ARRAY) entry[4..] else entry));
                        col.filter = try b.serialize(a);
                    } else col.filter = try rebuildFilter(a, sources, ci, fpp);
                }
            } else if (has_filter and filters_complete) {
                var header: [bloom.max_header_bytes]u8 = undefined;
                const hdr = bloom.writeHeader(@intCast(filter_bits.?.len), &header);
                col.filter = try std.mem.concat(a, u8, &.{ hdr, filter_bits.? });
            }
        }
        return .{ .sources = sources, .columns = columns, .rows = rows, .strip_carried_claims = opts.strip_carried_claims };
    }
    pub fn write(p: Plan, a: std.mem.Allocator, out: anytype) !schema.RowGroup {
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        return p.writeWithScratch(a, &scratch, out);
    }
    /// Write using a caller-owned `scratch` arena backed directly by a non-arena allocator so per-page
    /// `reset(.retain_capacity)` reclaims superseded buffers instead of leaking them into `a`.
    pub fn writeWithScratch(
        p: Plan,
        a: std.mem.Allocator,
        scratch: *std.heap.ArenaAllocator,
        out: anytype,
    ) !schema.RowGroup {
        var columns: std.ArrayList(schema.ColumnChunk) = .empty;
        for (p.columns, 0..) |col, ci| {
            var chunk = fast.shiftChunk(&p.sources[0].rg.columns.items[ci], 0);
            const cm = &chunk.meta_data.?;
            cm.leaf = .none; // of the file it came from
            cm.encodings = .empty;
            cm.encoding_stats = std.ArrayList(schema.PageEncodingStats).empty;
            cm.statistics = col.statistics;
            cm.num_values = @intCast(p.rows);
            cm.total_uncompressed_size = 0;
            cm.dictionary_page_offset = null;
            cm.index_page_offset = null;
            chunk.bloom_out = try a.dupe(u8, col.filter);
            for (p.sources) |s| for (s.rg.columns.items[ci].meta_data.?.encodings.items) |e| {
                if (std.mem.indexOfScalar(schema.Encoding, cm.encodings.items, e) == null) try cm.encodings.append(a, e);
            };
            const start = out.pos();
            if (col.has_dictionary) {
                _ = scratch.reset(.retain_capacity);
                const sa = scratch.allocator();
                const body = try compression.compress(sa, col.dictionary.items, col.codec);
                const h: schema.PageHeader = .{ .type = .DICTIONARY_PAGE, .compressed_page_size = std.math.cast(i32, body.len) orelse return error.TooLarge, .uncompressed_page_size = std.math.cast(i32, col.dictionary.items.len) orelse return error.TooLarge, .crc = null, .data_page_header = null, .data_page_header_v2 = null, .dictionary_page_header = .{ .num_values = @intCast(col.entries.items.len), .encoding = .PLAIN, .is_sorted = false } };
                cm.dictionary_page_offset = @intCast(out.pos());
                const hl = try writePage(sa, out, h, body);
                cm.total_uncompressed_size += @intCast(hl + col.dictionary.items.len);
                try countEncoding(a, cm, .DICTIONARY_PAGE, .PLAIN);
            }
            cm.data_page_offset = @intCast(out.pos());
            chunk.file_offset = cm.data_page_offset;
            var pages: std.ArrayList(enc.PageInfo) = .empty;
            for (col.pages.items) |pg| {
                _ = scratch.reset(.retain_capacity);
                const sa = scratch.allocator();
                const source = p.sources[pg.source];
                const original = source.bytes[pg.offset..][0..pg.size];
                var h = pg.header;
                const encoding = if (h.data_page_header) |d| d.encoding else h.data_page_header_v2.?.encoding;
                const coded = encoding == .RLE_DICTIONARY or encoding == .PLAIN_DICTIONARY;
                const at = out.pos();
                const map = col.maps[pg.source];
                const identity = for (map, 0..) |v, i| {
                    if (v != i) break false;
                } else true;
                const strip_hdr_stats = pg.header_has_stats and (!col.bounds_usable or pg.drop_header_stats);
                if (!coded or identity) {
                    if (strip_hdr_stats) {
                        const hdr_bytes = try page_header.rewrite(sa, original[0..pg.header_len], null, .absent);
                        try out.write(hdr_bytes);
                        if (pg.size > pg.header_len) {
                            _ = try out.copyRange(source.fd, pg.offset + source.file_offset_delta + pg.header_len, original[pg.header_len..]);
                        }
                        cm.total_uncompressed_size += @intCast(hdr_bytes.len + @as(usize, @intCast(h.uncompressed_page_size)));
                    } else {
                        _ = try out.copyRange(source.fd, pg.offset + source.file_offset_delta, original);
                        cm.total_uncompressed_size += @intCast(pg.header_len + @as(usize, @intCast(h.uncompressed_page_size)));
                    }
                } else {
                    const v2_present: ?usize = if (h.data_page_header_v2) |dh|
                        try v2Present(&col, dh, original[pg.header_len..], @intCast(h.uncompressed_page_size))
                    else
                        null;
                    const v2_nulls: ?i32 = if (v2_present) |vp| blk: {
                        const dh = h.data_page_header_v2.?;
                        const actual: i32 = dh.num_values - @as(i32, @intCast(vp));
                        break :blk if (actual != dh.num_nulls) actual else null;
                    } else null;
                    const rewritten = try remap(sa, &col, h, original[pg.header_len..], map, v2_present);
                    h.compressed_page_size = std.math.cast(i32, rewritten.body.len) orelse return error.TooLarge;
                    h.uncompressed_page_size = std.math.cast(i32, rewritten.uncompressed) orelse return error.TooLarge;
                    if (h.crc != null) h.crc = @bitCast(std.hash.Crc32.hash(rewritten.body));
                    const base_hdr = if (strip_hdr_stats)
                        try page_header.rewrite(sa, original[0..pg.header_len], null, .absent)
                    else
                        original[0..pg.header_len];
                    var header = patch.Builder.init(sa);
                    try header.keep(try patch.fieldsOf(sa, base_hdr));
                    if (v2_nulls) |nn| try patchV2Nulls(sa, &header, nn);
                    try header.putInt(2, i32, h.uncompressed_page_size);
                    try header.putInt(3, i32, h.compressed_page_size);
                    if (h.crc) |crc| try header.putInt(4, i32, crc);
                    const bytes = try header.encode();
                    try out.write(bytes);
                    try out.write(rewritten.body);
                    const hl = bytes.len;
                    cm.total_uncompressed_size += @intCast(hl + rewritten.uncompressed);
                }
                const st = pg.stats;
                const pbounds = if (col.bounds_usable) (if (st) |s| s.typeOrderedBounds(col.elem) else null) else null;
                try pages.append(a, .{ .offset = at - start, .size = std.math.cast(u32, out.pos() - at) orelse return error.TooLarge, .first_row = pg.first_row, .rows = pg.rows, .null_count = if (st) |s| s.null_count orelse -1 else -1, .nan_count = if (st) |s| s.nan_count else null, .min = if (pbounds) |b| b.min else null, .max = if (pbounds) |b| b.max else null });
                try countEncoding(a, cm, h.type, encoding);
            }
            cm.total_compressed_size = @intCast(out.pos() - start);
            const ord = col.elem.boundOrder();
            if (!p.strip_carried_claims) try index.attachWithOptions(a, &chunk, pages.items, &col.elem, .{
                .unordered = ord.isFloat(),
                .omit_bounds = !col.bounds_usable or !ord.hasOrder(),
            });
            try columns.append(a, chunk);
        }
        return .{ .columns = columns, .num_rows = @intCast(p.rows), .total_byte_size = fast.uncompressedBytes(columns.items) };
    }
};

/// A filter union is unsafe if a source is missing or uses another bitset size. Decode only for rebuilding this
/// optional filter; the original encoded value pages still go to the sink unchanged.
fn rebuildFilter(a: std.mem.Allocator, sources: []const Source, ci: usize, fpp: f64) ![]const u8 {
    var n: u64 = 0;
    for (sources) |s| n += @intCast(s.rg.num_rows);
    var builder = try bloom.Builder.init(a, n, fpp);
    defer builder.deinit(a);
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    for (sources) |s| {
        _ = scratch.reset(.retain_capacity);
        const sa = scratch.allocator();
        const cm = s.rg.columns.items[ci].meta_data.?;
        const range = fast.chunkRange(&cm, s.bytes.len) orelse return error.InvalidColumnOffsets;
        const levels = s.meta.storedLevels(cm.leaf) orelse return error.BadMetadata;
        switch (cm.type) {
            inline else => |tag| {
                const T = switch (tag) {
                    .INT32 => i32,
                    .INT64 => i64,
                    .FLOAT => f32,
                    .DOUBLE => f64,
                    .BOOLEAN => bool,
                    .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY, .INT96 => []const u8,
                };
                var reader = @import("../parquet/column.zig").ColumnChunkReader(T).init(s.bytes[range.start..][0..range.len], cm.codec, levels, sa);
                if (T == []const u8) reader.type_length = if (tag == .INT96) 12 else if (tag == .FIXED_LEN_BYTE_ARRAY)
                    @intCast(s.meta.storedSchema(cm.leaf).?.element.type_length.?)
                else
                    0;
                const leaves = try reader.readAll(@intCast(cm.num_values));
                for (leaves.values, 0..) |v, i| {
                    if (leaves.def_levels) |defs| if (defs[i] != @as(u32, @intCast(levels.max_def))) continue;
                    const hash = if (T == []const u8) bloom.hashBytes(v) else blk: {
                        var raw: [8]u8 = undefined;
                        if (T == bool) {
                            raw[0] = @intFromBool(v);
                            break :blk bloom.hashBytes(raw[0..1]);
                        }
                        const U = @Int(.unsigned, @bitSizeOf(T));
                        std.mem.writeInt(U, raw[0..@sizeOf(T)], @bitCast(v), .little);
                        break :blk bloom.hashBytes(raw[0..@sizeOf(T)]);
                    };
                    builder.insert(hash);
                }
            },
        }
    }
    return builder.serialize(a);
}
fn numericKey(raw: []const u8) u64 {
    if (raw.len == 4) return std.mem.readInt(u32, raw[0..4], .little);
    if (raw.len == 8) return std.mem.readInt(u64, raw[0..8], .little);
    // A column has one fixed width. Exact-width loads preserve raw bits without a per-entry memcpy.
    inline for (1..8) |n| {
        if (raw.len == n) return std.mem.readInt(@Int(.unsigned, n * 8), raw[0..n], .little);
    }
    unreachable;
}

fn hasUnmirroredDeprecated(st: schema.Statistics, elem: schema.SchemaElement) bool {
    if (elem.deprecatedOrderIsTypeOrder()) return false;
    if (st.min) |mn| if (st.min_value == null or !std.mem.eql(u8, mn, st.min_value.?)) return true;
    if (st.max) |mx| if (st.max_value == null or !std.mem.eql(u8, mx, st.max_value.?)) return true;
    return false;
}

fn compatible(a: schema.SchemaElement, b: schema.SchemaElement) bool {
    return a.type == b.type and a.type_length == b.type_length and a.scale == b.scale and a.precision == b.precision and
        a.repetition_type == b.repetition_type and a.converted_type == b.converted_type and
        std.mem.eql(u8, a.logical_type_raw, b.logical_type_raw);
}
fn indexed(bytes: []const u8, off: ?i64, len: ?i32) ?[]const u8 {
    const o = std.math.cast(usize, off orelse return null) orelse return null;
    const n = std.math.cast(usize, len orelse return null) orelse return null;
    if (o > bytes.len or n > bytes.len - o) return null;
    return bytes[o..][0..n];
}
fn dictionaryEntry(bytes: []const u8, at: *usize, elem: *const schema.SchemaElement) ![]const u8 {
    var n: usize = switch (elem.type.?) {
        .INT32, .FLOAT => 4,
        .INT64, .DOUBLE => 8,
        .INT96 => 12,
        .FIXED_LEN_BYTE_ARRAY => std.math.cast(usize, elem.type_length orelse 0) orelse return error.BadPageHeader,
        .BYTE_ARRAY => 4,
        else => return error.BadPageHeader,
    };
    if (at.* > bytes.len or n > bytes.len - at.*) return error.TruncatedPage;
    if (elem.type == .BYTE_ARRAY) n += std.mem.readInt(u32, bytes[at.*..][0..4], .little);
    if (n == 0 or n > bytes.len - at.*) return error.TruncatedPage;
    const entry = bytes[at.*..][0..n];
    at.* += n;
    return entry;
}
fn writePage(a: std.mem.Allocator, out: anytype, h: schema.PageHeader, body: []const u8) !usize {
    var w: thrift.Writer = .init(a);
    defer w.deinit();
    try h.write(&w);
    const n = w.bytes().len;
    try out.write(w.bytes());
    try out.write(body);
    return n;
}
fn countEncoding(a: std.mem.Allocator, cm: *schema.ColumnMetaData, t: schema.PageType, e: schema.Encoding) !void {
    if (std.mem.indexOfScalar(schema.Encoding, cm.encodings.items, e) == null) try cm.encodings.append(a, e);
    if (cm.encoding_stats) |*stats| {
        for (stats.items) |*s| if (s.page_type == @backingInt(t) and s.encoding == @backingInt(e)) {
            s.count += 1;
            return;
        };
        try stats.append(a, .{ .page_type = @backingInt(t), .encoding = @backingInt(e), .count = 1 });
    }
}
fn normalizeStats(st: schema.Statistics, elem: schema.SchemaElement, num_values: i64) schema.Statistics {
    var out = st;
    out.distinct_count = null;
    if (out.nullCountContradicted(num_values)) out.null_count = null;
    const from_typed = st.min_value != null and st.max_value != null;
    if (st.typeOrderedBounds(elem)) |tb| {
        out.min = null;
        out.max = null;
        out.min_value = tb.min;
        out.max_value = tb.max;
        if (!from_typed) {
            out.is_min_value_exact = false;
            out.is_max_value_exact = false;
        }
    } else {
        out.stripBounds();
    }
    return out;
}

fn mergeStats(acc: *schema.Statistics, s: schema.Statistics, elem: *const schema.SchemaElement) void {
    acc.null_count = if (acc.null_count != null and s.null_count != null) acc.null_count.? + s.null_count.? else null;
    acc.nan_count = if (acc.nan_count != null and s.nan_count != null) acc.nan_count.? + s.nan_count.? else null;
    acc.distinct_count = null;
    const ord = elem.boundOrder();
    if (!ord.hasOrder() or ord.isFloat()) {
        acc.stripBounds();
        return;
    }
    const ab = acc.typeOrderedBounds(elem.*);
    const sb = s.typeOrderedBounds(elem.*);
    acc.min = null;
    acc.max = null;
    if (ab != null and sb != null) {
        acc.min_value = if (index.compare(elem, ab.?.min, sb.?.min)) |o| (if (o == .gt) sb.?.min else ab.?.min) else null;
        acc.max_value = if (index.compare(elem, ab.?.max, sb.?.max)) |o| (if (o == .lt) sb.?.max else ab.?.max) else null;
        acc.is_min_value_exact = false;
        acc.is_max_value_exact = false;
    } else {
        acc.stripBounds();
    }
}
/// Present value count of a V2 data page, counted from its uncompressed definition levels rather than
/// `DataPageHeaderV2.num_nulls`, which writers have miscounted.
fn v2Present(col: *const Column, dh: schema.DataPageHeaderV2, body: []const u8, uncompressed_size: usize) !usize {
    if (dh.num_values < 0 or dh.num_rows < 0 or dh.definition_levels_byte_length < 0 or
        dh.repetition_levels_byte_length != 0)
        return error.BadPageHeader;
    const level_len: usize = @intCast(dh.definition_levels_byte_length);
    if (level_len > body.len or level_len > uncompressed_size) return error.TruncatedPage;
    const num_values: usize = @intCast(dh.num_values);
    if (col.max_def == 0 or num_values == 0) return num_values;
    if (level_len == 0) return error.BadPageHeader;
    var d = rle.HybridRleDecoder.init(body[0..level_len], enc.bitWidthFor(@intCast(col.max_def)));
    return try d.countPresentLevels(@intCast(col.max_def), num_values);
}

fn patchV2Nulls(a: std.mem.Allocator, hdr: *patch.Builder, num_nulls: i32) !void {
    const v2_field = patch.find(hdr.fields.items, 8) orelse return error.BadPageHeader;
    var v2 = patch.Builder.init(a);
    try v2.keep(try patch.fieldsOf(a, v2_field.raw));
    try v2.putInt(2, i32, num_nulls);
    try hdr.putStruct(8, try v2.encode());
}

const Rewritten = struct { body: []const u8, uncompressed: usize };
fn remap(
    a: std.mem.Allocator,
    col: *const Column,
    h: schema.PageHeader,
    body: []const u8,
    map: []const u32,
    v2_present: ?usize,
) !Rewritten {
    var level_len: usize = 0;
    var present: usize = 0;
    var plain: []const u8 = undefined;
    var compress_values = true;
    if (h.data_page_header) |dh| {
        plain = try compression.decompress(a, body, col.codec, @intCast(h.uncompressed_page_size));
        present = @intCast(dh.num_values);
        if (col.max_def > 0) {
            if (dh.definition_level_encoding != .RLE or plain.len < 4) return error.BadPageHeader;
            const len = std.mem.readInt(u32, plain[0..4], .little);
            if (len > plain.len - 4) return error.TruncatedPage;
            var d = rle.HybridRleDecoder.init(plain[4..][0..len], enc.bitWidthFor(@intCast(col.max_def)));
            present = try d.countPresentLevels(@intCast(col.max_def), present);
            level_len = 4 + len;
        }
    } else {
        const dh = h.data_page_header_v2.?;
        present = v2_present orelse try v2Present(col, dh, body, @intCast(h.uncompressed_page_size));
        level_len = @intCast(dh.definition_levels_byte_length);
        compress_values = dh.is_compressed;
        const v = if (compress_values) try compression.decompress(a, body[level_len..], col.codec, @as(usize, @intCast(h.uncompressed_page_size)) - level_len) else body[level_len..];
        plain = try std.mem.concat(a, u8, &.{ body[0..level_len], v });
    }
    const values = plain[level_len..];
    const ids = try a.alloc(u32, present);
    if (present > 0) {
        if (values.len == 0 or values[0] > 32) return error.BadPageHeader;
        var d = rle.HybridRleDecoder.init(values[1..], values[0]);
        if (try d.decode(ids) != present) return error.ShortDecode;
        for (ids) |*id| {
            if (id.* >= map.len) return error.BadPageHeader;
            id.* = map[id.*];
        }
    }
    const width = enc.dictIndexBitWidth(col.entries.items.len);
    const encoded = try rle.encode(a, ids, width);
    const codes = try std.mem.concat(a, u8, &.{ &.{width}, encoded });
    if (h.data_page_header != null) {
        const joined = try std.mem.concat(a, u8, &.{ plain[0..level_len], codes });
        return .{ .body = try compression.compress(a, joined, col.codec), .uncompressed = joined.len };
    }
    const stored = if (compress_values) try compression.compress(a, codes, col.codec) else codes;
    return .{ .body = try std.mem.concat(a, u8, &.{ plain[0..level_len], stored }), .uncompressed = level_len + codes.len };
}

const TestOut = struct {
    arena: std.mem.Allocator,
    buffer: std.ArrayList(u8) = .empty,

    fn pos(self: *const TestOut) usize {
        return self.buffer.items.len;
    }

    fn write(self: *TestOut, bytes: []const u8) !void {
        try self.buffer.appendSlice(self.arena, bytes);
    }

    fn copyRange(self: *TestOut, _: ?std.posix.fd_t, _: u64, bytes: []const u8) !usize {
        try self.buffer.appendSlice(self.arena, bytes);
        return 0;
    }
};

fn testSource(a: std.mem.Allocator, dict: ?[]const i32, vals: []const u32, v2: bool, all_null: bool) !Source {
    const defs = try a.alloc(u32, vals.len);
    @memset(defs, 0);
    return testColumn(a, "x", dict, if (all_null) &.{} else vals, v2, if (all_null) defs else null);
}

/// A file with one page of the column `name`: `vals` are the values there, or their places in `dict`, and `defs` says
/// for each row of a nullable column whether it has one.
fn testColumn(a: std.mem.Allocator, name: []const u8, dict: ?[]const i32, vals: []const u32, v2: bool, defs: ?[]const u32) !Source {
    const rows = if (defs) |d| d.len else vals.len;
    var out: TestOut = .{ .arena = a };
    var raw: std.ArrayList(u8) = .empty;
    const elem: schema.SchemaElement = .{ .type = .INT32, .type_length = null, .repetition_type = if (defs != null) .OPTIONAL else .REQUIRED, .name = name, .num_children = null, .scale = null, .precision = null, .field_id = null };
    const meta = try a.create(schema.FileMetaData);
    meta.* = .{ .version = 1, .schema = .empty, .row_groups = .empty, .num_rows = @intCast(rows), .created_by = schema.ZPQ_CREATED_BY };
    var root = elem;
    root.type = null;
    root.name = "schema";
    root.num_children = 1;
    root.repetition_type = null;
    try meta.schema.appendSlice(a, &.{ root, elem });
    var h: schema.PageHeader = .{ .type = .DICTIONARY_PAGE, .compressed_page_size = 0, .uncompressed_page_size = 0, .crc = null, .dictionary_page_header = null, .data_page_header = null, .data_page_header_v2 = null };
    var uncompressed: usize = 0;
    if (dict) |d| {
        for (d) |v| {
            var b: [4]u8 = undefined;
            std.mem.writeInt(i32, &b, v, .little);
            try raw.appendSlice(a, &b);
        }
        h.compressed_page_size = @intCast(raw.items.len);
        h.uncompressed_page_size = h.compressed_page_size;
        h.dictionary_page_header = .{ .num_values = @intCast(d.len), .encoding = .PLAIN, .is_sorted = false };
        uncompressed += try writePage(a, &out, h, raw.items);
        uncompressed += raw.items.len;
    }
    const data_at = out.pos();
    raw = .empty;
    var level_len: usize = 0;
    if (defs) |d| {
        const levels = try rle.encode(a, d, 1);
        if (!v2) {
            var b: [4]u8 = undefined;
            std.mem.writeInt(u32, &b, @intCast(levels.len), .little);
            try raw.appendSlice(a, &b);
        }
        try raw.appendSlice(a, levels);
        level_len = levels.len;
    }
    if (dict) |d| {
        const width = enc.bitWidthFor(@intCast(d.len -| 1));
        try raw.append(a, width);
        if (vals.len > 0) try raw.appendSlice(a, try rle.encode(a, vals, width));
    } else for (vals) |v| {
        var b: [4]u8 = undefined;
        std.mem.writeInt(u32, &b, v, .little);
        try raw.appendSlice(a, &b);
    }
    h.type = if (v2) .DATA_PAGE_V2 else .DATA_PAGE;
    h.dictionary_page_header = null;
    h.compressed_page_size = @intCast(raw.items.len);
    h.uncompressed_page_size = h.compressed_page_size;
    h.crc = @bitCast(std.hash.Crc32.hash(raw.items));
    const encoding: schema.Encoding = if (dict != null) .RLE_DICTIONARY else .PLAIN;
    if (v2) h.data_page_header_v2 = .{ .num_values = @intCast(rows), .num_nulls = @intCast(rows - vals.len), .num_rows = @intCast(rows), .encoding = encoding, .definition_levels_byte_length = @intCast(level_len), .repetition_levels_byte_length = 0, .is_compressed = false } else h.data_page_header = .{ .num_values = @intCast(rows), .encoding = encoding, .definition_level_encoding = .RLE, .repetition_level_encoding = .RLE };
    uncompressed += try writePage(a, &out, h, raw.items);
    uncompressed += raw.items.len;
    var path: schema.StringList = .empty;
    try path.append(a, name);
    var encodings: schema.EncodingList = .empty;
    try encodings.appendSlice(a, &.{ .PLAIN, .RLE, encoding });
    var rg: schema.RowGroup = .{ .columns = .empty, .num_rows = @intCast(rows), .total_byte_size = @intCast(uncompressed) };
    try rg.columns.append(a, .{ .file_path = null, .file_offset = @intCast(data_at), .meta_data = .{ .type = .INT32, .codec = .UNCOMPRESSED, .num_values = @intCast(rows), .encodings = encodings, .path_in_schema = path, .leaf = .of(0), .data_page_offset = @intCast(data_at), .dictionary_page_offset = if (dict != null) 0 else null, .index_page_offset = null, .total_compressed_size = @intCast(out.pos()), .total_uncompressed_size = @intCast(uncompressed) } });
    try meta.row_groups.append(a, rg);
    return .{ .bytes = out.buffer.items, .meta = meta, .rg = &meta.row_groups.items[0] };
}

test "coalesce dictionaries remap indices across V1 V2 and PLAIN pages; indexes and CRCs describe output" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sources = [_]Source{
        try testSource(a, &.{ 10, 20 }, &.{ 0, 1, 0, 1 }, false, false),
        try testSource(a, &.{ 20, 30 }, &.{ 0, 1, 1, 0 }, true, false),
        try testSource(a, null, &.{ 40, 50 }, false, false),
    };
    const plan = (try Plan.init(a, &sources, .{})).?;
    var out: TestOut = .{ .arena = a };
    const rg = try plan.write(a, &out);
    var reader = @import("../parquet/column.zig").ColumnChunkReader(i32).init(out.buffer.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, a);
    const values = try reader.readAll(10);
    try std.testing.expectEqualSlices(i32, &.{ 10, 20, 10, 20, 20, 30, 30, 20, 40, 50 }, values.values);
    var ir = thrift.Reader.init(rg.columns.items[0].offset_index_out);
    const oi = try schema.OffsetIndex.read(a, &ir);
    try std.testing.expectEqual(@as(usize, 3), oi.page_locations.items.len);
    for (oi.page_locations.items, [_]i64{ 0, 4, 8 }) |loc, row| {
        try std.testing.expectEqual(row, loc.first_row_index);
        var r = thrift.Reader.init(out.buffer.items[@intCast(loc.offset)..]);
        const h = try schema.PageHeader.read(&r);
        try std.testing.expectEqual(loc.compressed_page_size, @as(i32, @intCast(r.pos)) + h.compressed_page_size);
        if (h.crc) |crc| try std.testing.expectEqual(@as(u32, @bitCast(crc)), std.hash.Crc32.hash(out.buffer.items[@as(usize, @intCast(loc.offset)) + r.pos ..][0..@intCast(h.compressed_page_size)]));
    }
    try std.testing.expect((try Plan.init(a, sources[0..2], .{ .dictionary_limit = 8 })) == null);
}

test "coalesce: files that spell a column in other letters keep its rows, whichever comes first" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const column = @import("../parquet/column.zig");
    for ([_]bool{ false, true }) |v2| for ([_]bool{ false, true }) |nullable| for ([_][2][]const u8{
        .{ "s", "S" }, .{ "S", "s" }, .{ "s", "s" },
    }) |names| {
        errdefer std.debug.print("v2 {} nullable {} {s} {s}\n", .{ v2, nullable, names[0], names[1] });
        // The second file's codes change, so its page is written anew.
        const defs: ?[]const u32 = if (nullable) &.{ 1, 0, 1, 1, 0 } else null;
        const sources = [_]Source{
            try testColumn(a, names[0], &.{ 10, 20 }, &.{ 0, 1, 0 }, v2, defs),
            try testColumn(a, names[1], &.{ 30, 20 }, &.{ 0, 1, 1 }, v2, defs),
        };
        const plan = (try Plan.init(a, &sources, .{})).?;
        var out: TestOut = .{ .arena = a };
        const rg = try plan.write(a, &out);
        try std.testing.expectEqualStrings(names[0], rg.columns.items[0].meta_data.?.path_in_schema.items[0]);
        const levels: schema.Levels = .{ .max_def = @intFromBool(nullable), .max_rep = 0 };
        var reader = column.ColumnChunkReader(i32).init(out.buffer.items, .UNCOMPRESSED, levels, a);
        const got = try reader.readAll(@intCast(rg.num_rows));
        if (nullable) {
            try std.testing.expectEqualSlices(u32, &.{ 1, 0, 1, 1, 0, 1, 0, 1, 1, 0 }, got.def_levels.?);
            for ([_]usize{ 0, 2, 3, 5, 7, 8 }, [_]i32{ 10, 20, 10, 30, 20, 20 }) |row, want|
                try std.testing.expectEqual(want, got.values[row]);
        } else try std.testing.expectEqualSlices(i32, &.{ 10, 20, 10, 30, 20, 20 }, got.values);
    };
}

test "coalesce empty dictionaries with all NULL chunks have no fabricated values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sources = [_]Source{ try testSource(a, &.{}, &.{ 0, 0, 0 }, false, true), try testSource(a, &.{}, &.{ 0, 0 }, true, true) };
    const plan = (try Plan.init(a, &sources, .{})).?;
    var out: TestOut = .{ .arena = a };
    const rg = try plan.write(a, &out);
    try std.testing.expectEqual(@as(i64, 5), rg.num_rows);
    var reader = @import("../parquet/column.zig").ColumnChunkReader(i32).init(out.buffer.items, .UNCOMPRESSED, .{ .max_def = 1, .max_rep = 0 }, a);
    const values = try reader.readAll(5);
    try std.testing.expect(values.has_nulls);
    try std.testing.expectEqualSlices(u32, &.{ 0, 0, 0, 0, 0 }, values.def_levels.?);
}

test "coalesce Bloom unions and dictionary rebuilds cover every source value" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var sources = [_]Source{ try testSource(a, &.{ 10, 20 }, &.{ 0, 1 }, false, false), try testSource(a, &.{ 20, 30 }, &.{ 0, 1 }, true, false) };
    for (&sources, 0..) |s, i| {
        var b = try bloom.Builder.init(a, 2, 0.01);
        defer b.deinit(a);
        for ([_]i32{ if (i == 0) 10 else 20, if (i == 0) 20 else 30 }) |v| {
            var raw: [4]u8 = undefined;
            std.mem.writeInt(i32, &raw, v, .little);
            b.insert(bloom.hashBytes(&raw));
        }
        s.rg.columns.items[0].bloom_out = try b.serialize(a);
    }
    for (0..2) |mode| {
        if (mode == 1) sources[1].rg.columns.items[0].bloom_out = &.{};
        if (mode == 1) try std.testing.expectEqual(@as(usize, 0), (try Plan.init(a, &sources, .{})).?.columns[0].filter.len);
        const plan = (try Plan.init(a, &sources, .{ .filter_fpp = &.{0.01} })).?;
        const bits = bloom.bitset(plan.columns[0].filter).?;
        for ([_]i32{ 10, 20, 30 }) |v| {
            var raw: [4]u8 = undefined;
            std.mem.writeInt(i32, &raw, v, .little);
            try std.testing.expect(bloom.mightContainScalar(bits, bloom.hashBytes(&raw)));
        }
    }
    var different = try bloom.Builder.init(a, 1000, 0.01);
    defer different.deinit(a);
    for ([_]i32{ 20, 30 }) |v| {
        var raw: [4]u8 = undefined;
        std.mem.writeInt(i32, &raw, v, .little);
        different.insert(bloom.hashBytes(&raw));
    }
    sources[1].rg.columns.items[0].bloom_out = try different.serialize(a);
    try std.testing.expectEqual(@as(usize, 0), (try Plan.init(a, &sources, .{})).?.columns[0].filter.len);
    const rebuilt = (try Plan.init(a, &sources, .{ .filter_fpp = &.{0.01} })).?;
    try std.testing.expect(rebuilt.columns[0].filter.len > 0);
    sources[1] = try testSource(a, null, &.{ 30, 40 }, false, false);
    try std.testing.expectEqual(@as(usize, 0), (try Plan.init(a, &sources, .{})).?.columns[0].filter.len);
    const mixed = (try Plan.init(a, &sources, .{ .filter_fpp = &.{0.01} })).?;
    for ([_]i32{ 10, 20, 30, 40 }) |v| {
        var raw: [4]u8 = undefined;
        std.mem.writeInt(i32, &raw, v, .little);
        try std.testing.expect(bloom.mightContainScalar(bloom.bitset(mixed.columns[0].filter).?, bloom.hashBytes(&raw)));
    }
}

test "coalesce and whole copies create no unrequested Bloom filters" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const s = try testSource(a, &.{ 10, 20 }, &.{ 0, 1 }, false, false);
    const plan = (try Plan.init(a, &.{ s, s }, .{})).?;
    try std.testing.expectEqual(@as(usize, 0), plan.columns[0].filter.len);
}

test "coalesce owned window sources retain runtime filters and decode after the source is released" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const source = try testSource(a, &.{ 10, 20 }, &.{ 0, 1, 1, 0 }, false, false);
    var b = try bloom.Builder.init(a, 2, 0.01);
    defer b.deinit(a);
    var raw: [4]u8 = undefined;
    std.mem.writeInt(i32, &raw, 10, .little);
    b.insert(bloom.hashBytes(&raw));
    std.mem.writeInt(i32, &raw, 20, .little);
    b.insert(bloom.hashBytes(&raw));
    const filter = try b.serialize(a);
    source.rg.columns.items[0].bloom_out = filter;
    const owned_bytes = try a.dupe(u8, source.bytes);
    const owned_rg = try a.create(schema.RowGroup);
    owned_rg.* = source.rg.*;
    owned_rg.columns = std.ArrayList(schema.ColumnChunk).fromOwnedSlice(try a.dupe(schema.ColumnChunk, source.rg.columns.items));
    owned_rg.columns.items[0].bloom_out = try a.dupe(u8, filter);
    const owned: Source = .{ .bytes = owned_bytes, .meta = source.meta, .rg = owned_rg };
    try std.testing.expectEqualSlices(u8, filter, owned.rg.columns.items[0].bloom_out);
    const relocated = try fast.rebaseChunk(a, owned.bytes, &owned.rg.columns.items[0], 17);
    try std.testing.expectEqualSlices(u8, filter, relocated.bloom_out);
    @memset(@constCast(source.bytes), 0);
    const pair = [_]Source{ owned, owned };
    const plan = (try Plan.init(a, &pair, .{})).?;
    var out: TestOut = .{ .arena = a };
    _ = try plan.write(a, &out);
    var reader = @import("../parquet/column.zig").ColumnChunkReader(i32).init(out.buffer.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, a);
    try std.testing.expectEqualSlices(i32, &.{ 10, 20, 20, 10, 10, 20, 20, 10 }, (try reader.readAll(8)).values);
}

test "coalesce numeric dictionary collisions preserve IDs when promoting the encoder interner" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var keys: [20]i32 = undefined;
    var ids: [20]u32 = undefined;
    const bits = std.math.log2_int_ceil(usize, 2 * (2 * keys.len + 1));
    const shift: u6 = @intCast(64 - bits);
    var found: usize = 0;
    var candidate: u32 = 0;
    while (found < keys.len) : (candidate += 1) {
        if ((@as(u64, candidate) *% 0x9E3779B97F4A7C15) >> shift != 0) continue;
        keys[found] = @intCast(candidate);
        ids[found] = @intCast(found);
        found += 1;
    }
    const sources = [_]Source{ try testSource(a, &keys, &ids, false, false), try testSource(a, &keys, &ids, true, false) };
    const p = (try Plan.init(a, &sources, .{})).?;
    var out: TestOut = .{ .arena = a };
    _ = try p.write(a, &out);
    var r = @import("../parquet/column.zig").ColumnChunkReader(i32).init(out.buffer.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, a);
    const got = try r.readAll(keys.len * 2);
    try std.testing.expectEqualSlices(i32, &keys, got.values[0..keys.len]);
    try std.testing.expectEqualSlices(i32, &keys, got.values[keys.len..]);
}

test "coalesce seven-byte fixed dictionary keys preserve raw entries and remap order" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const first = "\x00\x00\x00\x00\x00\x00\x01";
    const second = "\xff\xff\xff\xff\xff\xff\xff";
    var sources: [2]Source = undefined;
    for (&sources, 0..) |*s, i| {
        s.* = try testSource(a, null, &.{0}, false, false);
        const e = &s.meta.schema.items[1];
        e.type = .FIXED_LEN_BYTE_ARRAY;
        e.type_length = 7;
        e.converted_type = .DECIMAL;
        e.scale = 0;
        e.precision = 16;
        var values: [64][]const u8 = undefined;
        for (&values, 0..) |*v, j| v.* = if ((j + i) % 2 == 0) first else second;
        const ep = try enc.plan(a, .{
            .values = .{ .string = .{ .values = &values } },
            .schema_elem = e,
            .path_in_schema = &.{"x"},
            .dictionary_bloom = false,
        });
        const built = try a.alloc(enc.BuiltPage, ep.pageCount());
        for (0..built.len) |p| built[p] = try ep.page(a, p);
        const encoded = try ep.finish(a, built);
        s.bytes = encoded.bytes;
        s.rg.columns.items[0].meta_data = encoded.meta;
        s.rg.columns.items[0].meta_data.?.leaf = .of(0);
        // This test supplies raw entries to the low-level byte encoder, not exact-decimal statistics.
        s.rg.columns.items[0].meta_data.?.statistics = null;
        s.meta.row_groups.items[0].num_rows = values.len;
        @constCast(s.meta).num_rows = values.len;
    }
    const plan = (try Plan.init(a, &sources, .{})).?;
    try std.testing.expectEqual(@as(usize, 2), plan.columns[0].entries.items.len);
    try std.testing.expectEqualSlices(u32, &.{ 0, 1 }, plan.columns[0].maps[0]);
    try std.testing.expectEqualSlices(u32, &.{ 1, 0 }, plan.columns[0].maps[1]);
    try std.testing.expectEqualSlices(u8, first, plan.columns[0].entries.items[0]);
    try std.testing.expectEqualSlices(u8, second, plan.columns[0].entries.items[1]);
}

test "review: zero-byte chunks refuse merging and can be staged at EOF" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const s = try testSource(a, null, &.{}, false, false);
    const cm = &s.rg.columns.items[0].meta_data.?;
    cm.total_compressed_size = 0;
    cm.total_uncompressed_size = 0;
    cm.data_page_offset = @intCast(s.bytes.len);
    try std.testing.expect((try Plan.init(a, &.{ s, s }, .{})) == null);
}

test "review: NaN chunk bounds are discarded without comparison" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const nan = [_]u8{ 0, 0, 0xc0, 0x7f };
    const sources = [_]Source{ try testSource(a, null, &.{0}, false, false), try testSource(a, null, &.{0}, false, false) };
    for (sources) |s| {
        s.meta.schema.items[1].type = .FLOAT;
        s.rg.columns.items[0].meta_data.?.type = .FLOAT;
        s.rg.columns.items[0].meta_data.?.statistics = .{ .min_value = &nan, .max_value = &nan, .null_count = 0 };
    }
    const plan = (try Plan.init(a, &sources, .{})).?;
    try std.testing.expect(plan.columns[0].statistics.?.min_value == null);
}

test "coalesce: index-only page bounds propagate OutOfMemory instead of dropping bounds" {
    const a = std.testing.allocator;
    var setup = std.heap.ArenaAllocator.init(a);
    defer setup.deinit();
    const sa = setup.allocator();

    const makeIndex = struct {
        fn go(alloc: std.mem.Allocator, min_v: i32, max_v: i32) ![]const u8 {
            var lo: [4]u8 = undefined;
            var hi: [4]u8 = undefined;
            std.mem.writeInt(i32, &lo, min_v, .little);
            std.mem.writeInt(i32, &hi, max_v, .little);
            var null_pages = [_]bool{false};
            var mins = [_][]const u8{&lo};
            var maxs = [_][]const u8{&hi};
            var null_counts = [_]i64{0};
            const ci: schema.ColumnIndex = .{
                .null_pages = std.ArrayList(bool).fromOwnedSlice(&null_pages),
                .min_values = std.ArrayList([]const u8).fromOwnedSlice(&mins),
                .max_values = std.ArrayList([]const u8).fromOwnedSlice(&maxs),
                .boundary_order = .ASCENDING,
                .null_counts = std.ArrayList(i64).fromOwnedSlice(&null_counts),
            };
            var w = thrift.Writer.init(alloc);
            try ci.write(&w);
            return try alloc.dupe(u8, w.bytes());
        }
    }.go;

    const s0 = try testSource(sa, null, &.{ 10, 20 }, false, false);
    const s1 = try testSource(sa, null, &.{ 30, 40 }, false, false);
    s0.rg.columns.items[0].column_index_out = try makeIndex(sa, 10, 20);
    s1.rg.columns.items[0].column_index_out = try makeIndex(sa, 30, 40);
    const sources = [_]Source{ s0, s1 };

    const runOnce = struct {
        fn go(alloc: std.mem.Allocator, srcs: []const Source) ![]u8 {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const aa = arena.allocator();
            const plan = (try Plan.init(aa, srcs, .{})).?;
            var out: TestOut = .{ .arena = aa };
            const rg = try plan.write(aa, &out);
            const ci = rg.columns.items[0].column_index_out;
            // Combine data bytes and ColumnIndex bytes so any dropped index changes the byte slice.
            return std.mem.concat(alloc, u8, &.{ out.buffer.items, ci });
        }
    }.go;

    const baseline = try runOnce(a, &sources);
    defer a.free(baseline);
    // Baseline must carry both pages' index bounds.
    {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const plan = (try Plan.init(arena.allocator(), &sources, .{})).?;
        try std.testing.expectEqual(@as(usize, 2), plan.columns[0].pages.items.len);
        try std.testing.expect(plan.columns[0].pages.items[0].stats != null);
        try std.testing.expect(plan.columns[0].pages.items[1].stats != null);
    }

    // Failing once at every allocation step must yield either OutOfMemory or the exact same bytes.
    var fail_idx: usize = 0;
    var oom_hits: usize = 0;
    while (true) : (fail_idx += 1) {
        var fail = std.testing.FailingAllocator.init(a, .{ .fail_index = fail_idx });
        if (runOnce(fail.allocator(), &sources)) |got| {
            defer fail.allocator().free(got);
            try std.testing.expectEqualSlices(u8, baseline, got);
            break;
        } else |err| {
            try std.testing.expectEqual(error.OutOfMemory, err);
            oom_hits += 1;
        }
    }
    try std.testing.expect(oom_hits > 0);

    // Corrupt ColumnIndex still degrades to null rather than failing.
    var bad0 = s0;
    const bad_rg = try sa.create(schema.RowGroup);
    bad_rg.* = s0.rg.*;
    bad_rg.columns = std.ArrayList(schema.ColumnChunk).fromOwnedSlice(try sa.dupe(schema.ColumnChunk, s0.rg.columns.items));
    bad_rg.columns.items[0].column_index_out = "\xff\xff\xff";
    bad0.rg = bad_rg;
    var bad_arena = std.heap.ArenaAllocator.init(a);
    defer bad_arena.deinit();
    const bad_plan = (try Plan.init(bad_arena.allocator(), &.{ bad0, s1 }, .{})).?;
    try std.testing.expect(bad_plan.columns[0].pages.items[0].stats == null);
    try std.testing.expect(bad_plan.columns[0].pages.items[1].stats != null);
}

test "coalesce never promotes deprecated min/max whose order disagrees with type-defined order or foreign column_orders" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. STRING, UINT_32, FLBA(2) DECIMAL(4,0): deprecated min/max only (proven writers) must be dropped;
    //    unknown writers (null, impala) are refused from coalescing by writerPolicy != .trust.
    const Cases = [_]struct {
        phys: schema.Type,
        len: ?i32,
        lt: ?schema.LogicalType,
        ct: ?schema.ConvertedType,
        prec: ?i32,
        lo0: []const u8,
        hi0: []const u8,
        lo1: []const u8,
        hi1: []const u8,
        keep: bool,
    }{
        .{ .phys = .BYTE_ARRAY, .len = null, .lt = .{ .STRING = .{} }, .ct = .UTF8, .prec = null, .lo0 = "\xc3\xa9", .hi0 = "a", .lo1 = "b", .hi1 = "m", .keep = false },
        .{ .phys = .INT32, .len = null, .lt = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } }, .ct = .UINT_32, .prec = null, .lo0 = "\x00\x00\x00\x80", .hi0 = "\x01\x00\x00\x00", .lo1 = "\x0a\x00\x00\x00", .hi1 = "\x14\x00\x00\x00", .keep = false },
        .{ .phys = .FIXED_LEN_BYTE_ARRAY, .len = 2, .lt = .{ .DECIMAL = .{ .scale = 0, .precision = 4 } }, .ct = .DECIMAL, .prec = 4, .lo0 = "\x00\x80", .hi0 = "\x01\x00", .lo1 = "\x00\x80", .hi1 = "\x01\x00", .keep = false },
        .{ .phys = .INT32, .len = null, .lt = null, .ct = null, .prec = null, .lo0 = "\x01\x00\x00\x00", .hi0 = "\x0a\x00\x00\x00", .lo1 = "\x05\x00\x00\x00", .hi1 = "\x14\x00\x00\x00", .keep = true },
    };
    for (Cases) |c| {
        const writers = [_][]const u8{
            schema.ZPQ_CREATED_BY,
            "parquet-mr version 1.10.0 (build 031a6654009e3b82020012a18434c582bd74c73a)",
            "parquet-cpp-arrow version 24.0.0",
        };
        for (writers) |cb| {
            var s0 = try testSource(a, null, &.{1}, false, false);
            var s1 = try testSource(a, null, &.{2}, false, false);
            for ([_]*Source{ &s0, &s1 }, 0..) |s, i| {
                @constCast(s.meta).created_by = cb;
                const elem = &@constCast(s.meta).schema.items[1];
                elem.type = c.phys;
                elem.type_length = c.len;
                elem.logical_type = c.lt;
                elem.converted_type = c.ct;
                elem.precision = c.prec;
                elem.scale = if (c.prec != null) 0 else null;
                s.rg.columns.items[0].meta_data.?.type = c.phys;
                s.rg.columns.items[0].meta_data.?.statistics = .{
                    .min = if (i == 0) c.lo0 else c.lo1,
                    .max = if (i == 0) c.hi0 else c.hi1,
                    .null_count = 0,
                };
            }
            const plan = (try Plan.init(a, &.{ s0, s1 }, .{})).?;
            const st = plan.columns[0].statistics.?;
            try std.testing.expect(st.min == null and st.max == null);
            try std.testing.expectEqual(c.keep, st.min_value != null and st.max_value != null);
            if (c.keep) {
                try std.testing.expectEqualSlices(u8, c.lo0, st.min_value.?);
                try std.testing.expectEqualSlices(u8, c.hi1, st.max_value.?);
            }
        }
    }

    // parquet-mr 1.8.1 binary columns are still refused from coalescing by writerPolicy != .trust.
    {
        var mr0 = try testSource(a, null, &.{1}, false, false);
        var mr1 = try testSource(a, null, &.{2}, false, false);
        for ([_]*Source{ &mr0, &mr1 }) |s| {
            @constCast(s.meta).created_by = "parquet-mr version 1.8.1 (build 4aba4dae7bb0d4edbcf7923ae1339f28fd3f7fcf)";
            const elem = &@constCast(s.meta).schema.items[1];
            elem.type = .BYTE_ARRAY;
            elem.logical_type = .{ .STRING = .{} };
            elem.converted_type = .UTF8;
            s.rg.columns.items[0].meta_data.?.type = .BYTE_ARRAY;
            const ws = @import("../parquet/writer_statistics.zig");
            s.rg.columns.items[0].meta_data.?.writer_stats = ws.policy(
                s.meta.created_by,
                .BYTE_ARRAY,
                .{ .element = elem.* },
                ws.chunkContext(s.rg.columns.items[0].meta_data.?, s.meta),
            );
            s.rg.columns.items[0].meta_data.?.statistics = .{ .min = "\xc3\xa9", .max = "a", .null_count = 0 };
        }
        try std.testing.expect((try Plan.init(a, &.{ mr0, mr1 }, .{})) == null);
    }

    // 2. Foreign column_orders = [99] drops chunk bounds and ColumnIndex on coalesce.
    var f0 = try testSource(a, null, &.{ 1, 2 }, false, false);
    var f1 = try testSource(a, null, &.{ 3, 4 }, false, false);
    var co0: std.ArrayList(i16) = .empty;
    try co0.append(a, 99);
    @constCast(f0.meta).column_orders = co0;
    const lo = [_]u8{ 1, 0, 0, 0 };
    const hi = [_]u8{ 2, 0, 0, 0 };
    f0.rg.columns.items[0].meta_data.?.statistics = .{ .min_value = &lo, .max_value = &hi, .null_count = 0 };
    f1.rg.columns.items[0].meta_data.?.statistics = .{ .min_value = &lo, .max_value = &hi, .null_count = 0 };
    const fplan = (try Plan.init(a, &.{ f0, f1 }, .{})).?;
    try std.testing.expect(fplan.columns[0].statistics.?.min_value == null);
    var out: TestOut = .{ .arena = a };
    const rg = try fplan.write(a, &out);
    try std.testing.expectEqual(@as(usize, 0), rg.columns.items[0].column_index_out.len);
}

test "coalesce omits float ColumnIndex from page-header stats and keeps dict index bit width >= 1" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. FLOAT V1 page-header min_value = +0.0, max_value = 1.0 (no input ColumnIndex): emit no ColumnIndex.
    {
        const makeFloatSrc = struct {
            fn go(aa: std.mem.Allocator) !Source {
                var out: TestOut = .{ .arena = aa };
                var body: [8]u8 = undefined;
                std.mem.writeInt(u32, body[0..4], @bitCast(@as(f32, -0.0)), .little);
                std.mem.writeInt(u32, body[4..8], @bitCast(@as(f32, 1.0)), .little);
                var pmin: [4]u8 = undefined;
                var pmax: [4]u8 = undefined;
                std.mem.writeInt(u32, &pmin, @bitCast(@as(f32, 0.0)), .little);
                std.mem.writeInt(u32, &pmax, @bitCast(@as(f32, 1.0)), .little);
                var hw = thrift.Writer.init(aa);
                hw.writeStructBegin();
                try hw.writeFieldI32(1, @backingInt(schema.PageType.DATA_PAGE));
                try hw.writeFieldI32(2, 8);
                try hw.writeFieldI32(3, 8);
                try hw.writeFieldBegin(.Struct, 5);
                hw.writeStructBegin();
                try hw.writeFieldI32(1, 2);
                try hw.writeFieldI32(2, @backingInt(schema.Encoding.PLAIN));
                try hw.writeFieldI32(3, @backingInt(schema.Encoding.RLE));
                try hw.writeFieldI32(4, @backingInt(schema.Encoding.RLE));
                try hw.writeFieldBegin(.Struct, 5);
                try (schema.Statistics{ .min_value = &pmin, .max_value = &pmax, .null_count = 0 }).write(&hw);
                try hw.writeStructEnd();
                try hw.writeStructEnd();
                try out.write(hw.bytes());
                try out.write(&body);
                const elem: schema.SchemaElement = .{ .type = .FLOAT, .type_length = null, .repetition_type = .REQUIRED, .name = "f", .num_children = null, .scale = null, .precision = null, .field_id = null };
                var root = elem;
                root.type = null;
                root.name = "schema";
                root.num_children = 1;
                root.repetition_type = null;
                const meta = try aa.create(schema.FileMetaData);
                meta.* = .{ .version = 1, .schema = .empty, .row_groups = .empty, .num_rows = 2, .created_by = schema.ZPQ_CREATED_BY };
                try meta.schema.appendSlice(aa, &.{ root, elem });
                var path: schema.StringList = .empty;
                try path.append(aa, "f");
                var encs: schema.EncodingList = .empty;
                try encs.append(aa, .PLAIN);
                var rg: schema.RowGroup = .{ .columns = .empty, .num_rows = 2, .total_byte_size = @intCast(out.pos()) };
                try rg.columns.append(aa, .{ .file_path = null, .file_offset = 0, .meta_data = .{ .type = .FLOAT, .codec = .UNCOMPRESSED, .num_values = 2, .encodings = encs, .path_in_schema = path, .leaf = .of(0), .data_page_offset = 0, .dictionary_page_offset = null, .index_page_offset = null, .total_compressed_size = @intCast(out.pos()), .total_uncompressed_size = @intCast(out.pos()), .statistics = .{ .min_value = &pmin, .max_value = &pmax, .null_count = 0 } } });
                try meta.row_groups.append(aa, rg);
                return .{ .bytes = out.buffer.items, .meta = meta, .rg = &meta.row_groups.items[0] };
            }
        }.go;
        const s0 = try makeFloatSrc(a);
        const s1 = try makeFloatSrc(a);
        const plan = (try Plan.init(a, &.{ s0, s1 }, .{})).?;
        var out: TestOut = .{ .arena = a };
        const rg = try plan.write(a, &out);
        try std.testing.expectEqual(@as(usize, 0), rg.columns.items[0].column_index_out.len);
        try std.testing.expect(rg.columns.items[0].meta_data.?.statistics.?.min_value == null);
    }

    // 2. Duplicate dictionary [42, 42] + [42] collapses to 1 entry; remapped RLE bit width must be 1, not 0.
    {
        const s0 = try testSource(a, &.{ 42, 42 }, &.{ 0, 1 }, false, false);
        const s1 = try testSource(a, &.{42}, &.{0}, false, false);
        const plan = (try Plan.init(a, &.{ s0, s1 }, .{})).?;
        try std.testing.expectEqual(@as(usize, 1), plan.columns[0].entries.items.len);
        var out: TestOut = .{ .arena = a };
        const rg = try plan.write(a, &out);
        const data_off: usize = @intCast(rg.columns.items[0].meta_data.?.data_page_offset);
        var r = thrift.Reader.init(out.buffer.items[data_off..]);
        _ = try schema.PageHeader.read(&r);
        try std.testing.expectEqual(@as(u8, 1), out.buffer.items[data_off + r.pos]);
        var reader = @import("../parquet/column.zig").ColumnChunkReader(i32).init(out.buffer.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, a);
        try std.testing.expectEqualSlices(i32, &.{ 42, 42, 42 }, (try reader.readAll(3)).values);
    }
}

test "coalesce strips untrusted page-header stats and does not resurrect them on re-coalesce" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const makeUtf8Src = struct {
        fn go(
            aa: std.mem.Allocator,
            vals: []const []const u8,
            created_by: ?[]const u8,
            col_order: ?i16,
            chunk_stats: schema.Statistics,
            page_stats: ?schema.Statistics,
        ) !Source {
            var out: TestOut = .{ .arena = aa };
            var body: std.ArrayList(u8) = .empty;
            for (vals) |v| {
                var lb: [4]u8 = undefined;
                std.mem.writeInt(u32, &lb, @intCast(v.len), .little);
                try body.appendSlice(aa, &lb);
                try body.appendSlice(aa, v);
            }
            var hw = thrift.Writer.init(aa);
            hw.writeStructBegin();
            try hw.writeFieldI32(1, @backingInt(schema.PageType.DATA_PAGE));
            try hw.writeFieldI32(2, @intCast(body.items.len));
            try hw.writeFieldI32(3, @intCast(body.items.len));
            try hw.writeFieldBegin(.Struct, 5);
            hw.writeStructBegin();
            try hw.writeFieldI32(1, @intCast(vals.len));
            try hw.writeFieldI32(2, @backingInt(schema.Encoding.PLAIN));
            try hw.writeFieldI32(3, @backingInt(schema.Encoding.RLE));
            try hw.writeFieldI32(4, @backingInt(schema.Encoding.RLE));
            if (page_stats) |ps| {
                try hw.writeFieldBegin(.Struct, 5);
                try ps.write(&hw);
            }
            try hw.writeStructEnd();
            try hw.writeStructEnd();
            try out.write(hw.bytes());
            try out.write(body.items);
            const elem: schema.SchemaElement = .{
                .type = .BYTE_ARRAY,
                .type_length = null,
                .repetition_type = .REQUIRED,
                .name = "s",
                .num_children = null,
                .scale = null,
                .precision = null,
                .field_id = null,
                .logical_type = .{ .STRING = .{} },
                .converted_type = .UTF8,
            };
            var root = elem;
            root.type = null;
            root.name = "schema";
            root.num_children = 1;
            root.repetition_type = null;
            root.logical_type = null;
            root.converted_type = null;
            const meta = try aa.create(schema.FileMetaData);
            meta.* = .{ .version = 1, .schema = .empty, .row_groups = .empty, .num_rows = @intCast(vals.len), .created_by = created_by };
            try meta.schema.appendSlice(aa, &.{ root, elem });
            if (col_order) |ord| {
                var co: std.ArrayList(i16) = .empty;
                try co.append(aa, ord);
                meta.column_orders = co;
            }
            var path: schema.StringList = .empty;
            try path.append(aa, "s");
            var encs: schema.EncodingList = .empty;
            try encs.append(aa, .PLAIN);
            var rg: schema.RowGroup = .{ .columns = .empty, .num_rows = @intCast(vals.len), .total_byte_size = @intCast(out.pos()) };
            try rg.columns.append(aa, .{
                .file_path = null,
                .file_offset = 0,
                .meta_data = .{
                    .type = .BYTE_ARRAY,
                    .codec = .UNCOMPRESSED,
                    .num_values = @intCast(vals.len),
                    .encodings = encs,
                    .path_in_schema = path,
                    .leaf = .of(0),
                    .data_page_offset = 0,
                    .dictionary_page_offset = null,
                    .index_page_offset = null,
                    .total_compressed_size = @intCast(out.pos()),
                    .total_uncompressed_size = @intCast(out.pos()),
                    .statistics = chunk_stats,
                },
            });
            try meta.row_groups.append(aa, rg);
            return .{ .bytes = out.buffer.items, .meta = meta, .rg = &meta.row_groups.items[0] };
        }
    }.go;

    const hasPageStats = struct {
        fn go(aa: std.mem.Allocator, bytes: []const u8) !bool {
            var r = thrift.Reader.init(bytes);
            _ = try schema.PageHeader.read(&r);
            const fields = try patch.fieldsOf(aa, bytes[0..r.pos]);
            const dh = patch.find(fields, 5) orelse return false;
            const inner = try patch.fieldsOf(aa, dh.raw);
            return patch.find(inner, 5) != null;
        }
    }.go;

    // 1. Two-stage coalesce: foreign [99] page-header stats must be stripped in mid and absent in final.
    {
        const f0 = try makeUtf8Src(a, &.{ "a", "B", "c" }, schema.ZPQ_CREATED_BY, 99, .{ .min_value = "a", .max_value = "c", .null_count = 0 }, .{ .min_value = "a", .max_value = "c", .null_count = 0 });
        const f1 = try makeUtf8Src(a, &.{ "d", "e" }, schema.ZPQ_CREATED_BY, schema.COLUMN_ORDER_TYPE_DEFINED, .{ .min_value = "d", .max_value = "e", .null_count = 0 }, .{ .min_value = "d", .max_value = "e", .null_count = 0 });
        const plan1 = (try Plan.init(a, &.{ f0, f1 }, .{})).?;
        var out1: TestOut = .{ .arena = a };
        const mid_rg = try plan1.write(a, &out1);
        try std.testing.expect(mid_rg.columns.items[0].meta_data.?.statistics.?.min_value == null);
        try std.testing.expectEqual(@as(usize, 0), mid_rg.columns.items[0].column_index_out.len);
        try std.testing.expect(!try hasPageStats(a, out1.buffer.items));

        const mid_meta = try a.create(schema.FileMetaData);
        mid_meta.* = f1.meta.*;
        mid_meta.created_by = schema.ZPQ_CREATED_BY;
        mid_meta.row_groups = .empty;
        try mid_meta.row_groups.append(a, mid_rg);
        mid_meta.row_groups.items[0].columns.items[0].meta_data.?.leaf = .of(0);
        const mid_src: Source = .{ .bytes = out1.buffer.items, .meta = mid_meta, .rg = &mid_meta.row_groups.items[0] };
        const f2 = try makeUtf8Src(a, &.{ "f", "g" }, schema.ZPQ_CREATED_BY, schema.COLUMN_ORDER_TYPE_DEFINED, .{ .min_value = "f", .max_value = "g", .null_count = 0 }, null);
        const plan2 = (try Plan.init(a, &.{ mid_src, f2 }, .{})).?;
        var out2: TestOut = .{ .arena = a };
        const final_rg = try plan2.write(a, &out2);
        try std.testing.expect(final_rg.columns.items[0].meta_data.?.statistics == null or final_rg.columns.items[0].meta_data.?.statistics.?.min_value == null);
        try std.testing.expectEqual(@as(usize, 0), final_rg.columns.items[0].column_index_out.len);
        try std.testing.expect(!try hasPageStats(a, out2.buffer.items));
    }

    // 2. When cm.statistics has no type-ordered bounds, Plan.init ignores DataPageHeader.statistics and Plan.write strips it.
    {
        const s0 = try makeUtf8Src(a, &.{ "a", "B", "c" }, schema.ZPQ_CREATED_BY, schema.COLUMN_ORDER_TYPE_DEFINED, .{ .null_count = 0 }, .{ .min_value = "a", .max_value = "c", .null_count = 0 });
        const s1 = try makeUtf8Src(a, &.{ "d", "e" }, schema.ZPQ_CREATED_BY, schema.COLUMN_ORDER_TYPE_DEFINED, .{ .min_value = "d", .max_value = "e", .null_count = 0 }, null);
        const plan = (try Plan.init(a, &.{ s0, s1 }, .{})).?;
        var out: TestOut = .{ .arena = a };
        const rg = try plan.write(a, &out);
        try std.testing.expectEqual(@as(usize, 0), rg.columns.items[0].column_index_out.len);
        try std.testing.expect(!try hasPageStats(a, out.buffer.items));
    }

    // 3. Unmirrored deprecated min/max inside DataPageHeader.statistics on UTF8 is stripped on coalesce.
    {
        const s0 = try makeUtf8Src(a, &.{ "a", "\xc3\xa9" }, schema.ZPQ_CREATED_BY, schema.COLUMN_ORDER_TYPE_DEFINED, .{ .min_value = "a", .max_value = "\xc3\xa9", .null_count = 0 }, .{ .min = "\xc3\xa9", .max = "a", .null_count = 0 });
        const s1 = try makeUtf8Src(a, &.{ "b", "m" }, schema.ZPQ_CREATED_BY, schema.COLUMN_ORDER_TYPE_DEFINED, .{ .min_value = "b", .max_value = "m", .null_count = 0 }, null);
        const plan = (try Plan.init(a, &.{ s0, s1 }, .{})).?;
        var out: TestOut = .{ .arena = a };
        _ = try plan.write(a, &out);
        try std.testing.expect(!try hasPageStats(a, out.buffer.items));
    }
}

test "coalesce writeWithScratch matches write byte-for-byte while reusing a separate scratch arena" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sources = [_]Source{
        try testSource(a, &.{ 10, 20 }, &.{ 0, 1, 0, 1 }, false, false),
        try testSource(a, &.{ 20, 30 }, &.{ 0, 1, 1, 0 }, true, false),
        try testSource(a, null, &.{ 40, 50 }, false, false),
    };
    const plan = (try Plan.init(a, &sources, .{})).?;
    var out_a: TestOut = .{ .arena = a };
    const rg_a = try plan.write(a, &out_a);

    var meta_arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer meta_arena.deinit();
    var scratch = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer scratch.deinit();
    var out_b: TestOut = .{ .arena = meta_arena.allocator() };
    const rg_b = try plan.writeWithScratch(meta_arena.allocator(), &scratch, &out_b);
    try std.testing.expect(scratch.queryCapacity() > 0);
    // Free scratch before reading rg_b so any slice escaping from scratch fails under testing.allocator.
    _ = scratch.reset(.free_all);
    try std.testing.expectEqualSlices(u8, out_a.buffer.items, out_b.buffer.items);
    try std.testing.expectEqual(rg_a.num_rows, rg_b.num_rows);
    try std.testing.expectEqual(rg_a.total_byte_size, rg_b.total_byte_size);
    try std.testing.expectEqualSlices(
        u8,
        rg_a.columns.items[0].column_index_out,
        rg_b.columns.items[0].column_index_out,
    );
    try std.testing.expectEqualSlices(
        u8,
        rg_a.columns.items[0].offset_index_out,
        rg_b.columns.items[0].offset_index_out,
    );
    try std.testing.expectEqualSlices(u8, rg_a.columns.items[0].bloom_out, rg_b.columns.items[0].bloom_out);

    var out_c: TestOut = .{ .arena = meta_arena.allocator() };
    _ = try plan.writeWithScratch(meta_arena.allocator(), &scratch, &out_c);
    const warm_cap = scratch.queryCapacity();
    var out_d: TestOut = .{ .arena = meta_arena.allocator() };
    _ = try plan.writeWithScratch(meta_arena.allocator(), &scratch, &out_d);
    try std.testing.expectEqual(warm_cap, scratch.queryCapacity());
    try std.testing.expectEqualSlices(u8, out_a.buffer.items, out_d.buffer.items);
}

fn patchSourceV2Header(a: std.mem.Allocator, src: Source, num_nulls: ?i32, num_rows: ?i32) !Source {
    const cm = src.rg.columns.items[0].meta_data.?;
    const data_at: usize = @intCast(cm.data_page_offset);
    var r = thrift.Reader.init(src.bytes[data_at..]);
    const h = try schema.PageHeader.read(&r);
    var hdr = patch.Builder.init(a);
    try hdr.keep(try patch.fieldsOf(a, src.bytes[data_at..][0..r.pos]));
    const v2_field = patch.find(hdr.fields.items, 8).?;
    var v2 = patch.Builder.init(a);
    try v2.keep(try patch.fieldsOf(a, v2_field.raw));
    if (num_nulls) |nn| try v2.putInt(2, i32, nn);
    if (num_rows) |nr| try v2.putInt(3, i32, nr);
    try hdr.putStruct(8, try v2.encode());
    const new_hdr = try hdr.encode();
    const new_bytes = try std.mem.concat(a, u8, &.{ src.bytes[0..data_at], new_hdr, src.bytes[data_at + r.pos ..] });
    const meta = try a.create(schema.FileMetaData);
    meta.* = src.meta.*;
    meta.row_groups = .empty;
    var rg = src.rg.*;
    rg.columns = .empty;
    var col = src.rg.columns.items[0];
    col.meta_data.?.total_compressed_size = @intCast(new_bytes.len);
    const body_uncompressed: usize = @intCast(h.uncompressed_page_size);
    col.meta_data.?.total_uncompressed_size = @intCast(data_at + new_hdr.len + body_uncompressed);
    try rg.columns.append(a, col);
    try meta.row_groups.append(a, rg);
    return .{ .bytes = new_bytes, .meta = meta, .rg = &meta.row_groups.items[0] };
}

fn firstDataPageHeader(src: Source) ![]const u8 {
    const cm = src.rg.columns.items[0].meta_data.?;
    const pos: usize = @intCast(cm.data_page_offset);
    var r = thrift.Reader.init(src.bytes[pos..]);
    _ = try schema.PageHeader.read(&r);
    return src.bytes[pos .. pos + r.pos];
}

test "coalesce: V2 pages count nulls from definition levels and repair rewritten headers only" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const column = @import("../parquet/column.zig");
    const defs = [_]u32{ 1, 0, 1, 0, 1, 0, 1, 0, 1, 0 }; // 10 rows, 5 real nulls
    const want_vals = [_]i32{ 10, 20, 10, 20, 10, 30, 40, 40, 30, 40, 50, 60, 70, 80, 90 };
    const opt_levels: schema.Levels = .{ .max_def = 1, .max_rep = 0 };

    // Sweep out-of-range (-1, 12), under-reported (0, 2), and over-reported (8, 10) DataPageHeaderV2.num_nulls
    // across an untouched identity dictionary page, a rewritten remapped dictionary page, and an untouched PLAIN page.
    for ([_]i32{ -1, 0, 2, 8, 10, 12 }) |lying_nulls| {
        const raw0 = try testColumn(a, "x", &.{ 10, 20 }, &.{ 0, 1, 0, 1, 0 }, true, &defs);
        const raw1 = try testColumn(a, "x", &.{ 30, 40 }, &.{ 0, 1, 1, 0, 1 }, true, &defs);
        const raw2 = try testColumn(a, "x", null, &.{ 50, 60, 70, 80, 90 }, true, &defs);
        const s0 = try patchSourceV2Header(a, raw0, lying_nulls, null);
        const s1 = try patchSourceV2Header(a, raw1, lying_nulls, null);
        const s2 = try patchSourceV2Header(a, raw2, lying_nulls, null);
        const hdr0 = try firstDataPageHeader(s0);
        const hdr2 = try firstDataPageHeader(s2);
        const plan = (try Plan.init(a, &.{ s0, s1, s2 }, .{})).?;
        var out: TestOut = .{ .arena = a };
        const rg = try plan.write(a, &out);
        try std.testing.expectEqual(@as(i64, 30), rg.num_rows);

        // Untouched identity-dict (page 0) and PLAIN (page 2) keep their header byte-for-byte;
        // rewritten remapped page (page 1) repairs num_nulls to 5 and carries a valid CRC.
        var pos: usize = 0;
        var v2_pages: usize = 0;
        while (pos < out.buffer.items.len) {
            var r = thrift.Reader.init(out.buffer.items[pos..]);
            const h = try schema.PageHeader.read(&r);
            const hdr_bytes = out.buffer.items[pos .. pos + r.pos];
            const body = out.buffer.items[pos + r.pos ..][0..@intCast(h.compressed_page_size)];
            if (h.data_page_header_v2) |dh| {
                if (v2_pages == 0) {
                    try std.testing.expectEqualSlices(u8, hdr0, hdr_bytes);
                    try std.testing.expectEqual(lying_nulls, dh.num_nulls);
                } else if (v2_pages == 1) {
                    try std.testing.expectEqual(@as(i32, 5), dh.num_nulls);
                    try std.testing.expectEqual(@as(u32, @bitCast(h.crc.?)), std.hash.Crc32.hash(body));
                } else {
                    try std.testing.expectEqualSlices(u8, hdr2, hdr_bytes);
                    try std.testing.expectEqual(lying_nulls, dh.num_nulls);
                }
                v2_pages += 1;
            }
            pos += r.pos + body.len;
        }
        try std.testing.expectEqual(@as(usize, 3), v2_pages);

        // In-range lying counts on untouched pages still decode back completely in zpq;
        // when only the rewritten page lies (including -1 and 12), all 30 rows decode back completely too.
        if (lying_nulls >= 0 and lying_nulls <= 10) {
            var reader = column.ColumnChunkReader(i32).init(out.buffer.items, .UNCOMPRESSED, opt_levels, a);
            const got = try reader.readAll(30);
            var vi: usize = 0;
            for (0..30) |row| {
                const want_def: u32 = if (row % 2 == 0) 1 else 0;
                try std.testing.expectEqual(want_def, got.def_levels.?[row]);
                if (want_def == 1) {
                    try std.testing.expectEqual(want_vals[vi], got.values[row]);
                    vi += 1;
                }
            }
        } else {
            const p_rewritten = (try Plan.init(a, &.{ raw0, s1, raw2 }, .{})).?;
            var out2: TestOut = .{ .arena = a };
            _ = try p_rewritten.write(a, &out2);
            var reader = column.ColumnChunkReader(i32).init(out2.buffer.items, .UNCOMPRESSED, opt_levels, a);
            const got = try reader.readAll(30);
            var vi: usize = 0;
            for (0..30) |row| {
                const want_def: u32 = if (row % 2 == 0) 1 else 0;
                try std.testing.expectEqual(want_def, got.def_levels.?[row]);
                if (want_def == 1) {
                    try std.testing.expectEqual(want_vals[vi], got.values[row]);
                    vi += 1;
                }
            }
        }
    }

    // All-NULL V2 pages whose header claims num_nulls = 0 remap without ShortDecode; rewritten page repairs to 3,
    // untouched identity page keeps its header byte-for-byte.
    {
        const all_null_defs = [_]u32{ 0, 0, 0 };
        const s0 = try patchSourceV2Header(a, try testColumn(a, "x", &.{10}, &.{}, true, &all_null_defs), 0, null);
        const s1 = try patchSourceV2Header(a, try testColumn(a, "x", &.{20}, &.{}, true, &all_null_defs), 0, null);
        const hdr0 = try firstDataPageHeader(s0);
        const plan = (try Plan.init(a, &.{ s0, s1 }, .{})).?;
        var out: TestOut = .{ .arena = a };
        _ = try plan.write(a, &out);
        var reader = column.ColumnChunkReader(i32).init(out.buffer.items, .UNCOMPRESSED, opt_levels, a);
        const got = try reader.readAll(6);
        try std.testing.expectEqualSlices(u32, &.{ 0, 0, 0, 0, 0, 0 }, got.def_levels.?);
        var pos: usize = 0;
        var v2_pages: usize = 0;
        while (pos < out.buffer.items.len) {
            var r = thrift.Reader.init(out.buffer.items[pos..]);
            const h = try schema.PageHeader.read(&r);
            const hdr_bytes = out.buffer.items[pos .. pos + r.pos];
            if (h.data_page_header_v2) |dh| {
                if (v2_pages == 0) {
                    try std.testing.expectEqualSlices(u8, hdr0, hdr_bytes);
                    try std.testing.expectEqual(@as(i32, 0), dh.num_nulls);
                } else {
                    try std.testing.expectEqual(@as(i32, 3), dh.num_nulls);
                }
                v2_pages += 1;
            }
            pos += r.pos + @as(usize, @intCast(h.compressed_page_size));
        }
        try std.testing.expectEqual(@as(usize, 2), v2_pages);
    }

    // REQUIRED V2 pages (max_def = 0) whose header claims num_nulls > 0 remap all values and repair the rewritten page to 0.
    {
        const s0 = try patchSourceV2Header(a, try testColumn(a, "x", &.{ 10, 20 }, &.{ 0, 1, 0 }, true, null), 2, null);
        const s1 = try patchSourceV2Header(a, try testColumn(a, "x", &.{ 30, 40 }, &.{ 0, 1, 1 }, true, null), 2, null);
        const hdr0 = try firstDataPageHeader(s0);
        const plan = (try Plan.init(a, &.{ s0, s1 }, .{})).?;
        var out: TestOut = .{ .arena = a };
        _ = try plan.write(a, &out);
        const req_levels: schema.Levels = .{ .max_def = 0, .max_rep = 0 };
        var reader = column.ColumnChunkReader(i32).init(out.buffer.items, .UNCOMPRESSED, req_levels, a);
        const got = try reader.readAll(6);
        try std.testing.expectEqualSlices(i32, &.{ 10, 20, 10, 30, 40, 40 }, got.values);
        var pos: usize = 0;
        var v2_pages: usize = 0;
        while (pos < out.buffer.items.len) {
            var r = thrift.Reader.init(out.buffer.items[pos..]);
            const h = try schema.PageHeader.read(&r);
            const hdr_bytes = out.buffer.items[pos .. pos + r.pos];
            if (h.data_page_header_v2) |dh| {
                if (v2_pages == 0) {
                    try std.testing.expectEqualSlices(u8, hdr0, hdr_bytes);
                    try std.testing.expectEqual(@as(i32, 2), dh.num_nulls);
                } else {
                    try std.testing.expectEqual(@as(i32, 0), dh.num_nulls);
                }
                v2_pages += 1;
            }
            pos += r.pos + @as(usize, @intCast(h.compressed_page_size));
        }
        try std.testing.expectEqual(@as(usize, 2), v2_pages);
    }

    // Untouched PLAIN V2 pages are passed through without reading definition levels (even if levels are corrupt).
    {
        const raw0 = try testColumn(a, "x", null, &.{ 10, 20, 30, 40, 50 }, true, &defs);
        const raw1 = try testColumn(a, "x", null, &.{ 60, 70, 80, 90, 100 }, true, &defs);
        const buf = try a.dupe(u8, raw0.bytes);
        const at: usize = @intCast(raw0.rg.columns.items[0].meta_data.?.data_page_offset);
        var r = thrift.Reader.init(buf[at..]);
        _ = try schema.PageHeader.read(&r);
        buf[at + r.pos] = 0x02;
        buf[at + r.pos + 1] = 0x02;
        var s0 = raw0;
        s0.bytes = buf;
        const plan = (try Plan.init(a, &.{ s0, raw1 }, .{})).?;
        var out: TestOut = .{ .arena = a };
        _ = try plan.write(a, &out);
        try std.testing.expectEqualSlices(u8, buf[at..], out.buffer.items[0..buf[at..].len]);
    }
}

test "coalesce: V2 pages with negative num_rows are refused and num_rows mismatch declines coalescing" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const defs = [_]u32{ 1, 0, 1 };
    const good = try testColumn(a, "x", &.{10}, &.{ 0, 0 }, true, &defs);
    const neg_rows = try patchSourceV2Header(a, good, null, -1);
    try std.testing.expectError(error.BadPageHeader, Plan.init(a, &.{ neg_rows, good }, .{}));
    // A flat V2 page claiming num_rows != num_values declines coalescing rather than misaligning OffsetIndex.
    const mismatch_rows = try patchSourceV2Header(a, good, null, 2);
    try std.testing.expectEqual(@as(?Plan, null), try Plan.init(a, &.{ mismatch_rows, good }, .{}));
}
