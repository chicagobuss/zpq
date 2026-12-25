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
pub const Target = struct {
    rows: u64 = 131072,
    /// Encoded uncompressed pages plus headers; the reencoder counts PLAIN value bytes instead.
    encoded_uncompressed_bytes: u64 = 64 << 20,
    pub fn reached(t: Target, rows: u64, bytes: u64) bool {
        return rows >= t.rows or bytes >= t.encoded_uncompressed_bytes;
    }
};
pub const Source = struct {
    bytes: []const u8,
    meta: *const schema.FileMetaData,
    rg: *const schema.RowGroup,
    fd: ?std.posix.fd_t = null,
    file_offsets: bool = false,
    /// Restore original file placement after owned staging rebases chunk offsets.
    file_offset_delta: usize = 0,
    pub fn ownProjected(s: Source, a: std.mem.Allocator, kept: ?[]const bool) !Source {
        var start: usize = s.bytes.len;
        var end: usize = 0;
        for (s.rg.columns.items, 0..) |c, ci| {
            if (kept) |k| if (!k[ci]) continue;
            const range = fast.chunkRange(&(c.meta_data orelse return error.InvalidColumnOffsets), s.bytes.len) orelse return error.InvalidColumnOffsets;
            start = @min(start, range.start);
            end = @max(end, range.start + range.len);
        }
        if (end < start) {
            start = 0;
            end = 0;
        }
        const rg = try a.create(schema.RowGroup);
        rg.* = s.rg.*;
        rg.columns = .empty;
        for (s.rg.columns.items, 0..) |*c, ci| {
            if (kept) |k| if (!k[ci]) {
                try rg.columns.append(a, c.*);
                continue;
            };
            var moved = try fast.rebaseChunk(a, s.bytes, c, -@as(i64, @intCast(start)));
            moved.bloom_out = try a.dupe(u8, moved.bloom_out);
            try rg.columns.append(a, moved);
        }
        return .{
            .bytes = try a.dupe(u8, s.bytes[start..end]),
            .meta = s.meta,
            .rg = rg,
            .file_offsets = s.file_offsets,
            .file_offset_delta = s.file_offset_delta + start,
        };
    }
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
    ci: usize,
    elem: schema.SchemaElement,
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
    pub fn init(a: std.mem.Allocator, sources: []const Source, kept: ?[]const usize, opts: Options) !?Plan {
        if (sources.len < 2) return null;
        const first = sources[0];
        const columns = try a.alloc(Column, if (kept) |k| k.len else first.rg.columns.items.len);
        var rows: u64 = 0;
        for (sources) |s| {
            if (s.rg.num_rows < 0 or s.rg.columns.items.len != first.rg.columns.items.len) return null;
            rows += @intCast(s.rg.num_rows);
        }
        for (columns, 0..) |*col, oi| {
            const ci = if (kept) |k| k[oi] else oi;
            const cm0 = first.rg.columns.items[ci].meta_data orelse return null;
            const elem = (first.meta.storedSchema(cm0.path_in_schema.items) orelse return null).element;
            if (schema.isFloat16(elem)) return null;
            col.* = .{ .ci = ci, .elem = elem, .maps = try a.alloc([]const u32, sources.len) };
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
                const se = (s.meta.storedSchema(cm.path_in_schema.items) orelse return null).element;
                const levels = s.meta.storedLevels(cm.path_in_schema.items);
                if (chunk.encrypted or chunk.file_path != null or levels.max_rep != 0 or
                    cm.num_values != s.rg.num_rows or cm.type != cm0.type or cm.codec != cm0.codec or
                    fast.writerPolicy(chunk, s.meta) != .trust or !compatible(elem, se)) return null;
                if (s.meta.columnOrderOf(cm.path_in_schema.items)) |order| {
                    if (order != schema.COLUMN_ORDER_TYPE_DEFINED) bounds_usable = false;
                }
                if (s.meta.widened(cm.path_in_schema.items)) |w| if (w.converts()) {
                    bounds_usable = false;
                };
                if (!opts.strip_carried_claims) {
                    if (cm.statistics) |st| {
                        if (si == 0) {
                            col.statistics = normalizeStats(st, elem);
                        } else if (col.statistics) |*acc| mergeStats(acc, st, &elem);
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
                var ix: ?schema.ColumnIndex = null;
                if (!opts.strip_carried_claims) {
                    const raw_ix = if (chunk.column_index_out.len > 0) chunk.column_index_out else indexed(s.bytes, chunk.column_index_offset, chunk.column_index_length) orelse &.{};
                    if (raw_ix.len > 0) {
                        var ir = thrift.Reader.init(raw_ix);
                        ix = schema.ColumnIndex.read(a, &ir) catch |err| switch (err) {
                            error.OutOfMemory => return error.OutOfMemory,
                            else => null,
                        };
                    }
                }
                const range = fast.chunkRange(&cm, s.bytes.len) orelse return error.InvalidColumnOffsets;
                var pos = range.start;
                var row: u64 = 0;
                var pi: usize = 0;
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
                        var st: ?schema.Statistics = if (chunk_has_type_bounds) raw_st else null;
                        if (ix) |x| if (pi < x.null_pages.items.len and pi < x.min_values.items.len and pi < x.max_values.items.len) {
                            st = .{ .min_value = if (x.null_pages.items[pi]) null else x.min_values.items[pi], .max_value = if (x.null_pages.items[pi]) null else x.max_values.items[pi], .null_count = if (x.null_counts) |nc| if (pi < nc.items.len) nc.items[pi] else null else if (x.null_pages.items[pi]) @intCast(count) else null, .nan_count = if (x.nan_counts) |nc| if (pi < nc.items.len) nc.items[pi] else null else null };
                        };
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
                        pi += 1;
                    } else return null;
                    pos += len;
                }
                if (row != @as(u64, @intCast(s.rg.num_rows))) return error.BadPageHeader;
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
            if (has_filter and filters_complete) {
                var header: [bloom.max_header_bytes]u8 = undefined;
                col.filter = try std.mem.concat(a, u8, &.{ bloom.writeHeader(@intCast(filter_bits.?.len), &header), filter_bits.? });
            } else if (ci < opts.filter_fpp.len) {
                if (opts.filter_fpp[ci]) |fpp| if (elem.supportsBloom()) {
                    if (col.has_dictionary and col.all_dictionary) {
                        var b = try bloom.Builder.init(a, col.entries.items.len, fpp);
                        defer b.deinit(a);
                        for (col.entries.items) |entry| b.insert(bloom.hashBytes(if (cm0.type == .BYTE_ARRAY) entry[4..] else entry));
                        col.filter = try b.serialize(a);
                    } else col.filter = try rebuildFilter(a, sources, ci, fpp);
                };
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
        for (p.columns) |col| {
            const cm0 = p.sources[0].rg.columns.items[col.ci].meta_data.?;
            var chunk = fast.shiftChunk(&p.sources[0].rg.columns.items[col.ci], 0);
            const cm = &chunk.meta_data.?;
            cm.encodings = .empty;
            cm.encoding_stats = std.ArrayList(schema.PageEncodingStats).empty;
            cm.statistics = col.statistics;
            cm.num_values = @intCast(p.rows);
            cm.total_uncompressed_size = 0;
            cm.dictionary_page_offset = null;
            cm.index_page_offset = null;
            chunk.bloom_out = try a.dupe(u8, col.filter);
            for (p.sources) |s| for (s.rg.columns.items[col.ci].meta_data.?.encodings.items) |e| {
                if (std.mem.indexOfScalar(schema.Encoding, cm.encodings.items, e) == null) try cm.encodings.append(a, e);
            };
            const start = out.pos();
            if (col.has_dictionary) {
                _ = scratch.reset(.retain_capacity);
                const sa = scratch.allocator();
                const body = try compression.compress(sa, col.dictionary.items, cm0.codec);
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
                    const rewritten = try remap(sa, source.meta, cm0, h, original[pg.header_len..], map, col.entries.items.len);
                    h.compressed_page_size = std.math.cast(i32, rewritten.body.len) orelse return error.TooLarge;
                    h.uncompressed_page_size = std.math.cast(i32, rewritten.uncompressed) orelse return error.TooLarge;
                    if (h.crc != null) h.crc = @bitCast(std.hash.Crc32.hash(rewritten.body));
                    const base_hdr = if (strip_hdr_stats)
                        try page_header.rewrite(sa, original[0..pg.header_len], null, .absent)
                    else
                        original[0..pg.header_len];
                    var header = patch.Builder.init(sa);
                    try header.keep(try patch.fieldsOf(sa, base_hdr));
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
        const levels = s.meta.storedLevels(cm.path_in_schema.items);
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
                    @intCast(s.meta.storedSchema(cm.path_in_schema.items).?.element.type_length.?)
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
fn normalizeStats(st: schema.Statistics, elem: schema.SchemaElement) schema.Statistics {
    var out = st;
    out.distinct_count = null;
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
const Rewritten = struct { body: []const u8, uncompressed: usize };
fn remap(a: std.mem.Allocator, meta: *const schema.FileMetaData, cm: schema.ColumnMetaData, h: schema.PageHeader, body: []const u8, map: []const u32, entries: usize) !Rewritten {
    var level_len: usize = 0;
    var present: usize = 0;
    var plain: []const u8 = undefined;
    var compress_values = true;
    if (h.data_page_header) |dh| {
        plain = try compression.decompress(a, body, cm.codec, @intCast(h.uncompressed_page_size));
        present = @intCast(dh.num_values);
        const max_def = meta.storedLevels(cm.path_in_schema.items).max_def;
        if (max_def > 0) {
            if (dh.definition_level_encoding != .RLE or plain.len < 4) return error.BadPageHeader;
            const len = std.mem.readInt(u32, plain[0..4], .little);
            if (len > plain.len - 4) return error.TruncatedPage;
            var d = rle.HybridRleDecoder.init(plain[4..][0..len], enc.bitWidthFor(@intCast(max_def)));
            present = try d.countPresentLevels(@intCast(max_def), present);
            level_len = 4 + len;
        }
    } else {
        const dh = h.data_page_header_v2.?;
        if (dh.num_nulls < 0 or dh.num_nulls > dh.num_values or dh.definition_levels_byte_length < 0 or
            dh.repetition_levels_byte_length != 0) return error.BadPageHeader;
        present = @intCast(dh.num_values - dh.num_nulls);
        level_len = @intCast(dh.definition_levels_byte_length);
        if (level_len > body.len or level_len > @as(usize, @intCast(h.uncompressed_page_size))) return error.TruncatedPage;
        compress_values = dh.is_compressed;
        const v = if (compress_values) try compression.decompress(a, body[level_len..], cm.codec, @as(usize, @intCast(h.uncompressed_page_size)) - level_len) else body[level_len..];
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
    const width = enc.dictIndexBitWidth(entries);
    const encoded = try rle.encode(a, ids, width);
    const codes = try std.mem.concat(a, u8, &.{ &.{width}, encoded });
    if (h.data_page_header != null) {
        const joined = try std.mem.concat(a, u8, &.{ plain[0..level_len], codes });
        return .{ .body = try compression.compress(a, joined, cm.codec), .uncompressed = joined.len };
    }
    const stored = if (compress_values) try compression.compress(a, codes, cm.codec) else codes;
    return .{ .body = try std.mem.concat(a, u8, &.{ plain[0..level_len], stored }), .uncompressed = level_len + codes.len };
}

test "coalesce target counts encoded headers and closes at the first whole-group boundary" {
    const t: Target = .{ .rows = 131072, .encoded_uncompressed_bytes = 64 << 20 };
    try std.testing.expect(!t.reached(65536, 1 << 20));
    try std.testing.expect(t.reached(131072, 2 << 20));
    try std.testing.expect(t.reached(10, 64 << 20));
}

fn testSource(a: std.mem.Allocator, dict: ?[]const i32, vals: []const u32, v2: bool, all_null: bool) !Source {
    const streaming = @import("streaming.zig");
    var sink: streaming.MemorySink = .{ .arena = a };
    var out: streaming.SinkOut = .{ .sink = sink.sink() };
    var raw: std.ArrayList(u8) = .empty;
    const elem: schema.SchemaElement = .{ .type = .INT32, .type_length = null, .repetition_type = if (all_null) .OPTIONAL else .REQUIRED, .name = "x", .num_children = null, .scale = null, .precision = null, .field_id = null };
    const meta = try a.create(schema.FileMetaData);
    meta.* = .{ .version = 1, .schema = .empty, .row_groups = .empty, .num_rows = @intCast(vals.len), .created_by = schema.ZPQ_CREATED_BY };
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
    if (all_null) {
        const levels = try rle.encode(a, try a.alloc(u32, 0), 1);
        _ = levels;
        const defs = try a.alloc(u32, vals.len);
        @memset(defs, 0);
        const dl = try rle.encode(a, defs, 1);
        if (!v2) {
            var b: [4]u8 = undefined;
            std.mem.writeInt(u32, &b, @intCast(dl.len), .little);
            try raw.appendSlice(a, &b);
        }
        try raw.appendSlice(a, dl);
        if (dict != null) try raw.append(a, 0);
    } else if (dict != null) {
        const width = enc.bitWidthFor(@intCast(dict.?.len -| 1));
        try raw.append(a, width);
        try raw.appendSlice(a, try rle.encode(a, vals, width));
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
    if (v2) h.data_page_header_v2 = .{ .num_values = @intCast(vals.len), .num_nulls = if (all_null) @intCast(vals.len) else 0, .num_rows = @intCast(vals.len), .encoding = encoding, .definition_levels_byte_length = if (all_null) @intCast(raw.items.len - @intFromBool(dict != null)) else 0, .repetition_levels_byte_length = 0, .is_compressed = false } else h.data_page_header = .{ .num_values = @intCast(vals.len), .encoding = encoding, .definition_level_encoding = .RLE, .repetition_level_encoding = .RLE };
    uncompressed += try writePage(a, &out, h, raw.items);
    uncompressed += raw.items.len;
    var path: schema.StringList = .empty;
    try path.append(a, "x");
    var encodings: schema.EncodingList = .empty;
    try encodings.appendSlice(a, &.{ .PLAIN, .RLE, encoding });
    var rg: schema.RowGroup = .{ .columns = .empty, .num_rows = @intCast(vals.len), .total_byte_size = @intCast(uncompressed) };
    try rg.columns.append(a, .{ .file_path = null, .file_offset = @intCast(data_at), .meta_data = .{ .type = .INT32, .codec = .UNCOMPRESSED, .num_values = @intCast(vals.len), .encodings = encodings, .path_in_schema = path, .data_page_offset = @intCast(data_at), .dictionary_page_offset = if (dict != null) 0 else null, .index_page_offset = null, .total_compressed_size = @intCast(out.pos()), .total_uncompressed_size = @intCast(uncompressed) } });
    try meta.row_groups.append(a, rg);
    return .{ .bytes = sink.buffer.items, .meta = meta, .rg = &meta.row_groups.items[0] };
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
    const plan = (try Plan.init(a, &sources, null, .{})).?;
    const streaming = @import("streaming.zig");
    var sink: streaming.MemorySink = .{ .arena = a };
    var out: streaming.SinkOut = .{ .sink = sink.sink() };
    const rg = try plan.write(a, &out);
    var reader = @import("../parquet/column.zig").ColumnChunkReader(i32).init(sink.buffer.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, a);
    const values = try reader.readAll(10);
    try std.testing.expectEqualSlices(i32, &.{ 10, 20, 10, 20, 20, 30, 30, 20, 40, 50 }, values.values);
    var ir = thrift.Reader.init(rg.columns.items[0].offset_index_out);
    const oi = try schema.OffsetIndex.read(a, &ir);
    try std.testing.expectEqual(@as(usize, 3), oi.page_locations.items.len);
    for (oi.page_locations.items, [_]i64{ 0, 4, 8 }) |loc, row| {
        try std.testing.expectEqual(row, loc.first_row_index);
        var r = thrift.Reader.init(sink.buffer.items[@intCast(loc.offset)..]);
        const h = try schema.PageHeader.read(&r);
        try std.testing.expectEqual(loc.compressed_page_size, @as(i32, @intCast(r.pos)) + h.compressed_page_size);
        if (h.crc) |crc| try std.testing.expectEqual(@as(u32, @bitCast(crc)), std.hash.Crc32.hash(sink.buffer.items[@as(usize, @intCast(loc.offset)) + r.pos ..][0..@intCast(h.compressed_page_size)]));
    }
    try std.testing.expect((try Plan.init(a, sources[0..2], null, .{ .dictionary_limit = 8 })) == null);
}

test "coalesce empty dictionaries with all NULL chunks have no fabricated values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sources = [_]Source{ try testSource(a, &.{}, &.{ 0, 0, 0 }, false, true), try testSource(a, &.{}, &.{ 0, 0 }, true, true) };
    const plan = (try Plan.init(a, &sources, null, .{})).?;
    const streaming = @import("streaming.zig");
    var sink: streaming.MemorySink = .{ .arena = a };
    var out: streaming.SinkOut = .{ .sink = sink.sink() };
    const rg = try plan.write(a, &out);
    try std.testing.expectEqual(@as(i64, 5), rg.num_rows);
    var reader = @import("../parquet/column.zig").ColumnChunkReader(i32).init(sink.buffer.items, .UNCOMPRESSED, .{ .max_def = 1, .max_rep = 0 }, a);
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
        if (mode == 1) try std.testing.expectEqual(@as(usize, 0), (try Plan.init(a, &sources, null, .{})).?.columns[0].filter.len);
        const plan = (try Plan.init(a, &sources, null, .{ .filter_fpp = &.{0.01} })).?;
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
    try std.testing.expectEqual(@as(usize, 0), (try Plan.init(a, &sources, null, .{})).?.columns[0].filter.len);
    const rebuilt = (try Plan.init(a, &sources, null, .{ .filter_fpp = &.{0.01} })).?;
    try std.testing.expect(rebuilt.columns[0].filter.len > 0);
    sources[1] = try testSource(a, null, &.{ 30, 40 }, false, false);
    try std.testing.expectEqual(@as(usize, 0), (try Plan.init(a, &sources, null, .{})).?.columns[0].filter.len);
    const mixed = (try Plan.init(a, &sources, null, .{ .filter_fpp = &.{0.01} })).?;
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
    const plan = (try Plan.init(a, &.{ s, s }, null, .{})).?;
    try std.testing.expectEqual(@as(usize, 0), plan.columns[0].filter.len);
    const streaming = @import("streaming.zig");
    var sink: streaming.MemorySink = .{ .arena = a };
    var offset: u64 = 0;
    var timing: @import("../consumer/types.zig").Timings = .{};
    const copied = try @import("../consumer/copy.zig").copyRG(a, s.rg, .{ .bytes = s.bytes, .byte_origin = 0 }, null, sink.sink(), &offset, &timing, true, null, .{ .meta = s.meta, .scratch = a });
    try std.testing.expectEqual(@as(usize, 0), copied.rg.?.columns.items[0].bloom_out.len);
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
    const owned = try source.ownProjected(a, null);
    try std.testing.expectEqualSlices(u8, filter, owned.rg.columns.items[0].bloom_out);
    const relocated = try fast.rebaseChunk(a, owned.bytes, &owned.rg.columns.items[0], 17);
    try std.testing.expectEqualSlices(u8, filter, relocated.bloom_out);
    @memset(@constCast(source.bytes), 0);
    const pair = [_]Source{ owned, owned };
    const plan = (try Plan.init(a, &pair, null, .{})).?;
    const streaming = @import("streaming.zig");
    var sink: streaming.MemorySink = .{ .arena = a };
    var out: streaming.SinkOut = .{ .sink = sink.sink() };
    _ = try plan.write(a, &out);
    var reader = @import("../parquet/column.zig").ColumnChunkReader(i32).init(sink.buffer.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, a);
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
    const p = (try Plan.init(a, &sources, null, .{})).?;
    const streaming = @import("streaming.zig");
    var sink: streaming.MemorySink = .{ .arena = a };
    var out: streaming.SinkOut = .{ .sink = sink.sink() };
    _ = try p.write(a, &out);
    var r = @import("../parquet/column.zig").ColumnChunkReader(i32).init(sink.buffer.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, a);
    const got = try r.readAll(keys.len * 2);
    try std.testing.expectEqualSlices(i32, &keys, got.values[0..keys.len]);
    try std.testing.expectEqualSlices(i32, &keys, got.values[keys.len..]);
}

test "review: a staged fallback copies its serialized column index onto output ownership" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var pending = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer pending.deinit();
    const a = arena.allocator();
    const s = try testSource(a, null, &.{42}, false, false);
    const bound = [_]u8{ 42, 0, 0, 0 };
    try index.attach(pending.allocator(), &s.rg.columns.items[0], &.{.{ .offset = 0, .size = @intCast(s.bytes.len), .first_row = 0, .rows = 1, .null_count = 0, .min = &bound, .max = &bound }}, &s.meta.schema.items[1]);
    const held = try @import("../consumer/copy.zig").prepareCoalesceSource(pending.allocator(), a, s, &.{0.01}, false);
    const expected = try a.dupe(u8, held.rg.columns.items[0].column_index_out);
    const streaming = @import("streaming.zig");
    var sink: streaming.MemorySink = .{ .arena = a };
    var offset: u64 = 0;
    var timing: @import("../consumer/types.zig").Timings = .{};
    const copied = try @import("../consumer/copy.zig").copyRG(a, held.rg, .{ .bytes = held.bytes, .byte_origin = 0 }, null, sink.sink(), &offset, &timing, true, null, .{});
    @memset(@constCast(held.rg.columns.items[0].column_index_out), 0x55);
    try std.testing.expectEqualSlices(u8, expected, copied.rg.?.columns.items[0].column_index_out);
}

test "coalesce staged copy fallback keeps original file alignment across ownership" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const streaming = @import("streaming.zig");
    const consumer = @import("../consumer/copy.zig");
    const Timings = @import("../consumer/types.zig").Timings;
    var values: [4096]u32 = undefined;
    for (&values, 0..) |*v, i| v.* = @intCast(i);
    for ([_]bool{ false, true }) |v2| {
        var source = try testSource(a, null, &values, v2, false);
        const prefix = try a.alloc(u8, 98);
        @memset(prefix, 0xa5);
        const original = source.bytes;
        source.bytes = try std.mem.concat(a, u8, &.{ prefix, original });
        source.rg.columns.items[0] = try fast.rebaseChunk(a, original, &source.rg.columns.items[0], @intCast(prefix.len));
        source.file_offsets = true;
        // The final source can fall back after earlier groups have merged to an unrelated output position.
        const owned = try source.ownProjected(a, null);
        const restaged = try owned.ownProjected(a, null);
        for ([_]?[]const bool{ null, &.{true} }) |kept| {
            var expected: ?[]const u8 = null;
            var expected_start: ?i64 = null;
            for ([_]Source{ source, owned, restaged }) |s| {
                var sink: streaming.MemorySink = .{ .arena = a };
                try sink.buffer.appendSlice(a, "PAR1");
                var offset: u64 = 4;
                var timings: Timings = .{};
                const copied = try consumer.copyRG(a, s.rg, .{
                    .bytes = s.bytes,
                    .byte_origin = 0,
                    .file_offsets = s.file_offsets,
                    .file_offset_delta = s.file_offset_delta,
                }, kept, sink.sink(), &offset, &timings, true, null, .{});
                const start = copied.rg.?.columns.items[0].meta_data.?.data_page_offset;
                if (expected) |bytes| {
                    try std.testing.expectEqualSlices(u8, bytes, sink.buffer.items);
                    try std.testing.expectEqual(expected_start.?, start);
                } else {
                    expected = sink.buffer.items;
                    expected_start = start;
                }
            }
        }
    }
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
        const encoded = try enc.encodeColumn(a, .{
            .values = .{ .string = .{ .values = &values } },
            .schema_elem = e,
            .path_in_schema = &.{"x"},
            .dictionary_bloom = false,
        });
        s.bytes = encoded.bytes;
        s.rg.columns.items[0].meta_data = encoded.meta;
        // This test supplies raw entries to the low-level byte encoder, not exact-decimal statistics.
        s.rg.columns.items[0].meta_data.?.statistics = null;
        s.meta.row_groups.items[0].num_rows = values.len;
        @constCast(s.meta).num_rows = values.len;
    }
    const plan = (try Plan.init(a, &sources, null, .{})).?;
    try std.testing.expectEqual(@as(usize, 2), plan.columns[0].entries.items.len);
    try std.testing.expectEqualSlices(u32, &.{ 0, 1 }, plan.columns[0].maps[0]);
    try std.testing.expectEqualSlices(u32, &.{ 1, 0 }, plan.columns[0].maps[1]);
    try std.testing.expectEqualSlices(u8, first, plan.columns[0].entries.items[0]);
    try std.testing.expectEqualSlices(u8, second, plan.columns[0].entries.items[1]);
}

test "review: untrusted staged column index cannot survive writer safety" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const s = try testSource(a, null, &.{1}, false, false);
    s.rg.columns.items[0].meta_data.?.writer_stats = .absent;
    s.rg.columns.items[0].column_index_out = "untrusted index";
    const safe = fast.writerSafeChunk(a, s.bytes, &s.rg.columns.items[0], null);
    try std.testing.expectEqual(@as(usize, 0), safe.column_index_out.len);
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
    const owned = try s.ownProjected(a, null);
    try std.testing.expectEqual(@as(usize, 0), owned.bytes.len);
    try std.testing.expect((try Plan.init(a, &.{ s, s }, null, .{})) == null);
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
    const plan = (try Plan.init(a, &sources, null, .{})).?;
    try std.testing.expect(plan.columns[0].statistics.?.min_value == null);
}

test "coalesce: index-only page bounds propagate OutOfMemory instead of dropping bounds" {
    const streaming = @import("streaming.zig");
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
            const plan = (try Plan.init(aa, srcs, null, .{})).?;
            var sink: streaming.MemorySink = .{ .arena = aa };
            var out: streaming.SinkOut = .{ .sink = sink.sink() };
            const rg = try plan.write(aa, &out);
            const ci = rg.columns.items[0].column_index_out;
            // Combine data bytes and ColumnIndex bytes so any dropped index changes the byte slice.
            return std.mem.concat(alloc, u8, &.{ sink.buffer.items, ci });
        }
    }.go;

    const baseline = try runOnce(a, &sources);
    defer a.free(baseline);
    // Baseline must carry both pages' index bounds.
    {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const plan = (try Plan.init(arena.allocator(), &sources, null, .{})).?;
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
    const bad_plan = (try Plan.init(bad_arena.allocator(), &.{ bad0, s1 }, null, .{})).?;
    try std.testing.expect(bad_plan.columns[0].pages.items[0].stats == null);
    try std.testing.expect(bad_plan.columns[0].pages.items[1].stats != null);
}

test "coalesce never promotes deprecated min/max whose order disagrees with type-defined order or foreign column_orders" {
    const streaming = @import("streaming.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. STRING, UINT_32, FLBA(2) DECIMAL(4,0): deprecated min/max only (created_by = null) must be dropped.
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
        const writers = [_]?[]const u8{
            null,
            "parquet-mr version 1.10.0 (build 031a6654009e3b82020012a18434c582bd74c73a)",
            "impala version 2.9.0-cdh5.12.0 (build 03c6ddbdcec39238be4f5b14a300d5c4f576097e)",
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
            const plan = (try Plan.init(a, &.{ s0, s1 }, null, .{})).?;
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
            s.rg.columns.items[0].meta_data.?.writer_stats = @import("../parquet/writer_statistics.zig").policy(s.meta.created_by, .BYTE_ARRAY, .{ .element = elem.* });
            s.rg.columns.items[0].meta_data.?.statistics = .{ .min = "\xc3\xa9", .max = "a", .null_count = 0 };
        }
        try std.testing.expect((try Plan.init(a, &.{ mr0, mr1 }, null, .{})) == null);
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
    const fplan = (try Plan.init(a, &.{ f0, f1 }, null, .{})).?;
    try std.testing.expect(fplan.columns[0].statistics.?.min_value == null);
    var sink: streaming.MemorySink = .{ .arena = a };
    var out: streaming.SinkOut = .{ .sink = sink.sink() };
    const rg = try fplan.write(a, &out);
    try std.testing.expectEqual(@as(usize, 0), rg.columns.items[0].column_index_out.len);
}

test "coalesce omits float ColumnIndex from page-header stats and keeps dict index bit width >= 1" {
    const streaming = @import("streaming.zig");
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. FLOAT V1 page-header min_value = +0.0, max_value = 1.0 (no input ColumnIndex): emit no ColumnIndex.
    {
        const makeFloatSrc = struct {
            fn go(aa: std.mem.Allocator) !Source {
                var sink: streaming.MemorySink = .{ .arena = aa };
                var out: streaming.SinkOut = .{ .sink = sink.sink() };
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
                meta.* = .{ .version = 1, .schema = .empty, .row_groups = .empty, .num_rows = 2, .created_by = null };
                try meta.schema.appendSlice(aa, &.{ root, elem });
                var path: schema.StringList = .empty;
                try path.append(aa, "f");
                var encs: schema.EncodingList = .empty;
                try encs.append(aa, .PLAIN);
                var rg: schema.RowGroup = .{ .columns = .empty, .num_rows = 2, .total_byte_size = @intCast(out.pos()) };
                try rg.columns.append(aa, .{ .file_path = null, .file_offset = 0, .meta_data = .{ .type = .FLOAT, .codec = .UNCOMPRESSED, .num_values = 2, .encodings = encs, .path_in_schema = path, .data_page_offset = 0, .dictionary_page_offset = null, .index_page_offset = null, .total_compressed_size = @intCast(out.pos()), .total_uncompressed_size = @intCast(out.pos()), .statistics = .{ .min_value = &pmin, .max_value = &pmax, .null_count = 0 } } });
                try meta.row_groups.append(aa, rg);
                return .{ .bytes = sink.buffer.items, .meta = meta, .rg = &meta.row_groups.items[0] };
            }
        }.go;
        const s0 = try makeFloatSrc(a);
        const s1 = try makeFloatSrc(a);
        const plan = (try Plan.init(a, &.{ s0, s1 }, null, .{})).?;
        var sink: streaming.MemorySink = .{ .arena = a };
        var out: streaming.SinkOut = .{ .sink = sink.sink() };
        const rg = try plan.write(a, &out);
        try std.testing.expectEqual(@as(usize, 0), rg.columns.items[0].column_index_out.len);
        try std.testing.expect(rg.columns.items[0].meta_data.?.statistics.?.min_value == null);
    }

    // 2. Duplicate dictionary [42, 42] + [42] collapses to 1 entry; remapped RLE bit width must be 1, not 0.
    {
        const s0 = try testSource(a, &.{ 42, 42 }, &.{ 0, 1 }, false, false);
        const s1 = try testSource(a, &.{42}, &.{0}, false, false);
        const plan = (try Plan.init(a, &.{ s0, s1 }, null, .{})).?;
        try std.testing.expectEqual(@as(usize, 1), plan.columns[0].entries.items.len);
        var sink: streaming.MemorySink = .{ .arena = a };
        var out: streaming.SinkOut = .{ .sink = sink.sink() };
        const rg = try plan.write(a, &out);
        const data_off: usize = @intCast(rg.columns.items[0].meta_data.?.data_page_offset);
        var r = thrift.Reader.init(sink.buffer.items[data_off..]);
        _ = try schema.PageHeader.read(&r);
        try std.testing.expectEqual(@as(u8, 1), sink.buffer.items[data_off + r.pos]);
        var reader = @import("../parquet/column.zig").ColumnChunkReader(i32).init(sink.buffer.items, .UNCOMPRESSED, .{ .max_def = 0, .max_rep = 0 }, a);
        try std.testing.expectEqualSlices(i32, &.{ 42, 42, 42 }, (try reader.readAll(3)).values);
    }
}

test "coalesce strips untrusted page-header stats and does not resurrect them on re-coalesce" {
    const streaming = @import("streaming.zig");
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
            var sink: streaming.MemorySink = .{ .arena = aa };
            var out: streaming.SinkOut = .{ .sink = sink.sink() };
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
                    .data_page_offset = 0,
                    .dictionary_page_offset = null,
                    .index_page_offset = null,
                    .total_compressed_size = @intCast(out.pos()),
                    .total_uncompressed_size = @intCast(out.pos()),
                    .statistics = chunk_stats,
                },
            });
            try meta.row_groups.append(aa, rg);
            return .{ .bytes = sink.buffer.items, .meta = meta, .rg = &meta.row_groups.items[0] };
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
        const f0 = try makeUtf8Src(a, &.{ "a", "B", "c" }, "custom", 99, .{ .min_value = "a", .max_value = "c", .null_count = 0 }, .{ .min_value = "a", .max_value = "c", .null_count = 0 });
        const f1 = try makeUtf8Src(a, &.{ "d", "e" }, "custom", schema.COLUMN_ORDER_TYPE_DEFINED, .{ .min_value = "d", .max_value = "e", .null_count = 0 }, .{ .min_value = "d", .max_value = "e", .null_count = 0 });
        const plan1 = (try Plan.init(a, &.{ f0, f1 }, null, .{})).?;
        var sink1: streaming.MemorySink = .{ .arena = a };
        var out1: streaming.SinkOut = .{ .sink = sink1.sink() };
        const mid_rg = try plan1.write(a, &out1);
        try std.testing.expect(mid_rg.columns.items[0].meta_data.?.statistics.?.min_value == null);
        try std.testing.expectEqual(@as(usize, 0), mid_rg.columns.items[0].column_index_out.len);
        try std.testing.expect(!try hasPageStats(a, sink1.buffer.items));

        const mid_meta = try a.create(schema.FileMetaData);
        mid_meta.* = f1.meta.*;
        mid_meta.created_by = schema.ZPQ_CREATED_BY;
        mid_meta.row_groups = .empty;
        try mid_meta.row_groups.append(a, mid_rg);
        const mid_src: Source = .{ .bytes = sink1.buffer.items, .meta = mid_meta, .rg = &mid_meta.row_groups.items[0] };
        const f2 = try makeUtf8Src(a, &.{ "f", "g" }, schema.ZPQ_CREATED_BY, schema.COLUMN_ORDER_TYPE_DEFINED, .{ .min_value = "f", .max_value = "g", .null_count = 0 }, null);
        const plan2 = (try Plan.init(a, &.{ mid_src, f2 }, null, .{})).?;
        var sink2: streaming.MemorySink = .{ .arena = a };
        var out2: streaming.SinkOut = .{ .sink = sink2.sink() };
        const final_rg = try plan2.write(a, &out2);
        try std.testing.expect(final_rg.columns.items[0].meta_data.?.statistics == null or final_rg.columns.items[0].meta_data.?.statistics.?.min_value == null);
        try std.testing.expectEqual(@as(usize, 0), final_rg.columns.items[0].column_index_out.len);
        try std.testing.expect(!try hasPageStats(a, sink2.buffer.items));
    }

    // 2. When cm.statistics has no type-ordered bounds, Plan.init ignores DataPageHeader.statistics and Plan.write strips it.
    {
        const s0 = try makeUtf8Src(a, &.{ "a", "B", "c" }, schema.ZPQ_CREATED_BY, schema.COLUMN_ORDER_TYPE_DEFINED, .{ .null_count = 0 }, .{ .min_value = "a", .max_value = "c", .null_count = 0 });
        const s1 = try makeUtf8Src(a, &.{ "d", "e" }, schema.ZPQ_CREATED_BY, schema.COLUMN_ORDER_TYPE_DEFINED, .{ .min_value = "d", .max_value = "e", .null_count = 0 }, null);
        const plan = (try Plan.init(a, &.{ s0, s1 }, null, .{})).?;
        var sink: streaming.MemorySink = .{ .arena = a };
        var out: streaming.SinkOut = .{ .sink = sink.sink() };
        const rg = try plan.write(a, &out);
        try std.testing.expectEqual(@as(usize, 0), rg.columns.items[0].column_index_out.len);
        try std.testing.expect(!try hasPageStats(a, sink.buffer.items));
    }

    // 3. Unmirrored deprecated min/max inside DataPageHeader.statistics on UTF8 is stripped on coalesce.
    {
        const s0 = try makeUtf8Src(a, &.{ "a", "\xc3\xa9" }, "custom", schema.COLUMN_ORDER_TYPE_DEFINED, .{ .min_value = "a", .max_value = "\xc3\xa9", .null_count = 0 }, .{ .min = "\xc3\xa9", .max = "a", .null_count = 0 });
        const s1 = try makeUtf8Src(a, &.{ "b", "m" }, "custom", schema.COLUMN_ORDER_TYPE_DEFINED, .{ .min_value = "b", .max_value = "m", .null_count = 0 }, null);
        const plan = (try Plan.init(a, &.{ s0, s1 }, null, .{})).?;
        var sink: streaming.MemorySink = .{ .arena = a };
        var out: streaming.SinkOut = .{ .sink = sink.sink() };
        _ = try plan.write(a, &out);
        try std.testing.expect(!try hasPageStats(a, sink.buffer.items));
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
    const plan = (try Plan.init(a, &sources, null, .{})).?;
    const streaming = @import("streaming.zig");
    var sink_a: streaming.MemorySink = .{ .arena = a };
    var out_a: streaming.SinkOut = .{ .sink = sink_a.sink() };
    const rg_a = try plan.write(a, &out_a);

    var meta_arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer meta_arena.deinit();
    var scratch = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer scratch.deinit();
    var sink_b: streaming.MemorySink = .{ .arena = meta_arena.allocator() };
    var out_b: streaming.SinkOut = .{ .sink = sink_b.sink() };
    const rg_b = try plan.writeWithScratch(meta_arena.allocator(), &scratch, &out_b);
    try std.testing.expect(scratch.queryCapacity() > 0);
    // Free scratch before reading rg_b so any slice escaping from scratch fails under testing.allocator.
    _ = scratch.reset(.free_all);
    try std.testing.expectEqualSlices(u8, sink_a.buffer.items, sink_b.buffer.items);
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

    var sink_c: streaming.MemorySink = .{ .arena = meta_arena.allocator() };
    var out_c: streaming.SinkOut = .{ .sink = sink_c.sink() };
    _ = try plan.writeWithScratch(meta_arena.allocator(), &scratch, &out_c);
    const warm_cap = scratch.queryCapacity();
    var sink_d: streaming.MemorySink = .{ .arena = meta_arena.allocator() };
    var out_d: streaming.SinkOut = .{ .sink = sink_d.sink() };
    _ = try plan.writeWithScratch(meta_arena.allocator(), &scratch, &out_d);
    try std.testing.expectEqual(warm_cap, scratch.queryCapacity());
    try std.testing.expectEqualSlices(u8, sink_a.buffer.items, sink_d.buffer.items);
}
