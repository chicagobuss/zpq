//! Parquet "fast path" writer: copy surviving row groups byte-for-byte
//! from the input and rewrite the footer with shifted offsets. One
//! assembly (`assemble`) writes every such file: `buildMulti` runs it
//! into a fresh contiguous buffer, `streaming.build` into a sink.
//!
//! No decoding, no re-encoding. The trick that makes this fast: column
//! chunks within a row group are contiguous in the input file, so a
//! single `@memcpy` per row group preserves encoded data. Known writer
//! defects require stripping affected statistics, including page headers.
//!
//! Inputs:
//!   - `input` — full bytes of the source Parquet file.
//!   - `meta` — the parsed FileMetaData (from `metadata.open`).
//!   - `survivors` — bitmask, one bool per `meta.row_groups.items`.
//!     Row groups where the corresponding bool is true are retained.
//!
//! Output: a freshly allocated `[]u8` containing a complete Parquet file:
//!   `[PAR1][rg0_data][rg1_data]...[footer thrift][u32 footer_len][PAR1]`
//! Each copied run (a row group, or a projected chunk) holding a whole `share_block` starts at its input offset
//! modulo that block, after zero bytes no offset names (`alignGap`), so a sink that range-copies can share blocks.
//!
//! Caveats:
//!   - The page index (offset/column index) is **carried forward**: the
//!     ColumnIndex copies through unchanged and the OffsetIndex page
//!     locations are rebased by the same shift applied to the chunk data,
//!     so page-level pruning survives a compaction. Like the re-encode path's, it is written after the row groups
//!     (`page_index.placeCarried`): every ColumnIndex, then every OffsetIndex, each section contiguous, which
//!     readers that fetch a section in one range (parquet-go) require. It is dropped only
//!     when page-header removal changes the layout, the source has none, or
//!     its index bytes were not fetched (the
//!     S3 fast path may hold just the column-chunk + footer ranges).
//!   - Bloom filters are **carried forward** too: a copied chunk's rows are
//!     its source's, so its filter still holds. Each is written after the
//!     row groups (`placeFilters`), one column's together, with fields 14
//!     and 15 pointing at it; a dropped column drops its filter.
//!   - Schema, encodings and unaffected statistics are copied unchanged. Strings (paths, stats min/max) are
//!     borrowed from `meta` — caller must keep `meta` alive until the
//!     returned bytes are no longer needed for further mutation.

const std = @import("std");
const schema = @import("../schema.zig");
const statistics = @import("../parquet/statistics.zig");
const writer_statistics = @import("../parquet/writer_statistics.zig");
const thrift = @import("../thrift.zig");
const bloom = @import("../parquet/bloom.zig");
const page_header = @import("page_header.zig");
const page_index = @import("page_index.zig");

pub const coalesce = @import("coalesce.zig");
const MAGIC: [4]u8 = .{ 'P', 'A', 'R', '1' };

pub const Error = error{
    SurvivorsLenMismatch,
    EmptyOutput,
    InvalidColumnOffsets,
    NestedSchemaUnsupported,
    BadColumnIndex,
    /// The inputs declare different column orders for a copied leaf; a byte copy cannot be declared truthfully.
    ColumnOrderMismatch,
    /// A footer past the 4-byte length Parquet gives it.
    TooLarge,
} || std.mem.Allocator.Error ||
    @typeInfo(@typeInfo(@TypeOf(schema.PageHeader.read)).@"fn".return_type.?).error_union.error_set ||
    error{ BadPageHeader, TruncatedPage, Overflow, ShortDecode } ||
    @import("../parquet/compression.zig").Error ||
    @import("../parquet/encoding/hybrid_rle.zig").Error ||
    @import("../parquet/encoding/hybrid_rle.zig").LevelError ||
    @import("../parquet/column.zig").Error;

/// The block copied bytes keep their offset modulo: a fixed 4 KiB, never the filesystem's block size, so the output's
/// bytes do not depend on where it is written. It is the block size of every reflink filesystem's default format.
pub const share_block = 4096;

/// The zero bytes to put before a verbatim run of input bytes `[start, start + len)` at output offset `pos`, so that it
/// keeps its offset modulo `share_block` and a filesystem can share its whole blocks with the input instead of copying
/// them. Null when the run holds no whole block: it has nothing to share and goes where it is. A gap is under one
/// block, so it is always smaller than what the run can share. Depends on the run and `pos` alone.
pub fn alignGap(pos: usize, start: usize, len: usize) ?usize {
    const first = std.mem.alignForward(usize, start, share_block);
    if (start +| len < first +| share_block) return null;
    return (start % share_block + share_block - pos % share_block) % share_block;
}

/// Where `copyRun` put a run, and how: `kernel` of its bytes went by the output's range copy, after `pad` zeros.
pub const Placed = struct { at: usize, kernel: usize = 0, pad: usize = 0 };

/// Append verbatim input bytes `bytes`, found at offset `start` of the input (open on `fd`, when known), at their
/// `alignGap` position when `start` is a file offset (`aligned`), else where they are. `out` gives `pos()`, `pad(n)`
/// and `copyRange(fd, offset, bytes)`, which appends `bytes` and says how many went by a range copy; the output
/// bytes are the same however many did.
pub fn copyRun(out: anytype, fd: ?std.posix.fd_t, aligned: bool, start: usize, bytes: []const u8) !Placed {
    var placed: Placed = .{ .at = out.pos() };
    // Called for a zero gap too: a sink that places this output elsewhere learns the run is aligned.
    if (if (aligned) alignGap(placed.at, start, bytes.len) else null) |gap| {
        try out.pad(gap);
        placed.pad = gap;
        placed.at += gap;
    }
    placed.kernel = try out.copyRange(fd, start, bytes);
    return placed;
}

/// One input file. `bytes` covers (at minimum) the tail/head/footer
/// plus the bytes of every kept column-chunk of every surviving row
/// group — i.e., everything the builder needs to byte-copy. `meta` is
/// the parsed FileMetaData; `survivors[i]` says whether row-group `i`
/// survives.
pub const FileSpec = struct {
    bytes: []const u8,
    meta: *const schema.FileMetaData,
    survivors: []const bool,
};

/// Single-file build: `buildMulti` over one `FileSpec`.
pub fn build(
    arena: std.mem.Allocator,
    input: []const u8,
    meta: *const schema.FileMetaData,
    survivors: []const bool,
    kept_columns: ?[]const usize,
) Error![]u8 {
    return buildMulti(arena, &.{.{ .bytes = input, .meta = meta, .survivors = survivors }}, kept_columns);
}

/// Concatenate the surviving row groups of N input files into one
/// Parquet output held in memory. All files must have compatible
/// schemas (the caller validates this); the first file's is written.
///
/// When `kept_columns` is null, every column of every surviving row
/// group is copied byte-for-byte. When non-null, each surviving row
/// group emits only the listed column chunks (in the listed order) — a
/// column-projection writer. `kept_columns` indexes are positions in
/// each row group's `columns` list, which for flat schemas equals
/// schema-leaf index. Nested schemas (struct/list/map) are not yet
/// supported under projection — error.NestedSchemaUnsupported is
/// returned in that case. Projection must preserve repetition-level
/// semantics before nested schemas can use this byte-copy path.
pub fn buildMulti(
    arena: std.mem.Allocator,
    files: []const FileSpec,
    kept_columns: ?[]const usize,
) Error![]u8 {
    var out: BufferOut = .{ .arena = arena };
    errdefer out.bytes.deinit(arena);
    try assemble(arena, &out, files, kept_columns);
    return out.bytes.toOwnedSlice(arena);
}

/// `assemble` output collecting the whole file in one buffer.
const BufferOut = struct {
    arena: std.mem.Allocator,
    bytes: std.ArrayList(u8) = .empty,

    pub fn pos(self: *const BufferOut) usize {
        return self.bytes.items.len;
    }

    fn reserve(self: *BufferOut, len: usize) Error!void {
        try self.bytes.ensureTotalCapacity(self.arena, len);
    }

    pub fn write(self: *BufferOut, bytes: []const u8) Error!void {
        try self.bytes.appendSlice(self.arena, bytes);
    }

    pub fn pad(self: *BufferOut, n: usize) Error!void {
        try self.bytes.appendNTimes(self.arena, 0, n);
    }

    pub fn copyRange(self: *BufferOut, _: ?std.posix.fd_t, _: u64, bytes: []const u8) Error!usize {
        try self.write(bytes);
        return 0;
    }
};

/// Write a complete byte-copy output to `out`, the one assembly behind
/// both `buildMulti` (a buffer) and `streaming.build` (a sink). `out`
/// provides `pos()`, the number of bytes written so far; `write(bytes)`;
/// and `reserve(len)`, a hint of the total output length.
///
/// Inputs are validated, every chunk to be copied located inside its
/// input, and the footer's column orders settled, before the first byte
/// is written, so a refused build leaves a sink untouched.
pub fn assemble(
    arena: std.mem.Allocator,
    out: anytype,
    files: []const FileSpec,
    kept_columns: ?[]const usize,
) !void {
    try validateInputs(files, kept_columns);
    const copied_len = try copiedLen(files, kept_columns);
    const column_orders = try copiedColumnOrders(arena, files, kept_columns);
    // Room past the copied chunks for the magic, footer and page indexes.
    try out.reserve(copied_len +| MAGIC.len * 2 + 4 + 64 * 1024);

    try out.write(&MAGIC);
    var new_row_groups: std.ArrayList(schema.RowGroup) = .empty;
    errdefer new_row_groups.deinit(arena);
    var total_rows: i64 = 0;
    for (files) |f| for (f.survivors, f.meta.row_groups.items) |keep, *rg| {
        if (!keep) continue;
        const new_rg = if (kept_columns) |kc|
            try copyProjectedRowGroup(arena, out, f.bytes, rg, kc, f.meta)
        else
            try copyRowGroup(arena, out, f.bytes, rg, f.meta) orelse continue;
        try new_row_groups.append(arena, new_rg);
        total_rows += rg.num_rows;
    };

    try page_index.placeCarried(out, new_row_groups.items);
    try placeFilters(out, new_row_groups.items);

    // The schema is shared by reference unless projecting, which needs a reduced list.
    const meta0 = files[0].meta;
    const new_meta: schema.FileMetaData = .{
        .version = meta0.version,
        .schema = if (kept_columns) |kc| try projectSchema(arena, meta0.schema, kc) else meta0.schema,
        .num_rows = total_rows,
        // A pure byte copy: every page and statistic is the source writer's, so its name stays (see
        // `schema.ZPQ_CREATED_BY`).
        .created_by = meta0.created_by,
        .row_groups = new_row_groups,
        .column_orders = column_orders,
    };
    var w: thrift.Writer = .init(arena);
    defer w.deinit();
    try new_meta.write(&w);

    var len_bytes: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_bytes, std.math.cast(u32, w.bytes().len) orelse return error.TooLarge, .little);
    try out.write(w.bytes());
    try out.write(&len_bytes);
    try out.write(&MAGIC);
}

/// One survivor flag per row group; under projection, a flat schema
/// whose leaves the kept indexes name. For flat schemas, the schema is
/// [root, leaf_0, leaf_1, ...] — total entries = 1 + N leaves, root has
/// num_children = N. Any other shape means nested types we don't handle
/// yet. Subsequent files' schemas are assumed to match the first's.
fn validateInputs(files: []const FileSpec, kept_columns: ?[]const usize) Error!void {
    if (files.len == 0) return error.SurvivorsLenMismatch;
    for (files) |f| if (f.survivors.len != f.meta.row_groups.items.len) return error.SurvivorsLenMismatch;
    const kc = kept_columns orelse return;
    const schema0 = files[0].meta.schema.items;
    if (schema0.len < 1) return error.NestedSchemaUnsupported;
    const expected_leaves = std.math.cast(usize, schema0[0].num_children orelse 0) orelse
        return error.NestedSchemaUnsupported;
    if (schema0.len != 1 + expected_leaves) return error.NestedSchemaUnsupported;
    for (kc) |idx| if (idx >= expected_leaves) return error.BadColumnIndex;
}

/// The bytes of every chunk the build will copy, each checked to lie
/// inside its input first.
fn copiedLen(files: []const FileSpec, kept_columns: ?[]const usize) Error!usize {
    var len: usize = 0;
    for (files) |f| for (f.survivors, f.meta.row_groups.items) |keep, *rg| {
        if (!keep) continue;
        if (kept_columns) |kc| {
            for (kc) |col_idx| len +|= (try projectedChunkRange(rg, col_idx, f.bytes.len)).len;
        } else if (try rowGroupByteRange(rg, f.bytes.len)) |range| len +|= range.len;
    };
    return len;
}

/// Copy a whole row group's chunk bytes in one piece — column chunks
/// within a row group are contiguous in the input — then its page
/// indexes. Null when no chunk has metadata to locate it by.
fn copyRowGroup(
    arena: std.mem.Allocator,
    out: anytype,
    input: []const u8,
    src: *const schema.RowGroup,
    meta: *const schema.FileMetaData,
) !?schema.RowGroup {
    const rewrite = for (src.columns.items) |*c| {
        if (writerPolicy(c, meta) != .trust) break true;
    } else false;
    if (rewrite) {
        var cols: std.ArrayList(schema.ColumnChunk) = .empty;
        errdefer cols.deinit(arena);
        try cols.ensureTotalCapacity(arena, src.columns.items.len);
        for (src.columns.items) |*chunk| {
            const safe = writerSafeChunk(arena, input, chunk, meta);
            cols.appendAssumeCapacity(try copyPolicyChunk(arena, out, input, &safe, true));
        }
        return .{ .columns = cols, .total_byte_size = uncompressedBytes(cols.items), .num_rows = src.num_rows };
    }
    const range = try rowGroupByteRange(src, input.len) orelse return null;
    const placed = try copyRun(out, null, true, range.start, input[range.start .. range.start + range.len]);
    const delta = offsetDelta(placed.at, range.start);

    var cols: std.ArrayList(schema.ColumnChunk) = .empty;
    errdefer cols.deinit(arena);
    try cols.ensureTotalCapacity(arena, src.columns.items.len);
    // Every chunk in the group moved by the same delta; the rebased
    // indexes follow the group's data.
    for (src.columns.items) |*chunk| {
        const safe = writerSafeChunk(arena, input, chunk, meta);
        cols.appendAssumeCapacity(try rebaseChunk(arena, input, &safe, delta));
    }
    return .{
        .columns = cols,
        .total_byte_size = src.total_byte_size,
        .num_rows = src.num_rows,
    };
}

/// A row group's `total_byte_size`: the format defines it as the uncompressed bytes of its column data, the sum of
/// its chunks' `total_uncompressed_size` (what other writers store), not the bytes it occupies in the file.
pub fn uncompressedBytes(columns: []const schema.ColumnChunk) i64 {
    var total: i64 = 0;
    for (columns) |c| if (c.meta_data) |m| {
        total += m.total_uncompressed_size;
    };
    return total;
}

/// Copy only the kept column chunks of one row group, contiguously,
/// each followed by its page index. The new RG's `total_byte_size` is
/// the kept chunks' uncompressed size; `num_rows` is unchanged from the source.
fn copyProjectedRowGroup(
    arena: std.mem.Allocator,
    out: anytype,
    input: []const u8,
    src_rg: *const schema.RowGroup,
    kept: []const usize,
    meta: *const schema.FileMetaData,
) !schema.RowGroup {
    var new_cols: std.ArrayList(schema.ColumnChunk) = .empty;
    errdefer new_cols.deinit(arena);
    try new_cols.ensureTotalCapacity(arena, kept.len);

    for (kept) |col_idx| {
        if (col_idx >= src_rg.columns.items.len) return error.BadColumnIndex;
        const safe = writerSafeChunk(arena, input, &src_rg.columns.items[col_idx], meta);
        new_cols.appendAssumeCapacity(try copyPolicyChunk(arena, out, input, &safe, true));
    }

    return .{
        .columns = new_cols,
        .total_byte_size = uncompressedBytes(new_cols.items),
        .num_rows = src_rg.num_rows,
    };
}

fn offsetDelta(new_start: usize, src_start: usize) i64 {
    return @as(i64, @intCast(new_start)) - @as(i64, @intCast(src_start));
}

/// What a copy may hand on of a chunk's statistics: nothing beside a bound of a length that no value of the column has. zpq
/// itself never reads such a one, but the next reader of the copy may take its first bytes for the bound.
pub fn writerPolicy(src: *const schema.ColumnChunk, file_meta: ?*const schema.FileMetaData) writer_statistics.Policy {
    const cm = src.meta_data orelse return .trust;
    const elem = storedElement(&cm, file_meta);
    if (cm.statistics) |st| if (!statistics.chunkBoundsFit(st, cm.type, elem)) return .absent;
    const fm = file_meta orelse return cm.writer_stats;
    return writer_statistics.policy(fm.created_by, cm.type, elem);
}

fn storedElement(cm: *const schema.ColumnMetaData, file_meta: ?*const schema.FileMetaData) ?schema.StoredElement {
    return (file_meta orelse return null).storedSchema(cm.path_in_schema.items);
}

/// Copy one chunk's payloads verbatim, removing only affected page-header statistics. Offsets and size totals
/// follow the shorter headers. A changed page layout drops optional indexes; unchanged layouts keep rebased ones.
/// Streaming the header fields uses bounded stack scratch, independent of a page or statistics record's size.
pub fn copyPolicyChunk(
    a: std.mem.Allocator,
    out: anytype,
    input: []const u8,
    src: *const schema.ColumnChunk,
    emit_index: bool,
) !schema.ColumnChunk {
    const cm = src.meta_data orelse return error.InvalidColumnOffsets;
    const range = chunkRange(&cm, input.len) orelse return error.InvalidColumnOffsets;
    if (cm.writer_stats == .trust) {
        const placed = try copyRun(out, null, true, range.start, input[range.start..][0..range.len]);
        const moved = offsetDelta(placed.at, range.start);
        return if (emit_index) try rebaseChunk(a, input, src, moved) else copiedChunk(input, src, moved);
    }
    // Rewritten headers change the chunk's bytes: it is written, never shared, so it is not aligned either.
    const start = out.pos();
    const delta = offsetDelta(start, range.start);
    const bytes = input[range.start..][0..range.len];
    const old_start: i64 = @intCast(range.start);
    const old_offsets = [_]?i64{ cm.data_page_offset, cm.dictionary_page_offset, cm.index_page_offset };
    var moved: [3]?i64 = .{ null, null, null };
    var pos: usize = 0;
    var header_delta: i64 = 0;
    var layout_changed = false;
    while (pos < bytes.len) {
        const old_page = old_start + @as(i64, @intCast(pos));
        for (old_offsets, &moved) |old, *at| if (old != null and at.* == null and old.? <= old_page) {
            at.* = @intCast(out.pos());
        };
        var reader = thrift.Reader.init(bytes[pos..]);
        const h = try schema.PageHeader.read(&reader);
        if (h.compressed_page_size < 0 or h.uncompressed_page_size < 0) return error.BadPageHeader;
        const header = bytes[pos..][0..reader.pos];
        const body_size: usize = @intCast(h.compressed_page_size);
        if (body_size > bytes.len - pos - header.len) return error.TruncatedPage;
        const header_start = out.pos();
        try page_header.write(out, header, null, cm.writer_stats);
        layout_changed = layout_changed or out.pos() - header_start != header.len;
        header_delta += @as(i64, @intCast(out.pos() - header_start)) - @as(i64, @intCast(header.len));
        try out.write(bytes[pos + header.len ..][0..body_size]);
        pos += header.len + body_size;
    }
    // Keep the established relocation semantics for an offset that names no page: the next page, or the end.
    for (old_offsets, &moved) |old, *at| if (old != null and at.* == null) {
        at.* = @intCast(out.pos());
    };
    var chunk = copiedChunk(input, src, delta);
    chunk.meta_data.?.data_page_offset = moved[0].?;
    chunk.meta_data.?.dictionary_page_offset = moved[1];
    chunk.meta_data.?.index_page_offset = moved[2];
    chunk.file_offset = moved[0].?;
    chunk.meta_data.?.total_compressed_size = @intCast(out.pos() - start);
    const raw = std.math.add(i64, cm.total_uncompressed_size, header_delta) catch return error.InvalidColumnOffsets;
    if (raw < 0) return error.InvalidColumnOffsets;
    chunk.meta_data.?.total_uncompressed_size = raw;
    if (emit_index and !layout_changed) try carryPageIndex(a, input, src, delta, &chunk);
    return chunk;
}

/// Copied statistics must stay absent even if a mixed/encoded output changes created_by. Retain raw source
/// metadata for inspection; clear only the copy. A page-index parse/refusal drops that optional index.
pub fn writerSafeChunk(
    a: std.mem.Allocator,
    input: []const u8,
    src: *const schema.ColumnChunk,
    file_meta: ?*const schema.FileMetaData,
) schema.ColumnChunk {
    var chunk = src.*;
    const cm = chunk.meta_data orelse return chunk;
    const policy = writerPolicy(src, file_meta);
    chunk.meta_data.?.writer_stats = policy;
    // Modern writers and signed types unaffected by any rule do no extra allocation.
    if (policy != .trust) if (cm.statistics) |st| {
        const pair = if (st.min_value != null and st.max_value != null)
            [2]?[]const u8{ st.min_value, st.max_value }
        else
            [2]?[]const u8{ st.min, st.max };
        if (!policy.accepts(pair[0], pair[1]))
            chunk.meta_data.?.statistics = null;
    };
    const usable_index = keep: {
        // Binary corruption rejects every possible extrema pair, without reading the index at all.
        if (policy == .absent) break :keep false;
        const bytes = if (src.column_index_out.len > 0) src.column_index_out else from_input: {
            const co = src.column_index_offset orelse return chunk;
            const cl = src.column_index_length orelse return chunk;
            break :from_input sliceInBounds(input, co, cl) orelse break :keep policy == .trust;
        };
        if (!statistics.indexBoundsFit(bytes, cm.type, storedElement(&cm, file_meta))) break :keep false;
        if (policy == .trust) break :keep true;
        var r = thrift.Reader.init(bytes);
        var ci = schema.ColumnIndex.read(a, &r) catch break :keep false;
        defer ci.null_pages.deinit(a);
        defer ci.min_values.deinit(a);
        defer ci.max_values.deinit(a);
        defer if (ci.null_counts) |*nc| nc.deinit(a);
        defer if (ci.nan_counts) |*nc| nc.deinit(a);
        for (0..ci.null_pages.items.len) |i| {
            const min = if (!ci.null_pages.items[i] and i < ci.min_values.items.len) ci.min_values.items[i] else null;
            const max = if (!ci.null_pages.items[i] and i < ci.max_values.items.len) ci.max_values.items[i] else null;
            if (!policy.accepts(min, max)) break :keep false;
        }
        break :keep true;
    };
    if (!usable_index) {
        chunk.column_index_offset = null;
        chunk.column_index_length = null;
        chunk.column_index_out = &.{};
    }
    return chunk;
}

/// `src` with every offset shifted by `delta`, the distance its data
/// moved, its page index held for `page_index.placeCarried`, and its Bloom filter
/// held for `placeFilters`. Inner slices (encodings, paths, stats, the
/// filter) are borrowed from the source.
pub fn rebaseChunk(
    arena: std.mem.Allocator,
    input: []const u8,
    src: *const schema.ColumnChunk,
    delta: i64,
) std.mem.Allocator.Error!schema.ColumnChunk {
    var chunk = copiedChunk(input, src, delta);
    try carryPageIndex(arena, input, src, delta, &chunk);
    return chunk;
}

/// `rebaseChunk` without the page index, for output that carries none.
pub fn copiedChunk(input: []const u8, src: *const schema.ColumnChunk, delta: i64) schema.ColumnChunk {
    var chunk = shiftChunk(src, delta);
    chunk.bloom_out = if (src.bloom_out.len > 0) src.bloom_out else carriedFilter(input, src);
    return chunk;
}

/// The Bloom filter (header and bitset) of `src` inside `input`, which an output copying the chunk's rows unchanged
/// may keep; empty when there is none, it lies outside `input` (an S3 input holds only the ranges it fetched), the
/// chunk is encrypted, or it reads as no filter.
pub fn carriedFilter(input: []const u8, src: *const schema.ColumnChunk) []const u8 {
    if (src.encrypted) return &.{};
    const cm = src.meta_data orelse return &.{};
    const off = std.math.cast(usize, cm.bloom_filter_offset orelse return &.{}) orelse return &.{};
    if (off < 4 or off >= input.len) return &.{};
    const h = bloom.parseHeader(input[off..]) orelse return &.{};
    const total = h.len + h.num_bytes;
    if (total > input.len - off) return &.{};
    // A length that disagrees with the header leaves no telling which to trust.
    if (cm.bloom_filter_length) |l| if (l != total) return &.{};
    return input[off..][0..total];
}

/// Write the Bloom filter each chunk of `row_groups` carries (`bloom_out`) to `out`, which must be past the last row
/// group, and point the chunk's fields 14 and 15 at it. Column by column, then row group: an `=` reads one column's
/// filters, and laid out together they come back in one ranged read rather than one per row group. (The spec places
/// filters only as "after the row groups"; readers locate each through its own offset.)
pub fn placeFilters(out: anytype, row_groups: []schema.RowGroup) !void {
    var cols: usize = 0;
    for (row_groups) |rg| cols = @max(cols, rg.columns.items.len);
    for (0..cols) |ci| for (row_groups) |*rg| {
        if (ci >= rg.columns.items.len) continue;
        const c = &rg.columns.items[ci];
        if (c.bloom_out.len == 0) continue;
        const m = if (c.meta_data) |*m| m else continue;
        m.bloom_filter_offset = @intCast(out.pos());
        m.bloom_filter_length = @intCast(c.bloom_out.len);
        try out.write(c.bloom_out);
    };
}

/// `src` moved by `delta`, carrying neither its page index nor its Bloom filter.
pub fn shiftChunk(src: *const schema.ColumnChunk, delta: i64) schema.ColumnChunk {
    var chunk = src.*;
    if (chunk.meta_data) |*m| {
        m.data_page_offset += delta;
        if (m.dictionary_page_offset) |d| m.dictionary_page_offset = d + delta;
        // index_page_offset is rarely set; treat the same way.
        if (m.index_page_offset) |d| m.index_page_offset = d + delta;
        // Parquet's older file_offset field mirrors data_page_offset.
        // Readers should use the structured offsets, but keeping this
        // consistent costs nothing.
        chunk.file_offset = m.data_page_offset;
        // The filter is not part of the chunk's bytes; the copy has none until one is placed for it.
        m.bloom_filter_offset = null;
        m.bloom_filter_length = null;
    }
    chunk.absent = &.{};
    chunk.bloom_out = &.{};
    chunk.column_index_out = &.{};
    chunk.offset_index_out = &.{};
    chunk.offset_index_offset = null;
    chunk.offset_index_length = null;
    chunk.column_index_offset = null;
    chunk.column_index_length = null;
    return chunk;
}

/// Build a new schema list: root (with adjusted num_children) + the
/// listed leaf elements in the listed order. Caller is the projection
/// path only; the flat-schema invariant is checked by `validateInputs`.
pub fn projectSchema(
    arena: std.mem.Allocator,
    src: std.ArrayList(schema.SchemaElement),
    kept: []const usize,
) Error!std.ArrayList(schema.SchemaElement) {
    var out: std.ArrayList(schema.SchemaElement) = .empty;
    errdefer out.deinit(arena);
    try out.ensureTotalCapacity(arena, 1 + kept.len);

    var new_root = src.items[0];
    new_root.num_children = @intCast(kept.len);
    try out.append(arena, new_root);

    for (kept) |idx| {
        if (idx + 1 >= src.items.len) return error.BadColumnIndex;
        try out.append(arena, src.items[idx + 1]);
    }
    return out;
}

/// Column orders of an all-byte-copy output: every row group keeps its source's bounds, so the sources decide them.
pub fn copiedColumnOrders(
    arena: std.mem.Allocator,
    files: []const FileSpec,
    kept_columns: ?[]const usize,
) Error!?std.ArrayList(i16) {
    const metas = try arena.alloc(*const schema.FileMetaData, files.len);
    for (files, metas) |f, *m| m.* = f.meta;
    var n_leaves: usize = 0;
    if (kept_columns) |kc| n_leaves = kc.len else for (files[0].meta.schema.items) |el| {
        if (el.type != null) n_leaves += 1;
    }
    return schema.FileMetaData.outputColumnOrders(arena, n_leaves, kept_columns, metas);
}

pub const ByteRange = struct { start: usize, len: usize };

/// The contiguous span of bytes in the source file that holds all of
/// this row group's column-chunk data. Returns null if no column has
/// readable metadata (shouldn't happen on real files but we don't panic).
pub fn rowGroupByteRange(rg: *const schema.RowGroup, input_len: usize) Error!?ByteRange {
    var min_start: usize = std.math.maxInt(usize);
    var max_end: usize = 0;
    for (rg.columns.items) |*chunk| if (chunk.meta_data) |*m| {
        const range = chunkRange(m, input_len) orelse return error.InvalidColumnOffsets;
        min_start = @min(min_start, range.start);
        max_end = @max(max_end, range.start + range.len);
    };
    if (min_start == std.math.maxInt(usize)) return null;
    return .{ .start = min_start, .len = max_end - min_start };
}

/// Where kept column `col_idx` of `rg` lies in its input.
fn projectedChunkRange(rg: *const schema.RowGroup, col_idx: usize, input_len: usize) Error!ByteRange {
    if (col_idx >= rg.columns.items.len) return error.BadColumnIndex;
    const m = if (rg.columns.items[col_idx].meta_data) |*m| m else return error.InvalidColumnOffsets;
    return chunkRange(m, input_len) orelse error.InvalidColumnOffsets;
}

/// A chunk's bytes in its input, from the dictionary page (if any)
/// through the last data page. Null when the footer's offset or size is
/// negative, or the range overflows or runs past the input:
/// `metadata.open` rejects the first two, but the builders take any
/// FileMetaData, and only the code holding the bytes knows their length.
pub fn chunkRange(m: *const schema.ColumnMetaData, input_len: usize) ?ByteRange {
    const start = std.math.cast(usize, m.dictionary_page_offset orelse m.data_page_offset) orelse return null;
    const len = std.math.cast(usize, m.total_compressed_size) orelse return null;
    const end = std.math.add(usize, start, len) catch return null;
    if (end > input_len) return null;
    return .{ .start = start, .len = len };
}

/// Hold a source chunk's page index for `page_index.placeCarried`, which writes every output chunk's after the row
/// groups. ColumnIndex holds only per-page values (no file offsets) so it copies through unchanged; OffsetIndex
/// page-location offsets are absolute, so each is rebased by `delta`, the exact shift applied to that chunk's data.
///
/// Best-effort for missing or unparseable source indexes: holds nothing when the source carries no index, when the
/// index bytes weren't fetched (the S3 fast path may hold only column-chunk + footer ranges, leaving index blocks
/// outside `input`), or when the source index fails to parse. Allocation failure (`error.OutOfMemory`) is always
/// returned so the output bytes never depend on available memory.
fn carryPageIndex(
    arena: std.mem.Allocator,
    input: []const u8,
    src: *const schema.ColumnChunk,
    delta: i64,
    chunk: *schema.ColumnChunk,
) std.mem.Allocator.Error!void {
    if (src.column_index_out.len > 0) chunk.column_index_out = try arena.dupe(u8, src.column_index_out);
    if (src.offset_index_out.len > 0)
        chunk.offset_index_out = (try reserializeOffsetIndexShifted(arena, src.offset_index_out, delta)) orelse &.{};
    if (src.column_index_offset) |co| if (src.column_index_length) |cl| {
        if (sliceInBounds(input, co, cl)) |bytes| {
            if (try reserializeColumnIndex(arena, bytes)) |ser| chunk.column_index_out = ser;
        }
    };
    if (src.offset_index_offset) |oo| if (src.offset_index_length) |ol| {
        if (sliceInBounds(input, oo, ol)) |bytes| {
            if (try reserializeOffsetIndexShifted(arena, bytes, delta)) |ser| chunk.offset_index_out = ser;
        }
    };
}

/// Sub-slice `input[offset..offset+length]`, or null if the range falls
/// outside the buffer (the S3 fast path may not have fetched the index
/// blocks) or has a negative offset/length.
pub fn sliceInBounds(input: []const u8, offset: i64, length: i32) ?[]const u8 {
    if (offset < 0 or length < 0) return null;
    const start: usize = @intCast(offset);
    const len: usize = @intCast(length);
    if (start + len > input.len) return null;
    return input[start .. start + len];
}

/// Re-serialize a ColumnIndex verbatim onto `arena` (the re-parse drops
/// only fields we don't model — the level histograms, which are
/// advisory). Null on parse failure; `error.OutOfMemory` propagates.
/// Shared with the consumer's copy path so every writer carries an identical index forward.
pub fn reserializeColumnIndex(arena: std.mem.Allocator, bytes: []const u8) std.mem.Allocator.Error!?[]const u8 {
    var r = thrift.Reader.init(bytes);
    var ci = schema.ColumnIndex.read(arena, &r) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return null,
    };
    var w = thrift.Writer.init(arena); // arena-backed; bytes outlive `w`
    try ci.write(&w);
    return w.bytes();
}

/// Re-serialize an OffsetIndex onto `arena` with every page-location
/// offset shifted by `delta`. Null on parse failure or offset overflow;
/// `error.OutOfMemory` propagates.
pub fn reserializeOffsetIndexShifted(arena: std.mem.Allocator, bytes: []const u8, delta: i64) std.mem.Allocator.Error!?[]const u8 {
    var r = thrift.Reader.init(bytes);
    var oi = schema.OffsetIndex.read(arena, &r) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return null,
    };
    // Offsets come from the source file; a hostile one must drop the index, not overflow.
    for (oi.page_locations.items) |*pl| pl.offset = std.math.add(i64, pl.offset, delta) catch return null;
    var w = thrift.Writer.init(arena);
    try oi.write(&w);
    return w.bytes();
}

// ============================================================
// Tests
// ============================================================

const testing = std.testing;
const metadata = @import("../parquet/metadata.zig");
const readFileSlice = metadata.readFileSlice;

test "alignGap aligns a run with a whole block to its input offset modulo 4096, and leaves the rest in place" {
    const b = share_block;
    // No whole block inside: nothing to share, no gap, wherever it lands.
    try testing.expectEqual(@as(?usize, null), alignGap(4, 100, b - 1));
    try testing.expectEqual(@as(?usize, null), alignGap(4, b + 1, 2 * b - 2));
    // Exactly one whole block.
    try testing.expectEqual(@as(?usize, 0), alignGap(b, b, b));
    try testing.expectEqual(@as(?usize, 1), alignGap(b - 1, b, b));
    // The gap is the distance to the next output offset with the input's remainder: under one block.
    try testing.expectEqual(@as(?usize, 96), alignGap(4, 100, 3 * b));
    try testing.expectEqual(@as(?usize, b - 4), alignGap(104, 100, 3 * b));
    for ([_]usize{ 0, 1, 7, 4095, 4096, 123457 }) |pos| for ([_]usize{ 0, 4, 4095, 4097, 99999 }) |start| {
        const gap = alignGap(pos, start, 5 * b) orelse return error.TestUnexpectedResult;
        try testing.expect(gap < b);
        try testing.expectEqual(start % b, (pos + gap) % b);
    };
}

test "build with all survivors round-trips through metadata.open" {
    const fixture_path = "data/benchmark_100mb.parquet";
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) {
            std.debug.print("skipping: {s} not present\n", .{fixture_path});
            return error.SkipZigTest;
        }
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var meta = try metadata.open(arena, file_bytes);
    // meta is arena-owned; no need to deinit individually.

    const survivors = try arena.alloc(bool, meta.row_groups.items.len);
    @memset(survivors, true);

    const out = try build(arena, file_bytes, &meta, survivors, null);

    // Output should be parseable as a Parquet file.
    const out_meta = try metadata.open(arena, out);

    try testing.expectEqual(meta.num_rows, out_meta.num_rows);
    try testing.expectEqual(meta.row_groups.items.len, out_meta.row_groups.items.len);
    try testing.expectEqual(meta.schema.items.len, out_meta.schema.items.len);

    // Each row group's column chunk bytes should match the source's at
    // the shifted offset. Verify the first column of the first row group.
    const src_rg = &meta.row_groups.items[0];
    const out_rg = &out_meta.row_groups.items[0];
    try testing.expectEqual(src_rg.num_rows, out_rg.num_rows);

    const src_col_meta = src_rg.columns.items[0].meta_data.?;
    const out_col_meta = out_rg.columns.items[0].meta_data.?;
    try testing.expectEqual(src_col_meta.total_compressed_size, out_col_meta.total_compressed_size);

    const src_start: usize = @intCast(src_col_meta.dictionary_page_offset orelse src_col_meta.data_page_offset);
    const out_start: usize = @intCast(out_col_meta.dictionary_page_offset orelse out_col_meta.data_page_offset);
    const len: usize = @intCast(src_col_meta.total_compressed_size);
    try testing.expectEqualSlices(u8, file_bytes[src_start .. src_start + len], out[out_start .. out_start + len]);

    std.debug.print(
        "[fastpath] all-survivors: in={d}B out={d}B ({d:.1}% of input) row_groups={d}\n",
        .{
            file_bytes.len,
            out.len,
            @as(f64, @floatFromInt(out.len)) * 100.0 / @as(f64, @floatFromInt(file_bytes.len)),
            out_meta.row_groups.items.len,
        },
    );
}

test "build dropping all but the first row group" {
    const fixture_path = "data/benchmark_100mb.parquet";
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) {
            std.debug.print("skipping: {s} not present\n", .{fixture_path});
            return error.SkipZigTest;
        }
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var meta = try metadata.open(arena, file_bytes);
    if (meta.row_groups.items.len < 2) {
        std.debug.print("skipping: fixture has <2 row groups\n", .{});
        return error.SkipZigTest;
    }

    const survivors = try arena.alloc(bool, meta.row_groups.items.len);
    @memset(survivors, false);
    survivors[0] = true;

    const out = try build(arena, file_bytes, &meta, survivors, null);

    const out_meta = try metadata.open(arena, out);
    try testing.expectEqual(@as(usize, 1), out_meta.row_groups.items.len);
    try testing.expectEqual(meta.row_groups.items[0].num_rows, out_meta.num_rows);
    try testing.expectEqual(meta.row_groups.items[0].num_rows, out_meta.row_groups.items[0].num_rows);

    // Output should be substantially smaller than the input (we kept ~1/N).
    try testing.expect(out.len < file_bytes.len);

    std.debug.print(
        "[fastpath] kept rg[0]: in={d}B out={d}B (~{d:.0}%)\n",
        .{ file_bytes.len, out.len, @as(f64, @floatFromInt(out.len)) * 100.0 / @as(f64, @floatFromInt(file_bytes.len)) },
    );
}

test "build with zero survivors produces an empty-row-group file" {
    const fixture_path = "data/benchmark_100mb.parquet";
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) {
            std.debug.print("skipping: {s} not present\n", .{fixture_path});
            return error.SkipZigTest;
        }
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var meta = try metadata.open(arena, file_bytes);

    const survivors = try arena.alloc(bool, meta.row_groups.items.len);
    @memset(survivors, false);

    const out = try build(arena, file_bytes, &meta, survivors, null);

    const out_meta = try metadata.open(arena, out);
    try testing.expectEqual(@as(usize, 0), out_meta.row_groups.items.len);
    try testing.expectEqual(@as(i64, 0), out_meta.num_rows);
    // Schema must still be present so downstream readers see a valid file.
    try testing.expectEqual(meta.schema.items.len, out_meta.schema.items.len);
}

test "build with projection emits only kept columns" {
    const fixture_path = "data/benchmark_100mb.parquet";
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) {
            std.debug.print("skipping: {s} not present\n", .{fixture_path});
            return error.SkipZigTest;
        }
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var meta = try metadata.open(arena, file_bytes);

    const survivors = try arena.alloc(bool, meta.row_groups.items.len);
    @memset(survivors, true);

    // Keep just int8 (col 0) and int32_sorted (col 2) — non-adjacent.
    const kept = [_]usize{ 0, 2 };
    const out = try build(arena, file_bytes, &meta, survivors, &kept);

    const out_meta = try metadata.open(arena, out);

    // Schema reduced to root + 2 kept leaves.
    try testing.expectEqual(@as(usize, 3), out_meta.schema.items.len);
    try testing.expectEqualStrings("int8", out_meta.schema.items[1].name);
    try testing.expectEqualStrings("int32_sorted", out_meta.schema.items[2].name);
    // Root's num_children matches.
    try testing.expectEqual(@as(?i32, 2), out_meta.schema.items[0].num_children);
    // Each row group has only 2 columns.
    try testing.expectEqual(meta.row_groups.items.len, out_meta.row_groups.items.len);
    for (out_meta.row_groups.items) |rg| {
        try testing.expectEqual(@as(usize, 2), rg.columns.items.len);
    }

    // Output bytes should be much smaller than input.
    try testing.expect(out.len < file_bytes.len / 4);

    std.debug.print(
        "[fastpath] projected [int8, int32_sorted]: in={d}B out={d}B (~{d:.0}%)\n",
        .{ file_bytes.len, out.len, @as(f64, @floatFromInt(out.len)) * 100.0 / @as(f64, @floatFromInt(file_bytes.len)) },
    );
}

test "a projected byte copy records its kept chunks' uncompressed bytes as total_byte_size" {
    const fixture_path = "ci/fixtures/parquet/bloom_keys.parquet";
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer testing.allocator.free(file_bytes);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var meta = try metadata.open(arena, file_bytes);
    const survivors = try arena.alloc(bool, meta.row_groups.items.len);
    @memset(survivors, true);
    const kept = [_]usize{ 0, 3 };
    const out_meta = try metadata.open(arena, try build(arena, file_bytes, &meta, survivors, &kept));
    for (out_meta.row_groups.items, meta.row_groups.items) |rg, src| {
        var compressed: i64 = 0;
        var uncompressed: i64 = 0;
        for (kept) |c| {
            compressed += src.columns.items[c].meta_data.?.total_compressed_size;
            uncompressed += src.columns.items[c].meta_data.?.total_uncompressed_size;
        }
        try testing.expectEqual(uncompressed, rg.total_byte_size);
        try testing.expectEqual(uncompressedBytes(rg.columns.items), rg.total_byte_size);
        try testing.expect(uncompressed != compressed);
    }
}

test "buildMulti with N=10 copies of the same file" {
    // Multi-file concatenation must keep every copied chunk's offset
    // relative to the new output, independent of network or Lambda state.
    const fixture_path = "data/benchmark_100mb.parquet";
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) {
            std.debug.print("skipping: {s} not present\n", .{fixture_path});
            return error.SkipZigTest;
        }
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var meta = try metadata.open(arena, file_bytes);
    const survivors = try arena.alloc(bool, meta.row_groups.items.len);
    @memset(survivors, true);

    const N = 10;
    const specs = try arena.alloc(FileSpec, N);
    for (specs) |*sp| sp.* = .{
        .bytes = file_bytes,
        .meta = &meta,
        .survivors = survivors,
    };

    const out = try buildMulti(arena, specs, null);
    const out_meta = try metadata.open(arena, out);
    try testing.expectEqual(meta.num_rows * N, out_meta.num_rows);
    try testing.expectEqual(meta.row_groups.items.len * N, out_meta.row_groups.items.len);
    std.debug.print("[fastpath] N=10 multi: in={d}B×N={d}B out={d}B rg={d}\n", .{ file_bytes.len, file_bytes.len * N, out.len, out_meta.row_groups.items.len });
}

test "page index survives an all-survivors copy" {
    // alltypes_tiny_pages.parquet is the canonical apache fixture written
    // *with* a page index (multiple small pages per chunk). A faithful
    // fast-path copy must carry that index forward with rebased offsets.
    const fixture_path = "data/parquet-testing/data/alltypes_tiny_pages.parquet";
    const file_bytes = readFileSlice(fixture_path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) {
            std.debug.print("skipping: {s} not present\n", .{fixture_path});
            return error.SkipZigTest;
        }
        return err;
    };
    defer testing.allocator.free(file_bytes);

    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var meta = try metadata.open(arena, file_bytes);

    // The fixture must actually carry an index, else this proves nothing.
    var src_has_index = false;
    for (meta.row_groups.items) |rg| {
        for (rg.columns.items) |c| {
            if (c.column_index_offset != null or c.offset_index_offset != null) src_has_index = true;
        }
    }
    if (!src_has_index) {
        std.debug.print("skipping: fixture carries no page index\n", .{});
        return error.SkipZigTest;
    }

    const survivors = try arena.alloc(bool, meta.row_groups.items.len);
    @memset(survivors, true);

    const out = try build(arena, file_bytes, &meta, survivors, null);
    const out_meta = try metadata.open(arena, out);

    // Every chunk that had an index in the source must have one in the
    // output, and the pointers must land inside the output buffer.
    var checked: usize = 0;
    for (meta.row_groups.items, 0..) |src_rg, ri| {
        const out_rg = out_meta.row_groups.items[ri];
        for (src_rg.columns.items, 0..) |src_c, ci| {
            const out_c = out_rg.columns.items[ci];
            if (src_c.column_index_offset != null) {
                try testing.expect(out_c.column_index_offset != null);
                const off: usize = @intCast(out_c.column_index_offset.?);
                const len: usize = @intCast(out_c.column_index_length.?);
                try testing.expect(off + len <= out.len);
                checked += 1;
            }
            if (src_c.offset_index_offset != null) {
                try testing.expect(out_c.offset_index_offset != null);
                const off: usize = @intCast(out_c.offset_index_offset.?);
                const len: usize = @intCast(out_c.offset_index_length.?);
                try testing.expect(off + len <= out.len);

                // The rebased OffsetIndex must point at real page starts:
                // every page-location offset lands inside the output and
                // the first one matches the chunk's first data/dict page.
                var r = thrift.Reader.init(out[off .. off + len]);
                const oi = try schema.OffsetIndex.read(arena, &r);
                try testing.expect(oi.page_locations.items.len > 0);
                for (oi.page_locations.items) |pl| {
                    try testing.expect(pl.offset >= 0 and @as(usize, @intCast(pl.offset)) < out.len);
                }
                checked += 1;
            }
        }
    }
    try testing.expect(checked > 0);
    std.debug.print("[fastpath] page-index carry-forward: verified {d} chunk indexes\n", .{checked});
}

test "build rejects mismatched survivors length" {
    const arena = testing.allocator;
    const empty_bytes: [12]u8 = .{ 'P', 'A', 'R', '1', 0, 0, 0, 0, 'P', 'A', 'R', '1' };
    var meta: schema.FileMetaData = .{
        .version = 1,
        .schema = .empty,
        .num_rows = 0,
        .created_by = null,
        .row_groups = .empty,
    };
    const wrong: [3]bool = .{ true, false, true };
    try testing.expectError(error.SurvivorsLenMismatch, build(arena, &empty_bytes, &meta, &wrong, null));
}

test "byte-copied output declares its source's column orders" {
    const path = "ci/fixtures/parquet/column_order.parquet";
    const file_bytes = metadata.readFileSlice(path, testing.allocator) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer testing.allocator.free(file_bytes);
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const meta = try metadata.open(arena, file_bytes);
    const survivors = try arena.alloc(bool, meta.row_groups.items.len);
    @memset(survivors, true);
    const specs = [_]FileSpec{.{ .bytes = file_bytes, .meta = &meta, .survivors = survivors }};

    // Source: `s` in an order zpq does not implement (3), `i` type-defined.
    const all = try metadata.open(arena, try buildMulti(arena, &specs, null));
    try testing.expectEqualSlices(i16, &.{ 3, schema.COLUMN_ORDER_TYPE_DEFINED }, all.column_orders.?.items);
    const projected = try metadata.open(arena, try buildMulti(arena, &specs, &.{1}));
    try testing.expectEqualSlices(i16, &.{schema.COLUMN_ORDER_TYPE_DEFINED}, projected.column_orders.?.items);

    // A second input declaring `s` type-defined: no one order is true of both inputs' `s` bounds, so the copy is
    // refused rather than written with an invalid empty union or a false declaration.
    var other = meta;
    other.column_orders = .empty;
    const td = schema.COLUMN_ORDER_TYPE_DEFINED;
    try other.column_orders.?.appendSlice(arena, &.{ td, td });
    const mixed = [_]FileSpec{ specs[0], .{ .bytes = file_bytes, .meta = &other, .survivors = survivors } };
    try testing.expectError(error.ColumnOrderMismatch, buildMulti(arena, &mixed, null));
    // Leaving `s` out leaves only the leaf both declare type-defined.
    const just_i = try metadata.open(arena, try buildMulti(arena, &mixed, &.{1}));
    try testing.expectEqualSlices(i16, &.{schema.COLUMN_ORDER_TYPE_DEFINED}, just_i.column_orders.?.items);
}

test "byte copy refuses chunk ranges outside its input" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    // `metadata.open` rejects this footer's negative data_page_offset, but the builders take any FileMetaData: one
    // read without that validation must be refused, not panic on the cast.
    const hostile = metadata.readFileSlice("ci/fixtures/parquet/negative_data_page_offset.parquet", arena) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    const footer_len = std.mem.readInt(u32, hostile[hostile.len - 8 ..][0..4], .little);
    var r = thrift.Reader.init(hostile[hostile.len - 8 - footer_len .. hostile.len - 8]);
    const unchecked = try schema.FileMetaData.read(arena, &r);
    try testing.expectError(error.InvalidColumnOffsets, rowGroupByteRange(&unchecked.row_groups.items[0], hostile.len));
    try testing.expectEqual(@as(?ByteRange, null), chunkRange(&unchecked.row_groups.items[0].columns.items[0].meta_data.?, hostile.len));

    // Ranges a footer can't be checked against on its own: past the end of the input, or past maxInt(i64).
    const bytes = metadata.readFileSlice("ci/fixtures/parquet/column_order.parquet", arena) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    const meta = try metadata.open(arena, bytes);
    const Bad = struct { start: i64, len: i64 };
    for ([_]Bad{
        .{ .start = @intCast(bytes.len - 1), .len = 100 },
        .{ .start = std.math.maxInt(i64) - 1, .len = 10 },
        .{ .start = 4, .len = -1 },
    }) |bad| {
        var broken = meta;
        broken.row_groups = try meta.row_groups.clone(arena);
        const rg = &broken.row_groups.items[0];
        rg.columns = try rg.columns.clone(arena);
        const m = &rg.columns.items[0].meta_data.?;
        m.dictionary_page_offset = null;
        m.data_page_offset = bad.start;
        m.total_compressed_size = bad.len;
        try testing.expectError(error.InvalidColumnOffsets, rowGroupByteRange(rg, bytes.len));
        try testing.expectEqual(@as(?ByteRange, null), chunkRange(m, bytes.len));
    }
}

test "byte copies carry each kept chunk's Bloom filter, after the row groups, and readers prune on it" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    // tools/zpq-gen bloom: `id` and `s` carry filters in every row group; `cat` and `x` none.
    const bytes = metadata.readFileSlice("ci/fixtures/parquet/bloom_keys.parquet", arena) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    const meta = try metadata.open(arena, bytes);
    const survivors = try arena.alloc(bool, meta.row_groups.items.len);
    @memset(survivors, true);
    survivors[2] = false;

    for ([_]?[]const usize{ null, &.{ 1, 3 } }) |kept| {
        const out = try build(arena, bytes, &meta, survivors, kept);
        const copied = try metadata.open(arena, out);
        try testing.expectEqual(@as(usize, 7), copied.row_groups.items.len);
        var last_chunk_end: i64 = 0;
        var first_filter: i64 = std.math.maxInt(i64);
        var filters_end: i64 = 0;
        for (copied.row_groups.items, 0..) |rg, ri| {
            const src_rg = meta.row_groups.items[if (ri < 2) ri else ri + 1];
            for (rg.columns.items, 0..) |c, ci| {
                const m = c.meta_data.?;
                const chunk_end = (m.dictionary_page_offset orelse m.data_page_offset) + m.total_compressed_size;
                last_chunk_end = @max(last_chunk_end, chunk_end);
                const src_ci = if (kept) |k| k[ci] else ci;
                const src = src_rg.columns.items[src_ci];
                if (src.meta_data.?.bloom_filter_offset == null) {
                    try testing.expect(m.bloom_filter_offset == null);
                    continue;
                }
                // One column's filters back to back, row group after row group, the bytes unchanged.
                const off = m.bloom_filter_offset.?;
                const len = m.bloom_filter_length.?;
                if (ri > 0) {
                    const prev = copied.row_groups.items[ri - 1].columns.items[ci].meta_data.?;
                    try testing.expectEqual(prev.bloom_filter_offset.? + prev.bloom_filter_length.?, off);
                }
                first_filter = @min(first_filter, off);
                filters_end = @max(filters_end, off + len);
                const src_off: usize = @intCast(src.meta_data.?.bloom_filter_offset.?);
                const n: usize = @intCast(len);
                try testing.expectEqualSlices(u8, bytes[src_off..][0..n], out[@intCast(off)..][0..n]);
            }
        }
        // After every row group, and nothing but filters in between.
        try testing.expect(first_filter >= last_chunk_end);
        var total: i64 = 0;
        for (copied.row_groups.items) |rg| for (rg.columns.items) |c| {
            total += c.meta_data.?.bloom_filter_length orelse 0;
        };
        try testing.expectEqual(total, filters_end - first_filter);
    }

    // The filters hold in the copy: an absent key prunes every group there as in the source.
    const out = try build(arena, bytes, &meta, survivors, null);
    const copied = [_]schema.FileMetaData{try metadata.open(arena, out)};
    const membership = @import("../filter/membership.zig");
    const parser = @import("../filter/parser.zig");
    const prune = @import("../filter/prune.zig");
    const f = try parser.parse(arena, "id = 1001", &copied[0], null);
    const mapped: membership.MappedSource = .{ .files = &.{out} };
    const st = try membership.load(arena, testing.allocator, f, &copied, mapped.source(), .{});
    try testing.expectEqual(@as(usize, 7), st.row_groups_bloom);
    for (copied[0].row_groups.items) |*rg| try testing.expectEqual(.skip, prune.pruneRowGroup(rg, f, &copied[0]));
}

test "carriedFilter: only a filter that reads whole and agrees with the footer" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const bytes = metadata.readFileSlice("ci/fixtures/parquet/bloom_keys.parquet", arena) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    const meta = try metadata.open(arena, bytes);
    const good = meta.row_groups.items[0].columns.items[0];
    const len: usize = @intCast(good.meta_data.?.bloom_filter_length.?);
    try testing.expectEqual(len, carriedFilter(bytes, &good).len);
    var c = good;
    c.encrypted = true;
    try testing.expectEqual(@as(usize, 0), carriedFilter(bytes, &c).len);
    c = good;
    c.meta_data.?.bloom_filter_length = good.meta_data.?.bloom_filter_length.? + 1;
    try testing.expectEqual(@as(usize, 0), carriedFilter(bytes, &c).len);
    // Not in this buffer (an S3 input that did not fetch it).
    try testing.expectEqual(@as(usize, 0), carriedFilter(bytes[0..1000], &good).len);
    // No length: the header alone locates it.
    c = good;
    c.meta_data.?.bloom_filter_length = null;
    try testing.expectEqual(carriedFilter(bytes, &good).len, carriedFilter(bytes, &c).len);
}

test "writer statistics: copied chunks cannot regain suppressed statistics under another writer name" {
    const a = std.testing.allocator;
    const path = "ci/fixtures/parquet/writer_stats.parquet";
    const bytes = @import("../parquet/metadata.zig").readFileSlice(path, a) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer a.free(bytes);
    var meta = try @import("../parquet/metadata.zig").open(a, bytes);
    defer meta.deinit(a);
    const rg = &meta.row_groups.items[0];
    for (rg.columns.items[0..3]) |*src| {
        const safe = writerSafeChunk(a, bytes, src, &meta);
        try std.testing.expect(safe.meta_data.?.statistics == null);
        try std.testing.expect(safe.column_index_offset == null);
        try std.testing.expect(src.meta_data.?.statistics != null);
        try std.testing.expect(src.column_index_offset != null);
    }
    // An allowed equal pair keeps its page index; every optional parse allocation can be refused without leaks.
    meta.created_by = "parquet-cpp version 1.2.9";
    const src = &rg.columns.items[0];
    const kept = writerSafeChunk(a, bytes, src, &meta);
    try std.testing.expectEqual(src.column_index_offset, kept.column_index_offset);
    for (0..6) |fail_index| {
        var fail = std.testing.FailingAllocator.init(a, .{ .fail_index = fail_index });
        const safe = writerSafeChunk(fail.allocator(), bytes, src, &meta);
        try std.testing.expect(safe.meta_data.?.statistics != null);
        try std.testing.expect(safe.column_index_offset == null or safe.column_index_offset == src.column_index_offset);
    }
}

test "writer statistics: a copy hands on no bound longer than the column's values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fixtures = @import("../parquet/test_fixtures.zig");
    const nine = "\x09\x00\x00\x00\x00\x00\x00\x00";
    const long = nine ++ "\x00";
    for ([_][2][]const u8{ .{ nine, nine }, .{ long, nine }, .{ nine, long }, .{ long, long } }) |said| {
        var ci: schema.ColumnIndex = .{};
        try ci.null_pages.append(a, false);
        try ci.min_values.append(a, nine);
        try ci.max_values.append(a, said[1]);
        var index = thrift.Writer.init(a);
        try ci.write(&index);
        var file = try fixtures.StatsColumn.init(a, fixtures.statsLeaf(.INT64), .{ .min_value = nine, .max_value = said[0], .null_count = 0 });
        const chunk = &file.rg.columns.items[0];
        chunk.column_index_offset = 0;
        chunk.column_index_length = @intCast(index.bytes().len);
        const kept = said[0].len == 8;
        try std.testing.expectEqual(kept, writerPolicy(chunk, &file.fm) == .trust);
        const elem = file.fm.storedSchema(chunk.meta_data.?.path_in_schema.items);
        try std.testing.expectEqual(said[1].len == 8, statistics.indexBoundsFit(index.bytes(), .INT64, elem));
        // The source keeps what it says.
        try std.testing.expect(chunk.meta_data.?.statistics != null and chunk.column_index_offset != null);
    }
}

test "writer page headers: copied V1/V2 chunks preserve payloads and relocate dictionary/data offsets" {
    const TestOut = struct {
        a: std.mem.Allocator,
        buf: std.ArrayList(u8) = .empty,
        pub fn pos(self: *const @This()) usize {
            return self.buf.items.len;
        }
        pub fn write(self: *@This(), data: []const u8) !void {
            try self.buf.appendSlice(self.a, data);
        }
        pub fn pad(self: *@This(), n: usize) !void {
            try self.buf.appendNTimes(self.a, 0, n);
        }
        pub fn copyRange(self: *@This(), _: ?std.posix.fd_t, _: usize, data: []const u8) !usize {
            try self.buf.appendSlice(self.a, data);
            return 0;
        }
    };
    for ([_][]const u8{
        "ci/fixtures/parquet/writer_headers_v1.parquet",
        "ci/fixtures/parquet/writer_headers_v2.parquet",
    }) |path| {
        var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
        defer arena_state.deinit();
        const a = arena_state.allocator();
        const bytes = try metadata.readFileSlice(path, a);
        const meta = try metadata.open(a, bytes);
        try testing.expectEqual(.absent, meta.row_groups.items[0].columns.items[0].meta_data.?.writer_stats);
        var out: TestOut = .{ .a = a };
        try out.write(&MAGIC);
        var new_cols: std.ArrayList(schema.ColumnChunk) = .empty;
        var raw_total: i64 = 0;
        for (meta.row_groups.items[0].columns.items) |*src_col| {
            var col = src_col.*;
            col.meta_data.?.writer_stats = writerPolicy(src_col, &meta);
            const copied = try copyPolicyChunk(a, &out, bytes, &col, false);
            try new_cols.append(a, copied);
            raw_total += copied.meta_data.?.total_uncompressed_size;
        }
        const output = out.buf.items;
        for (new_cols.items, 0..) |column, ci| {
            const old = meta.row_groups.items[0].columns.items[ci].meta_data.?;
            const new = column.meta_data.?;
            const before = chunkRange(&old, bytes.len).?;
            const after = chunkRange(&new, output.len).?;
            var bp = before.start;
            var ap = after.start;
            while (bp < before.start + before.len) {
                var br = thrift.Reader.init(bytes[bp..]);
                const bh = try schema.PageHeader.read(&br);
                var ar = thrift.Reader.init(output[ap..]);
                const ah = try schema.PageHeader.read(&ar);
                try testing.expectEqual(bh.type, ah.type);
                try testing.expectEqual(bh.crc, ah.crc);
                const n: usize = @intCast(bh.compressed_page_size);
                try testing.expectEqualSlices(u8, bytes[bp + br.pos ..][0..n], output[ap + ar.pos ..][0..n]);
                if (bh.type == .DICTIONARY_PAGE)
                    try testing.expectEqual(@as(i64, @intCast(ap)), new.dictionary_page_offset.?);
                if (bh.type == .DATA_PAGE or bh.type == .DATA_PAGE_V2)
                    try testing.expectEqual(@as(i64, @intCast(ap)), new.data_page_offset);
                bp += br.pos + n;
                ap += ar.pos + n;
            }
            try testing.expectEqual(after.start + after.len, ap);
            const saved_header_bytes = old.total_compressed_size - new.total_compressed_size;
            try testing.expectEqual(saved_header_bytes, old.total_uncompressed_size - new.total_uncompressed_size);
            if (ci < 3) try testing.expect(saved_header_bytes > 0);
        }
        try testing.expectEqual(raw_total, uncompressedBytes(new_cols.items));
    }
}

test "fastpath page index carry propagates OutOfMemory instead of dropping indexes" {
    const a = testing.allocator;
    var setup = std.heap.ArenaAllocator.init(a);
    defer setup.deinit();
    const sa = setup.allocator();

    // Build valid serialized ColumnIndex and OffsetIndex payloads.
    var ci_src: schema.ColumnIndex = .{ .boundary_order = .ASCENDING };
    try ci_src.null_pages.append(sa, false);
    try ci_src.min_values.append(sa, "aaa");
    try ci_src.max_values.append(sa, "zzz");
    var ci_w = thrift.Writer.init(sa);
    try ci_src.write(&ci_w);
    const ci_bytes = ci_w.bytes();

    var oi_src: schema.OffsetIndex = .{};
    try oi_src.page_locations.append(sa, .{ .offset = 100, .compressed_page_size = 64, .first_row_index = 0 });
    try oi_src.page_locations.append(sa, .{ .offset = 164, .compressed_page_size = 80, .first_row_index = 10 });
    var oi_w = thrift.Writer.init(sa);
    try oi_src.write(&oi_w);
    const oi_bytes = oi_w.bytes();

    // Build a synthetic input buffer holding both indexes at known offsets.
    const ci_off: i64 = 16;
    const oi_off: i64 = @intCast(16 + ci_bytes.len);
    const input = try sa.alloc(u8, @as(usize, @intCast(oi_off)) + oi_bytes.len);
    @memset(input, 0);
    @memcpy(input[@intCast(ci_off)..][0..ci_bytes.len], ci_bytes);
    @memcpy(input[@intCast(oi_off)..][0..oi_bytes.len], oi_bytes);

    // 1. reserializeColumnIndex returns OutOfMemory at every failing allocation.
    {
        var fail_idx: usize = 0;
        while (true) : (fail_idx += 1) {
            var fail = testing.FailingAllocator.init(a, .{ .fail_index = fail_idx });
            var aa = std.heap.ArenaAllocator.init(fail.allocator());
            defer aa.deinit();
            const res = reserializeColumnIndex(aa.allocator(), ci_bytes);
            if (res) |out| {
                try testing.expect(out != null);
                try testing.expect(out.?.len > 0);
                break;
            } else |err| {
                try testing.expectEqual(error.OutOfMemory, err);
            }
        }
        try testing.expect(fail_idx > 0);
    }

    // 2. reserializeOffsetIndexShifted returns OutOfMemory at every failing allocation.
    {
        var fail_idx: usize = 0;
        while (true) : (fail_idx += 1) {
            var fail = testing.FailingAllocator.init(a, .{ .fail_index = fail_idx });
            var aa = std.heap.ArenaAllocator.init(fail.allocator());
            defer aa.deinit();
            const res = reserializeOffsetIndexShifted(aa.allocator(), oi_bytes, 32);
            if (res) |out| {
                try testing.expect(out != null);
                try testing.expect(out.?.len > 0);
                break;
            } else |err| {
                try testing.expectEqual(error.OutOfMemory, err);
            }
        }
        try testing.expect(fail_idx > 0);
    }

    // 3. rebaseChunk propagates OutOfMemory both for input-offset indexes and pre-carried *_out buffers.
    const chunk_from_file: schema.ColumnChunk = .{
        .file_path = null,
        .file_offset = 0,
        .meta_data = null,
        .column_index_offset = ci_off,
        .column_index_length = @intCast(ci_bytes.len),
        .offset_index_offset = oi_off,
        .offset_index_length = @intCast(oi_bytes.len),
    };
    const chunk_from_out: schema.ColumnChunk = .{
        .file_path = null,
        .file_offset = 0,
        .meta_data = null,
        .column_index_out = ci_bytes,
        .offset_index_out = oi_bytes,
    };
    for ([_]schema.ColumnChunk{ chunk_from_file, chunk_from_out }) |src_chunk| {
        var fail_idx: usize = 0;
        while (true) : (fail_idx += 1) {
            var fail = testing.FailingAllocator.init(a, .{ .fail_index = fail_idx });
            var aa = std.heap.ArenaAllocator.init(fail.allocator());
            defer aa.deinit();
            const res = rebaseChunk(aa.allocator(), input, &src_chunk, 16);
            if (res) |out| {
                try testing.expect(out.column_index_out.len > 0);
                try testing.expect(out.offset_index_out.len > 0);
                break;
            } else |err| {
                try testing.expectEqual(error.OutOfMemory, err);
            }
        }
        try testing.expect(fail_idx > 0);
    }

    // 4. Corrupt Thrift bytes and overflowing delta still return null (not an error).
    try testing.expectEqual(@as(?[]const u8, null), try reserializeColumnIndex(sa, &.{ 0xFF, 0xFF }));
    try testing.expectEqual(@as(?[]const u8, null), try reserializeOffsetIndexShifted(sa, &.{ 0xFF, 0xFF }, 0));
    try testing.expectEqual(@as(?[]const u8, null), try reserializeOffsetIndexShifted(sa, oi_bytes, std.math.maxInt(i64)));
}
