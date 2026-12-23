//! Streaming Parquet output sink implementing `contract.Sink`.
//!
//! Offers come in the order of the answer. Row groups are written to the output `Target` as soon as they
//! are ready, and all buffered tiles, footer metadata, and encoder scratch are charged to the attempt's
//! `Lease` (and freed on both `commit` and `abort`).
//!
//! - Tiles accumulate up to the target row-group size (clamped to the attempt's memory budget), encode
//!   directly to `Target`, and free their tile buffers immediately. See `Ends` for where a row group ends.
//! - A raw row group goes straight to `Target` without a copy of its compressed bytes. Tiles collected
//!   before it are written first, as a row group of their own.
//! - Seekable targets (`Target.reset != null`, e.g. a temp file) are `.staged`: `abort` frees buffers
//!   and the next `begin` performs a checked truncate+rewind to byte 0 before any write. Non-seekable
//!   targets (`Target.reset == null`, e.g. stdout) are `.irreversible`: `PAR1` is delayed until the first
//!   real write or empty `commit`, and retries close permanently before any external byte can escape.
const std = @import("std");
const C = @import("../contract.zig");
const rows = @import("../work/rows.zig");
const frame = @import("../../core/parquet/frame.zig");
const decimal = @import("../../core/parquet/decimal.zig");
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const fastpath = @import("../../core/writer/fastpath.zig");
const encoder = @import("../../core/writer/encoder.zig");
const recompress = @import("../../core/writer/recompress.zig");
const compression = @import("../../core/parquet/compression.zig");
const filter_eval = @import("../../core/filter/eval.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const column_mod = @import("../../core/parquet/column.zig");
const Allocator = std.mem.Allocator;

pub const parquet_rg_format = frame.format;
pub const RawRowGroup = frame.RawRowGroup;
pub const Element = schema.SchemaElement;
/// The file's schema, settled before the first row from the plan's names, types and nullability and from how the
/// sources store what passes through.
pub const Layout = struct {
    /// The root `schema`, and then what is in it, each group before its own.
    elements: []const schema.SchemaElement,
    /// Its columns, in order.
    leaves: []const Leaf,

    pub const Leaf = struct {
        /// Which slot of the answer it is, and which element.
        slot: usize,
        element: usize,
        path: []const []const u8,
        /// The slots that say whether the groups around it are there, from the outermost, for those that may not be.
        around: []const usize = &.{},
        nullable: bool,

        fn maxLevel(leaf: Leaf) u32 {
            return @intCast(leaf.around.len + @intFromBool(leaf.nullable));
        }

        /// The definition level in row `row`. A group that isn't there ends it, whatever is said of those inside.
        fn level(leaf: Leaf, tiles: *const rows.RowSet, row: usize) !u32 {
            for (leaf.around, 0..) |slot, n| if (tiles.value(slot, row) == null) return @intCast(n);
            if (tiles.value(leaf.slot, row) != null) return leaf.maxLevel();
            if (!leaf.nullable) return error.SchemaMismatch;
            return @intCast(leaf.around.len);
        }
    };
};
pub const default_rg_rows: usize = 122_880;
pub const default_rg_bytes: usize = 64 * 1024 * 1024;
const min_rg_bytes: usize = 64 * 1024;
/// About what a column's chunk leaves in memory for the footer.
const footer_bytes: usize = 1024;
/// How many rows are taken in between two looks at whether a row group may end.
const step = C.Lease.least_rows;
const magic: [4]u8 = .{ 'P', 'A', 'R', '1' };
const futex_io = std.Io.Threaded.global_single_threaded.io();

/// Where Parquet bytes are written. Providing `reset` makes the sink `.staged` (retryable after a
/// checked truncate+rewind at the next `begin`); leaving `reset == null` makes it `.irreversible`.
pub const Target = struct {
    ctx: *anyopaque,
    write: *const fn (*anyopaque, []const u8) anyerror!void,
    reset: ?*const fn (*anyopaque) anyerror!void = null,
};

pub const Options = struct {
    /// Requested output codec. Null keeps each raw-copied chunk's source codec and encodes tiles with SNAPPY.
    codec: ?schema.CompressionCodec = null,
    zstd: compression.ZstdPlan = .{},
};

pub const ParquetSink = struct {
    /// Non-null only for `ParquetSink.init(a, ...)` heap/memory-backed test instances.
    fallback_alloc: ?Allocator = null,
    out_schema: C.Schema,
    /// Fixed Parquet schema settled before the first row (immutable across attempts).
    layout: ?Layout = null,
    /// Writer options (`--codec`, etc.).
    options: Options = .{},
    /// External byte target when constructed via `initTarget`; null means use internal `mem_buf`.
    ext_target: ?Target = null,
    write_lock: std.Io.Mutex = .init,

    /// Attempt-scoped lease installed by `begin()` (null only in standalone unit tests that skip `drive.run`).
    lease: ?C.Lease = null,
    /// Configurable row-group flush thresholds (clamped by `lease.bytes` in `begin()`).
    rg_rows_limit: usize = default_rg_rows,
    rg_bytes_limit: usize = default_rg_bytes,
    effective_rg_bytes: usize = default_rg_bytes,

    /// Attempt-scoped allocations (all backed by `self.alloc()`, freed on BOTH `commit` and `abort`).
    footer_arena: ?std.heap.ArenaAllocator = null,
    out_elems: ?[]schema.SchemaElement = null,
    /// Settled along with them.
    leaves: []const Layout.Leaf = &.{},
    row_groups: std.ArrayList(schema.RowGroup) = .empty,
    cur_tiles: ?rows.RowSet = null,
    ends: Ends = .{},

    /// Per-attempt streaming state.
    bytes_written: usize = 0,
    total_rows: i64 = 0,
    header_written: bool = false,
    /// True once any external write has been attempted; cleared only after a successful `reset()`.
    dirty: bool = false,
    needs_reset: bool = false,

    /// Backing buffer for `ParquetSink.init(a, out_schema, layout)` (allocated on `fallback_alloc`, external to `Lease`).
    mem_buf: std.ArrayList(u8) = .empty,
    /// Final committed Parquet bytes (slice into `mem_buf` for `init()`, empty for `initTarget()`).
    committed: []const u8 = &.{},
    /// Count of raw row groups copied without decoding (for tests/diagnostics).
    raw_rgs_copied: usize = 0,
    /// Count of raw-copied column chunks whose pages were recompressed to `options.codec`.
    chunks_recompressed: usize = 0,
    /// Count of tile row groups encoded.
    tile_rgs_encoded: usize = 0,

    /// Streaming sink writing directly to `target` (stack-allocatable; zero heap allocation for the struct).
    pub fn initTarget(out_schema: C.Schema, layout: ?Layout, target: Target) ParquetSink {
        return .{
            .out_schema = out_schema,
            .layout = layout,
            .ext_target = target,
        };
    }

    /// Convenience heap-allocated memory-backed sink for tests (`committed` holds the final Parquet bytes).
    pub fn init(a: Allocator, out_schema: C.Schema, layout: ?Layout) !*ParquetSink {
        const self = try a.create(ParquetSink);
        self.* = .{
            .fallback_alloc = a,
            .out_schema = out_schema,
            .layout = layout,
        };
        return self;
    }

    pub fn deinit(self: *ParquetSink) void {
        self.freeAttemptState();
        if (self.fallback_alloc) |a| {
            self.mem_buf.deinit(a);
            a.destroy(self);
        }
    }

    pub fn sink(self: *ParquetSink) C.Sink {
        const has_reset = if (self.ext_target) |t| t.reset != null else true;
        return .{
            .ctx = self,
            .mode = if (has_reset) .staged else .irreversible,
            .begin = beginFn,
            .write = writeFn,
            .commit = commitFn,
            .abort = abortFn,
        };
    }

    fn alloc(self: *const ParquetSink) Allocator {
        if (self.lease) |l| return l.allocator;
        return self.fallback_alloc.?;
    }

    fn footerAllocator(self: *ParquetSink) Allocator {
        if (self.footer_arena == null) {
            self.footer_arena = std.heap.ArenaAllocator.init(self.alloc());
        }
        return self.footer_arena.?.allocator();
    }

    fn emitBytes(self: *ParquetSink, bytes: []const u8) !void {
        if (bytes.len == 0) return;
        self.dirty = true;
        if (self.ext_target) |t| {
            try t.write(t.ctx, bytes);
        } else {
            try self.mem_buf.appendSlice(self.fallback_alloc.?, bytes);
        }
        self.bytes_written += bytes.len;
    }

    fn resetTarget(self: *ParquetSink) !void {
        if (!self.needs_reset) return;
        if (self.ext_target) |t| {
            if (t.reset) |r| try r(t.ctx) else return error.ResetUnsupported;
        } else {
            self.mem_buf.clearRetainingCapacity();
        }
        self.dirty = false;
        self.needs_reset = false;
    }

    fn ensureHeader(self: *ParquetSink) !void {
        if (self.header_written) return;
        if (self.lease == null and self.needs_reset) try self.resetTarget();
        try self.emitBytes(&magic);
        self.header_written = true;
    }

    fn freeAttemptState(self: *ParquetSink) void {
        const a_opt: ?Allocator = if (self.lease) |l| l.allocator else self.fallback_alloc;
        if (a_opt) |a| {
            if (self.cur_tiles) |*t| t.deinit();
            self.cur_tiles = null;
            self.ends = .{};

            self.row_groups.deinit(a);
            self.row_groups = .empty;
        }
        if (self.footer_arena) |*fa| fa.deinit();
        self.footer_arena = null;
        self.out_elems = null;
        self.lease = null;
    }

    fn resolvedSchema(self: *ParquetSink) ![]schema.SchemaElement {
        if (self.out_elems) |elems| return elems;
        const fa = self.footerAllocator();
        const elems = if (self.layout) |lay|
            try frame.cloneSchema(fa, lay.elements)
        else built: {
            const flat = try flatLayout(fa, self.out_schema);
            self.leaves = flat.leaves;
            break :built @constCast(flat.elements);
        };
        if (self.layout) |lay| self.leaves = lay.leaves;
        self.out_elems = elems;
        return elems;
    }

    fn beginFn(ctx: *anyopaque, lease: C.Lease) anyerror!void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        self.write_lock.lockUncancelable(futex_io);
        defer self.write_lock.unlock(futex_io);

        self.freeAttemptState();
        self.lease = lease;
        self.bytes_written = 0;
        self.total_rows = 0;
        self.header_written = false;
        self.raw_rgs_copied = 0;
        self.chunks_recompressed = 0;
        self.tile_rgs_encoded = 0;
        self.committed = &.{};
        self.effective_rg_bytes = if (lease.bytes > 0 and lease.bytes < std.math.maxInt(usize))
            @min(self.rg_bytes_limit, @max(min_rg_bytes, lease.bytes / 4))
        else
            self.rg_bytes_limit;

        // Checked truncate+rewind before any write; failure stops publication. No external output here.
        try self.resetTarget();
    }

    fn writeFn(ctx: *anyopaque, offer: C.Offer) anyerror!void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        self.write_lock.lockUncancelable(futex_io);
        defer self.write_lock.unlock(futex_io);

        switch (offer) {
            .frame => |f| {
                if (f.rows == 0) return;
                if (!std.mem.eql(u8, f.format, frame.format)) return error.UnsupportedFrameFormat;
                const raw_ptr = f.metadata orelse return error.MissingFrameMetadata;
                const g: *const frame.RawRowGroup = @ptrCast(@alignCast(raw_ptr));
                try self.writeRowGroup(f, g);
            },
            .tile => |t| {
                if (t.columns.len != self.out_schema.len) return error.SchemaMismatch;
                try self.collect(t);
            },
        }
    }

    fn collect(self: *ParquetSink, t: C.Tile) !void {
        var lane: usize = 0;
        while (true) {
            if (self.cur_tiles == null) self.cur_tiles = try rows.RowSet.initSchema(self.alloc(), self.out_schema);
            const cur = &self.cur_tiles.?;
            const most = self.ends.look(cur.len, self.rg_rows_limit);
            if (try cur.appendSome(t.columns, t, &lane, most) < most) return;
            const bytes = estimatedRowSetBytes(cur, self.out_schema);
            const may = self.ends.pass(cur.len, bytes, self.rg_rows_limit, self.rg_bytes_limit, self.out_schema.len);
            if (may and (cur.len >= self.rg_rows_limit or bytes >= self.effective_rg_bytes)) try self.flushTiles();
        }
    }

    /// Write the rows collected so far as a row group.
    fn flushTiles(self: *ParquetSink) !void {
        const tiles = if (self.cur_tiles) |*tiles| tiles else return;
        try self.flushTileSet(tiles);
        tiles.deinit();
        self.cur_tiles = null;
        self.ends.rows = 0;
        self.ends.bytes = 0;
    }

    fn writeRowGroup(self: *ParquetSink, f: C.Frame, g: *const frame.RawRowGroup) !void {
        const out_elems = try self.resolvedSchema();
        // Reject raw frames whose physical+logical+repetition schema disagrees with the fixed output layout.
        try checkFrameSchema(g.meta.schema.items, self.out_schema, out_elems, self.leaves);
        try self.flushTiles();
        const fa = self.footerAllocator();

        // Pass 1: validate every column chunk's pages and prepare footer metadata BEFORE emitting any bytes.
        const src_cols = g.rg.columns.items;
        if (src_cols.len != self.leaves.len) return error.SchemaMismatch;
        for (src_cols) |*src_col| {
            _, const bytes = try chunkOf(f, g, src_col);
            try validateChunkPages(bytes);
            if (self.options.codec) |to| {
                const sm = src_col.meta_data orelse return error.InvalidColumnOffsets;
                if (sm.codec != to and bytes.len > 0 and !recompress.canDecompress(sm.codec)) {
                    return recompress.reportError(error.UnsupportedCodec, sm, to);
                }
            }
        }
        try self.row_groups.ensureUnusedCapacity(self.alloc(), 1);
        const rg_clone = try frame.cloneRowGroup(fa, g.rg);
        for (src_cols, rg_clone.columns.items, self.leaves) |*src_col, *dst_col, leaf| {
            const policy = fastpath.writerPolicy(src_col, g.meta);
            if (dst_col.meta_data) |*dm| {
                if (policy != .trust) {
                    if (dm.statistics) |st| {
                        const pair = if (st.min_value != null and st.max_value != null)
                            [2]?[]const u8{ st.min_value, st.max_value }
                        else
                            [2]?[]const u8{ st.min, st.max };
                        if (!policy.accepts(pair[0], pair[1])) dm.statistics = null;
                    }
                }
                const path = try fa.alloc([]const u8, leaf.path.len);
                for (path, leaf.path) |*to, name| to.* = try fa.dupe(u8, name);
                dm.path_in_schema = std.ArrayList([]const u8).fromOwnedSlice(path);
            }
        }

        // Pass 2: stream every chunk directly to the output target without buffering the row group in memory.
        try self.ensureHeader();
        var sink_out: SinkOut = .{ .sink = self };
        for (src_cols, rg_clone.columns.items) |*src_col, *dst_col| {
            const from, const bytes = try chunkOf(f, g, src_col);
            const sm = src_col.meta_data orelse return error.InvalidColumnOffsets;
            const policy = fastpath.writerPolicy(src_col, g.meta);
            if (self.options.codec) |to| if (sm.codec != to) {
                const new_start: i64 = @intCast(self.bytes_written);
                var re_arena = std.heap.ArenaAllocator.init(self.alloc());
                defer re_arena.deinit();
                const limit = column_mod.inflateLimit(sm);
                const re = recompress.recompressChunkTo(
                    re_arena.allocator(),
                    self.alloc(),
                    bytes,
                    sm.codec,
                    to,
                    self.options.zstd,
                    &sink_out,
                    limit,
                    policy,
                ) catch |err| return recompress.reportError(err, sm, to);
                const written: usize = @intCast(@as(i64, @intCast(self.bytes_written)) - new_start);
                const src_base: i64 = @intCast(from);
                if (dst_col.meta_data) |*dm| {
                    dm.codec = to;
                    dm.total_compressed_size = @intCast(written);
                    dm.total_uncompressed_size += re.header_delta;
                    dm.data_page_offset = new_start + @as(i64, @intCast(recompress.relocated(re, sm.data_page_offset - src_base)));
                    if (sm.dictionary_page_offset) |d| {
                        dm.dictionary_page_offset = new_start + @as(i64, @intCast(recompress.relocated(re, d - src_base)));
                    }
                    dm.index_page_offset = if (sm.index_page_offset) |ip| blk: {
                        const rel = std.math.sub(i64, ip, src_base) catch break :blk null;
                        break :blk if (recompress.movedPage(re.pages, rel)) |p| new_start + @as(i64, @intCast(p.dst_off)) else null;
                    } else null;
                    dm.bloom_filter_offset = null;
                    dm.bloom_filter_length = null;
                    dst_col.file_offset = dm.data_page_offset;
                }
                dst_col.absent = &.{};
                dst_col.bloom_out = &.{};
                dst_col.column_index_out = &.{};
                dst_col.offset_index_out = &.{};
                dst_col.offset_index_offset = null;
                dst_col.offset_index_length = null;
                dst_col.column_index_offset = null;
                dst_col.column_index_length = null;
                self.chunks_recompressed += 1;
                continue;
            };
            if (policy == .trust) {
                const delta = @as(i64, @intCast(self.bytes_written)) - @as(i64, @intCast(from));
                try self.emitBytes(bytes);
                dst_col.* = fastpath.shiftChunk(dst_col, delta);
            } else {
                var rel_src = fastpath.shiftChunk(src_col, -@as(i64, @intCast(g.byte_origin)));
                rel_src.meta_data.?.writer_stats = policy;
                const rewritten = try fastpath.copyPolicyChunk(fa, &sink_out, f.bytes, &rel_src, false);
                dst_col.file_offset = rewritten.file_offset;
                if (dst_col.meta_data) |*dm| {
                    const rm = rewritten.meta_data.?;
                    dm.data_page_offset = rm.data_page_offset;
                    dm.dictionary_page_offset = rm.dictionary_page_offset;
                    dm.index_page_offset = rm.index_page_offset;
                    dm.total_compressed_size = rm.total_compressed_size;
                    dm.total_uncompressed_size = rm.total_uncompressed_size;
                    dm.bloom_filter_offset = null;
                    dm.bloom_filter_length = null;
                }
                dst_col.absent = &.{};
                dst_col.bloom_out = &.{};
                dst_col.column_index_out = &.{};
                dst_col.offset_index_out = &.{};
                dst_col.offset_index_offset = null;
                dst_col.offset_index_length = null;
                dst_col.column_index_offset = null;
                dst_col.column_index_length = null;
            }
        }

        self.row_groups.appendAssumeCapacity(.{
            .columns = rg_clone.columns,
            .total_byte_size = fastpath.uncompressedBytes(rg_clone.columns.items),
            .num_rows = rg_clone.num_rows,
        });
        self.total_rows += rg_clone.num_rows;
        self.raw_rgs_copied += 1;
    }

    fn flushTileSet(self: *ParquetSink, tiles: *const rows.RowSet) !void {
        const n = tiles.len;
        if (n == 0) return;

        const a = self.alloc();
        const fa = self.footerAllocator();
        const out_elems = try self.resolvedSchema();

        var encode_arena = std.heap.ArenaAllocator.init(a);
        defer encode_arena.deinit();
        const aa = encode_arena.allocator();

        // Encode all columns first (charged to Lease) so validation/overflow errors fail before writing bytes.
        const encoded_cols = try aa.alloc(encoder.EncodedColumn, self.leaves.len);
        for (self.leaves, encoded_cols) |leaf, *dst_enc| {
            const ci = leaf.slot;
            const field = self.out_schema[ci];
            const elem = &out_elems[leaf.element];
            const max_def = leaf.maxLevel();
            const any_null = for (0..n) |r| {
                if (try leaf.level(tiles, r) < max_def) break true;
            } else false;
            const defs: ?[]const u32 = if (any_null) blk: {
                const d = try aa.alloc(u32, n);
                for (d, 0..) |*o, r| o.* = try leaf.level(tiles, r);
                break :blk d;
            } else null;

            const batch_col: filter_eval.Batch.Column = switch (field.meaning) {
                .decimal => blk: {
                    const vals = try aa.alloc(i128, n);
                    for (vals, 0..) |*o, r| o.* = if (tiles.value(ci, r)) |v| switch (v) {
                        .int => |x| x,
                        .wide => |x| x,
                        else => return error.SchemaMismatch,
                    } else 0;
                    break :blk .{ .i128 = .{ .values = vals, .def_levels = defs, .max_def = max_def, .has_nulls = any_null } };
                },
                .boolean => blk: {
                    const vals = try aa.alloc(bool, n);
                    for (vals, 0..) |*o, r| o.* = if (tiles.value(ci, r)) |v| v.boolean else false;
                    break :blk .{ .boolean = .{ .values = vals, .def_levels = defs, .max_def = max_def, .has_nulls = any_null } };
                },
                .null_only => blk: {
                    const vals = try aa.alloc(i32, n);
                    @memset(vals, 0);
                    break :blk .{ .i32 = .{ .values = vals, .def_levels = defs, .max_def = max_def, .has_nulls = any_null } };
                },
                .int => |int_spec| blk: {
                    if (elem.type == .INT32) {
                        const vals = try aa.alloc(i32, n);
                        for (vals, 0..) |*o, r| {
                            const v = tiles.value(ci, r) orelse {
                                o.* = 0;
                                continue;
                            };
                            if (int_spec.signed) {
                                o.* = std.math.cast(i32, v.int) orelse return error.Overflow;
                            } else {
                                const u = std.math.cast(u32, v.int) orelse return error.Overflow;
                                o.* = @bitCast(u);
                            }
                        }
                        break :blk .{ .i32 = .{ .values = vals, .def_levels = defs, .max_def = max_def, .has_nulls = any_null } };
                    }
                    const vals = try aa.alloc(i64, n);
                    for (vals, 0..) |*o, r| {
                        const v = tiles.value(ci, r) orelse {
                            o.* = 0;
                            continue;
                        };
                        if (int_spec.bits > 64) {
                            o.* = std.math.cast(i64, v.wide) orelse return error.AggIntTooWide;
                        } else if (!int_spec.signed and int_spec.bits == 64) {
                            const u = std.math.cast(u64, v.wide) orelse return error.Overflow;
                            o.* = @bitCast(u);
                        } else {
                            o.* = v.int;
                        }
                    }
                    break :blk .{ .i64 = .{ .values = vals, .def_levels = defs, .max_def = max_def, .has_nulls = any_null } };
                },
                .float => blk: {
                    if (elem.type == .FIXED_LEN_BYTE_ARRAY) {
                        const raw = try aa.alloc([2]u8, n);
                        const slices = try aa.alloc([]const u8, n);
                        for (raw, slices, 0..) |*buf, *o, r| {
                            const half: f16 = if (tiles.value(ci, r)) |v| @floatCast(v.double) else 0;
                            std.mem.writeInt(u16, buf, @bitCast(half), .little);
                            o.* = buf;
                        }
                        break :blk .{ .string = .{ .values = slices, .def_levels = defs, .max_def = max_def, .has_nulls = any_null } };
                    }
                    if (elem.type == .FLOAT) {
                        const vals = try aa.alloc(f32, n);
                        for (vals, 0..) |*o, r| o.* = if (tiles.value(ci, r)) |v| @floatCast(v.double) else 0;
                        break :blk .{ .f32 = .{ .values = vals, .def_levels = defs, .max_def = max_def, .has_nulls = any_null } };
                    }
                    const vals = try aa.alloc(f64, n);
                    for (vals, 0..) |*o, r| o.* = if (tiles.value(ci, r)) |v| v.double else 0;
                    break :blk .{ .f64 = .{ .values = vals, .def_levels = defs, .max_def = max_def, .has_nulls = any_null } };
                },
                .date, .time, .timestamp => blk: {
                    if (elem.type == .INT32) {
                        const vals = try aa.alloc(i32, n);
                        for (vals, 0..) |*o, r| o.* = if (tiles.value(ci, r)) |v| std.math.cast(i32, v.int) orelse return error.Overflow else 0;
                        break :blk .{ .i32 = .{ .values = vals, .def_levels = defs, .max_def = max_def, .has_nulls = any_null } };
                    }
                    const vals = try aa.alloc(i64, n);
                    for (vals, 0..) |*o, r| o.* = if (tiles.value(ci, r)) |v| v.int else 0;
                    break :blk .{ .i64 = .{ .values = vals, .def_levels = defs, .max_def = max_def, .has_nulls = any_null } };
                },
                .int96 => blk: {
                    if (elem.type == .INT96) return error.INT96ReencodeNotSupported;
                    const vals = try aa.alloc(i64, n);
                    for (vals, 0..) |*o, r| {
                        o.* = if (tiles.value(ci, r)) |v|
                            std.math.cast(i64, v.wide) orelse return error.Int96OutOfRange
                        else
                            0;
                    }
                    break :blk .{ .i64 = .{ .values = vals, .def_levels = defs, .max_def = max_def, .has_nulls = any_null } };
                },
                .text, .json, .binary, .uuid, .interval => blk: {
                    const strs = try aa.alloc([]const u8, n);
                    for (strs, 0..) |*o, r| o.* = if (tiles.value(ci, r)) |v| v.bytes else "";
                    break :blk .{ .string = .{ .values = strs, .def_levels = defs, .max_def = max_def, .has_nulls = any_null } };
                },
            };
            dst_enc.* = try encoder.encodeColumn(aa, .{
                .values = batch_col,
                .schema_elem = elem,
                .path_in_schema = leaf.path,
                .in_optional_group = leaf.around.len > 0,
                .codec = self.options.codec orelse .SNAPPY,
                .zstd = self.options.zstd,
                .dictionary_bloom = false,
            });
        }

        // Compute final chunk offsets and clone footer metadata BEFORE writing external bytes so
        // an OOM here cannot leave half-written bytes without a RowGroup entry.
        try self.row_groups.ensureUnusedCapacity(a, 1);
        const chunks = try aa.alloc(schema.ColumnChunk, encoded_cols.len);
        var next_pos: usize = if (self.header_written) self.bytes_written else self.bytes_written + magic.len;
        for (encoded_cols, chunks) |enc, *dst_chunk| {
            const dest_pos: i64 = @intCast(next_pos);
            next_pos += enc.bytes.len;
            var cm = enc.meta;
            cm.data_page_offset += dest_pos;
            if (cm.dictionary_page_offset) |*doff| doff.* += dest_pos;
            dst_chunk.* = .{
                .file_path = null,
                .file_offset = dest_pos,
                .meta_data = cm,
            };
        }

        const rg_tmp: schema.RowGroup = .{
            .columns = std.ArrayList(schema.ColumnChunk).fromOwnedSlice(chunks),
            .total_byte_size = fastpath.uncompressedBytes(chunks),
            .num_rows = @intCast(n),
        };
        const rg_owned = try frame.cloneRowGroup(fa, &rg_tmp);

        try self.ensureHeader();
        for (encoded_cols) |enc| try self.emitBytes(enc.bytes);
        self.row_groups.appendAssumeCapacity(rg_owned);
        self.total_rows += @intCast(n);
        self.tile_rgs_encoded += 1;
    }

    fn abortFn(ctx: *anyopaque) void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        self.write_lock.lockUncancelable(futex_io);
        defer self.write_lock.unlock(futex_io);

        const had_output = self.dirty or self.bytes_written > 0;
        self.freeAttemptState();
        self.bytes_written = 0;
        self.total_rows = 0;
        self.header_written = false;
        self.raw_rgs_copied = 0;
        self.chunks_recompressed = 0;
        self.tile_rgs_encoded = 0;
        self.committed = &.{};
        if (had_output) self.needs_reset = true;
    }

    fn commitFn(ctx: *anyopaque) anyerror!void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        self.write_lock.lockUncancelable(futex_io);
        defer self.write_lock.unlock(futex_io);

        try self.flushTiles();
        try self.ensureHeader();

        const out_elems = try self.resolvedSchema();

        var footer_buf_arena = std.heap.ArenaAllocator.init(self.alloc());
        defer footer_buf_arena.deinit();
        const fmd: schema.FileMetaData = .{
            .version = 2,
            .schema = std.ArrayList(schema.SchemaElement).fromOwnedSlice(out_elems),
            .num_rows = self.total_rows,
            .created_by = schema.ZPQ_CREATED_BY,
            .row_groups = self.row_groups,
        };
        var tw = thrift.Writer.init(footer_buf_arena.allocator());
        defer tw.deinit();
        try fmd.write(&tw);
        var len_le: [4]u8 = undefined;
        std.mem.writeInt(u32, &len_le, std.math.cast(u32, tw.bytes().len) orelse return error.TooLarge, .little);
        try self.emitBytes(tw.bytes());
        try self.emitBytes(&len_le);
        try self.emitBytes(&magic);

        if (self.ext_target == null) {
            self.committed = self.mem_buf.items;
        }
        // Release all attempt-charged memory so `budget.used == 0` on normal exit.
        self.freeAttemptState();
    }
};

/// Where a row group may end. That depends on the rows alone, not on how they come in tiles or on the memory there is.
/// With little memory a row group ends wherever it may, and with more it goes on past some of these places. So it is
/// made of whole small ones, and never takes less memory than they do.
const Ends = struct {
    /// So many there have been, and the last one is so many rows and bytes into the current row group.
    n: usize = 0,
    rows: usize = 0,
    bytes: usize = 0,

    /// How many rows may follow the `len` there are before `pass` has to be asked.
    fn look(e: Ends, len: usize, most_rows: usize) usize {
        const since = len - e.rows;
        return @min(step - since % step, most_rows - since);
    }

    /// Whether the row group may end here. Every one leaves something in memory until the footer is written, so the
    /// more there are, the more has to be in the next. Then all footers together stay as small as one row group.
    fn pass(e: *Ends, len: usize, bytes: usize, most_rows: usize, most_bytes: usize, columns: usize) bool {
        const least = @min(@max(min_rg_bytes, e.n *| columns *| footer_bytes), most_bytes);
        if (len - e.rows < most_rows and bytes - e.bytes < least) return false;
        e.* = .{ .n = e.n + 1, .rows = len, .bytes = bytes };
        return true;
    }
};

/// Where a chunk began in the file it comes from, and its bytes.
fn chunkOf(f: C.Frame, g: *const frame.RawRowGroup, col: *const schema.ColumnChunk) !struct { usize, []const u8 } {
    const cm = col.meta_data orelse return error.InvalidColumnOffsets;
    const at = fastpath.chunkRange(&cm, g.byte_origin +| f.bytes.len) orelse return error.InvalidColumnOffsets;
    if (at.start < g.byte_origin) return error.InvalidColumnOffsets;
    return .{ at.start, f.bytes[at.start - g.byte_origin ..][0..at.len] };
}

fn validateChunkPages(bytes: []const u8) !void {
    var pos: usize = 0;
    while (pos < bytes.len) {
        var reader = thrift.Reader.init(bytes[pos..]);
        const h = try schema.PageHeader.read(&reader);
        if (h.compressed_page_size < 0 or h.uncompressed_page_size < 0) return error.BadPageHeader;
        const body_size: usize = @intCast(h.compressed_page_size);
        if (body_size > bytes.len - pos - reader.pos) return error.TruncatedPage;
        pos += reader.pos + body_size;
    }
}

const SinkOut = struct {
    sink: *ParquetSink,

    pub fn pos(self: *const SinkOut) usize {
        return self.sink.bytes_written;
    }

    pub fn write(self: *SinkOut, data: []const u8) !void {
        try self.sink.emitBytes(data);
    }

    pub fn pad(self: *SinkOut, n: usize) !void {
        const zeros: [4096]u8 = @splat(0);
        var left = n;
        while (left > 0) {
            const chunk = @min(left, zeros.len);
            try self.sink.emitBytes(zeros[0..chunk]);
            left -= chunk;
        }
    }

    pub fn copyRange(self: *SinkOut, _: ?std.posix.fd_t, _: u64, data: []const u8) !usize {
        try self.sink.emitBytes(data);
        return 0;
    }
};

fn estimatedRowSetBytes(tiles: *const rows.RowSet, out_schema: C.Schema) usize {
    var row_width: usize = 8; // Position
    for (out_schema) |f| row_width += switch (f.lane()) {
        .boolean => 1,
        .int, .double => 8,
        .wide => @sizeOf(i128),
        .bytes => @sizeOf(C.Text),
    };
    return tiles.len *| row_width +| tiles.text_bytes.items.len;
}

fn checkFrameSchema(
    frame_elems: []const schema.SchemaElement,
    out_schema: C.Schema,
    elements: []const schema.SchemaElement,
    leaves: []const Layout.Leaf,
) !void {
    if (elements.len != frame_elems.len) return error.SchemaMismatch;
    for (elements[1..], frame_elems[1..]) |*a, *b| {
        if ((a.num_children orelse 0) != (b.num_children orelse 0) or !samePhysicalAndLogical(a, b)) return error.SchemaMismatch;
    }
    for (leaves) |leaf| {
        const e = &frame_elems[leaf.element];
        if ((e.repetition_type != .REQUIRED) != leaf.nullable) return error.SchemaMismatch;
        if (!storageMatchesField(e, out_schema[leaf.slot])) return error.SchemaMismatch;
    }
}

fn isPlainSignedInt(e: *const schema.SchemaElement, bits: i8) bool {
    const lt = e.effectiveLogicalType() orelse return true;
    return lt == .INTEGER and lt.INTEGER.isSigned and lt.INTEGER.bitWidth == bits;
}

fn samePhysicalAndLogical(a: *const schema.SchemaElement, b: *const schema.SchemaElement) bool {
    if (a.type != b.type or a.repetition_type != b.repetition_type) return false;
    if (!a.sameAnnotation(b)) {
        // Plain INT32/INT64 (no annotation) and explicit INT_32/INT_64 are identical on disk.
        const plain_int = (a.type == .INT32 and isPlainSignedInt(a, 32) and isPlainSignedInt(b, 32)) or
            (a.type == .INT64 and isPlainSignedInt(a, 64) and isPlainSignedInt(b, 64));
        if (!plain_int) return false;
    }
    if (decimal.kindFromSchema(a)) |da| {
        const db = decimal.kindFromSchema(b) orelse return false;
        return da.precision == db.precision and da.scale == db.scale and a.type_length == b.type_length;
    }
    if (a.type == .FIXED_LEN_BYTE_ARRAY and a.type_length != b.type_length) return false;
    return true;
}

fn storageMatchesField(e: *const schema.SchemaElement, f: C.Field) bool {
    return switch (f.meaning) {
        .boolean => e.type == .BOOLEAN,
        .int => |i| blk: {
            const phys = e.type orelse break :blk false;
            if (decimal.kindFromSchema(e) != null) break :blk false;
            if (e.effectiveLogicalType()) |lt| switch (lt) {
                .INTEGER => |li| {
                    const bits: u8 = if (phys == .INT64) 64 else @intCast(li.bitWidth);
                    break :blk li.isSigned == i.signed and bits == i.bits;
                },
                else => break :blk false,
            };
            break :blk i.signed and ((i.bits == 32 and phys == .INT32) or (i.bits == 64 and phys == .INT64));
        },
        .float => |fl| switch (fl) {
            .f16 => schema.isFloat16(e.*),
            .f32 => e.type == .FLOAT,
            .f64 => e.type == .DOUBLE,
        },
        .decimal => |d| if (decimal.kindFromSchema(e)) |k|
            k.precision == d.precision and k.scale == d.scale
        else
            false,
        .text => e.type == .BYTE_ARRAY and if (e.effectiveLogicalType()) |lt| switch (lt) {
            .STRING, .ENUM => true,
            else => false,
        } else false,
        .json => e.type == .BYTE_ARRAY and if (e.effectiveLogicalType()) |lt| lt == .JSON else false,
        .binary => |b| blk: {
            if (b.fixed_len) |len| {
                if (e.type != .FIXED_LEN_BYTE_ARRAY or e.type_length != @as(i32, @intCast(len))) break :blk false;
            } else {
                if (e.type != .BYTE_ARRAY) break :blk false;
            }
            if (b.always_base64) {
                const lt = e.effectiveLogicalType() orelse break :blk false;
                break :blk switch (lt) {
                    .BSON => true,
                    .UNKNOWN => if (e.rawLogicalType()) |raw| raw == .GEOMETRY or raw == .GEOGRAPHY else false,
                    else => false,
                };
            }
            break :blk e.effectiveLogicalType() == null and e.converted_type == null;
        },
        .uuid => e.type == .FIXED_LEN_BYTE_ARRAY and e.type_length == 16 and
            if (e.effectiveLogicalType()) |lt| lt == .UUID else false,
        .interval => e.type == .FIXED_LEN_BYTE_ARRAY and e.type_length == 12 and e.converted_type == .INTERVAL,
        .date => e.type == .INT32 and if (e.effectiveLogicalType()) |lt| lt == .DATE else false,
        .time => |cl| if (e.effectiveLogicalType()) |lt| switch (lt) {
            .TIME => |t| t.isAdjustedToUTC == cl.utc and switch (cl.unit) {
                .millis => e.type == .INT32 and t.unit == .MILLIS,
                .micros => e.type == .INT64 and t.unit == .MICROS,
                .nanos => e.type == .INT64 and t.unit == .NANOS,
            },
            else => false,
        } else false,
        .timestamp => |cl| e.type == .INT64 and if (e.effectiveLogicalType()) |lt| switch (lt) {
            .TIMESTAMP => |t| t.isAdjustedToUTC == cl.utc and switch (cl.unit) {
                .millis => t.unit == .MILLIS,
                .micros => t.unit == .MICROS,
                .nanos => t.unit == .NANOS,
            },
            else => false,
        } else false,
        .int96 => e.type == .INT96,
        .null_only => e.isNullType(),
    };
}

fn canEncodeAs(e: *const schema.SchemaElement, f: C.Field) bool {
    return switch (f.meaning) {
        .int96 => false,
        .decimal => e.type == .INT32 or e.type == .INT64 or
            (e.type == .FIXED_LEN_BYTE_ARRAY and (e.type_length orelse 0) >= 1 and (e.type_length orelse 0) <= 16),
        .null_only => e.type == .INT32,
        .boolean => e.type == .BOOLEAN,
        .int => e.type == .INT32 or e.type == .INT64,
        .float => |fl| switch (fl) {
            .f16 => e.type == .FIXED_LEN_BYTE_ARRAY and e.type_length == 2,
            .f32 => e.type == .FLOAT,
            .f64 => e.type == .DOUBLE,
        },
        .date => e.type == .INT32,
        .time => |cl| if (cl.unit == .millis) e.type == .INT32 else e.type == .INT64,
        .timestamp => e.type == .INT64,
        .text, .json => e.type == .BYTE_ARRAY,
        .binary => |b| if (b.fixed_len) |len|
            e.type == .FIXED_LEN_BYTE_ARRAY and e.type_length == @as(i32, @intCast(len))
        else
            e.type == .BYTE_ARRAY,
        .uuid => e.type == .FIXED_LEN_BYTE_ARRAY and e.type_length == 16,
        .interval => e.type == .FIXED_LEN_BYTE_ARRAY and e.type_length == 12,
    };
}

/// Settle the Parquet output schema once before the first row: names, types, and nullability come from `out_schema`,
/// while physical storage and annotations (e.g. FLBA decimals, GEOMETRY) come from matching pass-through sources.
/// `sources`: for each slot what its file has for it, and before that for the groups around it.
pub fn buildLayout(
    arena: Allocator,
    out_schema: C.Schema,
    shape: ?[]const C.Bound.Shape,
    sources: []const []const Element,
) !Layout {
    std.debug.assert(sources.len == out_schema.len);
    var build: Build = .{ .arena = arena, .out_schema = out_schema, .sources = sources };
    const all = shape orelse flat: {
        const all = try arena.alloc(C.Bound.Shape, out_schema.len);
        for (all, out_schema, 0..) |*one, field, slot|
            one.* = .{ .name = field.name, .is = .{ .column = .{ .slot = slot, .nullable = field.nullable } } };
        break :flat all;
    };
    try build.elements.append(arena, groupElement("schema", null, all.len));
    for (all) |one| _ = try build.add(one);
    return .{ .elements = build.elements.items, .leaves = build.leaves.items };
}

/// For an answer none of whose columns come from a file.
fn flatLayout(arena: Allocator, out_schema: C.Schema) !Layout {
    const none = try arena.alloc([]const Element, out_schema.len);
    @memset(none, &.{});
    return buildLayout(arena, out_schema, null, none);
}

const Build = struct {
    arena: Allocator,
    out_schema: C.Schema,
    sources: []const []const Element,
    elements: std.ArrayList(schema.SchemaElement) = .empty,
    leaves: std.ArrayList(Layout.Leaf) = .empty,
    path: std.ArrayList([]const u8) = .empty,
    around: std.ArrayList(usize) = .empty,

    /// Returns the slot of its first column.
    fn add(b: *Build, one: C.Bound.Shape) !usize {
        try b.path.append(b.arena, one.name);
        defer _ = b.path.pop();
        switch (one.is) {
            .column => |column| {
                if (column.slot >= b.out_schema.len) return error.BadColumn;
                var field = b.out_schema[column.slot];
                field.name = one.name;
                field.nullable = column.nullable;
                try b.leaves.append(b.arena, .{
                    .slot = column.slot,
                    .element = b.elements.items.len,
                    .path = try b.arena.dupe([]const u8, b.path.items),
                    .around = try b.arena.dupe(usize, b.around.items),
                    .nullable = field.nullable or field.meaning == .null_only,
                });
                try b.elements.append(b.arena, try elementOf(b.arena, field, b.sources[column.slot]));
                return column.slot;
            },
            .group => |group| {
                if (group.fields.len == 0) return error.BadColumn;
                if (group.there) |slot| {
                    if (slot >= b.out_schema.len or b.out_schema[slot].meaning != .boolean) return error.BadColumn;
                    try b.around.append(b.arena, slot);
                }
                defer if (group.there != null) {
                    _ = b.around.pop();
                };
                const at = b.elements.items.len;
                const how: schema.FieldRepetitionType = if (group.there == null) .REQUIRED else .OPTIONAL;
                try b.elements.append(b.arena, groupElement(one.name, how, group.fields.len));
                var first: ?usize = null;
                for (group.fields) |field| {
                    const slot = try b.add(field);
                    if (first == null) first = slot;
                }
                // What else its file says of the group.
                const own = b.sources[first.?];
                if (own.len > b.path.items.len) {
                    var e = own[b.path.items.len - 1];
                    e.name = one.name;
                    e.repetition_type = how;
                    e.num_children = @intCast(group.fields.len);
                    b.elements.items[at] = e;
                }
                return first.?;
            },
        }
    }
};

fn groupElement(name: []const u8, how: ?schema.FieldRepetitionType, fields: usize) schema.SchemaElement {
    return .{
        .type = null,
        .type_length = null,
        .repetition_type = how,
        .name = name,
        .num_children = @intCast(fields),
        .converted_type = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
}

fn elementOf(arena: Allocator, field: C.Field, own: []const Element) !schema.SchemaElement {
    if (own.len == 0) return buildSchemaElement(field);
    const src = own[own.len - 1];
    if (!storageMatchesField(&src, field) or !canEncodeAs(&src, field)) return buildSchemaElement(field);
    var e = src;
    e.name = field.name;
    e.repetition_type = if (field.nullable) .OPTIONAL else .REQUIRED;
    e.num_children = null;
    if (src.logical_type_raw.len > 0) e.logical_type_raw = try arena.dupe(u8, src.logical_type_raw);
    return e;
}

fn buildSchemaElement(f: C.Field) schema.SchemaElement {
    var e: schema.SchemaElement = .{
        .type = null,
        .type_length = null,
        .repetition_type = if (f.nullable) .OPTIONAL else .REQUIRED,
        .name = f.name,
        .num_children = null,
        .converted_type = null,
        .logical_type = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    switch (f.meaning) {
        .boolean => e.type = .BOOLEAN,
        .int => |i| {
            e.type = if (i.bits <= 32) .INT32 else .INT64;
            if (i.bits < 32 or !i.signed) {
                e.logical_type = .{ .INTEGER = .{ .bitWidth = @intCast(i.bits), .isSigned = i.signed } };
                e.converted_type = switch (i.bits) {
                    8 => if (i.signed) .INT_8 else .UINT_8,
                    16 => if (i.signed) .INT_16 else .UINT_16,
                    32 => .UINT_32,
                    else => .UINT_64,
                };
            }
        },
        .float => |fl| switch (fl) {
            .f16 => {
                e.type = .FIXED_LEN_BYTE_ARRAY;
                e.type_length = 2;
                e.logical_type = .{ .FLOAT16 = .{} };
            },
            .f32 => e.type = .FLOAT,
            .f64 => e.type = .DOUBLE,
        },
        .decimal => |d| {
            if (d.precision <= 9) {
                e.type = .INT32;
            } else if (d.precision <= 18) {
                e.type = .INT64;
            } else {
                e.type = .FIXED_LEN_BYTE_ARRAY;
                e.type_length = 16;
            }
            e.precision = d.precision;
            e.scale = d.scale;
            e.converted_type = .DECIMAL;
            e.logical_type = .{ .DECIMAL = .{ .scale = d.scale, .precision = d.precision } };
        },
        .text => {
            e.type = .BYTE_ARRAY;
            e.converted_type = .UTF8;
            e.logical_type = .{ .STRING = .{} };
        },
        .json => {
            e.type = .BYTE_ARRAY;
            e.converted_type = .JSON;
            e.logical_type = .{ .JSON = .{} };
        },
        .binary => |b| {
            if (b.fixed_len) |len| {
                e.type = .FIXED_LEN_BYTE_ARRAY;
                e.type_length = @intCast(len);
            } else {
                e.type = .BYTE_ARRAY;
            }
            if (b.always_base64) e.logical_type = .{ .BSON = .{} };
        },
        .uuid => {
            e.type = .FIXED_LEN_BYTE_ARRAY;
            e.type_length = 16;
            e.logical_type = .{ .UUID = .{} };
        },
        .interval => {
            e.type = .FIXED_LEN_BYTE_ARRAY;
            e.type_length = 12;
            e.converted_type = .INTERVAL;
        },
        .date => {
            e.type = .INT32;
            e.converted_type = .DATE;
            e.logical_type = .{ .DATE = .{} };
        },
        .time => |cl| {
            e.type = if (cl.unit == .millis) .INT32 else .INT64;
            e.logical_type = .{ .TIME = .{ .isAdjustedToUTC = cl.utc, .unit = timeUnit(cl.unit) } };
            if (cl.utc) e.converted_type = switch (cl.unit) {
                .millis => .TIME_MILLIS,
                .micros => .TIME_MICROS,
                .nanos => null,
            };
        },
        .timestamp => |cl| {
            e.type = .INT64;
            e.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = cl.utc, .unit = timeUnit(cl.unit) } };
            if (cl.utc) e.converted_type = switch (cl.unit) {
                .millis => .TIMESTAMP_MILLIS,
                .micros => .TIMESTAMP_MICROS,
                .nanos => null,
            };
        },
        .int96 => {
            e.type = .INT64;
            e.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .{ .NANOS = .{} } } };
        },
        .null_only => {
            e.type = .INT32;
            e.logical_type = .{ .UNKNOWN = .{} };
        },
    }
    return e;
}

fn timeUnit(u: C.Meaning.TimeUnit) schema.TimeUnit {
    return switch (u) {
        .millis => .{ .MILLIS = .{} },
        .micros => .{ .MICROS = .{} },
        .nanos => .{ .NANOS = .{} },
    };
}

// ---------------------------------------------------------------------------
// Tests: raw whole-RG copy (with reader freed BEFORE commit! + zero-decode
// byte-identical proof), tiles between raw row groups, empty output,
// abort, and OOM at every allocation.
// ---------------------------------------------------------------------------

fn readInt64Chunk(a: Allocator, file_bytes: []const u8, meta: *const schema.FileMetaData, rg_i: usize, col_i: usize) ![]i64 {
    const rg = &meta.row_groups.items[rg_i];
    const cm = rg.columns.items[col_i].meta_data.?;
    const rng = fastpath.chunkRange(&cm, file_bytes.len).?;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var reader = column_mod.ColumnChunkReader(i64).init(
        file_bytes[rng.start .. rng.start + rng.len],
        cm.codec,
        .{ .max_def = 0, .max_rep = 0 },
        arena.allocator(),
    );
    const out = try a.alloc(i64, @intCast(rg.num_rows));
    errdefer a.free(out);
    const got = try reader.decode(out);
    try std.testing.expectEqual(out.len, got);
    return out;
}

/// A sink never lets a frame wait.
fn notRetained(_: C.Frame, _: Allocator) !C.Frame {
    return error.UnexpectedRetain;
}

fn makeFrameForRg(
    src_bytes: []const u8,
    src_meta: *const schema.FileMetaData,
    rg_i: usize,
) !struct { desc: frame.RawRowGroup, offer: C.Offer } {
    const rg = &src_meta.row_groups.items[rg_i];
    const span = (try fastpath.rowGroupByteRange(rg, src_bytes.len)).?;
    const rg_buf = src_bytes[span.start .. span.start + span.len];
    const desc: frame.RawRowGroup = .{ .meta = src_meta, .rg = rg, .byte_origin = span.start };
    return .{
        .desc = desc,
        .offer = .{ .frame = .{
            .rows = @intCast(rg.num_rows),
            .format = frame.format,
            .bytes = rg_buf,
            .retain = notRetained,
        } },
    };
}

fn flatElements(arena: Allocator, out_schema: C.Schema) ![]schema.SchemaElement {
    return arena.dupe(schema.SchemaElement, (try flatLayout(arena, out_schema)).elements);
}

fn makeTestParquet3Rgs(a: Allocator, out_schema: C.Schema) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();

    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(a);
    try out.appendSlice(a, &magic);

    const elems = try flatElements(aa, out_schema);
    var rgs: std.ArrayList(schema.RowGroup) = .empty;
    var total_rows: i64 = 0;

    for (0..3) |rg_i| {
        const base: i64 = @intCast(rg_i * 100);
        const ids = [_]i64{ base + 1, base + 2, base + 3, base + 4 };
        const tags = [_][]const u8{ "a", "", "b", "c" };
        const defs = [_]u32{ 1, 0, 1, 1 };

        const chunks = try aa.alloc(schema.ColumnChunk, 2);
        const inputs = [_]encoder.ColumnInput{
            .{
                .values = .{ .i64 = .{ .values = &ids } },
                .schema_elem = &elems[1],
                .path_in_schema = &.{"rg_id"},
                .dictionary_bloom = false,
            },
            .{
                .values = .{ .string = .{ .values = &tags, .def_levels = &defs, .max_def = 1, .has_nulls = true } },
                .schema_elem = &elems[2],
                .path_in_schema = &.{"tag"},
                .dictionary_bloom = false,
            },
        };
        for (inputs, chunks) |in, *dst| {
            const enc = try encoder.encodeColumn(aa, in);
            const pos: i64 = @intCast(out.items.len);
            try out.appendSlice(a, enc.bytes);
            var cm = enc.meta;
            cm.data_page_offset += pos;
            if (cm.dictionary_page_offset) |*d| d.* += pos;
            dst.* = .{ .file_path = null, .file_offset = pos, .meta_data = cm };
        }
        try rgs.append(aa, .{
            .columns = std.ArrayList(schema.ColumnChunk).fromOwnedSlice(chunks),
            .total_byte_size = fastpath.uncompressedBytes(chunks),
            .num_rows = 4,
        });
        total_rows += 4;
    }

    const fmd: schema.FileMetaData = .{
        .version = 2,
        .schema = std.ArrayList(schema.SchemaElement).fromOwnedSlice(elems),
        .num_rows = total_rows,
        .created_by = schema.ZPQ_CREATED_BY,
        .row_groups = rgs,
    };
    var tw = thrift.Writer.init(aa);
    defer tw.deinit();
    try fmd.write(&tw);
    var len_le: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_le, @intCast(tw.bytes().len), .little);
    try out.appendSlice(a, tw.bytes());
    try out.appendSlice(a, &len_le);
    try out.appendSlice(a, &magic);
    return out.toOwnedSlice(a);
}

fn runParquetCopySink(
    a: Allocator,
    out_schema: C.Schema,
    f0_desc: *const frame.RawRowGroup,
    f0_offer: C.Offer,
    f2_desc: *const frame.RawRowGroup,
    f2_offer: C.Offer,
) !void {
    const ps = try ParquetSink.init(a, out_schema, null);
    defer ps.deinit();
    const s = ps.sink();

    var o2 = f2_offer;
    o2.frame.metadata = f2_desc;
    var o0 = f0_offer;
    o0.frame.metadata = f0_desc;
    try s.write(s.ctx, o0);
    try s.write(s.ctx, o2);
    try s.commit(s.ctx);

    try std.testing.expectEqual(@as(usize, 2), ps.raw_rgs_copied);
    try std.testing.expectEqual(@as(usize, 0), ps.tile_rgs_encoded);
}

test "parquet output: raw whole-RG copy owns bytes/meta past reader deinit + OOM" {
    const a = std.testing.allocator;
    const out_schema = [_]C.Field{
        .{ .name = "rg_id", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "tag", .meaning = .text, .nullable = true },
    };

    // 1. OOM at every allocation inside ParquetSink
    {
        const src_bytes = try makeTestParquet3Rgs(a, &out_schema);
        defer a.free(src_bytes);
        var src_meta = try metadata.open(a, src_bytes);
        defer src_meta.deinit(a);

        const f0 = try makeFrameForRg(src_bytes, &src_meta, 0);
        const f2 = try makeFrameForRg(src_bytes, &src_meta, 2);
        try std.testing.checkAllAllocationFailures(a, runParquetCopySink, .{ &out_schema, &f0.desc, f0.offer, &f2.desc, f2.offer });
    }

    // 2. Lifetime proof: FREE src_meta AND src_bytes BEFORE commit()!
    // Also save expected compressed chunk bytes to verify zero-decode byte-for-byte identity.
    const ps = try ParquetSink.init(a, &out_schema, null);
    defer ps.deinit();
    const s = ps.sink();

    var saved_chunks: [2][2][]u8 = undefined;
    defer for (&saved_chunks) |pair| for (pair) |b| a.free(b);
    {
        const src_bytes = try makeTestParquet3Rgs(a, &out_schema);
        defer a.free(src_bytes);
        var src_meta = try metadata.open(a, src_bytes);
        defer src_meta.deinit(a);

        const src_pair = [_]usize{ 0, 2 };
        for (src_pair, 0..) |src_rg_i, dst_rg_i| {
            for (0..2) |ci| {
                const scm = src_meta.row_groups.items[src_rg_i].columns.items[ci].meta_data.?;
                const sr = fastpath.chunkRange(&scm, src_bytes.len).?;
                saved_chunks[dst_rg_i][ci] = try a.dupe(u8, src_bytes[sr.start .. sr.start + sr.len]);
            }
        }

        // RG 1 is left out.
        for (src_pair) |rg_i| {
            const f = try makeFrameForRg(src_bytes, &src_meta, rg_i);
            var offer = f.offer;
            offer.frame.metadata = &f.desc;
            try s.write(s.ctx, offer);
        }
        // `src_meta` and `src_bytes` are DEINITIALIZED & FREED right here before commit()!
    }

    try s.commit(s.ctx);
    try std.testing.expectEqual(@as(usize, 2), ps.raw_rgs_copied);
    try std.testing.expectEqual(@as(usize, 0), ps.tile_rgs_encoded);

    var dst_meta = try metadata.open(a, ps.committed);
    defer dst_meta.deinit(a);
    try std.testing.expectEqual(@as(i64, 8), dst_meta.num_rows);
    try std.testing.expectEqual(@as(usize, 2), dst_meta.row_groups.items.len);

    for (0..2) |dst_rg_i| {
        for (0..2) |ci| {
            const dcm = dst_meta.row_groups.items[dst_rg_i].columns.items[ci].meta_data.?;
            const dr = fastpath.chunkRange(&dcm, ps.committed.len).?;
            try std.testing.expectEqualSlices(u8, saved_chunks[dst_rg_i][ci], ps.committed[dr.start .. dr.start + dr.len]);
        }
    }

    const rg0_ids = try readInt64Chunk(a, ps.committed, &dst_meta, 0, 0);
    defer a.free(rg0_ids);
    try std.testing.expectEqualSlices(i64, &.{ 1, 2, 3, 4 }, rg0_ids);

    const rg1_ids = try readInt64Chunk(a, ps.committed, &dst_meta, 1, 0);
    defer a.free(rg1_ids);
    try std.testing.expectEqualSlices(i64, &.{ 201, 202, 203, 204 }, rg1_ids);
}

test "parquet output: tiles between raw row groups, empty output, and abort" {
    const a = std.testing.allocator;
    const out_schema = [_]C.Field{
        .{ .name = "rg_id", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "tag", .meaning = .text, .nullable = true },
    };

    // 1. The rows collected so far are written before a raw row group follows them
    {
        const ps = try ParquetSink.init(a, &out_schema, null);
        defer ps.deinit();
        const s = ps.sink();

        {
            const src_bytes = try makeTestParquet3Rgs(a, &out_schema);
            defer a.free(src_bytes);
            var src_meta = try metadata.open(a, src_bytes);
            defer src_meta.deinit(a);

            const f0 = try makeFrameForRg(src_bytes, &src_meta, 0);
            var o0 = f0.offer;
            o0.frame.metadata = &f0.desc;
            try s.write(s.ctx, o0);

            const strs = [_][1]C.Text{ .{"mid"}, .{""} };
            for ([_][1]i64{ .{101}, .{103} }, strs, [_]u64{ 1, 0 }, 1..) |id, tag, valid, segment| {
                try s.write(s.ctx, .{ .tile = .{
                    .columns = &.{
                        .{ .data = .{ .int = &id } },
                        .{ .valid = &.{valid}, .data = .{ .bytes = &tag } },
                    },
                    .len = 1,
                    .segment = segment,
                } });
            }

            const f2 = try makeFrameForRg(src_bytes, &src_meta, 2);
            var o2 = f2.offer;
            o2.frame.metadata = &f2.desc;
            try s.write(s.ctx, o2);
        }

        try s.commit(s.ctx);
        try std.testing.expectEqual(@as(usize, 2), ps.raw_rgs_copied);
        try std.testing.expectEqual(@as(usize, 1), ps.tile_rgs_encoded);

        var dm = try metadata.open(a, ps.committed);
        defer dm.deinit(a);
        try std.testing.expectEqual(@as(i64, 10), dm.num_rows);
        try std.testing.expectEqual(@as(usize, 3), dm.row_groups.items.len);

        const g0 = try readInt64Chunk(a, ps.committed, &dm, 0, 0);
        defer a.free(g0);
        try std.testing.expectEqualSlices(i64, &.{ 1, 2, 3, 4 }, g0);

        const g1 = try readInt64Chunk(a, ps.committed, &dm, 1, 0);
        defer a.free(g1);
        try std.testing.expectEqualSlices(i64, &.{ 101, 103 }, g1);

        const g2 = try readInt64Chunk(a, ps.committed, &dm, 2, 0);
        defer a.free(g2);
        try std.testing.expectEqualSlices(i64, &.{ 201, 202, 203, 204 }, g2);
    }

    // 2. Empty output -> valid 0-row Parquet
    {
        const ps = try ParquetSink.init(a, &out_schema, null);
        defer ps.deinit();
        try ps.sink().commit(ps.sink().ctx);
        var dm = try metadata.open(a, ps.committed);
        defer dm.deinit(a);
        try std.testing.expectEqual(@as(i64, 0), dm.num_rows);
    }

    // 3. Abort discards staged rows/frames and leaves the sink reusable for a retry attempt
    {
        const ps = try ParquetSink.init(a, &out_schema, null);
        defer ps.deinit();
        const s = ps.sink();
        const ids1 = [_]i64{ 1, 2 };
        const tags1 = [_]C.Text{ "drop1", "drop2" };
        try s.write(s.ctx, .{ .tile = .{ .columns = &.{ .{ .data = .{ .int = &ids1 } }, .{ .data = .{ .bytes = &tags1 } } }, .len = 2 } });
        s.abort(s.ctx);
        const ids2 = [_]i64{99};
        const tags2 = [_]C.Text{"kept"};
        try s.write(s.ctx, .{ .tile = .{ .columns = &.{ .{ .data = .{ .int = &ids2 } }, .{ .data = .{ .bytes = &tags2 } } }, .len = 1 } });
        try s.commit(s.ctx);
        var dm = try metadata.open(a, ps.committed);
        defer dm.deinit(a);
        try std.testing.expectEqual(@as(i64, 1), dm.num_rows);
    }
}

test "parquet output: refuses invalid frames and mismatched tiles with errors" {
    const a = std.testing.allocator;
    const out_schema = [_]C.Field{
        .{ .name = "rg_id", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "tag", .meaning = .text, .nullable = true },
    };
    const ps = try ParquetSink.init(a, &out_schema, null);
    defer ps.deinit();
    const s = ps.sink();

    // Unknown frame format -> error (never panic)
    try std.testing.expectError(error.UnsupportedFrameFormat, s.write(s.ctx, .{ .frame = .{
        .rows = 4,
        .format = "arrow/ipc",
        .retain = notRetained,
    } }));

    // Valid format with null metadata -> error (never panic)
    try std.testing.expectError(error.MissingFrameMetadata, s.write(s.ctx, .{ .frame = .{
        .rows = 4,
        .format = frame.format,
        .metadata = null,
        .retain = notRetained,
    } }));

    // Tile with wrong column count -> error
    const ids = [_]i64{1};
    try std.testing.expectError(error.SchemaMismatch, s.write(s.ctx, .{ .tile = .{
        .columns = &.{.{ .data = .{ .int = &ids } }},
        .len = 1,
    } }));

    // Tile with wrong column type -> error
    try std.testing.expectError(error.SchemaMismatch, s.write(s.ctx, .{ .tile = .{
        .columns = &.{ .{ .data = .{ .int = &ids } }, .{ .data = .{ .int = &ids } } },
        .len = 1,
    } }));
}

test "parquet output: NULL in a REQUIRED column fails with SchemaMismatch" {
    const a = std.testing.allocator;
    const out_schema = [_]C.Field{
        .{ .name = "v", .meaning = C.Meaning.int64, .nullable = false },
    };
    const ps = try ParquetSink.init(a, &out_schema, null);
    defer ps.deinit();
    const s = ps.sink();
    const vals = [_]i64{0};
    try s.write(s.ctx, .{ .tile = .{
        .columns = &.{.{ .valid = &.{0}, .data = .{ .int = &vals } }},
        .len = 1,
    } });
    try std.testing.expectError(error.SchemaMismatch, s.commit(s.ctx));
    try std.testing.expectEqual(@as(usize, 0), ps.bytes_written);
    try std.testing.expect(!ps.dirty);
}

test "parquet output: a raw row group goes straight out, respects ledger, retries footer OOM with reset, and stops on irreversible PAR1 failure" {
    const t = std.testing;
    const a = t.allocator;
    const ledger = @import("../../core/ledger.zig");
    const out_schema = [_]C.Field{
        .{ .name = "rg_id", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "tag", .meaning = .text, .nullable = true },
    };

    const MemTarget = struct {
        a: Allocator,
        buf: std.ArrayList(u8) = .empty,
        allow_reset: bool = true,
        fail_reset: bool = false,
        fail_after_bytes: ?usize = null,
        resets: usize = 0,

        fn target(self: *@This()) Target {
            return .{
                .ctx = self,
                .write = write,
                .reset = if (self.allow_reset) reset else null,
            };
        }
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (self.fail_after_bytes) |lim| if (self.buf.items.len >= lim) return error.BrokenPipe;
            try self.buf.appendSlice(self.a, bytes);
        }
        fn reset(ctx: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.resets += 1;
            if (self.fail_reset) return error.TruncateFailed;
            self.buf.clearRetainingCapacity();
        }
        fn deinit(self: *@This()) void {
            self.buf.deinit(self.a);
        }
    };

    // 1. Delayed PAR1 (0 bytes on begin), and a raw row group that is out before commit.
    {
        const src_bytes = try makeTestParquet3Rgs(a, &out_schema);
        defer a.free(src_bytes);
        var src_meta = try metadata.open(a, src_bytes);
        defer src_meta.deinit(a);

        var budget: ledger.SharedBudget = .{ .limit = 1 << 20 };
        var charged: ledger.Charged = .{ .child = a, .budget = &budget };
        var dst: MemTarget = .{ .a = a };
        defer dst.deinit();

        var ps = ParquetSink.initTarget(&out_schema, null, dst.target());
        defer ps.deinit();
        const s = ps.sink();

        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        try t.expectEqual(@as(usize, 0), dst.buf.items.len); // no PAR1 written in begin!

        const f1 = try makeFrameForRg(src_bytes, &src_meta, 1);
        var o1 = f1.offer;
        o1.frame.metadata = &f1.desc;
        try s.write(s.ctx, o1);
        try t.expectEqualStrings("PAR1", dst.buf.items[0..4]);
        try t.expectEqual(4 + f1.offer.frame.bytes.len, dst.buf.items.len);
        try s.commit(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        try t.expectEqual(@as(usize, 1), ps.raw_rgs_copied);

        var dm = try metadata.open(a, dst.buf.items);
        defer dm.deinit(a);
        try t.expectEqual(@as(i64, 4), dm.num_rows);
        const got_ids = try readInt64Chunk(a, dst.buf.items, &dm, 0, 0);
        defer a.free(got_ids);
        try t.expectEqualSlices(i64, &.{ 101, 102, 103, 104 }, got_ids);
    }

    // 2. Streaming ordered tiles under tight row-group limit flushes multiple RGs before commit & frees ledger to 0.
    {
        var budget: ledger.SharedBudget = .{ .limit = 1 << 20 };
        var charged: ledger.Charged = .{ .child = a, .budget = &budget };
        var dst: MemTarget = .{ .a = a };
        defer dst.deinit();

        var ps = ParquetSink.initTarget(&out_schema, null, dst.target());
        ps.rg_rows_limit = 2; // force flush every 2 rows
        defer ps.deinit();
        const s = ps.sink();

        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        for (0..3) |batch_i| {
            const base: i64 = @intCast(batch_i * 2);
            const ids = [_]i64{ base + 1, base + 2 };
            const tags = [_]C.Text{ "x", "y" };
            try s.write(s.ctx, .{ .tile = .{
                .columns = &.{ .{ .data = .{ .int = &ids } }, .{ .data = .{ .bytes = &tags } } },
                .len = 2,
                .segment = batch_i,
            } });
        }
        try t.expectEqual(@as(usize, 3), ps.tile_rgs_encoded); // flushed BEFORE commit!
        try t.expect(dst.buf.items.len > 4);
        try s.commit(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));

        var dm = try metadata.open(a, dst.buf.items);
        defer dm.deinit(a);
        try t.expectEqual(@as(i64, 6), dm.num_rows);
        try t.expectEqual(@as(usize, 3), dm.row_groups.items.len);
    }

    // 3. Staged footer failure -> abort frees charged memory, next begin runs checked reset() and commits cleanly;
    //    failing reset() stops publication with TruncateFailed.
    {
        var budget: ledger.SharedBudget = .{ .limit = 1 << 20 };
        var charged: ledger.Charged = .{ .child = a, .budget = &budget };
        var dst: MemTarget = .{ .a = a, .allow_reset = true };
        defer dst.deinit();

        var ps = ParquetSink.initTarget(&out_schema, null, dst.target());
        ps.rg_rows_limit = 2;
        defer ps.deinit();
        const s = ps.sink();
        try t.expectEqual(C.Sink.Mode.staged, s.mode);

        // Attempt 0: flush RG 0, then fail writing footer bytes during commit().
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        const ids = [_]i64{ 10, 20 };
        const tags = [_]C.Text{ "a", "b" };
        try s.write(s.ctx, .{ .tile = .{
            .columns = &.{ .{ .data = .{ .int = &ids } }, .{ .data = .{ .bytes = &tags } } },
            .len = 2,
        } });
        dst.fail_after_bytes = dst.buf.items.len;
        try t.expectError(error.BrokenPipe, s.commit(s.ctx));
        s.abort(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));

        // Checked reset failure stops publication before any write.
        dst.fail_reset = true;
        try t.expectError(error.TruncateFailed, s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit }));
        s.abort(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));

        // Attempt 1 with working reset truncates to 0 and writes one clean Parquet file.
        dst.fail_reset = false;
        dst.fail_after_bytes = null;
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        try t.expectEqual(@as(usize, 0), dst.buf.items.len);
        try s.write(s.ctx, .{ .tile = .{
            .columns = &.{ .{ .data = .{ .int = &ids } }, .{ .data = .{ .bytes = &tags } } },
            .len = 2,
        } });
        try s.commit(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));

        var dm = try metadata.open(a, dst.buf.items);
        defer dm.deinit(a);
        try t.expectEqual(@as(i64, 2), dm.num_rows);
    }

    // 4. Irreversible target (`reset == null`): fails just after PAR1 -> exactly one PAR1 header, budget freed to 0.
    {
        var budget: ledger.SharedBudget = .{ .limit = 1 << 20 };
        var charged: ledger.Charged = .{ .child = a, .budget = &budget };
        var dst: MemTarget = .{ .a = a, .allow_reset = false, .fail_after_bytes = 4 };
        defer dst.deinit();

        var ps = ParquetSink.initTarget(&out_schema, null, dst.target());
        defer ps.deinit();
        const s = ps.sink();
        try t.expectEqual(C.Sink.Mode.irreversible, s.mode);

        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        try t.expectEqual(@as(usize, 0), dst.buf.items.len); // no header during begin
        try t.expectError(error.BrokenPipe, s.commit(s.ctx));
        s.abort(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        try t.expectEqualStrings("PAR1", dst.buf.items);
    }
}

test "parquet output: where row groups end depends on the rows alone, and with more memory some go on" {
    const t = std.testing;
    const ledger = @import("../../core/ledger.zig");
    const Memory = struct {
        bytes: std.ArrayList(u8) = .empty,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.bytes.appendSlice(t.allocator, bytes);
        }
    };
    const Written = struct { peak: usize, ends: []const usize };
    const columns = 8;
    const out_schema: [columns]C.Field = @splat(.{ .name = "n", .meaning = .{ .int = .{} } });
    const Way = struct {
        fn all(a: Allocator, lease: usize, tile_rows: usize) !Written {
            var budget: ledger.SharedBudget = .{ .limit = std.math.maxInt(usize) };
            var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
            var target: Memory = .{};
            defer target.bytes.deinit(t.allocator);
            var ps = ParquetSink.initTarget(&out_schema, null, .{ .ctx = &target, .write = Memory.write });
            defer ps.deinit();
            const s = ps.sink();
            try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = lease });

            const values = try a.alloc(i64, tile_rows);
            const keep = try a.alloc(u64, (tile_rows + 63) / 64);
            @memset(keep, 0xdddddddddddddddd);
            var from: usize = 0;
            while (from < 80_000) : (from += tile_rows) {
                const len = @min(tile_rows, 80_000 - from);
                for (values[0..len], from..) |*value, i| value.* = @intCast(i * 7919);
                const cols: [columns]C.Column = @splat(.{ .data = .{ .int = values[0..len] } });
                try s.write(s.ctx, .{ .tile = .{ .columns = &cols, .len = len, .keep = keep } });
            }
            try s.commit(s.ctx);

            var meta = try metadata.open(t.allocator, target.bytes.items);
            defer meta.deinit(t.allocator);
            const ends = try a.alloc(usize, meta.row_groups.items.len);
            var rows_in: usize = 0;
            for (ends, meta.row_groups.items) |*end, g| {
                rows_in += @intCast(g.num_rows);
                end.* = rows_in;
            }
            try t.expectEqual(60_000, rows_in);
            return .{ .peak = budget.peak.load(.monotonic), .ends = ends };
        }
    };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const small = try Way.all(a, min_rg_bytes, C.Lease.least_rows);
    // The keep mask has the same bits everywhere only if a tile ends with one of its words.
    for ([_]usize{ 64, 704, C.Lease.most_rows }) |tile_rows| {
        const same = try Way.all(a, min_rg_bytes, tile_rows);
        try t.expectEqualSlices(usize, small.ends, same.ends);
        try t.expectEqual(small.peak, same.peak);
    }
    // They get larger, or what is kept for the footer would.
    try t.expectEqual(C.Lease.least_rows, small.ends[0]);
    try t.expect(small.ends.len > 2 * columns and small.ends.len < 60_000 / C.Lease.least_rows * 3 / 4);
    for ([_]usize{ 1 << 20, 2 << 20, 8 << 20 }) |lease| {
        const large = try Way.all(a, lease, C.Lease.most_rows);
        try t.expect(large.ends.len < small.ends.len);
        try t.expect(large.peak > small.peak);
        for (large.ends) |end| try t.expect(std.mem.indexOfScalar(usize, small.ends, end) != null);
    }
}

test "parquet output: raw copy rejects truncated pages and strips untrusted page-header statistics" {
    const t = std.testing;
    const a = t.allocator;
    const out_schema = [_]C.Field{.{ .name = "s", .meaning = .text, .nullable = false }};

    const makeFile = struct {
        fn go(alloc: Allocator, created_by: []const u8, claimed_compressed: i32, payload: []const u8, with_stats: bool) ![]u8 {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const aa = arena.allocator();

            var hdr_w = thrift.Writer.init(aa);
            hdr_w.writeStructBegin();
            try hdr_w.writeFieldI32(1, @backingInt(schema.PageType.DATA_PAGE));
            try hdr_w.writeFieldI32(2, @intCast(payload.len));
            try hdr_w.writeFieldI32(3, claimed_compressed);
            try hdr_w.writeFieldBegin(.Struct, 5);
            hdr_w.writeStructBegin();
            try hdr_w.writeFieldI32(1, 1);
            try hdr_w.writeFieldI32(2, @backingInt(schema.Encoding.PLAIN));
            try hdr_w.writeFieldI32(3, @backingInt(schema.Encoding.RLE));
            try hdr_w.writeFieldI32(4, @backingInt(schema.Encoding.RLE));
            if (with_stats) {
                try hdr_w.writeFieldBegin(.Struct, 5);
                hdr_w.writeStructBegin();
                try hdr_w.writeFieldString(1, "z");
                try hdr_w.writeFieldString(2, "a");
                try hdr_w.writeStructEnd();
            }
            try hdr_w.writeStructEnd();
            try hdr_w.writeStructEnd();

            const chunk = try std.mem.concat(aa, u8, &.{ hdr_w.bytes(), payload });
            const elems = try flatElements(aa, &out_schema);
            const path = try aa.alloc([]const u8, 1);
            path[0] = "s";
            var encs = std.ArrayList(schema.Encoding).empty;
            try encs.append(aa, .PLAIN);
            const chunks = try aa.alloc(schema.ColumnChunk, 1);
            chunks[0] = .{
                .file_path = null,
                .file_offset = magic.len,
                .meta_data = .{
                    .type = .BYTE_ARRAY,
                    .encodings = encs,
                    .path_in_schema = std.ArrayList([]const u8).fromOwnedSlice(path),
                    .codec = .UNCOMPRESSED,
                    .num_values = 1,
                    .total_uncompressed_size = @intCast(chunk.len),
                    .total_compressed_size = @intCast(chunk.len),
                    .data_page_offset = magic.len,
                    .dictionary_page_offset = null,
                    .index_page_offset = null,
                    .statistics = if (with_stats) .{ .min = "a", .max = "z" } else null,
                    .encoding_stats = null,
                },
            };
            var rgs = std.ArrayList(schema.RowGroup).empty;
            try rgs.append(aa, .{
                .columns = std.ArrayList(schema.ColumnChunk).fromOwnedSlice(chunks),
                .total_byte_size = @intCast(chunk.len),
                .num_rows = 1,
            });
            const fmd: schema.FileMetaData = .{
                .version = 2,
                .schema = std.ArrayList(schema.SchemaElement).fromOwnedSlice(elems),
                .num_rows = 1,
                .created_by = created_by,
                .row_groups = rgs,
            };
            var tw = thrift.Writer.init(aa);
            try fmd.write(&tw);
            var len_le: [4]u8 = undefined;
            std.mem.writeInt(u32, &len_le, @intCast(tw.bytes().len), .little);
            return std.mem.concat(alloc, u8, &.{ &magic, chunk, tw.bytes(), &len_le, &magic });
        }
    }.go;

    const payload = "\x02\x00\x00\x00hi";

    // 1. Truncated page under both trusted and untrusted writers refuses with TruncatedPage and emits zero bytes.
    for ([_][]const u8{ schema.ZPQ_CREATED_BY, "parquet-mr version 1.6.0" }) |writer_name| {
        const bad = try makeFile(a, writer_name, @intCast(payload.len + 10), payload, false);
        defer a.free(bad);
        var meta = try metadata.open(a, bad);
        defer meta.deinit(a);
        const f = try makeFrameForRg(bad, &meta, 0);
        var offer = f.offer;
        offer.frame.metadata = &f.desc;

        const ps = try ParquetSink.init(a, &out_schema, null);
        defer ps.deinit();
        try t.expectError(error.TruncatedPage, ps.sink().write(ps.sink().ctx, offer));
        try t.expectEqual(@as(usize, 0), ps.bytes_written);
        try t.expect(!ps.dirty);
        try t.expectEqual(@as(usize, 0), ps.mem_buf.items.len);
    }

    // 2. Valid parquet-mr BYTE_ARRAY chunk strips untrusted page-header and footer statistics while remaining readable.
    {
        const good = try makeFile(a, "parquet-mr version 1.6.0", @intCast(payload.len), payload, true);
        defer a.free(good);
        var meta = try metadata.open(a, good);
        defer meta.deinit(a);
        const f = try makeFrameForRg(good, &meta, 0);
        var offer = f.offer;
        offer.frame.metadata = &f.desc;

        const ps = try ParquetSink.init(a, &out_schema, null);
        defer ps.deinit();
        try ps.sink().write(ps.sink().ctx, offer);
        try ps.sink().commit(ps.sink().ctx);

        var dm = try metadata.open(a, ps.committed);
        defer dm.deinit(a);
        const cm = dm.row_groups.items[0].columns.items[0].meta_data.?;
        try t.expect(cm.statistics == null);
        const rng = fastpath.chunkRange(&cm, ps.committed.len).?;
        const out_chunk = ps.committed[rng.start .. rng.start + rng.len];
        var hdr_r = thrift.Reader.init(out_chunk);
        const out_hdr = try schema.PageHeader.read(&hdr_r);
        try t.expectEqual(@as(i32, @intCast(payload.len)), out_hdr.compressed_page_size);
        try t.expectEqualSlices(u8, payload, out_chunk[hdr_r.pos..][0..payload.len]);
        // Confirm page-header statistics were stripped (header is strictly shorter than source header).
        const src_cm = meta.row_groups.items[0].columns.items[0].meta_data.?;
        const src_rng = fastpath.chunkRange(&src_cm, good.len).?;
        var src_r = thrift.Reader.init(good[src_rng.start .. src_rng.start + src_rng.len]);
        _ = try schema.PageHeader.read(&src_r);
        try t.expect(hdr_r.pos < src_r.pos);
    }
}

test "parquet output: untrusted multi-RG raw copy streams without buffering row groups" {
    const t = std.testing;
    const a = t.allocator;
    const ledger = @import("../../core/ledger.zig");
    const out_schema = [_]C.Field{.{ .name = "s", .meaning = .text, .nullable = false }};
    const num_rgs = 4;
    const rows_per_rg = 8192;
    const val = "0123456789abcdef"; // 16 bytes -> 20 bytes/row -> ~160 KiB payload per RG

    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();

    var payload: std.ArrayList(u8) = .empty;
    for (0..rows_per_rg) |_| {
        var len_le: [4]u8 = undefined;
        std.mem.writeInt(u32, &len_le, @intCast(val.len), .little);
        try payload.appendSlice(aa, &len_le);
        try payload.appendSlice(aa, val);
    }

    var hdr_w = thrift.Writer.init(aa);
    hdr_w.writeStructBegin();
    try hdr_w.writeFieldI32(1, @backingInt(schema.PageType.DATA_PAGE));
    try hdr_w.writeFieldI32(2, @intCast(payload.items.len));
    try hdr_w.writeFieldI32(3, @intCast(payload.items.len));
    try hdr_w.writeFieldBegin(.Struct, 5);
    hdr_w.writeStructBegin();
    try hdr_w.writeFieldI32(1, rows_per_rg);
    try hdr_w.writeFieldI32(2, @backingInt(schema.Encoding.PLAIN));
    try hdr_w.writeFieldI32(3, @backingInt(schema.Encoding.RLE));
    try hdr_w.writeFieldI32(4, @backingInt(schema.Encoding.RLE));
    try hdr_w.writeFieldBegin(.Struct, 5);
    hdr_w.writeStructBegin();
    try hdr_w.writeFieldString(1, "zzz");
    try hdr_w.writeFieldString(2, "aaa");
    try hdr_w.writeStructEnd();
    try hdr_w.writeStructEnd();
    try hdr_w.writeStructEnd();
    const chunk = try std.mem.concat(aa, u8, &.{ hdr_w.bytes(), payload.items });

    var file_buf: std.ArrayList(u8) = .empty;
    defer file_buf.deinit(a);
    try file_buf.appendSlice(a, &magic);

    const elems = try flatElements(aa, &out_schema);
    var rgs = std.ArrayList(schema.RowGroup).empty;
    for (0..num_rgs) |_| {
        const pos: i64 = @intCast(file_buf.items.len);
        try file_buf.appendSlice(a, chunk);
        const path = try aa.alloc([]const u8, 1);
        path[0] = "s";
        var encs = std.ArrayList(schema.Encoding).empty;
        try encs.append(aa, .PLAIN);
        const chunks = try aa.alloc(schema.ColumnChunk, 1);
        chunks[0] = .{
            .file_path = null,
            .file_offset = pos,
            .meta_data = .{
                .type = .BYTE_ARRAY,
                .encodings = encs,
                .path_in_schema = std.ArrayList([]const u8).fromOwnedSlice(path),
                .codec = .UNCOMPRESSED,
                .num_values = rows_per_rg,
                .total_uncompressed_size = @intCast(chunk.len),
                .total_compressed_size = @intCast(chunk.len),
                .data_page_offset = pos,
                .dictionary_page_offset = null,
                .index_page_offset = null,
                .statistics = .{ .min = "aaa", .max = "zzz" },
                .encoding_stats = null,
            },
        };
        try rgs.append(aa, .{
            .columns = std.ArrayList(schema.ColumnChunk).fromOwnedSlice(chunks),
            .total_byte_size = @intCast(chunk.len),
            .num_rows = rows_per_rg,
        });
    }
    const fmd: schema.FileMetaData = .{
        .version = 2,
        .schema = std.ArrayList(schema.SchemaElement).fromOwnedSlice(elems),
        .num_rows = num_rgs * rows_per_rg,
        .created_by = "parquet-mr version 1.6.0",
        .row_groups = rgs,
    };
    var tw = thrift.Writer.init(aa);
    try fmd.write(&tw);
    var len_le: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_le, @intCast(tw.bytes().len), .little);
    try file_buf.appendSlice(a, tw.bytes());
    try file_buf.appendSlice(a, &len_le);
    try file_buf.appendSlice(a, &magic);

    var src_meta = try metadata.open(a, file_buf.items);
    defer src_meta.deinit(a);

    const Memory = struct {
        bytes: std.ArrayList(u8) = .empty,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.bytes.appendSlice(t.allocator, bytes);
        }
    };
    var target: Memory = .{};
    defer target.bytes.deinit(a);

    var budget: ledger.SharedBudget = .{ .limit = 64 * 1024 };
    var charged: ledger.Charged = .{ .child = a, .budget = &budget };
    var ps = ParquetSink.initTarget(&out_schema, null, .{ .ctx = &target, .write = Memory.write });
    defer ps.deinit();
    const s = ps.sink();
    try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });

    for (0..num_rgs) |rg_i| {
        const f = try makeFrameForRg(file_buf.items, &src_meta, rg_i);
        var offer = f.offer;
        offer.frame.metadata = &f.desc;
        try s.write(s.ctx, offer);
    }
    try s.commit(s.ctx);

    try t.expectEqual(@as(usize, num_rgs), ps.raw_rgs_copied);
    try t.expectEqual(@as(usize, 0), ps.tile_rgs_encoded);
    try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    try t.expect(budget.peak.load(.monotonic) < 32 * 1024);

    var dm = try metadata.open(a, target.bytes.items);
    defer dm.deinit(a);
    try t.expectEqual(@as(usize, num_rgs), dm.row_groups.items.len);
    try t.expectEqual(@as(i64, num_rgs * rows_per_rg), dm.num_rows);
    for (0..num_rgs) |rg_i| {
        const cm = dm.row_groups.items[rg_i].columns.items[0].meta_data.?;
        try t.expect(cm.statistics == null);
        const rng = fastpath.chunkRange(&cm, target.bytes.items.len).?;
        const out_chunk = target.bytes.items[rng.start .. rng.start + rng.len];
        var hdr_r = thrift.Reader.init(out_chunk);
        const out_hdr = try schema.PageHeader.read(&hdr_r);
        try t.expectEqual(@as(i32, @intCast(payload.items.len)), out_hdr.compressed_page_size);
        try t.expectEqualSlices(u8, payload.items, out_chunk[hdr_r.pos..][0..payload.items.len]);
        try t.expect(hdr_r.pos < hdr_w.bytes().len);
    }
}

test "parquet output: --codec encodes tiles and recompresses raw row groups for every codec" {
    const t = std.testing;
    const a = t.allocator;
    const ledger = @import("../../core/ledger.zig");
    const out_schema = [_]C.Field{
        .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "tag", .meaning = .text, .nullable = true },
    };

    const all_codecs = [_]schema.CompressionCodec{ .SNAPPY, .ZSTD, .GZIP, .LZ4_RAW, .UNCOMPRESSED };
    const n = 256;
    var ks: [n]i64 = undefined;
    var tags: [n][]const u8 = undefined;
    var tag_valid: [(n + 63) / 64]u64 = @splat(0);
    const pool = [_][]const u8{ "alpha", "beta", "gamma", "delta" };
    for (0..n) |i| {
        ks[i] = @as(i64, @intCast(i)) * 7 - 50;
        if (i % 5 != 0) {
            tags[i] = pool[i % pool.len];
            tag_valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
        } else {
            tags[i] = "";
        }
    }
    const cols = [_]C.Column{
        .{ .valid = &.{}, .data = .{ .int = &ks } },
        .{ .valid = &tag_valid, .data = .{ .bytes = &tags } },
    };
    const tile: C.Tile = .{ .len = n, .columns = &cols };

    // 1. Tile encoding for every codec + readback verification + zero leaked lease bytes.
    var snappy_file: []u8 = &.{};
    defer a.free(snappy_file);
    var zstd_file: []u8 = &.{};
    defer a.free(zstd_file);

    for (all_codecs) |codec| {
        var budget: ledger.SharedBudget = .{ .limit = 8 * 1024 * 1024 };
        var charged: ledger.Charged = .{ .child = a, .budget = &budget };
        const ps = try ParquetSink.init(a, &out_schema, null);
        defer ps.deinit();
        ps.options.codec = codec;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        try s.write(s.ctx, .{ .tile = tile });
        try s.commit(s.ctx);

        try t.expectEqual(@as(usize, 1), ps.tile_rgs_encoded);
        try t.expectEqual(@as(usize, 0), ps.raw_rgs_copied);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));

        var dm = try metadata.open(a, ps.committed);
        defer dm.deinit(a);
        try t.expectEqual(@as(usize, 1), dm.row_groups.items.len);
        for (dm.row_groups.items[0].columns.items) |col| {
            try t.expectEqual(codec, col.meta_data.?.codec);
        }
        const got_k = try readInt64Chunk(a, ps.committed, &dm, 0, 0);
        defer a.free(got_k);
        try t.expectEqualSlices(i64, &ks, got_k);

        // Decode dictionary/nullable text column too.
        var dec_arena = std.heap.ArenaAllocator.init(a);
        defer dec_arena.deinit();
        const tag_cm = dm.row_groups.items[0].columns.items[1].meta_data.?;
        const tag_rng = fastpath.chunkRange(&tag_cm, ps.committed.len).?;
        var rdr = column_mod.ColumnChunkReader([]const u8).init(
            ps.committed[tag_rng.start .. tag_rng.start + tag_rng.len],
            tag_cm.codec,
            .{ .max_def = 1, .max_rep = 0 },
            dec_arena.allocator(),
        );
        const got_tags = try dec_arena.allocator().alloc([]const u8, n);
        const got_defs = try dec_arena.allocator().alloc(u32, n);
        try t.expectEqual(@as(usize, n), try rdr.decodeWithLevels(got_tags, got_defs));
        for (0..n) |i| {
            const want_present = (i % 5 != 0);
            try t.expectEqual(@as(u32, @intFromBool(want_present)), got_defs[i]);
            if (want_present) try t.expectEqualStrings(tags[i], got_tags[i]);
        }

        if (codec == .SNAPPY) snappy_file = try a.dupe(u8, ps.committed);
        if (codec == .ZSTD) zstd_file = try a.dupe(u8, ps.committed);
    }

    // 2. Raw row-group copy: same codec is byte-identical copy; other codecs stream-recompress.
    var snappy_meta = try metadata.open(a, snappy_file);
    defer snappy_meta.deinit(a);
    var zstd_meta = try metadata.open(a, zstd_file);
    defer zstd_meta.deinit(a);

    var verbatim_copy: []u8 = &.{};
    defer a.free(verbatim_copy);
    {
        const ps = try ParquetSink.init(a, &out_schema, null);
        defer ps.deinit();
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 8 * 1024 * 1024 });
        const f = try makeFrameForRg(snappy_file, &snappy_meta, 0);
        var offer = f.offer;
        offer.frame.metadata = &f.desc;
        try s.write(s.ctx, offer);
        try s.commit(s.ctx);
        try t.expectEqual(@as(usize, 1), ps.raw_rgs_copied);
        try t.expectEqual(@as(usize, 0), ps.chunks_recompressed);
        verbatim_copy = try a.dupe(u8, ps.committed);
    }

    for (all_codecs) |to| {
        var budget: ledger.SharedBudget = .{ .limit = 8 * 1024 * 1024 };
        var charged: ledger.Charged = .{ .child = a, .budget = &budget };
        const ps = try ParquetSink.init(a, &out_schema, null);
        defer ps.deinit();
        ps.options.codec = to;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        const f = try makeFrameForRg(snappy_file, &snappy_meta, 0);
        var offer = f.offer;
        offer.frame.metadata = &f.desc;
        try s.write(s.ctx, offer);
        try s.commit(s.ctx);

        try t.expectEqual(@as(usize, 1), ps.raw_rgs_copied);
        try t.expectEqual(@as(usize, 0), ps.tile_rgs_encoded);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        if (to == .SNAPPY) {
            try t.expectEqual(@as(usize, 0), ps.chunks_recompressed);
            try t.expectEqualSlices(u8, verbatim_copy, ps.committed);
        } else {
            try t.expectEqual(@as(usize, 2), ps.chunks_recompressed);
        }

        var dm = try metadata.open(a, ps.committed);
        defer dm.deinit(a);
        for (dm.row_groups.items[0].columns.items) |col| {
            try t.expectEqual(to, col.meta_data.?.codec);
        }
        const got_k = try readInt64Chunk(a, ps.committed, &dm, 0, 0);
        defer a.free(got_k);
        try t.expectEqualSlices(i64, &ks, got_k);
    }

    // 3. Mixed-codec input (RG 0 SNAPPY + RG 1 ZSTD): null keeps both, SNAPPY recompresses only RG 1, GZIP recompresses both.
    for ([_]?schema.CompressionCodec{ null, .SNAPPY, .GZIP }) |target_codec| {
        const ps = try ParquetSink.init(a, &out_schema, null);
        defer ps.deinit();
        ps.options.codec = target_codec;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 8 * 1024 * 1024 });
        const f0 = try makeFrameForRg(snappy_file, &snappy_meta, 0);
        var offer0 = f0.offer;
        offer0.frame.metadata = &f0.desc;
        try s.write(s.ctx, offer0);
        const f1 = try makeFrameForRg(zstd_file, &zstd_meta, 0);
        var offer1 = f1.offer;
        offer1.frame.metadata = &f1.desc;
        try s.write(s.ctx, offer1);
        try s.commit(s.ctx);

        const expected_recompressed: usize = if (target_codec == null) 0 else if (target_codec.? == .SNAPPY) 2 else 4;
        try t.expectEqual(expected_recompressed, ps.chunks_recompressed);
        var dm = try metadata.open(a, ps.committed);
        defer dm.deinit(a);
        try t.expectEqual(@as(usize, 2), dm.row_groups.items.len);
        const want0 = target_codec orelse .SNAPPY;
        const want1 = target_codec orelse .ZSTD;
        for (dm.row_groups.items[0].columns.items) |col| try t.expectEqual(want0, col.meta_data.?.codec);
        for (dm.row_groups.items[1].columns.items) |col| try t.expectEqual(want1, col.meta_data.?.codec);
        for (0..2) |rg_i| {
            const got_k = try readInt64Chunk(a, ps.committed, &dm, rg_i, 0);
            defer a.free(got_k);
            try t.expectEqualSlices(i64, &ks, got_k);
        }
    }
}

test "parquet output: --codec refuses unsupported source codec before writing and cleans up on corrupt page" {
    const t = std.testing;
    const a = t.allocator;
    const ledger = @import("../../core/ledger.zig");
    const out_schema = [_]C.Field{
        .{ .name = "rg_id", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "tag", .meaning = .text, .nullable = true },
    };

    const base = try makeTestParquet3Rgs(a, &out_schema);
    defer a.free(base);
    var src_meta = try metadata.open(a, base);
    defer src_meta.deinit(a);

    // 1. Unsupported source codec (BROTLI on column 1) must fail BEFORE writing any bytes to an irreversible target.
    const Memory = struct {
        bytes: std.ArrayList(u8) = .empty,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.bytes.appendSlice(t.allocator, bytes);
        }
    };
    {
        var brotli_meta = try metadata.open(a, base);
        defer brotli_meta.deinit(a);
        brotli_meta.row_groups.items[0].columns.items[1].meta_data.?.codec = .BROTLI;

        var target: Memory = .{};
        defer target.bytes.deinit(a);
        var budget: ledger.SharedBudget = .{ .limit = 4 * 1024 * 1024 };
        var charged: ledger.Charged = .{ .child = a, .budget = &budget };
        var ps = ParquetSink.initTarget(&out_schema, null, .{ .ctx = &target, .write = Memory.write });
        defer ps.deinit();
        ps.options.codec = .ZSTD;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        const f = try makeFrameForRg(base, &brotli_meta, 0);
        var offer = f.offer;
        offer.frame.metadata = &f.desc;
        try t.expectError(error.UnsupportedCodec, s.write(s.ctx, offer));
        s.abort(s.ctx);
        try t.expectEqual(@as(usize, 0), target.bytes.items.len);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    }

    // 2. Corrupt compressed page body fails decompression and releases all lease memory on abort.
    {
        const corrupt = try a.dupe(u8, base);
        defer a.free(corrupt);
        const cm = src_meta.row_groups.items[0].columns.items[0].meta_data.?;
        const rng = fastpath.chunkRange(&cm, corrupt.len).?;
        var r = thrift.Reader.init(corrupt[rng.start .. rng.start + rng.len]);
        _ = try schema.PageHeader.read(&r);
        // Flip every byte of the compressed Snappy body after the PageHeader.
        for (corrupt[rng.start + r.pos .. rng.start + rng.len]) |*b| b.* ^= 0xFF;

        var budget: ledger.SharedBudget = .{ .limit = 4 * 1024 * 1024 };
        var charged: ledger.Charged = .{ .child = a, .budget = &budget };
        const ps = try ParquetSink.init(a, &out_schema, null);
        defer ps.deinit();
        ps.options.codec = .ZSTD;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        const f = try makeFrameForRg(corrupt, &src_meta, 0);
        var offer = f.offer;
        offer.frame.metadata = &f.desc;
        try t.expectError(error.DecompressionFailed, s.write(s.ctx, offer));
        s.abort(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    }

    // 3. Staged retry (abort -> begin) preserves options.codec across attempts on both raw and tile writes.
    {
        var budget: ledger.SharedBudget = .{ .limit = 4 * 1024 * 1024 };
        var charged: ledger.Charged = .{ .child = a, .budget = &budget };
        const ps = try ParquetSink.init(a, &out_schema, null);
        defer ps.deinit();
        ps.options.codec = .ZSTD;
        const s = ps.sink();

        // Attempt 0 writes a row group then aborts.
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        const f0 = try makeFrameForRg(base, &src_meta, 0);
        var offer0 = f0.offer;
        offer0.frame.metadata = &f0.desc;
        try s.write(s.ctx, offer0);
        s.abort(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));

        // Attempt 1 restarts from byte 0 and must still recompress to ZSTD.
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        try s.write(s.ctx, offer0);
        try s.commit(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        try t.expectEqual(@as(usize, 2), ps.chunks_recompressed);

        var dm = try metadata.open(a, ps.committed);
        defer dm.deinit(a);
        try t.expectEqual(@as(usize, 1), dm.row_groups.items.len);
        for (dm.row_groups.items[0].columns.items) |col| {
            try t.expectEqual(schema.CompressionCodec.ZSTD, col.meta_data.?.codec);
        }
        const got = try readInt64Chunk(a, ps.committed, &dm, 0, 0);
        defer a.free(got);
        try t.expectEqualSlices(i64, &.{ 1, 2, 3, 4 }, got);
    }
}
