//! Streaming Parquet output sink implementing `contract.Sink`.
//!
//! Finished row groups are written to the output `Target` as soon as they are ready, and all buffered
//! tiles, out-of-order staged frames, footer metadata, and encoder scratch are charged to the attempt's
//! `Lease` (and freed on both `commit` and `abort`).
//!
//! - Ordered tile streams (`.limit` keeper): tiles accumulate up to the target row-group size (clamped to
//!   the attempt's memory budget), encode directly to `Target`, and free their tile buffers immediately.
//! - Raw-copy streams (`.copy` keeper): in-order raw frames stream straight to `Target` without copying
//!   compressed chunk bytes; out-of-order segments wait on the attempt's `Lease` and flush as soon as
//!   `endSegment` completes the missing prefix.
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
const filter_eval = @import("../../core/filter/eval.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const column_mod = @import("../../core/parquet/column.zig");
const Allocator = std.mem.Allocator;

pub const parquet_rg_format = frame.format;
pub const RawRowGroup = frame.RawRowGroup;
pub const default_rg_rows: usize = 122_880;
pub const default_rg_bytes: usize = 64 * 1024 * 1024;
const min_rg_bytes: usize = 64 * 1024;
const magic: [4]u8 = .{ 'P', 'A', 'R', '1' };
const futex_io = std.Io.Threaded.global_single_threaded.io();

/// Where Parquet bytes are written. Providing `reset` makes the sink `.staged` (retryable after a
/// checked truncate+rewind at the next `begin`); leaving `reset == null` makes it `.irreversible`.
pub const Target = struct {
    ctx: *anyopaque,
    write: *const fn (*anyopaque, []const u8) anyerror!void,
    reset: ?*const fn (*anyopaque) anyerror!void = null,
};

const StagedFrame = struct {
    /// Owns `rg`, `orig_starts`, and `chunk_bytes` on the attempt's `Lease`; freed as soon as flushed.
    arena: std.heap.ArenaAllocator,
    rg: schema.RowGroup,
    orig_starts: []usize,
    chunk_bytes: [][]const u8,

    fn deinit(self: *StagedFrame) void {
        self.arena.deinit();
    }
};

const PendingSeg = struct {
    ended: bool = false,
    frame: ?StagedFrame = null,
    tiles: ?rows.RowSet = null,

    fn deinit(self: *PendingSeg) void {
        if (self.frame) |*f| f.deinit();
        self.frame = null;
        if (self.tiles) |*t| t.deinit();
        self.tiles = null;
    }
};

pub const ParquetSink = struct {
    /// Non-null only for `ParquetSink.init(a, ...)` heap/memory-backed test instances.
    fallback_alloc: ?Allocator = null,
    out_schema: C.Schema,
    /// External byte target when constructed via `initTarget`; null means use internal `mem_buf`.
    ext_target: ?Target = null,
    write_lock: std.Io.Mutex = .init,

    /// Attempt-scoped lease installed by `begin()` (null only in standalone unit tests that skip `drive.run`).
    lease: ?C.Lease = null,
    /// True when the final keeper is `.copy` (out-of-order segments with `endSegment`).
    copy_segments: bool = false,
    /// Configurable row-group flush thresholds (clamped by `lease.bytes` in `begin()`).
    rg_rows_limit: usize = default_rg_rows,
    rg_bytes_limit: usize = default_rg_bytes,
    effective_rg_bytes: usize = default_rg_bytes,

    /// Attempt-scoped allocations (all backed by `self.alloc()`, freed on BOTH `commit` and `abort`).
    footer_arena: ?std.heap.ArenaAllocator = null,
    source_schema: ?[]schema.SchemaElement = null,
    row_groups: std.ArrayList(schema.RowGroup) = .empty,
    cur_tiles: ?rows.RowSet = null,
    pending: std.AutoHashMapUnmanaged(u64, PendingSeg) = .empty,

    /// Per-attempt streaming state.
    next_ordinal: u64 = 0,
    bytes_written: usize = 0,
    total_rows: i64 = 0,
    header_written: bool = false,
    /// True once any external write has been attempted; cleared only after a successful `reset()`.
    dirty: bool = false,
    needs_reset: bool = false,

    /// Backing buffer for `ParquetSink.init(a, out_schema)` (allocated on `fallback_alloc`, external to `Lease`).
    mem_buf: std.ArrayList(u8) = .empty,
    /// Final committed Parquet bytes (slice into `mem_buf` for `init()`, empty for `initTarget()`).
    committed: []const u8 = &.{},
    /// Count of raw row groups copied without decoding (for tests/diagnostics).
    raw_rgs_copied: usize = 0,
    /// Count of tile row groups encoded.
    tile_rgs_encoded: usize = 0,

    /// Streaming sink writing directly to `target` (stack-allocatable; zero heap allocation for the struct).
    pub fn initTarget(out_schema: C.Schema, target: Target) ParquetSink {
        return .{
            .out_schema = out_schema,
            .ext_target = target,
        };
    }

    /// Convenience heap-allocated memory-backed sink for tests (`committed` holds the final Parquet bytes).
    pub fn init(a: Allocator, out_schema: C.Schema) !*ParquetSink {
        const self = try a.create(ParquetSink);
        self.* = .{
            .fallback_alloc = a,
            .out_schema = out_schema,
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
            .endSegment = endSegmentFn,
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
            var it = self.pending.valueIterator();
            while (it.next()) |seg| seg.deinit();
            self.pending.deinit(a);
            self.pending = .empty;

            if (self.cur_tiles) |*t| t.deinit();
            self.cur_tiles = null;

            self.row_groups.deinit(a);
            self.row_groups = .empty;
        }
        if (self.footer_arena) |*fa| fa.deinit();
        self.footer_arena = null;
        self.source_schema = null;
        self.lease = null;
    }

    fn beginFn(ctx: *anyopaque, lease: C.Lease, copy_segments: bool) anyerror!void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        self.write_lock.lockUncancelable(futex_io);
        defer self.write_lock.unlock(futex_io);

        self.freeAttemptState();
        self.lease = lease;
        self.copy_segments = copy_segments;
        self.next_ordinal = 0;
        self.bytes_written = 0;
        self.total_rows = 0;
        self.header_written = false;
        self.raw_rgs_copied = 0;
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
                self.copy_segments = true;
                try self.handleFrame(f, g);
            },
            .tile => |t| {
                if (t.columns.len != self.out_schema.len) return error.SchemaMismatch;
                if (self.copy_segments) {
                    try self.handleCopyTile(t);
                } else {
                    try self.handleOrderedTile(t);
                }
            },
        }
    }

    fn endSegmentFn(ctx: *anyopaque, ordinal: u64) anyerror!void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        self.write_lock.lockUncancelable(futex_io);
        defer self.write_lock.unlock(futex_io);

        self.copy_segments = true;
        if (ordinal < self.next_ordinal) return;
        const gop = try self.pending.getOrPut(self.alloc(), ordinal);
        if (!gop.found_existing) gop.value_ptr.* = .{};
        gop.value_ptr.ended = true;
        try self.flushReadyPrefix();
    }

    fn handleOrderedTile(self: *ParquetSink, t: C.Tile) !void {
        if (self.cur_tiles == null) {
            self.cur_tiles = try rows.RowSet.initSchema(self.alloc(), self.out_schema);
        }
        _ = try self.cur_tiles.?.append(t);
        const cur = &self.cur_tiles.?;
        if (cur.len >= self.rg_rows_limit or estimatedRowSetBytes(cur, self.out_schema) >= self.effective_rg_bytes) {
            try self.flushTileSet(cur, false);
            cur.deinit();
            self.cur_tiles = null;
        }
    }

    fn handleCopyTile(self: *ParquetSink, t: C.Tile) !void {
        if (t.segment < self.next_ordinal) return error.OutOfOrderSegment;
        const gop = try self.pending.getOrPut(self.alloc(), t.segment);
        if (!gop.found_existing) gop.value_ptr.* = .{};
        const seg = gop.value_ptr;
        if (seg.tiles == null) {
            seg.tiles = try rows.RowSet.initSchema(self.alloc(), self.out_schema);
        }
        _ = try seg.tiles.?.append(t);
        // If this segment is at the head and its partial tiles exceed the target RG size, stream it out now.
        if (t.segment == self.next_ordinal and seg.frame == null) {
            const cur = &seg.tiles.?;
            if (cur.len >= self.rg_rows_limit or estimatedRowSetBytes(cur, self.out_schema) >= self.effective_rg_bytes) {
                try self.flushTileSet(cur, true);
                cur.deinit();
                seg.tiles = null;
            }
        }
    }

    fn handleFrame(self: *ParquetSink, f: C.Frame, g: *const frame.RawRowGroup) !void {
        const src_cols = g.rg.columns.items;
        if (f.chunks.len != 0 and f.chunks.len != src_cols.len) return error.InvalidColumnOffsets;

        // Reject raw frames whose physical+logical+repetition schema disagrees with the settled output
        // schema or with an earlier frame/tile RG (e.g. drifted glob files).
        try checkFrameSchema(g.meta.schema.items, self.out_schema, self.source_schema);

        if (self.source_schema == null) {
            self.source_schema = try cloneSchemaElements(self.footerAllocator(), g.meta.schema.items);
        }

        // Fast zero-copy path: segment is at the output head and has no pending partial tiles.
        if (f.ordinal == self.next_ordinal and self.pending.get(f.ordinal) == null and self.cur_tiles == null) {
            try self.writeRawFrameDirect(f, g);
            self.next_ordinal += 1;
            try self.flushReadyPrefix();
            return;
        }

        // Out-of-order raw frame: deep-copy chunk bytes & cloned RowGroup on the attempt's `Lease`.
        var seg_arena = std.heap.ArenaAllocator.init(self.alloc());
        errdefer seg_arena.deinit();
        const sa = seg_arena.allocator();

        const rg_clone = try cloneRowGroup(sa, g.rg);
        const orig_starts = try sa.alloc(usize, src_cols.len);
        const chunk_bytes = try sa.alloc([]const u8, src_cols.len);

        const max_file_len = g.byte_origin +| f.bytes.len;
        for (src_cols, rg_clone.columns.items, orig_starts, chunk_bytes, 0..) |*src_col, *dst_col, *orig_start, *dst_bytes, ci| {
            const cm = src_col.meta_data orelse return error.InvalidColumnOffsets;
            const rng = fastpath.chunkRange(&cm, max_file_len) orelse return error.InvalidColumnOffsets;
            orig_start.* = rng.start;
            const borrowed_slice = try resolveBorrowedChunk(f, g, rng, ci);
            dst_bytes.* = try sa.dupe(u8, borrowed_slice);
            if (fastpath.writerPolicy(src_col, g.meta) != .trust) {
                if (dst_col.meta_data) |*dm| dm.statistics = null;
            }
        }

        const gop = try self.pending.getOrPut(self.alloc(), f.ordinal);
        if (!gop.found_existing) gop.value_ptr.* = .{};
        if (gop.value_ptr.frame != null) return error.DuplicateSegment;
        gop.value_ptr.frame = .{
            .arena = seg_arena,
            .rg = rg_clone,
            .orig_starts = orig_starts,
            .chunk_bytes = chunk_bytes,
        };
        gop.value_ptr.ended = true;
        try self.flushReadyPrefix();
    }

    fn writeRawFrameDirect(self: *ParquetSink, f: C.Frame, g: *const frame.RawRowGroup) !void {
        const src_cols = g.rg.columns.items;
        const max_file_len = g.byte_origin +| f.bytes.len;
        const fa = self.footerAllocator();

        // Validate all chunk offsets, clone metadata, and reserve row_groups BEFORE emitting external bytes.
        try self.row_groups.ensureUnusedCapacity(self.alloc(), 1);
        const rg_clone = try cloneRowGroup(fa, g.rg);
        for (src_cols, rg_clone.columns.items, 0..) |*src_col, *dst_col, ci| {
            const cm = src_col.meta_data orelse return error.InvalidColumnOffsets;
            const rng = fastpath.chunkRange(&cm, max_file_len) orelse return error.InvalidColumnOffsets;
            _ = try resolveBorrowedChunk(f, g, rng, ci);
            if (fastpath.writerPolicy(src_col, g.meta) != .trust) {
                if (dst_col.meta_data) |*dm| dm.statistics = null;
            }
        }

        try self.ensureHeader();
        for (src_cols, rg_clone.columns.items, 0..) |*src_col, *dst_col, ci| {
            const cm = src_col.meta_data.?;
            const rng = fastpath.chunkRange(&cm, max_file_len).?;
            const borrowed = try resolveBorrowedChunk(f, g, rng, ci);
            const dest_pos = self.bytes_written;
            try self.emitBytes(borrowed);
            const delta: i64 = @as(i64, @intCast(dest_pos)) - @as(i64, @intCast(rng.start));
            dst_col.* = fastpath.shiftChunk(dst_col, delta);
        }

        self.row_groups.appendAssumeCapacity(.{
            .columns = rg_clone.columns,
            .total_byte_size = fastpath.uncompressedBytes(rg_clone.columns.items),
            .num_rows = rg_clone.num_rows,
        });
        self.total_rows += rg_clone.num_rows;
        self.raw_rgs_copied += 1;
    }

    fn writeStagedFrame(self: *ParquetSink, sf: *const StagedFrame) !void {
        const fa = self.footerAllocator();
        try self.row_groups.ensureUnusedCapacity(self.alloc(), 1);
        const rg_clone = try cloneRowGroup(fa, &sf.rg);
        try self.ensureHeader();
        for (rg_clone.columns.items, sf.orig_starts, sf.chunk_bytes) |*dst_col, orig_start, raw_bytes| {
            const dest_pos = self.bytes_written;
            try self.emitBytes(raw_bytes);
            const delta: i64 = @as(i64, @intCast(dest_pos)) - @as(i64, @intCast(orig_start));
            dst_col.* = fastpath.shiftChunk(dst_col, delta);
        }
        self.row_groups.appendAssumeCapacity(.{
            .columns = rg_clone.columns,
            .total_byte_size = fastpath.uncompressedBytes(rg_clone.columns.items),
            .num_rows = rg_clone.num_rows,
        });
        self.total_rows += rg_clone.num_rows;
        self.raw_rgs_copied += 1;
    }

    fn flushReadyPrefix(self: *ParquetSink) !void {
        while (self.pending.getPtr(self.next_ordinal)) |seg_ptr| {
            if (!seg_ptr.ended) break;
            var seg = self.pending.fetchRemove(self.next_ordinal).?.value;
            defer seg.deinit();
            try self.flushPendingSegment(&seg);
            self.next_ordinal += 1;
        }
    }

    fn flushPendingSegment(self: *ParquetSink, seg: *PendingSeg) !void {
        if (seg.frame) |*sf| {
            try self.writeStagedFrame(sf);
        } else if (seg.tiles) |*t| {
            if (t.len > 0) try self.flushTileSet(t, true);
        }
    }

    fn flushTileSet(self: *ParquetSink, tiles: *const rows.RowSet, sort_by_pos: bool) !void {
        const n = tiles.len;
        if (n == 0) return;

        const a = self.alloc();
        const fa = self.footerAllocator();
        if (self.source_schema == null) {
            self.source_schema = try buildSchemaElements(fa, self.out_schema, self.copy_segments);
        }
        const out_elems = self.source_schema.?;

        var encode_arena = std.heap.ArenaAllocator.init(a);
        defer encode_arena.deinit();
        const aa = encode_arena.allocator();

        const order = try aa.alloc(usize, n);
        for (order, 0..) |*slot, i| slot.* = i;
        if (sort_by_pos and n > 1) {
            const PosCtx = struct {
                pos: []const C.Position,
                order: []usize,
                pub fn lessThan(c: @This(), i: usize, j: usize) bool {
                    return c.pos[c.order[i]].before(c.pos[c.order[j]]);
                }
                pub fn swap(c: @This(), i: usize, j: usize) void {
                    std.mem.swap(usize, &c.order[i], &c.order[j]);
                }
            };
            std.sort.pdqContext(0, order.len, PosCtx{ .pos = tiles.positions.items, .order = order });
        }

        // Encode all columns first (charged to Lease) so validation/overflow errors fail before writing bytes.
        const encoded_cols = try aa.alloc(encoder.EncodedColumn, self.out_schema.len);
        for (self.out_schema, encoded_cols, 0..) |field, *dst_enc, ci| {
            const elem = &out_elems[ci + 1];
            const nullable = elem.repetition_type == .OPTIONAL or field.nullable;
            var any_null = false;
            for (order) |r| if (tiles.value(ci, r) == null) {
                any_null = true;
                break;
            };
            const defs: ?[]const u32 = if (nullable and any_null) blk: {
                const d = try aa.alloc(u32, n);
                for (order, d) |r, *o| o.* = @intFromBool(tiles.value(ci, r) != null);
                break :blk d;
            } else null;

            const batch_col: filter_eval.Batch.Column = switch (field.meaning) {
                .decimal => blk: {
                    const vals = try aa.alloc(i128, n);
                    for (order, vals) |r, *o| o.* = if (tiles.value(ci, r)) |v| switch (v) {
                        .int => |x| x,
                        .wide => |x| x,
                        else => return error.SchemaMismatch,
                    } else 0;
                    break :blk .{ .i128 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                },
                .boolean => blk: {
                    const vals = try aa.alloc(bool, n);
                    for (order, vals) |r, *o| o.* = if (tiles.value(ci, r)) |v| v.boolean else false;
                    break :blk .{ .boolean = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                },
                .null_only => blk: {
                    const null_defs = try aa.alloc(u32, n);
                    @memset(null_defs, 0);
                    const vals = try aa.alloc(i32, n);
                    @memset(vals, 0);
                    break :blk .{ .i32 = .{ .values = vals, .def_levels = null_defs, .max_def = 1, .has_nulls = n > 0 } };
                },
                .int => |int_spec| blk: {
                    if (elem.type == .INT32) {
                        const vals = try aa.alloc(i32, n);
                        for (order, vals) |r, *o| {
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
                        break :blk .{ .i32 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                    }
                    const vals = try aa.alloc(i64, n);
                    for (order, vals) |r, *o| {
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
                    break :blk .{ .i64 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                },
                .float => blk: {
                    if (elem.type == .FIXED_LEN_BYTE_ARRAY) {
                        const raw = try aa.alloc([2]u8, n);
                        const slices = try aa.alloc([]const u8, n);
                        for (order, raw, slices) |r, *buf, *o| {
                            const half: f16 = if (tiles.value(ci, r)) |v| @floatCast(v.double) else 0;
                            std.mem.writeInt(u16, buf, @bitCast(half), .little);
                            o.* = buf;
                        }
                        break :blk .{ .string = .{ .values = slices, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                    }
                    if (elem.type == .FLOAT) {
                        const vals = try aa.alloc(f32, n);
                        for (order, vals) |r, *o| o.* = if (tiles.value(ci, r)) |v| @floatCast(v.double) else 0;
                        break :blk .{ .f32 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                    }
                    const vals = try aa.alloc(f64, n);
                    for (order, vals) |r, *o| o.* = if (tiles.value(ci, r)) |v| v.double else 0;
                    break :blk .{ .f64 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                },
                .date, .time, .timestamp => blk: {
                    if (elem.type == .INT32) {
                        const vals = try aa.alloc(i32, n);
                        for (order, vals) |r, *o| o.* = if (tiles.value(ci, r)) |v| std.math.cast(i32, v.int) orelse return error.Overflow else 0;
                        break :blk .{ .i32 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                    }
                    const vals = try aa.alloc(i64, n);
                    for (order, vals) |r, *o| o.* = if (tiles.value(ci, r)) |v| v.int else 0;
                    break :blk .{ .i64 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                },
                .int96 => blk: {
                    if (elem.type == .INT96) return error.INT96ReencodeNotSupported;
                    const vals = try aa.alloc(i64, n);
                    for (order, vals) |r, *o| {
                        o.* = if (tiles.value(ci, r)) |v|
                            std.math.cast(i64, v.wide) orelse return error.Int96OutOfRange
                        else
                            0;
                    }
                    break :blk .{ .i64 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                },
                .text, .binary, .uuid, .interval => blk: {
                    const strs = try aa.alloc([]const u8, n);
                    for (order, strs) |r, *o| o.* = if (tiles.value(ci, r)) |v| v.bytes else "";
                    break :blk .{ .string = .{ .values = strs, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                },
            };
            const path = try aa.alloc([]const u8, 1);
            path[0] = elem.name;
            dst_enc.* = try encoder.encodeColumn(aa, .{
                .values = batch_col,
                .schema_elem = elem,
                .path_in_schema = path,
                .dictionary_bloom = false,
            });
        }

        // Compute final chunk offsets and clone footer metadata BEFORE writing external bytes so
        // an OOM here cannot leave half-written bytes without a RowGroup entry.
        try self.row_groups.ensureUnusedCapacity(a, 1);
        const chunks = try aa.alloc(schema.ColumnChunk, self.out_schema.len);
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
        const rg_owned = try cloneRowGroup(fa, &rg_tmp);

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
        self.next_ordinal = 0;
        self.bytes_written = 0;
        self.total_rows = 0;
        self.header_written = false;
        self.raw_rgs_copied = 0;
        self.tile_rgs_encoded = 0;
        self.committed = &.{};
        if (had_output) self.needs_reset = true;
    }

    fn commitFn(ctx: *anyopaque) anyerror!void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        self.write_lock.lockUncancelable(futex_io);
        defer self.write_lock.unlock(futex_io);

        // Flush any remaining ordered tiles.
        if (self.cur_tiles) |*t| {
            if (t.len > 0) try self.flushTileSet(t, false);
            t.deinit();
            self.cur_tiles = null;
        }

        // Flush any remaining pending segments (e.g. standalone tests that omit `endSegment`) in ordinal order.
        if (self.pending.count() > 0) {
            const a = self.alloc();
            const ords = try a.alloc(u64, self.pending.count());
            defer a.free(ords);
            var ki: usize = 0;
            var kit = self.pending.keyIterator();
            while (kit.next()) |k| {
                ords[ki] = k.*;
                ki += 1;
            }
            std.mem.sort(u64, ords, {}, std.sort.asc(u64));
            for (ords) |ord| {
                var seg = self.pending.fetchRemove(ord).?.value;
                defer seg.deinit();
                try self.flushPendingSegment(&seg);
            }
        }

        try self.ensureHeader();

        const fa = self.footerAllocator();
        const out_elems = if (self.source_schema) |ss| ss else try buildSchemaElements(fa, self.out_schema, self.copy_segments);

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

fn resolveBorrowedChunk(f: C.Frame, g: *const frame.RawRowGroup, rng: fastpath.ByteRange, ci: usize) ![]const u8 {
    if (f.chunks.len != 0) return f.chunks[ci];
    if (rng.start < g.byte_origin) return error.InvalidColumnOffsets;
    const rel = rng.start - g.byte_origin;
    if (rel + rng.len > f.bytes.len) return error.InvalidColumnOffsets;
    return f.bytes[rel .. rel + rng.len];
}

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

/// Deep-clones `SchemaElement`s into `fa` via Thrift round-trip so every slice (`name`,
/// `logical_type_raw`, etc.) points strictly into `fa` and never into the reader's buffer.
fn cloneSchemaElements(fa: Allocator, src: []const schema.SchemaElement) ![]schema.SchemaElement {
    const out = try fa.alloc(schema.SchemaElement, src.len);
    for (src, out) |*e, *d| {
        var tw = thrift.Writer.init(fa);
        try e.write(&tw);
        const owned = try fa.dupe(u8, tw.bytes());
        var tr = thrift.Reader.init(owned);
        d.* = try schema.SchemaElement.read(&tr);
    }
    return out;
}

/// Deep-clones a `RowGroup` into `fa` via Thrift round-trip so every slice inside
/// `ColumnMetaData` (encodings, path_in_schema, statistics, key_value_metadata) points
/// strictly into `fa` and never into the reader's `FileMetaData`.
fn cloneRowGroup(fa: Allocator, src: *const schema.RowGroup) !schema.RowGroup {
    var tw = thrift.Writer.init(fa);
    try src.write(&tw);
    const owned_thrift = try fa.dupe(u8, tw.bytes());
    var tr = thrift.Reader.init(owned_thrift);
    return try schema.RowGroup.read(fa, &tr);
}

fn checkFrameSchema(
    frame_elems: []const schema.SchemaElement,
    out_schema: C.Schema,
    prev_schema: ?[]const schema.SchemaElement,
) !void {
    if (prev_schema) |prev| {
        if (prev.len != frame_elems.len) return error.SchemaMismatch;
        for (prev[1..], frame_elems[1..]) |*a, *b| {
            if (!samePhysicalAndLogical(a, b)) return error.SchemaMismatch;
        }
    }
    if (frame_elems.len != out_schema.len + 1) return error.SchemaMismatch;
    for (frame_elems[1..], out_schema) |*e, f| {
        if (!frameElemMatchesField(e, f)) return error.SchemaMismatch;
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

fn frameElemMatchesField(e: *const schema.SchemaElement, f: C.Field) bool {
    const nullable = e.repetition_type != .REQUIRED;
    if (nullable != f.nullable) return false;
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
            .STRING, .ENUM, .JSON => true,
            else => false,
        } else false,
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

fn buildSchemaElements(aa: Allocator, out_schema: C.Schema, preserve_f16: bool) ![]schema.SchemaElement {
    const elems = try aa.alloc(schema.SchemaElement, out_schema.len + 1);
    elems[0] = .{
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .name = "schema",
        .num_children = @intCast(out_schema.len),
        .converted_type = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
    for (out_schema, elems[1..]) |f, *e| {
        e.* = .{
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
                // Re-encoded FLOAT16 writes as DOUBLE (matching `engine/write.zig:coerceFloat16LeavesToDouble`).
                // Copy plans keep FLOAT16 so decoded tiles and raw FLOAT16 frames share one schema in any order.
                .f16 => if (preserve_f16) {
                    e.type = .FIXED_LEN_BYTE_ARRAY;
                    e.type_length = 2;
                    e.logical_type = .{ .FLOAT16 = .{} };
                } else {
                    e.type = .DOUBLE;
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
    }
    return elems;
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
// byte-identical proof), mixed raw + tile segment ordering, empty output,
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

fn makeFrameForRg(
    a: Allocator,
    src_bytes: []const u8,
    src_meta: *const schema.FileMetaData,
    rg_i: usize,
    ordinal: u64,
) !struct { desc: frame.RawRowGroup, chunks: [][]const u8, offer: C.Offer } {
    const rg = &src_meta.row_groups.items[rg_i];
    const span = (try fastpath.rowGroupByteRange(rg, src_bytes.len)).?;
    const rg_buf = src_bytes[span.start .. span.start + span.len];
    const chunks = try a.alloc([]const u8, rg.columns.items.len);
    for (rg.columns.items, chunks) |col, *dst| {
        const cm = col.meta_data.?;
        const rng = fastpath.chunkRange(&cm, src_bytes.len).?;
        dst.* = rg_buf[rng.start - span.start ..][0..rng.len];
    }
    const desc: frame.RawRowGroup = .{ .meta = src_meta, .rg = rg, .byte_origin = span.start };
    return .{
        .desc = desc,
        .chunks = chunks,
        .offer = .{ .frame = .{
            .ordinal = ordinal,
            .rows = @intCast(rg.num_rows),
            .format = frame.format,
            .bytes = rg_buf,
            .chunks = chunks,
        } },
    };
}

fn makeTestParquet3Rgs(a: Allocator, out_schema: C.Schema) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();

    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(a);
    try out.appendSlice(a, &magic);

    const elems = try buildSchemaElements(aa, out_schema, false);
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
    f2_desc: *const frame.RawRowGroup,
    f2_offer: C.Offer,
    f0_desc: *const frame.RawRowGroup,
    f0_offer: C.Offer,
) !void {
    const ps = try ParquetSink.init(a, out_schema);
    defer ps.deinit();
    const s = ps.sink();

    var o2 = f2_offer;
    o2.frame.metadata = f2_desc;
    var o0 = f0_offer;
    o0.frame.metadata = f0_desc;
    try s.write(s.ctx, o2);
    try s.write(s.ctx, o0);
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

        const f2 = try makeFrameForRg(a, src_bytes, &src_meta, 2, 2);
        defer a.free(f2.chunks);
        const f0 = try makeFrameForRg(a, src_bytes, &src_meta, 0, 0);
        defer a.free(f0.chunks);
        try std.testing.checkAllAllocationFailures(a, runParquetCopySink, .{ &out_schema, &f2.desc, f2.offer, &f0.desc, f0.offer });
    }

    // 2. Lifetime proof: FREE src_meta AND src_bytes BEFORE commit()!
    // Also save expected compressed chunk bytes to verify zero-decode byte-for-byte identity.
    const ps = try ParquetSink.init(a, &out_schema);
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

        // Feed RG 2 BEFORE RG 0 (out-of-order workers) and skip RG 1.
        const f2 = try makeFrameForRg(a, src_bytes, &src_meta, 2, 2);
        defer a.free(f2.chunks);
        var o2 = f2.offer;
        o2.frame.metadata = &f2.desc;
        try s.write(s.ctx, o2);

        const f0 = try makeFrameForRg(a, src_bytes, &src_meta, 0, 0);
        defer a.free(f0.chunks);
        var o0 = f0.offer;
        o0.frame.metadata = &f0.desc;
        try s.write(s.ctx, o0);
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

test "parquet output: mixed raw frames + partial tile segment, empty output, and abort" {
    const a = std.testing.allocator;
    const out_schema = [_]C.Field{
        .{ .name = "rg_id", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "tag", .meaning = .text, .nullable = true },
    };

    // 1. Mixed: raw frame ordinal 2 + partial tile segment 1 + raw frame ordinal 0 -> ordered 0, 1, 2
    {
        const ps = try ParquetSink.init(a, &out_schema);
        defer ps.deinit();
        const s = ps.sink();

        {
            const src_bytes = try makeTestParquet3Rgs(a, &out_schema);
            defer a.free(src_bytes);
            var src_meta = try metadata.open(a, src_bytes);
            defer src_meta.deinit(a);

            const f2 = try makeFrameForRg(a, src_bytes, &src_meta, 2, 2);
            defer a.free(f2.chunks);
            var o2 = f2.offer;
            o2.frame.metadata = &f2.desc;
            try s.write(s.ctx, o2);

            const ids = [_]i64{ 101, 103 };
            const strs = [_]C.Text{ "mid", "" };
            const valid = [_]u64{0b01};
            const cols = [_]C.Column{
                .{ .data = .{ .int = &ids } },
                .{ .valid = &valid, .data = .{ .bytes = &strs } },
            };
            try s.write(s.ctx, .{ .tile = .{ .columns = &cols, .len = 2, .segment = 1, .first = 0 } });

            const f0 = try makeFrameForRg(a, src_bytes, &src_meta, 0, 0);
            defer a.free(f0.chunks);
            var o0 = f0.offer;
            o0.frame.metadata = &f0.desc;
            try s.write(s.ctx, o0);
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
        const ps = try ParquetSink.init(a, &out_schema);
        defer ps.deinit();
        try ps.sink().commit(ps.sink().ctx);
        var dm = try metadata.open(a, ps.committed);
        defer dm.deinit(a);
        try std.testing.expectEqual(@as(i64, 0), dm.num_rows);
    }

    // 3. Abort discards staged rows/frames and leaves the sink reusable for a retry attempt
    {
        const ps = try ParquetSink.init(a, &out_schema);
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
    const ps = try ParquetSink.init(a, &out_schema);
    defer ps.deinit();
    const s = ps.sink();

    // Unknown frame format -> error (never panic)
    try std.testing.expectError(error.UnsupportedFrameFormat, s.write(s.ctx, .{ .frame = .{
        .ordinal = 0,
        .rows = 4,
        .format = "arrow/ipc",
    } }));

    // Valid format with null metadata -> error (never panic)
    try std.testing.expectError(error.MissingFrameMetadata, s.write(s.ctx, .{ .frame = .{
        .ordinal = 0,
        .rows = 4,
        .format = frame.format,
        .metadata = null,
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

test "parquet output: streaming flushes pruned-0 + queued-1, respects ledger, retries footer OOM with reset, and stops on irreversible PAR1 failure" {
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

    // 1. Delayed PAR1 (0 bytes on begin) + pruned segment 0 after queued segment 1 flushes immediately BEFORE commit
    //    and frees staged bytes from the charged ledger.
    {
        const src_bytes = try makeTestParquet3Rgs(a, &out_schema);
        defer a.free(src_bytes);
        var src_meta = try metadata.open(a, src_bytes);
        defer src_meta.deinit(a);

        var budget: ledger.SharedBudget = .{ .limit = 1 << 20 };
        var charged: ledger.Charged = .{ .child = a, .budget = &budget };
        var dst: MemTarget = .{ .a = a };
        defer dst.deinit();

        var ps = ParquetSink.initTarget(&out_schema, dst.target());
        defer ps.deinit();
        const s = ps.sink();

        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit }, true);
        try t.expectEqual(@as(usize, 0), dst.buf.items.len); // no PAR1 written in begin!

        // Queue segment 1 first while segment 0 is still missing: nothing written yet, queued bytes charged!
        const f1 = try makeFrameForRg(a, src_bytes, &src_meta, 1, 1);
        defer a.free(f1.chunks);
        var o1 = f1.offer;
        o1.frame.metadata = &f1.desc;
        try s.write(s.ctx, o1);
        try t.expectEqual(@as(usize, 0), dst.buf.items.len);
        const queued_used = budget.used.load(.monotonic);
        try t.expect(queued_used > 0);

        // Segment 0 was pruned -> endSegment(0) flushes segment 1 IMMEDIATELY before commit!
        try s.endSegment.?(s.ctx, 0);
        try t.expect(dst.buf.items.len > 4);
        try t.expectEqualStrings("PAR1", dst.buf.items[0..4]);
        try t.expect(budget.used.load(.monotonic) < queued_used);

        // Segment 1's own endSegment(1) is a safe no-op after flush.
        try s.endSegment.?(s.ctx, 1);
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

        var ps = ParquetSink.initTarget(&out_schema, dst.target());
        ps.rg_rows_limit = 2; // force flush every 2 rows
        defer ps.deinit();
        const s = ps.sink();

        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit }, false);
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

        var ps = ParquetSink.initTarget(&out_schema, dst.target());
        ps.rg_rows_limit = 2;
        defer ps.deinit();
        const s = ps.sink();
        try t.expectEqual(C.Sink.Mode.staged, s.mode);

        // Attempt 0: flush RG 0, then fail writing footer bytes during commit().
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit }, false);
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
        try t.expectError(error.TruncateFailed, s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit }, false));
        s.abort(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));

        // Attempt 1 with working reset truncates to 0 and writes one clean Parquet file.
        dst.fail_reset = false;
        dst.fail_after_bytes = null;
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit }, false);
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

        var ps = ParquetSink.initTarget(&out_schema, dst.target());
        defer ps.deinit();
        const s = ps.sink();
        try t.expectEqual(C.Sink.Mode.irreversible, s.mode);

        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit }, false);
        try t.expectEqual(@as(usize, 0), dst.buf.items.len); // no header during begin
        try t.expectError(error.BrokenPipe, s.commit(s.ctx));
        s.abort(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        try t.expectEqualStrings("PAR1", dst.buf.items);
    }
}
