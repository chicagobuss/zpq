//! Copied Parquet column chunks and row-group assembly for `ParquetSink`.
//!
//! Owns every chunk that comes from a source file range rather than the encoder:
//! - Whole-group contiguous copies (one 4 KiB aligned `copyRun` + shared delta per RG)
//! - Projected per-column copies (`--columns`, one 4 KiB aligned `copyRun` per kept chunk)
//! - Untrusted-statistics header rewriting (`fastpath.copyPolicyChunk`)
//! - Page-level codec recompression (`recompress.recompressChunkTo` + `OffsetIndex` remapping), by whoever writes the
//!   row group or ahead of its turn by several workers (`Recoded`)
//! - Consecutive small-group coalescing (`fastpath.coalesce.Plan`)
//! - Carried page indexes (`ColumnIndex` / `OffsetIndex`) and Bloom filters
//! - Per-attempt dup'd file descriptor cache keyed by `(source_id, file_id, stamp)` for block sharing

const std = @import("std");
const C = @import("../contract.zig");
const typed = @import("parquet_rows.zig");
const frame = @import("../../core/parquet/frame.zig");
const withoutUnknown = @import("../../core/parquet/meaning.zig").withoutUnknown;
const decimal = @import("../../core/parquet/decimal.zig");
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const fastpath = @import("../../core/writer/fastpath.zig");
const encoder = @import("../../core/writer/encoder.zig");
const column_view = @import("../../core/parquet/column_view.zig");
const recompress = @import("../../core/writer/recompress.zig");
const compression = @import("../../core/parquet/compression.zig");
const column_mod = @import("../../core/parquet/column.zig");
const bloom_mod = @import("../../core/parquet/bloom.zig");
const statistics = @import("../../core/parquet/statistics.zig");
const writer_statistics = @import("../../core/parquet/writer_statistics.zig");
const Allocator = std.mem.Allocator;
const clock = @import("../../clock.zig");
const profile = @import("../../profile.zig");
const futex_io = @import("../../core/blocking.zig").io;

/// Byte-copy accounting for future `--summary=json` reporting (`byte_copy`).
pub const ByteCopyStats = struct {
    copied: usize = 0,
    kernel: usize = 0,
    pad: usize = 0,
};

/// Descriptor duplication/close hooks provided by the output target so `engine/output/` stays free of OS I/O.
pub const FdOps = struct {
    ctx: *anyopaque,
    dup: *const fn (*anyopaque, std.posix.fd_t) ?std.posix.fd_t,
    close: *const fn (*anyopaque, std.posix.fd_t) void,
};

/// Per-attempt cache of duplicated source file descriptors for retained frames, scoped by
/// `(source_id, file_id, stamp)`. Closed on both `commit` and `abort`. Guarded by `lock` because
/// worker threads in `parquet_keeper` may pin descriptors concurrently with `ParquetSink` writes.
pub const FdCache = struct {
    allocator: Allocator,
    ops: ?FdOps,
    lock: std.Io.Mutex = .init,
    map: std.AutoHashMapUnmanaged(Key, ?std.posix.fd_t) = .empty,

    const Key = struct {
        source_id: usize,
        file_id: usize,
        stamp: frame.RawRowGroup.Stamp,
    };

    pub fn init(a: Allocator, ops: ?FdOps) FdCache {
        return .{ .allocator = a, .ops = ops };
    }

    pub fn deinit(self: *FdCache) void {
        self.lock.lockUncancelable(futex_io);
        defer self.lock.unlock(futex_io);
        if (self.ops) |ops| {
            var it = self.map.valueIterator();
            while (it.next()) |slot| if (slot.*) |fd| ops.close(ops.ctx, fd);
        }
        self.map.deinit(self.allocator);
        self.map = .empty;
    }

    /// Pin a borrowed descriptor before `Frame.retain` clears it. A failed dup caches `null` so the writer
    /// falls back to owned bytes with identical 4 KiB placement without retrying `dup`.
    pub fn pin(self: *FdCache, g: *const frame.RawRowGroup) Allocator.Error!void {
        const ops = self.ops orelse return;
        const fd = g.fd orelse return;
        const stamp = g.stamp orelse return;
        const key: Key = .{ .source_id = g.source_id, .file_id = g.file_id, .stamp = stamp };
        self.lock.lockUncancelable(futex_io);
        defer self.lock.unlock(futex_io);
        const gop = try self.map.getOrPut(self.allocator, key);
        if (!gop.found_existing) {
            gop.value_ptr.* = ops.dup(ops.ctx, fd);
        }
    }

    /// Pin the borrowed descriptor of a raw Parquet frame before retaining or cloning it.
    pub fn pinFrame(self: *FdCache, f: C.Frame) Allocator.Error!void {
        if (!std.mem.eql(u8, f.format, frame.format)) return;
        const raw: *const frame.RawRowGroup = @ptrCast(@alignCast(f.metadata orelse return));
        try self.pin(raw);
    }

    /// Resolve the descriptor for `g`: uses the live borrowed `fd` during a synchronous loan without duping,
    /// otherwise looks up a previously pinned descriptor for a retained frame.
    pub fn lookup(self: *FdCache, g: *const frame.RawRowGroup) ?std.posix.fd_t {
        if (g.fd) |fd| return fd;
        const stamp = g.stamp orelse return null;
        self.lock.lockUncancelable(futex_io);
        defer self.lock.unlock(futex_io);
        return self.map.get(.{ .source_id = g.source_id, .file_id = g.file_id, .stamp = stamp }) orelse null;
    }
};

/// One output row group ready for `ParquetSink.place`.
pub const Emit = struct {
    rows: usize,
    /// Number of input raw row groups represented by this emitted row group (`1` for a single copy, `>= 2` when coalesced).
    source_rgs: usize = 1,
    chunks: []Chunk,
    /// Declared `ColumnOrder`s carried by this emitted row group in output leaf order.
    orders: Orders,
    /// `.source(created_by)` for a pure byte copy (no recompression, no coalescing), `.zpq` otherwise.
    writer: Writer,

    pub const Orders = union(enum) {
        encoded,
        undeclared,
        declared: []const i16,
    };
    pub const Writer = union(enum) { source: ?[]const u8, zpq };
};

/// One column chunk of a `RawRowGroup`, taken from its `chunks` or, if it has none, from `Frame.bytes`.
const SourceChunk = struct {
    leaf: usize,
    col: *const schema.ColumnChunk,
    origin: u64,
    bytes: []const u8,
    column_index: ?[]const u8,
    offset_index: ?[]const u8,
    bloom: ?[]const u8,
};

const WholeRun = struct {
    span_origin: usize,
    span_bytes: []const u8,
    fd: ?std.posix.fd_t,
    stamp: ?frame.RawRowGroup.Stamp,
    delta: i64 = 0,
    written: bool = false,
};

const CoalesceRun = struct {
    plan: fastpath.coalesce.Plan,
    fds: []const ?std.posix.fd_t,
    stamps: []const ?frame.RawRowGroup.Stamp,
    write_arena: *std.heap.ArenaAllocator,
    write_retain_limit: usize,
    merged: ?schema.RowGroup = null,
};

fn CoalesceOut(comptime OutPtr: type) type {
    return struct {
        inner: OutPtr,
        fds: []const ?std.posix.fd_t,
        stamps: []const ?frame.RawRowGroup.Stamp,
        stats: *ByteCopyStats,

        pub fn pos(self: *const @This()) usize {
            return self.inner.pos();
        }

        pub fn write(self: *@This(), data: []const u8) !void {
            return self.inner.write(data);
        }

        pub fn copyRange(self: *@This(), fd: ?std.posix.fd_t, offset: u64, data: []const u8) !usize {
            if (fd) |f| {
                for (self.fds, self.stamps) |known_fd, st| {
                    if (known_fd == f) {
                        self.inner.setStamp(st);
                        break;
                    }
                }
            }
            defer self.inner.setStamp(null);
            const kernel = try self.inner.copyRange(fd, offset, data);
            self.stats.copied += data.len;
            self.stats.kernel += kernel;
            return kernel;
        }
    };
}

/// One copied column chunk of an output row group on its way into the file.
pub const Chunk = struct {
    leaf: typed.Leaf,
    mode: Mode,
    /// Settled by `prepare` before the first byte of the row group is written.
    prepared: ?schema.ColumnChunk = null,
    policy: writer_statistics.Policy = .trust,
    page_policy: writer_statistics.Policy = .trust,
    /// Source row group's row count for validating carried page indexes.
    rg_rows: i64 = 0,
    /// Explicit `--bloom-filter` FPP for this output leaf (null when not explicitly requested).
    bloom_fpp: ?f64 = null,
    /// True when `--scan-all` / `scan_all` requires stripping all carried source claims.
    strip_carried_claims: bool = false,
    /// True when carried page indexes must be dropped (`strip_carried_claims`, or untrusted list `OffsetIndex`).
    drop_offset_index: bool = false,
    /// What it takes until its row group is written.
    emit: Allocator,
    /// Scratch allocator for decoding a copied chunk when building an explicit Bloom filter.
    scratch_alloc: Allocator,
    /// True if `bloom_out` was built newly (not carried verbatim from the source).
    bloom_built: bool = false,
    stats: *ByteCopyStats,
    chunks_recompressed: *usize,
    /// Serial recompression adds here when a summary asked for clocks. Null if not.
    encode_ns: ?*u64 = null,
    /// Sink time already counted by `emitBytes`. Serial recompression writes through the sink, so that time is taken out of `encode_ns`.
    sink_ns: ?*u64 = null,
    profiler: ?*profile.Profiler = null,

    const Mode = union(enum) {
        whole_run: struct {
            run: *WholeRun,
            src: SourceChunk,
            meta: *const schema.FileMetaData,
        },
        chunk_run: struct {
            src: SourceChunk,
            meta: *const schema.FileMetaData,
            fd: ?std.posix.fd_t,
            stamp: ?frame.RawRowGroup.Stamp,
        },
        policy_rewrite: struct {
            src: SourceChunk,
            meta: *const schema.FileMetaData,
            force_policy: ?writer_statistics.Policy = null,
            page_policy: writer_statistics.Policy,
        },
        recompress: struct {
            src: SourceChunk,
            meta: *const schema.FileMetaData,
            force_policy: ?writer_statistics.Policy = null,
            page_policy: writer_statistics.Policy,
            to: schema.CompressionCodec,
            zstd: compression.ZstdPlan,
            scratch: Allocator,
            /// The chunk's pages if they are recompressed already. Then `src` has none, and `bloom` is the filter that
            /// was asked for.
            ready: []const Recoded.Run,
            bloom: []const u8,
        },
        coalesced: struct {
            run: *CoalesceRun,
            col_index: usize,
        },
    };

    /// Everything that can fail without output: pages checked, undecompressible codec refused,
    /// statistics policy settled, and footer entry cloned into `kept`.
    pub fn prepare(c: *Chunk, kept: Allocator) !void {
        switch (c.mode) {
            .whole_run => |w| try c.prepareSingle(kept, w.src, w.meta, null, .trust, null, null),
            .chunk_run => |ch| try c.prepareSingle(kept, ch.src, ch.meta, null, .trust, null, null),
            .policy_rewrite => |pr| try c.prepareSingle(kept, pr.src, pr.meta, pr.force_policy, pr.page_policy, null, null),
            .recompress => |rc| try c.prepareSingle(kept, rc.src, rc.meta, rc.force_policy, rc.page_policy, rc.to, if (rc.ready.len > 0) rc.bloom else null),
            .coalesced => {},
        }
    }

    fn prepareSingle(
        c: *Chunk,
        kept: Allocator,
        src: SourceChunk,
        meta: *const schema.FileMetaData,
        force_policy: ?writer_statistics.Policy,
        page_policy: writer_statistics.Policy,
        target_codec: ?schema.CompressionCodec,
        bloom_ready: ?[]const u8,
    ) !void {
        const sm = src.col.meta_data orelse return error.InvalidColumnOffsets;
        if (target_codec) |to| {
            if (sm.codec != to and src.bytes.len > 0 and !recompress.canDecompress(sm.codec)) {
                return recompress.reportError(error.UnsupportedCodec, sm, to);
            }
        }
        c.policy = if (c.strip_carried_claims) .absent else (force_policy orelse fastpath.writerPolicy(src.col, meta));
        c.page_policy = if (c.strip_carried_claims) .absent else page_policy;
        c.drop_offset_index = c.strip_carried_claims or
            (c.leaf.repeated and !writer_statistics.keepsListsWhole(meta.created_by));

        // Clone the single ColumnChunk's Thrift metadata onto `kept` so no footer allocation fails mid-write.
        var one_list: [1]schema.ColumnChunk = .{src.col.*};
        const tmp_rg: schema.RowGroup = .{
            .columns = std.ArrayList(schema.ColumnChunk).fromOwnedSlice(&one_list),
            .total_byte_size = sm.total_uncompressed_size,
            .num_rows = 0,
        };
        const cloned_rg = try frame.cloneRowGroup(kept, &tmp_rg);
        var dst = cloned_rg.columns.items[0];
        if (dst.meta_data) |*dm| {
            dm.writer_stats = c.policy;
            if (c.strip_carried_claims) {
                dm.statistics = null;
                // What says that a dictionary holds every value, so that a value missing from it is in no row
                // (`membership.dictionaryCoversChunk`): the encodings of the pages, or, without those, a list that has
                // PLAIN_DICTIONARY and no PLAIN.
                dm.encoding_stats = null;
                const listed = dm.encodings.items;
                if (std.mem.indexOfScalar(schema.Encoding, listed, .PLAIN_DICTIONARY) != null and
                    std.mem.indexOfScalar(schema.Encoding, listed, .PLAIN) == null) try dm.encodings.append(kept, .PLAIN);
            } else if (c.policy.isAbsent()) {
                dm.statistics = null;
            } else if (dm.statistics) |*st| {
                if (st.nullCountContradicted(dm.num_values)) st.null_count = null;
                if (!c.policy.isTrust()) {
                    const pair = if (st.min_value != null and st.max_value != null)
                        [2]?[]const u8{ st.min_value, st.max_value }
                    else
                        [2]?[]const u8{ st.min, st.max };
                    if (!c.policy.acceptsBounds(pair[0], pair[1])) {
                        st.stripBounds();
                        st.distinct_count = null;
                    } else if (!c.policy.exact) {
                        st.min = null;
                        st.max = null;
                        st.distinct_count = null;
                        if (st.min_value != null) st.is_min_value_exact = false;
                        if (st.max_value != null) st.is_max_value_exact = false;
                    }
                    if (!c.policy.acceptsNullCount(st.null_count)) st.null_count = null;
                }
                if (st.min == null and st.max == null and st.min_value == null and st.max_value == null and
                    st.null_count == null and st.nan_count == null and st.distinct_count == null)
                    dm.statistics = null;
            }
            const path = try kept.alloc([]const u8, c.leaf.path.len);
            for (path, c.leaf.path) |*to_name, name| to_name.* = try kept.dupe(u8, name);
            dm.path_in_schema = std.ArrayList([]const u8).fromOwnedSlice(path);
        }

        // Pre-validate column_index against writer policy and structural plausibility (propagating OutOfMemory!).
        if (!c.drop_offset_index) {
            if (src.column_index) |ci_bytes| {
                const stored = meta.storedSchema(sm.leaf);
                const levels = meta.storedLevels(sm.leaf);
                if (try columnIndexUsable(kept, ci_bytes, src.offset_index, c.policy, sm, stored, levels, c.rg_rows)) {
                    dst.column_index_out = (try fastpath.reserializeColumnIndex(kept, ci_bytes)) orelse &.{};
                } else {
                    dst.column_index_out = &.{};
                }
            } else {
                dst.column_index_out = &.{};
            }
        } else {
            dst.column_index_out = &.{};
        }
        dst.offset_index_out = &.{};
        const carried_bloom = if (c.strip_carried_claims) null else validCarriedBloom(src.bloom);
        if (c.bloom_fpp) |fpp| {
            dst.bloom_out = bloom_ready orelse
                try buildCopiedChunkBloom(c.emit, c.scratch_alloc, src, meta, fpp) orelse &.{};
            c.bloom_built = dst.bloom_out.len > 0;
        } else if (carried_bloom) |b| {
            dst.bloom_out = b;
            c.bloom_built = false;
        } else {
            dst.bloom_out = &.{};
            c.bloom_built = false;
        }
        dst.absent = &.{};
        dst.column_index_offset = null;
        dst.column_index_length = null;
        dst.offset_index_offset = null;
        dst.offset_index_length = null;
        if (dst.meta_data) |*dm| {
            dm.bloom_filter_offset = null;
            dm.bloom_filter_length = null;
        }
        c.prepared = dst;
    }

    /// Write this chunk at `out.pos()`. Returns the settled footer entry with final offsets, rebased
    /// `column_index_out` / `offset_index_out`, and `bloom_out`.
    pub fn write(c: *Chunk, kept: Allocator, out: anytype) !schema.ColumnChunk {
        switch (c.mode) {
            .whole_run => |w| {
                const run = w.run;
                if (!run.written) {
                    out.setStamp(run.stamp);
                    defer out.setStamp(null);
                    const placed = try fastpath.copyRun(out, run.fd, true, run.span_origin, run.span_bytes);
                    c.stats.copied += run.span_bytes.len;
                    c.stats.kernel += placed.kernel;
                    c.stats.pad += placed.pad;
                    run.delta = @as(i64, @intCast(placed.at)) - @as(i64, @intCast(run.span_origin));
                    run.written = true;
                }
                return shiftPrepared(
                    &c.prepared.?,
                    kept,
                    if (c.drop_offset_index) null else w.src.offset_index,
                    run.delta,
                );
            },
            .chunk_run => |ch| {
                out.setStamp(ch.stamp);
                defer out.setStamp(null);
                const origin: usize = std.math.cast(usize, ch.src.origin) orelse return error.InvalidColumnOffsets;
                const placed = try fastpath.copyRun(out, ch.fd, true, origin, ch.src.bytes);
                c.stats.copied += ch.src.bytes.len;
                c.stats.kernel += placed.kernel;
                c.stats.pad += placed.pad;
                const delta = @as(i64, @intCast(placed.at)) - @as(i64, @intCast(origin));
                return shiftPrepared(
                    &c.prepared.?,
                    kept,
                    if (c.drop_offset_index) null else ch.src.offset_index,
                    delta,
                );
            },
            .policy_rewrite => |pr| {
                const origin: usize = std.math.cast(usize, pr.src.origin) orelse return error.InvalidColumnOffsets;
                const start = out.pos();
                const sm = pr.src.col.meta_data orelse return error.InvalidColumnOffsets;
                var rel_src = fastpath.shiftChunk(pr.src.col, -@as(i64, @intCast(origin)));
                rel_src.meta_data.?.writer_stats = c.page_policy;
                const rewritten = try fastpath.copyPolicyChunk(kept, out, pr.src.bytes, &rel_src, false);
                var dst = c.prepared.?;
                dst.file_offset = rewritten.file_offset;
                if (dst.meta_data) |*dm| {
                    const rm = rewritten.meta_data.?;
                    dm.data_page_offset = rm.data_page_offset;
                    dm.dictionary_page_offset = rm.dictionary_page_offset;
                    dm.index_page_offset = rm.index_page_offset;
                    dm.total_compressed_size = rm.total_compressed_size;
                    dm.total_uncompressed_size = rm.total_uncompressed_size;
                }
                // Stripping stats can only shorten headers: equal compressed size means page offsets did not shift.
                const layout_changed = rewritten.meta_data.?.total_compressed_size != sm.total_compressed_size;
                if (layout_changed or c.drop_offset_index) {
                    dst.column_index_out = &.{};
                    dst.offset_index_out = &.{};
                } else if (pr.src.offset_index) |oi_bytes| {
                    const delta = @as(i64, @intCast(start)) - @as(i64, @intCast(origin));
                    dst.offset_index_out = (try fastpath.reserializeOffsetIndexShifted(kept, oi_bytes, delta)) orelse &.{};
                    if (dst.offset_index_out.len == 0) dst.column_index_out = &.{};
                } else {
                    dst.column_index_out = &.{};
                }
                return dst;
            },
            .recompress => |rc| {
                const sm = rc.src.col.meta_data orelse return error.InvalidColumnOffsets;
                const new_start: i64 = @intCast(out.pos());
                var re_arena = std.heap.ArenaAllocator.init(rc.scratch);
                defer re_arena.deinit();
                const limit = column_mod.inflateLimit(sm);
                const clock_on = (c.encode_ns != null or (profile.enabled and c.profiler != null)) and rc.ready.len == 0;
                const began = if (clock_on) clock.monoNs() else 0;
                const sunk = if (c.sink_ns) |s| s.* else 0;
                const re = if (rc.ready.len > 0) try Recoded.write(rc.ready, re_arena.allocator(), out) else recompress.recompressChunkTo(
                    re_arena.allocator(),
                    rc.scratch,
                    rc.src.bytes,
                    sm.codec,
                    rc.to,
                    rc.zstd,
                    out,
                    limit,
                    c.page_policy,
                ) catch |err| return recompress.reportError(err, sm, rc.to);
                if (clock_on) {
                    const ended = clock.monoNs();
                    if (c.encode_ns) |into| {
                        const took: u64 = @intCast(@max(0, ended - began));
                        const wrote = if (c.sink_ns) |s| s.* -| sunk else 0;
                        into.* += took -| wrote;
                    }
                    profile.record(profile.threadOf(c.profiler, .encode), .encode, began, ended, profile.args(.{ 1, 0, 0 }));
                }
                const written: usize = @intCast(@as(i64, @intCast(out.pos())) - new_start);
                const src_base: i64 = @intCast(rc.src.origin);
                var dst = c.prepared.?;
                if (dst.meta_data) |*dm| {
                    dm.codec = rc.to;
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
                    dst.file_offset = dm.data_page_offset;
                }
                // Remap OffsetIndex page locations to their post-recompression offsets; drop both indexes if any
                // location fails to land on a page start.
                if (c.drop_offset_index) {
                    dst.column_index_out = &.{};
                    dst.offset_index_out = &.{};
                } else if (rc.src.offset_index) |oi_bytes| {
                    if (try remapOffsetIndex(kept, re_arena.allocator(), oi_bytes, src_base, new_start, re.pages)) |remapped| {
                        dst.offset_index_out = remapped;
                    } else {
                        dst.column_index_out = &.{};
                        dst.offset_index_out = &.{};
                    }
                } else {
                    dst.column_index_out = &.{};
                }
                c.chunks_recompressed.* += 1;
                return dst;
            },
            .coalesced => |co| {
                const run = co.run;
                if (run.merged == null) {
                    defer _ = run.write_arena.reset(.{ .retain_with_limit = run.write_retain_limit });
                    var wrapped_out: CoalesceOut(@TypeOf(out)) = .{
                        .inner = out,
                        .fds = run.fds,
                        .stamps = run.stamps,
                        .stats = c.stats,
                    };
                    const raw_merged = try run.plan.writeWithScratch(c.emit, run.write_arena, &wrapped_out);
                    const cloned = try frame.cloneRowGroup(kept, &raw_merged);
                    for (cloned.columns.items, raw_merged.columns.items) |*dst_col, src_col| {
                        dst_col.column_index_out = if (src_col.column_index_out.len > 0)
                            try kept.dupe(u8, src_col.column_index_out)
                        else
                            &.{};
                        dst_col.offset_index_out = if (src_col.offset_index_out.len > 0)
                            try kept.dupe(u8, src_col.offset_index_out)
                        else
                            &.{};
                        dst_col.bloom_out = if (src_col.bloom_out.len > 0)
                            try c.emit.dupe(u8, src_col.bloom_out)
                        else
                            &.{};
                    }
                    run.merged = cloned;
                }
                var dst = run.merged.?.columns.items[co.col_index];
                c.bloom_built = dst.bloom_out.len > 0 and c.bloom_fpp != null;
                if (dst.meta_data) |*dm| {
                    const path = try kept.alloc([]const u8, c.leaf.path.len);
                    for (path, c.leaf.path) |*to_name, name| to_name.* = try kept.dupe(u8, name);
                    dm.path_in_schema = std.ArrayList([]const u8).fromOwnedSlice(path);
                }
                return dst;
            },
        }
    }
};

fn shiftPrepared(
    base: *const schema.ColumnChunk,
    kept: Allocator,
    src_oi: ?[]const u8,
    delta: i64,
) !schema.ColumnChunk {
    var dst = fastpath.shiftChunk(base, delta);
    dst.column_index_out = base.column_index_out;
    dst.bloom_out = base.bloom_out;
    if (src_oi) |oi_bytes| {
        dst.offset_index_out = (try fastpath.reserializeOffsetIndexShifted(kept, oi_bytes, delta)) orelse &.{};
    }
    if (dst.offset_index_out.len == 0) dst.column_index_out = &.{};
    return dst;
}

fn columnIndexUsable(
    a: Allocator,
    bytes: []const u8,
    oi_bytes: ?[]const u8,
    policy: writer_statistics.Policy,
    cm: schema.ColumnMetaData,
    elem: ?schema.StoredElement,
    levels: ?schema.Levels,
    rg_rows: i64,
) Allocator.Error!bool {
    if (policy.bounds == .none or policy.null_count == .none) return false;
    var ci = (try statistics.validColumnIndex(
        a,
        bytes,
        .{ .bytes = oi_bytes orelse return false },
        cm,
        elem,
        levels orelse return false,
        rg_rows,
    )) orelse return false;
    defer statistics.deinitColumnIndex(a, &ci);
    if (policy.bounds == .trust and policy.null_count == .trust) return true;
    for (0..ci.null_pages.items.len) |i| {
        if (ci.null_pages.items[i]) return false;
        if (policy.null_count != .trust) {
            if (ci.null_counts) |nc| if (!policy.acceptsNullCount(nc.items[i])) return false;
        }
        if (!policy.acceptsBounds(ci.min_values.items[i], ci.max_values.items[i])) return false;
    }
    return true;
}

fn remapOffsetIndex(
    kept: Allocator,
    scratch: Allocator,
    oi_bytes: []const u8,
    src_base: i64,
    new_start: i64,
    pages: []const recompress.PageMove,
) Allocator.Error!?[]const u8 {
    var r = thrift.Reader.init(oi_bytes);
    var oi = schema.OffsetIndex.read(scratch, &r) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return null,
    };
    for (oi.page_locations.items) |*loc| {
        const rel = std.math.sub(i64, loc.offset, src_base) catch return null;
        const p = recompress.movedPage(pages, rel) orelse return null;
        loc.offset = new_start + @as(i64, @intCast(p.dst_off));
        loc.compressed_page_size = @intCast(p.dst_len);
    }
    var w = thrift.Writer.init(kept);
    try oi.write(&w);
    return w.bytes();
}

/// A copied row group whose chunks get another codec, on its way to the sink. Each page is compressed by itself, so
/// several workers can do that side by side. `runs` says who does what, from the pages alone, and the sink puts the runs
/// together as if it had recompressed one page after another.
///
/// What is wrong with a row group is for the sink to say, in the same order and words as with one worker. So nothing
/// here reports it: then the sink gets the row group as it came.
pub const Recoded = struct {
    pub const format = "zpq-recoded-row-group";

    a: Allocator,
    /// The lists in here, and what `own` and `giveUp` keep.
    arena: std.heap.ArenaAllocator,
    /// Lent, until `own` or `giveUp`.
    whole: C.Frame,
    to: schema.CompressionCodec,
    zstd: compression.ZstdPlan,
    runs: []Run,
    /// Those of each chunk. A chunk that is copied as it is has none.
    chunks: [][]Run,
    /// For each chunk with runs, the Bloom filter that somebody asked for and the source doesn't have.
    blooms: [][]const u8 = &.{},
    /// True when `--scan-all` / `scan_all` requires stripping all carried source claims.
    strip_carried_claims: bool = false,

    /// Some pages of a chunk, one after another.
    pub const Run = struct {
        /// Lent, until `own` or `giveUp`.
        pages: []const u8,
        /// Where in the chunk they begin.
        at: usize,
        codec: schema.CompressionCodec,
        policy: writer_statistics.Policy,
        /// How much the whole chunk may be unpacked.
        limit: usize,
        bytes: std.ArrayList(u8) = .empty,
        moves: std.heap.ArenaAllocator,
        done: recompress.RecompressedChunk = undefined,
    };

    /// Null if no chunk of `f` gets another codec, or if the sink will refuse it.
    pub fn plan(a: Allocator, f: C.Frame, file: typed.File) !?*Recoded {
        const to = file.options.codec orelse return null;
        if (!std.mem.eql(u8, f.format, frame.format)) return null;
        return planned(a, f, file, to) catch |err| if (err == error.OutOfMemory) return error.OutOfMemory else null;
    }

    fn planned(a: Allocator, f: C.Frame, file: typed.File, to: schema.CompressionCodec) !?*Recoded {
        const raw: *const frame.RawRowGroup = @ptrCast(@alignCast(f.metadata orelse return null));
        try checkFrameSchema(raw, file.out_schema, file.elements, file.leaves);
        for (0..file.leaves.len) |i| {
            const src = try resolveSourceChunk(f, raw, i);
            if ((src.col.meta_data orelse return null).codec != to) break;
        } else return null;

        const r = try a.create(Recoded);
        r.* = .{
            .a = a,
            .arena = .init(a),
            .whole = f,
            .to = to,
            .zstd = file.options.zstd,
            .runs = &.{},
            .chunks = &.{},
            .strip_carried_claims = file.options.strip_carried_claims,
        };
        errdefer r.deinit();
        const ra = r.arena.allocator();
        var runs: std.ArrayList(Run) = .empty;
        const ends = try ra.alloc(usize, file.leaves.len);
        for (ends, 0..) |*end, i| {
            const src = try resolveSourceChunk(f, raw, i);
            const meta = src.col.meta_data.?;
            if (meta.codec == to) {
                try validateChunkPages(src.bytes);
            } else {
                if (!recompress.canDecompress(meta.codec)) return error.UnsupportedCodec;
                const page_policy = chunkPagePolicy(
                    file.elements[file.leaves[i].element],
                    raw.meta,
                    src,
                    file.options.strip_carried_claims,
                    true,
                );
                try cut(ra, &runs, src.bytes, file.options.recoded_at_once, .{
                    .pages = undefined,
                    .at = undefined,
                    .codec = meta.codec,
                    .policy = page_policy,
                    .limit = column_mod.inflateLimit(meta),
                    .moves = .init(a),
                });
            }
            end.* = runs.items.len;
        }
        r.chunks = try ra.alloc([]Run, ends.len);
        r.runs = runs.items;
        var from: usize = 0;
        for (r.chunks, ends) |*chunk, end| {
            chunk.* = r.runs[from..end];
            from = end;
        }
        return r;
    }

    /// Runs of at least `least` unpacked bytes, each like `one`.
    fn cut(a: Allocator, runs: *std.ArrayList(Run), chunk: []const u8, least: usize, one: Run) !void {
        var from: usize = 0;
        var pos: usize = 0;
        var unpacked: usize = 0;
        var all: usize = 0;
        while (pos < chunk.len) {
            var reader = thrift.Reader.init(chunk[pos..]);
            const h = try schema.PageHeader.read(&reader);
            if (h.compressed_page_size < 0 or h.uncompressed_page_size < 0) return error.BadPageHeader;
            const body: usize = @intCast(h.compressed_page_size);
            if (body > chunk.len - pos - reader.pos) return error.TruncatedPage;
            pos += reader.pos + body;
            unpacked +|= @intCast(h.uncompressed_page_size);
            all +|= @intCast(h.uncompressed_page_size);
            if (all > one.limit) return error.PageLargerThanChunk;
            if (unpacked < least and pos < chunk.len) continue;
            var run = one;
            run.pages = chunk[from..pos];
            run.at = from;
            try runs.append(a, run);
            from = pos;
            unpacked = 0;
        }
    }

    pub fn deinit(r: *Recoded) void {
        r.dropRuns();
        r.arena.deinit();
        r.a.destroy(r);
    }

    fn dropRuns(r: *Recoded) void {
        for (r.runs) |*run| {
            run.bytes.deinit(r.a);
            run.moves.deinit();
        }
        r.runs = &.{};
        for (r.chunks) |*chunk| chunk.* = &.{};
    }

    /// Recompress run `n`. Nobody else does the same one.
    pub fn recode(r: *const Recoded, n: usize, scratch: Allocator) !void {
        const run = &r.runs[n];
        var out: Gathered = .{ .a = r.a, .bytes = &run.bytes };
        const moves = run.moves.allocator();
        run.done = try recompress.recompressChunkTo(moves, scratch, run.pages, run.codec, r.to, r.zstd, &out, run.limit, run.policy);
        run.bytes.shrinkAndFree(r.a, run.bytes.items.len);
    }

    const Gathered = struct {
        a: Allocator,
        bytes: *std.ArrayList(u8),

        pub fn write(g: *Gathered, data: []const u8) !void {
            try g.bytes.appendSlice(g.a, data);
        }
    };

    /// Every run is recompressed. From here on nothing is lent any more, and the old pages are gone. A Bloom filter is
    /// made of the values in them, so those of `asked` come first.
    pub fn own(r: *Recoded, asked: []const ?f64) !void {
        const a = r.arena.allocator();
        const raw: *const frame.RawRowGroup = @ptrCast(@alignCast(r.whole.metadata.?));
        const blooms = try a.alloc([]const u8, r.chunks.len);
        for (blooms, r.chunks, 0..) |*bloom, runs, i| {
            bloom.* = "";
            const fpp = (if (i < asked.len) asked[i] else null) orelse continue;
            const src = try resolveSourceChunk(r.whole, raw, i);
            if (runs.len == 0) continue;
            bloom.* = (try buildCopiedChunkBloom(a, r.a, src, raw.meta, fpp)) orelse "";
        }
        const chunks = try a.alloc(frame.RawRowGroup.Chunk, r.chunks.len);
        for (chunks, r.chunks, 0..) |*chunk, runs, i| {
            const src = try resolveSourceChunk(r.whole, raw, i);
            const drop = r.strip_carried_claims or !fastpath.writerPolicy(src.col, raw.meta).isTrust();
            chunk.* = .{
                .leaf = src.leaf,
                .origin = src.origin,
                .bytes = if (runs.len > 0) "" else src.bytes,
                .column_index = if (drop) null else src.column_index,
                .offset_index = if (drop) null else src.offset_index,
                .bloom = if (drop) null else src.bloom,
            };
        }
        var light = raw.*;
        light.byte_origin = 0;
        light.chunks = chunks;
        const kept = try a.create(frame.RawRowGroup);
        kept.* = try light.clone(a);
        r.whole.metadata = kept;
        r.whole.bytes = "";
        r.blooms = blooms;
        for (r.runs) |*run| run.pages = "";
    }

    /// A page can't be recompressed, and the sink will find out why.
    pub fn giveUp(r: *Recoded) !void {
        r.whole = try r.whole.retain(r.whole, r.arena.allocator());
        r.dropRuns();
    }

    pub fn of(f: C.Frame) ?*const Recoded {
        if (!std.mem.eql(u8, f.format, format)) return null;
        return @ptrCast(@alignCast(f.metadata.?));
    }

    pub fn handedOut(r: *const Recoded) C.Frame {
        return .{ .segment = r.whole.segment, .rows = r.whole.rows, .format = format, .metadata = r, .retain = retain };
    }

    fn retain(_: C.Frame, _: Allocator) anyerror!C.Frame {
        return error.UnexpectedFrame; // only the sink gets one, and it doesn't wait
    }

    /// The runs of one chunk, one after another: what `recompress.recompressChunkTo` writes, and what it returns.
    fn write(runs: []const Run, a: Allocator, out: anytype) !recompress.RecompressedChunk {
        var n: usize = 0;
        for (runs) |run| n += run.done.pages.len;
        const pages = try a.alloc(recompress.PageMove, n);
        var all: recompress.RecompressedChunk = .{ .bytes = &.{}, .pages = pages, .header_delta = 0 };
        n = 0;
        var at: usize = 0;
        for (runs) |run| {
            for (run.done.pages) |page| {
                pages[n] = .{ .src_off = run.at + page.src_off, .dst_off = at + page.dst_off, .dst_len = page.dst_len };
                n += 1;
            }
            try out.write(run.bytes.items);
            at += run.bytes.items.len;
            all.header_delta += run.done.header_delta;
        }
        return all;
    }
};

/// Source row groups collected toward one (or more, if coalescing splits a run) output row groups.
///
/// Lifetime of borrowed bytes:
/// - Entries added with `retained = false` borrow the caller's live frame synchronously ONLY when `g.full`
///   becomes true in the same `add()` call (either a non-coalesceable single frame in an empty group, or the
///   final frame that reaches `cuts.rows` / `cuts.bytes` in a non-empty group). `ParquetSink.writeFrame`
///   drains `g` via `flushCopied()` before returning, so the borrowed frame's bytes stay live through
///   `next()` -> `buildCoalesceSource()` -> `Plan.init()` -> `place()` -> `Plan.write()` and are cleared
///   by `g.reset()` before `writeFrame` returns.
/// - Earlier small frames in a multi-frame group (`retained = true`) are cloned into `g.arena` before `add()`
///   returns and stay live in `g.arena` until `g.reset()` runs after `next()` returns `null`.
/// - `buildCoalesceSource` borrows `entry.frame.bytes` (or single-column `srcs[0].bytes`) without copying;
///   those slices point into either `g.arena` or the synchronous loan above and outlive `Plan.init`/`Plan.write`.
///
/// Memory accounting (`--max-memory`):
/// - `g.allocator` is the attempt's budget-counted `lease.allocator` (`SharedBudget`), so `entries`, `fds`,
///   and all four arenas (`arena`, `emit_arena`, `plan_arena`, `write_arena`) count 100% against `--max-memory`,
///   including the bounded capacity retained across groups (`groupRetainLimit` <= min(16 MiB, cuts.bytes, budget/4),
///   `planRetainLimit` <= min(cuts.bytes, budget/8), `scratchRetainLimit` <= min(cuts.bytes/2, budget/16)).
/// - Rejected mixed-codec trials in `tryCoalescePrefix` reset `plan_arena` with `.free_all`, and `deinit()`
///   releases every arena byte back to zero on both `commit` and `abort`.
pub const Group = struct {
    allocator: Allocator,
    budget_bytes: usize,
    out_schema: C.Schema,
    elements: []const schema.SchemaElement,
    leaves: []const typed.Leaf,
    codec: ?schema.CompressionCodec,
    zstd: compression.ZstdPlan,
    cuts: typed.Cuts,
    coalesce: bool,
    bloom_fpp: []const ?f64,
    strip_carried_claims: bool,
    /// True when the output is not a plain copy of a single Parquet source file: non-proven (`!isTrust()`) copied
    /// chunks strip all carried claims (footer/page-header stats, page indexes, encoding_stats, carried Bloom).
    strip_unproven: bool,
    fds: *FdCache,
    stats: *ByteCopyStats,
    chunks_recompressed: *usize,
    encode_ns: ?*u64 = null,
    sink_ns: ?*u64 = null,
    profiler: ?*profile.Profiler = null,

    arena: std.heap.ArenaAllocator,
    emit_arena: std.heap.ArenaAllocator,
    plan_arena: std.heap.ArenaAllocator,
    write_arena: std.heap.ArenaAllocator,
    entries: std.ArrayList(Entry) = .empty,
    total_rows: usize = 0,
    total_bytes: u64 = 0,
    full: bool = false,
    cursor: usize = 0,

    const Entry = struct {
        frame: C.Frame,
        raw: *const frame.RawRowGroup,
        rows: usize,
        uncompressed_bytes: u64,
        /// False when this frame is held synchronously within its loan (no `retain` performed).
        retained: bool,
        /// See `add`.
        recoded: ?*const Recoded = null,
    };

    pub fn init(
        a: Allocator,
        budget_bytes: usize,
        out_schema: C.Schema,
        elements: []const schema.SchemaElement,
        leaves: []const typed.Leaf,
        codec: ?schema.CompressionCodec,
        zstd: compression.ZstdPlan,
        cuts: typed.Cuts,
        coalesce: bool,
        bloom_fpp: []const ?f64,
        strip_carried_claims: bool,
        strip_unproven: bool,
        fds: *FdCache,
        stats: *ByteCopyStats,
        chunks_recompressed: *usize,
    ) Group {
        return .{
            .allocator = a,
            .budget_bytes = budget_bytes,
            .out_schema = out_schema,
            .elements = elements,
            .leaves = leaves,
            .codec = codec,
            .zstd = zstd,
            .cuts = cuts,
            .coalesce = coalesce,
            .bloom_fpp = bloom_fpp,
            .strip_carried_claims = strip_carried_claims,
            .strip_unproven = strip_unproven,
            .fds = fds,
            .stats = stats,
            .chunks_recompressed = chunks_recompressed,
            .arena = std.heap.ArenaAllocator.init(a),
            .emit_arena = std.heap.ArenaAllocator.init(a),
            .plan_arena = std.heap.ArenaAllocator.init(a),
            .write_arena = std.heap.ArenaAllocator.init(a),
        };
    }

    pub fn deinit(g: *Group) void {
        g.entries.deinit(g.allocator);
        g.write_arena.deinit();
        g.plan_arena.deinit();
        g.emit_arena.deinit();
        g.arena.deinit();
    }

    pub fn isEmpty(g: *const Group) bool {
        return g.entries.items.len == 0;
    }

    /// Nothing more fits, whatever comes. Then the writer doesn't wait for the next frame, and nothing had to be retained.
    pub fn isFull(g: *const Group) bool {
        return g.full;
    }

    fn nextCanJoin(g: *const Group, following: frame.RawRowGroup.Next, cur_rows: usize, cur_bytes: u64) bool {
        return switch (following) {
            .unknown => true,
            .none => false,
            .known => |k| {
                if (cur_rows +| k.rows > g.cuts.rows) return false;
                if (k.uncompressed_bytes > 0 and cur_bytes +| k.uncompressed_bytes > g.cuts.bytes) return false;
                return true;
            },
        };
    }

    /// Result of validating one incoming raw frame before `Group.add` mutates or drains the group.
    pub const Inspected = struct {
        frame: C.Frame,
        raw: *const frame.RawRowGroup,
        rows: usize,
        uncompressed_bytes: u64,
        eligible_for_coalesce: bool,
        recoded: ?*const Recoded,
    };

    /// Validate frame schema, uncompressed sizes, page framing, and coalesce eligibility once per frame.
    /// Healthy `Recoded` frames (`runs.len > 0`) were already checked by `Recoded.planned` (`validateChunkPages`
    /// for same-codec chunks and `cut` for recompressed chunks). A `giveUp()` frame clears `runs`, so its chunks
    /// are validated here before anything can be written.
    pub fn inspect(g: *const Group, f: C.Frame, recoded: ?*const Recoded) !Inspected {
        if (!std.mem.eql(u8, f.format, frame.format)) return error.UnsupportedFrameFormat;
        const raw: *const frame.RawRowGroup = @ptrCast(@alignCast(f.metadata orelse return error.MissingFrameMetadata));
        try checkFrameSchema(raw, g.out_schema, g.elements, g.leaves);
        const f_rows: usize = std.math.cast(usize, f.rows) orelse return error.TooLarge;
        const f_bytes = try frameUncompressedBytes(raw, g.leaves.len);

        var eligible_for_coalesce = g.coalesce and g.cuts.rows > 1 and
            f_rows < g.cuts.rows and f_bytes < g.cuts.bytes;
        const check_pages = recoded == null or recoded.?.runs.len == 0;
        for (0..g.leaves.len) |i| {
            const sc = try resolveSourceChunk(f, raw, i);
            if (check_pages) try validateChunkPages(sc.bytes);
            if (!eligible_for_coalesce) continue;
            const sm = sc.col.meta_data orelse return error.InvalidColumnOffsets;
            const codec_ok = (g.codec == null or sm.codec == g.codec.?) and switch (sm.codec) {
                .UNCOMPRESSED, .SNAPPY, .GZIP, .ZSTD, .LZ4_RAW => true,
                else => false,
            };
            const elem = g.elements[g.leaves[i].element];
            const levels = raw.meta.storedLevels(sm.leaf) orelse return error.InvalidColumnOffsets;
            if (sc.bytes.len == 0 or sc.col.encrypted or sc.col.file_path != null or levels.max_rep != 0 or
                sm.num_values != raw.rg.num_rows or !codec_ok or
                !fastpath.writerPolicy(sc.col, raw.meta).isTrust() or schema.isFloat16(elem))
            {
                eligible_for_coalesce = false;
            }
        }
        std.debug.assert(recoded == null or !eligible_for_coalesce);
        return .{
            .frame = f,
            .raw = raw,
            .rows = f_rows,
            .uncompressed_bytes = f_bytes,
            .eligible_for_coalesce = eligible_for_coalesce,
            .recoded = recoded,
        };
    }

    /// Takes `item` (already checked by `inspect`) in if it belongs to the same row group as the ones before, by
    /// encoded uncompressed sizes and `cuts` alone. Returns `false` without changing `g` when `g` must be drained first;
    /// an empty group takes any frame.
    pub fn add(g: *Group, item: Inspected) !bool {
        const f = item.frame;
        const raw = item.raw;
        const f_rows = item.rows;
        const f_bytes = item.uncompressed_bytes;
        const cannot_coalesce = !item.eligible_for_coalesce;
        const recoded = item.recoded;

        if (g.entries.items.len > 0) {
            if (g.full or cannot_coalesce or
                g.total_rows +| f_rows > g.cuts.rows or
                g.total_bytes +| f_bytes > g.cuts.bytes)
            {
                return false;
            }
            for (0..g.leaves.len) |i| {
                const sc = try resolveSourceChunk(f, raw, i);
                const sm = sc.col.meta_data orelse return error.InvalidColumnOffsets;
                const first_sc = try resolveSourceChunk(g.entries.items[0].frame, g.entries.items[0].raw, i);
                const first_sm = first_sc.col.meta_data orelse return error.InvalidColumnOffsets;
                if (sm.codec != first_sm.codec or sm.type != first_sm.type) return false;
            }
            const next_rows = g.total_rows + f_rows;
            const next_bytes = g.total_bytes + f_bytes;
            const becomes_full = next_rows >= g.cuts.rows or next_bytes >= g.cuts.bytes or
                !g.nextCanJoin(raw.next, next_rows, next_bytes);
            if (becomes_full) {
                // `ParquetSink.writeFrame` drains immediately once `isFull()` is true, so borrow synchronously.
                try g.entries.append(g.allocator, .{
                    .frame = f,
                    .raw = raw,
                    .rows = f_rows,
                    .uncompressed_bytes = f_bytes,
                    .retained = false,
                });
            } else {
                try g.fds.pin(raw);
                const kept_f = try f.retain(f, g.arena.allocator());
                const kept_raw: *const frame.RawRowGroup = @ptrCast(@alignCast(kept_f.metadata.?));
                try g.entries.append(g.allocator, .{
                    .frame = kept_f,
                    .raw = kept_raw,
                    .rows = f_rows,
                    .uncompressed_bytes = f_bytes,
                    .retained = true,
                });
            }
            g.total_rows = next_rows;
            g.total_bytes = next_bytes;
            g.full = becomes_full;
            return true;
        }

        // Empty group takes any frame. If it is already full / cannot coalesce / cannot join with what follows,
        // borrow synchronously (no retain, no dup).
        if (cannot_coalesce or !g.nextCanJoin(raw.next, f_rows, f_bytes)) {
            try g.entries.append(g.allocator, .{
                .frame = f,
                .raw = raw,
                .rows = f_rows,
                .uncompressed_bytes = f_bytes,
                .retained = false,
                .recoded = recoded,
            });
            g.total_rows = f_rows;
            g.total_bytes = f_bytes;
            g.full = true;
            return true;
        }

        // Small frame that may join with a following small frame: pin fd once, then retain into group arena.
        try g.fds.pin(raw);
        const kept_f = try f.retain(f, g.arena.allocator());
        const kept_raw: *const frame.RawRowGroup = @ptrCast(@alignCast(kept_f.metadata.?));
        try g.entries.append(g.allocator, .{
            .frame = kept_f,
            .raw = kept_raw,
            .rows = f_rows,
            .uncompressed_bytes = f_bytes,
            .retained = true,
        });
        g.total_rows = f_rows;
        g.total_bytes = f_bytes;
        g.full = false;
        return true;
    }

    fn planRetainLimit(g: *const Group) usize {
        const by_cut: usize = @intCast(@min(g.cuts.bytes, std.math.maxInt(usize)));
        return @min(by_cut, g.budget_bytes / 8);
    }

    fn scratchRetainLimit(g: *const Group) usize {
        const by_cut: usize = @intCast(@min(g.cuts.bytes / 2, std.math.maxInt(usize)));
        return @min(by_cut, g.budget_bytes / 16);
    }

    fn groupRetainLimit(g: *const Group) usize {
        const by_cut: usize = @intCast(@min(g.cuts.bytes, std.math.maxInt(usize)));
        return @min(@as(usize, 16 << 20), @min(by_cut, g.budget_bytes / 4));
    }

    /// Yield the next emitted row group when draining a closed `Group`, returning `null` once all entries
    /// are emitted (and resetting the group for reuse). Out of memory propagates directly, never altering layout.
    pub fn next(g: *Group) !?Emit {
        const scratch_limit = g.scratchRetainLimit();
        _ = g.plan_arena.reset(.{ .retain_with_limit = g.planRetainLimit() });
        _ = g.emit_arena.reset(.{ .retain_with_limit = scratch_limit });
        if (g.cursor >= g.entries.items.len) {
            g.reset();
            return null;
        }
        const rem = g.entries.items[g.cursor..];
        if (rem.len > 1) {
            if (try g.tryCoalescePrefix(rem)) |res| {
                g.cursor += res.used;
                return res.emit;
            }
        }
        const entry = rem[0];
        g.cursor += 1;
        return try g.buildSingleEmit(entry);
    }

    pub fn reset(g: *Group) void {
        const scratch_limit = g.scratchRetainLimit();
        g.entries.clearRetainingCapacity();
        g.total_rows = 0;
        g.total_bytes = 0;
        g.full = false;
        g.cursor = 0;
        _ = g.write_arena.reset(.{ .retain_with_limit = scratch_limit });
        _ = g.plan_arena.reset(.{ .retain_with_limit = g.planRetainLimit() });
        _ = g.emit_arena.reset(.{ .retain_with_limit = scratch_limit });
        _ = g.arena.reset(.{ .retain_with_limit = g.groupRetainLimit() });
    }

    fn buildSingleEmit(g: *Group, entry: Entry) !Emit {
        const ea = g.emit_arena.allocator();
        const raw = entry.raw;
        const n_cols = g.leaves.len;
        const srcs = try ea.alloc(SourceChunk, n_cols);
        for (0..n_cols) |i| srcs[i] = try resolveSourceChunk(entry.frame, raw, i);

        var any_recompressed = false;
        for (srcs) |sc| {
            const sm = sc.col.meta_data orelse return error.InvalidColumnOffsets;
            if (g.codec) |to| if (sm.codec != to) {
                any_recompressed = true;
            };
        }
        const strip_unproven = g.strip_unproven or any_recompressed or g.codec != null or raw.meta.original_created_by != null;
        var all_trusted = !g.strip_carried_claims;
        for (srcs, 0..) |sc, i| {
            const out_elem = g.elements[g.leaves[i].element];
            const base_policy = fastpath.writerPolicy(sc.col, raw.meta);
            const strip = g.strip_carried_claims or (strip_unproven and !base_policy.isTrust());
            if (strip or base_policy.touchesPages()) all_trusted = false;
            if (chunkPagePolicy(out_elem, raw.meta, sc, strip, any_recompressed).touchesPages())
                all_trusted = false;
            if (raw.meta.columnOrderOf(.of(sc.leaf))) |ord| {
                if (ord != schema.COLUMN_ORDER_TYPE_DEFINED) all_trusted = false;
            }
        }

        // Whole contiguous RG copy: single `copyRun` when all source columns are kept in order inside `Frame.bytes`,
        // no codec changes, and every chunk has trusted statistics and TYPE_DEFINED_ORDER.
        const can_whole_run = all_trusted and !any_recompressed and entry.frame.bytes.len > 0 and isWholeContiguous(raw, srcs);
        var whole_run: ?*WholeRun = null;
        if (can_whole_run) {
            const span = (try fastpath.rowGroupByteRange(raw.rg, raw.byte_origin +| entry.frame.bytes.len)) orelse
                return error.InvalidColumnOffsets;
            if (span.start < raw.byte_origin) return error.InvalidColumnOffsets;
            const wr = try ea.create(WholeRun);
            wr.* = .{
                .span_origin = span.start,
                .span_bytes = entry.frame.bytes[span.start - raw.byte_origin ..][0..span.len],
                .fd = g.fds.lookup(raw),
                .stamp = raw.stamp,
            };
            whole_run = wr;
        }

        const out_chunks = try ea.alloc(Chunk, n_cols);
        const fd = g.fds.lookup(raw);
        for (0..n_cols) |i| {
            const sc = srcs[i];
            const sm = sc.col.meta_data.?;
            const out_elem = g.elements[g.leaves[i].element];
            const src_ord = raw.meta.columnOrderOf(.of(sc.leaf));
            const ord_invalid = src_ord != null and src_ord.? == 0;
            const base_policy = fastpath.writerPolicy(sc.col, raw.meta);
            const strip = g.strip_carried_claims or (strip_unproven and !base_policy.isTrust());
            const force_policy: ?writer_statistics.Policy = if (strip or ord_invalid) .absent else null;
            const chunk_policy = force_policy orelse base_policy;
            const page_policy = chunkPagePolicy(out_elem, raw.meta, sc, strip, any_recompressed);
            const mode: Chunk.Mode = if (g.codec != null and sm.codec != g.codec.?)
                .{ .recompress = .{
                    .src = sc,
                    .meta = raw.meta,
                    .force_policy = force_policy,
                    .page_policy = page_policy,
                    .to = g.codec.?,
                    .zstd = g.zstd,
                    .scratch = g.allocator,
                    .ready = if (entry.recoded) |recoded| recoded.chunks[i] else &.{},
                    .bloom = if (entry.recoded) |recoded| if (i < recoded.blooms.len) recoded.blooms[i] else "" else "",
                } }
            else if (whole_run) |wr|
                .{ .whole_run = .{ .run = wr, .src = sc, .meta = raw.meta } }
            else if (chunk_policy.touchesPages() or page_policy.touchesPages())
                .{ .policy_rewrite = .{ .src = sc, .meta = raw.meta, .force_policy = force_policy, .page_policy = page_policy } }
            else
                .{ .chunk_run = .{ .src = sc, .meta = raw.meta, .fd = fd, .stamp = raw.stamp } };
            out_chunks[i] = .{
                .leaf = g.leaves[i],
                .rg_rows = raw.rg.num_rows,
                .mode = mode,
                .bloom_fpp = if (i < g.bloom_fpp.len) g.bloom_fpp[i] else null,
                .strip_carried_claims = strip,
                .emit = ea,
                .scratch_alloc = g.allocator,
                .stats = g.stats,
                .chunks_recompressed = g.chunks_recompressed,
                .encode_ns = g.encode_ns,
                .sink_ns = g.sink_ns,
                .profiler = g.profiler,
            };
        }

        return .{
            .rows = entry.rows,
            .chunks = out_chunks,
            .orders = if (g.strip_carried_claims) .encoded else try frameColumnOrders(ea, raw, srcs),
            .writer = if (!any_recompressed and !g.strip_carried_claims) .{ .source = raw.meta.created_by } else .zpq,
        };
    }

    fn tryCoalescePrefix(g: *Group, rem: []const Entry) !?struct { used: usize, emit: Emit } {
        const ea = g.emit_arena.allocator();
        const n_cols = g.leaves.len;
        const sources = try ea.alloc(fastpath.coalesce.Source, rem.len);
        const fds = try ea.alloc(?std.posix.fd_t, rem.len);
        const stamps = try ea.alloc(?frame.RawRowGroup.Stamp, rem.len);

        for (rem, sources, fds, stamps) |entry, *dst_src, *dst_fd, *dst_stamp| {
            const fd = g.fds.lookup(entry.raw);
            dst_fd.* = fd;
            dst_stamp.* = entry.raw.stamp;
            dst_src.* = try buildCoalesceSource(
                ea,
                entry.frame,
                entry.raw,
                n_cols,
                g.bloom_fpp,
                g.strip_carried_claims,
                fd,
            );
        }

        var used = rem.len;
        while (used > 1) : (used -= 1) {
            // Free every failed trial's working memory before attempting a shorter prefix;
            // the first trial reuses the bounded retained capacity from `Group.next`.
            if (used < rem.len) _ = g.plan_arena.reset(.free_all);
            // Propagate OutOfMemory directly so available memory never changes row-group boundaries.
            if (try fastpath.coalesce.Plan.init(g.plan_arena.allocator(), sources[0..used], .{
                .filter_fpp = g.bloom_fpp,
                .strip_carried_claims = g.strip_carried_claims,
            })) |plan| {
                const run = try ea.create(CoalesceRun);
                run.* = .{
                    .plan = plan,
                    .fds = fds[0..used],
                    .stamps = stamps[0..used],
                    .write_arena = &g.write_arena,
                    .write_retain_limit = g.scratchRetainLimit(),
                };
                const out_chunks = try ea.alloc(Chunk, n_cols);
                for (0..n_cols) |i| {
                    out_chunks[i] = .{
                        .leaf = g.leaves[i],
                        .mode = .{ .coalesced = .{ .run = run, .col_index = i } },
                        .bloom_fpp = if (i < g.bloom_fpp.len) g.bloom_fpp[i] else null,
                        .emit = ea,
                        .scratch_alloc = g.allocator,
                        .stats = g.stats,
                        .chunks_recompressed = g.chunks_recompressed,
                        .encode_ns = g.encode_ns,
                        .sink_ns = g.sink_ns,
                        .profiler = g.profiler,
                    };
                }
                var merged_rows: usize = 0;
                for (rem[0..used]) |entry| merged_rows += entry.rows;
                return .{
                    .used = used,
                    .emit = .{
                        .rows = merged_rows,
                        .source_rgs = used,
                        .chunks = out_chunks,
                        .orders = .encoded,
                        .writer = .zpq,
                    },
                };
            }
        }
        return null;
    }
};

/// Build a `coalesce.Source` in output column order `0..n_cols` with carried indexes and Bloom filters attached.
/// Borrows `f.bytes` directly (zero copy, preserving original file offsets and `fd` for kernel range copies)
/// whenever all kept chunks lie within `f.bytes`, and falls back to packing into a contiguous slice only for
/// non-contiguous projected chunks.
/// Zero-allocation, fail-closed scan for any data-page header carrying min/max bounds.
/// Empty or null-count-only `Statistics` structs return `false` so pure copies keep zero-copy `whole_run`.
fn chunkHasPageBounds(bytes: []const u8) bool {
    var pos: usize = 0;
    while (pos < bytes.len) {
        var pr = thrift.Reader.init(bytes[pos..]);
        const h = schema.PageHeader.read(&pr) catch return true;
        if (h.compressed_page_size < 0) return true;
        const csz: usize = @intCast(h.compressed_page_size);
        if (csz > bytes.len - pos - pr.pos) return true;
        if (h.type == .DATA_PAGE or h.type == .DATA_PAGE_V2) {
            const want_id: i16 = if (h.type == .DATA_PAGE) 5 else 8;
            var hr = thrift.Reader.init(bytes[pos..][0..pr.pos]);
            hr.readStructBegin();
            while (true) {
                const fld = hr.readFieldBegin() catch return true;
                if (fld.type == .Stop) break;
                if (fld.id == want_id and fld.type == .Struct) {
                    const saved = hr.last_field_id;
                    hr.last_field_id = 0;
                    hr.readStructBegin();
                    while (true) {
                        const inner = hr.readFieldBegin() catch return true;
                        if (inner.type == .Stop) break;
                        if (inner.id == want_id and inner.type == .Struct) {
                            const st = schema.Statistics.read(&hr) catch return true;
                            if (st.min != null or st.max != null or st.min_value != null or st.max_value != null) return true;
                        } else {
                            hr.skip(inner.type) catch return true;
                        }
                    }
                    hr.last_field_id = saved;
                } else {
                    hr.skip(fld.type) catch return true;
                }
            }
        }
        pos += pr.pos + csz;
    }
    return false;
}

fn chunkPagePolicy(
    out_elem: schema.SchemaElement,
    raw_meta: *const schema.FileMetaData,
    sc: SourceChunk,
    strip_carried_claims: bool,
    recompressing: bool,
) writer_statistics.Policy {
    if (strip_carried_claims) return .absent;
    if (raw_meta.columnOrderOf(.of(sc.leaf))) |ord| {
        if (ord != schema.COLUMN_ORDER_TYPE_DEFINED) return .absent;
    }
    if (!out_elem.boundOrder().hasOrder()) {
        if (recompressing or chunkHasPageBounds(sc.bytes)) return .absent;
    }
    if (recompressing and !out_elem.deprecatedOrderIsTypeOrder()) return .absent;
    const pol = fastpath.writerPolicy(sc.col, raw_meta);
    if (recompressing and !pol.isTrust()) return .absent;
    return pol;
}

fn buildCoalesceSource(
    a: Allocator,
    f: C.Frame,
    raw: *const frame.RawRowGroup,
    n_cols: usize,
    bloom_fpp: []const ?f64,
    strip_carried_claims: bool,
    fd: ?std.posix.fd_t,
) !fastpath.coalesce.Source {
    const srcs = try a.alloc(SourceChunk, n_cols);
    var total_len: usize = 0;
    var borrow_frame = f.bytes.len > 0;
    for (0..n_cols) |i| {
        const sc = try resolveSourceChunk(f, raw, i);
        srcs[i] = sc;
        total_len = try std.math.add(usize, total_len, sc.bytes.len);
        if (borrow_frame) {
            if (sc.origin < raw.byte_origin) {
                borrow_frame = false;
            } else {
                const rel = std.math.cast(usize, sc.origin - raw.byte_origin) orelse {
                    borrow_frame = false;
                    continue;
                };
                if (rel > f.bytes.len or sc.bytes.len > f.bytes.len - rel or
                    (sc.bytes.len > 0 and @intFromPtr(sc.bytes.ptr) != @intFromPtr(f.bytes.ptr) + rel))
                {
                    borrow_frame = false;
                }
            }
        }
    }

    const rg = try a.create(schema.RowGroup);
    rg.* = .{
        .columns = .empty,
        .total_byte_size = 0,
        .num_rows = raw.rg.num_rows,
    };
    try rg.columns.ensureTotalCapacity(a, n_cols);

    if (borrow_frame) {
        const delta = -@as(i64, @intCast(raw.byte_origin));
        for (srcs, 0..) |sc, i| {
            var col = fastpath.shiftChunk(sc.col, delta);
            col.bloom_out = if (strip_carried_claims or (i < bloom_fpp.len and bloom_fpp[i] != null))
                &.{}
            else if (validCarriedBloom(sc.bloom)) |b|
                b
            else
                &.{};
            col.column_index_out = if (strip_carried_claims) &.{} else (sc.column_index orelse &.{});
            col.column_index_offset = null;
            col.column_index_length = null;
            col.offset_index_out = &.{};
            col.offset_index_offset = null;
            col.offset_index_length = null;
            rg.total_byte_size += if (col.meta_data) |m| m.total_uncompressed_size else 0;
            rg.columns.appendAssumeCapacity(col);
        }
        return .{
            .bytes = f.bytes,
            .meta = raw.meta,
            .rg = rg,
            .fd = fd,
            .file_offsets = true,
            .file_offset_delta = raw.byte_origin,
        };
    }

    if (n_cols == 1) {
        const sc = srcs[0];
        const origin_usize = std.math.cast(usize, sc.origin);
        const delta = -@as(i64, @intCast(sc.origin));
        var col = fastpath.shiftChunk(sc.col, delta);
        col.bloom_out = if (strip_carried_claims or (bloom_fpp.len > 0 and bloom_fpp[0] != null))
            &.{}
        else if (validCarriedBloom(sc.bloom)) |b|
            b
        else
            &.{};
        col.column_index_out = if (strip_carried_claims) &.{} else (sc.column_index orelse &.{});
        col.column_index_offset = null;
        col.column_index_length = null;
        col.offset_index_out = &.{};
        col.offset_index_offset = null;
        col.offset_index_length = null;
        rg.total_byte_size = if (col.meta_data) |m| m.total_uncompressed_size else 0;
        rg.columns.appendAssumeCapacity(col);
        return .{
            .bytes = sc.bytes,
            .meta = raw.meta,
            .rg = rg,
            .fd = if (origin_usize != null) fd else null,
            .file_offsets = origin_usize != null,
            .file_offset_delta = origin_usize orelse 0,
        };
    }

    const buf = try a.alloc(u8, total_len);
    var pos: usize = 0;
    for (srcs, 0..) |sc, i| {
        @memcpy(buf[pos..][0..sc.bytes.len], sc.bytes);
        const delta = @as(i64, @intCast(pos)) - @as(i64, @intCast(sc.origin));
        var col = fastpath.shiftChunk(sc.col, delta);
        col.bloom_out = if (strip_carried_claims or (i < bloom_fpp.len and bloom_fpp[i] != null))
            &.{}
        else if (validCarriedBloom(sc.bloom)) |b|
            b
        else
            &.{};
        col.column_index_out = if (strip_carried_claims) &.{} else (sc.column_index orelse &.{});
        col.column_index_offset = null;
        col.column_index_length = null;
        col.offset_index_out = &.{};
        col.offset_index_offset = null;
        col.offset_index_length = null;
        rg.total_byte_size += if (col.meta_data) |m| m.total_uncompressed_size else 0;
        rg.columns.appendAssumeCapacity(col);
        pos += sc.bytes.len;
    }
    return .{
        .bytes = buf,
        .meta = raw.meta,
        .rg = rg,
    };
}

/// Decode a copied column chunk only when an explicit `--bloom-filter` asks for a filter and the source
/// chunk carries none. Working decode memory uses `scratch`; only the folded filter is returned on `out_alloc`.
fn buildCopiedChunkBloom(
    out_alloc: Allocator,
    scratch: Allocator,
    src: SourceChunk,
    meta: *const schema.FileMetaData,
    fpp: f64,
) !?[]u8 {
    const cm = src.col.meta_data orelse return error.InvalidColumnOffsets;
    const levels = meta.storedLevels(cm.leaf) orelse return error.InvalidColumnOffsets;
    const n: usize = std.math.cast(usize, cm.num_values) orelse return error.TooLarge;
    var sa_state = std.heap.ArenaAllocator.init(scratch);
    defer sa_state.deinit();
    const sa = sa_state.allocator();

    const col: column_view.Column = switch (cm.type) {
        .INT32 => .{ .i32 = try decodeChunkForBloom(i32, sa, src.bytes, cm.codec, levels, n, 0) },
        .INT64 => .{ .i64 = try decodeChunkForBloom(i64, sa, src.bytes, cm.codec, levels, n, 0) },
        .FLOAT => .{ .f32 = try decodeChunkForBloom(f32, sa, src.bytes, cm.codec, levels, n, 0) },
        .DOUBLE => .{ .f64 = try decodeChunkForBloom(f64, sa, src.bytes, cm.codec, levels, n, 0) },
        .BYTE_ARRAY => .{ .string = try decodeChunkForBloom([]const u8, sa, src.bytes, cm.codec, levels, n, 0) },
        .FIXED_LEN_BYTE_ARRAY => blk: {
            const stored = meta.storedSchema(cm.leaf) orelse return error.InvalidColumnOffsets;
            const width = std.math.cast(usize, stored.element.type_length orelse return error.InvalidColumnOffsets) orelse
                return error.InvalidColumnOffsets;
            break :blk .{ .string = try decodeChunkForBloom([]const u8, sa, src.bytes, cm.codec, levels, n, width) };
        },
        else => return null,
    };
    const stored = meta.storedSchema(cm.leaf) orelse return null;
    if (!stored.element.supportsBloom()) return null;
    const built = try encoder.bloomFilter(sa, col, &stored.element, fpp) orelse return null;
    return try out_alloc.dupe(u8, built);
}

fn validCarriedBloom(bytes: ?[]const u8) ?[]const u8 {
    const b = bytes orelse return null;
    const h = bloom_mod.parseHeader(b) orelse return null;
    if (h.len + h.num_bytes != b.len) return null;
    return b;
}

fn decodeChunkForBloom(
    comptime T: type,
    sa: Allocator,
    bytes: []const u8,
    codec: schema.CompressionCodec,
    levels: schema.Levels,
    n: usize,
    flba_width: usize,
) !column_view.ColumnT(T) {
    var reader = column_mod.ColumnChunkReader(T).init(bytes, codec, levels, sa);
    if (T == []const u8 and flba_width > 0) reader.type_length = flba_width;
    const leaves = try reader.readAll(n);
    return .{
        .values = leaves.values,
        .def_levels = leaves.def_levels,
        .max_def = @intCast(levels.max_def),
        .rep_levels = leaves.rep_levels,
        .max_rep = @intCast(levels.max_rep),
        .has_nulls = leaves.has_nulls,
    };
}

fn isWholeContiguous(raw: *const frame.RawRowGroup, srcs: []const SourceChunk) bool {
    if (srcs.len != raw.rg.columns.items.len) return false;
    for (srcs, 0..) |sc, i| if (sc.leaf != i) return false;
    return true;
}

fn frameColumnOrders(ea: Allocator, raw: *const frame.RawRowGroup, srcs: []const SourceChunk) !Emit.Orders {
    const out = try ea.alloc(i16, srcs.len);
    for (srcs, out) |sc, *dst| dst.* = raw.meta.columnOrderOf(.of(sc.leaf)) orelse return .undeclared;
    return .{ .declared = out };
}

fn frameUncompressedBytes(raw: *const frame.RawRowGroup, n_cols: usize) !u64 {
    var total: u64 = 0;
    if (raw.chunks.len > 0) {
        if (raw.chunks.len != n_cols) return error.SchemaMismatch;
        for (raw.chunks) |c| {
            if (c.leaf >= raw.rg.columns.items.len) return error.SchemaMismatch;
            const sm = raw.rg.columns.items[c.leaf].meta_data orelse return error.InvalidColumnOffsets;
            total +|= std.math.cast(u64, sm.total_uncompressed_size) orelse 0;
        }
    } else {
        if (raw.rg.columns.items.len != n_cols) return error.SchemaMismatch;
        for (raw.rg.columns.items) |*col| {
            const sm = col.meta_data orelse return error.InvalidColumnOffsets;
            total +|= std.math.cast(u64, sm.total_uncompressed_size) orelse 0;
        }
    }
    return total;
}

fn resolveSourceChunk(f: C.Frame, g: *const frame.RawRowGroup, out_i: usize) !SourceChunk {
    if (g.chunks.len > 0) {
        if (out_i >= g.chunks.len) return error.SchemaMismatch;
        const c = g.chunks[out_i];
        if (c.leaf >= g.rg.columns.items.len) return error.SchemaMismatch;
        return .{
            .leaf = c.leaf,
            .col = &g.rg.columns.items[c.leaf],
            .origin = c.origin,
            .bytes = c.bytes,
            .column_index = c.column_index,
            .offset_index = c.offset_index,
            .bloom = c.bloom,
        };
    }
    if (out_i >= g.rg.columns.items.len) return error.SchemaMismatch;
    const col = &g.rg.columns.items[out_i];
    const from, const bytes = try chunkOf(f, g, col);
    return .{
        .leaf = out_i,
        .col = col,
        .origin = @intCast(from),
        .bytes = bytes,
        .column_index = if (col.column_index_out.len > 0) col.column_index_out else null,
        .offset_index = if (col.offset_index_out.len > 0) col.offset_index_out else null,
        .bloom = if (col.bloom_out.len > 0) col.bloom_out else null,
    };
}

/// Where a chunk began in the file it comes from, and its bytes in `Frame.bytes`.
pub fn chunkOf(f: C.Frame, g: *const frame.RawRowGroup, col: *const schema.ColumnChunk) !struct { usize, []const u8 } {
    const cm = col.meta_data orelse return error.InvalidColumnOffsets;
    const at = fastpath.chunkRange(&cm, g.byte_origin +| f.bytes.len) orelse return error.InvalidColumnOffsets;
    if (at.start < g.byte_origin) return error.InvalidColumnOffsets;
    return .{ at.start, f.bytes[at.start - g.byte_origin ..][0..at.len] };
}

var validate_chunk_calls: std.atomic.Value(usize) = .init(0);

pub fn validateChunkPages(bytes: []const u8) !void {
    if (@import("builtin").is_test) _ = validate_chunk_calls.fetchAdd(1, .monotonic);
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

/// How many bytes of pages a raw frame has.
pub fn pagesOf(f: C.Frame) usize {
    if (f.bytes.len > 0) return f.bytes.len; // all columns, in one piece
    const raw: *const frame.RawRowGroup = @ptrCast(@alignCast(f.metadata orelse return 0));
    var n: usize = 0;
    for (raw.chunks) |chunk| n += chunk.bytes.len;
    return n;
}

/// Reject raw frames whose physical+logical+repetition schema disagrees with the fixed output layout.
/// Supports both whole-file schemas (`g.chunks.len == 0`) and projected chunk lists (`g.chunks.len > 0`).
pub fn checkFrameSchema(
    g: *const frame.RawRowGroup,
    out_schema: C.Schema,
    elements: []const schema.SchemaElement,
    leaves: []const typed.Leaf,
) !void {
    const frame_elems = g.meta.schema.items;
    if (g.chunks.len == 0) {
        if (elements.len != frame_elems.len) return error.SchemaMismatch;
        for (elements[1..], frame_elems[1..]) |*a, *b| {
            if ((a.num_children orelse 0) != (b.num_children orelse 0) or !samePhysicalAndLogical(a, b))
                return error.SchemaMismatch;
        }
        for (leaves) |leaf| {
            const e = &frame_elems[leaf.element];
            // All there is to it are the file's own elements, compared above.
            if (leaf.repeated) continue;
            if ((e.repetition_type != .REQUIRED) != leaf.nullable) return error.SchemaMismatch;
            if (!storageMatchesField(e, out_schema[leaf.slot])) return error.SchemaMismatch;
        }
        return;
    }
    if (g.chunks.len != leaves.len) return error.SchemaMismatch;
    for (g.chunks, leaves) |ch, leaf| {
        var walk: schema.LeafIterator = undefined;
        const src_leaf = g.meta.leafAt(ch.leaf, &walk) orelse return error.SchemaMismatch;
        const dst_elem = &elements[leaf.element];
        if (!samePhysicalAndLogical(dst_elem, src_leaf.element)) return error.SchemaMismatch;
        if (src_leaf.max_rep == 0 and !leaf.repeated) {
            if ((src_leaf.element.repetition_type != .REQUIRED) != leaf.nullable) return error.SchemaMismatch;
            if (src_leaf.max_def != leaf.maxLevel()) return error.SchemaMismatch;
            if (!storageMatchesField(src_leaf.element, out_schema[leaf.slot])) return error.SchemaMismatch;
        }
    }
}

fn isPlainSignedInt(e: *const schema.SchemaElement, bits: i8) bool {
    const lt = e.effectiveLogicalType() orelse return true;
    return lt == .INTEGER and lt.INTEGER.isSigned and lt.INTEGER.bitWidth == bits;
}

pub fn samePhysicalAndLogical(a: *const schema.SchemaElement, b: *const schema.SchemaElement) bool {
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

pub fn storageMatchesField(e: *const schema.SchemaElement, f: C.Field) bool {
    // It is written with the annotation that it came with, though only its file's writer knows what that means.
    if (withoutUnknown(e)) |plain| return storageMatchesField(&plain, f);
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
        .float_list => false,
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

// ============================================================================
// Tests
// ============================================================================

const parquet_sink = @import("parquet.zig");
const metadata_mod = @import("../../core/parquet/metadata.zig");

fn retainWithSpan(f: C.Frame, a: Allocator) !C.Frame {
    const raw: *const frame.RawRowGroup = @ptrCast(@alignCast(f.metadata orelse return error.MissingFrameMetadata));
    const kept_bytes = if (f.bytes.len > 0) try a.dupe(u8, f.bytes) else &.{};
    const own = try a.create(frame.RawRowGroup);
    own.* = try raw.cloneWithSpan(a, f.bytes, kept_bytes);
    var kept = f;
    kept.metadata = own;
    kept.bytes = kept_bytes;
    return kept;
}

/// Build a `RawRowGroup` with per-chunk slices + external `column_index`, `offset_index`, and `bloom` bytes
/// from a complete in-memory Parquet file.
fn buildChunksFrame(
    a: Allocator,
    file_bytes: []const u8,
    meta: *const schema.FileMetaData,
    rg_i: usize,
    kept_leaves: ?[]const usize,
    fd: ?std.posix.fd_t,
    source_id: usize,
    file_id: usize,
    stamp: ?frame.RawRowGroup.Stamp,
) !struct { desc: frame.RawRowGroup, frame: C.Frame } {
    const rg = &meta.row_groups.items[rg_i];
    const n = if (kept_leaves) |kl| kl.len else rg.columns.items.len;
    const chunks = try a.alloc(frame.RawRowGroup.Chunk, n);
    for (0..n) |i| {
        const leaf = if (kept_leaves) |kl| kl[i] else i;
        const col = &rg.columns.items[leaf];
        const cm = col.meta_data.?;
        const rng = fastpath.chunkRange(&cm, file_bytes.len).?;
        const ci: ?[]const u8 = if (col.column_index_offset) |co| if (col.column_index_length) |cl|
            fastpath.sliceInBounds(file_bytes, co, cl)
        else
            null else null;
        const oi: ?[]const u8 = if (col.offset_index_offset) |oo| if (col.offset_index_length) |ol|
            fastpath.sliceInBounds(file_bytes, oo, ol)
        else
            null else null;
        const bl_slice = fastpath.carriedFilter(file_bytes, col);
        chunks[i] = .{
            .leaf = leaf,
            .origin = @intCast(rng.start),
            .bytes = file_bytes[rng.start..][0..rng.len],
            .column_index = ci,
            .offset_index = oi,
            .bloom = if (bl_slice.len > 0) bl_slice else null,
        };
    }
    const whole_span: struct { usize, []const u8 } = if (kept_leaves == null) blk: {
        const span = (try fastpath.rowGroupByteRange(rg, file_bytes.len)).?;
        break :blk .{ span.start, file_bytes[span.start..][0..span.len] };
    } else .{ 0, &.{} };

    return .{
        .desc = .{
            .meta = meta,
            .rg = rg,
            .byte_origin = whole_span[0],
            .chunks = chunks,
            .fd = fd,
            .source_id = source_id,
            .file_id = file_id,
            .stamp = stamp,
        },
        .frame = .{
            .rows = @intCast(rg.num_rows),
            .format = frame.format,
            .bytes = whole_span[1],
            .retain = retainWithSpan,
        },
    };
}

test "copied: bounds longer than the column's values aren't handed on, in the footer or in the page index" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fixtures = @import("../../core/parquet/test_fixtures.zig");
    const file_bytes = fixtures.readFileSlice("ci/fixtures/parquet/writer_stats.parquet", a) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    // The INT64 column twice: once as each case has it, and once as it was.
    const leaf = 3;
    const long = "\x1e\x00\x00\x00\x00\x00\x00\x00\x00";
    for ([_]struct { bool, bool }{ .{ false, false }, .{ true, false }, .{ false, true } }) |said| {
        var meta = try metadata_mod.open(a, file_bytes);
        meta.created_by = schema.ZPQ_CREATED_BY;
        const source = meta.schema.items[1 + leaf];
        const names = [_][]const u8{ "changed", "same" };
        var out_schema: [2]C.Field = undefined;
        var elements: [3]schema.SchemaElement = undefined;
        elements[0] = .{ .name = "schema", .type = null, .type_length = null, .repetition_type = null, .num_children = 2, .scale = null, .precision = null, .field_id = null };
        var leaves: [2]typed.Leaf = undefined;
        for (&out_schema, elements[1..], &leaves, names, 0..) |*field, *element, *one, name, i| {
            field.* = .{ .name = name, .meaning = C.Meaning.int64, .nullable = true };
            element.* = source;
            element.name = name;
            one.* = .{ .slot = i, .element = i + 1, .path = names[i..][0..1], .nullable = true };
        }
        const built = try buildChunksFrame(a, file_bytes, &meta, 0, &.{ leaf, leaf }, null, 0, 0, null);
        const chunks = try a.dupe(frame.RawRowGroup.Chunk, built.desc.chunks);
        const columns = meta.row_groups.items[0].columns.items;
        // The two have a chunk of the source each, so that one of them can say something else.
        columns[0] = columns[leaf];
        meta.schema.items[1] = source;
        chunks[0].leaf = 0;
        if (said[0]) columns[0].meta_data.?.statistics.?.max_value = long;
        if (said[1]) {
            var reader = thrift.Reader.init(chunks[0].column_index.?);
            var index = try schema.ColumnIndex.read(a, &reader);
            index.max_values.items[index.max_values.items.len - 1] = long;
            var changed = thrift.Writer.init(a);
            try index.write(&changed);
            chunks[0].column_index = changed.bytes();
        }
        var desc = built.desc;
        desc.chunks = chunks;
        var offer = built.frame;
        offer.metadata = &desc;
        const ps = try parquet_sink.ParquetSink.init(t.allocator, &out_schema, .{ .elements = &elements, .leaves = &leaves });
        defer ps.deinit();
        ps.options.cuts.rows = 1;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = t.allocator, .bytes = 16 << 20 });
        try s.write(s.ctx, .{ .frame = offer });
        try s.commit(s.ctx);
        const written = (try metadata_mod.open(a, ps.committed)).row_groups.items[0].columns.items;
        try t.expectEqual(!said[0], written[0].meta_data.?.statistics != null);
        try t.expectEqual(!said[0] and !said[1], written[0].column_index_offset != null);
        try t.expect(written[1].meta_data.?.statistics != null and written[1].column_index_offset != null);
    }
}

test "copied: contradictory null_pages drop ColumnIndex for any writer, and partial policies keep only trusted claims" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const fixtures = @import("../../core/parquet/test_fixtures.zig");
    const file_bytes = fixtures.readFileSlice("ci/fixtures/parquet/writer_stats.parquet", a) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };

    const root_elem: schema.SchemaElement = .{
        .name = "schema",
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .num_children = 1,
        .scale = null,
        .precision = null,
        .field_id = null,
    };

    // 1. Proven writer: page flagged all-null with null_count=0 on a 3-row page drops ColumnIndex on copy.
    {
        var meta = try metadata_mod.open(a, file_bytes);
        meta.created_by = schema.ZPQ_CREATED_BY;
        const leaf = 3;
        const src_elem = meta.schema.items[1 + leaf];
        const out_schema = [_]C.Field{.{ .name = src_elem.name, .meaning = C.Meaning.int64, .nullable = true }};
        var elems = [_]schema.SchemaElement{ root_elem, src_elem };
        const leaves = [_]typed.Leaf{.{ .slot = 0, .element = 1, .path = &.{src_elem.name}, .nullable = true }};
        const built = try buildChunksFrame(a, file_bytes, &meta, 0, &.{leaf}, null, 0, 0, null);
        const chunks = try a.dupe(frame.RawRowGroup.Chunk, built.desc.chunks);
        var reader = thrift.Reader.init(chunks[0].column_index.?);
        var index = try schema.ColumnIndex.read(a, &reader);
        index.null_pages.items[0] = true;
        index.min_values.items[0] = "";
        index.max_values.items[0] = "";
        index.null_counts.?.items[0] = 0;
        var changed = thrift.Writer.init(a);
        try index.write(&changed);
        chunks[0].column_index = changed.bytes();
        var desc = built.desc;
        desc.chunks = chunks;
        var offer = built.frame;
        offer.metadata = &desc;
        const layout: parquet_sink.Layout = .{ .elements = &elems, .leaves = &leaves };
        const ps = try parquet_sink.ParquetSink.init(t.allocator, &out_schema, layout);
        defer ps.deinit();
        ps.options.cuts.rows = 1;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = t.allocator, .bytes = 16 << 20 });
        try s.write(s.ctx, .{ .frame = offer });
        try s.commit(s.ctx);
        const col = (try metadata_mod.open(a, ps.committed)).row_groups.items[0].columns.items[0];
        try t.expect(col.meta_data.?.statistics != null);
        try t.expect(col.column_index_offset == null);
    }

    // 2. Partial policies on a dictionary BYTE_ARRAY chunk:
    //    - parquet-cpp-arrow 5.0.0 (.no_null_or_exact): keeps bounds marked inexact, drops null_count and ColumnIndex.
    //    - bare Polars v1/v2 (unproven null_count + inexact bounds): drops null_count and ColumnIndex.
    //    - unknown writer (Photon): keeps exact bounds, drops unproven null_count and ColumnIndex.
    for ([_]struct { by: []const u8, ver: i32, nc: ?i64, keep_exact: bool, keep_nulls: bool, keep_ci: bool }{
        .{ .by = "parquet-cpp-arrow version 5.0.0", .ver = 1, .nc = null, .keep_exact = false, .keep_nulls = false, .keep_ci = false },
        .{ .by = "Polars", .ver = 1, .nc = null, .keep_exact = false, .keep_nulls = false, .keep_ci = false },
        .{ .by = "Polars", .ver = 1, .nc = 1, .keep_exact = false, .keep_nulls = false, .keep_ci = false },
        .{ .by = "Polars", .ver = 2, .nc = null, .keep_exact = false, .keep_nulls = false, .keep_ci = false },
        .{ .by = "parquet-mr compatible Photon version 0.2 (build 19.2)", .ver = 1, .nc = null, .keep_exact = true, .keep_nulls = false, .keep_ci = false },
    }) |case| {
        var meta = try metadata_mod.open(a, file_bytes);
        meta.created_by = case.by;
        meta.version = case.ver;
        const cm0 = &meta.row_groups.items[0].columns.items[0].meta_data.?;
        try cm0.encodings.append(a, .RLE_DICTIONARY);
        if (case.nc) |n| cm0.statistics.?.null_count = n;
        const src_elem = meta.schema.items[1];
        const out_schema = [_]C.Field{.{ .name = src_elem.name, .meaning = .text, .nullable = true }};
        var elems = [_]schema.SchemaElement{ root_elem, src_elem };
        const leaves = [_]typed.Leaf{.{ .slot = 0, .element = 1, .path = &.{src_elem.name}, .nullable = true }};
        const built = try buildChunksFrame(a, file_bytes, &meta, 0, &.{0}, null, 0, 0, null);
        const chunks = try a.dupe(frame.RawRowGroup.Chunk, built.desc.chunks);
        if (case.nc) |n| {
            var reader = thrift.Reader.init(chunks[0].column_index.?);
            var index = try schema.ColumnIndex.read(a, &reader);
            index.null_counts.?.items[0] = n;
            var changed = thrift.Writer.init(a);
            try index.write(&changed);
            chunks[0].column_index = changed.bytes();
        }
        var desc = built.desc;
        desc.chunks = chunks;
        var offer = built.frame;
        offer.metadata = &desc;
        const layout: parquet_sink.Layout = .{ .elements = &elems, .leaves = &leaves };
        const ps = try parquet_sink.ParquetSink.init(t.allocator, &out_schema, layout);
        defer ps.deinit();
        ps.options.cuts.rows = 1;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = t.allocator, .bytes = 16 << 20 });
        try s.write(s.ctx, .{ .frame = offer });
        try s.commit(s.ctx);
        const col = (try metadata_mod.open(a, ps.committed)).row_groups.items[0].columns.items[0];
        const st = col.meta_data.?.statistics.?;
        try t.expect(st.min_value != null and st.max_value != null);
        if (!case.keep_exact) {
            try t.expectEqual(@as(?bool, false), st.is_min_value_exact);
            try t.expectEqual(@as(?bool, false), st.is_max_value_exact);
        }
        try t.expectEqual(case.keep_nulls, st.null_count != null);
        try t.expectEqual(case.keep_ci, col.column_index_offset != null);
    }

    // 3. Proven writer whose chunk claims all-null alongside bounds: copy drops the refuted null_count so the
    //    output never becomes an uncontradicted all-null chunk.
    {
        var meta = try metadata_mod.open(a, file_bytes);
        meta.created_by = schema.ZPQ_CREATED_BY;
        const leaf = 3;
        const cm3 = &meta.row_groups.items[0].columns.items[leaf].meta_data.?;
        cm3.statistics.?.null_count = cm3.num_values;
        try t.expect(cm3.statistics.?.nullCountContradicted(cm3.num_values));
        const src_elem = meta.schema.items[1 + leaf];
        const out_schema = [_]C.Field{.{ .name = src_elem.name, .meaning = C.Meaning.int64, .nullable = true }};
        var elems = [_]schema.SchemaElement{ root_elem, src_elem };
        const leaves = [_]typed.Leaf{.{ .slot = 0, .element = 1, .path = &.{src_elem.name}, .nullable = true }};
        const built = try buildChunksFrame(a, file_bytes, &meta, 0, &.{leaf}, null, 0, 0, null);
        var desc = built.desc;
        var offer = built.frame;
        offer.metadata = &desc;
        const layout: parquet_sink.Layout = .{ .elements = &elems, .leaves = &leaves };
        const ps = try parquet_sink.ParquetSink.init(t.allocator, &out_schema, layout);
        defer ps.deinit();
        ps.options.cuts.rows = 1;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = t.allocator, .bytes = 16 << 20 });
        try s.write(s.ctx, .{ .frame = offer });
        try s.commit(s.ctx);
        const col = (try metadata_mod.open(a, ps.committed)).row_groups.items[0].columns.items[0];
        const st = col.meta_data.?.statistics.?;
        try t.expect(st.min_value != null and st.max_value != null);
        try t.expect(st.null_count == null);
    }
}

test "copied: old writer (parquet-cpp 1.2.9) OOM propagates instead of dropping page index" {
    const t = std.testing;
    const a = t.allocator;
    const path = "ci/fixtures/parquet/writer_stats.parquet";
    const file_bytes = @import("../../core/parquet/test_fixtures.zig").readFileSlice(path, a) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer a.free(file_bytes);

    var meta = try metadata_mod.open(a, file_bytes);
    defer meta.deinit(a);
    // Exercise the `equal_only` policy path where column 0 keeps its index and statistics (null_count proven).
    meta.created_by = "parquet-mr version 1.9.0";

    var setup = std.heap.ArenaAllocator.init(a);
    defer setup.deinit();
    const sa = setup.allocator();

    // Project column 0 alone (a STRING whose bounds are an equal pair, which may stay).
    const src_elem0 = meta.schema.items[1];
    const out_schema = [_]C.Field{.{
        .name = src_elem0.name,
        .meaning = .text,
        .nullable = src_elem0.repetition_type != .REQUIRED,
    }};
    var lay_elems = [_]schema.SchemaElement{
        .{ .name = "schema", .type = null, .type_length = null, .repetition_type = null, .num_children = 1, .scale = null, .precision = null, .field_id = null },
        src_elem0,
    };
    const lay_leaves = [_]typed.Leaf{.{
        .slot = 0,
        .element = 1,
        .path = &.{src_elem0.name},
        .nullable = src_elem0.repetition_type != .REQUIRED,
    }};
    const layout: parquet_sink.Layout = .{ .elements = &lay_elems, .leaves = &lay_leaves };

    var built = try buildChunksFrame(sa, file_bytes, &meta, 0, &.{0}, null, 0, 0, null);
    var offer_frame = built.frame;
    offer_frame.metadata = &built.desc;

    // 1. Baseline unbounded run: must keep ColumnIndex and OffsetIndex.
    var baseline: []u8 = &.{};
    defer a.free(baseline);
    {
        const ps = try parquet_sink.ParquetSink.init(a, &out_schema, layout);
        defer ps.deinit();
        ps.options.cuts.rows = 1;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try s.write(s.ctx, .{ .frame = offer_frame });
        try s.commit(s.ctx);
        baseline = try a.dupe(u8, ps.committed);

        var dm = try metadata_mod.open(a, baseline);
        defer dm.deinit(a);
        const col0 = dm.row_groups.items[0].columns.items[0];
        try t.expect(col0.column_index_offset != null);
        try t.expect(col0.offset_index_offset != null);
    }

    // 2. Inject OutOfMemory at every allocation inside ParquetSink: every run must either return OutOfMemory
    //    or produce the exact same bytes (never a file missing its index).
    var fail_idx: usize = 0;
    var oom_hits: usize = 0;
    while (true) : (fail_idx += 1) {
        var fail = t.FailingAllocator.init(a, .{ .fail_index = fail_idx });
        const Memory = struct {
            bytes: std.ArrayList(u8) = .empty,
            fn write(ctx: *anyopaque, bytes: []const u8) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                try self.bytes.appendSlice(t.allocator, bytes);
            }
            fn reset(ctx: *anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                self.bytes.clearRetainingCapacity();
            }
        };
        var target: Memory = .{};
        defer target.bytes.deinit(a);

        var ps = parquet_sink.ParquetSink.initTarget(&out_schema, layout, .{
            .ctx = &target,
            .write = Memory.write,
            .reset = Memory.reset,
        });
        defer ps.deinit();
        ps.options.cuts.rows = 1;
        const s = ps.sink();

        const run_res: ?anyerror = blk: {
            s.begin.?(s.ctx, .{ .allocator = fail.allocator(), .bytes = 16 << 20 }) catch |e| break :blk e;
            s.write(s.ctx, .{ .frame = offer_frame }) catch |e| {
                s.abort(s.ctx);
                break :blk e;
            };
            s.commit(s.ctx) catch |e| {
                s.abort(s.ctx);
                break :blk e;
            };
            break :blk null;
        };
        if (run_res) |err| {
            try t.expectEqual(error.OutOfMemory, err);
            oom_hits += 1;
        } else {
            try t.expectEqualSlices(u8, baseline, target.bytes.items);
            break;
        }
    }
    try t.expect(oom_hits > 0);
}

test "copied: forced retain, FdCache lifecycle, stamp check, retry, and sharing-on == sharing-off bytes" {
    const t = std.testing;
    const a = t.allocator;
    const path = "ci/fixtures/parquet/bloom_keys.parquet";
    const file_bytes = @import("../../core/parquet/test_fixtures.zig").readFileSlice(path, a) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer a.free(file_bytes);

    var meta = try metadata_mod.open(a, file_bytes);
    defer meta.deinit(a);

    var setup = std.heap.ArenaAllocator.init(a);
    defer setup.deinit();
    const sa = setup.allocator();

    // Project columns 0 (id: INT64) and 2 (cat: STRING) from bloom_keys.parquet — non-contiguous with empty Frame.bytes!
    const kept = [_]usize{ 0, 2 };
    const e0 = meta.schema.items[1];
    const e2 = meta.schema.items[3];
    const out_schema = [_]C.Field{
        .{ .name = e0.name, .meaning = .{ .int = .{} }, .nullable = e0.repetition_type != .REQUIRED },
        .{ .name = e2.name, .meaning = .text, .nullable = e2.repetition_type != .REQUIRED },
    };
    var lay_elems = [_]schema.SchemaElement{
        .{ .name = "schema", .type = null, .type_length = null, .repetition_type = null, .num_children = 2, .scale = null, .precision = null, .field_id = null },
        e0,
        e2,
    };
    const lay_leaves = [_]typed.Leaf{
        .{ .slot = 0, .element = 1, .path = &.{e0.name}, .nullable = e0.repetition_type != .REQUIRED },
        .{ .slot = 1, .element = 2, .path = &.{e2.name}, .nullable = e2.repetition_type != .REQUIRED },
    };
    const layout: parquet_sink.Layout = .{ .elements = &lay_elems, .leaves = &lay_leaves };

    const fake_fd: std.posix.fd_t = if (@import("builtin").os.tag == .windows) @ptrFromInt(8) else 17;
    const stamp: frame.RawRowGroup.Stamp = .{ .dev = 1, .ino = 2, .size = file_bytes.len, .mtime_sec = 100, .mtime_nsec = 200 };

    // Build projected frames for all row groups (empty Frame.bytes, per-chunk slices + external indexes & Bloom).
    const n_rgs = meta.row_groups.items.len;
    const frames = try sa.alloc(C.Frame, n_rgs);
    const descs = try sa.alloc(frame.RawRowGroup, n_rgs);
    for (0..n_rgs) |rg_i| {
        const b = try buildChunksFrame(sa, file_bytes, &meta, rg_i, &kept, fake_fd, 0, 0, stamp);
        descs[rg_i] = b.desc;
        frames[rg_i] = b.frame;
        frames[rg_i].metadata = &descs[rg_i];
    }

    const ShareTarget = struct {
        file_bytes: []const u8,
        out: std.ArrayList(u8) = .empty,
        share_enabled: bool = true,
        dup_succeeds: bool = true,
        fail_stamp: bool = false,
        dups: usize = 0,
        closes: usize = 0,
        kernel_calls: usize = 0,

        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.out.appendSlice(t.allocator, bytes);
        }
        fn reset(ctx: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.out.clearRetainingCapacity();
        }
        fn copyRange(ctx: *anyopaque, _: std.posix.fd_t, offset: u64, len: usize, st: ?frame.RawRowGroup.Stamp) !usize {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (self.fail_stamp) return error.InputChanged;
            if (st == null) return error.MissingStamp;
            self.kernel_calls += 1;
            const off: usize = @intCast(offset);
            try self.out.appendSlice(t.allocator, self.file_bytes[off..][0..len]);
            return len;
        }
        fn dupFd(ctx: *anyopaque, fd: std.posix.fd_t) ?std.posix.fd_t {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!self.dup_succeeds) return null;
            self.dups += 1;
            return fd;
        }
        fn closeFd(ctx: *anyopaque, _: std.posix.fd_t) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.closes += 1;
        }
        fn target(self: *@This()) parquet_sink.Target {
            return .{
                .ctx = self,
                .write = write,
                .reset = reset,
                .copy_range = if (self.share_enabled) copyRange else null,
                .dup_fd = if (self.share_enabled) dupFd else null,
                .close_fd = if (self.share_enabled) closeFd else null,
            };
        }
    };

    // 1. Run with sharing ON and cuts.rows = 1 (synchronous loan: no dup needed, kernel range copy runs)
    //    AND run with cuts.rows = 10_000_000 (forces retain BEFORE first write, pins fd once, closes on commit).
    for ([_]usize{ 1, 10_000_000 }) |cut_rows| {
        var t_on: ShareTarget = .{ .file_bytes = file_bytes, .share_enabled = true };
        defer t_on.out.deinit(a);
        var ps_on = parquet_sink.ParquetSink.initTarget(&out_schema, layout, t_on.target());
        defer ps_on.deinit();
        ps_on.options.cuts.rows = cut_rows;
        const s_on = ps_on.sink();
        try s_on.begin.?(s_on.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        for (frames) |fr| try s_on.write(s_on.ctx, .{ .frame = fr });
        try s_on.commit(s_on.ctx);

        // Zero leaked dup'd fds!
        try t.expectEqual(t_on.dups, t_on.closes);
        if (cut_rows == 1) {
            // Synchronous loan needs no dup.
            try t.expectEqual(@as(usize, 0), t_on.dups);
            try t.expect(t_on.kernel_calls > 0);
        } else {
            // Forced retain before first write pins fd at most once for the file.
            try t.expectEqual(@as(usize, 1), t_on.dups);
        }

        // 2. Sharing OFF (ZPQ_SHARE_BLOCKS=0) -> byte-for-byte identical output!
        var t_off: ShareTarget = .{ .file_bytes = file_bytes, .share_enabled = false };
        defer t_off.out.deinit(a);
        var ps_off = parquet_sink.ParquetSink.initTarget(&out_schema, layout, t_off.target());
        defer ps_off.deinit();
        ps_off.options.cuts.rows = cut_rows;
        const s_off = ps_off.sink();
        try s_off.begin.?(s_off.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        for (frames) |fr| try s_off.write(s_off.ctx, .{ .frame = fr });
        try s_off.commit(s_off.ctx);
        try t.expectEqualSlices(u8, t_on.out.items, t_off.out.items);

        // 3. dup_fd failure -> still byte-for-byte identical output!
        var t_nodup: ShareTarget = .{ .file_bytes = file_bytes, .share_enabled = true, .dup_succeeds = false };
        defer t_nodup.out.deinit(a);
        var ps_nd = parquet_sink.ParquetSink.initTarget(&out_schema, layout, t_nodup.target());
        defer ps_nd.deinit();
        ps_nd.options.cuts.rows = cut_rows;
        const s_nd = ps_nd.sink();
        try s_nd.begin.?(s_nd.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        for (frames) |fr| try s_nd.write(s_nd.ctx, .{ .frame = fr });
        try s_nd.commit(s_nd.ctx);
        try t.expectEqualSlices(u8, t_on.out.items, t_nodup.out.items);

        // 4. Forced second attempt (abort -> begin -> commit) -> byte-for-byte identical + dup'd fds closed on abort!
        var t_retry: ShareTarget = .{ .file_bytes = file_bytes, .share_enabled = true };
        defer t_retry.out.deinit(a);
        var ps_r = parquet_sink.ParquetSink.initTarget(&out_schema, layout, t_retry.target());
        defer ps_r.deinit();
        ps_r.options.cuts.rows = cut_rows;
        const s_r = ps_r.sink();
        try s_r.begin.?(s_r.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try s_r.write(s_r.ctx, .{ .frame = frames[0] });
        s_r.abort(s_r.ctx);
        try t.expectEqual(t_retry.dups, t_retry.closes);
        try s_r.begin.?(s_r.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        for (frames) |fr| try s_r.write(s_r.ctx, .{ .frame = fr });
        try s_r.commit(s_r.ctx);
        try t.expectEqual(t_retry.dups, t_retry.closes);
        try t.expectEqualSlices(u8, t_on.out.items, t_retry.out.items);

        // Verify output footer kept carried Bloom filters and page indexes where source had them.
        var out_meta = try metadata_mod.open(a, t_on.out.items);
        defer out_meta.deinit(a);
        try t.expectEqual(meta.num_rows, out_meta.num_rows);
        if (cut_rows == 1) {
            try t.expectEqual(n_rgs, out_meta.row_groups.items.len);
            // Source bloom_keys.parquet carries Bloom filters on column 0.
            if (meta.row_groups.items[0].columns.items[0].meta_data.?.bloom_filter_offset != null) {
                try t.expect(out_meta.row_groups.items[0].columns.items[0].meta_data.?.bloom_filter_offset != null);
            }
            if (meta.row_groups.items[0].columns.items[0].offset_index_offset != null) {
                try t.expect(out_meta.row_groups.items[0].columns.items[0].offset_index_offset != null);
            }
        } else {
            // All 8 small row groups coalesce into 1 row group with carried Bloom filter and page indexes.
            try t.expectEqual(@as(usize, 1), out_meta.row_groups.items.len);
            if (meta.row_groups.items[0].columns.items[0].meta_data.?.bloom_filter_offset != null) {
                try t.expect(out_meta.row_groups.items[0].columns.items[0].meta_data.?.bloom_filter_offset != null);
            }
            if (meta.row_groups.items[0].columns.items[0].offset_index_offset != null) {
                try t.expect(out_meta.row_groups.items[0].columns.items[0].offset_index_offset != null);
            }
        }
    }

    // 4b. Codec override (--codec zstd) with large cuts must NOT coalesce as SNAPPY; every chunk is recompressed to ZSTD.
    {
        const ps_z = try parquet_sink.ParquetSink.init(a, &out_schema, layout);
        defer ps_z.deinit();
        ps_z.options.codec = .ZSTD;
        ps_z.options.cuts.rows = 10_000_000;
        const s_z = ps_z.sink();
        try s_z.begin.?(s_z.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        for (frames) |fr| try s_z.write(s_z.ctx, .{ .frame = fr });
        try s_z.commit(s_z.ctx);

        var zm = try metadata_mod.open(a, ps_z.committed);
        defer zm.deinit(a);
        try t.expectEqual(meta.num_rows, zm.num_rows);
        try t.expectEqual(n_rgs, zm.row_groups.items.len);
        for (zm.row_groups.items) |rg| {
            for (rg.columns.items) |col| {
                try t.expectEqual(schema.CompressionCodec.ZSTD, col.meta_data.?.codec);
            }
        }
    }

    // 5. Stamp mismatch during range copy returns error.InputChanged and closes all dup'd fds on abort.
    {
        var t_bad: ShareTarget = .{ .file_bytes = file_bytes, .share_enabled = true, .fail_stamp = true };
        defer t_bad.out.deinit(a);
        var ps_bad = parquet_sink.ParquetSink.initTarget(&out_schema, layout, t_bad.target());
        defer ps_bad.deinit();
        ps_bad.options.cuts.rows = 1;
        const s_bad = ps_bad.sink();
        try s_bad.begin.?(s_bad.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try t.expectError(error.InputChanged, s_bad.write(s_bad.ctx, .{ .frame = frames[0] }));
        s_bad.abort(s_bad.ctx);
        try t.expectEqual(t_bad.dups, t_bad.closes);
    }
}

test "copied: INT96 (year 0001) and LIST columns pass through untouched as copied chunks" {
    const t = std.testing;
    const a = t.allocator;

    // 1. INT96 year 0001 (outside 1677..2262): must copy verbatim without Int96OutOfRange.
    {
        const path = "ci/fixtures/parquet/int96_year1.parquet";
        const file_bytes = @import("../../core/parquet/test_fixtures.zig").readFileSlice(path, a) catch |err| {
            if (err == error.FileNotFound) return error.SkipZigTest;
            return err;
        };
        defer a.free(file_bytes);
        var meta = try metadata_mod.open(a, file_bytes);
        defer meta.deinit(a);

        var setup = std.heap.ArenaAllocator.init(a);
        defer setup.deinit();
        const sa = setup.allocator();

        var fields = try sa.alloc(C.Field, meta.row_groups.items[0].columns.items.len);
        var leaves = try sa.alloc(typed.Leaf, fields.len);
        var walk: schema.LeafIterator = .init(meta.schema.items);
        var idx: usize = 0;
        while (walk.next()) |lf| : (idx += 1) {
            const elem_idx = walk.pos - 1;
            const meaning: C.Meaning = if (decimal.kindFromSchema(lf.element)) |k|
                .{ .decimal = .{ .precision = @intCast(k.precision), .scale = @intCast(k.scale) } }
            else if (lf.element.type == .INT96)
                .int96
            else if (lf.element.effectiveLogicalType()) |lt| switch (lt) {
                .DATE => .date,
                .STRING => .text,
                else => .{ .int = .{} },
            } else if (lf.element.type == .INT64)
                .{ .int = .{} }
            else
                .text;
            fields[idx] = .{
                .name = lf.element.name,
                .meaning = meaning,
                .nullable = lf.element.repetition_type != .REQUIRED,
            };
            leaves[idx] = .{
                .slot = idx,
                .element = elem_idx,
                .path = try sa.dupe([]const u8, lf.path),
                .nullable = lf.element.repetition_type != .REQUIRED,
            };
        }
        const layout: parquet_sink.Layout = .{ .elements = meta.schema.items, .leaves = leaves };
        var built = try buildChunksFrame(sa, file_bytes, &meta, 0, null, null, 0, 0, null);
        var fr = built.frame;
        fr.metadata = &built.desc;

        const ps = try parquet_sink.ParquetSink.init(a, fields, layout);
        defer ps.deinit();
        ps.options.cuts.rows = 1;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try s.write(s.ctx, .{ .frame = fr });
        try s.commit(s.ctx);

        var dm = try metadata_mod.open(a, ps.committed);
        defer dm.deinit(a);
        try t.expectEqual(meta.num_rows, dm.num_rows);
        var saw_int96 = false;
        for (dm.schema.items) |el| if (el.type == .INT96) {
            saw_int96 = true;
        };
        try t.expect(saw_int96);
    }

    // 2. LIST column (REPEATED): passes through untouched via per-chunk copy.
    {
        const path = "ci/fixtures/parquet/list_int64.parquet";
        const file_bytes = @import("../../core/parquet/test_fixtures.zig").readFileSlice(path, a) catch |err| {
            if (err == error.FileNotFound) return error.SkipZigTest;
            return err;
        };
        defer a.free(file_bytes);
        var meta = try metadata_mod.open(a, file_bytes);
        defer meta.deinit(a);

        var setup = std.heap.ArenaAllocator.init(a);
        defer setup.deinit();
        const sa = setup.allocator();

        var fields = try sa.alloc(C.Field, meta.row_groups.items[0].columns.items.len);
        var leaves = try sa.alloc(typed.Leaf, fields.len);
        var walk: schema.LeafIterator = .init(meta.schema.items);
        var idx: usize = 0;
        while (walk.next()) |lf| : (idx += 1) {
            const elem_idx = walk.pos - 1;
            fields[idx] = .{
                .name = lf.element.name,
                .meaning = .{ .int = .{} },
                .nullable = lf.element.repetition_type != .REQUIRED,
            };
            leaves[idx] = .{
                .slot = idx,
                .element = elem_idx,
                .path = try sa.dupe([]const u8, lf.path),
                .nullable = lf.element.repetition_type != .REQUIRED,
            };
        }
        const layout: parquet_sink.Layout = .{ .elements = meta.schema.items, .leaves = leaves };
        var built = try buildChunksFrame(sa, file_bytes, &meta, 0, null, null, 0, 0, null);
        var fr = built.frame;
        fr.metadata = &built.desc;

        const ps = try parquet_sink.ParquetSink.init(a, fields, layout);
        defer ps.deinit();
        ps.options.cuts.rows = 1;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try s.write(s.ctx, .{ .frame = fr });
        try s.commit(s.ctx);

        var dm = try metadata_mod.open(a, ps.committed);
        defer dm.deinit(a);
        try t.expectEqual(meta.num_rows, dm.num_rows);
        try t.expectEqual(meta.schema.items.len, dm.schema.items.len);
    }
}

test "copied: coalescing two small groups with index-only bounds propagates OutOfMemory" {
    const t = std.testing;
    const a = t.allocator;
    const out_schema = [_]C.Field{.{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false }};

    // Build two 1-RG Parquet files whose DATA_PAGE headers carry no statistics (bounds live only in ColumnIndex).
    const makeIndexOnlyFile = struct {
        fn go(alloc: Allocator, schema_fields: C.Schema, vals: []const i64) ![]u8 {
            const ps = try parquet_sink.ParquetSink.init(alloc, schema_fields, null);
            defer ps.deinit();
            const s = ps.sink();
            try s.begin.?(s.ctx, .{ .allocator = alloc, .bytes = 16 << 20 });
            try s.write(s.ctx, .{ .tile = .{
                .columns = &.{.{ .data = .{ .int = vals } }},
                .len = vals.len,
            } });
            try s.commit(s.ctx);
            return try alloc.dupe(u8, ps.committed);
        }
    }.go;

    const b0 = try makeIndexOnlyFile(a, &out_schema, &.{ 10, 20 });
    defer a.free(b0);
    const b1 = try makeIndexOnlyFile(a, &out_schema, &.{ 30, 40 });
    defer a.free(b1);

    var m0 = try metadata_mod.open(a, b0);
    defer m0.deinit(a);
    var m1 = try metadata_mod.open(a, b1);
    defer m1.deinit(a);

    var setup = std.heap.ArenaAllocator.init(a);
    defer setup.deinit();
    const sa = setup.allocator();

    var f0_built = try buildChunksFrame(sa, b0, &m0, 0, null, null, 0, 0, null);
    var f1_built = try buildChunksFrame(sa, b1, &m1, 0, null, null, 0, 1, null);
    // Confirm the input groups carry ColumnIndex bounds and no page-header statistics.
    try t.expect(f0_built.desc.chunks[0].column_index != null);
    try t.expect(f1_built.desc.chunks[0].column_index != null);
    var fr0 = f0_built.frame;
    fr0.metadata = &f0_built.desc;
    var fr1 = f1_built.frame;
    fr1.metadata = &f1_built.desc;

    // 1. Baseline unbounded run: coalesces into 1 RG whose ColumnIndex retains both pages' bounds.
    var baseline: []u8 = &.{};
    defer a.free(baseline);
    {
        const ps = try parquet_sink.ParquetSink.init(a, &out_schema, null);
        defer ps.deinit();
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try s.write(s.ctx, .{ .frame = fr0 });
        try s.write(s.ctx, .{ .frame = fr1 });
        try s.commit(s.ctx);
        baseline = try a.dupe(u8, ps.committed);

        var dm = try metadata_mod.open(a, baseline);
        defer dm.deinit(a);
        try t.expectEqual(@as(usize, 1), dm.row_groups.items.len);
        const col0 = dm.row_groups.items[0].columns.items[0];
        try t.expect(col0.column_index_offset != null);
        try t.expect(col0.offset_index_offset != null);
        const ci_bytes = fastpath.sliceInBounds(baseline, col0.column_index_offset.?, col0.column_index_length.?).?;
        var r = thrift.Reader.init(ci_bytes);
        var ci = try schema.ColumnIndex.read(a, &r);
        defer {
            ci.null_pages.deinit(a);
            ci.min_values.deinit(a);
            ci.max_values.deinit(a);
            if (ci.null_counts) |*nc| nc.deinit(a);
            if (ci.nan_counts) |*nc| nc.deinit(a);
        }
        try t.expectEqual(@as(usize, 2), ci.min_values.items.len);
        try t.expectEqual(@as(i64, 10), std.mem.readInt(i64, ci.min_values.items[0][0..8], .little));
        try t.expectEqual(@as(i64, 20), std.mem.readInt(i64, ci.max_values.items[0][0..8], .little));
        try t.expectEqual(@as(i64, 30), std.mem.readInt(i64, ci.min_values.items[1][0..8], .little));
        try t.expectEqual(@as(i64, 40), std.mem.readInt(i64, ci.max_values.items[1][0..8], .little));
    }

    // 2. Fail once at every allocation step inside ParquetSink: every run must return OutOfMemory or identical bytes.
    var fail_idx: usize = 0;
    var oom_hits: usize = 0;
    while (true) : (fail_idx += 1) {
        var fail = t.FailingAllocator.init(a, .{ .fail_index = fail_idx });
        const Memory = struct {
            bytes: std.ArrayList(u8) = .empty,
            fn write(ctx: *anyopaque, bytes: []const u8) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                try self.bytes.appendSlice(t.allocator, bytes);
            }
            fn reset(ctx: *anyopaque) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                self.bytes.clearRetainingCapacity();
            }
        };
        var target: Memory = .{};
        defer target.bytes.deinit(a);

        var ps = parquet_sink.ParquetSink.initTarget(&out_schema, null, .{
            .ctx = &target,
            .write = Memory.write,
            .reset = Memory.reset,
        });
        defer ps.deinit();
        const s = ps.sink();

        const run_res: ?anyerror = blk: {
            s.begin.?(s.ctx, .{ .allocator = fail.allocator(), .bytes = 16 << 20 }) catch |e| break :blk e;
            s.write(s.ctx, .{ .frame = fr0 }) catch |e| {
                s.abort(s.ctx);
                break :blk e;
            };
            s.write(s.ctx, .{ .frame = fr1 }) catch |e| {
                s.abort(s.ctx);
                break :blk e;
            };
            s.commit(s.ctx) catch |e| {
                s.abort(s.ctx);
                break :blk e;
            };
            break :blk null;
        };
        if (run_res) |err| {
            try t.expectEqual(error.OutOfMemory, err);
            oom_hits += 1;
        } else {
            try t.expectEqualSlices(u8, baseline, target.bytes.items);
            break;
        }
    }
    try t.expect(oom_hits > 0);
}

test "copied: 2400 tiny mixed-codec groups (SNAPPY then GZIP) split at codec change and fit under 40 MiB" {
    const t = std.testing;
    const a = t.allocator;
    const ledger = @import("../../core/ledger.zig");
    const out_schema = [_]C.Field{.{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false }};

    // Build one tiny SNAPPY group and one tiny GZIP group, then stream 1 SNAPPY + 2399 GZIP groups.
    const makeSingleRg = struct {
        fn go(alloc: Allocator, schema_fields: C.Schema, codec: schema.CompressionCodec, val: i64) ![]u8 {
            const ps = try parquet_sink.ParquetSink.init(alloc, schema_fields, null);
            defer ps.deinit();
            ps.options.codec = codec;
            const s = ps.sink();
            try s.begin.?(s.ctx, .{ .allocator = alloc, .bytes = 16 << 20 });
            try s.write(s.ctx, .{ .tile = .{
                .columns = &.{.{ .data = .{ .int = &.{val} } }},
                .len = 1,
            } });
            try s.commit(s.ctx);
            return try alloc.dupe(u8, ps.committed);
        }
    }.go;

    const snappy_bytes = try makeSingleRg(a, &out_schema, .SNAPPY, 1);
    defer a.free(snappy_bytes);
    const gzip_bytes = try makeSingleRg(a, &out_schema, .GZIP, 2);
    defer a.free(gzip_bytes);

    var snappy_meta = try metadata_mod.open(a, snappy_bytes);
    defer snappy_meta.deinit(a);
    var gzip_meta = try metadata_mod.open(a, gzip_bytes);
    defer gzip_meta.deinit(a);

    var setup = std.heap.ArenaAllocator.init(a);
    defer setup.deinit();
    const sa = setup.allocator();
    var snappy_built = try buildChunksFrame(sa, snappy_bytes, &snappy_meta, 0, null, null, 0, 0, null);
    var snappy_fr = snappy_built.frame;
    snappy_fr.metadata = &snappy_built.desc;
    var gzip_built = try buildChunksFrame(sa, gzip_bytes, &gzip_meta, 0, null, null, 0, 1, null);
    var gzip_fr = gzip_built.frame;
    gzip_fr.metadata = &gzip_built.desc;

    const total_groups: usize = 2400;

    // 1. Unbounded run.
    var unbounded: []u8 = &.{};
    defer a.free(unbounded);
    {
        const ps = try parquet_sink.ParquetSink.init(a, &out_schema, null);
        defer ps.deinit();
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = std.math.maxInt(usize) });
        try s.write(s.ctx, .{ .frame = snappy_fr });
        for (1..total_groups) |_| try s.write(s.ctx, .{ .frame = gzip_fr });
        try s.commit(s.ctx);
        unbounded = try a.dupe(u8, ps.committed);

        var dm = try metadata_mod.open(a, unbounded);
        defer dm.deinit(a);
        try t.expectEqual(@as(i64, total_groups), dm.num_rows);
        // RG 0 stays SNAPPY alone; RG 1..2399 coalesce into a single GZIP row group.
        try t.expectEqual(@as(usize, 2), dm.row_groups.items.len);
        try t.expectEqual(schema.CompressionCodec.SNAPPY, dm.row_groups.items[0].columns.items[0].meta_data.?.codec);
        try t.expectEqual(schema.CompressionCodec.GZIP, dm.row_groups.items[1].columns.items[0].meta_data.?.codec);
        try t.expectEqual(@as(i64, 1), dm.row_groups.items[0].num_rows);
        try t.expectEqual(@as(i64, total_groups - 1), dm.row_groups.items[1].num_rows);
    }

    // 2. Bounded at 40 MiB: must succeed with exact same bytes and stay well below the budget.
    {
        const Memory = struct {
            bytes: std.ArrayList(u8) = .empty,
            fn write(ctx: *anyopaque, bytes: []const u8) !void {
                const self: *@This() = @ptrCast(@alignCast(ctx));
                try self.bytes.appendSlice(t.allocator, bytes);
            }
        };
        var target: Memory = .{};
        defer target.bytes.deinit(a);

        var budget: ledger.SharedBudget = .{ .limit = 40 << 20 };
        var charged: ledger.Charged = .{ .child = a, .budget = &budget };
        var ps = parquet_sink.ParquetSink.initTarget(&out_schema, null, .{
            .ctx = &target,
            .write = Memory.write,
        });
        defer ps.deinit();
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        try s.write(s.ctx, .{ .frame = snappy_fr });
        for (1..total_groups) |_| try s.write(s.ctx, .{ .frame = gzip_fr });
        try s.commit(s.ctx);

        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        try t.expect(budget.peak.load(.monotonic) < (40 << 20));
        try t.expectEqualSlices(u8, unbounded, target.bytes.items);
    }
}

test "copied: zero-copy coalescing forwards fd and stamp to copyRange and matches sharing-off bytes" {
    const t = std.testing;
    const a = t.allocator;
    const path = "ci/fixtures/parquet/bloom_keys.parquet";
    const file_bytes = @import("../../core/parquet/test_fixtures.zig").readFileSlice(path, a) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer a.free(file_bytes);

    var meta = try metadata_mod.open(a, file_bytes);
    defer meta.deinit(a);
    try t.expect(meta.row_groups.items.len >= 2);

    var setup = std.heap.ArenaAllocator.init(a);
    defer setup.deinit();
    const sa = setup.allocator();

    // Whole contiguous frames for all columns of bloom_keys.parquet (0: id, 1: tag, 2: cat).
    const n_cols = meta.row_groups.items[0].columns.items.len;
    const out_schema = try sa.alloc(C.Field, n_cols);
    const lay_elems = try sa.alloc(schema.SchemaElement, n_cols + 1);
    const lay_leaves = try sa.alloc(typed.Leaf, n_cols);
    lay_elems[0] = .{ .name = "schema", .type = null, .type_length = null, .repetition_type = null, .num_children = @intCast(n_cols), .scale = null, .precision = null, .field_id = null };
    for (0..n_cols) |ci| {
        const e = meta.schema.items[ci + 1];
        lay_elems[ci + 1] = e;
        out_schema[ci] = .{
            .name = e.name,
            .meaning = switch (e.type.?) {
                .INT64 => .{ .int = .{} },
                .DOUBLE => .{ .float = .f64 },
                else => .text,
            },
            .nullable = e.repetition_type != .REQUIRED,
        };
        const col_path = try sa.dupe([]const u8, &.{e.name});
        lay_leaves[ci] = .{ .slot = ci, .element = ci + 1, .path = col_path, .nullable = e.repetition_type != .REQUIRED };
    }
    const layout: parquet_sink.Layout = .{ .elements = lay_elems, .leaves = lay_leaves };

    const fake_fd: std.posix.fd_t = if (@import("builtin").os.tag == .windows) @ptrFromInt(9) else 23;
    const stamp: frame.RawRowGroup.Stamp = .{ .dev = 3, .ino = 4, .size = file_bytes.len, .mtime_sec = 500, .mtime_nsec = 600 };

    const n_rgs = meta.row_groups.items.len;
    const frames = try sa.alloc(C.Frame, n_rgs);
    const descs = try sa.alloc(frame.RawRowGroup, n_rgs);
    for (0..n_rgs) |rg_i| {
        const b = try buildChunksFrame(sa, file_bytes, &meta, rg_i, null, fake_fd, 0, 0, stamp);
        descs[rg_i] = b.desc;
        frames[rg_i] = b.frame;
        frames[rg_i].metadata = &descs[rg_i];
    }

    const CoalesceTarget = struct {
        file_bytes: []const u8,
        expected_stamp: frame.RawRowGroup.Stamp,
        out: std.ArrayList(u8) = .empty,
        share_enabled: bool = true,
        fail_stamp: bool = false,
        dups: usize = 0,
        closes: usize = 0,
        kernel_calls: usize = 0,

        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.out.appendSlice(t.allocator, bytes);
        }
        fn reset(ctx: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.out.clearRetainingCapacity();
        }
        fn copyRange(ctx: *anyopaque, _: std.posix.fd_t, offset: u64, len: usize, st: ?frame.RawRowGroup.Stamp) !usize {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (self.fail_stamp) return error.InputChanged;
            const got = st orelse return error.MissingStamp;
            if (!std.meta.eql(got, self.expected_stamp)) return error.InputChanged;
            self.kernel_calls += 1;
            const off: usize = @intCast(offset);
            try self.out.appendSlice(t.allocator, self.file_bytes[off..][0..len]);
            return len;
        }
        fn dupFd(ctx: *anyopaque, fd: std.posix.fd_t) ?std.posix.fd_t {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.dups += 1;
            return fd;
        }
        fn closeFd(ctx: *anyopaque, _: std.posix.fd_t) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.closes += 1;
        }
        fn target(self: *@This()) parquet_sink.Target {
            return .{
                .ctx = self,
                .write = write,
                .reset = reset,
                .copy_range = if (self.share_enabled) copyRange else null,
                .dup_fd = if (self.share_enabled) dupFd else null,
                .close_fd = if (self.share_enabled) closeFd else null,
            };
        }
    };

    // 1. Sharing ON: coalescing calls copyRange with the matching stamp and accounts kernel bytes.
    var t_on: CoalesceTarget = .{ .file_bytes = file_bytes, .expected_stamp = stamp, .share_enabled = true };
    defer t_on.out.deinit(a);
    {
        var ps = parquet_sink.ParquetSink.initTarget(out_schema, layout, t_on.target());
        defer ps.deinit();
        ps.options.cuts.rows = 10_000_000;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        for (frames) |fr| try s.write(s.ctx, .{ .frame = fr });
        try s.commit(s.ctx);
        var out_meta = try metadata_mod.open(a, t_on.out.items);
        defer out_meta.deinit(a);
        try t.expectEqual(@as(usize, 1), out_meta.row_groups.items.len);
        try t.expect(t_on.kernel_calls > 0);
        try t.expect(ps.byte_copy.kernel > 0);
        try t.expectEqual(t_on.dups, t_on.closes);
    }

    // 2. Sharing OFF: exact same output bytes.
    var t_off: CoalesceTarget = .{ .file_bytes = file_bytes, .expected_stamp = stamp, .share_enabled = false };
    defer t_off.out.deinit(a);
    {
        var ps = parquet_sink.ParquetSink.initTarget(out_schema, layout, t_off.target());
        defer ps.deinit();
        ps.options.cuts.rows = 10_000_000;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        for (frames) |fr| try s.write(s.ctx, .{ .frame = fr });
        try s.commit(s.ctx);
        try t.expectEqualSlices(u8, t_on.out.items, t_off.out.items);
    }

    // 3. Stamp mismatch during coalesced copyRange returns InputChanged and closes dup'd fds.
    var t_bad: CoalesceTarget = .{ .file_bytes = file_bytes, .expected_stamp = stamp, .share_enabled = true, .fail_stamp = true };
    defer t_bad.out.deinit(a);
    {
        var ps = parquet_sink.ParquetSink.initTarget(out_schema, layout, t_bad.target());
        defer ps.deinit();
        ps.options.cuts.rows = 10_000_000;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        for (frames) |fr| try s.write(s.ctx, .{ .frame = fr });
        try t.expectError(error.InputChanged, s.commit(s.ctx));
        s.abort(s.ctx);
        try t.expectEqual(t_bad.dups, t_bad.closes);
    }
}

test "copied: next row group lookahead skips needless retain and dup while preserving coalescing" {
    const t = std.testing;
    const a = t.allocator;
    const out_schema = [_]C.Field{.{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false }};

    const makeRg = struct {
        fn go(alloc: Allocator, schema_in: C.Schema, n_rows: usize, base: i64) ![]u8 {
            const vals = try alloc.alloc(i64, n_rows);
            defer alloc.free(vals);
            for (vals, 0..) |*v, i| v.* = base + @as(i64, @intCast(i));
            const ps = try parquet_sink.ParquetSink.init(alloc, schema_in, null);
            defer ps.deinit();
            const s = ps.sink();
            try s.begin.?(s.ctx, .{ .allocator = alloc, .bytes = 16 << 20 });
            try s.write(s.ctx, .{ .tile = .{ .len = n_rows, .columns = &.{.{ .data = .{ .int = vals } }} } });
            try s.commit(s.ctx);
            return try alloc.dupe(u8, ps.committed);
        }
    }.go;

    const Counter = struct {
        var retains: usize = 0;
        fn retain(f: C.Frame, alloc: Allocator) !C.Frame {
            retains += 1;
            return retainWithSpan(f, alloc);
        }
    };

    const Target = struct {
        out: std.ArrayList(u8) = .empty,
        dups: usize = 0,
        closes: usize = 0,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.out.appendSlice(t.allocator, bytes);
        }
        fn reset(ctx: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.out.clearRetainingCapacity();
        }
        fn copyRange(_: *anyopaque, _: std.posix.fd_t, _: u64, _: usize, _: ?frame.RawRowGroup.Stamp) !usize {
            return 0;
        }
        fn dupFd(ctx: *anyopaque, fd: std.posix.fd_t) ?std.posix.fd_t {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.dups += 1;
            return fd;
        }
        fn closeFd(ctx: *anyopaque, _: std.posix.fd_t) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.closes += 1;
        }
        fn sinkTarget(self: *@This()) parquet_sink.Target {
            return .{ .ctx = self, .write = write, .reset = reset, .copy_range = copyRange, .dup_fd = dupFd, .close_fd = closeFd };
        }
    };

    const runCase = struct {
        fn go(
            alloc: Allocator,
            schema_in: C.Schema,
            cut_rows: usize,
            cut_bytes: u64,
            frames: []C.Frame,
            descs: []frame.RawRowGroup,
            nexts: []const frame.RawRowGroup.Next,
        ) !struct { bytes: []u8, retains: usize, dups: usize } {
            for (descs, nexts) |*d, nx| d.next = nx;
            Counter.retains = 0;
            var tgt: Target = .{};
            errdefer tgt.out.deinit(alloc);
            var ps = parquet_sink.ParquetSink.initTarget(schema_in, null, tgt.sinkTarget());
            defer ps.deinit();
            ps.options.cuts.rows = cut_rows;
            ps.options.cuts.bytes = cut_bytes;
            const s = ps.sink();
            try s.begin.?(s.ctx, .{ .allocator = alloc, .bytes = 16 << 20 });
            for (frames) |fr| try s.write(s.ctx, .{ .frame = fr });
            try s.commit(s.ctx);
            try t.expectEqual(tgt.dups, tgt.closes);
            return .{ .bytes = try tgt.out.toOwnedSlice(alloc), .retains = Counter.retains, .dups = tgt.dups };
        }
    }.go;

    const fake_fd: std.posix.fd_t = if (@import("builtin").os.tag == .windows) @ptrFromInt(9) else 29;
    const stamp: frame.RawRowGroup.Stamp = .{ .dev = 1, .ino = 1, .size = 100, .mtime_sec = 1, .mtime_nsec = 0 };

    // 1. DuckDB-shaped row groups (10 + 10 > cut 12): 0 retains, 0 dups, byte-equal to .unknown.
    {
        const rg_bytes = try makeRg(a, &out_schema, 10, 0);
        defer a.free(rg_bytes);
        var meta = try metadata_mod.open(a, rg_bytes);
        defer meta.deinit(a);
        var setup = std.heap.ArenaAllocator.init(a);
        defer setup.deinit();
        const sa = setup.allocator();
        var descs: [2]frame.RawRowGroup = undefined;
        var frames: [2]C.Frame = undefined;
        for (0..2) |i| {
            const b = try buildChunksFrame(sa, rg_bytes, &meta, 0, null, fake_fd, 0, i, stamp);
            descs[i] = b.desc;
            frames[i] = b.frame;
            frames[i].metadata = &descs[i];
            frames[i].retain = Counter.retain;
        }
        const unknown = try runCase(a, &out_schema, 12, 1 << 20, &frames, &descs, &.{ .unknown, .unknown });
        defer a.free(unknown.bytes);
        try t.expectEqual(@as(usize, 2), unknown.retains);
        const known = try runCase(a, &out_schema, 12, 1 << 20, &frames, &descs, &.{
            .{ .known = .{ .rows = 10 } },
            .none,
        });
        defer a.free(known.bytes);
        try t.expectEqual(@as(usize, 0), known.retains);
        try t.expectEqual(@as(usize, 0), known.dups);
        try t.expectEqualSlices(u8, unknown.bytes, known.bytes);
    }

    // 2. Three 5-row groups under cut 12: pairs first two into [10, 5] with only 1 retain (closing frame borrowed).
    {
        const rg_bytes = try makeRg(a, &out_schema, 5, 100);
        defer a.free(rg_bytes);
        var meta = try metadata_mod.open(a, rg_bytes);
        defer meta.deinit(a);
        var setup = std.heap.ArenaAllocator.init(a);
        defer setup.deinit();
        const sa = setup.allocator();
        var descs: [3]frame.RawRowGroup = undefined;
        var frames: [3]C.Frame = undefined;
        for (0..3) |i| {
            const b = try buildChunksFrame(sa, rg_bytes, &meta, 0, null, fake_fd, 0, i, stamp);
            descs[i] = b.desc;
            frames[i] = b.frame;
            frames[i].metadata = &descs[i];
            frames[i].retain = Counter.retain;
        }
        const unknown = try runCase(a, &out_schema, 12, 1 << 20, &frames, &descs, &.{ .unknown, .unknown, .unknown });
        defer a.free(unknown.bytes);
        const known = try runCase(a, &out_schema, 12, 1 << 20, &frames, &descs, &.{
            .{ .known = .{ .rows = 5 } },
            .{ .known = .{ .rows = 5 } },
            .none,
        });
        defer a.free(known.bytes);
        try t.expectEqual(@as(usize, 1), known.retains);
        try t.expectEqualSlices(u8, unknown.bytes, known.bytes);
        var out_meta = try metadata_mod.open(a, known.bytes);
        defer out_meta.deinit(a);
        try t.expectEqual(@as(usize, 2), out_meta.row_groups.items.len);
        try t.expectEqual(@as(i64, 10), out_meta.row_groups.items[0].num_rows);
        try t.expectEqual(@as(i64, 5), out_meta.row_groups.items[1].num_rows);
    }

    // 3. Uncompressed byte lookahead (rows fit, bytes do not): 0 retains, 0 dups, byte-equal to .unknown.
    {
        const rg_bytes = try makeRg(a, &out_schema, 5, 200);
        defer a.free(rg_bytes);
        var meta = try metadata_mod.open(a, rg_bytes);
        defer meta.deinit(a);
        const uncomp: u64 = @intCast(meta.row_groups.items[0].columns.items[0].meta_data.?.total_uncompressed_size);
        try t.expect(uncomp > 0);
        var setup = std.heap.ArenaAllocator.init(a);
        defer setup.deinit();
        const sa = setup.allocator();
        var descs: [2]frame.RawRowGroup = undefined;
        var frames: [2]C.Frame = undefined;
        for (0..2) |i| {
            const b = try buildChunksFrame(sa, rg_bytes, &meta, 0, null, fake_fd, 0, i, stamp);
            descs[i] = b.desc;
            frames[i] = b.frame;
            frames[i].metadata = &descs[i];
            frames[i].retain = Counter.retain;
        }
        const cut_bytes = 2 * uncomp - 1;
        const unknown = try runCase(a, &out_schema, 100, cut_bytes, &frames, &descs, &.{ .unknown, .unknown });
        defer a.free(unknown.bytes);
        const known = try runCase(a, &out_schema, 100, cut_bytes, &frames, &descs, &.{
            .{ .known = .{ .rows = 5, .uncompressed_bytes = uncomp } },
            .none,
        });
        defer a.free(known.bytes);
        try t.expectEqual(@as(usize, 0), known.retains);
        try t.expectEqual(@as(usize, 0), known.dups);
        try t.expectEqualSlices(u8, unknown.bytes, known.bytes);
    }
}

test "copied: every path checks chunk pages once and rejects damaged pages before commit" {
    const t = std.testing;
    const a = t.allocator;
    const one_schema = [_]C.Field{.{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false }};
    const two_schema = [_]C.Field{
        .{ .name = "a", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "b", .meaning = .{ .int = .{} }, .nullable = false },
    };

    const makeFile = struct {
        fn go(alloc: Allocator, schema_in: C.Schema, codec: schema.CompressionCodec, n_rows: usize, base: i64) ![]u8 {
            const vals = try alloc.alloc(i64, n_rows);
            defer alloc.free(vals);
            for (vals, 0..) |*v, i| v.* = base + @as(i64, @intCast(i));
            const ps = try parquet_sink.ParquetSink.init(alloc, schema_in, null);
            defer ps.deinit();
            ps.options.codec = codec;
            const s = ps.sink();
            try s.begin.?(s.ctx, .{ .allocator = alloc, .bytes = 16 << 20 });
            try s.write(s.ctx, .{ .tile = .{ .len = n_rows, .columns = &.{.{ .data = .{ .int = vals } }} } });
            try s.commit(s.ctx);
            return try alloc.dupe(u8, ps.committed);
        }
    }.go;

    const Out = struct {
        out: std.ArrayList(u8) = .empty,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.out.appendSlice(t.allocator, bytes);
        }
        fn reset(ctx: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.out.clearRetainingCapacity();
        }
        fn target(self: *@This()) parquet_sink.Target {
            return .{ .ctx = self, .write = write, .reset = reset };
        }
    };

    const small_bytes = try makeFile(a, &one_schema, .SNAPPY, 16, 0);
    defer a.free(small_bytes);
    const large_bytes = try makeFile(a, &one_schema, .SNAPPY, 64, 100);
    defer a.free(large_bytes);
    const zstd_bytes = try makeFile(a, &one_schema, .ZSTD, 16, 500);
    defer a.free(zstd_bytes);

    var small_meta = try metadata_mod.open(a, small_bytes);
    defer small_meta.deinit(a);
    var large_meta = try metadata_mod.open(a, large_bytes);
    defer large_meta.deinit(a);
    var zstd_meta = try metadata_mod.open(a, zstd_bytes);
    defer zstd_meta.deinit(a);

    var setup = std.heap.ArenaAllocator.init(a);
    defer setup.deinit();
    const sa = setup.allocator();

    // 1. Direct single-RG copy (next = .none): validated once.
    {
        var b = try buildChunksFrame(sa, small_bytes, &small_meta, 0, null, null, 0, 0, null);
        b.desc.next = .none;
        b.frame.metadata = &b.desc;
        validate_chunk_calls.store(0, .monotonic);
        var tgt: Out = .{};
        defer tgt.out.deinit(a);
        var ps = parquet_sink.ParquetSink.initTarget(&one_schema, null, tgt.target());
        defer ps.deinit();
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try s.write(s.ctx, .{ .frame = b.frame });
        try s.commit(s.ctx);
        try t.expectEqual(@as(usize, 1), validate_chunk_calls.load(.monotonic));
        try t.expect(tgt.out.items.len > 0);
    }

    // 2. Flush-and-retry boundary (small RG 0 + large RG 1 forcing retry): 2 total validations, not 3.
    {
        var b0 = try buildChunksFrame(sa, small_bytes, &small_meta, 0, null, null, 0, 0, null);
        b0.desc.next = .unknown;
        b0.frame.metadata = &b0.desc;
        var b1 = try buildChunksFrame(sa, large_bytes, &large_meta, 0, null, null, 0, 1, null);
        b1.desc.next = .none;
        b1.frame.metadata = &b1.desc;
        validate_chunk_calls.store(0, .monotonic);
        var tgt: Out = .{};
        defer tgt.out.deinit(a);
        var ps = parquet_sink.ParquetSink.initTarget(&one_schema, null, tgt.target());
        defer ps.deinit();
        ps.options.cuts.rows = 32;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try s.write(s.ctx, .{ .frame = b0.frame });
        try s.write(s.ctx, .{ .frame = b1.frame });
        try s.commit(s.ctx);
        try t.expectEqual(@as(usize, 2), validate_chunk_calls.load(.monotonic));
    }

    // 3. Flush-and-retry with damaged RG 1: fails before flushing RG 0, leaving target untouched.
    {
        var b0 = try buildChunksFrame(sa, small_bytes, &small_meta, 0, null, null, 0, 0, null);
        b0.desc.next = .unknown;
        b0.frame.metadata = &b0.desc;
        const bad_buf = try a.dupe(u8, large_bytes);
        defer a.free(bad_buf);
        const bad_cm = large_meta.row_groups.items[0].columns.items[0].meta_data.?;
        const bad_rng = fastpath.chunkRange(&bad_cm, bad_buf.len).?;
        bad_buf[bad_rng.start] = 0xFF;
        var b1 = try buildChunksFrame(sa, bad_buf, &large_meta, 0, null, null, 0, 1, null);
        b1.desc.next = .none;
        b1.frame.metadata = &b1.desc;
        var tgt: Out = .{};
        defer tgt.out.deinit(a);
        var ps = parquet_sink.ParquetSink.initTarget(&one_schema, null, tgt.target());
        defer ps.deinit();
        ps.options.cuts.rows = 32;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try s.write(s.ctx, .{ .frame = b0.frame });
        try t.expectError(error.InvalidThriftType, s.write(s.ctx, .{ .frame = b1.frame }));
        s.abort(s.ctx);
        try t.expectEqual(@as(usize, 0), tgt.out.items.len);
    }

    // 4. Coalesced copy (two small RGs): 2 validations total, damaged second RG fails before commit.
    {
        var b0 = try buildChunksFrame(sa, small_bytes, &small_meta, 0, null, null, 0, 0, null);
        b0.desc.next = .unknown;
        b0.frame.metadata = &b0.desc;
        var b1 = try buildChunksFrame(sa, small_bytes, &small_meta, 0, null, null, 0, 1, null);
        b1.desc.next = .none;
        b1.frame.metadata = &b1.desc;
        validate_chunk_calls.store(0, .monotonic);
        var tgt: Out = .{};
        defer tgt.out.deinit(a);
        var ps = parquet_sink.ParquetSink.initTarget(&one_schema, null, tgt.target());
        defer ps.deinit();
        ps.options.cuts.rows = 100;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try s.write(s.ctx, .{ .frame = b0.frame });
        try s.write(s.ctx, .{ .frame = b1.frame });
        try s.commit(s.ctx);
        try t.expectEqual(@as(usize, 2), validate_chunk_calls.load(.monotonic));

        const bad_buf = try a.dupe(u8, small_bytes);
        defer a.free(bad_buf);
        const bad_cm = small_meta.row_groups.items[0].columns.items[0].meta_data.?;
        const bad_rng = fastpath.chunkRange(&bad_cm, bad_buf.len).?;
        bad_buf[bad_rng.start] = 0xFF;
        var bad = try buildChunksFrame(sa, bad_buf, &small_meta, 0, null, null, 0, 1, null);
        bad.desc.next = .none;
        bad.frame.metadata = &bad.desc;
        var bad_tgt: Out = .{};
        defer bad_tgt.out.deinit(a);
        var bad_ps = parquet_sink.ParquetSink.initTarget(&one_schema, null, bad_tgt.target());
        defer bad_ps.deinit();
        bad_ps.options.cuts.rows = 100;
        const bs = bad_ps.sink();
        try bs.begin.?(bs.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try bs.write(bs.ctx, .{ .frame = b0.frame });
        try t.expectError(error.InvalidThriftType, bs.write(bs.ctx, .{ .frame = bad.frame }));
        bs.abort(bs.ctx);
        try t.expectEqual(@as(usize, 0), bad_tgt.out.items.len);
    }

    // 5. Mixed-codec Recoded path (col 0 = SNAPPY -> ZSTD, col 1 = ZSTD -> ZSTD).
    var mixed_elems = [_]schema.SchemaElement{
        .{ .name = "schema", .type = null, .type_length = null, .repetition_type = null, .num_children = 2, .scale = null, .precision = null, .field_id = null },
        small_meta.schema.items[1],
        zstd_meta.schema.items[1],
    };
    mixed_elems[1].name = "a";
    mixed_elems[2].name = "b";
    var path_a = [_][]const u8{"a"};
    var path_b = [_][]const u8{"b"};
    var mixed_col0 = small_meta.row_groups.items[0].columns.items[0];
    mixed_col0.meta_data.?.path_in_schema = .fromOwnedSlice(&path_a);
    var mixed_col1 = zstd_meta.row_groups.items[0].columns.items[0];
    mixed_col1.meta_data.?.path_in_schema = .fromOwnedSlice(&path_b);
    mixed_col1.meta_data.?.leaf = .of(1);
    var mixed_cols = [_]schema.ColumnChunk{ mixed_col0, mixed_col1 };
    const mixed_meta: schema.FileMetaData = .{
        .version = 2,
        .schema = .fromOwnedSlice(&mixed_elems),
        .num_rows = 16,
        .created_by = "test",
        .row_groups = .empty,
    };
    const mixed_rg: schema.RowGroup = .{
        .columns = .fromOwnedSlice(&mixed_cols),
        .total_byte_size = mixed_col0.meta_data.?.total_uncompressed_size + mixed_col1.meta_data.?.total_uncompressed_size,
        .num_rows = 16,
    };
    const sn_rng = fastpath.chunkRange(&mixed_col0.meta_data.?, small_bytes.len).?;
    const zs_rng = fastpath.chunkRange(&mixed_col1.meta_data.?, zstd_bytes.len).?;
    const lay_leaves = [_]typed.Leaf{
        .{ .slot = 0, .element = 1, .path = &.{"a"}, .nullable = false },
        .{ .slot = 1, .element = 2, .path = &.{"b"}, .nullable = false },
    };
    const layout: parquet_sink.Layout = .{ .elements = &mixed_elems, .leaves = &lay_leaves };
    const tfile: typed.File = .{
        .out_schema = &two_schema,
        .elements = &mixed_elems,
        .leaves = &lay_leaves,
        .options = .{ .codec = .ZSTD },
    };

    const makeMixed = struct {
        fn go(meta_p: *const schema.FileMetaData, rg_p: *const schema.RowGroup, c0: []const u8, c1: []const u8, o0: u64, o1: u64, out_desc: *frame.RawRowGroup, out_chunks: *[2]frame.RawRowGroup.Chunk) C.Frame {
            out_chunks.* = .{
                .{ .leaf = 0, .origin = o0, .bytes = c0 },
                .{ .leaf = 1, .origin = o1, .bytes = c1 },
            };
            out_desc.* = .{ .meta = meta_p, .rg = rg_p, .byte_origin = 0, .chunks = out_chunks, .next = .none };
            return .{ .rows = 16, .format = frame.format, .metadata = out_desc, .bytes = &.{}, .retain = retainWithSpan };
        }
    }.go;

    // 5a. Healthy mixed-codec Recoded: col 1 validated once in Recoded.plan, not again in sink.
    {
        var desc: frame.RawRowGroup = undefined;
        var chunks: [2]frame.RawRowGroup.Chunk = undefined;
        const fr = makeMixed(&mixed_meta, &mixed_rg, small_bytes[sn_rng.start..][0..sn_rng.len], zstd_bytes[zs_rng.start..][0..zs_rng.len], @intCast(sn_rng.start), @intCast(zs_rng.start), &desc, &chunks);
        validate_chunk_calls.store(0, .monotonic);
        const rec = (try Recoded.plan(a, fr, tfile)).?;
        defer rec.deinit();
        try t.expectEqual(@as(usize, 1), validate_chunk_calls.load(.monotonic));
        for (0..rec.runs.len) |i| try rec.recode(i, a);
        try rec.own(&.{});

        var tgt: Out = .{};
        defer tgt.out.deinit(a);
        var ps = parquet_sink.ParquetSink.initTarget(&two_schema, layout, tgt.target());
        defer ps.deinit();
        ps.options.codec = .ZSTD;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try s.write(s.ctx, .{ .frame = rec.handedOut() });
        try s.commit(s.ctx);
        try t.expectEqual(@as(usize, 1), validate_chunk_calls.load(.monotonic));
        var out_meta = try metadata_mod.open(a, tgt.out.items);
        defer out_meta.deinit(a);
        try t.expectEqual(@as(i64, 16), out_meta.num_rows);
        try t.expectEqual(schema.CompressionCodec.ZSTD, out_meta.row_groups.items[0].columns.items[0].meta_data.?.codec);
        try t.expectEqual(schema.CompressionCodec.ZSTD, out_meta.row_groups.items[0].columns.items[1].meta_data.?.codec);
    }

    // 5b. Damaged header in recompressed col 0 or pass-through col 1: Recoded.plan returns null, sink rejects.
    for ([_]usize{ 0, 1 }) |bad_col| {
        const c0 = try a.dupe(u8, small_bytes[sn_rng.start..][0..sn_rng.len]);
        defer a.free(c0);
        const c1 = try a.dupe(u8, zstd_bytes[zs_rng.start..][0..zs_rng.len]);
        defer a.free(c1);
        if (bad_col == 0) c0[0] = 0xFF else c1[0] = 0xFF;
        var desc: frame.RawRowGroup = undefined;
        var chunks: [2]frame.RawRowGroup.Chunk = undefined;
        const fr = makeMixed(&mixed_meta, &mixed_rg, c0, c1, @intCast(sn_rng.start), @intCast(zs_rng.start), &desc, &chunks);
        try t.expectEqual(@as(?*Recoded, null), try Recoded.plan(a, fr, tfile));
        var tgt: Out = .{};
        defer tgt.out.deinit(a);
        var ps = parquet_sink.ParquetSink.initTarget(&two_schema, layout, tgt.target());
        defer ps.deinit();
        ps.options.codec = .ZSTD;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try t.expectError(error.InvalidThriftType, s.write(s.ctx, .{ .frame = fr }));
        s.abort(s.ctx);
        try t.expectEqual(@as(usize, 0), tgt.out.items.len);
    }

    // 5c. Corrupt Snappy payload in col 0 (valid header, corrupt body -> giveUp): sink validates and rejects.
    {
        const c0 = try a.dupe(u8, small_bytes[sn_rng.start..][0..sn_rng.len]);
        defer a.free(c0);
        var hdr_reader = thrift.Reader.init(c0);
        const ph = try schema.PageHeader.read(&hdr_reader);
        try t.expect(ph.compressed_page_size > 0);
        @memset(c0[hdr_reader.pos..][0..@intCast(ph.compressed_page_size)], 0xFF);
        var desc: frame.RawRowGroup = undefined;
        var chunks: [2]frame.RawRowGroup.Chunk = undefined;
        const fr = makeMixed(&mixed_meta, &mixed_rg, c0, zstd_bytes[zs_rng.start..][0..zs_rng.len], @intCast(sn_rng.start), @intCast(zs_rng.start), &desc, &chunks);
        const rec = (try Recoded.plan(a, fr, tfile)).?;
        defer rec.deinit();
        try t.expectError(error.DecompressionFailed, rec.recode(0, a));
        try rec.giveUp();
        validate_chunk_calls.store(0, .monotonic);
        var tgt: Out = .{};
        defer tgt.out.deinit(a);
        var ps = parquet_sink.ParquetSink.initTarget(&two_schema, layout, tgt.target());
        defer ps.deinit();
        ps.options.codec = .ZSTD;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try t.expectError(error.DecompressionFailed, s.write(s.ctx, .{ .frame = rec.handedOut() }));
        s.abort(s.ctx);
        try t.expectEqual(@as(usize, 2), validate_chunk_calls.load(.monotonic));
        // Header magic was written before recompress failed; no row group or footer was committed and retry resets it.
        try t.expectEqualStrings("PAR1", tgt.out.items);
        try t.expect(ps.needs_reset);
        try t.expectEqual(@as(usize, 0), ps.committed.len);
    }

    // 5d. Explicit giveUp with damaged pass-through col 1 bytes: runs.len == 0 forces validateChunkPages to reject.
    {
        var desc: frame.RawRowGroup = undefined;
        var chunks: [2]frame.RawRowGroup.Chunk = undefined;
        const fr = makeMixed(&mixed_meta, &mixed_rg, small_bytes[sn_rng.start..][0..sn_rng.len], zstd_bytes[zs_rng.start..][0..zs_rng.len], @intCast(sn_rng.start), @intCast(zs_rng.start), &desc, &chunks);
        const rec = (try Recoded.plan(a, fr, tfile)).?;
        defer rec.deinit();
        try rec.giveUp();
        const kept_raw: *frame.RawRowGroup = @ptrCast(@alignCast(@constCast(rec.whole.metadata.?)));
        const kept_chunks: []frame.RawRowGroup.Chunk = @constCast(kept_raw.chunks);
        const bad_c1: []u8 = @constCast(kept_chunks[1].bytes);
        bad_c1[0] = 0xFF;
        validate_chunk_calls.store(0, .monotonic);
        var tgt: Out = .{};
        defer tgt.out.deinit(a);
        var ps = parquet_sink.ParquetSink.initTarget(&two_schema, layout, tgt.target());
        defer ps.deinit();
        ps.options.codec = .ZSTD;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = a, .bytes = 16 << 20 });
        try t.expectError(error.InvalidThriftType, s.write(s.ctx, .{ .frame = rec.handedOut() }));
        s.abort(s.ctx);
        try t.expectEqual(@as(usize, 2), validate_chunk_calls.load(.monotonic));
        try t.expectEqual(@as(usize, 0), tgt.out.items.len);
    }
}

test "copied: coalesced row groups reuse plan_arena and write_arena without repeating large allocations" {
    const t = std.testing;
    const a = t.allocator;
    const ledger = @import("../../core/ledger.zig");
    const rle = @import("../../core/parquet/encoding/hybrid_rle.zig");
    const out_schema = [_]C.Field{
        .{ .name = "a", .meaning = .text, .nullable = false },
        .{ .name = "b", .meaning = .text, .nullable = false },
    };

    const CountingAllocator = struct {
        child: Allocator,
        large_allocs: usize = 0,
        fn allocator(self: *@This()) Allocator {
            return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
        }
        fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (len >= (1 << 20)) self.large_allocs += 1;
            return self.child.rawAlloc(len, alignment, ret);
        }
        fn resize(ctx: *anyopaque, mem: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return self.child.rawResize(mem, alignment, new_len, ret);
        }
        fn remap(ctx: *anyopaque, mem: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return self.child.rawRemap(mem, alignment, new_len, ret);
        }
        fn free(ctx: *anyopaque, mem: []u8, alignment: std.mem.Alignment, ret: usize) void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.child.rawFree(mem, alignment, ret);
        }
    };

    const dict_entries: usize = 256;
    const val_len: usize = 4096;
    const n_rows: usize = 64;
    const makeDictFrame = struct {
        fn go(
            alloc: Allocator,
            schema_fields: C.Schema,
            tag: u8,
            file_id: usize,
        ) !struct { bytes: []u8, meta: schema.FileMetaData, desc: frame.RawRowGroup, fr: C.Frame } {
            var buf: std.ArrayList(u8) = .empty;
            // Prefix with magic so dictionary_page_offset >= 4; schema.zig normalizes offsets < 4 to null.
            try buf.appendSlice(alloc, "PAR1");
            var meta: schema.FileMetaData = .{
                .version = 2,
                .schema = .empty,
                .row_groups = .empty,
                .num_rows = n_rows,
                .created_by = schema.ZPQ_CREATED_BY,
            };
            try meta.schema.append(alloc, .{
                .type = null,
                .type_length = null,
                .repetition_type = null,
                .name = "schema",
                .num_children = @intCast(schema_fields.len),
                .scale = null,
                .precision = null,
                .field_id = null,
            });
            var rg: schema.RowGroup = .{ .columns = .empty, .num_rows = n_rows, .total_byte_size = 0 };
            var lw = thrift.Writer.init(alloc);
            try (schema.LogicalType{ .STRING = .{} }).write(&lw);
            for (schema_fields, 0..) |fld, ci| {
                try meta.schema.append(alloc, .{
                    .type = .BYTE_ARRAY,
                    .type_length = null,
                    .repetition_type = .REQUIRED,
                    .name = fld.name,
                    .num_children = null,
                    .converted_type = .UTF8,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                    .logical_type = .{ .STRING = .{} },
                    .logical_type_raw = lw.bytes(),
                });
                const dict_off = buf.items.len;
                var dict_plain: std.ArrayList(u8) = .empty;
                for (0..dict_entries) |di| {
                    var lb: [4]u8 = undefined;
                    std.mem.writeInt(u32, &lb, val_len, .little);
                    try dict_plain.appendSlice(alloc, &lb);
                    const start = dict_plain.items.len;
                    try dict_plain.appendNTimes(alloc, @truncate(tag +% @as(u8, @truncate(ci))), val_len);
                    dict_plain.items[start] = @truncate(di);
                    dict_plain.items[start + 1] = @truncate(di >> 8);
                }
                var dw = thrift.Writer.init(alloc);
                try (schema.PageHeader{
                    .type = .DICTIONARY_PAGE,
                    .uncompressed_page_size = @intCast(dict_plain.items.len),
                    .compressed_page_size = @intCast(dict_plain.items.len),
                    .crc = null,
                    .data_page_header = null,
                    .data_page_header_v2 = null,
                    .dictionary_page_header = .{ .num_values = dict_entries, .encoding = .PLAIN, .is_sorted = false },
                }).write(&dw);
                try buf.appendSlice(alloc, dw.bytes());
                try buf.appendSlice(alloc, dict_plain.items);
                const data_off = buf.items.len;
                var uncompressed: usize = dw.bytes().len + dict_plain.items.len;
                // 8 data pages of 8 rows each using RLE_DICTIONARY so remapping and per-page scratch reset run.
                for (0..8) |pi| {
                    var ids: [8]u32 = undefined;
                    for (&ids, 0..) |*id, k| id.* = @intCast((pi * 8 + k) % dict_entries);
                    const width: u8 = 8;
                    const encoded = try rle.encode(alloc, &ids, width);
                    var pbody: std.ArrayList(u8) = .empty;
                    try pbody.append(alloc, width);
                    try pbody.appendSlice(alloc, encoded);
                    var pw = thrift.Writer.init(alloc);
                    try (schema.PageHeader{
                        .type = .DATA_PAGE,
                        .uncompressed_page_size = @intCast(pbody.items.len),
                        .compressed_page_size = @intCast(pbody.items.len),
                        .crc = null,
                        .data_page_header = .{
                            .num_values = ids.len,
                            .encoding = .RLE_DICTIONARY,
                            .definition_level_encoding = .RLE,
                            .repetition_level_encoding = .RLE,
                        },
                        .data_page_header_v2 = null,
                        .dictionary_page_header = null,
                    }).write(&pw);
                    try buf.appendSlice(alloc, pw.bytes());
                    try buf.appendSlice(alloc, pbody.items);
                    uncompressed += pw.bytes().len + pbody.items.len;
                }
                var path: schema.StringList = .empty;
                try path.append(alloc, fld.name);
                var encs: schema.EncodingList = .empty;
                try encs.appendSlice(alloc, &.{ .PLAIN, .RLE, .RLE_DICTIONARY });
                try rg.columns.append(alloc, .{
                    .file_path = null,
                    .file_offset = @intCast(data_off),
                    .meta_data = .{
                        .type = .BYTE_ARRAY,
                        .codec = .UNCOMPRESSED,
                        .num_values = n_rows,
                        .encodings = encs,
                        .path_in_schema = path,
                        .leaf = .of(ci),
                        .data_page_offset = @intCast(data_off),
                        .dictionary_page_offset = @intCast(dict_off),
                        .index_page_offset = null,
                        .total_compressed_size = @intCast(buf.items.len - dict_off),
                        .total_uncompressed_size = @intCast(uncompressed),
                    },
                });
                rg.total_byte_size += @intCast(uncompressed);
            }
            try meta.row_groups.append(alloc, rg);
            const built = try buildChunksFrame(alloc, buf.items, &meta, 0, null, null, 0, file_id, null);
            return .{ .bytes = buf.items, .meta = meta, .desc = built.desc, .fr = built.frame };
        }
    }.go;

    var setup = std.heap.ArenaAllocator.init(a);
    defer setup.deinit();
    const sa = setup.allocator();
    var src_a = try makeDictFrame(sa, &out_schema, 0x10, 0);
    var src_b = try makeDictFrame(sa, &out_schema, 0x80, 1);
    src_a.desc.meta = &src_a.meta;
    src_b.desc.meta = &src_b.meta;
    src_a.fr.metadata = &src_a.desc;
    src_b.fr.metadata = &src_b.desc;

    const Out = struct {
        bytes: std.ArrayList(u8) = .empty,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.bytes.appendSlice(t.allocator, bytes);
        }
    };

    // 1. Ample budget (256 MiB): plan_arena (> 4 MiB) and write_arena stay warm across RGs 1..3.
    {
        var target: Out = .{};
        defer target.bytes.deinit(a);
        var budget: ledger.SharedBudget = .{ .limit = 256 << 20 };
        var charged: ledger.Charged = .{ .child = a, .budget = &budget, .maps_large = true };
        var count: CountingAllocator = .{ .child = charged.allocator() };
        var ps = parquet_sink.ParquetSink.initTarget(&out_schema, null, .{ .ctx = &target, .write = Out.write });
        defer ps.deinit();
        ps.options.cuts.rows = n_rows * 2;
        ps.options.cuts.bytes = 64 << 20;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = count.allocator(), .bytes = budget.limit });

        var warm_large_allocs: usize = 0;
        var warm_plan_cap: usize = 0;
        var warm_write_cap: usize = 0;
        for (0..4) |rg_i| {
            try s.write(s.ctx, .{ .frame = src_a.fr });
            try s.write(s.ctx, .{ .frame = src_b.fr });
            const cg = &ps.copied_group.?;
            if (rg_i == 0) {
                warm_large_allocs = count.large_allocs;
                warm_plan_cap = cg.plan_arena.queryCapacity();
                warm_write_cap = cg.write_arena.queryCapacity();
                try t.expect(warm_plan_cap > (4 << 20));
                try t.expect(warm_write_cap > 0 and warm_write_cap < (4 << 20));
            } else {
                try t.expectEqual(warm_large_allocs, count.large_allocs);
                try t.expectEqual(warm_plan_cap, cg.plan_arena.queryCapacity());
                try t.expectEqual(warm_write_cap, cg.write_arena.queryCapacity());
            }
        }
        try s.commit(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));

        var dm = try metadata_mod.open(a, target.bytes.items);
        defer dm.deinit(a);
        try t.expectEqual(@as(usize, 4), dm.row_groups.items.len);
        try t.expectEqual(@as(i64, @intCast(n_rows * 8)), dm.num_rows);
        for (dm.row_groups.items) |rg| {
            try t.expectEqual(@as(i64, @intCast(n_rows * 2)), rg.num_rows);
            for (rg.columns.items, 0..) |col, ci| {
                const cm = col.meta_data.?;
                const rng = fastpath.chunkRange(&cm, target.bytes.items.len).?;
                var cr = column_mod.ColumnChunkReader([]const u8).init(
                    target.bytes.items[rng.start..][0..rng.len],
                    cm.codec,
                    .{ .max_def = 0, .max_rep = 0 },
                    sa,
                );
                const got = try cr.readAll(n_rows * 2);
                try t.expectEqual(n_rows * 2, got.values.len);
                for (0..n_rows) |ri| {
                    try t.expectEqual(@as(usize, val_len), got.values[ri].len);
                    try t.expectEqual(@as(u8, @truncate(ri % dict_entries)), got.values[ri][0]);
                    try t.expectEqual(@as(u8, @truncate(0x10 +% @as(u8, @truncate(ci)))), got.values[ri][2]);
                    try t.expectEqual(@as(u8, @truncate(ri % dict_entries)), got.values[n_rows + ri][0]);
                    try t.expectEqual(@as(u8, @truncate(0x80 +% @as(u8, @truncate(ci)))), got.values[n_rows + ri][2]);
                }
            }
        }
    }

    // 2. Tight budget (40 MiB): retained capacities stay capped by planRetainLimit (5 MiB) and
    // scratchRetainLimit (2.5 MiB).
    {
        var target: Out = .{};
        defer target.bytes.deinit(a);
        var budget: ledger.SharedBudget = .{ .limit = 40 << 20 };
        var charged: ledger.Charged = .{ .child = a, .budget = &budget, .maps_large = true };
        var ps = parquet_sink.ParquetSink.initTarget(&out_schema, null, .{ .ctx = &target, .write = Out.write });
        defer ps.deinit();
        ps.options.cuts.rows = n_rows * 2;
        ps.options.cuts.bytes = 64 << 20;
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        for (0..2) |_| {
            try s.write(s.ctx, .{ .frame = src_a.fr });
            try s.write(s.ctx, .{ .frame = src_b.fr });
            const cg = &ps.copied_group.?;
            try t.expect(cg.plan_arena.queryCapacity() <= budget.limit / 8);
            try t.expect(cg.write_arena.queryCapacity() <= budget.limit / 16);
        }
        try s.commit(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    }
}

test "copied: two small dictionary-coded row groups coalesce with merged statistics and exact readback" {
    const t = std.testing;
    const a = t.allocator;
    const out_schema = [_]C.Field{
        .{ .name = "k", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "s", .meaning = .text, .nullable = false },
    };
    const n_rows: usize = 64;
    var k0: [n_rows]i64 = undefined;
    var k1: [n_rows]i64 = undefined;
    var s0: [n_rows][]const u8 = undefined;
    var s1: [n_rows][]const u8 = undefined;
    const k0_vals = [_]i64{ 20, 10 };
    const k1_vals = [_]i64{ 30, 10, 20 };
    const s0_vals = [_][]const u8{ "pear", "apple" };
    const s1_vals = [_][]const u8{ "plum", "apple", "pear" };
    for (0..n_rows) |i| {
        k0[i] = k0_vals[i % k0_vals.len];
        k1[i] = k1_vals[i % k1_vals.len];
        s0[i] = s0_vals[i % s0_vals.len];
        s1[i] = s1_vals[i % s1_vals.len];
    }

    const writeGroup = struct {
        fn go(alloc: Allocator, fields: C.Schema, ks: []const i64, ss: []const []const u8) ![]u8 {
            const ps = try parquet_sink.ParquetSink.init(alloc, fields, null);
            defer ps.deinit();
            ps.options.codec = .SNAPPY;
            const s = ps.sink();
            try s.begin.?(s.ctx, .{ .allocator = alloc, .bytes = 16 << 20 });
            try s.write(s.ctx, .{ .tile = .{
                .columns = &.{ .{ .data = .{ .int = ks } }, .{ .data = .{ .bytes = ss } } },
                .len = ks.len,
            } });
            try s.commit(s.ctx);
            return try alloc.dupe(u8, ps.committed);
        }
    }.go;

    const b0 = try writeGroup(a, &out_schema, &k0, &s0);
    defer a.free(b0);
    const b1 = try writeGroup(a, &out_schema, &k1, &s1);
    defer a.free(b1);

    var m0 = try metadata_mod.open(a, b0);
    defer m0.deinit(a);
    var m1 = try metadata_mod.open(a, b1);
    defer m1.deinit(a);
    for ([_]*const schema.FileMetaData{ &m0, &m1 }) |m| {
        for (m.row_groups.items[0].columns.items) |col| {
            const cm = col.meta_data.?;
            try t.expect(cm.dictionary_page_offset != null);
            try t.expectEqual(schema.CompressionCodec.SNAPPY, cm.codec);
            try t.expect(cm.statistics != null and cm.statistics.?.min_value != null);
            try t.expect(col.column_index_offset != null);
        }
    }

    var setup = std.heap.ArenaAllocator.init(a);
    defer setup.deinit();
    const sa = setup.allocator();
    var f0 = try buildChunksFrame(sa, b0, &m0, 0, null, null, 0, 0, null);
    var f1 = try buildChunksFrame(sa, b1, &m1, 0, null, null, 0, 1, null);
    f0.frame.metadata = &f0.desc;
    f1.frame.metadata = &f1.desc;

    const ps = try parquet_sink.ParquetSink.init(a, &out_schema, null);
    defer ps.deinit();
    const sink = ps.sink();
    try sink.begin.?(sink.ctx, .{ .allocator = a, .bytes = 16 << 20 });
    try sink.write(sink.ctx, .{ .frame = f0.frame });
    try sink.write(sink.ctx, .{ .frame = f1.frame });
    try sink.commit(sink.ctx);

    var dm = try metadata_mod.open(a, ps.committed);
    defer dm.deinit(a);
    try t.expectEqual(@as(usize, 1), dm.row_groups.items.len);
    try t.expectEqual(@as(i64, @intCast(n_rows * 2)), dm.num_rows);

    const k_col = dm.row_groups.items[0].columns.items[0];
    const s_col = dm.row_groups.items[0].columns.items[1];
    const k_cm = k_col.meta_data.?;
    const s_cm = s_col.meta_data.?;
    try t.expectEqual(@as(i64, 10), std.mem.readInt(i64, k_cm.statistics.?.min_value.?[0..8], .little));
    try t.expectEqual(@as(i64, 30), std.mem.readInt(i64, k_cm.statistics.?.max_value.?[0..8], .little));
    try t.expectEqualStrings("apple", s_cm.statistics.?.min_value.?);
    try t.expectEqualStrings("plum", s_cm.statistics.?.max_value.?);

    const ci_raw = fastpath.sliceInBounds(ps.committed, s_col.column_index_offset.?, s_col.column_index_length.?).?;
    var cir = thrift.Reader.init(ci_raw);
    const ci = try schema.ColumnIndex.read(sa, &cir);
    try t.expectEqual(@as(usize, 2), ci.min_values.items.len);
    try t.expectEqualStrings("apple", ci.min_values.items[0]);
    try t.expectEqualStrings("pear", ci.max_values.items[0]);
    try t.expectEqualStrings("apple", ci.min_values.items[1]);
    try t.expectEqualStrings("plum", ci.max_values.items[1]);

    const k_rng = fastpath.chunkRange(&k_cm, ps.committed.len).?;
    var kr = column_mod.ColumnChunkReader(i64).init(
        ps.committed[k_rng.start..][0..k_rng.len],
        k_cm.codec,
        .{ .max_def = 0, .max_rep = 0 },
        sa,
    );
    const got_k = try kr.readAll(n_rows * 2);
    try t.expectEqualSlices(i64, &k0, got_k.values[0..n_rows]);
    try t.expectEqualSlices(i64, &k1, got_k.values[n_rows..]);

    const s_rng = fastpath.chunkRange(&s_cm, ps.committed.len).?;
    var sr = column_mod.ColumnChunkReader([]const u8).init(
        ps.committed[s_rng.start..][0..s_rng.len],
        s_cm.codec,
        .{ .max_def = 0, .max_rep = 0 },
        sa,
    );
    const got_s = try sr.readAll(n_rows * 2);
    for (0..n_rows) |i| {
        try t.expectEqualStrings(s0[i], got_s.values[i]);
        try t.expectEqualStrings(s1[i], got_s.values[n_rows + i]);
    }
}
