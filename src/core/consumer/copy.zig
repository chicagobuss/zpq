const decodeFlbaColumn = @import("column.zig").decodeFlbaColumn;
const decodeColumnT = @import("column.zig").decodeColumnT;
const originSlice = @import("column.zig").originSlice;
const invariant = @import("../invariant.zig");
const fastpath = @import("../writer/fastpath.zig");
const std = @import("std");
const schema = @import("../schema.zig");
const streaming = @import("../writer/streaming.zig");
const encoder = @import("../writer/encoder.zig");
const page_index = @import("../writer/page_index.zig");
const thrift = @import("../thrift.zig");
const column_mod = @import("../parquet/column.zig");
const page_mod = @import("../parquet/page.zig");
const compression = @import("../parquet/compression.zig");
const metadata = @import("../parquet/metadata.zig");
const header_writer = @import("../writer/page_header.zig");
const recompress_mod = @import("../writer/recompress.zig");
const WriterStatsPolicy = @import("../parquet/writer_statistics.zig").Policy;
const filter_eval = @import("../filter/eval.zig");
const profile = @import("../../profile.zig");
const nowMonoNs = @import("../../clock.zig").monoNs;
const types = @import("types.zig");
const RGSrc = types.RGSrc;
const Timings = types.Timings;
const RGOut = types.RGOut;
const SliceReader = @import("slice_reader.zig").SliceReader;
const flbaWidth = @import("column.zig").flbaWidth;
const core_memory = @import("../memory.zig");

/// Explicit Bloom requests use the established builder before a source gate is released. The coalescer can union
/// compatible filters or rebuild a complete dictionary's filter without decoding value pages again.
pub fn prepareCoalesceSource(
    a: std.mem.Allocator,
    scratch: std.mem.Allocator,
    source: fastpath.coalesce.Source,
    fpp: []const ?f64,
    strip_carried_claims: bool,
) !fastpath.coalesce.Source {
    if (fpp.len == 0 and !strip_carried_claims) return source;
    var result = source;
    const rg = try a.create(schema.RowGroup);
    rg.* = source.rg.*;
    rg.columns = .empty;
    for (source.rg.columns.items, 0..) |*chunk, ci| {
        var copied = if (strip_carried_claims)
            fastpath.shiftChunk(chunk, 0)
        else
            try fastpath.rebaseChunk(a, source.bytes, chunk, 0);
        if (!strip_carried_claims) {
            try requestedFilter(a, &copied, source.rg, ci, .{ .bytes = source.bytes, .byte_origin = 0 }, .{ .fpp = fpp, .meta = source.meta, .scratch = scratch, .dictionary_bloom = false }, ci);
        }
        try rg.columns.append(a, copied);
    }
    result.rg = rg;
    return result;
}

/// Byte-copy one row group into `sink` and return a clone of it whose
/// chunk offsets (and carried page indexes) point at the new stream
/// position.
///
/// `kept_set = null`: no projection. The group's bounding span, from its
/// first chunk start to its last chunk end, is copied from `src` in one
/// write and every chunk shifts by the same delta.
///
/// `kept_set != null`: per-column copy. Only chunks where
/// `kept_set[ci] == true` are written. A `recompress` that changes any
/// chunk's codec, or stripping affected page-header statistics, takes this path too, with every column kept.
pub fn copyRG(
    out_arena: std.mem.Allocator,
    rg: *const schema.RowGroup,
    /// Must hold the file from offset 0: page indexes are found by their file offsets.
    src: RGSrc,
    kept_set: ?[]const bool,
    sink: streaming.Sink,
    out_offset: *u64,
    timings: *Timings,
    // See encodeAggregator: false when writing to a relative-offset buffer that
    // is later placed at a nonzero file offset (the carried OffsetIndex's
    // PageLocation.offset would stay buffer-relative). Direct-to-file: true.
    emit_page_index: bool,
    /// A requested output codec. Chunks already in it are copied verbatim;
    /// the rest have their pages recompressed. Null keeps every chunk's codec.
    recompress: ?Recompress,
    bloom_write: BloomWrite,
) !RGOut {
    invariant.assert(src.byte_origin == 0);
    // Changed codecs, untrusted page-header statistics, or --scan-all can change chunk sizes/headers.
    var all_kept: ?[]bool = null;
    if (kept_set == null) {
        if (bloom_write.strip_carried_claims) {
            all_kept = try out_arena.alloc(bool, rg.columns.items.len);
            @memset(all_kept.?, true);
        } else for (rg.columns.items) |*chunk| {
            const m = chunk.meta_data orelse return error.InvalidColumnOffsets;
            const changes_codec = if (recompress) |rc| m.codec != rc.codec else false;
            if (!changes_codec and fastpath.writerPolicy(chunk, bloom_write.meta) == .trust) continue;
            all_kept = try out_arena.alloc(bool, rg.columns.items.len);
            @memset(all_kept.?, true);
            break;
        }
    }
    const kept_eff: ?[]const bool = kept_set orelse all_kept;
    const emit_idx = emit_page_index and !bloom_write.strip_carried_claims;

    var out: streaming.SinkOut = .{ .sink = sink, .offset = @intCast(out_offset.*) };
    defer out_offset.* = out.offset;

    if (kept_eff) |kept| {
        var new_cols: std.ArrayList(schema.ColumnChunk) = .empty;
        try new_cols.ensureTotalCapacity(out_arena, rg.columns.items.len);
        var rg_total: i64 = 0;

        for (kept, 0..) |b, ci| {
            if (!b) continue;
            if (ci >= rg.columns.items.len) return error.BadColumnIndex;
            var safe = fastpath.writerSafeChunk(out_arena, src.bytes, &rg.columns.items[ci], bloom_write.meta);
            if (bloom_write.strip_carried_claims) {
                if (safe.meta_data) |*sm| {
                    sm.writer_stats = .absent;
                    sm.statistics = null;
                }
                safe.column_index_offset = null;
                safe.column_index_length = null;
                safe.column_index_out = &.{};
                safe.offset_index_offset = null;
                safe.offset_index_length = null;
                safe.offset_index_out = &.{};
                safe.bloom_out = &.{};
            }
            const src_chunk = &safe;
            const m = src_chunk.meta_data orelse return error.InvalidColumnOffsets;
            const range = fastpath.chunkRange(&m, std.math.maxInt(usize)) orelse return error.InvalidColumnOffsets;
            const slice = try sourceBytes(src, range);

            if (recompress) |rc| if (m.codec != rc.codec) {
                var written = try copyChunkRecompressed(
                    rc,
                    src,
                    src_chunk.*,
                    slice,
                    range.start,
                    &out,
                    timings,
                    emit_idx,
                    if (rc.done) |d| d[ci] else null,
                    out_arena,
                );
                if (bloom_write.strip_carried_claims) written.bloom_out = &.{};
                try requestedFilter(out_arena, &written, rg, ci, src, bloom_write, new_cols.items.len);
                try new_cols.append(out_arena, written);
                rg_total += written.meta_data.?.total_uncompressed_size;
                continue;
            };
            if (m.writer_stats != .trust) {
                var timed: TimedCopyOut = .{ .out = &out, .timings = timings };
                var copied = try fastpath.copyPolicyChunk(out_arena, &timed, src.bytes, src_chunk, emit_idx);
                if (bloom_write.strip_carried_claims) copied.bloom_out = &.{};
                try requestedFilter(out_arena, &copied, rg, ci, src, bloom_write, new_cols.items.len);
                try new_cols.append(out_arena, copied);
                rg_total += copied.meta_data.?.total_uncompressed_size;
                continue;
            }
            const at = try timedRun(&out, src, range.start, slice, timings);
            const delta = offsetDelta(at, range.start);
            // Carry the page index forward, written right after this chunk's data.
            var copied = try carryChunk(out_arena, src, src_chunk, delta, emit_idx);
            try requestedFilter(out_arena, &copied, rg, ci, src, bloom_write, new_cols.items.len);
            try new_cols.append(out_arena, copied);
            rg_total += m.total_uncompressed_size;
        }

        return .{
            .surviving_rows = rg.num_rows,
            .rg = .{
                .columns = new_cols,
                .total_byte_size = rg_total,
                .num_rows = rg.num_rows,
            },
        };
    }

    // No projection: copy this RG's bounding box [min_col_start,
    // max_col_end), then shift every chunk's offset by a single delta.
    //
    // We compute the bounding box internally rather than trusting
    // the caller because the contract is easy to get wrong — passing
    // the whole-file bytes here would cause us to write every RG's
    // worth of bytes once per RG (an N-row-group file produces N×
    // output bloat). Production callers pass the whole-file bytes;
    // this branch makes that safe.
    for (rg.columns.items) |chunk| if (chunk.meta_data == null) return error.InvalidColumnOffsets;
    const range = try fastpath.rowGroupByteRange(rg, std.math.maxInt(usize)) orelse return error.InvalidColumnOffsets;
    const rg_slice = try sourceBytes(src, range);

    const delta = offsetDelta(try timedRun(&out, src, range.start, rg_slice, timings), range.start);

    var cols: std.ArrayList(schema.ColumnChunk) = .empty;
    try cols.ensureTotalCapacity(out_arena, rg.columns.items.len);
    // Whole-RG copy: one delta for the group. Index bytes for each
    // chunk are appended after the RG data block, in column order.
    for (rg.columns.items, 0..) |*chunk, ci| {
        const safe = fastpath.writerSafeChunk(out_arena, src.bytes, chunk, bloom_write.meta);
        var copied = try carryChunk(out_arena, src, &safe, delta, emit_page_index);
        try requestedFilter(out_arena, &copied, rg, ci, src, bloom_write, cols.items.len);
        try cols.append(out_arena, copied);
    }

    return .{
        .surviving_rows = rg.num_rows,
        .rg = .{
            .columns = cols,
            .total_byte_size = fastpath.uncompressedBytes(cols.items),
            .num_rows = rg.num_rows,
        },
    };
}

/// Give a copied chunk the Bloom filter the write asks of column `ci`, when it carries none from its source: decode
/// the source chunk and build one from its values. A filter it carries is copied onto `out_arena` too: the filters
/// are written after the last row group, and a windowed input has released this one's bytes by then. With
/// `bloom_write.jobs`, the filter is built off the copy thread instead (`FilterJobs`), for the chunk at `col` of its
/// output row group.
fn requestedFilter(
    out_arena: std.mem.Allocator,
    copied: *schema.ColumnChunk,
    rg: *const schema.RowGroup,
    ci: usize,
    src: RGSrc,
    bloom_write: BloomWrite,
    col: usize,
) !void {
    if (copied.bloom_out.len > 0) {
        copied.bloom_out = try out_arena.dupe(u8, copied.bloom_out);
        return;
    }
    if (bloom_write.at(ci) == null) return;
    if (bloom_write.meta == null) return;
    if (bloom_write.jobs) |jobs| return jobs.spawn(rg, ci, src, bloom_write, col);
    var scratch = std.heap.ArenaAllocator.init(bloom_write.scratch orelse return);
    defer scratch.deinit();
    const filter = try buildFilter(scratch.allocator(), rg, ci, src, bloom_write) orelse return;
    copied.bloom_out = try out_arena.dupe(u8, filter);
}

/// Decode only for an explicit `--bloom-filter`; copying never adds an unsolicited filter.
fn buildFilter(
    a: std.mem.Allocator,
    rg: *const schema.RowGroup,
    ci: usize,
    src: RGSrc,
    bloom_write: BloomWrite,
) !?[]u8 {
    const fpp = bloom_write.at(ci) orelse return null;
    const meta = bloom_write.meta orelse return null;
    const chunk = &rg.columns.items[ci];
    const cm = chunk.meta_data orelse return null;
    const range = fastpath.chunkRange(&cm, std.math.maxInt(usize)) orelse return error.InvalidColumnOffsets;
    const bytes = try sourceBytes(src, range);
    const levels = meta.storedLevels(cm.path_in_schema.items);
    // A decode error names this chunk, whichever thread builds its filter.
    types.enterChunk(rg, ci);
    const n: usize = @intCast(cm.num_values);
    const col: filter_eval.Batch.Column = switch (cm.type) {
        .INT32 => .{ .i32 = try decodeColumnT(i32, a, bytes, cm.codec, levels, n) },
        .INT64 => .{ .i64 = try decodeColumnT(i64, a, bytes, cm.codec, levels, n) },
        .FLOAT => .{ .f32 = try decodeColumnT(f32, a, bytes, cm.codec, levels, n) },
        .DOUBLE => .{ .f64 = try decodeColumnT(f64, a, bytes, cm.codec, levels, n) },
        .BYTE_ARRAY => .{ .string = try decodeColumnT([]const u8, a, bytes, cm.codec, levels, n) },
        .FIXED_LEN_BYTE_ARRAY => .{ .string = try decodeFlbaColumn(
            a,
            bytes,
            cm.codec,
            levels,
            n,
            flbaWidth(meta.storedSchema(cm.path_in_schema.items)),
        ) },
        else => return null,
    };
    const stored = meta.storedSchema(cm.path_in_schema.items) orelse return null;
    return encoder.bloomFilter(a, col, &stored.element, fpp);
}

/// The Bloom filters a serial byte copy builds off its copy thread: one job per chunk, on `io`, while the copy goes on
/// writing chunks in order. A job reads its source chunk, so its row group is held (`Hold`) until the last of its jobs
/// is done; the filters are placed only after the last row group (`fastpath.placeFilters`), so `finish` joins them
/// first and hands each to its chunk. Output bytes do not depend on the schedule: each filter is a function of its
/// chunk alone, and placement follows the chunks' order.
pub const FilterJobs = struct {
    io: std.Io,
    /// Each job's working memory, drawn from the write's ledger. Thread-safe.
    charged: *core_memory.Charged,
    /// The filters built, which the chunks borrow until the footer is written, as the inline path's live on its arena;
    /// and the working memory of a job the ledger has no room for (`run`). Thread-safe.
    results: std.mem.Allocator,
    /// The job records. Only the copy thread allocates from it.
    arena: std.mem.Allocator,
    group: std.Io.Group = .init,
    jobs: std.ArrayList(*Job) = .empty,
    /// The row group `copyRG` is copying; the caller sets it around each call.
    hold: ?*Hold = null,
    joined: bool = false,
    /// Jobs building right now. A job the ledger refuses retries once none is, one retrier at a time (`retry`), with
    /// no new job starting meanwhile (`retrying`); refused again, it builds uncharged, still alone. A write fits any
    /// budget, as the inline path builds every filter uncharged one at a time: the pool adds no overrun past that.
    building: std.atomic.Value(u32) = .init(0),
    retrying: std.atomic.Value(bool) = .init(false),
    retry: std.Io.Mutex = .init,

    /// A row group's bytes stay readable while the copy or any of its filter jobs still needs them; the last to
    /// finish gives them back through `done` (`scan.RowGroupGate.done`, one work item).
    pub const Hold = struct {
        left: std.atomic.Value(u32) = .init(1),
        gate_ctx: ?*anyopaque = null,
        done: ?*const fn (ctx: *anyopaque, rg: usize, items: usize) void = null,
        rg: usize = 0,

        pub fn drop(h: *Hold) void {
            if (h.left.fetchSub(1, .acq_rel) != 1) return;
            if (h.done) |d| d(h.gate_ctx.?, h.rg, 1);
        }
    };

    pub const Job = struct {
        rg: *const schema.RowGroup,
        ci: usize,
        src: RGSrc,
        bloom_write: BloomWrite,
        hold: ?*Hold,
        /// The chunk's place in the output: column `col` of output row group `out_rg`, which the caller sets once the
        /// row group is appended (null: it was not).
        col: usize,
        out_rg: ?usize = null,
        filter: []u8 = &.{},
        err: ?anyerror = null,
        /// Where a decode error was raised, handed to the copy thread that reports it (`types.decodeFailure`).
        site: ?types.DecodeSite = null,
    };

    fn spawn(self: *FilterJobs, rg: *const schema.RowGroup, ci: usize, src: RGSrc, bloom_write: BloomWrite, col: usize) !void {
        const job = try self.arena.create(Job);
        var bw = bloom_write;
        bw.jobs = null;
        job.* = .{ .rg = rg, .ci = ci, .src = src, .bloom_write = bw, .hold = self.hold, .col = col };
        try self.jobs.append(self.arena, job);
        if (self.hold) |h| _ = h.left.fetchAdd(1, .acq_rel);
        // Runs inline when the pool is full, never parked: a parked job would hold its row group's window share.
        self.group.async(self.io, run, .{ self, job });
    }

    fn run(self: *FilterJobs, job: *Job) void {
        defer if (job.hold) |h| h.drop();
        while (true) {
            // Never start beside a retrier: it must find the room its siblings leave, not race new ones for it.
            if (self.retrying.load(.seq_cst)) {
                self.retry.lockUncancelable(self.io);
                self.retry.unlock(self.io);
            }
            _ = self.building.fetchAdd(1, .seq_cst);
            if (self.retrying.load(.seq_cst)) {
                _ = self.building.fetchSub(1, .seq_cst);
                continue;
            }
            job.err = self.build(job, self.charged.allocator());
            _ = self.building.fetchSub(1, .seq_cst);
            break;
        }
        if (job.err) |err| if (types.isDecodeError(err)) {
            job.site = types.decodeFailure();
        };
        const first = job.err orelse return;
        if (first != error.ExceededMemoryBudget) return;
        self.retry.lockUncancelable(self.io);
        defer self.retry.unlock(self.io);
        self.retrying.store(true, .seq_cst);
        defer self.retrying.store(false, .seq_cst);
        while (self.building.load(.seq_cst) != 0) std.Thread.yield() catch {};
        job.err = self.build(job, self.charged.allocator());
        if (job.err == null) return;
        if (job.err.? == error.ExceededMemoryBudget) job.err = self.build(job, self.results);
        if (job.err) |err| if (types.isDecodeError(err)) {
            job.site = types.decodeFailure();
        };
    }

    fn build(self: *FilterJobs, job: *Job, memory: std.mem.Allocator) ?anyerror {
        var scratch = std.heap.ArenaAllocator.init(memory);
        defer scratch.deinit();
        const built = buildFilter(scratch.allocator(), job.rg, job.ci, job.src, job.bloom_write) catch |err| {
            const refused: anyerror = self.charged.refusal(err);
            return refused;
        };
        const filter = built orelse return null;
        job.filter = self.results.dupe(u8, filter) catch |err| return err;
        return null;
    }

    fn join(self: *FilterJobs) void {
        if (self.joined) return;
        self.joined = true;
        self.group.await(self.io) catch {};
    }

    /// Join every job, then give each built filter to its chunk in `row_groups`. The chunks borrow the jobs' memory:
    /// `deinit` only after the footer is written. The first failed job, in job order, is the error, whichever finished
    /// first.
    pub fn finish(self: *FilterJobs, row_groups: []schema.RowGroup) !void {
        self.join();
        for (self.jobs.items) |job| if (job.err) |err| {
            if (job.site) |site| types.setDecodeFailure(site);
            return err;
        };
        for (self.jobs.items) |job| {
            const r = job.out_rg orelse continue;
            if (job.filter.len == 0) continue;
            row_groups[r].columns.items[job.col].bloom_out = job.filter;
        }
    }

    /// Joins any job still running (a failed copy leaves some), then frees what they built.
    pub fn deinit(self: *FilterJobs) void {
        self.join();
        for (self.jobs.items) |job| if (job.filter.len > 0) self.results.free(job.filter);
    }
};

const sourceBytes = types.sourceBytes;

fn offsetDelta(new_start: usize, src_start: usize) i64 {
    return @as(i64, @intCast(new_start)) - @as(i64, @intCast(src_start));
}

fn timedWrite(out: *streaming.SinkOut, bytes: []const u8, timings: *Timings) !void {
    const t_sink_start = nowMonoNs();
    try out.write(bytes);
    const t_sink_end = nowMonoNs();
    timings.sink_ns += @intCast(t_sink_end - t_sink_start);
    profile.record(timings.prof, .sink_write, t_sink_start, t_sink_end, profile.args(.{bytes.len}));
}

/// Copy verbatim input bytes `bytes` (at `start` in `src`) as `fastpath.copyRun` places them; returns where they went.
fn timedRun(out: *streaming.SinkOut, src: RGSrc, start: usize, bytes: []const u8, timings: *Timings) !usize {
    const t_sink_start = nowMonoNs();
    const placed = try fastpath.copyRun(out, src.fd, src.file_offsets, start + src.file_offset_delta, bytes);
    const t_sink_end = nowMonoNs();
    timings.sink_ns += @intCast(t_sink_end - t_sink_start);
    timings.copied_bytes += bytes.len;
    timings.kernel_bytes += placed.kernel;
    timings.pad_bytes += placed.pad;
    profile.record(timings.prof, .sink_write, t_sink_start, t_sink_end, profile.args(.{bytes.len}));
    return placed.at;
}

const TimedCopyOut = struct {
    out: *streaming.SinkOut,
    timings: *Timings,

    pub fn pos(t: *const TimedCopyOut) usize {
        return t.out.pos();
    }

    pub fn write(t: *TimedCopyOut, bytes: []const u8) !void {
        try timedWrite(t.out, bytes, t.timings);
    }

    // `copyPolicyChunk` rewrites these chunks' headers: written, never shared, so neither is reached through it.
    pub fn pad(t: *TimedCopyOut, n: usize) !void {
        try t.out.pad(n);
    }

    pub fn copyRange(t: *TimedCopyOut, _: ?std.posix.fd_t, _: u64, bytes: []const u8) !usize {
        try t.write(bytes);
        return 0;
    }
};

/// A copied chunk's metadata, offsets moved by `delta`, with its page index held for the end of the file
/// (`page_index.placeCarried`) when the output keeps one.
fn carryChunk(
    out_arena: std.mem.Allocator,
    src: RGSrc,
    chunk: *const schema.ColumnChunk,
    delta: i64,
    emit_page_index: bool,
) std.mem.Allocator.Error!schema.ColumnChunk {
    return if (emit_page_index)
        try fastpath.rebaseChunk(out_arena, src.bytes, chunk, delta)
    else
        fastpath.copiedChunk(src.bytes, chunk, delta);
}

/// The Bloom filters a write builds: the false-positive probability of each column's filter, null for none. Indexed
/// by output column for `encodeAggregator`, by source leaf for `copyRG`, where a copied chunk that carries no filter
/// of its own is decoded (through `meta`, on `scratch`) to build one.
pub const BloomWrite = struct {
    parquet_version: schema.ParquetVersion = .v2,
    dictionary_bloom: bool = true,
    fpp: []const ?f64 = &.{},
    meta: ?*const schema.FileMetaData = null,
    scratch: ?std.mem.Allocator = null,
    /// `copyRG` builds the filters there, off the copy thread, instead of on `scratch`.
    jobs: ?*FilterJobs = null,
    /// Drop all carried source metadata claims (`--scan-all`).
    strip_carried_claims: bool = false,

    pub fn at(self: BloomWrite, i: usize) ?f64 {
        return if (i < self.fpp.len) self.fpp[i] else null;
    }
};

/// A codec change requested of a byte copy. `scratch` backs the per-chunk
/// working memory, released once the chunk is written.
pub const Recompress = struct {
    codec: schema.CompressionCodec,
    zstd: compression.ZstdPlan = .{},
    scratch: std.mem.Allocator,
    /// The row group's chunks already recompressed by `recompressRowGroup`, indexed by column (null where the chunk
    /// keeps its codec), so row groups can be recompressed in parallel and still be placed in order by `copyRG`.
    done: ?[]const ?RecompressedChunk = null,
};

pub const PageMove = recompress_mod.PageMove;
pub const RecompressedChunk = recompress_mod.RecompressedChunk;
pub const recompressChunk = recompress_mod.recompressChunk;
const recodePage = recompress_mod.recodePage;
const reportRecompressError = recompress_mod.reportError;
const movedPage = recompress_mod.movedPage;
const relocated = recompress_mod.relocated;

/// Recompress every chunk of `rg` that `kept` selects (null: all) and is not already in `codec`, one entry per
/// column, for `copyRG` to place through `Recompress.done`. Results live on `arena`; `scratch` is per-chunk working
/// memory, and must be safe to use from several threads when `workers` > 1. Safe to run for several row groups at
/// once: it only reads `src`. With `workers` > 1 the row group's pages are recompressed by that many threads and
/// placed in order: the same bytes as one thread writes.
pub fn recompressRowGroup(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    rg: *const schema.RowGroup,
    src: RGSrc,
    kept: ?[]const bool,
    codec: schema.CompressionCodec,
    zstd: compression.ZstdPlan,
    timings: *Timings,
    workers: usize,
) ![]?RecompressedChunk {
    if (workers > 1) return recompressRowGroupPages(arena, scratch, rg, src, kept, codec, zstd, timings, workers);
    const done = try arena.alloc(?RecompressedChunk, rg.columns.items.len);
    @memset(done, null);
    for (rg.columns.items, done, 0..) |*chunk, *slot, ci| {
        if (kept) |k| if (ci >= k.len or !k[ci]) continue;
        const m = chunk.meta_data orelse return error.InvalidColumnOffsets;
        if (m.codec == codec) continue;
        const range = fastpath.chunkRange(&m, std.math.maxInt(usize)) orelse return error.InvalidColumnOffsets;
        const t0 = nowMonoNs();
        const bytes = try sourceBytes(src, range);
        const limit = column_mod.inflateLimit(m);
        slot.* = recompressChunk(arena, scratch, bytes, m.codec, codec, zstd, limit, m.writer_stats) catch |err|
            return reportRecompressError(err, m, codec);
        const t1 = nowMonoNs();
        timings.encode_ns += @intCast(t1 - t0);
        profile.record(timings.prof, .encode, t0, t1, profile.args(.{ 1, m.num_values }));
    }
    return done;
}

/// One page of a row group being recompressed: its header, where it sits in its chunk, and its new body once a
/// worker has recoded it.
const PageTask = struct {
    column: usize,
    header: schema.PageHeader,
    src_off: usize,
    hdr: []const u8,
    body: []const u8,
    from: schema.CompressionCodec,
    out: []const u8 = &.{},
};

const RecodeShared = struct {
    tasks: []PageTask,
    next: std.atomic.Value(usize) = .init(0),
    to: schema.CompressionCodec,
    zstd: compression.ZstdPlan,
    scratch: std.mem.Allocator,
    /// The lowest index of a task that failed, and its error: the failure one thread working in order meets first.
    failed: std.atomic.Value(usize) = .init(std.math.maxInt(usize)),
    errs: []?anyerror,
};

/// A worker of `recompressRowGroupPages`: recodes tasks until none are left, its bodies on its own arena.
const RecodeWorker = struct {
    shared: *RecodeShared,
    arena: std.heap.ArenaAllocator,
    busy_ns: u64 = 0,

    fn run(self: *RecodeWorker) void {
        const t0 = nowMonoNs();
        defer self.busy_ns = @intCast(nowMonoNs() - t0);
        const sh = self.shared;
        var raw: std.ArrayList(u8) = .empty;
        defer raw.deinit(sh.scratch);
        while (true) {
            const i = sh.next.fetchAdd(1, .monotonic);
            if (i >= sh.tasks.len) return;
            // Tasks past a failure are not needed: the failure is reported, nothing written.
            if (i > sh.failed.load(.monotonic)) continue;
            const t = &sh.tasks[i];
            t.out = recodePage(self.arena.allocator(), sh.scratch, &raw, &t.header, t.body, t.from, sh.to, sh.zstd) catch |err| {
                sh.errs[i] = err;
                _ = sh.failed.fetchMin(i, .monotonic);
                continue;
            };
        }
    }
};

/// `recompressRowGroup` over `workers` threads: every page of the row group's chunks is a task, recoded by whichever
/// worker takes it, then each chunk is assembled in page order as `recompressChunk` assembles it.
fn recompressRowGroupPages(
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    rg: *const schema.RowGroup,
    src: RGSrc,
    kept: ?[]const bool,
    codec: schema.CompressionCodec,
    zstd: compression.ZstdPlan,
    timings: *Timings,
    workers: usize,
) ![]?RecompressedChunk {
    const t0 = nowMonoNs();
    const done = try arena.alloc(?RecompressedChunk, rg.columns.items.len);
    @memset(done, null);
    var tasks: std.ArrayList(PageTask) = .empty;
    defer tasks.deinit(scratch);
    // A chunk that cannot be located or read, or a page header that does not parse, is reported after any failure in
    // the pages before it, as one thread meets them. Errors locating a chunk are returned as they are, as the serial
    // loop returns them; a page header's go through `reportRecompressError`, as `recompressChunk`'s do.
    var parse_err: ?struct { column: usize, err: anyerror, report: bool = true } = null;
    var values: i64 = 0;
    collect: for (rg.columns.items, 0..) |*chunk, ci| {
        if (kept) |k| if (ci >= k.len or !k[ci]) continue;
        const m = chunk.meta_data orelse {
            parse_err = .{ .column = ci, .err = error.InvalidColumnOffsets, .report = false };
            break :collect;
        };
        if (m.codec == codec) continue;
        const range = fastpath.chunkRange(&m, std.math.maxInt(usize)) orelse {
            parse_err = .{ .column = ci, .err = error.InvalidColumnOffsets, .report = false };
            break :collect;
        };
        const bytes = sourceBytes(src, range) catch |err| {
            parse_err = .{ .column = ci, .err = err, .report = false };
            break :collect;
        };
        values += m.num_values;
        const limit = column_mod.inflateLimit(m);
        var inflated: usize = 0;
        var pos: usize = 0;
        while (pos < bytes.len) {
            var r = thrift.Reader.init(bytes[pos..]);
            const h = schema.PageHeader.read(&r) catch |err| {
                parse_err = .{ .column = ci, .err = err };
                break :collect;
            };
            const hdr_len = r.pos;
            if (h.compressed_page_size < 0 or h.uncompressed_page_size < 0) {
                parse_err = .{ .column = ci, .err = error.BadPageHeader };
                break :collect;
            }
            const body_len: usize = @intCast(h.compressed_page_size);
            if (body_len > bytes.len - pos - hdr_len) {
                parse_err = .{ .column = ci, .err = error.TruncatedPage };
                break :collect;
            }
            inflated +|= @intCast(h.uncompressed_page_size);
            if (inflated > limit) {
                parse_err = .{ .column = ci, .err = error.PageLargerThanChunk };
                break :collect;
            }
            try tasks.append(scratch, .{
                .column = ci,
                .header = h,
                .src_off = pos,
                .hdr = bytes[pos..][0..hdr_len],
                .body = bytes[pos + hdr_len ..][0..body_len],
                .from = m.codec,
            });
            pos += hdr_len + body_len;
        }
        // An empty chunk still gets its (empty) entry, as `recompressChunk` gives it.
        done[ci] = .{ .bytes = &.{}, .pages = &.{}, .header_delta = 0 };
    }

    const errs = try scratch.alloc(?anyerror, tasks.items.len);
    defer scratch.free(errs);
    @memset(errs, null);
    var shared: RecodeShared = .{ .tasks = tasks.items, .to = codec, .zstd = zstd, .scratch = scratch, .errs = errs };
    const n_workers = @max(1, @min(workers, tasks.items.len));
    const pool = try scratch.alloc(RecodeWorker, n_workers);
    defer scratch.free(pool);
    for (pool) |*w| w.* = .{ .shared = &shared, .arena = .init(scratch) };
    defer for (pool) |*w| w.arena.deinit();
    const threads = try scratch.alloc(?std.Thread, n_workers);
    defer scratch.free(threads);
    @memset(threads, null);
    // The calling thread is worker 0; a worker that cannot start leaves its share to the others.
    for (pool[1..], threads[1..]) |*w, *t| t.* = std.Thread.spawn(.{}, RecodeWorker.run, .{w}) catch null;
    pool[0].run();
    for (threads[1..]) |t| if (t) |th| th.join();

    var busy: u64 = 0;
    for (pool) |w| busy += w.busy_ns;
    timings.encode_ns += busy;
    profile.record(timings.prof, .encode, t0, nowMonoNs(), profile.args(.{ done.len, values }));

    const failed = shared.failed.load(.monotonic);
    if (failed < tasks.items.len) {
        const m = rg.columns.items[tasks.items[failed].column].meta_data.?;
        return reportRecompressError(errs[failed].?, m, codec);
    }
    if (parse_err) |pe| {
        if (!pe.report) return pe.err;
        return reportRecompressError(pe.err, rg.columns.items[pe.column].meta_data.?, codec);
    }

    // Assemble each chunk in page order, as `recompressChunk` does.
    var i: usize = 0;
    while (i < tasks.items.len) {
        const ci = tasks.items[i].column;
        var out: std.ArrayList(u8) = .empty;
        var pages: std.ArrayList(PageMove) = .empty;
        var header_delta: i64 = 0;
        while (i < tasks.items.len and tasks.items[i].column == ci) : (i += 1) {
            const t = tasks.items[i];
            const policy = rg.columns.items[ci].meta_data.?.writer_stats;
            const new_hdr = try header_writer.rewrite(arena, t.hdr, @intCast(t.out.len), policy);
            try pages.append(arena, .{ .src_off = t.src_off, .dst_off = out.items.len, .dst_len = new_hdr.len + t.out.len });
            try out.appendSlice(arena, new_hdr);
            try out.appendSlice(arena, t.out);
            header_delta += @as(i64, @intCast(new_hdr.len)) - @as(i64, @intCast(t.hdr.len));
        }
        done[ci] = .{ .bytes = out.items, .pages = pages.items, .header_delta = header_delta };
    }
    return done;
}

/// Byte-copy path for a chunk whose codec differs from the requested one:
/// recompress its pages, write them at `out_offset`, and return the chunk's
/// metadata pointing at them. The page index follows the pages (ColumnIndex
/// unchanged, OffsetIndex locations remapped); if a location does not land on
/// a page start, both are dropped rather than written wrong.
fn copyChunkRecompressed(
    rc: Recompress,
    src: RGSrc,
    src_chunk: schema.ColumnChunk,
    slice: []const u8,
    src_start: usize,
    out: *streaming.SinkOut,
    timings: *Timings,
    emit_page_index: bool,
    /// This chunk recompressed ahead of time (`Recompress.done`), else null to recompress it here.
    precomputed: ?RecompressedChunk,
    /// Where the carried page index lives until the footer is written.
    keep: std.mem.Allocator,
) !schema.ColumnChunk {
    var scratch_state = std.heap.ArenaAllocator.init(rc.scratch);
    defer scratch_state.deinit();
    const scratch = scratch_state.allocator();
    const m = src_chunk.meta_data.?;

    const new_start: i64 = @intCast(out.pos());
    const re = if (precomputed) |p| blk: {
        try timedWrite(out, p.bytes, timings);
        break :blk p;
    } else blk: {
        // Page by page into the sink: a codec that expands (to UNCOMPRESSED, say) never holds more than a page.
        const t_encode = nowMonoNs();
        const limit = column_mod.inflateLimit(m);
        var timed: TimedCopyOut = .{ .out = out, .timings = timings };
        const r = recompress_mod.recompressChunkTo(
            scratch,
            rc.scratch,
            slice,
            m.codec,
            rc.codec,
            rc.zstd,
            &timed,
            limit,
            m.writer_stats,
        ) catch |err|
            return reportRecompressError(err, m, rc.codec);
        const t_encode_end = nowMonoNs();
        timings.encode_ns += @intCast(t_encode_end - t_encode);
        profile.record(timings.prof, .encode, t_encode, t_encode_end, profile.args(.{ 1, m.num_values }));
        break :blk r;
    };
    const written: usize = @intCast(@as(i64, @intCast(out.pos())) - new_start);

    const src_base: i64 = @intCast(src_start);
    var chunk = src_chunk;
    chunk.absent = &.{};
    // Recompressing changes the bytes, not the values: the filter still holds.
    chunk.bloom_out = fastpath.carriedFilter(src.bytes, &src_chunk);
    var meta = m;
    meta.bloom_filter_offset = null;
    meta.bloom_filter_length = null;
    meta.codec = rc.codec;
    meta.total_compressed_size = @intCast(written);
    meta.total_uncompressed_size += re.header_delta;
    meta.data_page_offset = new_start + @as(i64, @intCast(relocated(re, m.data_page_offset - src_base)));
    if (m.dictionary_page_offset) |d| {
        meta.dictionary_page_offset = new_start + @as(i64, @intCast(relocated(re, d - src_base)));
    }
    // index_page_offset and the OffsetIndex locations are the file's word, unvalidated at footer open: one that is
    // not a page of this chunk (or not even an offset from it) drops what it would locate, as an unusable index is.
    meta.index_page_offset = if (m.index_page_offset) |ip| blk: {
        const rel = std.math.sub(i64, ip, src_base) catch break :blk null;
        break :blk if (movedPage(re.pages, rel)) |p| new_start + @as(i64, @intCast(p.dst_off)) else null;
    } else null;
    chunk.meta_data = meta;
    chunk.file_offset = meta.data_page_offset;
    chunk.offset_index_offset = null;
    chunk.offset_index_length = null;
    chunk.column_index_offset = null;
    chunk.column_index_length = null;
    if (!emit_page_index) return chunk;

    // The OffsetIndex is carried when every location remaps onto a page
    // start; the ColumnIndex only beside it, since its pages are found
    // through those locations.
    const oo = src_chunk.offset_index_offset orelse return chunk;
    const ol = src_chunk.offset_index_length orelse return chunk;
    const oi_bytes = originSlice(src, oo, ol) orelse return chunk;
    var oi_reader = thrift.Reader.init(oi_bytes);
    var oi = schema.OffsetIndex.read(scratch, &oi_reader) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return chunk,
    };
    for (oi.page_locations.items) |*loc| {
        const rel = std.math.sub(i64, loc.offset, src_base) catch return chunk;
        const p = movedPage(re.pages, rel) orelse return chunk;
        loc.offset = new_start + @as(i64, @intCast(p.dst_off));
        loc.compressed_page_size = @intCast(p.dst_len);
    }
    var oi_w = thrift.Writer.init(keep);
    try oi.write(&oi_w);

    if (src_chunk.column_index_offset) |co| if (src_chunk.column_index_length) |cl| {
        if (originSlice(src, co, cl)) |ci_bytes| if (try fastpath.reserializeColumnIndex(keep, ci_bytes)) |ci_ser| {
            chunk.column_index_out = ci_ser;
        };
    };
    chunk.offset_index_out = oi_w.bytes();
    return chunk;
}
