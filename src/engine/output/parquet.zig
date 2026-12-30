//! Streaming Parquet output sink implementing `contract.Sink`.
//!
//! Offers come in the order of the answer. Row groups are written to the output `Target` as soon as they
//! are ready, and all buffered tiles, footer metadata, and encoder scratch are charged to the attempt's
//! `Lease` (and freed on both `commit` and `abort`).
//!
//! - The rows of tiles are collected in the form the encoder takes them (`parquet_rows.zig`). `Cuts` says where a row
//!   group ends, from the rows alone. It is encoded and written as soon as it's full.
//! - A raw row group goes straight to `Target` without a copy of its compressed bytes. Rows collected
//!   before it are written first, as a row group of their own.
//! - The page indexes of all encoded chunks follow the row groups, and then the Bloom filters. If there are many of
//!   those, some are written between row groups (`parquet_filters.zig`).
//! - Seekable targets (`Target.reset != null`, e.g. a temp file) are `.staged`: `abort` frees buffers
//!   and the next `begin` performs a checked truncate+rewind to byte 0 before any write. Non-seekable
//!   targets (`Target.reset == null`, e.g. stdout) are `.irreversible`: `PAR1` is delayed until the first
//!   real write or empty `commit`, and retries close permanently before any external byte can escape.
const std = @import("std");
const C = @import("../contract.zig");
const typed = @import("parquet_rows.zig");
const keeper = @import("parquet_keeper.zig");
const copied = @import("parquet_copied.zig");
const Filters = @import("parquet_filters.zig");
const flat_names = @import("flat_names.zig");
const frame = @import("../../core/parquet/frame.zig");
const dec_sum = @import("../../core/dec_sum.zig");
const Diag = @import("../../core/diag.zig").Diag;
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const fastpath = @import("../../core/writer/fastpath.zig");
const encoder = @import("../../core/writer/encoder.zig");
const page_index = @import("../../core/writer/page_index.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const column_mod = @import("../../core/parquet/column.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const Allocator = std.mem.Allocator;

pub const RawRowGroup = frame.RawRowGroup;
pub const ByteCopyStats = copied.ByteCopyStats;
pub const Element = schema.SchemaElement;
/// The file's schema, settled before the first row from the plan's names, types and nullability and from how the
/// sources store what passes through.
pub const Layout = struct {
    /// The root `schema`, and then what is in it, each group before its own.
    elements: []const schema.SchemaElement,
    notes: []const u8 = "",
    /// Its columns, in order.
    leaves: []const Leaf,
    /// Plain copies coalesce consecutive small source row groups; filtered queries retain source grouping
    /// for row groups proved fully matching.
    coalesce: bool = true,
    /// True when rows pass through as whole raw row groups without re-encoding.
    plain_copy: bool = true,
    /// True only for a plain copy of a single Parquet source file: when no chunk is recompressed, the output keeps
    /// that file's `created_by`. Any other output may carry `zpq version 0.7.2`, so non-proven copied chunks strip
    /// all carried claims.
    single_source_copy: bool = true,
    /// First colliding flattened `avg_state` column name, checked before emitting Parquet output.
    duplicate_column: ?[]const u8 = null,

    pub const Leaf = typed.Leaf;
};
pub const Cuts = typed.Cuts;
const magic: [4]u8 = .{ 'P', 'A', 'R', '1' };
const clock = @import("../../clock.zig");
const profile = @import("../../profile.zig");
const futex_io = @import("../../core/blocking.zig").io;

/// Where Parquet bytes are written. Providing `reset` makes the sink `.staged` (retryable after a
/// checked truncate+rewind at the next `begin`); leaving `reset == null` makes it `.irreversible`.
pub const Target = struct {
    ctx: *anyopaque,
    write: *const fn (*anyopaque, []const u8) anyerror!void,
    reset: ?*const fn (*anyopaque) anyerror!void = null,
    /// Optional kernel range copy for block sharing (`copy_file_range`). When `stamp` is non-null,
    /// verifies the input file's stamp before and after copying (`error.InputChanged` on mismatch).
    copy_range: ?*const fn (*anyopaque, std.posix.fd_t, u64, usize, ?frame.RawRowGroup.Stamp) anyerror!usize = null,
    /// Optional descriptor duplication/close hooks for pinning borrowed fds of retained frames.
    dup_fd: ?*const fn (*anyopaque, std.posix.fd_t) ?std.posix.fd_t = null,
    close_fd: ?*const fn (*anyopaque, std.posix.fd_t) void = null,
    /// Optional attempt lifecycle hooks for staged targets that buffer bytes under the query's
    /// memory budget (e.g. S3/Azure multipart uploads): `begin` attaches the attempt's counted
    /// allocator, `commit` publishes and frees staged memory, and `abort` cancels and frees it.
    begin: ?*const fn (*anyopaque, Allocator) anyerror!void = null,
    commit: ?*const fn (*anyopaque) anyerror!void = null,
    abort: ?*const fn (*anyopaque) void = null,
};

/// Written Bloom filter counts and byte totals for `--summary=json` reporting.
pub const BloomStats = struct {
    written: usize = 0,
    bytes: usize = 0,
    carried: usize = 0,
    built: usize = 0,
};

/// One `--bloom-filter col[:fpp]`: a written column and its filter's false-positive probability.
pub const BloomSpec = struct {
    column: []const u8,
    fpp: f64 = default_fpp,

    /// What parquet-java, Arrow and Hardwood default to.
    pub const default_fpp = 0.01;

    /// `col`, or `col:fpp` with fpp strictly between 0 and 1. A suffix that is no number is part of the name.
    pub fn parse(text: []const u8) error{BadBloomFilter}!BloomSpec {
        const name = std.mem.trim(u8, text, " ");
        if (std.mem.lastIndexOfScalar(u8, name, ':')) |colon| {
            if (std.fmt.parseFloat(f64, name[colon + 1 ..])) |fpp| {
                if (!(fpp > 0 and fpp < 1) or colon == 0) return error.BadBloomFilter;
                return .{ .column = name[0..colon], .fpp = fpp };
            } else |_| {}
        }
        if (name.len == 0) return error.BadBloomFilter;
        return .{ .column = name };
    }
};

/// Resolve `--bloom-filter` column names against the settled Parquet `layout`, refusing unknown columns
/// (`error.UnknownColumn`) and unsupported column types (`BOOLEAN`, `INT96`, `INTERVAL`, `DECIMAL` on bytes,
/// unknown/extension logical types, and repeated/nested columns) with `error.BloomFilterUnsupportedColumn`.
/// Each of `specs` has a `column` and its `fpp`.
pub fn resolveBlooms(
    arena: Allocator,
    out_schema: C.Schema,
    layout: Layout,
    specs: anytype,
    diag: ?*Diag,
) ![]const ?f64 {
    if (specs.len == 0) return &.{};
    const out = try arena.alloc(?f64, layout.leaves.len);
    @memset(out, null);

    const names = try arena.alloc([]const u8, layout.leaves.len);
    for (layout.leaves, names) |leaf, *dst| {
        dst.* = if (leaf.path.len == 1)
            leaf.path[0]
        else
            try std.mem.join(arena, ".", leaf.path);
    }

    for (specs) |spec| {
        const idx = findOutputColumn(names, spec.column) orelse {
            for (layout.leaves) |leaf| if (leaf.repeated) {
                const top = if (leaf.path.len > 1) leaf.path[0] else "";
                const slot_name = if (leaf.slot < out_schema.len) out_schema[leaf.slot].name else "";
                if ((top.len > 0 and std.ascii.eqlIgnoreCase(top, spec.column)) or
                    (slot_name.len > 0 and std.ascii.eqlIgnoreCase(slot_name, spec.column)))
                {
                    Diag.setColumn(diag, spec.column);
                    return error.BloomFilterUnsupportedColumn;
                }
            };
            Diag.setColumn(diag, spec.column);
            return error.UnknownColumn;
        };
        const leaf = layout.leaves[idx];
        const elem = layout.elements[leaf.element];
        const is_int96 = elem.type == .INT96 or (leaf.slot < out_schema.len and out_schema[leaf.slot].meaning == .int96);
        if (!elem.supportsBloom() or is_int96 or leaf.repeated) {
            Diag.setColumn(diag, spec.column);
            return error.BloomFilterUnsupportedColumn;
        }
        out[idx] = spec.fpp;
    }
    return out;
}

fn findOutputColumn(names: []const []const u8, name: []const u8) ?usize {
    for (names, 0..) |n, i| if (std.mem.eql(u8, n, name)) return i;
    var found: ?usize = null;
    for (names, 0..) |n, i| if (std.ascii.eqlIgnoreCase(n, name)) {
        if (found != null) return null;
        found = i;
    };
    return found;
}

/// One column of a row group on its way into the file.
pub const Chunk = union(enum) {
    built: encoder.EncodedColumn,
    copied: *copied.Chunk,
};

pub const Options = typed.Options;

/// The memory for the rows of a row group, for encoding one of its columns, and for its encoded columns. Each keeps its
/// large blocks for the next row group: taken from the system again, every page of them would be a fault.
const Room = struct {
    rows: Scratch,
    work: Scratch,
    encoded: Scratch,

    fn of(a: Allocator, bytes: usize) Room {
        const one: Scratch = .of(a, bytes, 3);
        return .{ .rows = one, .work = one, .encoded = one };
    }

    fn release(room: *Room) void {
        room.rows.release();
        room.work.release();
        room.encoded.release();
    }
};

pub const ParquetSink = struct {
    /// Non-null only for `ParquetSink.init(a, ...)` heap/memory-backed test instances.
    fallback_alloc: ?Allocator = null,
    out_schema: C.Schema,
    /// Fixed Parquet schema settled before the first row (immutable across attempts).
    layout: ?Layout = null,
    /// Settled before the first attempt and the same in each.
    options: Options = .{},
    /// External byte target when constructed via `initTarget`; null means use internal `mem_buf`.
    ext_target: ?Target = null,
    diag: ?*Diag = null,
    write_lock: std.Io.Mutex = .init,

    /// Attempt-scoped lease installed by `begin()` (null only in standalone unit tests that skip `drive.run`).
    lease: ?C.Lease = null,

    /// Attempt-scoped allocations (all backed by `self.alloc()`, freed on BOTH `commit` and `abort`).
    footer_arena: ?std.heap.ArenaAllocator = null,
    /// Bloom filters that are still to be written.
    filters: Filters = .{},
    out_elems: ?[]schema.SchemaElement = null,
    /// Settled along with them.
    leaves: []const Layout.Leaf = &.{},
    row_groups: std.ArrayList(schema.RowGroup) = .empty,
    /// The rows of the next row group.
    rows: ?typed.Rows = null,
    /// What one row group after another is made in.
    room: ?Room = null,
    /// Pending consecutive copied row groups (coalesced when small).
    copied_group: ?copied.Group = null,
    /// Per-attempt dup'd descriptor cache for retained copied frames; closed on both commit and abort.
    fd_cache: ?copied.FdCache = null,
    /// Declared `ColumnOrder`s per output leaf across every row group placed so far.
    column_orders: schema.ColumnOrdersTracker = .{},
    /// Whose row groups these are. Readers judge bounds by who wrote a file, so one that has nothing but copies from one
    /// writer keeps its name.
    writer: union(enum) { nobody, other: ?[]const u8, zpq } = .nobody,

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
    /// Clocks and the codec run only when a summary or profiler was asked for.
    timed: bool = false,
    profiler: ?*profile.Profiler = null,
    /// First output byte of this attempt, or 0 if none has gone out.
    output_started_ns: i64 = 0,
    encode_ns: u64 = 0,
    sink_ns: u64 = 0,
    /// From the last row group to the end of the file.
    footer_ns: u64 = 0,
    codec_seen: ?schema.CompressionCodec = null,
    codec_mixed: bool = false,
    /// Byte-copy accounting (copied/kernel/pad bytes) for future summary reporting.
    byte_copy: ByteCopyStats = .{},
    /// Written Bloom filter accounting for summary reporting.
    bloom_stats: BloomStats = .{},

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
            .keep = keepFn,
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

    inline fn clocksOn(self: *const ParquetSink) bool {
        return self.timed or (profile.enabled and self.profiler != null);
    }

    fn emitBytes(self: *ParquetSink, bytes: []const u8) !void {
        return self.emitBytesKind(bytes, .sink_write);
    }

    fn emitBytesKind(self: *ParquetSink, bytes: []const u8, kind: profile.Kind) !void {
        if (bytes.len == 0) return;
        self.stampOutput();
        const on = self.clocksOn();
        const began = if (on) clock.monoNs() else 0;
        self.dirty = true;
        if (self.ext_target) |t| {
            try t.write(t.ctx, bytes);
        } else {
            try self.mem_buf.appendSlice(self.fallback_alloc.?, bytes);
        }
        self.bytes_written += bytes.len;
        if (on) {
            const ended = clock.monoNs();
            self.sink_ns += @intCast(@max(0, ended - began));
            profile.record(profile.threadOf(self.profiler, .writer), kind, began, ended, profile.args(.{bytes.len}));
        }
    }

    fn stampOutput(self: *ParquetSink) void {
        if (self.clocksOn() and self.output_started_ns == 0) self.output_started_ns = clock.monoNs();
    }

    fn noteCodec(self: *ParquetSink, codec: schema.CompressionCodec) void {
        if (self.codec_mixed) return;
        if (self.codec_seen) |seen| {
            if (seen != codec) self.codec_mixed = true;
        } else self.codec_seen = codec;
    }

    /// The codec of every written chunk. An empty file still has the writer's codec.
    fn settleCodec(self: *ParquetSink) void {
        self.codec_seen = null;
        self.codec_mixed = false;
        for (self.row_groups.items) |rg| for (rg.columns.items) |chunk| {
            const md = chunk.meta_data orelse continue;
            self.noteCodec(md.codec);
        };
        if (self.codec_seen == null and !self.codec_mixed) self.codec_seen = self.options.codec orelse .SNAPPY;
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
        if (self.copied_group) |*cg| cg.deinit();
        self.copied_group = null;
        if (self.fd_cache) |*fc| fc.deinit();
        self.fd_cache = null;
        const a_opt: ?Allocator = if (self.lease) |l| l.allocator else self.fallback_alloc;
        if (a_opt) |a| {
            if (self.rows) |*r| r.deinit();
            self.rows = null;
            if (self.room) |*room| room.release();
            self.room = null;

            self.filters.deinit(a);
            self.column_orders.deinit(a);
            self.row_groups.deinit(a);
            self.row_groups = .empty;
        }
        if (self.footer_arena) |*fa| fa.deinit();
        self.footer_arena = null;
        self.out_elems = null;
        self.writer = .nobody;
        self.lease = null;
    }

    fn file(self: *ParquetSink) !typed.File {
        const elements = try self.resolvedSchema();
        return .{ .out_schema = self.out_schema, .elements = elements, .leaves = self.leaves, .options = self.settled() };
    }

    /// Row groups that a filter leaves whole are copied, and lie between encoded ones. All get the same codec.
    fn settled(self: *const ParquetSink) Options {
        var options = self.options;
        if (self.layout) |layout| if (!layout.coalesce) {
            options.codec = options.codec orelse .SNAPPY;
        };
        return options;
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

    fn checkLayout(self: *const ParquetSink) error{DuplicateOutputColumn}!void {
        if (self.layout) |l| if (l.duplicate_column) |dup| {
            Diag.setColumn(self.diag, dup);
            return error.DuplicateOutputColumn;
        };
    }

    fn beginFn(ctx: *anyopaque, lease: C.Lease) anyerror!void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        self.write_lock.lockUncancelable(futex_io);
        defer self.write_lock.unlock(futex_io);
        try self.checkLayout();

        self.freeAttemptState();
        self.lease = lease;
        self.bytes_written = 0;
        self.total_rows = 0;
        self.header_written = false;
        self.raw_rgs_copied = 0;
        self.chunks_recompressed = 0;
        self.tile_rgs_encoded = 0;
        self.byte_copy = .{};
        self.bloom_stats = .{};
        self.committed = &.{};
        self.writer = .nobody;
        self.output_started_ns = 0;
        self.encode_ns = 0;
        self.sink_ns = 0;
        self.footer_ns = 0;
        self.codec_seen = null;
        self.codec_mixed = false;

        // Checked truncate+rewind before any write; failure stops publication. No external output here.
        try self.resetTarget();
        if (self.ext_target) |t| if (t.begin) |b| try b(t.ctx, lease.allocator);
        _ = try self.resolvedSchema(); // `keep` can't change anything in here any more
    }

    /// One worker writes row after row just as well.
    fn keepFn(ctx: *const anyopaque, lease: C.Lease, workers: usize) anyerror!?C.OutputKeeper {
        const self: *ParquetSink = @ptrCast(@alignCast(@constCast(ctx)));
        if (workers == 1) return null;
        const on = self.clocksOn();
        return try keeper.start(.{
            .out_schema = self.out_schema,
            .elements = self.out_elems.?,
            .leaves = self.leaves,
            .options = self.settled(),
        }, lease, workers, on, if (on) &self.encode_ns else null, self.profiler, self.ensureFdCache());
    }

    fn writeFn(ctx: *anyopaque, offer: C.Offer) anyerror!void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        self.write_lock.lockUncancelable(futex_io);
        defer self.write_lock.unlock(futex_io);
        try self.checkLayout();

        switch (offer) {
            .frame => |f| {
                if (f.rows == 0) return;
                if (keeper.Encoded.of(f)) |group| {
                    if (group.failure) |err| return err;
                    std.debug.assert(self.rows == null); // the keeper has them all
                    try self.flushCopied();
                    return self.placeBuilt(group.rows, group.columns);
                }
                if (copied.Recoded.of(f)) |recoded| return self.writeFrame(recoded.whole, recoded);
                try self.writeFrame(f, null);
            },
            .tile => |t| {
                if (t.columns.len != self.out_schema.len) return error.SchemaMismatch;
                if (self.layout) |all| for (all.leaves) |leaf| {
                    if (leaf.repeated and self.out_schema[leaf.slot].meaning != .float_list)
                        return error.SchemaMismatch;
                };
                try self.flushCopied();
                try self.collect(t);
            },
        }
    }

    fn noteWriter(self: *ParquetSink, w: copied.Emit.Writer) !void {
        switch (w) {
            .zpq => self.writer = .zpq,
            .source => |created_by| switch (self.writer) {
                .nobody => {
                    const name = if (created_by) |n| try self.footerAllocator().dupe(u8, n) else null;
                    self.writer = .{ .other = name };
                },
                .other => |name| {
                    const same = if (name == null and created_by == null)
                        true
                    else if (name != null and created_by != null)
                        std.mem.eql(u8, name.?, created_by.?)
                    else
                        false;
                    if (!same) self.writer = .zpq;
                },
                .zpq => {},
            },
        }
    }

    fn ensureFdCache(self: *ParquetSink) *copied.FdCache {
        if (self.fd_cache == null) {
            const ops: ?copied.FdOps = if (self.ext_target) |t|
                if (t.dup_fd != null and t.close_fd != null)
                    .{ .ctx = t.ctx, .dup = t.dup_fd.?, .close = t.close_fd.? }
                else
                    null
            else
                null;
            self.fd_cache = copied.FdCache.init(self.alloc(), ops);
        }
        return &self.fd_cache.?;
    }

    fn ensureCopiedGroup(self: *ParquetSink) !*copied.Group {
        if (self.copied_group == null) {
            const out_elems = try self.resolvedSchema();
            const fds = self.ensureFdCache();
            self.copied_group = copied.Group.init(
                self.alloc(),
                if (self.lease) |l| l.bytes else std.math.maxInt(usize),
                self.out_schema,
                out_elems,
                self.leaves,
                self.settled().codec,
                self.options.zstd,
                self.options.cuts,
                if (self.layout) |l| l.coalesce else true,
                self.options.bloom_fpp,
                self.options.strip_carried_claims,
                if (self.layout) |l| !l.single_source_copy else false,
                fds,
                &self.byte_copy,
                &self.chunks_recompressed,
            );
            const on = self.clocksOn();
            self.copied_group.?.encode_ns = if (on) &self.encode_ns else null;
            self.copied_group.?.sink_ns = if (on) &self.sink_ns else null;
            self.copied_group.?.profiler = self.profiler;
        }
        return &self.copied_group.?;
    }

    fn writeFrame(self: *ParquetSink, f: C.Frame, recoded: ?*const copied.Recoded) !void {
        try self.endRowGroup();
        const cg = try self.ensureCopiedGroup();
        const item = try cg.inspect(f, recoded);
        if (!try cg.add(item)) {
            try self.flushCopied();
            const accepted = try cg.add(item);
            std.debug.assert(accepted);
        }
        if (cg.isFull()) try self.flushCopied();
    }

    fn flushCopied(self: *ParquetSink) !void {
        const cg = if (self.copied_group) |*cg| cg else return;
        if (cg.isEmpty()) return;
        const a = self.alloc();
        while (try cg.next()) |emit| {
            const wrapped = try a.alloc(Chunk, emit.chunks.len);
            defer a.free(wrapped);
            for (emit.chunks, wrapped) |*ch, *dst| dst.* = .{ .copied = ch };
            try self.place(emit.rows, wrapped, emit.orders, emit.writer);
            self.raw_rgs_copied += emit.source_rgs;
        }
    }

    fn collect(self: *ParquetSink, t: C.Tile) !void {
        var from: usize = 0;
        while (true) {
            if (self.rows == null) {
                if (self.room == null) self.room = .of(self.alloc(), if (self.lease) |lease| lease.bytes else 0);
                self.rows = try .init(self.room.?.rows.allocator(), try self.file());
            }
            if (try self.rows.?.fill(t, &from) == .all_in) return;
            try self.endRowGroup();
        }
    }

    /// Write the rows collected so far as a row group.
    fn endRowGroup(self: *ParquetSink) !void {
        const collected = if (self.rows) |*r| r else return;
        if (collected.len > 0) try self.encodeRows(collected);
        collected.deinit();
        self.rows = null;
        self.room.?.rows.clear();
    }

    fn encodeRows(self: *ParquetSink, collected: *typed.Rows) !void {
        const on = self.clocksOn();
        const began = if (on) clock.monoNs() else 0;
        const its = try self.file();
        const n = collected.len;
        const work = &self.room.?.work;
        const kept = &self.room.?.encoded;
        defer kept.clear();
        const encoded = try kept.allocator().alloc(encoder.EncodedColumn, its.leaves.len);
        for (encoded, 0..) |*to, i| {
            defer work.clear();
            const values = try typed.encodable(work.allocator(), &.{.{ .rows = collected, .from = 0, .to = n }}, i);
            to.* = try its.encode(work.allocator(), kept.allocator(), i, values);
            collected.done(i);
        }
        if (on) {
            const ended = clock.monoNs();
            self.encode_ns += @intCast(@max(0, ended - began));
            profile.record(profile.threadOf(self.profiler, .encode), .encode, began, ended, profile.args(.{ its.leaves.len, n, 1 }));
        }
        try self.placeBuilt(n, encoded);
    }

    fn placeBuilt(self: *ParquetSink, n: usize, encoded: []const encoder.EncodedColumn) !void {
        const a = self.alloc();
        const wrapped = try a.alloc(Chunk, encoded.len);
        defer a.free(wrapped);
        for (encoded, wrapped) |enc, *dst| dst.* = .{ .built = enc };
        try self.place(n, wrapped, .encoded, .zpq);
        self.tile_rgs_encoded += 1;
    }

    /// Write a row group whose columns are built or copied. Everything that can fail without output is prepared
    /// before the first byte goes out, so failures leave no partial row group behind.
    fn place(self: *ParquetSink, n: usize, chunks: []Chunk, orders: copied.Emit.Orders, writer: copied.Emit.Writer) !void {
        const a = self.alloc();
        const fa = self.footerAllocator();
        const out_elems = try self.resolvedSchema();
        if (chunks.len != self.leaves.len) return error.SchemaMismatch;

        // 1. Prepare all chunks before emitting any bytes.
        for (chunks) |ch| switch (ch) {
            .copied => |c| try c.prepare(fa),
            .built => {},
        };
        try self.row_groups.ensureUnusedCapacity(a, 1);
        var cols = try std.ArrayList(schema.ColumnChunk).initCapacity(fa, chunks.len);

        // 2. Ensure header and write every chunk in file order.
        try self.ensureHeader();
        var out: SinkOut = .{ .sink = self };
        for (chunks, self.leaves) |ch, leaf| switch (ch) {
            .copied => |c| {
                const own = try c.write(fa, &out);
                if (own.bloom_out.len > 0) {
                    self.bloom_stats.written += 1;
                    self.bloom_stats.bytes += own.bloom_out.len;
                    if (c.bloom_built) self.bloom_stats.built += 1 else self.bloom_stats.carried += 1;
                }
                cols.appendAssumeCapacity(own);
            },
            .built => |enc| {
                const dest_pos: i64 = @intCast(self.bytes_written);
                try self.emitBytes(enc.bytes);
                var cm = enc.meta;
                cm.data_page_offset += dest_pos;
                if (cm.dictionary_page_offset) |*doff| doff.* += dest_pos;
                var tmp: [1]schema.ColumnChunk = .{.{
                    .file_path = null,
                    .file_offset = dest_pos,
                    .meta_data = cm,
                }};
                const cloned = try frame.cloneRowGroup(fa, &.{
                    .columns = std.ArrayList(schema.ColumnChunk).fromOwnedSlice(&tmp),
                    .total_byte_size = cm.total_uncompressed_size,
                    .num_rows = @intCast(n),
                });
                var own = cloned.columns.items[0];
                try page_index.attach(fa, &own, enc.pages, &out_elems[leaf.element]);
                if (enc.bloom.len > 0) {
                    own.bloom_out = enc.bloom;
                    self.bloom_stats.written += 1;
                    self.bloom_stats.bytes += own.bloom_out.len;
                    self.bloom_stats.built += 1;
                }
                cols.appendAssumeCapacity(own);
            },
        };

        switch (orders) {
            .encoded => try self.column_orders.noteEncoded(a, out_elems, self.leaves),
            .undeclared => try self.column_orders.noteUndeclared(a, out_elems, self.leaves),
            .declared => |ord| try self.column_orders.noteDeclared(a, out_elems, self.leaves, ord),
        }
        try self.noteWriter(writer);
        self.row_groups.appendAssumeCapacity(.{
            .columns = cols,
            .total_byte_size = fastpath.uncompressedBytes(cols.items),
            .num_rows = @intCast(n),
        });
        try self.filters.add(a, self.options.cuts, &out, self.row_groups.items);
        self.total_rows += @intCast(n);
    }

    fn abortFn(ctx: *anyopaque) void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        self.write_lock.lockUncancelable(futex_io);
        defer self.write_lock.unlock(futex_io);

        const had_output = self.dirty or self.bytes_written > 0;
        if (self.ext_target) |t| if (t.abort) |ab| ab(t.ctx);
        self.freeAttemptState();
        self.bytes_written = 0;
        self.total_rows = 0;
        self.header_written = false;
        self.raw_rgs_copied = 0;
        self.chunks_recompressed = 0;
        self.tile_rgs_encoded = 0;
        self.byte_copy = .{};
        self.bloom_stats = .{};
        self.committed = &.{};
        self.output_started_ns = 0;
        self.encode_ns = 0;
        self.sink_ns = 0;
        self.footer_ns = 0;
        self.codec_seen = null;
        self.codec_mixed = false;
        if (had_output) self.needs_reset = true;
    }

    fn commitFn(ctx: *anyopaque) anyerror!void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        self.write_lock.lockUncancelable(futex_io);
        defer self.write_lock.unlock(futex_io);
        try self.checkLayout();

        try self.flushCopied();
        try self.endRowGroup();
        const on = self.clocksOn();
        const began = if (on) clock.monoNs() else 0;
        try self.ensureHeader();
        var footer_buf_arena = std.heap.ArenaAllocator.init(self.alloc());
        defer footer_buf_arena.deinit();
        const out_elems = try self.resolvedSchema();
        const column_orders = try schema.finalizeOutputClaims(
            footer_buf_arena.allocator(),
            out_elems,
            self.leaves,
            self.row_groups.items,
            &self.column_orders,
            self.writer == .zpq,
        );

        var out: SinkOut = .{ .sink = self };
        try page_index.placeCarried(&out, self.row_groups.items);
        try self.filters.write(self.alloc(), &out, self.row_groups.items);

        {
            const fmd: schema.FileMetaData = .{
                .version = self.options.parquet_version.footer(),
                .schema = std.ArrayList(schema.SchemaElement).fromOwnedSlice(out_elems),
                .num_rows = self.total_rows,
                .created_by = switch (self.writer) {
                    .other => |name| name,
                    .nobody, .zpq => schema.ZPQ_CREATED_BY,
                },
                .row_groups = self.row_groups,
                .column_orders = column_orders,
            };
            var tw = thrift.Writer.init(footer_buf_arena.allocator());
            defer tw.deinit();
            try fmd.writeWithNotes(&tw, if (self.layout) |lay| lay.notes else "");
            var len_le: [4]u8 = undefined;
            std.mem.writeInt(u32, &len_le, std.math.cast(u32, tw.bytes().len) orelse return error.TooLarge, .little);
            try self.emitBytesKind(tw.bytes(), .footer_write);
            try self.emitBytesKind(&len_le, .footer_write);
            try self.emitBytesKind(&magic, .footer_write);
        }
        self.settleCodec();
        if (profile.enabled) if (self.profiler) |p| p.noteSinkEncode(self.encode_ns);

        if (self.ext_target == null) {
            self.committed = self.mem_buf.items;
        }
        // Release all attempt-charged memory before finalizing any external staged target,
        // so `commit` has full budget headroom and `budget.used == 0` on normal exit.
        self.freeAttemptState();
        if (self.ext_target) |t| if (t.commit) |cm| try cm(t.ctx);
        if (on) self.footer_ns = @intCast(@max(0, clock.monoNs() - began));
    }

    /// Add what was measured here to the summary of the run that wrote this file.
    pub fn addTo(self: *const ParquetSink, summary: *C.Summary) void {
        summary.encode_ns += self.encode_ns;
        summary.sink_ns += self.sink_ns;
        summary.footer_ns = self.footer_ns;
        summary.scan_ns -|= self.footer_ns;
    }
};

pub const SinkOut = struct {
    sink: *ParquetSink,
    stamp: ?frame.RawRowGroup.Stamp = null,

    pub fn setStamp(self: *SinkOut, s: ?frame.RawRowGroup.Stamp) void {
        self.stamp = s;
    }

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

    pub fn copyRange(self: *SinkOut, fd: ?std.posix.fd_t, offset: u64, data: []const u8) !usize {
        var taken: usize = 0;
        if (fd) |f| if (self.sink.ext_target) |t| if (t.copy_range) |copy_fn| {
            self.sink.stampOutput();
            const on = self.sink.clocksOn();
            const began = if (on) clock.monoNs() else 0;
            self.sink.dirty = true;
            taken = try copy_fn(t.ctx, f, offset, data.len, self.stamp);
            std.debug.assert(taken <= data.len);
            self.sink.bytes_written += taken;
            if (on) {
                const ended = clock.monoNs();
                self.sink.sink_ns += @intCast(@max(0, ended - began));
                profile.record(profile.threadOf(self.sink.profiler, .writer), .copy_rg, began, ended, profile.args(.{taken}));
            }
        };
        if (taken < data.len) try self.sink.emitBytes(data[taken..]);
        return taken;
    }
};

const storageMatchesField = copied.storageMatchesField;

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
        .float_list => false,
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
    how: How,
) !Layout {
    std.debug.assert(sources.len == out_schema.len);
    var build: Build = .{
        .arena = arena,
        .out_schema = out_schema,
        .sources = sources,
        .plain_copy = how.plain_copy,
        .keep_list_shape = how.keep_list_shape,
    };
    const all = shape orelse flat: {
        const all = try arena.alloc(C.Bound.Shape, out_schema.len);
        for (all, out_schema, 0..) |*one, field, slot|
            one.* = .{ .name = field.name, .is = .{ .column = .{ .slot = slot, .nullable = field.nullable } } };
        break :flat all;
    };
    var root_children: usize = 0;
    for (all) |one| root_children += if (one.is == .avg_state) 2 else 1;
    try build.elements.append(arena, groupElement(how.root_name, null, root_children));
    for (all) |one| _ = try build.add(one);
    const elements = build.elements.items;
    if (!how.keep_ids or try repeatsAnId(arena, elements)) for (elements) |*element| {
        element.field_id = null;
    };
    return .{
        .elements = elements,
        .leaves = build.leaves.items,
        .coalesce = how.plain_copy,
        .plain_copy = how.plain_copy,
        .single_source_copy = how.single_source_copy,
        .duplicate_column = try flat_names.firstDuplicate(arena, shape),
    };
}

pub const How = struct {
    plain_copy: bool = true,
    single_source_copy: bool = true,
    keep_list_shape: bool = false,
    root_name: []const u8 = "schema",
    /// Whether columns and groups may keep the field IDs they have in `sources`. If one would be there twice, none stays:
    /// whoever reads by ID would get one column's values as another's.
    keep_ids: bool = true,
};

fn repeatsAnId(arena: Allocator, elements: []const Element) !bool {
    var seen: std.AutoHashMapUnmanaged(i32, void) = .empty;
    for (elements) |element| if (element.field_id) |id| {
        if ((try seen.getOrPut(arena, id)).found_existing) return true;
    };
    return false;
}

/// For an answer none of whose columns come from a file.
fn flatLayout(arena: Allocator, out_schema: C.Schema) !Layout {
    const none = try arena.alloc([]const Element, out_schema.len);
    @memset(none, &.{});
    return buildLayout(arena, out_schema, null, none, .{});
}

const Build = struct {
    arena: Allocator,
    out_schema: C.Schema,
    sources: []const []const Element,
    plain_copy: bool = false,
    keep_list_shape: bool = false,
    elements: std.ArrayList(schema.SchemaElement) = .empty,
    leaves: std.ArrayList(Layout.Leaf) = .empty,
    path: std.ArrayList([]const u8) = .empty,
    around: std.ArrayList(usize) = .empty,

    const Added = struct {
        /// The slot of its first column.
        first: usize,
        /// Whether it has everything that its file has of it.
        whole: bool = true,
        /// Whether it can have several values and lost all of its fields but one. In a LIST with several fields such a
        /// group is what the list has. With one it's how a list holds that field, and only the field would be in it.
        one_left: bool = false,
    };

    fn add(b: *Build, one: C.Bound.Shape) !Added {
        try b.path.append(b.arena, one.name);
        defer _ = b.path.pop();
        switch (one.is) {
            .column => |column| {
                if (column.slot >= b.out_schema.len) return error.BadColumn;
                var field = b.out_schema[column.slot];
                field.name = one.name;
                field.nullable = column.nullable;
                const own = b.sources[column.slot];
                const repeated = isRepeated(own);
                if (field.meaning == .float_list) {
                    const start = b.path.items.len;
                    defer b.path.shrinkRetainingCapacity(start);
                    var leaf_e: schema.SchemaElement = undefined;
                    if (own.len > 1 and (b.plain_copy or (b.keep_list_shape and isList(&own[0])))) {
                        for (own[0 .. own.len - 1], 0..) |src_e, k| {
                            var e = src_e;
                            if (k == 0) e.name = one.name else try b.path.append(b.arena, e.name);
                            if (src_e.logical_type_raw.len > 0)
                                e.logical_type_raw = try b.arena.dupe(u8, src_e.logical_type_raw);
                            try b.elements.append(b.arena, e);
                        }
                        leaf_e = own[own.len - 1];
                        if (leaf_e.logical_type_raw.len > 0)
                            leaf_e.logical_type_raw = try b.arena.dupe(u8, leaf_e.logical_type_raw);
                        try b.path.append(b.arena, leaf_e.name);
                    } else {
                        var top = groupElement(one.name, if (field.nullable) .OPTIONAL else .REQUIRED, 1);
                        top.converted_type = .LIST;
                        // Re-encoded FINITE_VECTOR(n) writes as LIST: PyArrow refuses it on groups and DuckDB needs CT.
                        top.logical_type = .{ .LIST = .{} };
                        var mid = groupElement("list", .REPEATED, 1);
                        leaf_e = buildSchemaElement(.{
                            .name = "element",
                            .meaning = .{ .float = field.meaning.float_list },
                            .nullable = true,
                        });
                        if (own.len > 1) top.field_id = own[0].field_id;
                        if (own.len == 3) {
                            mid.field_id = own[1].field_id;
                            leaf_e.field_id = own[2].field_id;
                        }
                        try b.elements.appendSlice(b.arena, &.{ top, mid });
                        try b.path.appendSlice(b.arena, &.{ "list", "element" });
                    }
                    try b.leaves.append(b.arena, .{
                        .slot = column.slot,
                        .element = b.elements.items.len,
                        .path = try b.arena.dupe([]const u8, b.path.items),
                        .around = try b.arena.dupe(usize, b.around.items),
                        .nullable = field.nullable,
                        .repeated = true,
                    });
                    try b.elements.append(b.arena, leaf_e);
                    return .{ .first = column.slot };
                }
                try b.leaves.append(b.arena, .{
                    .slot = column.slot,
                    .element = b.elements.items.len,
                    .path = try b.arena.dupe([]const u8, b.path.items),
                    .around = try b.arena.dupe(usize, b.around.items),
                    .nullable = field.nullable or field.meaning == .null_only,
                    .repeated = repeated,
                });
                var element = if (repeated) own[own.len - 1] else try elementOf(b.arena, field, own, b.plain_copy);
                element.name = one.name;
                try b.elements.append(b.arena, element);
                return .{ .first = column.slot };
            },
            .avg_state => |as| {
                const sum_field, const count_field = try one.pair(b.arena);
                try b.leaves.append(b.arena, .{
                    .slot = as.sum,
                    .element = b.elements.items.len,
                    .path = try b.arena.dupe([]const u8, &.{sum_field.name}),
                    .around = try b.arena.dupe(usize, b.around.items),
                    .nullable = true,
                    .avg_decimal_scale = as.decimal_scale,
                });
                try b.elements.append(b.arena, buildSchemaElement(sum_field));
                try b.leaves.append(b.arena, .{
                    .slot = as.count,
                    .element = b.elements.items.len,
                    .path = try b.arena.dupe([]const u8, &.{count_field.name}),
                    .around = try b.arena.dupe(usize, b.around.items),
                    .nullable = false,
                });
                try b.elements.append(b.arena, buildSchemaElement(count_field));
                return .{ .first = as.sum };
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
                var added: Added = undefined;
                var list_stays = true;
                for (group.fields, 0..) |field, n| {
                    const inside = try b.add(field);
                    if (n == 0) added = .{ .first = inside.first };
                    if (!inside.whole) added.whole = false;
                    if (inside.one_left) list_stays = false;
                }
                // What else its file says of the group.
                const own = b.sources[added.first];
                if (own.len > b.path.items.len) {
                    var e = own[b.path.items.len - 1];
                    e.name = one.name;
                    if (e.num_children != @as(i32, @intCast(group.fields.len))) {
                        added.whole = false;
                        added.one_left = e.repetition_type == .REPEATED and group.fields.len == 1;
                    }
                    // A MAP without its values, or a VARIANT without its metadata, is none. A LIST may have anything in it.
                    if (!added.whole and !(isList(&e) and list_stays)) {
                        e.converted_type = null;
                        e.logical_type = null;
                        e.logical_type_raw = "";
                    }
                    // In a LIST or MAP nobody asked which groups can be missing.
                    if (!isRepeated(own)) e.repetition_type = how;
                    e.num_children = @intCast(group.fields.len);
                    b.elements.items[at] = e;
                }
                return added;
            },
        }
    }
};

/// Whether a column of a file can have several values in a row. `own` has it and what is around it.
fn isRepeated(own: []const Element) bool {
    for (own) |e| if (e.repetition_type == .REPEATED) return true;
    return false;
}

fn isList(e: *const Element) bool {
    if (e.effectiveLogicalType()) |logical| return logical == .LIST;
    return e.converted_type == .LIST;
}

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

fn elementOf(arena: Allocator, field: C.Field, own: []const Element, plain_copy: bool) !schema.SchemaElement {
    if (own.len == 0) return buildSchemaElement(field);
    const src = own[own.len - 1];
    const enc_ok = canEncodeAs(&src, field) or (plain_copy and field.meaning == .int96);
    if (!storageMatchesField(&src, field) or !enc_ok) {
        var e = buildSchemaElement(field);
        e.field_id = src.field_id;
        return e;
    }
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
            if (b.always_base64) {
                e.converted_type = .BSON;
                e.logical_type = .{ .BSON = .{} };
            }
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
        .float_list => e.type = .BYTE_ARRAY,
        .date => {
            e.type = .INT32;
            e.converted_type = .DATE;
            e.logical_type = .{ .DATE = .{} };
        },
        .time => |cl| {
            e.type = if (cl.unit == .millis) .INT32 else .INT64;
            e.logical_type = .{ .TIME = .{ .isAdjustedToUTC = cl.utc, .unit = timeUnit(cl.unit) } };
            e.converted_type = switch (cl.unit) {
                .millis => .TIME_MILLIS,
                .micros => .TIME_MICROS,
                .nanos => null,
            };
        },
        .timestamp => |cl| {
            e.type = .INT64;
            e.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = cl.utc, .unit = timeUnit(cl.unit) } };
            // Legacy compatibility: annotate millisecond and microsecond timestamps with TIMESTAMP_MILLIS /
            // TIMESTAMP_MICROS for both local and UTC columns so older readers recognize them.
            e.converted_type = switch (cl.unit) {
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

/// A full-size synchronous-loan frame is never retained.
fn notRetained(_: C.Frame, _: Allocator) !C.Frame {
    return error.UnexpectedRetain;
}

fn retainTestFrame(f: C.Frame, a: Allocator) !C.Frame {
    const raw: *const frame.RawRowGroup = @ptrCast(@alignCast(f.metadata orelse return error.MissingFrameMetadata));
    const kept_bytes = if (f.bytes.len > 0) try a.dupe(u8, f.bytes) else &.{};
    const own = try a.create(frame.RawRowGroup);
    own.* = try raw.cloneWithSpan(a, f.bytes, kept_bytes);
    var kept = f;
    kept.metadata = own;
    kept.bytes = kept_bytes;
    return kept;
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
            .retain = retainTestFrame,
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
    ps.options.cuts.rows = 4;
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
    ps.options.cuts.rows = 4;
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
    try std.testing.expectError(error.SchemaMismatch, s.write(s.ctx, .{ .tile = .{
        .columns = &.{.{ .valid = &.{0}, .data = .{ .int = &vals } }},
        .len = 1,
    } }));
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
        ps.options.cuts.rows = 4;
        const s = ps.sink();

        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        try t.expectEqual(@as(usize, 0), dst.buf.items.len); // no PAR1 written in begin!

        const f1 = try makeFrameForRg(src_bytes, &src_meta, 1);
        var o1 = f1.offer;
        o1.frame.retain = notRetained;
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
        ps.options.cuts.rows = 2; // force flush every 2 rows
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
        ps.options.cuts.rows = 2;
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

test "parquet output: a file is the same however its rows come and however much memory there is" {
    const t = std.testing;
    const ledger = @import("../../core/ledger.zig");
    const Memory = struct {
        bytes: std.ArrayList(u8) = .empty,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.bytes.appendSlice(t.allocator, bytes);
        }
    };
    const count = 20_000;
    const out_schema = [_]C.Field{
        .{ .name = "n", .meaning = .{ .int = .{ .bits = 32 } }, .nullable = false },
        .{ .name = "s", .meaning = .text, .nullable = true },
        .{ .name = "b", .meaning = .boolean, .nullable = true },
        .{ .name = "d", .meaning = .{ .decimal = .{ .precision = 30, .scale = 2 } }, .nullable = true },
    };
    const Way = struct {
        const Form = enum {
            plain,
            codes,
            /// Each tile has its texts in another order, in the memory of the one before.
            turning,
            /// Some tiles in codes and some not, and the first one is.
            mixed,
        };

        const Texts = struct {
            /// How often the Bloom filter that was asked for may be wrong.
            filter: ?f64 = null,
            words: *const [7]C.Text = &words_,
            /// How many rows in a row have the same text.
            run: usize = 1,
            nulls: bool = true,
        };

        /// Every other row, of `rows` in each tile.
        fn file(a: Allocator, cuts: Cuts, lease: usize, rows: usize, form: Form, in: Texts) !struct { bytes: []const u8, peak: usize } {
            var budget: ledger.SharedBudget = .{ .limit = std.math.maxInt(usize) };
            var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
            var target: Memory = .{};
            defer target.bytes.deinit(t.allocator);
            var ps = ParquetSink.initTarget(&out_schema, null, .{ .ctx = &target, .write = Memory.write });
            defer ps.deinit();
            ps.options.cuts = cuts;
            ps.options.bloom_fpp = &.{ null, in.filter };
            const s = ps.sink();
            try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = lease });

            var from: usize = 0;
            var turned: [words_.len]C.Text = undefined;
            while (from < count) : (from += rows) {
                const len = @min(rows, count - from);
                const turn = if (form == .turning) from / rows % words_.len else 0;
                for (&turned, 0..) |*to, i| to.* = in.words[(i + turn) % words_.len];
                const words = (len + 63) / 64;
                const keep = try a.alloc(u64, words);
                @memset(keep, 0);
                const valid = try a.alloc(u64, words);
                @memset(valid, 0);
                const n = try a.alloc(i64, len);
                const text = try a.alloc(C.Text, len);
                const codes = try a.alloc(u32, len);
                const flags = try a.alloc(bool, len);
                const wide = try a.alloc(i128, len);
                for (0..len) |lane| {
                    const row = from + lane;
                    const bit = @as(u64, 1) << @intCast(lane % 64);
                    if (row % 2 == 0) keep[lane / 64] |= bit;
                    const there = row % 5 != 0 or !in.nulls;
                    if (there) valid[lane / 64] |= bit;
                    // What is left out may be anything.
                    n[lane] = if (row % 2 == 0) @intCast(row * 7919) else std.math.maxInt(i64);
                    const word = row / in.run % words_.len;
                    text[lane] = in.words[word];
                    codes[lane] = if (row % 2 == 0 and there) @intCast((word + words_.len - turn) % words_.len) else 999;
                    flags[lane] = row % 3 == 0;
                    wide[lane] = @as(i128, @intCast(row)) << 60;
                }
                const by_row = form == .plain or (form == .mixed and from / rows % 3 == 2);
                const texts: C.Column = .{ .valid = valid, .data = if (by_row)
                    .{ .bytes = text }
                else
                    .{ .dictionary = .{ .values = .{ .bytes = &turned }, .codes = codes, .id = 7 } } };
                try s.write(s.ctx, .{ .tile = .{ .len = len, .keep = keep, .columns = &.{
                    .{ .data = .{ .int = n } },
                    texts,
                    .{ .valid = valid, .data = .{ .boolean = flags } },
                    .{ .valid = valid, .data = .{ .wide = wide } },
                } } });
            }
            try s.commit(s.ctx);
            try t.expectEqual(0, budget.used.load(.monotonic));
            return .{ .bytes = try a.dupe(u8, target.bytes.items), .peak = budget.peak.load(.monotonic) };
        }

        const words_ = [_]C.Text{ "a", "", "and a longer one", "bc", "déjà", "x", "yy" };

        /// Where the row groups should end: with the row that makes them full.
        fn ends(a: Allocator, cuts: Cuts) ![]const i64 {
            var groups: std.ArrayList(i64) = .empty;
            var rows: usize = 0;
            var bits: u64 = 0;
            for (0..count) |row| {
                if (row % 2 != 0) continue;
                rows += 1;
                bits += 32;
                if (row % 5 != 0) bits += 8 * (4 + words_[row % words_.len].len) + 1 + 8 * 16;
                if (rows < cuts.rows and bits < 8 * cuts.bytes) continue;
                try groups.append(a, @intCast(rows));
                rows = 0;
                bits = 0;
            }
            if (rows > 0) try groups.append(a, @intCast(rows));
            return groups.items;
        }
    };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]Cuts{
        .{},
        .{ .rows = 1500 },
        .{ .rows = 1024, .bytes = 1 << 20 },
        .{ .bytes = 40_000 },
        .{ .rows = 700, .bytes = 20_000 },
        .{ .rows = 1 },
        .{ .bytes = 1 },
    }) |cuts| {
        const small = cuts.rows == 1 or cuts.bytes == 1;
        const first = try Way.file(a, cuts, 64 << 10, 1024, .plain, .{});
        var meta = try metadata.open(t.allocator, first.bytes);
        defer meta.deinit(t.allocator);
        const ends = try Way.ends(a, cuts);
        try t.expectEqual(ends.len, meta.row_groups.items.len);
        for (ends, meta.row_groups.items) |rows, group| {
            try t.expectEqual(rows, group.num_rows);
            // Whoever reads it finds its pages, and may go by its bounds.
            for (group.columns.items) |chunk| {
                try t.expect(chunk.offset_index_offset.? > 0 and chunk.offset_index_length.? > 0);
                if (chunk.meta_data.?.statistics.?.min_value != null) try t.expect(chunk.column_index_length.? > 0);
            }
        }
        try t.expectEqualSlices(i16, &@as([4]i16, @splat(schema.COLUMN_ORDER_TYPE_DEFINED)), meta.column_orders.?.items);
        for (if (small) &[_]usize{4096} else &[_]usize{ 1, 3, 64, 704, 4096, count }) |rows| for (std.enums.values(Way.Form)) |form| {
            const again = try Way.file(a, cuts, 1 << 30, rows, form, .{});
            try t.expectEqualSlices(u8, first.bytes, again.bytes);
        };
    }
    // A Bloom filter that was asked for has the texts of its row group and no others: neither one that stands for NULL,
    // nor one of a tile whose later rows are in the next group.
    const words = [_]C.Text{ "a", "zz", "and a longer one", "bc", "déjà", "x", "yy" };
    for ([_]struct { Cuts, Way.Texts }{
        .{ .{}, .{ .filter = 0.01, .words = &words } },
        .{ .{ .bytes = 3000 }, .{ .filter = 0.01, .words = &words, .run = 400, .nulls = false } },
    }) |case| {
        const first = try Way.file(a, case[0], 64 << 10, 1024, .plain, case[1]);
        for ([_]usize{ 1, 64, 1024, count }) |rows| for (std.enums.values(Way.Form)) |form| {
            const again = try Way.file(a, case[0], 1 << 30, rows, form, case[1]);
            try t.expectEqualSlices(u8, first.bytes, again.bytes);
        };
    }
}

test "parquet output: a long text is held three times at most, as it came, as its page and compressed" {
    const t = std.testing;
    const ledger = @import("../../core/ledger.zig");
    const Memory = struct {
        bytes: std.ArrayList(u8) = .empty,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try self.bytes.appendSlice(t.allocator, bytes);
        }
    };
    const long = 8 << 20;
    const out_schema = [_]C.Field{.{ .name = "s", .meaning = .text, .nullable = true }};
    const text = try t.allocator.alloc(u8, long);
    defer t.allocator.free(text);
    var random: std.Random.DefaultPrng = .init(8);
    for (text) |*c| c.* = 0x20 + @as(u8, random.random().int(u6)); // half of it can't be compressed away
    for ([_]?schema.CompressionCodec{ null, .UNCOMPRESSED, .ZSTD, .LZ4_RAW }) |codec| {
        var budget: ledger.SharedBudget = .{ .limit = 3 * long + long / 8 };
        var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
        var target: Memory = .{};
        defer target.bytes.deinit(t.allocator);
        var ps = ParquetSink.initTarget(&out_schema, null, .{ .ctx = &target, .write = Memory.write });
        defer ps.deinit();
        ps.options = .{ .codec = codec, .cuts = .{ .bytes = long / 2 } };
        const s = ps.sink();
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        try s.write(s.ctx, .{ .tile = .{ .len = 4, .columns = &.{.{
            .valid = &.{0b1011},
            .data = .{ .bytes = &.{ "a", text, "", "b" } },
        }} } });
        try s.commit(s.ctx);
        try t.expectEqual(0, budget.used.load(.monotonic));
        var meta = try metadata.open(t.allocator, target.bytes.items);
        defer meta.deinit(t.allocator);
        try t.expectEqual(2, meta.row_groups.items.len);
        try t.expectEqual(4, meta.num_rows);
    }
}

test "parquet output: a row group is made in the memory of the one before" {
    const t = std.testing;
    const n = 1 << 14;
    const ids = try t.allocator.alloc(i64, n);
    defer t.allocator.free(ids);
    const texts = try t.allocator.alloc([]const u8, n);
    defer t.allocator.free(texts);
    for (ids, texts, 0..) |*id, *text, i| {
        id.* = @intCast(i * 7919 % 1_000_003);
        text.* = "a text of some length, the same in each row"[0 .. 20 + i % 20];
    }
    const out_schema = [_]C.Field{ .{ .name = "id", .meaning = .int64 }, .{ .name = "s", .meaning = .text } };
    // With little memory nothing is kept, and each row group takes as much as the first.
    for ([_]usize{ 1 << 30, 1 << 20 }) |bytes| {
        const ps = try ParquetSink.init(t.allocator, &out_schema, null);
        defer ps.deinit();
        ps.options.cuts.rows = n;
        const s = ps.sink();
        var counted: std.testing.FailingAllocator = .init(t.allocator, .{});
        try s.begin.?(s.ctx, .{ .allocator = counted.allocator(), .bytes = bytes });
        var taken: [4]usize = undefined;
        for (&taken) |*own| {
            const before = counted.allocated_bytes;
            try s.write(s.ctx, .{ .tile = .{ .len = n, .columns = &.{ .{ .data = .{ .int = ids } }, .{ .data = .{ .bytes = texts } } } } });
            own.* = counted.allocated_bytes - before;
        }
        errdefer std.debug.print("{any} bytes with {d}\n", .{ taken, bytes });
        if (bytes == 1 << 30) try t.expect(taken[3] < taken[0] / 20) else try t.expect(taken[3] > taken[0] / 2);
        try s.commit(s.ctx);
        try t.expectEqual(4, ps.tile_rgs_encoded);
        try t.expectEqual(counted.allocated_bytes, counted.freed_bytes);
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

test "parquet output: a file of nothing but copies keeps the name of its writer, and its old kind of bounds" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const out_schema = [_]C.Field{ .{ .name = "rg_id", .meaning = .int64 }, .{ .name = "tag", .meaning = .text, .nullable = true } };
    const source = try makeTestParquet3Rgs(a, &out_schema);
    const tile: C.Tile = .{ .len = 1, .columns = &.{ .{ .data = .{ .int = &.{7} } }, .{ .data = .{ .bytes = &.{"x"} } } } };
    const one = "parquet-mr version 1.10.1 (build abc)";
    const another = "parquet-cpp version 1.5.1-SNAPSHOT";
    for ([_]struct { copied: []const ?[]const u8, tile: bool = false, name: ?[]const u8, bounds: bool }{
        .{ .copied = &.{ one, one }, .name = one, .bounds = true },
        .{ .copied = &.{ null, null }, .name = null, .bounds = true },
        .{ .copied = &.{ one, another }, .name = schema.ZPQ_CREATED_BY, .bounds = false },
        .{ .copied = &.{ null, one, one }, .name = schema.ZPQ_CREATED_BY, .bounds = false },
        .{ .copied = &.{one}, .tile = true, .name = schema.ZPQ_CREATED_BY, .bounds = false },
        .{ .copied = &.{}, .name = schema.ZPQ_CREATED_BY, .bounds = false },
    }) |case| {
        const ps = try ParquetSink.init(t.allocator, &out_schema, null);
        defer ps.deinit();
        ps.options.cuts.rows = 4;
        const s = ps.sink();
        for (0..2) |_| { // the second time after an attempt that was given up
            s.abort(s.ctx);
            for (case.copied, 0..) |name, i| {
                const meta = try a.create(schema.FileMetaData);
                meta.* = try metadata.open(a, source);
                meta.created_by = name;
                meta.row_groups.items[i].columns.items[0].meta_data.?.statistics = .{ .min = &@as([8]u8, @splat(0)), .max = &@as([8]u8, @splat(1)) };
                const f = try makeFrameForRg(source, meta, i);
                var offer = f.offer;
                offer.frame.metadata = &f.desc;
                try s.write(s.ctx, offer);
            }
            if (case.tile) try s.write(s.ctx, .{ .tile = tile });
        }
        try s.commit(s.ctx);
        const got = try metadata.open(a, ps.committed);
        try t.expectEqual(case.copied.len + @intFromBool(case.tile), got.row_groups.items.len);
        if (case.name) |name| try t.expectEqualStrings(name, got.created_by.?) else try t.expectEqual(null, got.created_by);
        for (got.row_groups.items[0..case.copied.len], case.copied) |group, src_name| {
            const st = group.columns.items[0].meta_data.?.statistics;
            if (case.name != null and std.mem.eql(u8, case.name.?, schema.ZPQ_CREATED_BY) and
                (src_name == null or !std.mem.eql(u8, src_name.?, one)))
            {
                try t.expect(st == null);
            } else {
                const bounds = st.?;
                try t.expectEqual(case.bounds, bounds.min != null and bounds.max != null);
            }
        }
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

test "parquet: avg_state shape writes DECIMAL(38, s) and fails DecimalOverflow before writing header" {
    const t = std.testing;
    const a = t.allocator;
    const out_schema = [_]C.Field{
        .{ .name = "__sum", .meaning = .{ .binary = .{ .fixed_len = 24 } }, .nullable = true },
        .{ .name = "__count", .meaning = C.Meaning.int64, .nullable = false },
    };
    const shape = [_]C.Bound.Shape{
        .{ .name = "st", .is = .{ .avg_state = .{ .sum = 0, .count = 1, .decimal_scale = 2 } } },
    };
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const layout = try buildLayout(arena.allocator(), &out_schema, &shape, &.{ &.{}, &.{} }, .{ .plain_copy = false });
    try t.expectEqual(@as(usize, 3), layout.elements.len);
    try t.expectEqualStrings("st__sum", layout.elements[1].name);
    try t.expectEqual(@as(?i32, 38), layout.elements[1].precision);
    try t.expectEqual(@as(?i32, 2), layout.elements[1].scale);
    try t.expectEqual(schema.FieldRepetitionType.OPTIONAL, layout.elements[1].repetition_type.?);
    try t.expectEqualStrings("st__count", layout.elements[2].name);
    try t.expectEqual(schema.Type.INT64, layout.elements[2].type.?);
    try t.expectEqual(schema.FieldRepetitionType.REQUIRED, layout.elements[2].repetition_type.?);

    var ok_buf: [24]u8 = undefined;
    dec_sum.writeI192Le(&ok_buf, 12345);
    var big_buf: [24]u8 = undefined;
    dec_sum.writeI192Le(&big_buf, 309_999_999_999_999_999_999_999_999_999_999_999_999);
    const cnts = [_]i64{ 2, 0 };
    const v1 = [_]u64{0b01};

    // Valid value succeeds.
    {
        const ps = try ParquetSink.init(a, &out_schema, layout);
        defer ps.deinit();
        const s = ps.sink();
        const ok_sums = [_]C.Text{ &ok_buf, "" };
        try s.write(s.ctx, .{ .tile = .{ .len = 2, .columns = &.{
            .{ .valid = &v1, .data = .{ .bytes = &ok_sums } },
            .{ .data = .{ .int = &cnts } },
        } } });
        try s.commit(s.ctx);
        var dm = try metadata.open(a, ps.committed);
        defer dm.deinit(a);
        try t.expectEqual(@as(i64, 2), dm.num_rows);
    }

    // 39-digit value fails with DecimalOverflow and zero bytes written.
    {
        const ps = try ParquetSink.init(a, &out_schema, layout);
        defer ps.deinit();
        const s = ps.sink();
        const big_sums = [_]C.Text{ &big_buf, "" };
        try t.expectError(error.DecimalOverflow, s.write(s.ctx, .{ .tile = .{ .len = 2, .columns = &.{
            .{ .valid = &v1, .data = .{ .bytes = &big_sums } },
            .{ .data = .{ .int = &cnts } },
        } } }));
        try t.expectEqual(@as(usize, 0), ps.bytes_written);
    }
}

test "parquet: avg_state expanded name collision refuses before writing header" {
    const t = std.testing;
    const a = t.allocator;
    const out_schema = [_]C.Field{
        .{ .name = "__sum", .meaning = C.Meaning.float64, .nullable = true },
        .{ .name = "__count", .meaning = C.Meaning.int64, .nullable = false },
        .{ .name = "a__count", .meaning = C.Meaning.int64, .nullable = false },
    };
    const shape = [_]C.Bound.Shape{
        .{ .name = "a", .is = .{ .avg_state = .{ .sum = 0, .count = 1, .decimal_scale = null } } },
        .{ .name = "a__count", .is = .{ .column = .{ .slot = 2, .nullable = false } } },
    };
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const layout = try buildLayout(arena.allocator(), &out_schema, &shape, &.{ &.{}, &.{}, &.{} }, .{ .plain_copy = false });
    try t.expectEqualStrings("a__count", layout.duplicate_column.?);
    const ps = try ParquetSink.init(a, &out_schema, layout);
    defer ps.deinit();
    var diag: Diag = .{};
    ps.diag = &diag;
    const s = ps.sink();
    try t.expectError(error.DuplicateOutputColumn, s.commit(s.ctx));
    try t.expectEqualStrings("a__count", diag.column.get());
    try t.expectEqual(@as(usize, 0), ps.committed.len);
}

test "BloomSpec.parse: a column, optionally with a probability" {
    try std.testing.expectEqualDeep(BloomSpec{ .column = "id" }, try BloomSpec.parse("id"));
    try std.testing.expectEqualDeep(BloomSpec{ .column = "id", .fpp = 0.05 }, try BloomSpec.parse(" id:0.05 "));
    // A suffix that is no number belongs to the name.
    try std.testing.expectEqualDeep(BloomSpec{ .column = "a:b" }, try BloomSpec.parse("a:b"));
    for ([_][]const u8{ "", "id:0", "id:1", "id:-0.1", "id:1.5", ":0.1" }) |bad| {
        try std.testing.expectError(error.BadBloomFilter, BloomSpec.parse(bad));
    }
}

test "parquet output: BloomStats, held filters are charged, and resolveBlooms refusals" {
    const t = std.testing;
    const a = t.allocator;
    const ledger = @import("../../core/ledger.zig");

    // 1. resolveBlooms: exact + case-insensitive match, unknown column, and unsupported types.
    {
        var arena_state = std.heap.ArenaAllocator.init(a);
        defer arena_state.deinit();
        const aa = arena_state.allocator();
        const elems = [_]schema.SchemaElement{
            .{
                .type = null,
                .type_length = null,
                .repetition_type = null,
                .name = "schema",
                .num_children = 6,
                .scale = null,
                .precision = null,
                .field_id = null,
            },
            .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null },
            .{ .type = .BOOLEAN, .type_length = null, .repetition_type = .REQUIRED, .name = "flag", .num_children = null, .scale = null, .precision = null, .field_id = null },
            .{ .type = .INT96, .type_length = null, .repetition_type = .OPTIONAL, .name = "ts", .num_children = null, .scale = null, .precision = null, .field_id = null },
            .{ .type = .FIXED_LEN_BYTE_ARRAY, .type_length = 16, .repetition_type = .OPTIONAL, .name = "d38", .num_children = null, .logical_type = .{ .DECIMAL = .{ .scale = 10, .precision = 38 } }, .scale = null, .precision = null, .field_id = null },
            .{ .type = .INT64, .type_length = null, .repetition_type = .REPEATED, .name = "items", .num_children = null, .scale = null, .precision = null, .field_id = null },
            .{
                .type = .FLOAT,
                .type_length = null,
                .repetition_type = .OPTIONAL,
                .name = "element",
                .num_children = null,
                .scale = null,
                .precision = null,
                .field_id = null,
            },
        };
        const leaves = [_]Layout.Leaf{
            .{ .slot = 0, .element = 1, .path = &.{"id"}, .nullable = false },
            .{ .slot = 1, .element = 2, .path = &.{"flag"}, .nullable = false },
            .{ .slot = 2, .element = 3, .path = &.{"ts"}, .nullable = true },
            .{ .slot = 3, .element = 4, .path = &.{"d38"}, .nullable = true },
            .{ .slot = 4, .element = 5, .path = &.{"items"}, .nullable = true, .repeated = true },
            .{ .slot = 5, .element = 6, .path = &.{ "emb", "list", "element" }, .nullable = true, .repeated = true },
        };
        const lay: Layout = .{ .elements = &elems, .leaves = &leaves };
        const fake_schema = [_]C.Field{
            .{ .name = "id", .meaning = .{ .int = .{} }, .nullable = false },
            .{ .name = "flag", .meaning = .boolean, .nullable = false },
            .{ .name = "ts", .meaning = .int96, .nullable = true },
            .{ .name = "d38", .meaning = .{ .decimal = .{ .precision = 38, .scale = 10 } }, .nullable = true },
            .{ .name = "items", .meaning = .{ .int = .{} }, .nullable = true },
            .{ .name = "emb", .meaning = .{ .float_list = .f32 }, .nullable = true },
        };

        const Spec = struct { column: []const u8, fpp: f64 = 0.01 };
        var diag: Diag = .{};
        const ok = try resolveBlooms(aa, &fake_schema, lay, &[_]Spec{.{ .column = "ID", .fpp = 0.05 }}, &diag);
        try t.expectEqual(@as(?f64, 0.05), ok[0]);
        for (ok[1..]) |v| try t.expectEqual(@as(?f64, null), v);

        try t.expectError(error.UnknownColumn, resolveBlooms(aa, &fake_schema, lay, &[_]Spec{.{ .column = "missing" }}, &diag));
        for ([_][]const u8{ "flag", "ts", "d38", "items", "emb", "EMB", "emb.list.element" }) |bad| {
            try t.expectError(error.BloomFilterUnsupportedColumn, resolveBlooms(aa, &fake_schema, lay, &[_]Spec{.{ .column = bad }}, &diag));
        }
    }

    // 2. Bloom filters that are held count against the budget, and are let go of across abort -> begin.
    {
        const out_schema = [_]C.Field{
            .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = false },
            .{ .name = "tag", .meaning = .text, .nullable = false },
        };
        var ks: [256]i64 = undefined;
        var tags: [256][]const u8 = undefined;
        const tag_pool = [_][]const u8{ "alpha", "beta", "gamma", "delta" };
        for (&ks, &tags, 0..) |*k, *tag, i| {
            k.* = @intCast(i % 4);
            tag.* = tag_pool[i % 4];
        }
        const tile: C.Tile = .{
            .len = ks.len,
            .columns = &.{
                .{ .data = .{ .int = &ks } },
                .{ .data = .{ .bytes = &tags } },
            },
        };

        const SinkBuf = struct {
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

        var out_buf: SinkBuf = .{};
        defer out_buf.bytes.deinit(a);
        var budget: ledger.SharedBudget = .{ .limit = 4 * 1024 * 1024 };
        var charged: ledger.Charged = .{ .child = a, .budget = &budget };

        var ps = ParquetSink.initTarget(&out_schema, null, .{
            .ctx = &out_buf,
            .write = SinkBuf.write,
            .reset = SinkBuf.reset,
        });
        defer ps.deinit();
        ps.options.cuts.rows = 128;
        ps.options.dictionary_bloom = true;
        const s = ps.sink();

        // Attempt 0: write 2 RGs (256 rows) so filters are held, then abort.
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        try s.write(s.ctx, .{ .tile = tile });
        try t.expect(ps.bloom_stats.written > 0);
        try t.expectEqual(ps.bloom_stats.written, ps.bloom_stats.built);
        try t.expectEqual(@as(usize, 0), ps.bloom_stats.carried);
        try t.expectEqual(ps.bloom_stats.bytes, ps.filters.held);
        try t.expect(budget.used.load(.monotonic) >= ps.filters.held);
        s.abort(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        try t.expectEqual(@as(usize, 0), ps.bloom_stats.written);

        // Attempt 1: commit with dictionary_bloom = true -> filters written and the budget freed.
        try s.begin.?(s.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        try s.write(s.ctx, .{ .tile = tile });
        try s.commit(s.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        try t.expectEqual(@as(usize, 4), ps.bloom_stats.written);
        try t.expectEqual(@as(usize, 4), ps.bloom_stats.built);
        try t.expectEqual(@as(usize, 0), ps.bloom_stats.carried);
        try t.expect(ps.bloom_stats.bytes > 0);

        // Copy those 2 RGs with carried Bloom filters: bloom_stats.carried tracks them.
        const built_bytes = try a.dupe(u8, out_buf.bytes.items);
        defer a.free(built_bytes);
        var src_meta = try metadata.open(a, built_bytes);
        defer src_meta.deinit(a);
        for (src_meta.row_groups.items) |*rg| for (rg.columns.items) |*col| {
            col.bloom_out = fastpath.carriedFilter(built_bytes, col);
        };
        out_buf.bytes.clearRetainingCapacity();

        var ps_copy = ParquetSink.initTarget(&out_schema, null, .{
            .ctx = &out_buf,
            .write = SinkBuf.write,
            .reset = SinkBuf.reset,
        });
        defer ps_copy.deinit();
        ps_copy.options.cuts.rows = 128;
        ps_copy.options.dictionary_bloom = false;
        const sc = ps_copy.sink();
        try sc.begin.?(sc.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
        for (0..src_meta.row_groups.items.len) |rg_i| {
            const f = try makeFrameForRg(built_bytes, &src_meta, rg_i);
            var offer = f.offer;
            offer.frame.metadata = &f.desc;
            try sc.write(sc.ctx, offer);
        }
        try sc.commit(sc.ctx);
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        try t.expectEqual(@as(usize, 4), ps_copy.bloom_stats.written);
        try t.expectEqual(@as(usize, 4), ps_copy.bloom_stats.carried);
        try t.expectEqual(@as(usize, 0), ps_copy.bloom_stats.built);

        // Six row groups whose filters come to more than their share: those of the first ones lie before the later row
        // groups, column by column, and each is the one that the file has when there is room for all.
        var files: [2][]u8 = undefined;
        var made: usize = 0;
        defer for (files[0..made]) |one| a.free(one);
        for ([_]u64{ 64 << 20, 2400 }) |bytes| {
            out_buf.bytes.clearRetainingCapacity();
            var one = ParquetSink.initTarget(&out_schema, null, .{ .ctx = &out_buf, .write = SinkBuf.write, .reset = SinkBuf.reset });
            defer one.deinit();
            one.options.cuts = .{ .rows = 128, .bytes = bytes };
            one.options.dictionary_bloom = true;
            const so = one.sink();
            try so.begin.?(so.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
            for (0..3) |_| {
                try so.write(so.ctx, .{ .tile = tile });
                try t.expect(one.filters.held <= Filters.most(one.options.cuts));
            }
            try so.commit(so.ctx);
            try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
            files[made] = try a.dupe(u8, out_buf.bytes.items);
            made += 1;
        }
        var arena_state = std.heap.ArenaAllocator.init(a);
        defer arena_state.deinit();
        const roomy, const tight = .{ try metadata.open(arena_state.allocator(), files[0]), try metadata.open(arena_state.allocator(), files[1]) };
        try t.expectEqual(@as(usize, 6), tight.row_groups.items.len);
        var early: usize = 0;
        for (roomy.row_groups.items, tight.row_groups.items) |*wide, *own| for (wide.columns.items, own.columns.items) |*w, *o| {
            const filter = fastpath.carriedFilter(files[1], o);
            try t.expect(filter.len > 0);
            try t.expectEqualSlices(u8, fastpath.carriedFilter(files[0], w), filter);
            const last = tight.row_groups.items[5].columns.items[0].meta_data.?;
            if (o.meta_data.?.bloom_filter_offset.? < last.dictionary_page_offset.?) early += 1;
            try t.expect(w.meta_data.?.bloom_filter_offset.? > roomy.row_groups.items[5].columns.items[1].meta_data.?.data_page_offset);
        };
        try t.expect(early > 0 and early < 12);

        // Row groups that are copied one by one, and two merged into one: the footer keeps nothing of their filters.
        const bloom = @import("../../core/parquet/bloom.zig");
        var large: std.ArrayList(u8) = .empty;
        defer large.deinit(a);
        var header: [bloom.max_header_bytes]u8 = undefined;
        try large.appendSlice(a, bloom.writeHeader(64 << 10, &header));
        try large.appendNTimes(a, 0xff, 64 << 10);
        for (roomy.row_groups.items) |*rg| for (rg.columns.items) |*col| {
            col.bloom_out = large.items;
        };
        for ([_]usize{ 128, 256 }) |rows| {
            out_buf.bytes.clearRetainingCapacity();
            var one = ParquetSink.initTarget(&out_schema, null, .{ .ctx = &out_buf, .write = SinkBuf.write, .reset = SinkBuf.reset });
            defer one.deinit();
            one.options.cuts.rows = rows;
            const so = one.sink();
            try so.begin.?(so.ctx, .{ .allocator = charged.allocator(), .bytes = budget.limit });
            for (0..roomy.row_groups.items.len) |rg_i| {
                const f = try makeFrameForRg(files[0], &roomy, rg_i);
                var offer = f.offer;
                offer.frame.metadata = &f.desc;
                try so.write(so.ctx, offer);
            }
            try t.expectEqual(6 * 128 / rows, one.row_groups.items.len);
            try t.expectEqual(2 * 6 * 128 / rows * large.items.len, one.filters.held);
            try t.expect(one.footer_arena.?.queryCapacity() < large.items.len);
            try so.commit(so.ctx);
            try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        }
    }
}
