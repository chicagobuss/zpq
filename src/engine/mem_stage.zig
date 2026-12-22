//! Query-owned in-memory stage storage and direct consumer execution under `core.memory.SharedBudget`.
//!
//! Eliminates intermediate scratch Parquet write/read round-trips between staged subqueries, CTEs,
//! Top-N producers, window passes, and final scalar/row consumers while accounting for simultaneous
//! producer/consumer storage on one query ledger. Unsupported shapes or tight budgets unwind cleanly
//! and fall back to the existing funded file-based paths before emitting any output.
const std = @import("std");
const builtin = @import("builtin");
const nowMonoNs = @import("../clock.zig").monoNs;
const local_fs = @import("../local_fs.zig");
const schema = @import("../core/schema.zig");
const metadata = @import("../core/parquet/metadata.zig");
const column_mod = @import("../core/parquet/column.zig");
const decimal_mod = @import("../core/parquet/decimal.zig");
const consumer = @import("../core/consumer.zig");
const consumer_column = @import("../core/consumer/column.zig");
const filter_ast = @import("../core/filter/ast.zig");
const filter_eval = @import("../core/filter/eval.zig");
const filter_selection = @import("../core/filter/selection.zig");
const expr_ast = @import("../core/expr/ast.zig");
const expr_agg = @import("../core/expr/agg.zig");
const scan = @import("../core/scan.zig");
const streaming = @import("../core/writer/streaming.zig");
const core_memory = @import("../core/memory.zig");
const spawn = @import("../core/spawn.zig");
const system = @import("../core/system.zig");
const worker_stack = @import("../core/scan/types.zig").WORKER_STACK_SIZE;
const engine_types = @import("types.zig");
const engine_write = @import("write.zig");
const engine_aggregate = @import("aggregate.zig");
const engine_projection = @import("projection.zig");
const engine_print = @import("print.zig");
const engine_input = @import("input.zig");
const lane_load = @import("lane_load.zig");
const Pipe = @import("group_pipe.zig").Pipe;
const LaneTag = lane_load.LaneTag;
const chunkOf = lane_load.chunkOf;
const spawnTasks = lane_load.spawnTasks;

pub const Column = filter_eval.Batch.Column;
pub const CHUNK_ROWS: usize = 65_536;

pub const Error = error{
    MemCaptureDeclined,
    MemTableUnsupported,
};

/// Reference-counted per-column memory owner backed by `core_memory.Charged` against the query's `SharedBudget`.
/// Allocates exact column buffer sizes (values, optional def_levels, optional string blob) without ArenaAllocator's
/// 1.5x chunk over-allocation, and immediately frees every buffer and credits the query ledger back on release.
pub const ColOwner = struct {
    const AllocRec = struct { ptr: [*]u8, len: usize, alignment: std.mem.Alignment };

    gpa: std.mem.Allocator,
    charged: core_memory.Charged,
    recs: std.ArrayList(AllocRec) = .empty,
    refs: usize = 1,

    pub fn create(gpa: std.mem.Allocator, budget: *core_memory.SharedBudget) !*ColOwner {
        const o = try gpa.create(ColOwner);
        o.* = .{
            .gpa = gpa,
            .charged = .{ .child = gpa, .budget = budget },
        };
        return o;
    }

    pub fn retain(o: *ColOwner) void {
        o.refs += 1;
    }

    pub fn release(o: *ColOwner) void {
        o.refs -= 1;
        if (o.refs == 0) {
            const ca = o.charged.allocator();
            for (o.recs.items) |rec| {
                ca.rawFree(rec.ptr[0..rec.len], rec.alignment, @returnAddress());
            }
            o.recs.deinit(o.gpa);
            o.gpa.destroy(o);
        }
    }

    pub fn allocator(o: *ColOwner) std.mem.Allocator {
        return .{ .ptr = o, .vtable = &.{
            .alloc = ownerAlloc,
            .resize = std.mem.Allocator.noResize,
            .remap = std.mem.Allocator.noRemap,
            .free = ownerFree,
        } };
    }

    /// A point to `rollback` to.
    pub fn mark(o: *const ColOwner) usize {
        return o.recs.items.len;
    }

    /// Frees everything allocated since `at`: an attempt that gave up leaves nothing charged behind.
    pub fn rollback(o: *ColOwner, at: usize) void {
        const ca = o.charged.allocator();
        for (o.recs.items[at..]) |rec| ca.rawFree(rec.ptr[0..rec.len], rec.alignment, @returnAddress());
        o.recs.shrinkRetainingCapacity(at);
    }

    fn ownerAlloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret_addr: usize) ?[*]u8 {
        const o: *ColOwner = @ptrCast(@alignCast(ctx));
        const ca = o.charged.allocator();
        const ptr = ca.rawAlloc(len, alignment, ret_addr) orelse return null;
        o.recs.append(o.gpa, .{ .ptr = ptr, .len = len, .alignment = alignment }) catch {
            ca.rawFree(ptr[0..len], alignment, ret_addr);
            return null;
        };
        return ptr;
    }

    fn ownerFree(_: *anyopaque, _: []u8, _: std.mem.Alignment, _: usize) void {}
};

/// Deep-copies `elem`'s borrowed strings (`name`, `logical_type_raw`) into `a` so the schema element
/// has zero lifetime dependency on source file mmaps.
pub fn cloneSchemaElem(a: std.mem.Allocator, elem: schema.SchemaElement, name_override: ?[]const u8) !schema.SchemaElement {
    var out = elem;
    out.name = try a.dupe(u8, name_override orelse elem.name);
    if (elem.logical_type_raw.len > 0) {
        out.logical_type_raw = try a.dupe(u8, elem.logical_type_raw);
    }
    return out;
}

/// The metadata of a table of `leaves`, for binding a query to; it names no row group.
pub fn metaOf(arena: std.mem.Allocator, leaves: []const schema.SchemaElement, rows: usize) !schema.FileMetaData {
    var elems: std.ArrayList(schema.SchemaElement) = try .initCapacity(arena, leaves.len + 1);
    elems.appendAssumeCapacity(.{
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .name = "schema",
        .num_children = @intCast(leaves.len),
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    elems.appendSliceAssumeCapacity(leaves);
    return .{
        .version = 2,
        .schema = elems,
        .num_rows = @intCast(rows),
        .row_groups = .empty,
        .created_by = schema.ZPQ_CREATED_BY,
    };
}

/// An in-memory columnar table whose columns are individually owned (`ColOwner`) under the query's `SharedBudget`.
pub const MemTable = struct {
    gpa: std.mem.Allocator,
    rows: usize,
    cols: []Column,
    elems: []schema.SchemaElement,
    decs: []?expr_ast.Dec,
    names: [][]const u8,
    owners: []*ColOwner,
    /// Arena for duped column names / schema metadata owned by this table wrapper itself.
    meta_arena: std.heap.ArenaAllocator,
    /// The table has no rows: the query that reads it has its answer here already.
    piped: ?*Pipe = null,

    fn initEmpty(gpa: std.mem.Allocator, rows: usize) !*MemTable {
        const tbl = try gpa.create(MemTable);
        tbl.* = .{
            .gpa = gpa,
            .rows = rows,
            .cols = &.{},
            .elems = &.{},
            .decs = &.{},
            .names = &.{},
            .owners = &.{},
            .meta_arena = std.heap.ArenaAllocator.init(gpa),
        };
        return tbl;
    }

    fn allocArrays(self: *MemTable, ncols: usize) !void {
        self.cols = try self.gpa.alloc(Column, ncols);
        self.elems = try self.gpa.alloc(schema.SchemaElement, ncols);
        self.decs = try self.gpa.alloc(?expr_ast.Dec, ncols);
        self.names = try self.gpa.alloc([]const u8, ncols);
        self.owners = try self.gpa.alloc(*ColOwner, ncols);
    }

    fn deinitUnpublished(self: *MemTable, owned_count: usize) void {
        for (self.owners[0..owned_count]) |o| o.release();
        if (self.cols.len > 0) self.gpa.free(self.cols);
        if (self.elems.len > 0) self.gpa.free(self.elems);
        if (self.decs.len > 0) self.gpa.free(self.decs);
        if (self.names.len > 0) self.gpa.free(self.names);
        if (self.owners.len > 0) self.gpa.free(self.owners);
        self.meta_arena.deinit();
        self.gpa.destroy(self);
    }

    pub fn deinit(self: *MemTable) void {
        for (self.owners) |o| o.release();
        self.gpa.free(self.cols);
        self.gpa.free(self.elems);
        self.gpa.free(self.decs);
        self.gpa.free(self.names);
        self.gpa.free(self.owners);
        self.meta_arena.deinit();
        self.gpa.destroy(self);
    }

    /// Synthesizes a valid `schema.FileMetaData` describing this table for zpq's standard SQL/expression binders.
    pub fn buildSyntheticMeta(self: *const MemTable, arena: std.mem.Allocator) !schema.FileMetaData {
        return metaOf(arena, self.elems, self.rows);
    }

    pub fn outputCol(self: *const MemTable, ci: usize, name_override: ?[]const u8) expr_agg.OutputCol {
        const elem = self.elems[ci];
        const dec = self.decs[ci];
        return .{
            .name = name_override orelse self.names[ci],
            .col = self.cols[ci],
            .parquet_type = if (dec) |d| d.physical() else elem.type.?,
            .type_length = if (dec != null) null else elem.type_length,
            .nullable = (elem.repetition_type orelse .REQUIRED) != .REQUIRED,
            .logical_type = if (dec != null) null else elem.logical_type,
            .logical_type_raw = if (dec != null) &.{} else elem.logical_type_raw,
            .converted_type = if (dec != null) null else elem.converted_type,
            .dec = dec,
        };
    }

    pub fn writeParquetToFd(
        self: *const MemTable,
        arena: std.mem.Allocator,
        fd: local_fs.fd_t,
        codec: schema.CompressionCodec,
        zstd: @import("../core/parquet/compression.zig").ZstdPlan,
        encode: consumer.AggEncode,
    ) !u64 {
        const all = try arena.alloc(expr_agg.OutputCol, self.cols.len);
        for (0..self.cols.len) |ci| all[ci] = self.outputCol(ci, null);
        var fd_sink: engine_write.FdSink = .{ .fd = fd };
        return consumer.writeAggregateRows(arena, fd_sink.sink(), all, @intCast(self.rows), codec, zstd, encode);
    }

    pub fn writeParquetFile(
        self: *const MemTable,
        gpa: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        budget: *core_memory.SharedBudget,
        threads: usize,
    ) !void {
        if (std.fs.path.dirname(path)) |dir| {
            if (dir.len > 0) try @import("setops.zig").ensureScratchDir(io, dir);
        }
        var arena_state = std.heap.ArenaAllocator.init(gpa);
        defer arena_state.deinit();
        const fd = try engine_write.createFile(path);
        var open = true;
        defer if (open) local_fs.close(fd);
        errdefer local_fs.removeFile(path);
        _ = try self.writeParquetToFd(arena_state.allocator(), fd, .SNAPPY, .{}, .{
            .workers = @max(@as(usize, 1), threads),
            .budget = budget.available(),
            .ledger = budget,
        });
        open = false;
        try local_fs.closeChecked(fd);
    }
};

/// Query-owned store holding intermediate stage tables under one shared `SharedBudget`.
pub const Store = struct {
    gpa: std.mem.Allocator,
    budget: core_memory.SharedBudget,
    tables: std.StringHashMapUnmanaged(*MemTable) = .empty,
    /// Where the stage about to run may send its groups.
    pipe: ?*Pipe = null,

    pub fn init(gpa: std.mem.Allocator, max_memory: usize) Store {
        return .{
            .gpa = gpa,
            .budget = .{ .limit = max_memory },
        };
    }

    pub fn deinit(self: *Store) void {
        var it = self.tables.iterator();
        while (it.next()) |entry| {
            self.gpa.free(entry.key_ptr.*);
            entry.value_ptr.*.deinit();
        }
        self.tables.deinit(self.gpa);
        self.tables = .empty;
    }

    pub fn put(self: *Store, key: []const u8, tbl: *MemTable) !void {
        const gop = try self.tables.getOrPut(self.gpa, key);
        if (gop.found_existing) {
            gop.value_ptr.*.deinit();
            gop.value_ptr.* = tbl;
        } else {
            gop.key_ptr.* = self.gpa.dupe(u8, key) catch |err| {
                _ = self.tables.remove(key);
                return err;
            };
            gop.value_ptr.* = tbl;
        }
    }

    pub fn pipeFor(self: *const Store, key: []const u8) ?*Pipe {
        const p = self.pipe orelse return null;
        return if (std.mem.eql(u8, p.stage, key)) p else null;
    }

    /// A table of `elems`, its rows already folded into `pipe`'s answer.
    pub fn putPiped(self: *Store, key: []const u8, elems: []const schema.SchemaElement, pipe: *Pipe) !void {
        const tbl = try MemTable.initEmpty(self.gpa, 0);
        errdefer tbl.deinit();
        tbl.piped = pipe;
        const ma = tbl.meta_arena.allocator();
        tbl.elems = try self.gpa.alloc(schema.SchemaElement, elems.len);
        tbl.names = try self.gpa.alloc([]const u8, elems.len);
        for (elems, tbl.elems, tbl.names) |from, *to, *name| {
            to.* = try cloneSchemaElem(ma, from, null);
            name.* = to.name;
        }
        try self.put(key, tbl);
    }

    pub fn get(self: *const Store, key: []const u8) ?*MemTable {
        return self.tables.get(key);
    }

    pub fn remove(self: *Store, key: []const u8) void {
        if (self.tables.fetchRemove(key)) |kv| {
            self.gpa.free(kv.key);
            kv.value.deinit();
        }
    }

    pub fn take(self: *Store, key: []const u8) ?*MemTable {
        if (self.tables.fetchRemove(key)) |kv| {
            self.gpa.free(kv.key);
            return kv.value;
        }
        return null;
    }

    /// Zero-copy CTE column rename (`WITH t(a, b) AS (...)`) when `src_key` lives in memory.
    pub fn renameColumns(self: *Store, src_key: []const u8, dst_key: []const u8, new_names: []const []const u8) !bool {
        const src = self.get(src_key) orelse return false;
        const ncols = src.cols.len;
        const tbl = try MemTable.initEmpty(self.gpa, src.rows);
        var unpublished = true;
        var retained: usize = 0;
        defer if (unpublished) tbl.deinitUnpublished(retained);
        tbl.cols = try self.gpa.dupe(Column, src.cols);
        tbl.elems = try self.gpa.alloc(schema.SchemaElement, ncols);
        tbl.decs = try self.gpa.dupe(?expr_ast.Dec, src.decs);
        tbl.names = try self.gpa.alloc([]const u8, ncols);
        tbl.owners = try self.gpa.alloc(*ColOwner, ncols);
        const ma = tbl.meta_arena.allocator();
        for (0..ncols) |i| {
            const name = if (i < new_names.len) new_names[i] else src.names[i];
            tbl.elems[i] = try cloneSchemaElem(ma, src.elems[i], name);
            tbl.names[i] = tbl.elems[i].name;
            src.owners[i].retain();
            tbl.owners[i] = src.owners[i];
            retained = i + 1;
        }
        try self.put(dst_key, tbl);
        unpublished = false;
        if (!std.mem.eql(u8, src_key, dst_key)) self.remove(src_key);
        return true;
    }

    /// Materializes `key` to disk at its path and removes it from memory, releasing its ledger charge.
    pub fn materializeToDisk(self: *Store, io: std.Io, key: []const u8, threads: usize) !bool {
        const tbl = self.take(key) orelse return false;
        defer tbl.deinit();
        // Its rows are gone; only the query they were folded for may read it.
        if (tbl.piped != null) return error.PipedStage;
        try tbl.writeParquetFile(self.gpa, io, key, &self.budget, threads);
        return true;
    }

    /// Materializes every live in-memory table whose path appears in `sql_text` (fallback for joins/setops/etc.).
    pub fn materializeAllInSql(self: *Store, io: std.Io, sql_text: []const u8, threads: usize) !void {
        if (self.tables.count() == 0) return;
        var to_flush: std.ArrayList([]const u8) = .empty;
        defer {
            for (to_flush.items) |k| self.gpa.free(k);
            to_flush.deinit(self.gpa);
        }
        var it = self.tables.keyIterator();
        while (it.next()) |kptr| {
            if (std.mem.indexOf(u8, sql_text, kptr.*) != null) {
                try to_flush.append(self.gpa, try self.gpa.dupe(u8, kptr.*));
            }
        }
        for (to_flush.items) |k| _ = try self.materializeToDisk(io, k, threads);
    }
};

/// Captures row-pipeline output (`engine/print.zig`) directly into `Store` without writing a scratch Parquet file.
pub const Capture = struct {
    store: *Store,
    key: []const u8,
    declined: bool = false,
    built: ?*MemTable = null,
    /// Multi-batch accumulator when streaming rows (non-ORDER BY); single-shot Top-N populates `built` directly.
    batches: std.ArrayList(*MemTable) = .empty,
    /// Workers that merge the batches.
    threads: usize = 1,

    pub fn deinit(self: *Capture) void {
        if (self.built) |b| b.deinit();
        self.built = null;
        for (self.batches.items) |b| b.deinit();
        self.batches.deinit(self.store.gpa);
        self.batches = .empty;
    }

    /// Checks whether all columns of `agg` can be represented cleanly in a `MemTable`.
    pub fn supportsSchema(agg: *const consumer.OutputAggregator) bool {
        for (agg.schema_elems) |elem| {
            if ((elem.num_children orelse 0) > 0 or elem.repetition_type == .REPEATED) return false;
            const kind = decimal_mod.kindFromSchema(&elem);
            if (kind) |k| {
                if (k.precision > 38 or k.precision < 1 or k.scale < 0) return false;
            } else {
                const phys = elem.type orelse return false;
                switch (phys) {
                    .INT32, .INT64, .FLOAT, .DOUBLE, .BOOLEAN, .BYTE_ARRAY => {},
                    .FIXED_LEN_BYTE_ARRAY => if (!lane_load.fixedBytes(elem)) return false,
                    else => return false,
                }
            }
        }
        return true;
    }

    pub fn acceptRange(
        self: *Capture,
        agg: *const consumer.OutputAggregator,
        names: []const []const u8,
        lo: usize,
        hi: usize,
    ) !void {
        if (self.declined) return error.MemCaptureDeclined;
        return self.acceptTable(self.copyRange(agg, names, lo, hi) catch {
            self.declined = true;
            self.deinit();
            return error.MemCaptureDeclined;
        });
    }

    /// The rows as a table of the store's ledger, for `acceptTable`. Workers may call it at once: the tables all stay
    /// until the merge, which asks for more room than any one of them, so whether the capture fits doesn't depend on
    /// who came first.
    pub fn copyRange(self: *const Capture, agg: *const consumer.OutputAggregator, names: []const []const u8, lo: usize, hi: usize) !*MemTable {
        return captureAggregatorRange(self.store.gpa, &self.store.budget, agg, names, lo, hi);
    }

    /// Takes over `tbl`, the next rows in order.
    pub fn acceptTable(self: *Capture, tbl: *MemTable) !void {
        if (self.built == null and self.batches.items.len == 0) {
            self.built = tbl;
        } else {
            if (self.built) |first| {
                self.batches.append(self.store.gpa, first) catch {
                    first.deinit();
                    tbl.deinit();
                    self.built = null;
                    self.declined = true;
                    return error.MemCaptureDeclined;
                };
                self.built = null;
            }
            self.batches.append(self.store.gpa, tbl) catch {
                tbl.deinit();
                self.declined = true;
                self.deinit();
                return error.MemCaptureDeclined;
            };
        }
    }

    /// Finalizes captured batch(es) into `store` under `self.key`. Handles 0-row outputs cleanly using `agg` schema.
    pub fn commit(self: *Capture, agg: *const consumer.OutputAggregator, names: []const []const u8) !void {
        if (self.declined) return error.MemCaptureDeclined;
        if (self.built) |tbl| {
            self.built = null;
            errdefer tbl.deinit();
            try self.store.put(self.key, tbl);
            return;
        }
        if (self.batches.items.len == 0) {
            const empty_tbl = captureAggregatorRange(self.store.gpa, &self.store.budget, agg, names, 0, 0) catch {
                self.declined = true;
                return error.MemCaptureDeclined;
            };
            errdefer empty_tbl.deinit();
            try self.store.put(self.key, empty_tbl);
            return;
        }
        const merged = mergeMemTables(self.store.gpa, &self.store.budget, self.batches.items, self.threads) catch {
            self.declined = true;
            self.deinit();
            return error.MemCaptureDeclined;
        };
        errdefer merged.deinit();
        for (self.batches.items) |b| b.deinit();
        self.batches.deinit(self.store.gpa);
        self.batches = .empty;
        try self.store.put(self.key, merged);
    }
};

/// Captures rows `[lo..hi)` of `agg` into a newly allocated, ledger-charged `MemTable`.
pub fn captureAggregatorRange(
    gpa: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    agg: *const consumer.OutputAggregator,
    names: []const []const u8,
    lo: usize,
    hi: usize,
) !*MemTable {
    if (!Capture.supportsSchema(agg)) return error.MemTableUnsupported;
    const n = hi - lo;
    const ncols = agg.cols.len;

    // Pre-check exact bytes before allocating so denial unwinds cheaply.
    var need_bytes: usize = 0;
    for (agg.cols) |col_buf| {
        switch (col_buf) {
            inline else => |tb, tag| {
                const T = @typeInfo(@TypeOf(tb.values.items)).pointer.child;
                need_bytes +|= n *| @sizeOf(T);
                if (tb.def_levels.items.len > 0) need_bytes +|= n *| @sizeOf(u32);
                if (comptime tag == .string) {
                    var str_bytes: usize = 0;
                    for (tb.values.items[lo..hi]) |s| str_bytes +|= s.len;
                    need_bytes +|= str_bytes;
                }
            },
        }
    }
    if (need_bytes *| 2 > budget.available()) return error.ExceededMemoryBudget;

    const tbl = try MemTable.initEmpty(gpa, n);
    var unpublished = true;
    var owned_count: usize = 0;
    defer if (unpublished) tbl.deinitUnpublished(owned_count);
    try tbl.allocArrays(ncols);

    const ma = tbl.meta_arena.allocator();
    for (0..ncols) |ci| {
        const owner = try ColOwner.create(gpa, budget);
        tbl.owners[ci] = owner;
        owned_count = ci + 1;
        const ca = owner.allocator();

        const src_elem = agg.schema_elems[ci];
        tbl.elems[ci] = try cloneSchemaElem(ma, src_elem, names[ci]);
        tbl.names[ci] = tbl.elems[ci].name;
        tbl.decs[ci] = if (decimal_mod.kindFromSchema(&src_elem)) |k|
            .{ .precision = @intCast(k.precision), .scale = @intCast(k.scale) }
        else
            null;

        switch (agg.cols[ci]) {
            inline else => |tb, tag| {
                const T = @typeInfo(@TypeOf(tb.values.items)).pointer.child;
                const vals = try ca.alloc(T, n);
                if (comptime tag == .string) {
                    var str_total: usize = 0;
                    for (tb.values.items[lo..hi]) |s| str_total += s.len;
                    const blob = try ca.alloc(u8, str_total);
                    var at: usize = 0;
                    for (tb.values.items[lo..hi], vals) |s, *dst| {
                        if (s.len > 0) @memcpy(blob[at..][0..s.len], s);
                        dst.* = blob[at..][0..s.len];
                        at += s.len;
                    }
                } else if (n > 0) {
                    @memcpy(vals, tb.values.items[lo..hi]);
                }

                var defs: ?[]u32 = null;
                var any_null = false;
                if (tb.def_levels.items.len > 0 and n > 0) {
                    const src_defs = tb.def_levels.items[lo..hi];
                    for (src_defs) |d| {
                        if (d < tb.max_def) {
                            any_null = true;
                            break;
                        }
                    }
                    if (any_null) {
                        defs = try ca.alloc(u32, n);
                        @memcpy(defs.?, src_defs);
                    }
                }
                tbl.cols[ci] = @unionInit(Column, @tagName(tag), .{
                    .values = vals,
                    .def_levels = defs,
                    .max_def = if (defs != null) tb.max_def else 0,
                    .has_nulls = any_null,
                });
            },
        }
    }
    unpublished = false;
    return tbl;
}

/// One table of `parts`' rows in order, each part's columns copied into their place by `threads` workers.
fn mergeMemTables(gpa: std.mem.Allocator, budget: *core_memory.SharedBudget, parts: []const *MemTable, threads: usize) !*MemTable {
    std.debug.assert(parts.len > 0);
    const first = parts[0];
    const ncols = first.cols.len;
    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var merge: PartMerge = .{
        .parts = parts,
        .row_at = try arena.alloc(usize, parts.len),
        .text_at = try arena.alloc(usize, ncols * parts.len),
        .out = try arena.alloc(Column, ncols),
    };
    var total_rows: usize = 0;
    for (parts, merge.row_at) |p, *at| {
        at.* = total_rows;
        total_rows = std.math.add(usize, total_rows, p.rows) catch return error.ExceededMemoryBudget;
    }
    const workers = try arena.alloc(PartMerge.Worker, @max(1, @min(threads, ncols * parts.len, total_rows / PartMerge.worker_rows)));
    for (first.cols) |c| if (c == .string) {
        merge.run(workers, .measure);
        break;
    };

    var need_bytes: usize = 0;
    const text_bytes = try arena.alloc(usize, ncols);
    const max_defs = try arena.alloc(u32, ncols);
    for (first.cols, text_bytes, max_defs, 0..) |col, *text, *max_def, ci| {
        var any_null = false;
        max_def.* = 0;
        for (parts) |p| {
            const has_nulls = switch (p.cols[ci]) {
                inline else => |x| x.has_nulls,
            };
            if (!has_nulls) continue;
            any_null = true;
            max_def.* = @max(max_def.*, p.cols[ci].nullInfo().max_def);
        }
        if (any_null) {
            max_def.* = @max(max_def.*, 1);
            need_bytes +|= total_rows *| @sizeOf(u32);
        }
        text.* = 0;
        if (col == .string) for (merge.text_at[ci * parts.len ..][0..parts.len]) |*at| {
            const n = at.*;
            at.* = text.*;
            text.* += n;
        };
        need_bytes +|= text.*;
        switch (col) {
            inline else => |x| need_bytes +|= total_rows *| @sizeOf(std.meta.Elem(@TypeOf(x.values))),
        }
    }
    if (need_bytes *| 2 > budget.available()) return error.ExceededMemoryBudget;

    const tbl = try MemTable.initEmpty(gpa, total_rows);
    var unpublished = true;
    var owned_count: usize = 0;
    defer if (unpublished) tbl.deinitUnpublished(owned_count);
    tbl.cols = try gpa.alloc(Column, ncols);
    tbl.elems = try gpa.alloc(schema.SchemaElement, ncols);
    tbl.decs = try gpa.dupe(?expr_ast.Dec, first.decs);
    tbl.names = try gpa.alloc([]const u8, ncols);
    tbl.owners = try gpa.alloc(*ColOwner, ncols);
    const ma = tbl.meta_arena.allocator();
    merge.text = try arena.alloc([]u8, ncols);
    for (first.cols, 0..) |col, ci| {
        const owner = try ColOwner.create(gpa, budget);
        tbl.owners[ci] = owner;
        owned_count = ci + 1;
        const ca = owner.allocator();
        tbl.elems[ci] = try cloneSchemaElem(ma, first.elems[ci], first.names[ci]);
        tbl.names[ci] = tbl.elems[ci].name;
        switch (col) {
            inline else => |x, tag| tbl.cols[ci] = @unionInit(Column, @tagName(tag), .{
                .values = try ca.alloc(std.meta.Elem(@TypeOf(x.values)), total_rows),
                .def_levels = if (max_defs[ci] > 0) try ca.alloc(u32, total_rows) else null,
                .max_def = max_defs[ci],
                .has_nulls = max_defs[ci] > 0,
            }),
        }
        merge.text[ci] = if (col == .string) try ca.alloc(u8, text_bytes[ci]) else &.{};
    }
    @memcpy(merge.out, tbl.cols);
    merge.run(workers, .copy);
    unpublished = false;
    return tbl;
}

/// `mergeMemTables`' copying: a job is one column of one part, whose place in the merged table is known beforehand.
const PartMerge = struct {
    /// Below this many rows a worker costs more than it copies.
    const worker_rows = 16_384;

    parts: []const *MemTable,
    row_at: []usize,
    /// By column, then part: the string bytes of it (`measure`), then where they go.
    text_at: []usize,
    out: []Column,
    text: [][]u8 = &.{},
    cursor: std.atomic.Value(usize) = .init(0),

    const Pass = enum { measure, copy };
    const Worker = struct {
        m: *PartMerge,
        pass: Pass,

        fn go(w: *Worker) void {
            const m = w.m;
            while (true) {
                const job = m.cursor.fetchAdd(1, .monotonic);
                if (job >= m.text_at.len) return;
                const ci = job / m.parts.len;
                const part = job % m.parts.len;
                switch (w.pass) {
                    .measure => if (m.parts[part].cols[ci] == .string) {
                        var n: usize = 0;
                        for (m.parts[part].cols[ci].string.values) |s| n += s.len;
                        m.text_at[job] = n;
                    },
                    .copy => m.copy(ci, part),
                }
            }
        }
    };

    fn run(m: *PartMerge, workers: []Worker, pass: Pass) void {
        m.cursor.store(0, .monotonic);
        @memset(workers, .{ .m = m, .pass = pass });
        spawnTasks(Worker, workers, Worker.go);
    }

    fn copy(m: *const PartMerge, ci: usize, part: usize) void {
        const at = m.row_at[part];
        const n = m.parts[part].rows;
        switch (m.out[ci]) {
            inline else => |dst, tag| {
                const from = @field(m.parts[part].cols[ci], @tagName(tag));
                const vals = @constCast(dst.values)[at..][0..n];
                if (comptime tag == .string) {
                    var text = m.text[ci][m.text_at[ci * m.parts.len + part]..];
                    for (from.values, vals) |s, *v| {
                        if (s.len > 0) @memcpy(text[0..s.len], s);
                        v.* = text[0..s.len];
                        text = text[s.len..];
                    }
                } else @memcpy(vals, from.values);
                const defs = @constCast(dst.def_levels orelse return)[at..][0..n];
                if (from.def_levels) |levels| {
                    for (levels, defs) |level, *d| d.* = if (level < from.max_def) 0 else dst.max_def;
                } else @memset(defs, dst.max_def);
            },
        }
    }
};

/// Loads bare passthrough columns from local Parquet files directly into `Store` in parallel under `store.budget`,
/// avoiding an intermediate scratch Parquet file. Returns `false` if the shape is unsupported or budget is tight,
/// leaving `store` unchanged so the caller falls back cleanly to the disk stage path.
pub fn tryLoadSimpleSelect(
    ctx: engine_types.Context,
    store: *Store,
    dst_key: []const u8,
    args: engine_types.QueryArgs,
    threads: usize,
) !bool {
    if (args.inputs.len == 0) return false;
    if (args.filter != null or args.aggregate != null or args.group_by != null) return false;
    if (args.result_order.rows.len > 0 or args.result_order.limit != null or args.result_order.offset != 0) return false;
    if (args.plan_source) |ps| if (ps.join != null) return false;
    for (args.inputs) |p| if (std.mem.startsWith(u8, p, "s3://")) return false;
    if (try @import("csv_write.zig").csvInput(args) != null) return false;

    var arena_state = std.heap.ArenaAllocator.init(ctx.gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var cache: engine_types.bound_plan.Cache = .{};
    const bound_args = args.withPlanCache(&cache);

    var opened = engine_input.openInputs(ctx, arena, bound_args, .{
        .limit = @import("s3_fetch.zig").s3FetchWindow(ctx.env, store.budget.available()),
        .always = false,
        .footer_only = false,
    }) catch return false;
    defer opened.deinit();

    const metas = engine_input.materializeMetas(arena, opened, args.diag, null) catch return false;
    if (metas.len == 0) return false;
    const meta0 = &metas[0];
    for (metas[1..]) |*m| {
        if (metadata.schemaMismatch(meta0.schema.items, m.schema.items, .exact) != null) return false;
    }

    var proj = engine_projection.planProjection(arena, bound_args, meta0) catch return false;
    if (proj.filter != null or proj.row_keys.len > 0) return false;
    for (proj.output_specs) |spec| if (spec != .passthrough) return false;

    const names = proj.names(arena) catch return false;
    const ncols = proj.output_specs.len;

    // Validate all projected leaf columns are flat, supported by MemTable/window.Table.
    const leaf_elems = try arena.alloc(schema.SchemaElement, ncols);
    const leaf_cis = try arena.alloc(usize, ncols);
    const leaf_decs = try arena.alloc(?expr_ast.Dec, ncols);
    const leaf_kinds = try arena.alloc(?decimal_mod.Kind, ncols);
    for (proj.output_specs, 0..) |spec, i| {
        const ci = spec.passthrough.ci;
        leaf_cis[i] = ci;
        // Require flat schema: leaf index `ci` must match `meta0.schema.items[ci + 1]`.
        if (ci + 1 >= meta0.schema.items.len) return false;
        const elem = meta0.schema.items[ci + 1];
        if ((elem.num_children orelse 0) > 0 or elem.repetition_type == .REPEATED) return false;
        const dk = decimal_mod.kindFromSchema(&elem);
        if (dk) |k| {
            if (k.precision > 38 or k.precision < 1 or k.scale < 0) return false;
            leaf_decs[i] = .{ .precision = @intCast(k.precision), .scale = @intCast(k.scale) };
        } else {
            const phys = elem.type orelse return false;
            switch (phys) {
                .INT32, .INT64, .FLOAT, .DOUBLE, .BOOLEAN, .BYTE_ARRAY => {},
                .FIXED_LEN_BYTE_ARRAY => if (!lane_load.fixedBytes(elem)) return false,
                else => return false,
            }
            leaf_decs[i] = null;
        }
        leaf_elems[i] = elem;
        leaf_kinds[i] = dk;
    }

    // Compute total rows, per-RG offsets, and conservative byte estimate before allocating.
    const RgSpan = struct { file: usize, rg: usize, row_start: usize, num_rows: usize };
    var rg_spans: std.ArrayList(RgSpan) = .empty;
    var total_rows: usize = 0;
    var est_bytes: usize = 0;
    var max_chunk_bytes: usize = 0;
    for (metas, 0..) |*m, fi| {
        for (m.row_groups.items, 0..) |*rg, ri| {
            if (rg.num_rows < 0) return false;
            const nr: usize = @intCast(rg.num_rows);
            try rg_spans.append(arena, .{ .file = fi, .rg = ri, .row_start = total_rows, .num_rows = nr });
            total_rows = std.math.add(usize, total_rows, nr) catch return false;
            for (leaf_cis, leaf_elems, leaf_kinds) |ci, elem, dk| {
                const cm = rg.columns.items[ci].meta_data orelse return false;
                if (cm.total_uncompressed_size < 0) return false;
                const uncomp: usize = @intCast(cm.total_uncompressed_size);
                const lane: LaneTag = if (dk != null) .i128 else lane_load.laneOf(elem.type.?);
                const nullable = (elem.repetition_type orelse .REQUIRED) != .REQUIRED;
                max_chunk_bytes = @max(max_chunk_bytes, lane_load.chunkScratchBytes(nr, uncomp, lane, nullable));
                if (lane == .string) est_bytes +|= uncomp;
            }
        }
    }
    if (total_rows > std.math.maxInt(u32) - 1) return false;
    for (leaf_elems, leaf_decs) |elem, dec| {
        const w: usize = if (dec != null) 16 else switch (elem.type.?) {
            .BOOLEAN => 1,
            .INT32, .FLOAT => 4,
            .INT64, .DOUBLE => 8,
            .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => 16,
            else => 8,
        };
        est_bytes +|= total_rows *| w;
        if ((elem.repetition_type orelse .REQUIRED) != .REQUIRED) est_bytes +|= total_rows *| 4;
    }

    const avail = store.budget.available();
    if (est_bytes > avail) return false;
    if (args.diag) |d| d.execution_started = true;

    // Derive funded decode workers from remaining credit after column buffers.
    const decode_headroom = avail - est_bytes;
    const funded_w = lane_load.fundedWorkers(threads, rg_spans.items.len *| @max(ncols, 1), decode_headroom, max_chunk_bytes);
    const initial_reset = lane_load.initialScratchReset(decode_headroom, max_chunk_bytes);

    const tbl = try MemTable.initEmpty(store.gpa, total_rows);
    // Whatever way out leaves the table unpublished (an allocation that fails, or a refusal that returns `false`,
    // which no `errdefer` sees) takes back what it holds, columns and their budget credit with it.
    var unpublished = true;
    var owned_count: usize = 0;
    defer if (unpublished) tbl.deinitUnpublished(owned_count);
    try tbl.allocArrays(ncols);
    @memcpy(tbl.decs, leaf_decs);

    const ma = tbl.meta_arena.allocator();
    const col_defs = try arena.alloc(?[]u32, ncols);
    const col_max_def = try arena.alloc(u32, ncols);
    const col_has_nulls = try arena.alloc(std.atomic.Value(bool), ncols);
    for (0..ncols) |i| {
        const owner = ColOwner.create(store.gpa, &store.budget) catch return false;
        tbl.owners[i] = owner;
        owned_count = i + 1;
        const ca = owner.allocator();

        tbl.elems[i] = cloneSchemaElem(ma, leaf_elems[i], names[i]) catch return false;
        tbl.names[i] = tbl.elems[i].name;
        col_has_nulls[i] = .init(false);

        const nullable = (leaf_elems[i].repetition_type orelse .REQUIRED) != .REQUIRED;
        col_max_def[i] = if (nullable) 1 else 0;
        col_defs[i] = if (nullable and total_rows > 0) (ca.alloc(u32, total_rows) catch return false) else null;

        tbl.cols[i] = lane_load.allocColumn(ca, if (leaf_kinds[i] != null) .i128 else lane_load.laneOf(leaf_elems[i].type.?), total_rows, col_defs[i], col_max_def[i]) catch return false;
    }

    const n_rgs = rg_spans.items.len;
    const n_jobs = ncols * n_rgs;
    if (n_jobs > 0 and total_rows > 0) {
        const jobs = try arena.alloc(lane_load.Job, n_jobs);
        for (0..ncols) |oi| {
            for (0..n_rgs) |ri| {
                jobs[oi * n_rgs + ri] = .{ .ci = oi, .ri = ri };
            }
        }
        defer for (jobs) |*j| j.release(store.gpa);
        const job_order = try lane_load.buildJobOrder(arena, tbl.cols, n_rgs);
        const row_starts = try arena.alloc(usize, n_rgs);
        for (rg_spans.items, row_starts) |span, *rs| rs.* = span.row_start;

        var cursor: std.atomic.Value(usize) = .init(0);
        const DecodeWorker = struct {
            gpa: std.mem.Allocator,
            budget: *core_memory.SharedBudget,
            opened_inputs: []const scan.Input,
            metas: []const schema.FileMetaData,
            rg_spans: []const RgSpan,
            leaf_cis: []const usize,
            leaf_kinds: []const ?decimal_mod.Kind,
            leaf_elems: []const schema.SchemaElement,
            cols: []Column,
            col_defs: []const ?[]u32,
            col_has_nulls: []std.atomic.Value(bool),
            jobs: []lane_load.Job,
            job_order: []const usize,
            cursor: *std.atomic.Value(usize),
            reset_mode: std.heap.ArenaAllocator.ResetMode,
            fast_levels: bool,

            fn run(w: *@This()) void {
                var scratch_charged: core_memory.Charged = .{ .child = w.gpa, .budget = w.budget };
                var scratch_arena = std.heap.ArenaAllocator.init(scratch_charged.allocator());
                defer scratch_arena.deinit();

                while (true) {
                    const slot = w.cursor.fetchAdd(1, .monotonic);
                    if (slot >= w.job_order.len) return;
                    const job = &w.jobs[w.job_order[slot]];
                    const oi = job.ci;
                    const span = w.rg_spans[job.ri];
                    if (span.num_rows == 0) continue;

                    const meta = &w.metas[span.file];
                    const rg = &meta.row_groups.items[span.rg];
                    const cm = rg.columns.items[w.leaf_cis[oi]].meta_data orelse {
                        job.err = error.ColumnMetaMissing;
                        continue;
                    };
                    const chunk = chunkOf(w.opened_inputs[span.file].bytes, cm) catch |e| {
                        job.err = e;
                        continue;
                    };
                    const sink: lane_load.Sink = .{ .col = w.cols[oi], .defs = w.col_defs[oi], .has_nulls = &w.col_has_nulls[oi], .kind = w.leaf_kinds[oi], .width = lane_load.widthOf(w.leaf_elems[oi]) };
                    const opts = column_mod.chunkOptions(.{ .fast_levels = w.fast_levels }, meta, cm);
                    lane_load.decodeChunk(w.gpa, w.budget, &scratch_arena, w.reset_mode, sink, job, chunk, cm, meta.storedLevels(cm.path_in_schema.items), opts, span.row_start, span.num_rows, error.MemTableUnsupported) catch |e| {
                        job.err = e;
                    };
                }
            }
        };

        var workers_buf: [256]DecodeWorker = undefined;
        const wcount = @min(@as(usize, 256), @min(funded_w, n_jobs));
        for (workers_buf[0..wcount]) |*w| {
            w.* = .{
                .gpa = store.gpa,
                .budget = &store.budget,
                .opened_inputs = opened.inputs,
                .metas = metas,
                .rg_spans = rg_spans.items,
                .leaf_cis = leaf_cis,
                .leaf_kinds = leaf_kinds,
                .leaf_elems = leaf_elems,
                .cols = tbl.cols,
                .col_defs = col_defs,
                .col_has_nulls = col_has_nulls,
                .jobs = jobs,
                .job_order = job_order,
                .cursor = &cursor,
                .reset_mode = initial_reset,
                .fast_levels = args.fast_levels,
            };
        }
        spawnTasks(DecodeWorker, workers_buf[0..wcount], DecodeWorker.run);

        // Deterministic serial retry if parallel workers collided on budget headroom.
        // This relies on `lane_load.decodeChunk` returning raw `error.OutOfMemory` (never
        // mapped through `charged.refusal()` upstream); mapping it to `ExceededMemoryBudget`
        // would silently disable the retry.
        if (wcount > 1 or initial_reset != .free_all) {
            var any_oom = false;
            for (jobs) |*j| {
                if (j.err) |e| if (e == error.OutOfMemory) {
                    any_oom = true;
                    break;
                };
            }
            if (any_oom) {
                for (jobs) |*j| {
                    j.release(store.gpa);
                    j.err = null;
                }
                for (col_has_nulls) |*hn| hn.store(false, .monotonic);
                cursor.store(0, .monotonic);
                workers_buf[0].reset_mode = .free_all;
                workers_buf[0].run();
            }
        }

        // If any job failed (decode error or OOM), unwind cleanly and let the disk path produce exact diagnostics.
        for (jobs) |*j| {
            if (j.err != null) return false;
        }

        // Copy decoded string chunks into each string column's own `ColOwner`.
        for (0..ncols) |oi| {
            if (tbl.cols[oi] == .string) {
                lane_load.mergeText(store.gpa, tbl.owners[oi].allocator(), tbl.cols[oi].string.values, jobs[oi * n_rgs ..][0..n_rgs], row_starts) catch return false;
            }
            lane_load.settle(&tbl.cols[oi], col_has_nulls[oi].load(.monotonic));
        }
    }

    opened.intact() catch return false;

    try store.put(dst_key, tbl);
    unpublished = false;
    return true;
}

/// Zero-copy slice of `col` over `[lo..hi)`.
pub fn sliceColumn(col: Column, lo: usize, hi: usize) Column {
    return switch (col) {
        inline else => |x, tag| @unionInit(Column, @tagName(tag), .{
            .values = x.values[lo..hi],
            .def_levels = if (x.def_levels) |dl| dl[lo..hi] else null,
            .max_def = x.max_def,
            .has_nulls = x.has_nulls,
        }),
    };
}

const FilterTask = struct {
    gpa: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    src_tbl: *const MemTable,
    filter: filter_ast.Filter,
    lookup: []const ?usize,
    chunk_masks: []const []u64,
    chunk_counts: []usize,
    chunk_errs: []?anyerror,
    cursor: *std.atomic.Value(usize),
    fn run(t: *@This()) void {
        // Per-chunk scratch is drawn from the query's ledger, so a tight `--max-memory` declines here.
        var charged: core_memory.Charged = .{ .child = t.gpa, .budget = t.budget };
        var scratch = std.heap.ArenaAllocator.init(charged.allocator());
        defer scratch.deinit();
        var col_views_opt: ?[]Column = null;
        while (true) {
            const ci = t.cursor.fetchAdd(1, .monotonic);
            if (ci >= t.chunk_masks.len) return;
            const col_views = col_views_opt orelse blk: {
                const cv = scratch.allocator().alloc(Column, t.src_tbl.cols.len) catch |e| {
                    t.chunk_errs[ci] = charged.refusal(e);
                    return;
                };
                col_views_opt = cv;
                break :blk cv;
            };
            const lo = ci * CHUNK_ROWS;
            const hi = @min(t.src_tbl.rows, lo + CHUNK_ROWS);
            const n = hi - lo;
            for (t.src_tbl.cols, col_views) |c, *dst| dst.* = sliceColumn(c, lo, hi);
            var eval_arena = std.heap.ArenaAllocator.init(charged.allocator());
            defer eval_arena.deinit();
            var sel = filter_selection.SelectionVector.init(eval_arena.allocator(), n) catch |e| {
                t.chunk_errs[ci] = charged.refusal(e);
                continue;
            };
            filter_eval.evaluate(t.filter, &.{ .cols = col_views, .num_rows = n }, &sel, t.lookup, eval_arena.allocator()) catch |e| {
                t.chunk_errs[ci] = charged.refusal(e);
                continue;
            };
            @memcpy(t.chunk_masks[ci], sel.mask);
            t.chunk_counts[ci] = sel.count();
        }
    }
};

/// Evaluates a passthrough projection (with optional `WHERE`) from `src_tbl` into `dst_key` in `store`.
/// When unfiltered, zero-copies by retaining `ColOwner` references so unprojected columns are freed immediately
/// once `src_key` is dropped. Returns `false` if unsupported or budget refuses.
pub fn tryProjectToMemTable(
    store: *Store,
    src_tbl: *const MemTable,
    dst_key: []const u8,
    args: engine_types.QueryArgs,
    threads: usize,
) !bool {
    if (args.aggregate != null or args.group_by != null) return false;
    if (args.result_order.rows.len > 0 or args.result_order.limit != null or args.result_order.offset != 0) return false;

    var arena_state = std.heap.ArenaAllocator.init(store.gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const meta = try src_tbl.buildSyntheticMeta(arena);
    var cache: engine_types.bound_plan.Cache = .{ .ledger = &store.budget };
    defer cache.releaseProgram();
    const bound_args = args.withPlanCache(&cache);
    var proj = engine_projection.planProjection(arena, bound_args, &meta) catch return false;
    if (proj.row_keys.len > 0) return false;
    for (proj.output_specs) |spec| if (spec != .passthrough) return false;
    const names = try proj.names(arena);
    const ncols = proj.output_specs.len;
    if (args.diag) |d| d.execution_started = true;

    // Fast path: unfiltered passthrough projection -> zero-copy column retain!
    if (proj.filter == null) {
        const tbl = try MemTable.initEmpty(store.gpa, src_tbl.rows);
        var unpublished = true;
        var retained: usize = 0;
        defer if (unpublished) tbl.deinitUnpublished(retained);
        try tbl.allocArrays(ncols);
        const ma = tbl.meta_arena.allocator();
        for (proj.output_specs, names, 0..) |spec, name, i| {
            const ci = spec.passthrough.ci;
            tbl.cols[i] = src_tbl.cols[ci];
            tbl.elems[i] = try cloneSchemaElem(ma, src_tbl.elems[ci], name);
            tbl.decs[i] = src_tbl.decs[ci];
            tbl.names[i] = tbl.elems[i].name;
            src_tbl.owners[ci].retain();
            tbl.owners[i] = src_tbl.owners[ci];
            retained = i + 1;
        }
        try store.put(dst_key, tbl);
        unpublished = false;
        return true;
    }

    // Filtered passthrough projection: evaluate predicate in parallel chunks, then compact survivors.
    const filter = proj.filter.?;
    const rows = src_tbl.rows;
    const num_chunks = if (rows == 0) 0 else (rows + CHUNK_ROWS - 1) / CHUNK_ROWS;
    const lookup = try arena.alloc(?usize, src_tbl.cols.len);
    for (lookup, 0..) |*l, i| l.* = i;

    const chunk_masks = try arena.alloc([]u64, num_chunks);
    const chunk_counts = try arena.alloc(usize, num_chunks);
    const chunk_errs = try arena.alloc(?anyerror, num_chunks);
    @memset(chunk_counts, 0);
    @memset(chunk_errs, null);
    for (0..num_chunks) |ci| {
        const lo = ci * CHUNK_ROWS;
        const hi = @min(rows, lo + CHUNK_ROWS);
        const words = (hi - lo + 63) / 64;
        chunk_masks[ci] = try arena.alloc(u64, words);
    }

    if (num_chunks > 0) {
        var cursor: std.atomic.Value(usize) = .init(0);
        var tasks_buf: [256]FilterTask = undefined;
        const tw = @min(@as(usize, 256), @min(@max(@as(usize, 1), threads), num_chunks));
        for (tasks_buf[0..tw]) |*t| t.* = .{
            .gpa = store.gpa,
            .budget = &store.budget,
            .src_tbl = src_tbl,
            .filter = filter,
            .lookup = lookup,
            .chunk_masks = chunk_masks,
            .chunk_counts = chunk_counts,
            .chunk_errs = chunk_errs,
            .cursor = &cursor,
        };
        spawnTasks(FilterTask, tasks_buf[0..tw], FilterTask.run);
        for (chunk_errs) |e| if (e != null) return false;
    }

    var kept_rows: usize = 0;
    const chunk_offsets = try arena.alloc(usize, num_chunks);
    for (chunk_counts, chunk_offsets) |cnt, *off| {
        off.* = kept_rows;
        kept_rows += cnt;
    }

    // Check budget before allocating compacted output columns.
    var need_bytes: usize = 0;
    for (proj.output_specs) |spec| {
        const ci = spec.passthrough.ci;
        switch (src_tbl.cols[ci]) {
            inline else => |x, tag| {
                const T = @typeInfo(@TypeOf(x.values)).pointer.child;
                need_bytes +|= kept_rows *| @sizeOf(T);
                if (x.def_levels != null) need_bytes +|= kept_rows *| @sizeOf(u32);
                if (comptime tag == .string) {
                    var sb: usize = 0;
                    for (0..num_chunks) |ch| {
                        const lo = ch * CHUNK_ROWS;
                        for (chunk_masks[ch], 0..) |word_in, wi| {
                            var bits = word_in;
                            while (bits != 0) : (bits &= bits - 1) {
                                sb +|= x.values[lo + wi * 64 + @ctz(bits)].len;
                            }
                        }
                    }
                    need_bytes +|= sb;
                }
            },
        }
    }
    if (need_bytes > store.budget.available()) return false;

    const tbl = try MemTable.initEmpty(store.gpa, kept_rows);
    var unpublished = true;
    var owned_count: usize = 0;
    defer if (unpublished) tbl.deinitUnpublished(owned_count);
    try tbl.allocArrays(ncols);
    const ma = tbl.meta_arena.allocator();
    for (proj.output_specs, names, 0..) |spec, name, oi| {
        const ci = spec.passthrough.ci;
        const owner = ColOwner.create(store.gpa, &store.budget) catch return false;
        tbl.owners[oi] = owner;
        owned_count = oi + 1;
        const ca = owner.allocator();
        tbl.elems[oi] = try cloneSchemaElem(ma, src_tbl.elems[ci], name);
        tbl.decs[oi] = src_tbl.decs[ci];
        tbl.names[oi] = tbl.elems[oi].name;

        switch (src_tbl.cols[ci]) {
            inline else => |x, tag| {
                const T = @typeInfo(@TypeOf(x.values)).pointer.child;
                const vals = ca.alloc(T, kept_rows) catch return false;
                const defs: ?[]u32 = if (x.def_levels != null) (ca.alloc(u32, kept_rows) catch return false) else null;
                var blob: []u8 = &.{};
                var blob_at: usize = 0;
                if (comptime tag == .string) {
                    var sb: usize = 0;
                    for (0..num_chunks) |ch| {
                        const lo = ch * CHUNK_ROWS;
                        for (chunk_masks[ch], 0..) |word_in, wi| {
                            var bits = word_in;
                            while (bits != 0) : (bits &= bits - 1) {
                                sb += x.values[lo + wi * 64 + @ctz(bits)].len;
                            }
                        }
                    }
                    blob = ca.alloc(u8, sb) catch return false;
                }
                var any_null = false;
                var out_at: usize = 0;
                for (0..num_chunks) |ch| {
                    const lo = ch * CHUNK_ROWS;
                    for (chunk_masks[ch], 0..) |word_in, wi| {
                        var bits = word_in;
                        while (bits != 0) : (bits &= bits - 1) {
                            const row = lo + wi * 64 + @ctz(bits);
                            if (comptime tag == .string) {
                                const s = x.values[row];
                                if (s.len > 0) @memcpy(blob[blob_at..][0..s.len], s);
                                vals[out_at] = blob[blob_at..][0..s.len];
                                blob_at += s.len;
                            } else {
                                vals[out_at] = x.values[row];
                            }
                            if (defs) |d| {
                                const dv = x.def_levels.?[row];
                                d[out_at] = dv;
                                if (dv < x.max_def) any_null = true;
                            }
                            out_at += 1;
                        }
                    }
                }
                tbl.cols[oi] = @unionInit(Column, @tagName(tag), .{
                    .values = vals,
                    .def_levels = if (any_null) defs else null,
                    .max_def = if (any_null) x.max_def else 0,
                    .has_nulls = any_null,
                });
            },
        }
    }
    try store.put(dst_key, tbl);
    unpublished = false;
    return true;
}

pub fn isSupportedScalarAggCall(call: expr_agg.AggCall) bool {
    if (call.state or call.arg2 != null) return false;
    return switch (call.func) {
        .count, .sum, .min, .max, .avg => true,
        else => false,
    };
}

const ChunkWorker = struct {
    gpa: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    winners: *expr_agg.WinnerCharge,
    tbl: *const MemTable,
    calls: []const expr_agg.AggCall,
    filter: ?filter_ast.Filter,
    lookup: []const ?usize,
    chunk_accs: []expr_agg.Accumulator,
    chunk_matched: []u64,
    chunk_errs: []?anyerror,
    num_chunks: usize,
    cursor: *std.atomic.Value(usize),

    fn run(w: *@This()) void {
        var charged: core_memory.Charged = .{ .child = w.gpa, .budget = w.budget };
        var scratch = std.heap.ArenaAllocator.init(charged.allocator());
        defer scratch.deinit();
        var col_views_opt: ?[]Column = null;
        defer if (col_views_opt) |cv| charged.allocator().free(cv);

        while (true) {
            const ch = w.cursor.fetchAdd(1, .monotonic);
            if (ch >= w.num_chunks) return;
            const col_views = col_views_opt orelse blk: {
                const cv = charged.allocator().alloc(Column, w.tbl.cols.len) catch |e| {
                    w.chunk_errs[ch] = charged.refusal(e);
                    return;
                };
                col_views_opt = cv;
                break :blk cv;
            };
            _ = scratch.reset(.retain_capacity);
            const sa = scratch.allocator();
            const lo = ch * CHUNK_ROWS;
            const hi = @min(w.tbl.rows, lo + CHUNK_ROWS);
            const n = hi - lo;
            for (w.tbl.cols, col_views) |c, *dst| dst.* = sliceColumn(c, lo, hi);
            const batch: filter_eval.Batch = .{ .cols = col_views, .num_rows = n };
            var sel = filter_selection.SelectionVector.init(sa, n) catch |e| {
                w.chunk_errs[ch] = charged.refusal(e);
                continue;
            };
            if (w.filter) |f| {
                filter_eval.evaluate(f, &batch, &sel, w.lookup, sa) catch |e| {
                    w.chunk_errs[ch] = charged.refusal(e);
                    continue;
                };
            }
            w.chunk_matched[ch] = sel.count();
            if (w.chunk_matched[ch] == 0) continue;
            const base = ch * w.calls.len;
            for (w.calls, 0..) |call, ci| {
                expr_agg.updateOneWithCharge(sa, w.gpa, &w.chunk_accs[base + ci], call, &batch, w.lookup, &sel, w.winners) catch |e| {
                    w.chunk_errs[ch] = charged.refusal(e);
                    break;
                };
            }
        }
    }
};

/// Evaluates a scalar aggregate query over `tbl` in parallel fixed `65_536`-row chunks folded in strict
/// ascending chunk-index order, then delegates answer finalization/formatting/output to `engine.aggregate.answerAggregate`.
/// Returns `null` when the query shape is not a supported scalar aggregate (e.g. GROUP BY) so the caller
/// can materialize `tbl` and execute through the standard disk path.
pub fn tryExecuteScalarAgg(
    ctx: engine_types.Context,
    store: *Store,
    tbl: *const MemTable,
    initial_args: engine_types.QueryArgs,
) !?engine_types.AggResult {
    if (tbl.piped) |p| {
        var arena: std.heap.ArenaAllocator = .init(ctx.gpa);
        defer arena.deinit();
        return try p.finishQuery(ctx, arena.allocator(), initial_args);
    }
    if (initial_args.group_by != null) return null;
    if (initial_args.result_order.hidden.len > 0) return null;
    if (initial_args.plan_source == null) return null;
    if (initial_args.plan_source.?.join != null) return null;

    var arena_state = std.heap.ArenaAllocator.init(ctx.gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var cache: engine_types.bound_plan.Cache = .{ .ledger = &store.budget };
    defer cache.releaseProgram();
    const args = initial_args.withPlanCache(&cache);

    const t_start = nowMonoNs();
    const meta = try tbl.buildSyntheticMeta(arena);
    // Binding errors (missing columns, invalid types) propagate immediately just like disk execution.
    const bound_agg = (try args.boundAggregate(arena, &meta)) orelse return null;
    if (bound_agg.keys != null) return null;
    for (bound_agg.calls) |call| if (!isSupportedScalarAggCall(call)) return null;
    if (args.diag) |d| d.execution_started = true;

    const n_calls = bound_agg.calls.len;
    const rows = tbl.rows;
    const num_chunks = if (rows == 0) 0 else (rows + CHUNK_ROWS - 1) / CHUNK_ROWS;
    const threads = if (args.parallelism > 0) args.parallelism else system.discoverAvailableParallelism(ctx.env);

    // Derive funded worker count for parallel chunk evaluation.
    const per_worker_scratch: usize = 64 * 1024 + n_calls * @sizeOf(expr_agg.Accumulator);
    var funded_w: usize = @min(@as(usize, 256), @min(@max(@as(usize, 1), threads), @max(@as(usize, 1), num_chunks)));
    while (funded_w > 1 and funded_w *| per_worker_scratch > store.budget.available()) {
        funded_w -= 1;
    }

    const lookup = try arena.alloc(?usize, tbl.cols.len);
    for (lookup, 0..) |*l, i| l.* = i;

    const accs = try arena.alloc(expr_agg.Accumulator, n_calls);
    for (bound_agg.calls, accs) |call, *acc| acc.* = expr_agg.Accumulator.init(call);
    var accs_owned = true;
    defer if (accs_owned) @import("../core/scan/owned_merge.zig").freeOwnedAccumulatorStrings(ctx.gpa, accs);

    var total_matched: u64 = 0;
    if (num_chunks > 0) {
        const chunk_accs = try arena.alloc(expr_agg.Accumulator, num_chunks * n_calls);
        for (0..num_chunks) |ch| {
            for (bound_agg.calls, 0..) |call, ci| {
                chunk_accs[ch * n_calls + ci] = expr_agg.Accumulator.init(call);
            }
        }
        defer @import("../core/scan/owned_merge.zig").freeOwnedAccumulatorStrings(ctx.gpa, chunk_accs);

        const chunk_matched = try arena.alloc(u64, num_chunks);
        @memset(chunk_matched, 0);
        const chunk_errs = try arena.alloc(?anyerror, num_chunks);
        @memset(chunk_errs, null);

        var cursor: std.atomic.Value(usize) = .init(0);
        var winners: expr_agg.WinnerCharge = .{ .ledger = &store.budget };
        // Survivors are freed by the caller once the answer is formed; give back what the winners drew.
        defer winners.settle(0);
        const worker_winners = try winners.initWorkers(arena, funded_w);
        var workers_buf: [256]ChunkWorker = undefined;
        for (workers_buf[0..funded_w], 0..) |*w, wi| {
            w.* = .{
                .gpa = ctx.gpa,
                .budget = &store.budget,
                .winners = &worker_winners[wi],
                .tbl = tbl,
                .calls = bound_agg.calls,
                .filter = bound_agg.filter,
                .lookup = lookup,
                .chunk_accs = chunk_accs,
                .chunk_matched = chunk_matched,
                .chunk_errs = chunk_errs,
                .num_chunks = num_chunks,
                .cursor = &cursor,
            };
        }
        spawnTasks(ChunkWorker, workers_buf[0..funded_w], ChunkWorker.run);

        // Deterministic first-fault propagation in chunk order.
        for (chunk_errs) |maybe_err| {
            if (maybe_err) |e| return e;
        }

        // Fold chunk accumulators in strict ascending chunk index order for bit-identical DOUBLE sums/avgs
        // across all worker counts and repeated runs.
        for (0..num_chunks) |ch| {
            total_matched += chunk_matched[ch];
            if (chunk_matched[ch] == 0) continue;
            const base = ch * n_calls;
            for (0..n_calls) |ci| {
                try accs[ci].merge(chunk_accs[base + ci], ctx.gpa);
                // Ownership of any string winner moved or freed inside `merge`; clear source slot so defer won't double-free.
                chunk_accs[base + ci] = expr_agg.Accumulator.init(bound_agg.calls[ci]);
            }
        }
    }

    var output: scan.AggOutput = .{};
    // Until `r` takes it: `answerAggregate` frees `r.output` itself when it fails, so freeing it here too would free
    // it twice (a sum past INT64 refused as AggIntTooWide aborted the process).
    var output_owned = true;
    errdefer if (output_owned) output.deinit(ctx.gpa);
    const items = try ctx.gpa.alloc(scan.AggOutputItem, n_calls);
    @memset(items, .{ .alias = "", .value = .null_val });
    output.aggs = items;
    for (bound_agg.calls, items, accs) |call, *item, acc| {
        item.alias = try ctx.gpa.dupe(u8, call.alias);
        item.value = try scan.materializeOne(ctx.gpa, call, acc);
    }

    var t: engine_types.Timings = .{};
    t.decode_wall_ns = @intCast(nowMonoNs() - t_start);

    const passThroughSource = @import("../core/scan/owner_support.zig").passThroughSource;
    const agg_sources = try arena.alloc(?schema.SchemaElement, n_calls);
    for (bound_agg.calls, agg_sources) |call, *src| src.* = passThroughSource(call, &meta);

    var r: scan.MultiAggResult = .{
        .files_in = 1,
        .rows_in = @intCast(rows),
        .rows_scanned = @intCast(rows),
        .rows_matched = @intCast(total_matched),
        .bytes_in = 0,
        .row_groups_in = 1,
        .row_groups_pruned = 0,
        .cols_stat_pruned = 0,
        .timings = .{},
        .output = output,
        .visible_cols = null,
        .state = .{
            .accumulators = accs,
            .agg_calls = bound_agg.calls,
            .agg_sources = agg_sources,
        },
    };
    accs_owned = false;
    output_owned = false;

    const NoopCheck = struct {
        fn check(_: *const anyopaque) anyerror!void {}
    };
    var dummy: u8 = 0;
    return try engine_aggregate.answerAggregate(
        ctx,
        arena,
        args,
        &r,
        &store.budget,
        &t,
        .{},
        .{ .ctx = &dummy, .check = NoopCheck.check },
        null,
        null,
    );
}

/// Direct Parquet output for plain-row passthrough queries over `tbl` (no ORDER BY, no LIMIT/OFFSET, no WHERE,
/// no bloom filters, no columnar sink). Returns `null` for any other shape so the caller falls back cleanly.
pub fn tryWriteParquetFinal(
    ctx: engine_types.Context,
    store: *Store,
    tbl: *const MemTable,
    initial_args: engine_types.QueryArgs,
    fd: local_fs.fd_t,
) !?engine_types.WriteResult {
    if (initial_args.aggregate != null or initial_args.group_by != null) return null;
    if (initial_args.bloom_filters.len > 0 or initial_args.columnar_sink != null) return null;
    if (initial_args.result_order.rows.len > 0 or initial_args.result_order.limit != null or initial_args.result_order.offset != 0) return null;
    if (initial_args.plan_source == null) return null;
    if (initial_args.plan_source.?.join != null) return null;

    var arena_state = std.heap.ArenaAllocator.init(ctx.gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var cache: engine_types.bound_plan.Cache = .{ .ledger = &store.budget };
    defer cache.releaseProgram();
    const args = initial_args.withPlanCache(&cache);

    const t_start = nowMonoNs();
    const meta = try tbl.buildSyntheticMeta(arena);
    var proj = try engine_projection.planProjection(arena, args, &meta);
    if (proj.filter != null or proj.row_keys.len > 0) return null;
    for (proj.output_specs) |spec| if (spec != .passthrough) return null;

    const names = try proj.names(arena);
    if (args.diag) |d| d.execution_started = true;
    const out_cols = try arena.alloc(expr_agg.OutputCol, proj.output_specs.len);
    for (proj.output_specs, names, out_cols) |spec, name, *dst| {
        dst.* = tbl.outputCol(spec.passthrough.ci, name);
    }

    const threads = if (args.parallelism > 0) args.parallelism else system.discoverAvailableParallelism(ctx.env);
    const codec = args.codec orelse .SNAPPY;
    var fd_sink: engine_write.FdSink = .{ .fd = fd };
    const out_started = nowMonoNs();
    const bytes_out = try consumer.writeAggregateRows(
        arena,
        fd_sink.sink(),
        out_cols,
        @intCast(tbl.rows),
        codec,
        .{ .lambda = args.compress_priority.lambda() },
        .{
            .parquet_version = args.parquet_version,
            .dictionary_bloom = args.bloom_filters_enabled,
            .workers = @max(@as(usize, 1), threads),
            .budget = store.budget.available(),
            .ledger = &store.budget,
        },
    );

    var t: engine_types.Timings = .{};
    t.output_started_ns = out_started;
    t.decode_wall_ns = @intCast(out_started - t_start);
    return .{
        .files_in = 1,
        .rows_in = @intCast(tbl.rows),
        .rows_scanned = @intCast(tbl.rows),
        .rows_matched = @intCast(tbl.rows),
        .bytes_in = 0,
        .bytes_out = bytes_out,
        .row_groups_in = 1,
        .row_groups_kept = 1,
        .row_groups_pruned = 0,
        .timings = t,
        .codec = codec,
    };
}

// ============================================================
// Unit Tests
// ============================================================

test "mem_stage: ColOwner refcounting and Store lifecycle return 100% of budget credit" {
    const t = std.testing;
    var store = Store.init(t.allocator, 4 << 20);
    defer store.deinit();

    const tbl = try t.allocator.create(MemTable);
    const o0 = try ColOwner.create(t.allocator, &store.budget);
    const o1 = try ColOwner.create(t.allocator, &store.budget);
    const v0 = try o0.allocator().alloc(i64, 1024);
    const v1 = try o1.allocator().alloc(f64, 1024);
    for (v0, v1, 0..) |*a, *b, i| {
        a.* = @intCast(i);
        b.* = @as(f64, @floatFromInt(i)) * 0.25;
    }
    var ma = std.heap.ArenaAllocator.init(t.allocator);
    const e0 = try cloneSchemaElem(ma.allocator(), .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "id",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    }, null);
    const e1 = try cloneSchemaElem(ma.allocator(), .{
        .type = .DOUBLE,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "x",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    }, null);
    tbl.* = .{
        .gpa = t.allocator,
        .rows = 1024,
        .cols = try t.allocator.dupe(Column, &.{
            .{ .i64 = .{ .values = v0 } },
            .{ .f64 = .{ .values = v1 } },
        }),
        .elems = try t.allocator.dupe(schema.SchemaElement, &.{ e0, e1 }),
        .decs = try t.allocator.dupe(?expr_ast.Dec, &.{ null, null }),
        .names = try t.allocator.dupe([]const u8, &.{ e0.name, e1.name }),
        .owners = try t.allocator.dupe(*ColOwner, &.{ o0, o1 }),
        .meta_arena = ma,
    };
    try store.put("s0.parquet", tbl);
    const used_before = store.budget.used.load(.monotonic);
    try t.expect(used_before >= 1024 * 16);

    try t.expect(try store.renameColumns("s0.parquet", "s1.parquet", &.{"renamed_id"}));
    try t.expect(store.get("s0.parquet") == null);
    const renamed = store.get("s1.parquet").?;
    try t.expectEqualStrings("renamed_id", renamed.names[0]);
    try t.expectEqualStrings("x", renamed.names[1]);
    try t.expectEqual(used_before, store.budget.used.load(.monotonic));

    store.remove("s1.parquet");
    try t.expectEqual(@as(usize, 0), store.budget.used.load(.monotonic));
}

test "mem_stage: tryExecuteScalarAgg is bit-identical across worker counts on DOUBLE, NULLs, signed zeros" {
    const t = std.testing;
    const n: usize = CHUNK_ROWS * 3 + 137;
    var store = Store.init(t.allocator, 64 << 20);
    defer store.deinit();

    const o0 = try ColOwner.create(t.allocator, &store.budget);
    const o1 = try ColOwner.create(t.allocator, &store.budget);
    const ids = try o0.allocator().alloc(i64, n);
    const vals = try o1.allocator().alloc(f64, n);
    const defs = try o1.allocator().alloc(u32, n);
    for (0..n) |i| {
        ids[i] = @intCast(i);
        if (i % 19 == 0) {
            vals[i] = 0.0;
            defs[i] = 0;
        } else if (i % 23 == 0) {
            vals[i] = -0.0;
            defs[i] = 1;
        } else {
            vals[i] = @as(f64, @floatFromInt((i * 7919) % 100003)) * 1e-5;
            defs[i] = 1;
        }
    }

    var ma = std.heap.ArenaAllocator.init(t.allocator);
    const e0 = try cloneSchemaElem(ma.allocator(), .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "id",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    }, null);
    const e1 = try cloneSchemaElem(ma.allocator(), .{
        .type = .DOUBLE,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "v",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    }, null);
    const tbl = try t.allocator.create(MemTable);
    tbl.* = .{
        .gpa = t.allocator,
        .rows = n,
        .cols = try t.allocator.dupe(Column, &.{
            .{ .i64 = .{ .values = ids } },
            .{ .f64 = .{ .values = vals, .def_levels = defs, .max_def = 1, .has_nulls = true } },
        }),
        .elems = try t.allocator.dupe(schema.SchemaElement, &.{ e0, e1 }),
        .decs = try t.allocator.dupe(?expr_ast.Dec, &.{ null, null }),
        .names = try t.allocator.dupe([]const u8, &.{ e0.name, e1.name }),
        .owners = try t.allocator.dupe(*ColOwner, &.{ o0, o1 }),
        .meta_arena = ma,
    };
    try store.put("mem_test.parquet", tbl);

    const syntax = @import("../core/expr/syntax.zig");
    const meaning = @import("../core/meaning.zig");
    const meaning_plan = @import("meaning_plan.zig");
    const calls = [_]syntax.Aggregate{
        .{ .func = .count, .arg = null, .where = null, .alias = "c", .default_name = "count(*)" },
        .{ .func = .sum, .arg = .{ .column = "v" }, .where = null, .alias = "s", .default_name = null },
        .{ .func = .avg, .arg = .{ .column = "v" }, .where = null, .alias = "a", .default_name = null },
    };
    const sq: syntax.Query = .{ .aggregate = true, .calls = &calls };
    const pq = meaning.ParsedQuery.fromSyntax(&sq, meaning.Rules.sql, .{}, null);
    const ctx: engine_types.Context = .{ .gpa = t.allocator, .io = std.testing.io, .env = .empty };

    var ref_bytes: ?[]u8 = null;
    defer if (ref_bytes) |b| t.allocator.free(b);

    for ([_]usize{ 1, 2, 3, 5, 8 }) |workers| {
        var out_sink: std.Io.Writer.Allocating = .init(t.allocator);
        defer out_sink.deinit();
        const qargs: engine_types.QueryArgs = .{
            .inputs = &.{"mem_test.parquet"},
            .plan_source = meaning_plan.source(&pq),
            .aggregate = "count(*),sum(v),avg(v)",
            .parallelism = workers,
            .max_memory = 64 << 20,
            .text_output = .{ .format = .jsonl, .sink = &out_sink.writer },
        };
        var res = (try tryExecuteScalarAgg(ctx, &store, tbl, qargs)).?;
        defer res.deinit(t.allocator);
        if (ref_bytes) |want| {
            try t.expectEqualStrings(want, out_sink.written());
        } else {
            ref_bytes = try t.allocator.dupe(u8, out_sink.written());
        }
    }
    try t.expect(ref_bytes != null and ref_bytes.?.len > 0);
}

test "mem_stage: Capture declines cleanly under tight budget and rolls back 100% of credit" {
    const t = std.testing;
    var store = Store.init(t.allocator, 4096); // far too small for 1024 i64s * 2
    defer store.deinit();

    const elems = [_]schema.SchemaElement{.{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "id",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    }};
    var vals: [1024]i64 = undefined;
    for (&vals, 0..) |*v, i| v.* = @intCast(i);
    var col_bufs = [_]consumer.OutputAggregator.ColumnBuf{.{ .i64 = .{} }};
    try col_bufs[0].i64.values.appendSlice(t.allocator, &vals);
    defer col_bufs[0].i64.values.deinit(t.allocator);
    var paths_buf: [1][]const []const u8 = .{&.{"id"}};
    const agg: consumer.OutputAggregator = .{
        .arena = t.allocator,
        .cols = &col_bufs,
        .schema_elems = @constCast(&elems),
        .paths = &paths_buf,
        .num_rows = 1024,
        .captured = true,
    };

    var cap: Capture = .{ .store = &store, .key = "cap.parquet" };
    defer cap.deinit();
    try t.expectError(error.MemCaptureDeclined, cap.acceptRange(&agg, &.{"id"}, 0, 1024));
    try t.expect(cap.declined);
    try t.expect(store.get("cap.parquet") == null);
    try t.expectEqual(@as(usize, 0), store.budget.used.load(.monotonic));
}

test "mem_stage: tryProjectToMemTable zero-copy and filtered projection plus empty/string scalar agg" {
    const t = std.testing;
    const syntax = @import("../core/expr/syntax.zig");
    const syntax_plan = @import("syntax_plan.zig");

    var store = Store.init(t.allocator, 32 << 20);
    defer store.deinit();

    const n: usize = 2000;
    const o0 = try ColOwner.create(t.allocator, &store.budget);
    const o1 = try ColOwner.create(t.allocator, &store.budget);
    const ids = try o0.allocator().alloc(i64, n);
    const strs = try o1.allocator().alloc([]const u8, n);
    const sdefs = try o1.allocator().alloc(u32, n);
    const pool = [_][]const u8{ "alpha", "beta", "gamma", "delta", "zeta" };
    for (0..n) |i| {
        ids[i] = @intCast(i);
        if (i % 10 == 0) {
            strs[i] = "";
            sdefs[i] = 0;
        } else {
            strs[i] = pool[i % pool.len];
            sdefs[i] = 1;
        }
    }
    var ma = std.heap.ArenaAllocator.init(t.allocator);
    const e0 = try cloneSchemaElem(ma.allocator(), .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "id",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    }, null);
    const e1 = try cloneSchemaElem(ma.allocator(), .{
        .type = .BYTE_ARRAY,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "s",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    }, null);
    const tbl = try t.allocator.create(MemTable);
    tbl.* = .{
        .gpa = t.allocator,
        .rows = n,
        .cols = try t.allocator.dupe(Column, &.{
            .{ .i64 = .{ .values = ids } },
            .{ .string = .{ .values = strs, .def_levels = sdefs, .max_def = 1, .has_nulls = true } },
        }),
        .elems = try t.allocator.dupe(schema.SchemaElement, &.{ e0, e1 }),
        .decs = try t.allocator.dupe(?expr_ast.Dec, &.{ null, null }),
        .names = try t.allocator.dupe([]const u8, &.{ e0.name, e1.name }),
        .owners = try t.allocator.dupe(*ColOwner, &.{ o0, o1 }),
        .meta_arena = ma,
    };
    try store.put("src.parquet", tbl);

    // 1. Unfiltered passthrough projection of just `id` -> zero-copy retain, dropping `src` frees `s` immediately!
    const used_both = store.budget.used.load(.monotonic);
    const proj_items = [_]syntax.SelectItem{.{ .expr = .{ .column = "id" }, .alias = "id" }};
    const sq_proj: syntax.Query = .{ .aggregate = false, .select = &proj_items };
    try t.expect(try tryProjectToMemTable(&store, tbl, "proj.parquet", .{
        .inputs = &.{"src.parquet"},
        .plan_source = syntax_plan.source(&sq_proj),
    }, 2));
    store.remove("src.parquet");
    const used_one = store.budget.used.load(.monotonic);
    try t.expect(used_one < used_both);

    // 2. Filtered passthrough projection (`WHERE id >= 1995`) -> 5 rows kept.
    const filter_node: syntax.Predicate = .{ .comparison = .{
        .operand = .{ .column = "id" },
        .op = .GtEq,
        .value = .{ .sql_int = "1995" },
    } };
    const sq_filt: syntax.Query = .{ .aggregate = false, .select = &proj_items, .filter = filter_node };
    try t.expect(try tryProjectToMemTable(&store, store.get("proj.parquet").?, "filt.parquet", .{
        .inputs = &.{"proj.parquet"},
        .plan_source = syntax_plan.source(&sq_filt),
    }, 2));
    const filt_tbl = store.get("filt.parquet").?;
    try t.expectEqual(@as(usize, 5), filt_tbl.rows);
    try t.expectEqualSlices(i64, &.{ 1995, 1996, 1997, 1998, 1999 }, filt_tbl.cols[0].i64.values);

    // 3. Scalar aggregate on empty filtered table (`WHERE id < 0`) -> count=0, sum=null, no crash.
    const empty_filter: syntax.Predicate = .{ .comparison = .{
        .operand = .{ .column = "id" },
        .op = .Lt,
        .value = .{ .sql_int = "0" },
    } };
    const agg_calls = [_]syntax.Aggregate{
        .{ .func = .count, .arg = null, .where = null, .alias = "c", .default_name = "count(*)" },
        .{ .func = .sum, .arg = .{ .column = "id" }, .where = null, .alias = "s", .default_name = null },
    };
    const sq_empty_agg: syntax.Query = .{ .aggregate = true, .calls = &agg_calls, .filter = empty_filter };
    const pq_empty_agg = @import("../core/meaning.zig").ParsedQuery.fromSyntax(&sq_empty_agg, @import("../core/meaning.zig").Rules.sql, .{}, null);
    var out_sink: std.Io.Writer.Allocating = .init(t.allocator);
    defer out_sink.deinit();
    const ctx: engine_types.Context = .{ .gpa = t.allocator, .io = std.testing.io, .env = .empty };
    var res = (try tryExecuteScalarAgg(ctx, &store, filt_tbl, .{
        .inputs = &.{"filt.parquet"},
        .plan_source = @import("meaning_plan.zig").source(&pq_empty_agg),
        .aggregate = "count(*),sum(id)",
        .parallelism = 4,
        .max_memory = 32 << 20,
        .text_output = .{ .format = .jsonl, .sink = &out_sink.writer },
    })).?;
    defer res.deinit(t.allocator);
    try t.expectEqualStrings("{\"c\":0,\"s\":null}\n", out_sink.written());

    store.remove("proj.parquet");
    store.remove("filt.parquet");
    try t.expectEqual(@as(usize, 0), store.budget.used.load(.monotonic));
}

/// A two-column table of `rows` rows: `id` and a required string `s` whose every value is `big`, borrowed.
fn bigStringTable(store: *Store, rows: usize, big: []const u8) !*MemTable {
    const t = std.testing;
    const o0 = try ColOwner.create(t.allocator, &store.budget);
    const o1 = try ColOwner.create(t.allocator, &store.budget);
    const ids = try o0.allocator().alloc(i64, rows);
    const strs = try o1.allocator().alloc([]const u8, rows);
    for (ids, strs, 0..) |*id, *s, i| {
        id.* = @intCast(i);
        s.* = big;
    }
    var ma = std.heap.ArenaAllocator.init(t.allocator);
    const e0 = try cloneSchemaElem(ma.allocator(), .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null }, null);
    const e1 = try cloneSchemaElem(ma.allocator(), .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "s", .num_children = null, .scale = null, .precision = null, .field_id = null }, null);
    const tbl = try t.allocator.create(MemTable);
    tbl.* = .{
        .gpa = t.allocator,
        .rows = rows,
        .cols = try t.allocator.dupe(Column, &.{ .{ .i64 = .{ .values = ids } }, .{ .string = .{ .values = strs } } }),
        .elems = try t.allocator.dupe(schema.SchemaElement, &.{ e0, e1 }),
        .decs = try t.allocator.dupe(?expr_ast.Dec, &.{ null, null }),
        .names = try t.allocator.dupe([]const u8, &.{ e0.name, e1.name }),
        .owners = try t.allocator.dupe(*ColOwner, &.{ o0, o1 }),
        .meta_arena = ma,
    };
    return tbl;
}

test "mem_stage: string MIN/MAX winners and chunk scratch are charged to the ledger and refused cleanly" {
    const t = std.testing;
    const syntax = @import("../core/expr/syntax.zig");
    const syntax_plan = @import("syntax_plan.zig");
    const big = try t.allocator.alloc(u8, 256 << 10);
    defer t.allocator.free(big);
    @memset(big, 'k');
    var store = Store.init(t.allocator, 64 << 20);
    defer store.deinit();
    const tbl = try bigStringTable(&store, CHUNK_ROWS * 3, big);
    try store.put("big.parquet", tbl);
    const baseline = store.budget.used.load(.monotonic);

    const calls = [_]syntax.Aggregate{
        .{ .func = .min, .arg = .{ .column = "s" }, .where = null, .alias = "lo", .default_name = null },
        .{ .func = .max, .arg = .{ .column = "s" }, .where = null, .alias = "hi", .default_name = null },
    };
    const sq: syntax.Query = .{ .aggregate = true, .calls = &calls };
    const pq = @import("../core/meaning.zig").ParsedQuery.fromSyntax(&sq, @import("../core/meaning.zig").Rules.sql, .{}, null);
    const ctx: engine_types.Context = .{ .gpa = t.allocator, .io = std.testing.io, .env = .empty };
    var out_sink: std.Io.Writer.Allocating = .init(t.allocator);
    defer out_sink.deinit();
    const qargs: engine_types.QueryArgs = .{
        .inputs = &.{"big.parquet"},
        .plan_source = @import("meaning_plan.zig").source(&pq),
        .aggregate = "min(s) AS lo,max(s) AS hi",
        .parallelism = 2,
        .text_output = .{ .format = .jsonl, .sink = &out_sink.writer },
    };

    // Room for the table and scratch but not for three chunks' 256 KiB winners twice over.
    store.budget.limit = baseline + (400 << 10);
    try t.expectError(error.ExceededMemoryBudget, tryExecuteScalarAgg(ctx, &store, tbl, qargs));
    try t.expectEqual(baseline, store.budget.used.load(.monotonic));

    // With room the same query answers, and everything it drew is back once the result is dropped.
    store.budget.limit = baseline + (32 << 20);
    var res = (try tryExecuteScalarAgg(ctx, &store, tbl, qargs)).?;
    try t.expect(std.mem.count(u8, out_sink.written(), "kkkk") > 0);
    res.deinit(t.allocator);
    try t.expectEqual(baseline, store.budget.used.load(.monotonic));

    // A filter that keeps nothing still draws its per-chunk scratch from the ledger.
    const none: syntax.Predicate = .{ .comparison = .{ .operand = .{ .column = "id" }, .op = .Lt, .value = .{ .sql_int = "0" } } };
    const proj_items = [_]syntax.SelectItem{.{ .expr = .{ .column = "id" }, .alias = "id" }};
    const sq_f: syntax.Query = .{ .aggregate = false, .select = &proj_items, .filter = none };
    store.budget.peak.store(baseline, .monotonic);
    try t.expect(try tryProjectToMemTable(&store, tbl, "none.parquet", .{
        .inputs = &.{"big.parquet"},
        .plan_source = syntax_plan.source(&sq_f),
    }, 2));
    try t.expect(store.budget.peak.load(.monotonic) >= baseline + CHUNK_ROWS / 8);
    store.remove("none.parquet");
    try t.expectEqual(baseline, store.budget.used.load(.monotonic));
}

test "mem_stage: tryLoadSimpleSelect gives back every column and credit whichever allocation refuses" {
    const t = std.testing;
    const input = "ci/fixtures/parquet/nullable_mix.parquet";
    std.Io.Dir.cwd().access(t.io, input, .{}) catch return error.SkipZigTest;
    // One worker: the failing allocator counts without a lock. Each run refuses its `fail_index`-th allocation, so every
    // `catch return false` of the load is reached in turn; the testing allocator then finds whatever was kept.
    var fail_index: usize = 0;
    var loaded = false;
    while (fail_index < 2000) : (fail_index += 1) {
        var failing = t.FailingAllocator.init(t.allocator, .{ .fail_index = fail_index });
        const gpa = failing.allocator();
        var store = Store.init(gpa, 256 << 20);
        defer store.deinit();
        const ctx: engine_types.Context = .{ .gpa = gpa, .env = .empty, .io = t.io };
        const got = tryLoadSimpleSelect(ctx, &store, "t", .{ .inputs = &.{input} }, 1) catch false;
        try t.expectEqual(got, store.tables.count() == 1);
        if (!got) try t.expectEqual(@as(usize, 0), store.budget.used.load(.monotonic));
        if (!failing.has_induced_failure) {
            loaded = got;
            break;
        }
    }
    try t.expect(loaded);
}

fn makeTestTwoColTable(store: *Store, rows: usize, with_nulls: bool) !*MemTable {
    const gpa = store.gpa;
    const o0 = try ColOwner.create(gpa, &store.budget);
    errdefer o0.release();
    const o1 = try ColOwner.create(gpa, &store.budget);
    errdefer o1.release();

    const ids = try o0.allocator().alloc(i64, rows);
    const strs = try o1.allocator().alloc([]const u8, rows);
    const defs: ?[]u32 = if (with_nulls) try o1.allocator().alloc(u32, rows) else null;
    const blob = try o1.allocator().alloc(u8, rows * 4);
    for (0..rows) |i| {
        ids[i] = @intCast(i);
        const off = i * 4;
        @memcpy(blob[off..][0..4], "abcd");
        strs[i] = blob[off..][0..4];
        if (defs) |d| d[i] = if (i % 2 == 0) 1 else 0;
    }

    var ma = std.heap.ArenaAllocator.init(gpa);
    errdefer ma.deinit();
    const e0 = try cloneSchemaElem(ma.allocator(), .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .REQUIRED,
        .name = "id",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    }, null);
    const e1 = try cloneSchemaElem(ma.allocator(), .{
        .type = .BYTE_ARRAY,
        .type_length = null,
        .repetition_type = if (with_nulls) .OPTIONAL else .REQUIRED,
        .name = "s",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    }, null);

    const tbl = try gpa.create(MemTable);
    errdefer gpa.destroy(tbl);
    tbl.* = .{
        .gpa = gpa,
        .rows = rows,
        .cols = &.{},
        .elems = &.{},
        .decs = &.{},
        .names = &.{},
        .owners = &.{},
        .meta_arena = ma,
    };
    errdefer {
        gpa.free(tbl.cols);
        gpa.free(tbl.elems);
        gpa.free(tbl.decs);
        gpa.free(tbl.names);
        gpa.free(tbl.owners);
    }
    tbl.cols = try gpa.dupe(Column, &.{
        .{ .i64 = .{ .values = ids } },
        .{ .string = .{
            .values = strs,
            .def_levels = defs,
            .max_def = if (with_nulls) 1 else 0,
            .has_nulls = with_nulls,
        } },
    });
    tbl.elems = try gpa.dupe(schema.SchemaElement, &.{ e0, e1 });
    tbl.decs = try gpa.dupe(?expr_ast.Dec, &.{ null, null });
    tbl.names = try gpa.dupe([]const u8, &.{ e0.name, e1.name });
    tbl.owners = try gpa.dupe(*ColOwner, &.{ o0, o1 });
    return tbl;
}

test "mem_stage: tryProjectToMemTable returns columns and budget credit on every decline or OOM" {
    const t = std.testing;
    const syntax = @import("../core/expr/syntax.zig");
    const syntax_plan = @import("syntax_plan.zig");

    const proj_items = [_]syntax.SelectItem{
        .{ .expr = .{ .column = "id" }, .alias = "id" },
        .{ .expr = .{ .column = "s" }, .alias = "s" },
    };
    const ge0: syntax.Predicate = .{ .comparison = .{ .operand = .{ .column = "id" }, .op = .GtEq, .value = .{ .sql_int = "0" } } };
    const sq_filt: syntax.Query = .{ .aggregate = false, .select = &proj_items, .filter = ge0 };
    const sq_unfilt: syntax.Query = .{ .aggregate = false, .select = &proj_items };

    inline for (.{ sq_filt, sq_unfilt }) |sq| {
        var offset: usize = 0;
        var succeeded = false;
        while (offset < 256) : (offset += 1) {
            var failing = t.FailingAllocator.init(t.allocator, .{});
            const gpa = failing.allocator();
            var store = Store.init(gpa, 16 << 20);
            defer {
                failing.fail_index = std.math.maxInt(usize);
                store.deinit();
            }
            const src = try makeTestTwoColTable(&store, 64, true);
            try store.put("src.parquet", src);
            const baseline = store.budget.used.load(.monotonic);

            failing.fail_index = failing.alloc_index + offset;
            const got = tryProjectToMemTable(&store, src, "dst.parquet", .{
                .inputs = &.{"src.parquet"},
                .plan_source = syntax_plan.source(&sq),
            }, 1) catch false;

            try t.expectEqual(got, store.get("dst.parquet") != null);
            if (!got) {
                try t.expectEqual(baseline, store.budget.used.load(.monotonic));
            }
            if (!failing.has_induced_failure) {
                succeeded = got;
                break;
            }
        }
        try t.expect(succeeded);
    }

    // Pure budget-denial decline leaves the store and budget credit untouched.
    var store = Store.init(t.allocator, 16 << 20);
    defer store.deinit();
    const src = try makeTestTwoColTable(&store, 64, true);
    try store.put("src.parquet", src);
    const baseline = store.budget.used.load(.monotonic);
    store.budget.limit = baseline + 1;
    try t.expect(!(try tryProjectToMemTable(&store, src, "dst.parquet", .{
        .inputs = &.{"src.parquet"},
        .plan_source = syntax_plan.source(&sq_filt),
    }, 1)));
    try t.expect(store.get("dst.parquet") == null);
    try t.expectEqual(baseline, store.budget.used.load(.monotonic));
}

test "mem_stage: Store.renameColumns releases partially retained owners on OOM" {
    const t = std.testing;
    var offset: usize = 0;
    var succeeded = false;
    while (offset < 128) : (offset += 1) {
        var failing = t.FailingAllocator.init(t.allocator, .{});
        const gpa = failing.allocator();
        var store = Store.init(gpa, 16 << 20);
        defer {
            failing.fail_index = std.math.maxInt(usize);
            store.deinit();
        }
        const src = try makeTestTwoColTable(&store, 16, true);
        try store.put("src.parquet", src);
        const baseline = store.budget.used.load(.monotonic);

        failing.fail_index = failing.alloc_index + offset;
        const renamed = store.renameColumns("src.parquet", "dst.parquet", &.{ "a", "b" }) catch |err| blk: {
            try t.expectEqual(error.OutOfMemory, err);
            try t.expectEqual(@as(usize, 1), src.owners[0].refs);
            try t.expectEqual(@as(usize, 1), src.owners[1].refs);
            try t.expect(store.get("src.parquet") != null);
            try t.expect(store.get("dst.parquet") == null);
            try t.expectEqual(baseline, store.budget.used.load(.monotonic));
            break :blk false;
        };

        if (!failing.has_induced_failure) {
            try t.expect(renamed);
            try t.expect(store.get("src.parquet") == null);
            try t.expect(store.get("dst.parquet") != null);
            succeeded = true;
            break;
        }
    }
    try t.expect(succeeded);
}

test "mem_stage: FilterTask and ChunkWorker never write chunk_errs[0] when not owning chunk 0" {
    const t = std.testing;
    const syntax = @import("../core/expr/syntax.zig");
    const syntax_plan = @import("syntax_plan.zig");

    var store = Store.init(t.allocator, 64 << 20);
    defer store.deinit();
    const tbl = try makeTestTwoColTable(&store, CHUNK_ROWS + 1, false);
    try store.put("tbl.parquet", tbl);
    const baseline = store.budget.used.load(.monotonic);

    // 1) FilterTask owning only chunk 1 with zero budget headroom must not write chunk_errs[0].
    {
        var empty_budget: core_memory.SharedBudget = .{ .limit = 0 };
        var filter_errs = [_]?anyerror{ null, null };
        var counts = [_]usize{ 0, 0 };
        var mask0: [(CHUNK_ROWS + 63) / 64]u64 = @splat(0);
        var mask1 = [_]u64{0};
        const masks = [_][]u64{ &mask0, &mask1 };
        const lookup = [_]?usize{ 0, 1 };
        var cursor: std.atomic.Value(usize) = .init(1);
        var task: FilterTask = .{
            .gpa = t.allocator,
            .budget = &empty_budget,
            .src_tbl = tbl,
            .filter = .{ .int64 = .{ .col_idx = 0, .op = .GtEq, .value = 0 } },
            .lookup = &lookup,
            .chunk_masks = &masks,
            .chunk_counts = &counts,
            .chunk_errs = &filter_errs,
            .cursor = &cursor,
        };
        task.run();
        try t.expectEqual(@as(?anyerror, null), filter_errs[0]);
        try t.expect(filter_errs[1] != null);
    }

    // 2) ChunkWorker owning only chunk 1 with zero budget headroom must not write chunk_errs[0].
    {
        var empty_budget: core_memory.SharedBudget = .{ .limit = 0 };
        var winners: expr_agg.WinnerCharge = .{ .ledger = &empty_budget };
        defer winners.settle(0);
        const call: expr_agg.AggCall = .{
            .func = .count,
            .arg = null,
            .where = null,
            .alias = "c",
            .result = .i64,
        };
        var accs = [_]expr_agg.Accumulator{
            expr_agg.Accumulator.init(call),
            expr_agg.Accumulator.init(call),
        };
        var matched = [_]u64{ 0, 0 };
        var agg_errs = [_]?anyerror{ null, null };
        const lookup = [_]?usize{ 0, 1 };
        var cursor: std.atomic.Value(usize) = .init(1);
        var worker: ChunkWorker = .{
            .gpa = t.allocator,
            .budget = &empty_budget,
            .winners = &winners,
            .tbl = tbl,
            .calls = &.{call},
            .filter = null,
            .lookup = &lookup,
            .chunk_accs = &accs,
            .chunk_matched = &matched,
            .chunk_errs = &agg_errs,
            .num_chunks = 2,
            .cursor = &cursor,
        };
        worker.run();
        try t.expectEqual(@as(?anyerror, null), agg_errs[0]);
        try t.expectEqual(@as(?anyerror, error.ExceededMemoryBudget), agg_errs[1]);
    }

    // 3) Multi-threaded zero-headroom refusals in tryProjectToMemTable and tryExecuteScalarAgg unwind cleanly.
    const multi_tbl = try makeTestTwoColTable(&store, CHUNK_ROWS * 4, false);
    try store.put("multi.parquet", multi_tbl);
    const multi_base = store.budget.used.load(.monotonic);
    store.budget.limit = multi_base;

    const proj_items = [_]syntax.SelectItem{.{ .expr = .{ .column = "id" }, .alias = "id" }};
    const ge0: syntax.Predicate = .{ .comparison = .{ .operand = .{ .column = "id" }, .op = .GtEq, .value = .{ .sql_int = "0" } } };
    const sq_filt: syntax.Query = .{ .aggregate = false, .select = &proj_items, .filter = ge0 };
    try t.expect(!(try tryProjectToMemTable(&store, multi_tbl, "fail.parquet", .{
        .inputs = &.{"multi.parquet"},
        .plan_source = syntax_plan.source(&sq_filt),
    }, 8)));
    try t.expectEqual(multi_base, store.budget.used.load(.monotonic));

    const calls = [_]syntax.Aggregate{
        .{ .func = .count, .arg = null, .where = null, .alias = "c", .default_name = null },
    };
    const sq_agg: syntax.Query = .{ .aggregate = true, .calls = &calls };
    const pq_agg = @import("../core/meaning.zig").ParsedQuery.fromSyntax(&sq_agg, @import("../core/meaning.zig").Rules.sql, .{}, null);
    const ctx: engine_types.Context = .{ .gpa = t.allocator, .io = t.io, .env = .empty };
    var out_sink: std.Io.Writer.Allocating = .init(t.allocator);
    defer out_sink.deinit();
    try t.expectError(error.ExceededMemoryBudget, tryExecuteScalarAgg(ctx, &store, multi_tbl, .{
        .inputs = &.{"multi.parquet"},
        .plan_source = @import("meaning_plan.zig").source(&pq_agg),
        .aggregate = "count(*) AS c",
        .parallelism = 4,
        .text_output = .{ .format = .jsonl, .sink = &out_sink.writer },
    }));
    try t.expectEqual(multi_base, store.budget.used.load(.monotonic));
    _ = baseline;
}

test "mem_stage: mergeMemTables gives back everything on OOM at every allocation" {
    const t = std.testing;
    var budget: core_memory.SharedBudget = .{ .limit = 64 << 20 };

    const MakePart = struct {
        fn create(b: *core_memory.SharedBudget, vals: []const i64, defs: ?[]const u32, strs: []const []const u8) !*MemTable {
            const o0 = try ColOwner.create(t.allocator, b);
            const o1 = try ColOwner.create(t.allocator, b);
            const pv = try o0.allocator().alloc(i64, vals.len);
            @memcpy(pv, vals);
            const pd: ?[]u32 = if (defs) |src| blk: {
                const d = try o0.allocator().alloc(u32, src.len);
                @memcpy(d, src);
                break :blk d;
            } else null;
            const ps = try o1.allocator().alloc([]const u8, strs.len);
            @memcpy(ps, strs);
            var ma = std.heap.ArenaAllocator.init(t.allocator);
            const e0 = try cloneSchemaElem(ma.allocator(), .{
                .type = .INT64,
                .type_length = null,
                .repetition_type = if (defs != null) .OPTIONAL else .REQUIRED,
                .name = "id",
                .num_children = null,
                .scale = null,
                .precision = null,
                .field_id = null,
            }, null);
            const e1 = try cloneSchemaElem(ma.allocator(), .{
                .type = .BYTE_ARRAY,
                .type_length = null,
                .repetition_type = .REQUIRED,
                .name = "s",
                .num_children = null,
                .scale = null,
                .precision = null,
                .field_id = null,
            }, null);
            const tbl = try t.allocator.create(MemTable);
            tbl.* = .{
                .gpa = t.allocator,
                .rows = vals.len,
                .cols = try t.allocator.dupe(Column, &.{
                    .{ .i64 = .{ .values = pv, .def_levels = pd, .max_def = if (pd != null) 1 else 0, .has_nulls = pd != null } },
                    .{ .string = .{ .values = ps } },
                }),
                .elems = try t.allocator.dupe(schema.SchemaElement, &.{ e0, e1 }),
                .decs = try t.allocator.dupe(?expr_ast.Dec, &.{ null, null }),
                .names = try t.allocator.dupe([]const u8, &.{ e0.name, e1.name }),
                .owners = try t.allocator.dupe(*ColOwner, &.{ o0, o1 }),
                .meta_arena = ma,
            };
            return tbl;
        }
    };

    const p0 = try MakePart.create(&budget, &.{ 10, 0 }, &.{ 1, 0 }, &.{ "alpha", "beta" });
    defer p0.deinit();
    const p1 = try MakePart.create(&budget, &.{ 30, 40 }, null, &.{ "gamma", "delta" });
    defer p1.deinit();
    const used_before = budget.used.load(.monotonic);

    var fail_index: usize = 0;
    while (fail_index < 200) : (fail_index += 1) {
        var failing = t.FailingAllocator.init(t.allocator, .{ .fail_index = fail_index });
        if (mergeMemTables(failing.allocator(), &budget, &.{ p0, p1 }, 1)) |merged| {
            defer merged.deinit();
            try t.expectEqual(@as(usize, 4), merged.rows);
            try t.expectEqualSlices(i64, &.{ 10, 0, 30, 40 }, merged.cols[0].i64.values);
            try t.expectEqualSlices(u32, &.{ 1, 0, 1, 1 }, merged.cols[0].i64.def_levels.?);
            try t.expectEqualStrings("delta", merged.cols[1].string.values[3]);
            break;
        } else |err| {
            try t.expectEqual(error.OutOfMemory, err);
            try t.expectEqual(used_before, budget.used.load(.monotonic));
        }
    }
    try t.expect(fail_index >= 12);
    try t.expectEqual(used_before, budget.used.load(.monotonic));
}

test "mem_stage: captureAggregatorRange gives back everything on OOM at every allocation" {
    const t = std.testing;
    var budget: core_memory.SharedBudget = .{ .limit = 64 << 20 };

    const elems = [_]schema.SchemaElement{
        .{ .type = .INT64, .type_length = null, .repetition_type = .OPTIONAL, .name = "id", .num_children = null, .scale = null, .precision = null, .field_id = null },
        .{ .type = .BYTE_ARRAY, .type_length = null, .repetition_type = .REQUIRED, .name = "s", .num_children = null, .scale = null, .precision = null, .field_id = null },
    };
    var col_bufs = [_]consumer.OutputAggregator.ColumnBuf{
        .{ .i64 = .{ .max_def = 1 } },
        .{ .string = .{} },
    };
    defer col_bufs[0].i64.values.deinit(t.allocator);
    defer col_bufs[0].i64.def_levels.deinit(t.allocator);
    defer col_bufs[1].string.values.deinit(t.allocator);

    try col_bufs[0].i64.values.appendSlice(t.allocator, &.{ 1, 2, 0, 4, 5 });
    try col_bufs[0].i64.def_levels.appendSlice(t.allocator, &.{ 1, 1, 0, 1, 1 });
    try col_bufs[1].string.values.appendSlice(t.allocator, &.{ "aa", "bb", "cc", "dd", "ee" });

    var paths_buf: [2][]const []const u8 = .{ &.{"id"}, &.{"s"} };
    const agg: consumer.OutputAggregator = .{
        .arena = t.allocator,
        .cols = &col_bufs,
        .schema_elems = @constCast(&elems),
        .paths = &paths_buf,
        .num_rows = 5,
        .captured = true,
    };

    var fail_index: usize = 0;
    while (fail_index < 200) : (fail_index += 1) {
        var failing = t.FailingAllocator.init(t.allocator, .{ .fail_index = fail_index });
        if (captureAggregatorRange(failing.allocator(), &budget, &agg, &.{ "id", "s" }, 1, 4)) |tbl| {
            defer tbl.deinit();
            try t.expectEqual(@as(usize, 3), tbl.rows);
            try t.expectEqualSlices(i64, &.{ 2, 0, 4 }, tbl.cols[0].i64.values);
            try t.expectEqualSlices(u32, &.{ 1, 0, 1 }, tbl.cols[0].i64.def_levels.?);
            try t.expectEqualStrings("cc", tbl.cols[1].string.values[1]);
            break;
        } else |err| {
            try t.expectEqual(error.OutOfMemory, err);
            try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        }
    }
    try t.expect(fail_index >= 12);
    try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
}

/// A file of `n_rgs` row groups alike: a nullable STRING column before a nullable INT64 one.
fn testFile(ba: std.mem.Allocator, dir: []const u8, rg_rows: usize, n_rgs: usize) ![]const u8 {
    const s_vals = try ba.alloc([]const u8, rg_rows);
    const s_defs = try ba.alloc(u32, rg_rows);
    const i_vals = try ba.alloc(i64, rg_rows);
    const i_defs = try ba.alloc(u32, rg_rows);
    for (0..rg_rows) |r| {
        const is_null = (r % 17 == 0);
        s_defs[r] = if (is_null) 0 else 1;
        s_vals[r] = if (is_null) "" else try std.fmt.allocPrint(ba, "str_{d:05}", .{r});
        i_defs[r] = if (r % 13 == 0) 0 else 1;
        i_vals[r] = if (r % 13 == 0) 0 else @intCast(r * 5 + 3);
    }
    const chunk_cols = [_]expr_agg.OutputCol{
        .{
            .name = "s",
            .col = .{ .string = .{ .values = s_vals, .def_levels = s_defs, .max_def = 1, .has_nulls = true } },
            .parquet_type = .BYTE_ARRAY,
            .nullable = true,
            .logical_type = .{ .STRING = .{} },
            .converted_type = .UTF8,
        },
        .{
            .name = "x",
            .col = .{ .i64 = .{ .values = i_vals, .def_levels = i_defs, .max_def = 1, .has_nulls = true } },
            .parquet_type = .INT64,
            .nullable = true,
        },
    };

    var msink: streaming.MemorySink = .{ .arena = ba };
    var pfile = try consumer.AggregateFile.init(ba, msink.sink());
    defer pfile.deinit();
    for (0..n_rgs) |_| {
        try pfile.append(&chunk_cols, rg_rows, .SNAPPY, .{}, .{});
    }
    _ = try pfile.finish(&chunk_cols);

    const path = try std.fmt.allocPrint(ba, "{s}/detmem_4rg.parquet", .{dir});
    {
        const f = try std.Io.Dir.cwd().createFile(std.testing.io, path, .{});
        defer f.close(std.testing.io);
        try f.writeStreamingAll(std.testing.io, msink.buffer.items);
    }
    return path;
}

test "mem_stage: a capture holds the same rows at every worker count" {
    const t = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const path = try testFile(arena, tmp.path, 8192, 6);
    const ctx: engine_types.Context = .{ .gpa = t.allocator, .io = t.io, .env = .empty };

    for ([_]?[]const u8{ null, "x > 20000", "s is not null", "x < 0" }) |filter| {
        for ([_]u64{ 0, 9000 }) |offset| {
            var serial = Store.init(t.allocator, 256 << 20);
            defer serial.deinit();
            for ([_]usize{ 1, 2, 16 }) |threads| {
                var store = Store.init(t.allocator, 256 << 20);
                defer store.deinit();
                const into = if (threads == 1) &serial else &store;
                var capture: Capture = .{ .store = into, .key = "t" };
                defer capture.deinit();
                _ = try @import("print.zig").runPrintTo(ctx, .{ .inputs = &.{path}, .filter = filter, .select = "s, x, x * 2 as y", .parallelism = threads, .mem_capture = &capture }, .parquet, null, undefined, offset);
                // Every row group pruned, there is nothing to share out.
                try t.expectEqual(if (into.get("t").?.rows == 0) 1 else threads, capture.threads);
                const want = serial.get("t").?;
                const got = into.get("t").?;
                try t.expectEqual(want.rows, got.rows);
                if (filter == null) try t.expectEqual(6 * 8192 - offset, got.rows);
                for (want.cols, got.cols) |w, g| {
                    try t.expectEqual(w.nullInfo().max_def, g.nullInfo().max_def);
                    if (w.nullInfo().def_levels) |levels| try t.expectEqualSlices(u32, levels, g.nullInfo().def_levels.?);
                    switch (w) {
                        .i64 => |x| try t.expectEqualSlices(i64, x.values, g.i64.values),
                        .string => |x| for (x.values, g.string.values) |a, b| try t.expectEqualStrings(a, b),
                        else => unreachable,
                    }
                }
            }
        }
    }
}

test "mem_stage: a capture fits or fails at the same budget at every worker count, and gives it all back" {
    const t = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const path = try testFile(arena_state.allocator(), tmp.path, 2048, 6);
    const ctx: engine_types.Context = .{ .gpa = t.allocator, .io = t.io, .env = .empty };
    const run = struct {
        fn run(c: engine_types.Context, file: []const u8, select: []const u8, limit: usize, threads: usize) !void {
            var store = Store.init(t.allocator, limit);
            defer store.deinit();
            defer {
                store.remove("t");
                std.debug.assert(store.budget.used.load(.monotonic) == 0);
            }
            var capture: Capture = .{ .store = &store, .key = "t" };
            defer capture.deinit();
            _ = try @import("print.zig").runPrintTo(c, .{ .inputs = &.{file}, .select = select, .parallelism = threads, .mem_capture = &capture }, .parquet, null, undefined, 0);
        }
    }.run;

    var fits: usize = 0;
    var limit: usize = 64 << 10;
    while (limit < 4 << 20) : (limit += limit / 7) {
        const serial = run(ctx, path, "s, x", limit, 1);
        if (serial) |_| fits += 1 else |e| try t.expectEqual(error.MemCaptureDeclined, e);
        for ([_]usize{ 2, 16 }) |threads| try t.expectEqual(serial, run(ctx, path, "s, x", limit, threads));
    }
    try t.expect(fits > 0);
    // The last row of each row group overflows.
    const failing = "s, x + 9223372036854765570 as y";
    const want = run(ctx, path, failing, 4 << 20, 1);
    try t.expect(std.meta.isError(want));
    for ([_]usize{ 2, 16 }) |threads| try t.expectEqual(want, run(ctx, path, failing, 4 << 20, threads));
}

test "mem_stage: tryLoadSimpleSelect has identical budget threshold across worker counts" {
    const t = std.testing;
    const test_scratch = @import("../test_scratch.zig");
    const rg_rows: usize = 8192;
    const n_rgs: usize = 4;

    // 1. Canonical buildJobOrder places non-string columns before string columns in ascending (ci, ri) order.
    const dummy_cols = [_]Column{
        .{ .string = .{ .values = &.{} } },
        .{ .i64 = .{ .values = &.{} } },
        .{ .string = .{ .values = &.{} } },
        .{ .f64 = .{ .values = &.{} } },
    };
    const order = try lane_load.buildJobOrder(t.allocator, &dummy_cols, 2);
    defer t.allocator.free(order);
    try t.expectEqualSlices(usize, &.{ 2, 3, 6, 7, 0, 1, 4, 5 }, order);

    var build_arena = std.heap.ArenaAllocator.init(t.allocator);
    defer build_arena.deinit();
    var tmp = test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    const path = try testFile(build_arena.allocator(), tmp.path, rg_rows, n_rgs);

    const tryAt = struct {
        fn run(fpath: []const u8, limit: usize, tw: usize) !bool {
            var store = Store.init(t.allocator, limit);
            defer store.deinit();
            const ctx: engine_types.Context = .{ .gpa = t.allocator, .io = t.io, .env = .empty };
            const ok = try tryLoadSimpleSelect(ctx, &store, "t.parquet", .{ .inputs = &.{fpath} }, tw);
            try t.expectEqual(ok, store.tables.count() == 1);
            if (!ok) {
                try t.expectEqual(@as(usize, 0), store.budget.used.load(.monotonic));
                return false;
            }
            const tbl = store.get("t.parquet").?;
            try t.expectEqual(rg_rows * n_rgs, tbl.rows);
            try t.expectEqual(@as(i64, 8), tbl.cols[1].i64.values[1]);
            try t.expectEqualStrings("str_00001", tbl.cols[0].string.values[1]);
            store.remove("t.parquet");
            try t.expectEqual(@as(usize, 0), store.budget.used.load(.monotonic));
            return true;
        }
    }.run;

    var lo: usize = 0;
    var hi: usize = 32 << 20;
    while (lo + 1024 < hi) {
        const mid = lo + (hi - lo) / 2;
        if (try tryAt(path, mid, 1)) {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    const min_j1 = hi;
    try t.expect(min_j1 > 64 * 1024);

    // Threshold around the exact cliff must match across -j 1, 2, 4, 8 (and generous budgets where parallel headroom collides).
    const test_limits = [_]usize{
        min_j1 - 64 * 1024,
        min_j1 - 16 * 1024,
        min_j1 - 1024,
        min_j1,
        min_j1 + 32 * 1024,
        min_j1 + 256 * 1024,
        min_j1 + 2 * 1024 * 1024,
        min_j1 + 8 * 1024 * 1024,
    };
    for (test_limits) |lim| {
        const want = try tryAt(path, lim, 1);
        for ([_]usize{ 2, 4, 8 }) |tw| {
            const got = try tryAt(path, lim, tw);
            try t.expectEqual(want, got);
        }
    }
    try t.expect(!(try tryAt(path, min_j1 - 64 * 1024, 4)));
    try t.expect(try tryAt(path, min_j1, 4));
}

test "mem_stage: every lane a loaded stage holds answers every filter kind" {
    const t = std.testing;
    const parser = @import("../core/filter/parser.zig");
    const rows = 9;
    const Spec = struct {
        type: schema.Type,
        logical: ?schema.LogicalType = null,
        dec: ?expr_ast.Dec = null,
        /// Rows 0..7 hold 0..7 in the column's unit, in order (a boolean: whether the row is 3); row 8 is NULL.
        three: []const u8,
        five: []const u8,
    };
    const specs = [_]Spec{
        .{ .type = .INT32, .three = "3", .five = "5" },
        .{
            .type = .INT32,
            .logical = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } },
            .three = "3",
            .five = "5",
        },
        .{ .type = .INT32, .logical = .{ .DATE = .{} }, .three = "'1970-01-04'", .five = "'1970-01-06'" },
        .{ .type = .INT64, .three = "3", .five = "5" },
        .{
            .type = .INT64,
            .logical = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .MICROS } },
            .three = "'1970-01-01 00:00:00.000003'",
            .five = "'1970-01-01 00:00:00.000005'",
        },
        .{ .type = .FLOAT, .three = "3", .five = "5" },
        .{ .type = .DOUBLE, .three = "3", .five = "5" },
        .{ .type = .BYTE_ARRAY, .logical = .{ .STRING = .{} }, .three = "'3'", .five = "'5'" },
        .{ .type = .BOOLEAN, .three = "true", .five = "true" },
        .{ .type = .INT32, .dec = .{ .precision = 9, .scale = 2 }, .three = "3.00", .five = "5.00" },
        .{ .type = .INT64, .dec = .{ .precision = 18, .scale = 2 }, .three = "3.00", .five = "5.00" },
        .{ .type = .FIXED_LEN_BYTE_ARRAY, .dec = .{ .precision = 38, .scale = 2 }, .three = "3.00", .five = "5.00" },
    };

    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // The writer makes its own private directory: the test's is not private under every umask.
    const path = try std.fmt.allocPrint(a, "{s}/stage/lanes.parquet", .{tmp.path});

    var store = Store.init(t.allocator, 64 << 20);
    defer store.deinit();
    const src = try MemTable.initEmpty(t.allocator, rows);
    try src.allocArrays(specs.len);
    for (specs, 0..) |spec, ci| {
        const owner = try ColOwner.create(t.allocator, &store.budget);
        const ca = owner.allocator();
        const defs = try ca.alloc(u32, rows);
        for (defs, 0..) |*d, i| d.* = @intFromBool(i != 8);
        const lane: LaneTag = if (spec.dec != null) .i128 else lane_load.laneOf(spec.type);
        src.cols[ci] = try lane_load.allocColumn(ca, lane, rows, defs, 1);
        switch (src.cols[ci]) {
            inline else => |c, tag| for (@constCast(c.values), 0..) |*v, i| {
                v.* = switch (tag) {
                    .i32, .i64 => @intCast(i),
                    .i128 => @intCast(i * 100),
                    .f32, .f64 => @floatFromInt(i),
                    .string => try std.fmt.allocPrint(a, "{d}", .{i}),
                    .boolean => i == 3,
                };
            },
        }
        src.owners[ci] = owner;
        src.decs[ci] = spec.dec;
        src.names[ci] = try std.fmt.allocPrint(a, "c{d}", .{ci});
        var logical = spec.logical;
        if (spec.dec) |d| logical = .{ .DECIMAL = .{ .scale = d.scale, .precision = d.precision } };
        src.elems[ci] = .{
            .type = spec.type,
            .type_length = if (spec.type == .FIXED_LEN_BYTE_ARRAY) 16 else null,
            .repetition_type = .OPTIONAL,
            .name = src.names[ci],
            .num_children = null,
            .scale = null,
            .precision = null,
            .field_id = null,
            .logical_type = logical,
        };
    }
    try store.put("src", src);
    try src.writeParquetFile(t.allocator, t.io, path, &store.budget, 1);

    // The lanes under test are the loader's own, not the ones built above.
    const ctx: engine_types.Context = .{ .gpa = t.allocator, .io = t.io, .env = .empty };
    try t.expect(try tryLoadSimpleSelect(ctx, &store, "loaded", .{ .inputs = &.{path} }, 1));
    const tbl = store.get("loaded").?;
    const meta = try tbl.buildSyntheticMeta(a);
    const lookup = try a.alloc(?usize, specs.len);
    for (lookup, 0..) |*l, i| l.* = i;

    const Rows = struct {
        a: std.mem.Allocator,
        table: *const MemTable,
        meta: *const schema.FileMetaData,
        lookup: []const ?usize,

        fn count(self: @This(), comptime fmt: []const u8, args: anytype) !usize {
            const filter = try parser.parse(self.a, try std.fmt.allocPrint(self.a, fmt, args), self.meta, null);
            var sel = try filter_selection.SelectionVector.init(self.a, self.table.rows);
            const batch: filter_eval.Batch = .{ .cols = self.table.cols, .num_rows = self.table.rows };
            try filter_eval.evaluate(filter, &batch, &sel, self.lookup, self.a);
            return sel.count();
        }
    };
    const q: Rows = .{ .a = a, .table = tbl, .meta = &meta, .lookup = lookup };

    var lanes: std.EnumSet(LaneTag) = .empty;
    for (specs, tbl.cols, tbl.names) |spec, col, c| {
        lanes.insert(switch (col) {
            inline else => |_, tag| @field(LaneTag, @tagName(tag)),
        });
        const x = spec.three;
        const y = spec.five;
        // Each pair splits the eight present rows, and neither side takes the NULL.
        for ([_]usize{
            try q.count("{s} = {s}", .{ c, x }) + try q.count("{s} != {s}", .{ c, x }),
            try q.count("{s} < {s}", .{ c, x }) + try q.count("{s} >= {s}", .{ c, x }),
            try q.count("{s} IN ({s}, {s})", .{ c, x, y }) + try q.count("{s} NOT IN ({s}, {s})", .{ c, x, y }),
            try q.count("{s} BETWEEN {s} AND {s}", .{ c, x, y }) +
                try q.count("{s} < {s} OR {s} > {s}", .{ c, x, c, y }),
        }) |split| try t.expectEqual(8, split);
        try t.expectEqual(1, try q.count("{s} IS NULL", .{c}));
        try t.expectEqual(8, try q.count("{s} IS NOT NULL", .{c}));
        if (spec.type != .BOOLEAN) {
            try t.expectEqual(1, try q.count("{s} = {s}", .{ c, x }));
            try t.expectEqual(3, try q.count("{s} < {s}", .{ c, x }));
        }
        if (col == .string) try t.expectEqual(1, try q.count("{s} LIKE '3%'", .{c}));
    }
    // A lane added to the loader needs a column here, and so a filter that reads it.
    try t.expectEqual(std.EnumSet(LaneTag).full, lanes);
}
