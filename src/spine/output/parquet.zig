//! Parquet output sink implementing `contract.Sink` for raw whole-RG copy (battle query 8)
//! and encoded `Tile` fallback.
//!
//! Lives in `output/` — allowed to import `core/writer/*` and `core/parquet/*`.
//! - When given `.frame` with `format == parquet_rg_format`, copies raw compressed column chunks
//!   straight into the output Parquet file via `core/writer/fastpath.zig` with ZERO decoding.
//! - When given `.tile`, buffers kept rows and encodes them via `core/writer/encoder.zig`.
//! - Deterministically orders raw frames by `frame.ordinal` and tile rows by `Position.before`
//!   (interleaving raw frames and partial tile segments by ordinal/segment across 1, 3, 8 workers).
//! - `staged = true`: `abort()` frees staged state cleanly; `commit()` emits valid Parquet.
const std = @import("std");
const C = @import("../contract.zig");
const sort = @import("../work/sort.zig");
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const fastpath = @import("../../core/writer/fastpath.zig");
const encoder = @import("../../core/writer/encoder.zig");
const filter_eval = @import("../../core/filter/eval.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const column_mod = @import("../../core/parquet/column.zig");
const Allocator = std.mem.Allocator;

pub const parquet_rg_format = "parquet/rg-v1";
const magic: [4]u8 = .{ 'P', 'A', 'R', '1' };
const futex_io = std.Io.Threaded.global_single_threaded.io();

/// Descriptor carried opaquely in `contract.Frame.metadata` when `format == parquet_rg_format`.
pub const RawRowGroup = struct {
    meta: *const schema.FileMetaData,
    rg_index: usize,
    /// Full source file bytes (or slice covering all column chunks of `rg_index`).
    file_bytes: []const u8,
    kept_columns: ?[]const usize = null,
};

const StagedFrame = struct {
    ordinal: u64,
    desc: RawRowGroup,
};

pub const ParquetSink = struct {
    allocator: Allocator,
    out_schema: C.Schema,
    write_lock: std.Io.Mutex = .init,
    frames: std.ArrayList(StagedFrame) = .empty,
    tiles: sort.RowTable,
    /// Final committed Parquet bytes (owned by `allocator`, populated on `commit()`).
    committed: []u8 = &.{},
    /// Count of raw row groups copied without decoding (for tests/diagnostics).
    raw_rgs_copied: usize = 0,
    /// Count of tile row groups encoded.
    tile_rgs_encoded: usize = 0,
    aborted: bool = false,

    pub fn init(a: Allocator, out_schema: C.Schema) !*ParquetSink {
        const self = try a.create(ParquetSink);
        errdefer a.destroy(self);
        self.* = .{
            .allocator = a,
            .out_schema = out_schema,
            .tiles = try sort.RowTable.initSchema(a, out_schema),
        };
        return self;
    }

    pub fn deinit(self: *ParquetSink) void {
        const a = self.allocator;
        self.frames.deinit(a);
        self.tiles.deinit();
        if (self.committed.len != 0) a.free(self.committed);
        a.destroy(self);
    }

    pub fn sink(self: *ParquetSink) C.Sink {
        return .{
            .ctx = self,
            .staged = true,
            .write = writeFn,
            .commit = commitFn,
            .abort = abortFn,
        };
    }

    fn writeFn(ctx: *anyopaque, offer: C.Offer) anyerror!void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        self.write_lock.lockUncancelable(futex_io);
        defer self.write_lock.unlock(futex_io);

        if (self.aborted) return error.SinkAborted;
        switch (offer) {
            .frame => |f| {
                if (f.rows == 0) return;
                if (!std.mem.eql(u8, f.format, parquet_rg_format)) return error.UnsupportedFrameFormat;
                const raw_ptr = f.metadata orelse return error.MissingFrameMetadata;
                const desc: *const RawRowGroup = @ptrCast(@alignCast(raw_ptr));
                if (desc.rg_index >= desc.meta.row_groups.items.len) return error.InvalidRowGroupIndex;
                try self.frames.append(self.allocator, .{ .ordinal = f.ordinal, .desc = desc.* });
            },
            .tile => |t| {
                for (0..t.len) |r| {
                    if (!sort.isKept(t.keep, r)) continue;
                    try self.tiles.appendRow(t.columns, r, try t.position(r));
                }
            },
        }
    }

    fn abortFn(ctx: *anyopaque) void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        self.write_lock.lockUncancelable(futex_io);
        defer self.write_lock.unlock(futex_io);

        self.aborted = true;
        self.frames.clearRetainingCapacity();
        self.tiles.deinit();
        self.tiles = .{ .a = self.allocator, .cols = &.{} };
        if (self.committed.len != 0) {
            self.allocator.free(self.committed);
            self.committed = &.{};
        }
    }

    fn commitFn(ctx: *anyopaque) anyerror!void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        if (self.aborted) return error.SinkAborted;
        const a = self.allocator;

        // Sort staged raw frames by logical ordinal for determinism across 1/3/8 workers.
        std.sort.pdq(StagedFrame, self.frames.items, {}, struct {
            fn lt(_: void, x: StagedFrame, y: StagedFrame) bool {
                return x.ordinal < y.ordinal;
            }
        }.lt);

        // Pure zero-decode raw copy path via `core/writer/fastpath.zig`!
        if (self.frames.items.len > 0 and self.tiles.len == 0) {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const aa = arena.allocator();

            const specs = try aa.alloc(fastpath.FileSpec, self.frames.items.len);
            for (self.frames.items, specs) |sf, *sp| {
                const surv = try aa.alloc(bool, sf.desc.meta.row_groups.items.len);
                @memset(surv, false);
                surv[sf.desc.rg_index] = true;
                sp.* = .{ .bytes = sf.desc.file_bytes, .meta = sf.desc.meta, .survivors = surv };
            }
            const built = try fastpath.buildMulti(aa, specs, self.frames.items[0].desc.kept_columns);
            const owned = try a.dupe(u8, built);
            if (self.committed.len != 0) a.free(self.committed);
            self.committed = owned;
            self.raw_rgs_copied = self.frames.items.len;
            return;
        }

        // General path: empty output, tile-only output, or mixed raw frames + encoded tile RGs.
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const aa = arena.allocator();

        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(a);
        try out.appendSlice(a, &magic);

        var row_groups: std.ArrayList(schema.RowGroup) = .empty;
        var total_rows: i64 = 0;

        const out_elems = try buildSchemaElements(aa, self.out_schema);

        // Sort buffered tile rows by logical Position so multi-worker arrival order cannot affect output.
        const tile_order = try aa.alloc(usize, self.tiles.len);
        for (tile_order, 0..) |*slot, i| slot.* = i;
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
        std.sort.pdqContext(0, tile_order.len, PosCtx{ .pos = self.tiles.positions.items, .order = tile_order });

        // Merge raw frames (by `ordinal`) and tile segments (by `Position.segment`) in ascending order.
        var fi: usize = 0;
        var ti: usize = 0;
        while (fi < self.frames.items.len or ti < tile_order.len) {
            const take_frame = if (fi >= self.frames.items.len)
                false
            else if (ti >= tile_order.len)
                true
            else
                self.frames.items[fi].ordinal <= self.tiles.positions.items[tile_order[ti]].segment;

            if (take_frame) {
                const sf = self.frames.items[fi];
                fi += 1;
                const src_rg = &sf.desc.meta.row_groups.items[sf.desc.rg_index];
                const new_cols = try aa.alloc(schema.ColumnChunk, src_rg.columns.items.len);
                for (src_rg.columns.items, new_cols) |src_col, *dst_col| {
                    const cm = src_col.meta_data orelse return error.InvalidColumnOffsets;
                    const rng = fastpath.chunkRange(&cm, sf.desc.file_bytes.len) orelse return error.InvalidColumnOffsets;
                    const dest_pos = out.items.len;
                    try out.appendSlice(a, sf.desc.file_bytes[rng.start .. rng.start + rng.len]);
                    const delta: i64 = @as(i64, @intCast(dest_pos)) - @as(i64, @intCast(rng.start));
                    dst_col.* = fastpath.shiftChunk(&src_col, delta);
                }
                try row_groups.append(aa, .{
                    .columns = std.ArrayList(schema.ColumnChunk).fromOwnedSlice(new_cols),
                    .total_byte_size = fastpath.uncompressedBytes(new_cols),
                    .num_rows = src_rg.num_rows,
                });
                total_rows += src_rg.num_rows;
                self.raw_rgs_copied += 1;
            } else {
                const seg = self.tiles.positions.items[tile_order[ti]].segment;
                var te = ti + 1;
                while (te < tile_order.len and self.tiles.positions.items[tile_order[te]].segment == seg) : (te += 1) {}
                const slice = tile_order[ti..te];
                ti = te;

                const n = slice.len;
                const chunks = try aa.alloc(schema.ColumnChunk, self.out_schema.len);
                for (self.out_schema, self.tiles.cols, chunks, 0..) |field, col, *dst_chunk, ci| {
                    const elem = &out_elems[ci + 1];
                    var any_null = false;
                    for (slice) |r| if (!col.valid.items[r]) {
                        any_null = true;
                        break;
                    };
                    const defs: ?[]const u32 = if (field.nullable and any_null) blk: {
                        const d = try aa.alloc(u32, n);
                        for (slice, d) |r, *o| o.* = @intFromBool(col.valid.items[r]);
                        break :blk d;
                    } else null;

                    const batch_col: filter_eval.Batch.Column = switch (col.data) {
                        .boolean => |l| blk: {
                            const vals = try aa.alloc(bool, n);
                            for (slice, vals) |r, *o| o.* = l.items[r];
                            break :blk .{ .boolean = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(field.nullable), .has_nulls = any_null } };
                        },
                        .int => |l| blk: {
                            const vals = try aa.alloc(i64, n);
                            for (slice, vals) |r, *o| o.* = l.items[r];
                            break :blk .{ .i64 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(field.nullable), .has_nulls = any_null } };
                        },
                        .double => |l| blk: {
                            const vals = try aa.alloc(f64, n);
                            for (slice, vals) |r, *o| o.* = l.items[r];
                            break :blk .{ .f64 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(field.nullable), .has_nulls = any_null } };
                        },
                        .text => blk: {
                            const strs = try aa.alloc([]const u8, n);
                            for (slice, strs) |r, *o| o.* = if (col.valid.items[r]) self.tiles.textAt(ci, r) else "";
                            break :blk .{ .string = .{ .values = strs, .def_levels = defs, .max_def = @intFromBool(field.nullable), .has_nulls = any_null } };
                        },
                    };
                    const path = try aa.alloc([]const u8, 1);
                    path[0] = field.name;
                    const enc = try encoder.encodeColumn(aa, .{
                        .values = batch_col,
                        .schema_elem = elem,
                        .path_in_schema = path,
                        .dictionary_bloom = false,
                    });
                    const dest_pos: i64 = @intCast(out.items.len);
                    try out.appendSlice(a, enc.bytes);
                    var cm = enc.meta;
                    cm.data_page_offset += dest_pos;
                    if (cm.dictionary_page_offset) |*doff| doff.* += dest_pos;
                    dst_chunk.* = .{
                        .file_path = null,
                        .file_offset = dest_pos,
                        .meta_data = cm,
                    };
                }
                try row_groups.append(aa, .{
                    .columns = std.ArrayList(schema.ColumnChunk).fromOwnedSlice(chunks),
                    .total_byte_size = fastpath.uncompressedBytes(chunks),
                    .num_rows = @intCast(n),
                });
                total_rows += @intCast(n);
                self.tile_rgs_encoded += 1;
            }
        }

        const fmd: schema.FileMetaData = .{
            .version = 2,
            .schema = std.ArrayList(schema.SchemaElement).fromOwnedSlice(out_elems),
            .num_rows = total_rows,
            .created_by = schema.ZPQ_CREATED_BY,
            .row_groups = row_groups,
        };
        var tw = thrift.Writer.init(aa);
        defer tw.deinit();
        try fmd.write(&tw);
        var len_le: [4]u8 = undefined;
        std.mem.writeInt(u32, &len_le, std.math.cast(u32, tw.bytes().len) orelse return error.TooLarge, .little);
        try out.appendSlice(a, tw.bytes());
        try out.appendSlice(a, &len_le);
        try out.appendSlice(a, &magic);

        const owned = try out.toOwnedSlice(a);
        if (self.committed.len != 0) a.free(self.committed);
        self.committed = owned;
    }
};

fn buildSchemaElements(aa: Allocator, out_schema: C.Schema) ![]schema.SchemaElement {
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
            .type = switch (f.ty) {
                .boolean => .BOOLEAN,
                .int => .INT64,
                .double => .DOUBLE,
                .text => .BYTE_ARRAY,
            },
            .type_length = null,
            .repetition_type = if (f.nullable) .OPTIONAL else .REQUIRED,
            .name = f.name,
            .num_children = null,
            .converted_type = if (f.ty == .text) .UTF8 else null,
            .logical_type = if (f.ty == .text) .{ .STRING = .{} } else null,
            .scale = null,
            .precision = null,
            .field_id = null,
        };
    }
    return elems;
}

// ---------------------------------------------------------------------------
// Tests: Q8 raw whole-RG copy (proving byte-identical compressed chunk copy,
// zero decode!), mixed raw + tile in segment order, empty output, abort, OOM.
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

fn makeTestParquet3Rgs(a: Allocator, out_schema: C.Schema) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const aa = arena.allocator();

    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(a);
    try out.appendSlice(a, &magic);

    const elems = try buildSchemaElements(aa, out_schema);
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
    src_bytes: []const u8,
    src_meta: *const schema.FileMetaData,
) !void {
    const ps = try ParquetSink.init(a, out_schema);
    defer ps.deinit();
    const s = ps.sink();

    // Feed RG 2 BEFORE RG 0 (out-of-order workers) and skip RG 1.
    const d2: RawRowGroup = .{ .meta = src_meta, .rg_index = 2, .file_bytes = src_bytes };
    const d0: RawRowGroup = .{ .meta = src_meta, .rg_index = 0, .file_bytes = src_bytes };
    try s.write(s.ctx, .{ .frame = .{ .ordinal = 2, .rows = 4, .format = parquet_rg_format, .metadata = &d2 } });
    try s.write(s.ctx, .{ .frame = .{ .ordinal = 0, .rows = 4, .format = parquet_rg_format, .metadata = &d0 } });
    try s.commit(s.ctx);

    try std.testing.expectEqual(@as(usize, 2), ps.raw_rgs_copied);
    try std.testing.expectEqual(@as(usize, 0), ps.tile_rgs_encoded);
}

test "parquet output: raw whole-RG copy preserves exact compressed bytes across out-of-order workers + OOM" {
    const a = std.testing.allocator;
    const out_schema = [_]C.Field{
        .{ .name = "rg_id", .ty = .int, .nullable = false },
        .{ .name = "tag", .ty = .text, .nullable = true },
    };
    const src_bytes = try makeTestParquet3Rgs(a, &out_schema);
    defer a.free(src_bytes);
    var src_meta = try metadata.open(a, src_bytes);
    defer src_meta.deinit(a);

    // 1. OOM at every allocation inside ParquetSink (init, write, commit, deinit)
    try std.testing.checkAllAllocationFailures(a, runParquetCopySink, .{ &out_schema, src_bytes, &src_meta });

    // 2. Full byte-for-byte zero-decode proof + logical order readback
    const ps = try ParquetSink.init(a, &out_schema);
    defer ps.deinit();
    const s = ps.sink();
    const d2: RawRowGroup = .{ .meta = &src_meta, .rg_index = 2, .file_bytes = src_bytes };
    const d0: RawRowGroup = .{ .meta = &src_meta, .rg_index = 0, .file_bytes = src_bytes };
    try s.write(s.ctx, .{ .frame = .{ .ordinal = 2, .rows = 4, .format = parquet_rg_format, .metadata = &d2 } });
    try s.write(s.ctx, .{ .frame = .{ .ordinal = 0, .rows = 4, .format = parquet_rg_format, .metadata = &d0 } });
    try s.commit(s.ctx);

    var dst_meta = try metadata.open(a, ps.committed);
    defer dst_meta.deinit(a);
    try std.testing.expectEqual(@as(i64, 8), dst_meta.num_rows);
    try std.testing.expectEqual(@as(usize, 2), dst_meta.row_groups.items.len);

    const src_pair = [_]usize{ 0, 2 };
    for (src_pair, 0..) |src_rg_i, dst_rg_i| {
        for (0..2) |ci| {
            const scm = src_meta.row_groups.items[src_rg_i].columns.items[ci].meta_data.?;
            const dcm = dst_meta.row_groups.items[dst_rg_i].columns.items[ci].meta_data.?;
            const sr = fastpath.chunkRange(&scm, src_bytes.len).?;
            const dr = fastpath.chunkRange(&dcm, ps.committed.len).?;
            try std.testing.expectEqualSlices(u8, src_bytes[sr.start .. sr.start + sr.len], ps.committed[dr.start .. dr.start + dr.len]);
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
        .{ .name = "rg_id", .ty = .int, .nullable = false },
        .{ .name = "tag", .ty = .text, .nullable = true },
    };
    const src_bytes = try makeTestParquet3Rgs(a, &out_schema);
    defer a.free(src_bytes);
    var src_meta = try metadata.open(a, src_bytes);
    defer src_meta.deinit(a);

    // 1. Mixed: raw frame ordinal 2 + partial tile segment 1 + raw frame ordinal 0 -> ordered 0, 1, 2!
    {
        const ps = try ParquetSink.init(a, &out_schema);
        defer ps.deinit();
        const s = ps.sink();

        const d2: RawRowGroup = .{ .meta = &src_meta, .rg_index = 2, .file_bytes = src_bytes };
        const d0: RawRowGroup = .{ .meta = &src_meta, .rg_index = 0, .file_bytes = src_bytes };
        try s.write(s.ctx, .{ .frame = .{ .ordinal = 2, .rows = 4, .format = parquet_rg_format, .metadata = &d2 } });

        const ids = [_]i64{ 101, 103 };
        const strs = [_]C.Text{ "mid", "" };
        const valid = [_]u64{0b01};
        const cols = [_]C.Column{
            .{ .data = .{ .int = &ids } },
            .{ .valid = &valid, .data = .{ .text = &strs } },
        };
        try s.write(s.ctx, .{ .tile = .{ .columns = &cols, .len = 2, .segment = 1, .first = 0 } });
        try s.write(s.ctx, .{ .frame = .{ .ordinal = 0, .rows = 4, .format = parquet_rg_format, .metadata = &d0 } });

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

    // 3. Abort rejects further writes and leaks nothing
    {
        const ps = try ParquetSink.init(a, &out_schema);
        defer ps.deinit();
        const s = ps.sink();
        s.abort(s.ctx);
        try std.testing.expectError(error.SinkAborted, s.commit(s.ctx));
    }
}
