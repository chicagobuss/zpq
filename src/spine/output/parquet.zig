//! Rows into one Parquet file.
//!
//! A frame of the reader's own format goes in as it is, nothing decoded; its metadata is copied, so the reader may let
//! go of it. Rows that come as tiles are encoded. Both take the place in the file that their segment has in the input.
//!
//! Until `commit` everything is held in memory, outside the query's memory limit, and `abort` leaves nothing behind.
//! That is a known loss: finished row groups should go to the file as they come.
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
const magic: [4]u8 = .{ 'P', 'A', 'R', '1' };
const futex_io = std.Io.Threaded.global_single_threaded.io();

const StagedFrame = struct {
    ordinal: u64,
    /// Deep-owned copy of the source `RowGroup` metadata (lives in `ParquetSink.frame_arena`).
    rg: schema.RowGroup,
    /// Original file start offset of each column chunk (for `shiftChunk` delta).
    orig_starts: []usize,
    /// Owned compressed bytes of each column chunk (lives in `ParquetSink.frame_arena`).
    chunk_bytes: [][]const u8,
};

pub const ParquetSink = struct {
    allocator: Allocator,
    out_schema: C.Schema,
    write_lock: std.Io.Mutex = .init,
    /// Holds staged raw chunks and cloned metadata in memory until `commit()`.
    frame_arena: std.heap.ArenaAllocator,
    /// Deep-owned source Parquet schema captured on the first raw frame (preserves physical
    /// types such as INT32 / UTF8 / DECIMAL for raw-copied chunks).
    source_schema: ?[]schema.SchemaElement = null,
    frames: std.ArrayList(StagedFrame) = .empty,
    tiles: rows.RowSet,
    /// Final committed Parquet bytes (owned by `allocator`, populated on `commit()`).
    committed: []u8 = &.{},
    /// Count of raw row groups copied without decoding (for tests/diagnostics).
    raw_rgs_copied: usize = 0,
    /// Count of tile row groups encoded.
    tile_rgs_encoded: usize = 0,

    pub fn init(a: Allocator, out_schema: C.Schema) !*ParquetSink {
        const self = try a.create(ParquetSink);
        errdefer a.destroy(self);
        self.* = .{
            .allocator = a,
            .out_schema = out_schema,
            .frame_arena = std.heap.ArenaAllocator.init(a),
            .tiles = try rows.RowSet.initSchema(a, out_schema),
        };
        return self;
    }

    pub fn deinit(self: *ParquetSink) void {
        const a = self.allocator;
        self.frames.deinit(a);
        self.frame_arena.deinit();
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

        switch (offer) {
            .frame => |f| {
                if (f.rows == 0) return;
                if (!std.mem.eql(u8, f.format, frame.format)) return error.UnsupportedFrameFormat;
                const raw_ptr = f.metadata orelse return error.MissingFrameMetadata;
                const g: *const frame.RawRowGroup = @ptrCast(@alignCast(raw_ptr));
                try self.stageFrame(f, g);
            },
            .tile => |t| {
                _ = try self.tiles.append(t);
            },
        }
    }

    /// Deep-copies all raw chunk bytes, `RowGroup` metadata, and source schema into
    /// `self.frame_arena` so zero borrowed pointers outlive `write()`.
    fn stageFrame(self: *ParquetSink, f: C.Frame, g: *const frame.RawRowGroup) !void {
        const fa = self.frame_arena.allocator();
        const src_cols = g.rg.columns.items;
        if (f.chunks.len != 0 and f.chunks.len != src_cols.len) return error.InvalidColumnOffsets;

        // Reject raw frames whose physical+logical+repetition schema disagrees with the settled output
        // schema or with an earlier frame (e.g. drifted glob files).
        try checkFrameSchema(g.meta.schema.items, self.out_schema, self.source_schema);

        // Capture source Parquet schema once (deep-owned via Thrift round-trip).
        if (self.source_schema == null) {
            self.source_schema = try cloneSchemaElements(fa, g.meta.schema.items);
        }

        // Deep-clone `g.rg` into `frame_arena` via Thrift round-trip, then strip stats on
        // chunks whose writer policy forbids trusting them while `g.meta` is still alive.
        const rg_clone = try cloneRowGroup(fa, g.rg);
        const orig_starts = try fa.alloc(usize, src_cols.len);
        const chunk_bytes = try fa.alloc([]const u8, src_cols.len);

        const max_file_len = g.byte_origin +| f.bytes.len;
        for (src_cols, rg_clone.columns.items, orig_starts, chunk_bytes, 0..) |*src_col, *dst_col, *orig_start, *dst_bytes, ci| {
            const cm = src_col.meta_data orelse return error.InvalidColumnOffsets;
            const rng = fastpath.chunkRange(&cm, max_file_len) orelse return error.InvalidColumnOffsets;
            orig_start.* = rng.start;

            const borrowed_slice: []const u8 = if (f.chunks.len != 0)
                f.chunks[ci]
            else blk: {
                if (rng.start < g.byte_origin) return error.InvalidColumnOffsets;
                const rel = rng.start - g.byte_origin;
                if (rel + rng.len > f.bytes.len) return error.InvalidColumnOffsets;
                break :blk f.bytes[rel .. rel + rng.len];
            };
            dst_bytes.* = try fa.dupe(u8, borrowed_slice);

            if (fastpath.writerPolicy(src_col, g.meta) != .trust) {
                if (dst_col.meta_data) |*dm| dm.statistics = null;
            }
        }

        try self.frames.append(self.allocator, .{
            .ordinal = f.ordinal,
            .rg = rg_clone,
            .orig_starts = orig_starts,
            .chunk_bytes = chunk_bytes,
        });
    }

    fn abortFn(ctx: *anyopaque) void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        self.write_lock.lockUncancelable(futex_io);
        defer self.write_lock.unlock(futex_io);

        // Reset staged data so the driver can reuse this sink on a retry attempt.
        self.frames.clearRetainingCapacity();
        self.source_schema = null;
        _ = self.frame_arena.reset(.free_all);
        self.tiles.rollback(0, 0);
        self.raw_rgs_copied = 0;
        self.tile_rgs_encoded = 0;
        if (self.committed.len != 0) {
            self.allocator.free(self.committed);
            self.committed = &.{};
        }
    }

    fn commitFn(ctx: *anyopaque) anyerror!void {
        const self: *ParquetSink = @ptrCast(@alignCast(ctx));
        const a = self.allocator;

        std.sort.pdq(StagedFrame, self.frames.items, {}, struct {
            fn lt(_: void, x: StagedFrame, y: StagedFrame) bool {
                return x.ordinal < y.ordinal;
            }
        }.lt);

        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const aa = arena.allocator();

        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(a);
        try out.appendSlice(a, &magic);

        var row_groups: std.ArrayList(schema.RowGroup) = .empty;
        var total_rows: i64 = 0;

        const out_elems = if (self.source_schema) |ss| ss else try buildSchemaElements(aa, self.out_schema);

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
                const new_cols = try aa.alloc(schema.ColumnChunk, sf.rg.columns.items.len);
                for (sf.rg.columns.items, sf.orig_starts, sf.chunk_bytes, new_cols) |src_col, orig_start, raw_bytes, *dst_col| {
                    const dest_pos = out.items.len;
                    try out.appendSlice(a, raw_bytes);
                    const delta: i64 = @as(i64, @intCast(dest_pos)) - @as(i64, @intCast(orig_start));
                    dst_col.* = fastpath.shiftChunk(&src_col, delta);
                }
                try row_groups.append(aa, .{
                    .columns = std.ArrayList(schema.ColumnChunk).fromOwnedSlice(new_cols),
                    .total_byte_size = fastpath.uncompressedBytes(new_cols),
                    .num_rows = sf.rg.num_rows,
                });
                total_rows += sf.rg.num_rows;
                self.raw_rgs_copied += 1;
            } else {
                const seg = self.tiles.positions.items[tile_order[ti]].segment;
                var te = ti + 1;
                while (te < tile_order.len and self.tiles.positions.items[tile_order[te]].segment == seg) : (te += 1) {}
                const slice = tile_order[ti..te];
                ti = te;

                const n = slice.len;
                const chunks = try aa.alloc(schema.ColumnChunk, self.out_schema.len);
                for (self.out_schema, chunks, 0..) |field, *dst_chunk, ci| {
                    const elem = &out_elems[ci + 1];
                    const nullable = elem.repetition_type == .OPTIONAL or field.nullable;
                    var any_null = false;
                    for (slice) |r| if (self.tiles.value(ci, r) == null) {
                        any_null = true;
                        break;
                    };
                    const defs: ?[]const u32 = if (nullable and any_null) blk: {
                        const d = try aa.alloc(u32, n);
                        for (slice, d) |r, *o| o.* = @intFromBool(self.tiles.value(ci, r) != null);
                        break :blk d;
                    } else null;

                    const batch_col: filter_eval.Batch.Column = switch (field.meaning) {
                        .decimal => blk: {
                            const vals = try aa.alloc(i128, n);
                            for (slice, vals) |r, *o| o.* = if (self.tiles.value(ci, r)) |v| switch (v) {
                                .int => |x| x,
                                .wide => |x| x,
                                else => return error.SchemaMismatch,
                            } else 0;
                            break :blk .{ .i128 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                        },
                        .boolean => blk: {
                            const vals = try aa.alloc(bool, n);
                            for (slice, vals) |r, *o| o.* = if (self.tiles.value(ci, r)) |v| v.boolean else false;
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
                                for (slice, vals) |r, *o| {
                                    const v = self.tiles.value(ci, r) orelse {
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
                            for (slice, vals) |r, *o| {
                                const v = self.tiles.value(ci, r) orelse {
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
                                for (slice, raw, slices) |r, *buf, *o| {
                                    const half: f16 = if (self.tiles.value(ci, r)) |v| @floatCast(v.double) else 0;
                                    std.mem.writeInt(u16, buf, @bitCast(half), .little);
                                    o.* = buf;
                                }
                                break :blk .{ .string = .{ .values = slices, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                            }
                            if (elem.type == .FLOAT) {
                                const vals = try aa.alloc(f32, n);
                                for (slice, vals) |r, *o| o.* = if (self.tiles.value(ci, r)) |v| @floatCast(v.double) else 0;
                                break :blk .{ .f32 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                            }
                            const vals = try aa.alloc(f64, n);
                            for (slice, vals) |r, *o| o.* = if (self.tiles.value(ci, r)) |v| v.double else 0;
                            break :blk .{ .f64 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                        },
                        .date, .time, .timestamp => blk: {
                            if (elem.type == .INT32) {
                                const vals = try aa.alloc(i32, n);
                                for (slice, vals) |r, *o| o.* = if (self.tiles.value(ci, r)) |v| std.math.cast(i32, v.int) orelse return error.Overflow else 0;
                                break :blk .{ .i32 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                            }
                            const vals = try aa.alloc(i64, n);
                            for (slice, vals) |r, *o| o.* = if (self.tiles.value(ci, r)) |v| v.int else 0;
                            break :blk .{ .i64 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                        },
                        .int96 => blk: {
                            if (elem.type == .INT96) return error.INT96ReencodeNotSupported;
                            const vals = try aa.alloc(i64, n);
                            for (slice, vals) |r, *o| {
                                o.* = if (self.tiles.value(ci, r)) |v|
                                    std.math.cast(i64, v.wide) orelse return error.Int96OutOfRange
                                else
                                    0;
                            }
                            break :blk .{ .i64 = .{ .values = vals, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                        },
                        .text, .binary, .uuid, .interval => blk: {
                            const strs = try aa.alloc([]const u8, n);
                            for (slice, strs) |r, *o| o.* = if (self.tiles.value(ci, r)) |v| v.bytes else "";
                            break :blk .{ .string = .{ .values = strs, .def_levels = defs, .max_def = @intFromBool(nullable), .has_nulls = any_null } };
                        },
                    };
                    const path = try aa.alloc([]const u8, 1);
                    path[0] = elem.name;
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

fn samePhysicalAndLogical(a: *const schema.SchemaElement, b: *const schema.SchemaElement) bool {
    if (a.type != b.type or a.repetition_type != b.repetition_type or !a.sameAnnotation(b)) return false;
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
