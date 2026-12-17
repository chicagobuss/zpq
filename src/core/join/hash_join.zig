//! Multi-key equi-join and cross-join hash table over columnar `Batch.Column` keys.
//!
//! `KeySpec.resolvePair` picks the canonical comparison `Domain` and per-side encoding metadata (`Side`).
//! `Table.build` normalizes build keys into owned flat `KeyValues` slices (plus a contiguous string byte
//! blob) charged to `SharedBudget` through `Table.charged`. Workers prepare probe chunks through `Table.prepareProbe`
//! into a reusable `ProbeScratch` charged to the same ledger; flat probe columns already in the domain borrow
//! zero-copy without allocating. Both sides share one hashing path and one equality path.
//!
//! Bucket chains strictly follow ascending `build_row` order regardless of `-j`. Above 65,535 rows with
//! `threads > 1`, parallel build splits rows into fixed 8,192-row chunks indexed by chunk ID (`counts` and
//! `offsets`), and all three passes claim chunks/partitions from shared atomic cursors with caller draining
//! so partial thread pool startup can never drop rows.

const std = @import("std");
const bytes = @import("../bytes.zig");
const schema = @import("../schema.zig");
const decimal = @import("../parquet/decimal.zig");
const expr_ast = @import("../expr/ast.zig");
const filter_eval = @import("../filter/eval.zig");
const selection = @import("../filter/selection.zig");
const core_memory = @import("../memory.zig");
const spawn = @import("../spawn.zig");

const Batch = filter_eval.Batch;
const SelectionVector = selection.SelectionVector;

pub const EMPTY: u32 = std.math.maxInt(u32);
const BUILD_CHUNK_ROWS: usize = 8192;

pub const BuildError = error{
    JoinBuildExceedsBudget,
    JoinKeyType,
    OutOfMemory,
};

pub const ProbeError = error{
    JoinKeyType,
    ExceededMemoryBudget,
    OutOfMemory,
};

pub const Domain = enum {
    i32,
    i64,
    u64,
    i128,
    i256,
    string,
};

/// Source-side decoding metadata paired with a comparison `Domain`.
pub const Side = struct {
    scale: u8 = 0,
    unsigned_32: bool = false,
    unsigned_64: bool = false,
};

/// Canonical comparison rule resolved for one `(probe, build)` equi-join key pair.
pub const KeySpec = struct {
    domain: Domain,
    common_scale: u8 = 0,
    probe: Side = .{},
    build: Side = .{},

    /// Whether `elem` is of a type the hash join admits as a join key.
    pub fn isKeyable(elem: schema.SchemaElement) bool {
        return if (SideDomain.of(elem)) |_| true else |_| false;
    }

    /// Resolves the comparison spec matching zpq's `=` rules (with 0.7.0 refusing FLOAT/DOUBLE/BOOLEAN/INT96).
    pub fn resolvePair(probe_elem: schema.SchemaElement, build_elem: schema.SchemaElement) BuildError!KeySpec {
        const p = try SideDomain.of(probe_elem);
        const b = try SideDomain.of(build_elem);
        return switch (p) {
            .string => if (b == .string) .{ .domain = .string } else error.JoinKeyType,
            .uuid => if (b == .uuid) .{ .domain = .string } else error.JoinKeyType,
            .date => if (b == .date) .{ .domain = .i32 } else error.JoinKeyType,
            .time => |pt| switch (b) {
                .time => |bt| if (pt.unit == bt.unit and pt.utc == bt.utc)
                    .{ .domain = if (pt.unit == .MILLIS) .i32 else .i64 }
                else
                    error.JoinKeyType,
                else => error.JoinKeyType,
            },
            .timestamp => |pt| switch (b) {
                .timestamp => |bt| if (pt.unit == bt.unit and pt.utc == bt.utc)
                    .{ .domain = .i64 }
                else
                    error.JoinKeyType,
                else => error.JoinKeyType,
            },
            .decimal => |ps| switch (b) {
                .decimal => |bs| resolveDecSpec(ps, bs, .{}, .{}),
                .int => |bi| resolveDecSpec(ps, 0, .{}, bi.side()),
                else => error.JoinKeyType,
            },
            .int => |pi| switch (b) {
                .decimal => |bs| resolveDecSpec(0, bs, pi.side(), .{}),
                .int => |bi| resolveIntPair(pi, bi),
                else => error.JoinKeyType,
            },
        };
    }

    fn resolveDecSpec(ps: u8, bs: u8, p_int: Side, b_int: Side) KeySpec {
        const common = @max(ps, bs);
        const p_side: Side = .{ .scale = ps, .unsigned_32 = p_int.unsigned_32, .unsigned_64 = p_int.unsigned_64 };
        const b_side: Side = .{ .scale = bs, .unsigned_32 = b_int.unsigned_32, .unsigned_64 = b_int.unsigned_64 };
        const domain: Domain = if (ps != bs or p_int.unsigned_64 or b_int.unsigned_64) .i256 else .i128;
        return .{ .domain = domain, .common_scale = common, .probe = p_side, .build = b_side };
    }

    fn resolveIntPair(pi: SideDomain.IntInfo, bi: SideDomain.IntInfo) KeySpec {
        const domain: Domain = if (pi.unsigned_64 and bi.unsigned_64)
            .u64
        else if (pi.unsigned_64 or bi.unsigned_64)
            .i128
        else if (pi.physical == .INT32 and bi.physical == .INT32 and !pi.unsigned_32 and !bi.unsigned_32)
            .i32
        else
            .i64;
        return .{ .domain = domain, .probe = pi.side(), .build = bi.side() };
    }
};

const SideDomain = union(enum) {
    int: IntInfo,
    decimal: u8,
    date,
    time: Temporal,
    timestamp: Temporal,
    string,
    uuid,

    const Temporal = struct { unit: std.meta.Tag(schema.TimeUnit), utc: bool };
    const IntInfo = struct {
        physical: schema.Type,
        unsigned_32: bool = false,
        unsigned_64: bool = false,
        fn side(self: IntInfo) Side {
            return .{ .unsigned_32 = self.unsigned_32, .unsigned_64 = self.unsigned_64 };
        }
    };

    fn of(elem: schema.SchemaElement) BuildError!SideDomain {
        if ((elem.num_children orelse 0) > 0 or elem.repetition_type == .REPEATED) return error.JoinKeyType;
        if (schema.isFloat16(elem)) return error.JoinKeyType;
        const phys = elem.type orelse return error.JoinKeyType;
        if (decimal.kindFromSchema(&elem)) |k| {
            if (!expr_ast.Dec.valid(k.precision, k.scale)) return error.JoinKeyType;
            return .{ .decimal = @intCast(k.scale) };
        }
        return switch (phys) {
            .INT32 => switch (elem.effectiveLogicalType() orelse return .{ .int = .{ .physical = .INT32 } }) {
                .DATE => .date,
                .TIME => |t| .{ .time = .{ .unit = std.meta.activeTag(t.unit), .utc = t.isAdjustedToUTC } },
                .INTEGER => .{ .int = .{ .physical = .INT32, .unsigned_32 = schema.isUnsignedIntTo32(elem) } },
                else => error.JoinKeyType,
            },
            .INT64 => switch (elem.effectiveLogicalType() orelse return .{ .int = .{ .physical = .INT64 } }) {
                .TIME => |t| .{ .time = .{ .unit = std.meta.activeTag(t.unit), .utc = t.isAdjustedToUTC } },
                .TIMESTAMP => |t| .{ .timestamp = .{ .unit = std.meta.activeTag(t.unit), .utc = t.isAdjustedToUTC } },
                .INTEGER => .{ .int = .{ .physical = .INT64, .unsigned_64 = schema.isUnsignedInt64(elem) } },
                else => error.JoinKeyType,
            },
            .BYTE_ARRAY => if (elem.converted_type == .INTERVAL)
                error.JoinKeyType
            else if ((elem.effectiveLogicalType() orelse return .string) == .STRING)
                .string
            else
                error.JoinKeyType,
            .FIXED_LEN_BYTE_ARRAY => if (elem.type_length == 16 and elem.logical_type != null and elem.logical_type.? == .UUID) .uuid else error.JoinKeyType,
            .FLOAT, .DOUBLE, .BOOLEAN, .INT96 => error.JoinKeyType,
        };
    }
};

/// Flat typed key slice shared identically by both build keys and prepared probe chunks.
pub const KeyValues = union(enum) {
    i32: []const i32,
    i64: []const i64,
    u64: []const u64,
    i128: []const i128,
    i256: []const i256,
    string: []const []const u8,
};

const OwnedBuildKey = struct {
    string_blob: []u8 = &.{},

    fn deinit(self: OwnedBuildKey, alloc: std.mem.Allocator, kv: KeyValues) void {
        if (self.string_blob.len > 0) alloc.free(self.string_blob);
        switch (kv) {
            inline else => |slice| if (slice.len > 0) alloc.free(slice),
        }
    }
};

/// Reusable per-worker scratch charged to `SharedBudget` for probe chunks needing conversion or null masks.
/// The internal arena binds lazily in `resetRetaining()` so `init()` can return cleanly by value.
pub const ProbeScratch = struct {
    charged: core_memory.Charged,
    arena: ?std.heap.ArenaAllocator = null,

    pub fn init(gpa: std.mem.Allocator, ledger: *core_memory.SharedBudget) ProbeScratch {
        return .{ .charged = .{ .child = gpa, .budget = ledger } };
    }

    fn resetRetaining(self: *ProbeScratch) std.mem.Allocator {
        if (self.arena) |*a| {
            _ = a.reset(.retain_capacity);
            return a.allocator();
        }
        self.arena = std.heap.ArenaAllocator.init(self.charged.allocator());
        return self.arena.?.allocator();
    }

    pub fn deinit(self: *ProbeScratch) void {
        if (self.arena) |*a| a.deinit();
        self.* = undefined;
    }
};

/// Validated, normalized probe chunk produced by `Table.prepareProbe`.
pub const ProbeChunk = struct {
    table: *const Table,
    rows: usize,
    keys: []const KeyValues,
    row_null: ?[]const bool,
    single_def: ?[]const u32,
    single_max_def: u32,
};

/// Fixed-capacity batch of `(probe, build)` row index pairs filled by `Table.probe`.
pub const Pairs = struct {
    probe: []u32,
    build: []u32,
    len: usize = 0,
};

/// Resumable probe cursor across fixed-capacity `Pairs` drains.
pub const Cursor = struct {
    probe_pos: usize = 0,
    build_row: u32 = EMPTY,
    probe_hash: u64 = 0,
    active: bool = false,
};

/// Hash index over a staged build side, owning normalized key arrays and chaining structures.
pub const Table = struct {
    num_rows: u32,
    has_null_keys: bool,
    mask: u32,
    buckets: []u32,
    next: []u32,
    hashes: ?[]u64,
    specs: []KeySpec,
    keys: []KeyValues,
    key_storage: []OwnedBuildKey,
    charged: core_memory.Charged,

    /// Builds a hash table over `keys[0..]` typed by `specs[0..]` (`rows` rows) charged to `ledger`.
    pub fn build(
        gpa: std.mem.Allocator,
        ledger: *core_memory.SharedBudget,
        specs: []const KeySpec,
        keys: []const Batch.Column,
        rows: usize,
        threads: usize,
    ) BuildError!Table {
        if (specs.len != keys.len) return error.JoinKeyType;
        if (rows >= EMPTY) return error.JoinBuildExceedsBudget;
        for (specs, keys) |spec, col| try validateColumn(spec.domain, col, rows);

        var table: Table = .{
            .num_rows = @intCast(rows),
            .has_null_keys = false,
            .mask = 0,
            .buckets = &.{},
            .next = &.{},
            .hashes = null,
            .specs = &.{},
            .keys = &.{},
            .key_storage = &.{},
            .charged = .{ .child = gpa, .budget = ledger },
        };
        if (specs.len == 0) return table;

        buildInner(&table, specs, keys, rows, threads) catch |err| {
            const refused = err == error.OutOfMemory and table.charged.refused.load(.monotonic);
            table.deinit();
            return if (refused) error.JoinBuildExceedsBudget else err;
        };
        return table;
    }

    pub fn deinit(self: *Table) void {
        const alloc = self.charged.allocator();
        const n_stored = @min(self.key_storage.len, self.keys.len);
        for (self.key_storage[0..n_stored], self.keys[0..n_stored]) |st, kv| st.deinit(alloc, kv);
        if (self.key_storage.len > 0) alloc.free(self.key_storage);
        if (self.keys.len > 0) alloc.free(self.keys);
        if (self.specs.len > 0) alloc.free(self.specs);
        if (self.hashes) |h| if (h.len > 0) alloc.free(h);
        if (self.next.len > 0) alloc.free(self.next);
        if (self.buckets.len > 0) alloc.free(self.buckets);
        self.* = undefined;
    }

    pub fn prepareProbe(
        self: *const Table,
        scratch: *ProbeScratch,
        probe_keys: []const Batch.Column,
        probe_rows: usize,
    ) ProbeError!ProbeChunk {
        if (probe_keys.len != self.specs.len) return error.JoinKeyType;
        for (self.specs, probe_keys) |spec, col| try validateColumn(spec.domain, col, probe_rows);
        const sa = scratch.resetRetaining();
        if (self.specs.len == 0 or probe_rows == 0 or self.num_rows == 0) {
            return .{
                .table = self,
                .rows = probe_rows,
                .keys = &.{},
                .row_null = null,
                .single_def = null,
                .single_max_def = 0,
            };
        }
        const keys = sa.alloc(KeyValues, self.specs.len) catch |err| return mapScratchErr(scratch, err);
        var single_def: ?[]const u32 = null;
        var single_max_def: u32 = 0;
        var row_null: ?[]bool = null;
        for (self.specs, probe_keys, 0..) |spec, col, i| {
            const p = prepareColumn(
                sa,
                spec.domain,
                spec.probe,
                spec.common_scale,
                col,
                probe_rows,
                null,
                false,
            ) catch |e|
                return if (e == error.JoinKeyType) error.JoinKeyType else mapScratchErr(scratch, error.OutOfMemory);
            keys[i] = p.values;
            const ni = col.nullInfo();
            if (ni.def_levels) |dl| {
                if (self.specs.len == 1) {
                    single_def = dl;
                    single_max_def = ni.max_def;
                } else {
                    const rn = row_null orelse blk: {
                        const buf = sa.alloc(bool, probe_rows) catch |err| return mapScratchErr(scratch, err);
                        @memset(buf, false);
                        row_null = buf;
                        break :blk buf;
                    };
                    markColumnNulls(rn, dl, ni.max_def, probe_rows, null);
                }
            }
        }
        return .{
            .table = self,
            .rows = probe_rows,
            .keys = keys,
            .row_null = row_null,
            .single_def = single_def,
            .single_max_def = single_max_def,
        };
    }

    pub fn probe(
        self: *const Table,
        chunk: *const ProbeChunk,
        sel: ?*const SelectionVector,
        cursor: *Cursor,
        out: *Pairs,
    ) ProbeError!bool {
        if (chunk.table != self) return error.JoinKeyType;
        std.debug.assert(out.probe.len == out.build.len);
        if (self.specs.len == 0) return self.probeCross(chunk.rows, sel, cursor, out);
        if (self.num_rows == 0 or self.buckets.len == 0 or chunk.rows == 0 or
            (chunk.keys.len == self.specs.len and cursor.probe_pos >= chunk.rows))
        {
            cursor.* = .{ .probe_pos = chunk.rows, .build_row = EMPTY, .probe_hash = 0, .active = false };
            return true;
        }
        if (chunk.keys.len != self.specs.len) return error.JoinKeyType;
        return dispatchProbe(true, self, chunk, sel, cursor, out);
    }

    pub fn countMatches(self: *const Table, chunk: *const ProbeChunk, sel: ?*const SelectionVector) ProbeError!u64 {
        if (chunk.table != self) return error.JoinKeyType;
        if (self.specs.len == 0) {
            return if (self.num_rows == 0 or chunk.rows == 0) 0 else countActive(sel, chunk.rows) * self.num_rows;
        }
        if (self.num_rows == 0 or self.buckets.len == 0 or chunk.rows == 0) return 0;
        if (chunk.keys.len != self.specs.len) return error.JoinKeyType;
        var dummy_cursor: Cursor = .{};
        var dummy_pairs: Pairs = .{ .probe = &.{}, .build = &.{}, .len = 0 };
        return dispatchProbe(false, self, chunk, sel, &dummy_cursor, &dummy_pairs);
    }

    fn probeCross(self: *const Table, probe_rows: usize, sel: ?*const SelectionVector, c: *Cursor, out: *Pairs) bool {
        if (self.num_rows == 0 or probe_rows == 0 or c.probe_pos >= probe_rows) {
            c.* = .{ .probe_pos = probe_rows, .build_row = EMPTY, .probe_hash = 0, .active = false };
            return true;
        }
        const cap = out.probe.len;
        var p = c.probe_pos;
        while (p < probe_rows) : (p += 1) {
            var b: u32 = if (c.active) c.build_row else blk: {
                if (sel) |s| if (!s.isActive(p)) continue;
                break :blk 0;
            };
            c.active = false;
            while (b < self.num_rows) : (b += 1) {
                if (out.len == cap) {
                    c.* = .{ .probe_pos = p, .build_row = b, .probe_hash = 0, .active = true };
                    return false;
                }
                out.probe[out.len] = @intCast(p);
                out.build[out.len] = b;
                out.len += 1;
            }
        }
        c.* = .{ .probe_pos = probe_rows, .build_row = EMPTY, .probe_hash = 0, .active = false };
        return true;
    }
};

fn mapScratchErr(scratch: *const ProbeScratch, err: error{OutOfMemory}) ProbeError {
    return if (scratch.charged.refused.load(.monotonic)) error.ExceededMemoryBudget else err;
}

fn isCodesOnly(col: Batch.Column) bool {
    return switch (col) {
        inline else => |c| c.codesOnly(),
    };
}

fn hasExactDecimal(col: Batch.Column) bool {
    const base = if (isCodesOnly(col)) col.dictColumn() else col;
    _ = base.exact() catch return false;
    return true;
}

fn validateColumn(domain: Domain, col: Batch.Column, rows: usize) error{JoinKeyType}!void {
    switch (col) {
        inline else => |c| {
            if (c.rowCount() < rows or c.max_rep > 0) return error.JoinKeyType;
            if (c.codesOnly() and c.dict.len == 0 and rows > 0) return error.JoinKeyType;
        },
    }
    const ok = switch (domain) {
        .i32 => col == .i32,
        .i64, .u64 => col == .i32 or col == .i64,
        .i128, .i256 => col == .i32 or col == .i64 or col == .i128 or (col == .f64 and hasExactDecimal(col)),
        .string => col == .string,
    };
    if (!ok) return error.JoinKeyType;
}

const PreparedCol = struct {
    values: KeyValues,
    storage: OwnedBuildKey = .{},
};

fn fillScaled(
    comptime Out: type,
    comptime In: type,
    comptime unsigned: bool,
    out: []Out,
    src_vals: []const In,
    codes: ?[]const u32,
    use_dict: bool,
    factor: Out,
    row_null: ?[]const bool,
) void {
    const conv = struct {
        inline fn map(v: In, f: Out) Out {
            const raw: Out = if (unsigned) blk: {
                if (@bitSizeOf(Out) == @bitSizeOf(In)) break :blk @bitCast(v);
                break :blk @as(Out, @as(@Int(.unsigned, @bitSizeOf(In)), @bitCast(v)));
            } else blk: {
                if (Out == u64) unreachable;
                break :blk @as(Out, v);
            };
            return if (f == 1) raw else raw * f;
        }
    }.map;
    if (use_dict) {
        const cs = codes.?;
        if (row_null == null) {
            for (cs[0..out.len], out) |cd, *d| d.* = conv(src_vals[cd], factor);
        } else {
            for (cs[0..out.len], out, 0..) |cd, *d, r| d.* = if (row_null.?[r]) 0 else conv(src_vals[cd], factor);
        }
    } else if (row_null == null) {
        for (src_vals[0..out.len], out) |v, *d| d.* = conv(v, factor);
    } else {
        for (src_vals[0..out.len], out, 0..) |v, *d, r| d.* = if (row_null.?[r]) 0 else conv(v, factor);
    }
}

fn prepareNumeric(
    comptime Out: type,
    alloc: std.mem.Allocator,
    col: Batch.Column,
    side: Side,
    factor: Out,
    rows: usize,
    row_null: ?[]const bool,
    copy: bool,
) BuildError![]const Out {
    if (!copy) {
        if (Out == i32 and !col.i32.codesOnly()) return col.i32.values[0..rows];
        if (Out == i64 and col == .i64 and !col.i64.codesOnly()) return col.i64.values[0..rows];
        if (Out == i128 and col == .i128 and !col.i128.codesOnly()) return col.i128.values[0..rows];
    }
    const out = try alloc.alloc(Out, rows);
    errdefer alloc.free(out);
    if (Out == i128 or Out == i256) {
        const use_dict = isCodesOnly(col);
        const base = if (use_dict) col.dictColumn() else col;
        if (base.exact()) |ex| {
            const cs = col.codes();
            if (use_dict and cs == null) return error.JoinKeyType;
            switch (ex) {
                inline else => |v| fillScaled(Out, @TypeOf(v[0]), false, out, v, cs, use_dict, factor, row_null),
            }
            return out;
        } else |_| {}
    }
    switch (col) {
        .i32 => |c| {
            if (Out == u64 and !side.unsigned_32) return error.JoinKeyType;
            const use_dict = c.codesOnly();
            const src = if (use_dict) c.dict else c.values;
            if (!use_dict and row_null == null and Out == i32) {
                @memcpy(out, src[0..rows]);
            } else if (Out != i32 and side.unsigned_32) {
                fillScaled(Out, i32, true, out, src, c.codes, use_dict, factor, row_null);
            } else {
                fillScaled(Out, i32, false, out, src, c.codes, use_dict, factor, row_null);
            }
        },
        .i64 => |c| {
            if (Out == i32) return error.JoinKeyType;
            const use_dict = c.codesOnly();
            const src = if (use_dict) c.dict else c.values;
            if (!use_dict and row_null == null and Out == i64) {
                @memcpy(out, src[0..rows]);
            } else if (Out == u64 or ((Out == i128 or Out == i256) and side.unsigned_64)) {
                fillScaled(Out, i64, true, out, src, c.codes, use_dict, factor, row_null);
            } else {
                fillScaled(Out, i64, false, out, src, c.codes, use_dict, factor, row_null);
            }
        },
        else => return error.JoinKeyType,
    }
    return out;
}

/// Normalizes a column into flat `KeyValues` of `domain` using `side`.
/// Build allocates owned slices (and string blob); probe borrows flat columns zero-copy.
fn prepareColumn(
    alloc: std.mem.Allocator,
    domain: Domain,
    side: Side,
    common_scale: u8,
    col: Batch.Column,
    rows: usize,
    row_null: ?[]const bool,
    copy: bool,
) BuildError!PreparedCol {
    return switch (domain) {
        .i32 => .{ .values = .{ .i32 = try prepareNumeric(i32, alloc, col, side, 1, rows, row_null, copy) } },
        .i64 => .{ .values = .{ .i64 = try prepareNumeric(i64, alloc, col, side, 1, rows, row_null, copy) } },
        .u64 => .{ .values = .{ .u64 = try prepareNumeric(u64, alloc, col, side, 1, rows, row_null, copy) } },
        .i128 => .{ .values = .{ .i128 = try prepareNumeric(i128, alloc, col, side, 1, rows, row_null, copy) } },
        .i256 => .{ .values = .{
            .i256 = try prepareNumeric(
                i256,
                alloc,
                col,
                side,
                pow10I256(common_scale - side.scale),
                rows,
                row_null,
                copy,
            ),
        } },
        .string => blk: {
            const c = col.string;
            if (!copy and !c.codesOnly()) break :blk .{ .values = .{ .string = c.values[0..rows] } };
            const slices = try alloc.alloc([]const u8, rows);
            errdefer alloc.free(slices);
            if (!copy) {
                const codes = c.codes orelse return error.JoinKeyType;
                if (row_null == null) {
                    for (codes[0..rows], slices) |code, *dst| dst.* = c.dict[code];
                } else {
                    for (codes[0..rows], slices, 0..) |code, *dst, r| {
                        dst.* = if (isRowNull(row_null, r)) &.{} else c.dict[code];
                    }
                }
                break :blk .{ .values = .{ .string = slices } };
            }
            var total_bytes: usize = 0;
            for (0..rows) |r| if (!isRowNull(row_null, r)) {
                total_bytes += readColVal([]const u8, c, r).len;
            };
            const blob = if (total_bytes > 0) try alloc.alloc(u8, total_bytes) else @as([]u8, &.{});
            errdefer if (blob.len > 0) alloc.free(blob);
            var at: usize = 0;
            for (0..rows) |r| {
                if (isRowNull(row_null, r)) {
                    slices[r] = &.{};
                } else {
                    const s = readColVal([]const u8, c, r);
                    if (s.len > 0) @memcpy(blob[at..][0..s.len], s);
                    slices[r] = blob[at..][0..s.len];
                    at += s.len;
                }
            }
            break :blk .{ .values = .{ .string = slices }, .storage = .{ .string_blob = blob } };
        },
    };
}

fn markColumnNulls(
    row_null: []bool,
    def_levels: []const u32,
    max_def: u32,
    rows: usize,
    has_any: ?*bool,
) void {
    for (0..rows) |r| {
        if (def_levels[r] < max_def) {
            row_null[r] = true;
            if (has_any) |p| p.* = true;
        }
    }
}

inline fn isRowNull(row_null: ?[]const bool, row: usize) bool {
    return if (row_null) |rn| rn[row] else false;
}

fn buildInner(
    table: *Table,
    specs: []const KeySpec,
    cols: []const Batch.Column,
    rows: usize,
    threads: usize,
) BuildError!void {
    const alloc = table.charged.allocator();
    table.specs = try alloc.dupe(KeySpec, specs);
    if (rows == 0) return;

    const row_null: ?[]bool = blk: {
        for (cols) |col| if (col.nullInfo().def_levels != null) {
            const rn = try alloc.alloc(bool, rows);
            @memset(rn, false);
            for (cols) |c| {
                const ni = c.nullInfo();
                if (ni.def_levels) |dl| markColumnNulls(rn, dl, ni.max_def, rows, &table.has_null_keys);
            }
            break :blk rn;
        };
        break :blk null;
    };
    defer if (row_null) |rn| alloc.free(rn);

    const ks = try alloc.alloc(KeyValues, specs.len);
    const kst = alloc.alloc(OwnedBuildKey, specs.len) catch |err| {
        alloc.free(ks);
        return err;
    };
    for (ks) |*k| k.* = .{ .i32 = &.{} };
    @memset(kst, .{});
    table.keys = ks;
    table.key_storage = kst;
    for (specs, cols, 0..) |spec, col, ki| {
        const prep = try prepareColumn(
            alloc,
            spec.domain,
            spec.build,
            spec.common_scale,
            col,
            rows,
            row_null,
            true,
        );
        table.keys[ki] = prep.values;
        table.key_storage[ki] = prep.storage;
    }

    const max_buckets: usize = if (@bitSizeOf(usize) > 32) (@as(usize, 1) << 32) else (@as(usize, 1) << 30);
    const want_buckets = @min(max_buckets, @max(@as(usize, 16), rows +| (rows / 2)));
    const num_buckets = std.math.ceilPowerOfTwoAssert(usize, want_buckets);
    table.mask = @intCast(num_buckets - 1);
    table.buckets = try alloc.alloc(u32, num_buckets);
    @memset(table.buckets, EMPTY);
    table.next = try alloc.alloc(u32, rows);
    @memset(table.next, EMPTY);

    const need_hashes = specs.len > 1 or switch (specs[0].domain) {
        .i32, .i64, .u64 => false,
        .i128, .i256, .string => true,
    };
    if (need_hashes) {
        table.hashes = try alloc.alloc(u64, rows);
        @memset(table.hashes.?, 0);
    }

    if (threads <= 1 or rows < 65_536) {
        buildSerial(table, row_null, rows);
    } else {
        // A parallel build needs 16 bytes a row more. Refused, it has linked no row yet, and the serial one needs none.
        buildParallel(table, alloc, row_null, rows, num_buckets, threads) catch |err| switch (err) {
            error.OutOfMemory => {
                table.charged.refused.store(false, .monotonic);
                buildSerial(table, row_null, rows);
            },
        };
    }
}

fn buildSerial(table: *Table, row_null: ?[]const bool, rows: usize) void {
    const mask = table.mask;
    const buckets = table.buckets;
    const next = table.next;
    const hashes = table.hashes;
    var rem = rows;
    while (rem > 0) {
        rem -= 1;
        if (isRowNull(row_null, rem)) continue;
        const h = hashRow(table.keys, rem);
        if (hashes) |hs| hs[rem] = h;
        const b: usize = @intCast(h & mask);
        next[rem] = buckets[b];
        buckets[b] = @intCast(rem);
    }
}

const BuildCtx = struct {
    const Entry = struct { row: u32, hash: u64 };
    cursor: std.atomic.Value(usize),
    num_chunks: usize,
    rows: usize,
    p_count: usize,
    part_shift: u6,
    table: *Table,
    row_null: ?[]const bool,
    counts: []usize,
    offsets: []usize,
    part_start: []const usize,
    entries: []Entry,

    fn dispatch(self: *BuildCtx, alloc: std.mem.Allocator, n: usize, comptime pass: u2) !void {
        const W = struct {
            ctx: *BuildCtx,
            fn run(w: *@This()) void {
                if (pass == 3) w.ctx.runPass3() else w.ctx.runChunkPass(pass);
            }
        };
        const ws = try alloc.alloc(W, n);
        defer alloc.free(ws);
        self.cursor.store(0, .monotonic);
        for (ws) |*w| w.* = .{ .ctx = self };
        if (ws.len > 1) _ = spawn.runTree(W, ws, .{ .stack_size = 1 << 20 }, W.run);
        W.run(&ws[0]);
    }

    fn runChunkPass(self: *BuildCtx, comptime pass: u2) void {
        const m = self.table.mask;
        const sh = self.part_shift;
        while (true) {
            const ch = self.cursor.fetchAdd(1, .monotonic);
            if (ch >= self.num_chunks) return;
            const lo = ch * BUILD_CHUNK_ROWS;
            const hi = @min(self.rows, lo + BUILD_CHUNK_ROWS);
            const slice = (if (pass == 1) self.counts else self.offsets)[ch * self.p_count ..][0..self.p_count];
            for (lo..hi) |row| {
                if (isRowNull(self.row_null, row)) continue;
                const h = if (pass == 1) hashRow(self.table.keys, row) else if (self.table.hashes) |hs|
                    hs[row]
                else
                    hashRow(self.table.keys, row);
                if (pass == 1) if (self.table.hashes) |hs| {
                    hs[row] = h;
                };
                const part: usize = @intCast((h & m) >> sh);
                if (pass == 1) {
                    slice[part] += 1;
                } else {
                    const pos = slice[part];
                    slice[part] = pos + 1;
                    self.entries[pos] = .{ .row = @intCast(row), .hash = h };
                }
            }
        }
    }

    fn runPass3(self: *BuildCtx) void {
        const m = self.table.mask;
        while (true) {
            const p = self.cursor.fetchAdd(1, .monotonic);
            if (p >= self.p_count) return;
            const slice = self.entries[self.part_start[p]..self.part_start[p + 1]];
            // Prepend backwards so bucket chains emit matching rows in strictly ascending build_row order.
            var i = slice.len;
            while (i > 0) {
                i -= 1;
                const e = slice[i];
                const b: usize = @intCast(e.hash & m);
                self.table.next[e.row] = self.table.buckets[b];
                self.table.buckets[b] = e.row;
            }
        }
    }
};

fn buildParallel(
    table: *Table,
    alloc: std.mem.Allocator,
    row_null: ?[]const bool,
    rows: usize,
    num_buckets: usize,
    threads: usize,
) !void {
    const p_count = std.math.ceilPowerOfTwoAssert(usize, @as(usize, @min(threads, 32)) * 2);
    const num_chunks = std.math.divCeil(usize, rows, BUILD_CHUNK_ROWS) catch unreachable;
    const w_count = @min(@min(threads, 64), num_chunks);
    const part_shift: u6 = @intCast(@ctz(num_buckets) - @ctz(p_count));

    // Keyed by chunk ID rather than worker slot so any started thread can claim any chunk cleanly.
    const counts = try alloc.alloc(usize, num_chunks * p_count);
    defer alloc.free(counts);
    @memset(counts, 0);
    const offsets = try alloc.alloc(usize, num_chunks * p_count);
    defer alloc.free(offsets);
    const part_start = try alloc.alloc(usize, p_count + 1);
    defer alloc.free(part_start);

    var ctx: BuildCtx = .{
        .cursor = .init(0),
        .num_chunks = num_chunks,
        .rows = rows,
        .p_count = p_count,
        .part_shift = part_shift,
        .table = table,
        .row_null = row_null,
        .counts = counts,
        .offsets = offsets,
        .part_start = part_start,
        .entries = &.{},
    };
    try ctx.dispatch(alloc, w_count, 1);

    var total_valid: usize = 0;
    for (0..p_count) |p| {
        part_start[p] = total_valid;
        for (0..num_chunks) |ch| {
            offsets[ch * p_count + p] = total_valid;
            total_valid += counts[ch * p_count + p];
        }
    }
    part_start[p_count] = total_valid;
    if (total_valid == 0) return;

    ctx.entries = try alloc.alloc(BuildCtx.Entry, total_valid);
    defer alloc.free(ctx.entries);
    try ctx.dispatch(alloc, w_count, 2);
    try ctx.dispatch(alloc, @min(threads, p_count), 3);
}

const ProbeMode = enum { i32, i64, string, general };

fn dispatchProbe(
    comptime emit: bool,
    table: *const Table,
    chunk: *const ProbeChunk,
    sel: ?*const SelectionVector,
    cursor: *Cursor,
    out: *Pairs,
) if (emit) bool else u64 {
    return switch (selectProbeMode(table)) {
        .i32 => runProbe(emit, .i32, table, chunk, sel, cursor, out),
        .i64 => runProbe(emit, .i64, table, chunk, sel, cursor, out),
        .string => runProbe(emit, .string, table, chunk, sel, cursor, out),
        .general => runProbe(emit, .general, table, chunk, sel, cursor, out),
    };
}

fn selectProbeMode(self: *const Table) ProbeMode {
    if (self.specs.len != 1) return .general;
    return switch (self.specs[0].domain) {
        .i32 => .i32,
        .i64 => .i64,
        .string => .string,
        .u64, .i128, .i256 => .general,
    };
}

inline fn runProbe(
    comptime emit: bool,
    comptime mode: ProbeMode,
    table: *const Table,
    chunk: *const ProbeChunk,
    sel: ?*const SelectionVector,
    cursor: *Cursor,
    out: *Pairs,
) if (emit) bool else u64 {
    const cap = if (emit) out.probe.len else 0;
    const out_probe = if (emit) out.probe else &.{};
    const out_build = if (emit) out.build else &.{};
    const buckets = table.buckets;
    const next = table.next;
    const mask = table.mask;
    const hashes = table.hashes;
    const b_i32: []const i32 = if (mode == .i32) table.keys[0].i32 else &.{};
    const b_i64: []const i64 = if (mode == .i64) table.keys[0].i64 else &.{};
    const b_str: []const []const u8 = if (mode == .string) table.keys[0].string else &.{};
    const p_i32: []const i32 = if (mode == .i32) chunk.keys[0].i32 else &.{};
    const p_i64: []const i64 = if (mode == .i64) chunk.keys[0].i64 else &.{};
    const p_str: []const []const u8 = if (mode == .string) chunk.keys[0].string else &.{};
    const sdef = chunk.single_def;
    const smax = chunk.single_max_def;
    const row_null = chunk.row_null;

    var out_len: usize = if (emit) out.len else 0;
    var count: u64 = 0;
    var p: usize = if (emit) cursor.probe_pos else 0;

    while (p < chunk.rows) : (p += 1) {
        var h: u64 = undefined;
        var b_row: u32 = undefined;
        if (emit and cursor.active) {
            h = cursor.probe_hash;
            b_row = cursor.build_row;
            cursor.active = false;
        } else {
            if (sel) |s| if (!s.isActive(p)) continue;
            if (sdef) |dl| if (dl[p] < smax) continue;
            if (mode == .general) if (isRowNull(row_null, p)) continue;
            h = switch (mode) {
                .i32 => hashI64(@as(i64, p_i32[p])),
                .i64 => hashI64(p_i64[p]),
                .string => hashString(p_str[p]),
                .general => hashRow(chunk.keys, p),
            };
            b_row = buckets[@intCast(h & mask)];
        }

        while (b_row != EMPTY) : (b_row = next[b_row]) {
            const matched = switch (mode) {
                .i32 => b_i32[b_row] == p_i32[p],
                .i64 => b_i64[b_row] == p_i64[p],
                .string => hashes.?[b_row] == h and bytes.keyEql(b_str[b_row], p_str[p]),
                .general => (if (hashes) |hs| hs[b_row] == h else true) and
                    rowsEqual(table.keys, b_row, chunk.keys, p),
            };
            if (matched) {
                if (emit) {
                    if (out_len == cap) {
                        out.len = out_len;
                        cursor.* = .{
                            .probe_pos = p,
                            .build_row = b_row,
                            .probe_hash = h,
                            .active = true,
                        };
                        return false;
                    }
                    out_probe[out_len] = @intCast(p);
                    out_build[out_len] = b_row;
                    out_len += 1;
                } else {
                    count += 1;
                }
            }
        }
    }

    if (emit) {
        out.len = out_len;
        cursor.* = .{ .probe_pos = chunk.rows, .build_row = EMPTY, .probe_hash = 0, .active = false };
        return true;
    }
    return count;
}

fn countActive(sel: ?*const SelectionVector, probe_rows: usize) u64 {
    const s = sel orelse return @intCast(probe_rows);
    if (probe_rows == s.len) return @intCast(s.count());
    var n: u64 = 0;
    const full_words = probe_rows / 64;
    for (s.mask[0..full_words]) |w| n += @popCount(w);
    const rem = probe_rows % 64;
    if (rem != 0) {
        const mask = (@as(u64, 1) << @intCast(rem)) - 1;
        n += @popCount(s.mask[full_words] & mask);
    }
    return n;
}

inline fn readColVal(comptime T: type, c: filter_eval.ColumnT(T), row: usize) T {
    return if (c.codesOnly()) c.dict[c.codes.?[row]] else c.values[row];
}

inline fn hashRow(keys: []const KeyValues, row: usize) u64 {
    if (keys.len == 1) return hashColVal(keys[0], row);
    var acc: u64 = 0x517cc1b727220a95;
    for (keys) |col| acc = hashCombine(acc, hashColVal(col, row));
    return acc;
}

inline fn hashColVal(col: KeyValues, row: usize) u64 {
    return switch (col) {
        .i32 => |v| hashI64(@as(i64, v[row])),
        .i64 => |v| hashI64(v[row]),
        .u64 => |v| hashU64(v[row]),
        .i128 => |v| blk: {
            const x: u128 = @bitCast(v[row]);
            break :blk hashCombine(hashU64(@truncate(x)), hashU64(@truncate(x >> 64)));
        },
        .i256 => |v| blk: {
            const x: u256 = @bitCast(v[row]);
            var a = hashCombine(hashU64(@truncate(x)), hashU64(@truncate(x >> 64)));
            a = hashCombine(a, hashU64(@truncate(x >> 128)));
            break :blk hashCombine(a, hashU64(@truncate(x >> 192)));
        },
        .string => |v| hashString(v[row]),
    };
}

inline fn rowsEqual(a: []const KeyValues, a_row: usize, b: []const KeyValues, b_row: usize) bool {
    for (a, b) |ca, cb| {
        const eq = switch (ca) {
            .i32 => |va| va[a_row] == cb.i32[b_row],
            .i64 => |va| va[a_row] == cb.i64[b_row],
            .u64 => |va| va[a_row] == cb.u64[b_row],
            .i128 => |va| va[a_row] == cb.i128[b_row],
            .i256 => |va| va[a_row] == cb.i256[b_row],
            .string => |va| bytes.keyEql(va[a_row], cb.string[b_row]),
        };
        if (!eq) return false;
    }
    return true;
}

inline fn hashU64(v: u64) u64 {
    var x = v;
    x ^= x >> 33;
    x *%= 0xff51afd7ed558ccd;
    x ^= x >> 33;
    x *%= 0xc4ceb9fe1a85ec53;
    return x ^ (x >> 33);
}
inline fn hashI64(v: i64) u64 {
    return hashU64(@bitCast(v));
}
inline fn hashString(s: []const u8) u64 {
    return std.hash.Wyhash.hash(0, s);
}
inline fn hashCombine(acc: u64, h: u64) u64 {
    var x = acc ^ (h +% 0x9e3779b97f4a7c15 +% (acc << 6) +% (acc >> 2));
    x ^= x >> 30;
    x *%= 0xbf58476d1ce4e5b9;
    return x ^ (x >> 27);
}

const pow10_i256_table: [39]i256 = blk: {
    @setEvalBranchQuota(200);
    var t: [39]i256 = undefined;
    var v: i256 = 1;
    for (&t) |*entry| {
        entry.* = v;
        v *= 10;
    }
    break :blk t;
};

inline fn pow10I256(n: u8) i256 {
    std.debug.assert(n <= expr_ast.Dec.max_precision);
    return pow10_i256_table[n];
}

// ============================================================================
// Tests
// ============================================================================

fn makeElem(phys: ?schema.Type) schema.SchemaElement {
    return .{
        .type = phys,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "k",
        .num_children = null,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
}

fn makeDecElem(phys: schema.Type, precision: i32, scale: i32) schema.SchemaElement {
    var e = makeElem(phys);
    e.logical_type = .{ .DECIMAL = .{ .precision = precision, .scale = scale } };
    e.precision = precision;
    e.scale = scale;
    if (phys == .FIXED_LEN_BYTE_ARRAY) e.type_length = decimal.minBytesForPrecision(precision);
    return e;
}

fn makeIntElem(phys: schema.Type, bits: i8, signed: bool) schema.SchemaElement {
    var e = makeElem(phys);
    e.logical_type = .{ .INTEGER = .{ .bitWidth = bits, .isSigned = signed } };
    return e;
}

fn makeStrElem() schema.SchemaElement {
    var e = makeElem(.BYTE_ARRAY);
    e.logical_type = .{ .STRING = .{} };
    return e;
}

const CollectedPairs = struct {
    probe: []u32,
    build: []u32,

    fn deinit(self: CollectedPairs, gpa: std.mem.Allocator) void {
        gpa.free(self.probe);
        gpa.free(self.build);
    }
};

fn collectAllPairs(
    gpa: std.mem.Allocator,
    ledger: *core_memory.SharedBudget,
    table: *const Table,
    probe_keys: []const Batch.Column,
    probe_rows: usize,
    sel: ?*const SelectionVector,
    cap: usize,
) !CollectedPairs {
    var scratch = ProbeScratch.init(gpa, ledger);
    defer scratch.deinit();
    const chunk = try table.prepareProbe(&scratch, probe_keys, probe_rows);
    const p_buf = try gpa.alloc(u32, cap);
    defer gpa.free(p_buf);
    const b_buf = try gpa.alloc(u32, cap);
    defer gpa.free(b_buf);
    var p_all: std.ArrayList(u32) = .empty;
    errdefer p_all.deinit(gpa);
    var b_all: std.ArrayList(u32) = .empty;
    errdefer b_all.deinit(gpa);

    var cursor: Cursor = .{};
    var pairs: Pairs = .{ .probe = p_buf, .build = b_buf, .len = 0 };
    while (true) {
        pairs.len = 0;
        const done = try table.probe(&chunk, sel, &cursor, &pairs);
        try p_all.appendSlice(gpa, pairs.probe[0..pairs.len]);
        try b_all.appendSlice(gpa, pairs.build[0..pairs.len]);
        if (done) break;
    }
    return .{
        .probe = try p_all.toOwnedSlice(gpa),
        .build = try b_all.toOwnedSlice(gpa),
    };
}

test "hash_join resolves admitted key pairs and matches filter/parser `=` except named 0.7.0 exclusions" {
    const syntax = @import("../expr/syntax.zig");
    const filter_parser = @import("../filter/parser.zig");
    const Case = struct { name: []const u8, elem: schema.SchemaElement };
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    var date_e = makeElem(.INT32);
    date_e.logical_type = .{ .DATE = .{} };
    var ts_ms_utc = makeElem(.INT64);
    ts_ms_utc.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MILLIS = .{} } } };
    var ts_us_utc = makeElem(.INT64);
    ts_us_utc.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } };
    var ts_us_local = makeElem(.INT64);
    ts_us_local.logical_type = .{ .TIMESTAMP = .{ .isAdjustedToUTC = false, .unit = .{ .MICROS = .{} } } };
    var tm_ms = makeElem(.INT32);
    tm_ms.logical_type = .{ .TIME = .{ .isAdjustedToUTC = true, .unit = .{ .MILLIS = .{} } } };
    var tm_us = makeElem(.INT64);
    tm_us.logical_type = .{ .TIME = .{ .isAdjustedToUTC = true, .unit = .{ .MICROS = .{} } } };
    var uuid_e = makeElem(.FIXED_LEN_BYTE_ARRAY);
    uuid_e.type_length = 16;
    uuid_e.logical_type = .{ .UUID = .{} };
    var f16_e = makeElem(.FIXED_LEN_BYTE_ARRAY);
    f16_e.type_length = 2;
    f16_e.logical_type = .{ .FLOAT16 = .{} };
    var flba_e = makeElem(.FIXED_LEN_BYTE_ARRAY);
    flba_e.type_length = 4;
    var interval_e = makeElem(.BYTE_ARRAY);
    interval_e.converted_type = .INTERVAL;

    const cases = [_]Case{
        .{ .name = "i32", .elem = makeElem(.INT32) },
        .{ .name = "i64", .elem = makeElem(.INT64) },
        .{ .name = "i16", .elem = makeIntElem(.INT32, 16, true) },
        .{ .name = "u8", .elem = makeIntElem(.INT32, 8, false) },
        .{ .name = "u32", .elem = makeIntElem(.INT32, 32, false) },
        .{ .name = "u64", .elem = makeIntElem(.INT64, 64, false) },
        .{ .name = "date", .elem = date_e },
        .{ .name = "tm_ms", .elem = tm_ms },
        .{ .name = "tm_us", .elem = tm_us },
        .{ .name = "ts_ms_utc", .elem = ts_ms_utc },
        .{ .name = "ts_us_utc", .elem = ts_us_utc },
        .{ .name = "ts_us_local", .elem = ts_us_local },
        .{ .name = "dec_9_2", .elem = makeDecElem(.INT32, 9, 2) },
        .{ .name = "dec_18_4", .elem = makeDecElem(.INT64, 18, 4) },
        .{ .name = "dec_38_0", .elem = makeDecElem(.FIXED_LEN_BYTE_ARRAY, 38, 0) },
        .{ .name = "str", .elem = makeStrElem() },
        .{ .name = "bytes", .elem = makeElem(.BYTE_ARRAY) },
        .{ .name = "f32", .elem = makeElem(.FLOAT) },
        .{ .name = "f64", .elem = makeElem(.DOUBLE) },
        .{ .name = "f16", .elem = f16_e },
        .{ .name = "bool", .elem = makeElem(.BOOLEAN) },
        .{ .name = "int96", .elem = makeElem(.INT96) },
        .{ .name = "uuid", .elem = uuid_e },
        .{ .name = "flba", .elem = flba_e },
        .{ .name = "interval", .elem = interval_e },
    };

    for (cases) |ca| {
        for (cases) |cb| {
            var ea = ca.elem;
            var eb = cb.elem;
            ea.name = "a";
            eb.name = "b";
            var elems = [_]schema.SchemaElement{
                .{
                    .type = null,
                    .type_length = null,
                    .repetition_type = null,
                    .name = "schema",
                    .num_children = 2,
                    .scale = null,
                    .precision = null,
                    .field_id = null,
                },
                ea,
                eb,
            };
            const file: schema.FileMetaData = .{
                .version = 2,
                .schema = .fromOwnedSlice(&elems),
                .num_rows = 0,
                .row_groups = .empty,
                .created_by = null,
            };
            const left: syntax.Expr = .{ .column = "a" };
            const right: syntax.Expr = .{ .column = "b" };
            const pred: syntax.Predicate = .{ .expr_compare = .{
                .left = &left,
                .op = .Eq,
                .right = &right,
            } };
            const where_ok = if (filter_parser.bindSyntax(arena, pred, &file, null)) |_| true else |_| false;
            const join_ok = if (KeySpec.resolvePair(ca.elem, cb.elem)) |_| true else |_| false;

            const is_num = struct {
                fn f(n: []const u8) bool {
                    return std.mem.eql(u8, n, "i32") or std.mem.eql(u8, n, "i64") or
                        std.mem.eql(u8, n, "i16") or std.mem.eql(u8, n, "u8") or
                        std.mem.eql(u8, n, "u32") or std.mem.eql(u8, n, "u64") or
                        std.mem.eql(u8, n, "dec_9_2") or std.mem.eql(u8, n, "dec_18_4") or
                        std.mem.eql(u8, n, "dec_38_0");
                }
            }.f;
            const is_float = struct {
                fn f(n: []const u8) bool {
                    return std.mem.eql(u8, n, "f32") or std.mem.eql(u8, n, "f64") or std.mem.eql(u8, n, "f16");
                }
            }.f;
            const is_str_or_bytes = struct {
                fn f(n: []const u8) bool {
                    return std.mem.eql(u8, n, "str") or std.mem.eql(u8, n, "bytes");
                }
            }.f;
            const is_flba_or_uuid_or_iv = struct {
                fn f(n: []const u8) bool {
                    return std.mem.eql(u8, n, "flba") or std.mem.eql(u8, n, "uuid") or std.mem.eql(u8, n, "interval");
                }
            }.f;
            const is_tm = struct {
                fn f(n: []const u8) bool {
                    return std.mem.eql(u8, n, "tm_ms") or std.mem.eql(u8, n, "tm_us");
                }
            }.f;

            // Named intentional differences between JOINS-070 0.7.0 key rules and WHERE `=`:
            // - FLOAT / DOUBLE / FLOAT16 (vs float or numeric) refused with JoinKeyType in 0.7.0
            // - BOOLEAN (vs bool or numeric) refused in 0.7.0
            // - INT96 refused as a join key in 0.7.0
            // - non-decimal FIXED_LEN_BYTE_ARRAY / INTERVAL refused as join keys in 0.7.0, and a UUID joins only a UUID
            // - TIMESTAMP UTC vs local refused in join keys (filter/eval checks temporal unit only)
            // - TIME compared strictly as matching-unit temporal in join keys (expr/parser binds TIME as plain i64)
            const diff_float = (is_float(ca.name) and (is_float(cb.name) or is_num(cb.name) or
                std.mem.eql(u8, cb.name, "bool") or std.mem.eql(u8, cb.name, "tm_ms") or
                std.mem.eql(u8, cb.name, "tm_us"))) or
                (is_float(cb.name) and (is_num(ca.name) or std.mem.eql(u8, ca.name, "bool") or
                    std.mem.eql(u8, ca.name, "tm_ms") or std.mem.eql(u8, ca.name, "tm_us")));
            const diff_bool = (std.mem.eql(u8, ca.name, "bool") and (std.mem.eql(u8, cb.name, "bool") or
                is_num(cb.name) or is_tm(cb.name))) or
                (std.mem.eql(u8, cb.name, "bool") and (is_num(ca.name) or is_tm(ca.name)));
            const diff_int96 = std.mem.eql(u8, ca.name, "int96") or std.mem.eql(u8, cb.name, "int96");
            const diff_flba_bytes = (is_flba_or_uuid_or_iv(ca.name) or is_flba_or_uuid_or_iv(cb.name)) and
                (is_str_or_bytes(ca.name) or is_flba_or_uuid_or_iv(ca.name)) and
                (is_str_or_bytes(cb.name) or is_flba_or_uuid_or_iv(cb.name));
            const diff_ts_utc = (std.mem.eql(u8, ca.name, "ts_us_utc") and std.mem.eql(u8, cb.name, "ts_us_local")) or
                (std.mem.eql(u8, ca.name, "ts_us_local") and std.mem.eql(u8, cb.name, "ts_us_utc"));
            const diff_time = (is_tm(ca.name) and (is_num(cb.name) or is_tm(cb.name))) or
                (is_tm(cb.name) and is_num(ca.name));

            const intentional_diff = diff_float or diff_bool or diff_int96 or
                diff_flba_bytes or diff_ts_utc or diff_time;
            if (!intentional_diff) {
                try std.testing.expectEqual(where_ok, join_ok);
            } else {
                const one_kind = std.mem.eql(u8, ca.name, cb.name) and (is_tm(ca.name) or std.mem.eql(u8, ca.name, "uuid"));
                try std.testing.expectEqual(one_kind, join_ok);
            }
        }
    }
}

test "hash_join refuses bad probe calls and budget exhaustion cleanly in all modes" {
    const gpa = std.testing.allocator;
    var ledger: core_memory.SharedBudget = .{ .limit = 4 << 20 };

    // Key count mismatches return JoinKeyType (never "0 matches").
    const b_vals = [_]i32{ 1, 2, 3 };
    var ht = try Table.build(gpa, &ledger, &.{.{ .domain = .i32 }}, &.{.{ .i32 = .{ .values = &b_vals } }}, 3, 1);
    defer ht.deinit();

    var scratch = ProbeScratch.init(gpa, &ledger);
    defer scratch.deinit();
    try std.testing.expectError(error.JoinKeyType, ht.prepareProbe(&scratch, &.{}, 3));
    try std.testing.expectError(
        error.JoinKeyType,
        ht.prepareProbe(
            &scratch,
            &.{ .{ .i32 = .{ .values = &b_vals } }, .{ .i32 = .{ .values = &b_vals } } },
            3,
        ),
    );
    // Cross-join table (0 specs) rejects non-zero probe_keys.
    var ht_cross = try Table.build(gpa, &ledger, &.{}, &.{}, 2, 1);
    defer ht_cross.deinit();
    try std.testing.expectError(
        error.JoinKeyType,
        ht_cross.prepareProbe(&scratch, &.{.{ .i32 = .{ .values = &b_vals } }}, 3),
    );

    // Incompatible probe column types return JoinKeyType in all build modes (including ReleaseFast).
    const strs = [_][]const u8{ "a", "b", "c" };
    try std.testing.expectError(
        error.JoinKeyType,
        ht.prepareProbe(&scratch, &.{.{ .string = .{ .values = &strs } }}, 3),
    );
    try std.testing.expectError(
        error.JoinKeyType,
        ht.prepareProbe(&scratch, &.{.{ .i32 = .{ .values = b_vals[0..2] } }}, 3),
    );

    // Decimal probe backed by .f64 without .unscaled returns JoinKeyType (never unreachable).
    const dec_spec = try KeySpec.resolvePair(makeDecElem(.INT32, 9, 1), makeDecElem(.INT64, 18, 3));
    const b_dec = [_]i128{ 1500, 0 };
    var ht_dec = try Table.build(gpa, &ledger, &.{dec_spec}, &.{.{ .i128 = .{ .values = &b_dec } }}, 2, 1);
    defer ht_dec.deinit();
    const f_vals = [_]f64{ 1.5, 0.0 };
    try std.testing.expectError(
        error.JoinKeyType,
        ht_dec.prepareProbe(&scratch, &.{.{ .f64 = .{ .values = &f_vals } }}, 2),
    );

    // ProbeScratch budget exhaustion refuses with ExceededMemoryBudget cleanly.
    var tiny_ledger: core_memory.SharedBudget = .{ .limit = 64 };
    var tiny_scratch = ProbeScratch.init(gpa, &tiny_ledger);
    defer tiny_scratch.deinit();
    try std.testing.expectError(
        error.ExceededMemoryBudget,
        ht_dec.prepareProbe(&tiny_scratch, &.{.{ .i128 = .{ .values = &b_dec } }}, 2),
    );
}

test "hash_join refuses float/NaN/-0.0 keys cleanly and matches DECIMAL zero encodings" {
    const gpa = std.testing.allocator;
    var ledger: core_memory.SharedBudget = .{ .limit = 4 << 20 };

    const f32_vals = [_]f32{ std.math.nan(f32), -0.0, 0.0, 1.5 };
    const f64_vals = [_]f64{ std.math.nan(f64), -0.0, 0.0, 1.5 };
    try std.testing.expectError(
        error.JoinKeyType,
        Table.build(gpa, &ledger, &.{.{ .domain = .i32 }}, &.{.{ .f32 = .{ .values = &f32_vals } }}, 4, 1),
    );
    try std.testing.expectError(
        error.JoinKeyType,
        Table.build(gpa, &ledger, &.{.{ .domain = .i64 }}, &.{.{ .f64 = .{ .values = &f64_vals } }}, 4, 1),
    );
    try std.testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));

    const spec = try KeySpec.resolvePair(makeDecElem(.INT32, 9, 1), makeDecElem(.INT64, 18, 3));
    const build_f64 = [_]f64{ -0.0, 1.5, 0.0 };
    const build_raw = [_]i64{ 0, 1500, 0 };
    const build_col: Batch.Column = .{ .f64 = .{ .values = &build_f64, .unscaled = .{ .i64 = &build_raw } } };
    var ht = try Table.build(gpa, &ledger, &.{spec}, &.{build_col}, build_f64.len, 1);
    defer ht.deinit();

    const probe_f64 = [_]f64{ 0.0, -0.0, 1.5 };
    const probe_raw = [_]i32{ 0, 0, 15 };
    const probe_col: Batch.Column = .{ .f64 = .{ .values = &probe_f64, .unscaled = .{ .i32 = &probe_raw } } };
    const got = try collectAllPairs(gpa, &ledger, &ht, &.{probe_col}, probe_f64.len, null, 2);
    defer got.deinit(gpa);
    try std.testing.expectEqualSlices(u32, &.{ 0, 0, 1, 1, 2 }, got.probe);
    try std.testing.expectEqualSlices(u32, &.{ 0, 2, 0, 2, 1 }, got.build);
}

test "hash_join handles INT32 vs INT64, unsigned bounds, and large DECIMAL scales" {
    const gpa = std.testing.allocator;
    var ledger: core_memory.SharedBudget = .{ .limit = 8 << 20 };

    const mixed_spec = try KeySpec.resolvePair(makeElem(.INT32), makeElem(.INT64));
    const b_i64 = [_]i64{ 10, (@as(i64, std.math.maxInt(i32)) + 5), -7, 10 };
    var ht_mixed = try Table.build(gpa, &ledger, &.{mixed_spec}, &.{.{ .i64 = .{ .values = &b_i64 } }}, 4, 1);
    defer ht_mixed.deinit();
    const p_i32 = [_]i32{ -7, 10, std.math.maxInt(i32) };
    const got_mixed = try collectAllPairs(gpa, &ledger, &ht_mixed, &.{.{ .i32 = .{ .values = &p_i32 } }}, 3, null, 16);
    defer got_mixed.deinit(gpa);
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 1 }, got_mixed.probe);
    try std.testing.expectEqualSlices(u32, &.{ 2, 0, 3 }, got_mixed.build);

    const u_spec = try KeySpec.resolvePair(makeElem(.INT64), makeIntElem(.INT64, 64, false));
    const b_u64_bits = [_]i64{ @bitCast(@as(u64, std.math.maxInt(u64))), 42 };
    var ht_u = try Table.build(gpa, &ledger, &.{u_spec}, &.{.{ .i64 = .{ .values = &b_u64_bits } }}, 2, 1);
    defer ht_u.deinit();
    const p_i64 = [_]i64{ -1, 42 };
    const got_u = try collectAllPairs(gpa, &ledger, &ht_u, &.{.{ .i64 = .{ .values = &p_i64 } }}, 2, null, 8);
    defer got_u.deinit(gpa);
    try std.testing.expectEqualSlices(u32, &.{1}, got_u.probe);
    try std.testing.expectEqualSlices(u32, &.{1}, got_u.build);

    const dec_spec = try KeySpec.resolvePair(makeDecElem(.FIXED_LEN_BYTE_ARRAY, 38, 0), makeDecElem(.INT64, 10, 2));
    const b_dec = [_]i128{ 100, -250, 999 };
    var ht_dec = try Table.build(gpa, &ledger, &.{dec_spec}, &.{.{ .i128 = .{ .values = &b_dec } }}, 3, 1);
    defer ht_dec.deinit();
    const huge: i128 = @as(i128, 1_000_000_000_000_000_000) * 1_000_000_000_000_000;
    const p_dec = [_]i128{ huge, 1, -2 };
    const got_dec = try collectAllPairs(gpa, &ledger, &ht_dec, &.{.{ .i128 = .{ .values = &p_dec } }}, 3, null, 8);
    defer got_dec.deinit(gpa);
    try std.testing.expectEqualSlices(u32, &.{1}, got_dec.probe);
    try std.testing.expectEqualSlices(u32, &.{0}, got_dec.build);
}

test "hash_join handles NULL keys, repeating keys, owned strings, and multi-column composite keys" {
    const gpa = std.testing.allocator;
    var ledger: core_memory.SharedBudget = .{ .limit = 8 << 20 };

    const b_vals = [_]i32{ 10, 999, 20, 10, 888, 20 };
    const b_defs = [_]u32{ 1, 0, 1, 1, 0, 1 };
    const build_col: Batch.Column = .{ .i32 = .{
        .values = &b_vals,
        .def_levels = &b_defs,
        .max_def = 1,
        .has_nulls = true,
    } };
    var ht = try Table.build(gpa, &ledger, &.{.{ .domain = .i32 }}, &.{build_col}, b_vals.len, 1);
    defer ht.deinit();
    try std.testing.expect(ht.has_null_keys);
    try std.testing.expectEqual(@as(u32, 6), ht.num_rows);

    const p_vals = [_]i32{ 999, 10, 30, 20, 10 };
    const p_defs = [_]u32{ 0, 1, 1, 1, 1 };
    const probe_col: Batch.Column = .{ .i32 = .{
        .values = &p_vals,
        .def_levels = &p_defs,
        .max_def = 1,
        .has_nulls = true,
    } };
    const got = try collectAllPairs(gpa, &ledger, &ht, &.{probe_col}, p_vals.len, null, 3);
    defer got.deinit(gpa);
    try std.testing.expectEqualSlices(u32, &.{ 1, 1, 3, 3, 4, 4 }, got.probe);
    try std.testing.expectEqualSlices(u32, &.{ 0, 3, 2, 5, 0, 3 }, got.build);

    var scratch = ProbeScratch.init(gpa, &ledger);
    defer scratch.deinit();
    const pchunk = try ht.prepareProbe(&scratch, &.{probe_col}, p_vals.len);
    try std.testing.expectEqual(@as(u64, 6), try ht.countMatches(&pchunk, null));

    const s0 = try gpa.dupe(u8, "shared_prefix_0000000000000000000000000000000000000000000000000000_alpha");
    defer gpa.free(s0);
    const s1 = try gpa.dupe(u8, "");
    defer gpa.free(s1);
    const b_str = [_][]const u8{ s0, s1, "ignored_null", s0 };
    const b_k0 = [_]i32{ 1, 2, 1, 1 };
    const b_k1_defs = [_]u32{ 1, 1, 0, 1 };
    var ht_comp = try Table.build(
        gpa,
        &ledger,
        &.{ .{ .domain = .i32 }, .{ .domain = .string } },
        &.{
            .{ .i32 = .{ .values = &b_k0 } },
            .{ .string = .{ .values = &b_str, .def_levels = &b_k1_defs, .max_def = 1, .has_nulls = true } },
        },
        b_k0.len,
        1,
    );
    defer ht_comp.deinit();

    @memset(s0, 'X');

    const p_k0 = [_]i32{ 1, 2, 1 };
    const p_str = [_][]const u8{
        "shared_prefix_0000000000000000000000000000000000000000000000000000_alpha",
        "",
        "shared_prefix_0000000000000000000000000000000000000000000000000000_beta",
    };
    const got_comp = try collectAllPairs(
        gpa,
        &ledger,
        &ht_comp,
        &.{ .{ .i32 = .{ .values = &p_k0 } }, .{ .string = .{ .values = &p_str } } },
        p_k0.len,
        null,
        2,
    );
    defer got_comp.deinit(gpa);
    try std.testing.expectEqualSlices(u32, &.{ 0, 0, 1 }, got_comp.probe);
    try std.testing.expectEqualSlices(u32, &.{ 0, 3, 1 }, got_comp.build);
}

test "hash_join handles heavy skew, empty sides, cross join, and dictionary-coded columns" {
    const gpa = std.testing.allocator;
    var ledger: core_memory.SharedBudget = .{ .limit = 16 << 20 };

    const n_skew = 10_000;
    const b_skew = try gpa.alloc(i32, n_skew);
    defer gpa.free(b_skew);
    for (b_skew, 0..) |*v, i| v.* = if (i % 20 == 0) 99 else 42;
    var ht_skew = try Table.build(
        gpa,
        &ledger,
        &.{.{ .domain = .i32 }},
        &.{.{ .i32 = .{ .values = b_skew } }},
        n_skew,
        1,
    );
    defer ht_skew.deinit();

    const p_skew = [_]i32{ 42, 7, 42 };
    const got_skew = try collectAllPairs(gpa, &ledger, &ht_skew, &.{.{ .i32 = .{ .values = &p_skew } }}, 3, null, 17);
    defer got_skew.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 19_000), got_skew.probe.len);
    for (0..9_500) |idx| {
        try std.testing.expectEqual(@as(u32, 0), got_skew.probe[idx]);
        try std.testing.expectEqual(@as(u32, 2), got_skew.probe[9_500 + idx]);
        if (idx > 0) try std.testing.expect(got_skew.build[idx - 1] < got_skew.build[idx]);
    }

    var ht_empty = try Table.build(gpa, &ledger, &.{.{ .domain = .i32 }}, &.{.{ .i32 = .{ .values = &.{} } }}, 0, 1);
    defer ht_empty.deinit();
    const got_e1 = try collectAllPairs(gpa, &ledger, &ht_empty, &.{.{ .i32 = .{ .values = &p_skew } }}, 3, null, 8);
    defer got_e1.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 0), got_e1.probe.len);
    const got_e2 = try collectAllPairs(gpa, &ledger, &ht_skew, &.{.{ .i32 = .{ .values = &.{} } }}, 0, null, 8);
    defer got_e2.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 0), got_e2.probe.len);

    var ht_cross = try Table.build(gpa, &ledger, &.{}, &.{}, 3, 1);
    defer ht_cross.deinit();
    var sel = try SelectionVector.init(gpa, 4);
    defer sel.deinit();
    sel.set(1, false);
    sel.set(3, false);
    const got_cross = try collectAllPairs(gpa, &ledger, &ht_cross, &.{}, 4, &sel, 2);
    defer got_cross.deinit(gpa);
    try std.testing.expectEqualSlices(u32, &.{ 0, 0, 0, 2, 2, 2 }, got_cross.probe);
    try std.testing.expectEqualSlices(u32, &.{ 0, 1, 2, 0, 1, 2 }, got_cross.build);

    var sel_drop0 = try SelectionVector.init(gpa, 3);
    defer sel_drop0.deinit();
    sel_drop0.set(0, false);
    const eq_sel = try collectAllPairs(
        gpa,
        &ledger,
        &ht_skew,
        &.{.{ .i32 = .{ .values = &p_skew } }},
        p_skew.len,
        &sel_drop0,
        64,
    );
    defer eq_sel.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 9_500), eq_sel.probe.len);
    try std.testing.expectEqual(@as(u32, 2), eq_sel.probe[0]);

    const dict_b = [_]i32{ 100, 200 };
    const codes_b = [_]u32{ 1, 0, 1 };
    var ht_dict = try Table.build(
        gpa,
        &ledger,
        &.{.{ .domain = .i32 }},
        &.{.{ .i32 = .{ .values = &.{}, .dict = &dict_b, .codes = &codes_b } }},
        3,
        1,
    );
    defer ht_dict.deinit();
    const dict_p = [_]i32{ 200, 300, 100 };
    const codes_p = [_]u32{ 2, 1, 0 };
    const got_dict = try collectAllPairs(
        gpa,
        &ledger,
        &ht_dict,
        &.{.{ .i32 = .{ .values = &.{}, .dict = &dict_p, .codes = &codes_p } }},
        3,
        null,
        8,
    );
    defer got_dict.deinit(gpa);
    try std.testing.expectEqualSlices(u32, &.{ 0, 2, 2 }, got_dict.probe);
    try std.testing.expectEqualSlices(u32, &.{ 1, 0, 2 }, got_dict.build);
}

test "hash_join parallel build claims chunks across partial thread starts and enforces SharedBudget" {
    const gpa = std.testing.allocator;
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };

    const n_build = 70_000;
    const b_keys = try gpa.alloc(i32, n_build);
    defer gpa.free(b_keys);
    for (b_keys, 0..) |*v, i| v.* = @intCast((i * 17) % 10_000);

    var ht_serial = try Table.build(
        gpa,
        &ledger,
        &.{.{ .domain = .i32 }},
        &.{.{ .i32 = .{ .values = b_keys } }},
        n_build,
        1,
    );
    defer ht_serial.deinit();
    var ht_par = try Table.build(
        gpa,
        &ledger,
        &.{.{ .domain = .i32 }},
        &.{.{ .i32 = .{ .values = b_keys } }},
        n_build,
        8,
    );
    defer ht_par.deinit();

    // Fault 1 regression guard: when some worker threads fail to start, remaining threads/caller must claim all chunks.
    spawn.injectFailureAfter(1);
    defer spawn.resetFailure();
    var ht_partial = try Table.build(
        gpa,
        &ledger,
        &.{.{ .domain = .i32 }},
        &.{.{ .i32 = .{ .values = b_keys } }},
        n_build,
        8,
    );
    defer ht_partial.deinit();
    try std.testing.expect(spawn.failuresInjected() > 0);
    spawn.resetFailure();

    const p_keys = [_]i32{ 0, 17, 34, 9999, 12345 };
    const s_res = try collectAllPairs(gpa, &ledger, &ht_serial, &.{.{ .i32 = .{ .values = &p_keys } }}, 5, null, 64);
    defer s_res.deinit(gpa);
    const p_res = try collectAllPairs(gpa, &ledger, &ht_par, &.{.{ .i32 = .{ .values = &p_keys } }}, 5, null, 64);
    defer p_res.deinit(gpa);
    const part_res = try collectAllPairs(
        gpa,
        &ledger,
        &ht_partial,
        &.{.{ .i32 = .{ .values = &p_keys } }},
        5,
        null,
        64,
    );
    defer part_res.deinit(gpa);
    try std.testing.expectEqualSlices(u32, s_res.probe, p_res.probe);
    try std.testing.expectEqualSlices(u32, s_res.build, p_res.build);
    try std.testing.expectEqualSlices(u32, s_res.probe, part_res.probe);
    try std.testing.expectEqualSlices(u32, s_res.build, part_res.build);

    var tight_int: core_memory.SharedBudget = .{ .limit = 64 << 10 };
    try std.testing.expectError(
        error.JoinBuildExceedsBudget,
        Table.build(gpa, &tight_int, &.{.{ .domain = .i32 }}, &.{.{ .i32 = .{ .values = b_keys } }}, n_build, 4),
    );
    try std.testing.expectEqual(@as(usize, 0), tight_int.used.load(.monotonic));

    const big_str = try gpa.alloc(u8, 32 << 10);
    defer gpa.free(big_str);
    @memset(big_str, 's');
    const strs = [_][]const u8{ big_str, big_str };
    var tight_str: core_memory.SharedBudget = .{ .limit = 32 << 10 };
    try std.testing.expectError(
        error.JoinBuildExceedsBudget,
        Table.build(gpa, &tight_str, &.{.{ .domain = .string }}, &.{.{ .string = .{ .values = &strs } }}, 2, 1),
    );
    try std.testing.expectEqual(@as(usize, 0), tight_str.used.load(.monotonic));
}

test "hash_join 32 and 64 worker threads plus small budget sweep 0..512" {
    const gpa = std.testing.allocator;
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };

    const n_build = 70_000;
    const b_keys = try gpa.alloc(i32, n_build);
    defer gpa.free(b_keys);
    for (b_keys, 0..) |*k, i| k.* = @intCast((i * 19) % 10_000);

    var ht_1 = try Table.build(
        gpa,
        &ledger,
        &.{.{ .domain = .i32 }},
        &.{.{ .i32 = .{ .values = b_keys } }},
        n_build,
        1,
    );
    defer ht_1.deinit();
    var ht_32 = try Table.build(
        gpa,
        &ledger,
        &.{.{ .domain = .i32 }},
        &.{.{ .i32 = .{ .values = b_keys } }},
        n_build,
        32,
    );
    defer ht_32.deinit();
    var ht_64 = try Table.build(
        gpa,
        &ledger,
        &.{.{ .domain = .i32 }},
        &.{.{ .i32 = .{ .values = b_keys } }},
        n_build,
        64,
    );
    defer ht_64.deinit();

    const p_keys = [_]i32{ 0, 19, 38, 190, 9999, 12345 };
    const r1 = try collectAllPairs(gpa, &ledger, &ht_1, &.{.{ .i32 = .{ .values = &p_keys } }}, 6, null, 64);
    defer r1.deinit(gpa);
    const r32 = try collectAllPairs(gpa, &ledger, &ht_32, &.{.{ .i32 = .{ .values = &p_keys } }}, 6, null, 64);
    defer r32.deinit(gpa);
    const r64 = try collectAllPairs(gpa, &ledger, &ht_64, &.{.{ .i32 = .{ .values = &p_keys } }}, 6, null, 64);
    defer r64.deinit(gpa);
    try std.testing.expectEqualSlices(u32, r1.probe, r32.probe);
    try std.testing.expectEqualSlices(u32, r1.build, r32.build);
    try std.testing.expectEqualSlices(u32, r1.probe, r64.probe);
    try std.testing.expectEqualSlices(u32, r1.build, r64.build);

    const k_small = [_]i32{ 1, 2, 3, 4 };
    const s_small = [_][]const u8{ "a", "b", "c", "d" };
    for (0..513) |lim| {
        var b1: core_memory.SharedBudget = .{ .limit = lim };
        if (Table.build(gpa, &b1, &.{.{ .domain = .i32 }}, &.{.{ .i32 = .{ .values = &k_small } }}, 4, 1)) |t_val| {
            var tmp = t_val;
            tmp.deinit();
        } else |err| {
            try std.testing.expectEqual(error.JoinBuildExceedsBudget, err);
        }
        try std.testing.expectEqual(@as(usize, 0), b1.used.load(.monotonic));

        var b2: core_memory.SharedBudget = .{ .limit = lim };
        if (Table.build(
            gpa,
            &b2,
            &.{ .{ .domain = .i32 }, .{ .domain = .string } },
            &.{ .{ .i32 = .{ .values = &k_small } }, .{ .string = .{ .values = &s_small } } },
            4,
            1,
        )) |t_val| {
            var tmp = t_val;
            tmp.deinit();
        } else |err| {
            try std.testing.expectEqual(error.JoinBuildExceedsBudget, err);
        }
        try std.testing.expectEqual(@as(usize, 0), b2.used.load(.monotonic));
    }
}

test "hash_join parallel build refused its extra memory builds serially" {
    const gpa = std.testing.allocator;
    const rows = 70_000;
    const keys = try gpa.alloc(i32, rows);
    defer gpa.free(keys);
    for (keys, 0..) |*k, i| k.* = @intCast((i * 17) % 10_000);
    const cols = [_]Batch.Column{.{ .i32 = .{ .values = keys } }};

    var roomy: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var want = try Table.build(gpa, &roomy, &.{.{ .domain = .i32 }}, &cols, rows, 1);
    defer want.deinit();
    // Room for the table and nothing more.
    var tight: core_memory.SharedBudget = .{ .limit = roomy.used.load(.monotonic) };
    var got = try Table.build(gpa, &tight, &.{.{ .domain = .i32 }}, &cols, rows, 16);
    defer got.deinit();
    try std.testing.expectEqualSlices(u32, want.buckets, got.buckets);
    try std.testing.expectEqualSlices(u32, want.next, got.next);
    try std.testing.expect(!got.charged.refused.load(.monotonic));
}
