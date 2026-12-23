//! Immutable join build store and key/lane helpers for the execution spine.
//!
//! Imports only `std` and `../contract.zig`. A sealed `JoinIndex` is strictly
//! read-only across concurrent probes and retries; per-probe match tracking
//! lives separately in `MatchMarks` on the `Probe` step's store so future
//! RIGHT/FULL joins can read unmatched build rows without mutating this table.
const std = @import("std");
const C = @import("../contract.zig");

pub const Value = union(C.Type) {
    boolean: bool,
    int: i64,
    double: f64,
    text: C.Text,
};

pub fn wordCount(n: usize) usize {
    return (n + 63) / 64;
}

/// Empty `valid` / `keep` slice means every lane in the tile is present/kept.
pub inline fn isValid(bits: []const u64, row: usize) bool {
    if (bits.len == 0) return true;
    return (bits[row >> 6] & (@as(u64, 1) << @truncate(row))) != 0;
}

pub inline fn setBit(bits: []u64, row: usize) void {
    bits[row >> 6] |= @as(u64, 1) << @truncate(row);
}

pub inline fn clearBit(bits: []u64, row: usize) void {
    bits[row >> 6] &= ~(@as(u64, 1) << @truncate(row));
}

pub fn columnType(col: C.Column) C.Type {
    return switch (col.data) {
        .boolean => .boolean,
        .int => .int,
        .double => .double,
        .text => .text,
        .dictionary => |d| switch (d.values) {
            .boolean => .boolean,
            .int => .int,
            .double => .double,
            .text => .text,
        },
    };
}

/// Checks validity before reading any lane (`contract.zig:122`).
pub fn readColumn(col: C.Column, row: usize) ?Value {
    if (!isValid(col.valid, row)) return null;
    return switch (col.data) {
        .boolean => |s| .{ .boolean = s[row] },
        .int => |s| .{ .int = s[row] },
        .double => |s| .{ .double = s[row] },
        .text => |s| .{ .text = s[row] },
        .dictionary => |d| switch (d.values) {
            .boolean => |s| .{ .boolean = s[d.codes[row]] },
            .int => |s| .{ .int = s[d.codes[row]] },
            .double => |s| .{ .double = s[d.codes[row]] },
            .text => |s| .{ .text = s[d.codes[row]] },
        },
    };
}

pub fn readBool(col: C.Column, row: usize) error{ExpectedBooleanColumn}!bool {
    if (columnType(col) != .boolean) return error.ExpectedBooleanColumn;
    const v = readColumn(col, row) orelse return false;
    return v.boolean;
}

/// Canonical bit pattern matching DuckDB equi-join semantics:
/// `NaN == NaN` and `-0.0 == +0.0`.
pub inline fn canonDouble(v: f64) u64 {
    if (std.math.isNan(v)) return 0x7ff8_0000_0000_0000;
    if (v == 0.0) return 0;
    return @bitCast(v);
}

pub fn valuesEqual(a: Value, b: Value) bool {
    if (@as(C.Type, a) != @as(C.Type, b)) return false;
    return switch (a) {
        .boolean => |av| av == b.boolean,
        .int => |av| av == b.int,
        .double => |av| canonDouble(av) == canonDouble(b.double),
        .text => |av| std.mem.eql(u8, av, b.text),
    };
}

/// Returns `null` if any key column is NULL at `row` (`NULL != NULL`).
pub fn hashCols(cols: []const C.Column, row: usize) ?u64 {
    var h = std.hash.Wyhash.init(0x9e37_79b9_7f4a_7c15);
    for (cols) |col| {
        const v = readColumn(col, row) orelse return null;
        const tag: u8 = @intFromEnum(@as(C.Type, v));
        h.update(&.{tag});
        switch (v) {
            .boolean => |b| h.update(&.{@intFromBool(b)}),
            .int => |x| h.update(std.mem.asBytes(&x)),
            .double => |x| {
                const bits = canonDouble(x);
                h.update(std.mem.asBytes(&bits));
            },
            .text => |s| {
                const len: u64 = s.len;
                h.update(std.mem.asBytes(&len));
                h.update(s);
            },
        }
    }
    return h.final();
}

pub fn colsEqual(a_cols: []const C.Column, a_row: usize, b_cols: []const C.Column, b_row: usize) bool {
    if (a_cols.len != b_cols.len) return false;
    for (a_cols, b_cols) |ac, bc| {
        const av = readColumn(ac, a_row) orelse return false;
        const bv = readColumn(bc, b_row) orelse return false;
        if (!valuesEqual(av, bv)) return false;
    }
    return true;
}

/// Single materialized column owned by `JoinIndex`. Dictionary inputs are
/// unpacked into their plain type with text bytes copied into `text_blob`.
pub const OwnedColumn = struct {
    ty: C.Type,
    valid: []u64 = &.{},
    has_null: bool = false,
    bool_data: []bool = &.{},
    int_data: []i64 = &.{},
    double_data: []f64 = &.{},
    text_data: []C.Text = &.{},

    pub fn init(alloc: std.mem.Allocator, ty: C.Type, n: usize) !OwnedColumn {
        if (n == 0) return .{ .ty = ty };
        var col: OwnedColumn = .{ .ty = ty };
        errdefer col.deinit(alloc);
        switch (ty) {
            .boolean => col.bool_data = try alloc.alloc(bool, n),
            .int => col.int_data = try alloc.alloc(i64, n),
            .double => col.double_data = try alloc.alloc(f64, n),
            .text => col.text_data = try alloc.alloc(C.Text, n),
        }
        return col;
    }

    pub fn ensureValid(self: *OwnedColumn, alloc: std.mem.Allocator, n: usize) ![]u64 {
        if (self.valid.len == 0) {
            self.valid = try alloc.alloc(u64, wordCount(n));
            @memset(self.valid, std.math.maxInt(u64));
        }
        return self.valid;
    }

    pub fn setRow(self: *OwnedColumn, alloc: std.mem.Allocator, n: usize, row: usize, val: ?Value, blob: ?[]u8, blob_pos: *usize) !void {
        const v = val orelse {
            self.has_null = true;
            const bits = try self.ensureValid(alloc, n);
            clearBit(bits, row);
            switch (self.ty) {
                .boolean => self.bool_data[row] = false,
                .int => self.int_data[row] = 0,
                .double => self.double_data[row] = 0,
                .text => self.text_data[row] = "",
            }
            return;
        };
        switch (v) {
            .boolean => |b| self.bool_data[row] = b,
            .int => |x| self.int_data[row] = x,
            .double => |x| self.double_data[row] = x,
            .text => |s| {
                if (s.len == 0) {
                    self.text_data[row] = "";
                } else {
                    const out = blob.?[blob_pos.*..][0..s.len];
                    @memcpy(out, s);
                    blob_pos.* += s.len;
                    self.text_data[row] = out;
                }
            },
        }
    }

    pub fn asColumn(self: *const OwnedColumn) C.Column {
        const valid: []const u64 = if (self.has_null) self.valid else &.{};
        return switch (self.ty) {
            .boolean => .{ .valid = valid, .data = .{ .boolean = self.bool_data } },
            .int => .{ .valid = valid, .data = .{ .int = self.int_data } },
            .double => .{ .valid = valid, .data = .{ .double = self.double_data } },
            .text => .{ .valid = valid, .data = .{ .text = self.text_data } },
        };
    }

    pub fn deinit(self: *OwnedColumn, alloc: std.mem.Allocator) void {
        if (self.valid.len > 0) alloc.free(self.valid);
        switch (self.ty) {
            .boolean => if (self.bool_data.len > 0) alloc.free(self.bool_data),
            .int => if (self.int_data.len > 0) alloc.free(self.int_data),
            .double => if (self.double_data.len > 0) alloc.free(self.double_data),
            .text => if (self.text_data.len > 0) alloc.free(self.text_data),
        }
        self.* = .{ .ty = self.ty };
    }
};

/// Materialized rows from a single build worker offer.
pub const RowChunk = struct {
    segment: u64,
    row_offsets: []u64,
    payload_cols: []OwnedColumn,
    key_cols: []OwnedColumn,
    text_blob: []u8,
    row_count: usize,

    pub fn deinit(self: *RowChunk, alloc: std.mem.Allocator) void {
        for (self.payload_cols) |*c| c.deinit(alloc);
        if (self.payload_cols.len > 0) alloc.free(self.payload_cols);
        for (self.key_cols) |*c| c.deinit(alloc);
        if (self.key_cols.len > 0) alloc.free(self.key_cols);
        if (self.row_offsets.len > 0) alloc.free(self.row_offsets);
        if (self.text_blob.len > 0) alloc.free(self.text_blob);
        self.* = undefined;
    }
};

pub const OrderedRow = struct {
    pos: C.Position,
    worker_idx: usize,
    chunk_seq: usize,
    chunk_idx: usize,
    local_row: usize,

    pub fn before(_: void, a: OrderedRow, b: OrderedRow) bool {
        if (a.pos.segment != b.pos.segment) return a.pos.segment < b.pos.segment;
        if (a.pos.row != b.pos.row) return a.pos.row < b.pos.row;
        if (a.worker_idx != b.worker_idx) return a.worker_idx < b.worker_idx;
        if (a.chunk_seq != b.chunk_seq) return a.chunk_seq < b.chunk_seq;
        return a.local_row < b.local_row;
    }
};

pub const Bucket = struct {
    hash: u64 = 0,
    first_pos: u32 = 0,
    count: u32 = 0,
};

pub const BuildOutcome = union(enum) {
    ok: *JoinIndex,
    duplicate_build_key,
};

/// Immutable, lock-free join build index exposed via `C.JoinTable.index`.
/// Retains both payload columns (for `JoinTable.rows` and probe output) and
/// evaluated build key columns (because `BuildPlan.keys` are expression IDs).
pub const JoinIndex = struct {
    allocator: std.mem.Allocator,
    schema: []C.Field,
    key_types: []C.Type,
    key_count: usize,
    row_count: usize,
    non_null_key_rows: usize,
    has_null_key: bool,
    unique: bool,
    min_int: ?i64,
    max_int: ?i64,
    payload_cols: []OwnedColumn,
    payload_tile_cols: []C.Column,
    key_cols: []OwnedColumn,
    key_tile_cols: []C.Column,
    text_blob: []u8,
    tile_storage: [1]C.Tile,
    buckets: []Bucket,
    order: []u32,
    membership: ?C.Membership,
    membership_sorted: []i64,
    membership_dense_bits: []u64,
    unique_text_keys: []C.Text,

    pub fn buildFromChunks(
        alloc: std.mem.Allocator,
        schema: C.Schema,
        key_types: []const C.Type,
        key_count: usize,
        require_unique: bool,
        chunks: []const *RowChunk,
        ordered: []const OrderedRow,
    ) !BuildOutcome {
        const row_count = ordered.len;
        if (row_count > std.math.maxInt(u32)) return error.TooManyBuildRows;

        var idx = try alloc.create(JoinIndex);
        errdefer alloc.destroy(idx);
        idx.* = .{
            .allocator = alloc,
            .schema = &.{},
            .key_types = &.{},
            .key_count = key_count,
            .row_count = row_count,
            .non_null_key_rows = 0,
            .has_null_key = false,
            .unique = require_unique,
            .min_int = null,
            .max_int = null,
            .payload_cols = &.{},
            .payload_tile_cols = &.{},
            .key_cols = &.{},
            .key_tile_cols = &.{},
            .text_blob = &.{},
            .tile_storage = .{.{ .columns = &.{}, .len = row_count }},
            .buckets = &.{},
            .order = &.{},
            .membership = null,
            .membership_sorted = &.{},
            .membership_dense_bits = &.{},
            .unique_text_keys = &.{},
        };
        errdefer idx.deinitFields();

        if (schema.len > 0) {
            idx.schema = try alloc.alloc(C.Field, schema.len);
            var duped: usize = 0;
            errdefer for (idx.schema[0..duped]) |f| alloc.free(f.name);
            for (schema, idx.schema) |src, *dst| {
                dst.* = .{
                    .name = try alloc.dupe(u8, src.name),
                    .ty = src.ty,
                    .nullable = src.nullable,
                };
                duped += 1;
            }
        }
        if (key_types.len > 0) {
            idx.key_types = try alloc.dupe(C.Type, key_types);
        }

        // Compute total text bytes across ordered rows for one contiguous blob.
        var total_text: usize = 0;
        for (ordered) |ref| {
            const ch = chunks[ref.chunk_idx];
            for (ch.payload_cols) |*pc| if (pc.ty == .text and isValid(pc.valid, ref.local_row)) {
                total_text += pc.text_data[ref.local_row].len;
            };
            for (ch.key_cols) |*kc| if (kc.ty == .text and isValid(kc.valid, ref.local_row)) {
                total_text += kc.text_data[ref.local_row].len;
            };
        }
        if (total_text > 0) idx.text_blob = try alloc.alloc(u8, total_text);
        var blob_pos: usize = 0;

        // Materialize payload columns in deterministic build input order.
        if (schema.len > 0) {
            idx.payload_cols = try alloc.alloc(OwnedColumn, schema.len);
            var init_p: usize = 0;
            errdefer for (idx.payload_cols[0..init_p]) |*c| c.deinit(alloc);
            for (schema, 0..) |f, ci| {
                idx.payload_cols[ci] = try OwnedColumn.init(alloc, f.ty, row_count);
                init_p += 1;
            }
            for (ordered, 0..) |ref, dst_row| {
                const ch = chunks[ref.chunk_idx];
                for (ch.payload_cols, 0..) |*src_col, ci| {
                    const val = readColumn(src_col.asColumn(), ref.local_row);
                    try idx.payload_cols[ci].setRow(alloc, row_count, dst_row, val, idx.text_blob, &blob_pos);
                }
            }
            idx.payload_tile_cols = try alloc.alloc(C.Column, schema.len);
            for (idx.payload_cols, idx.payload_tile_cols) |*src, *dst| dst.* = src.asColumn();
        }
        idx.tile_storage[0] = .{ .columns = idx.payload_tile_cols, .len = row_count };

        // Materialize evaluated key columns in deterministic build input order.
        if (key_types.len > 0 and row_count > 0) {
            idx.key_cols = try alloc.alloc(OwnedColumn, key_types.len);
            var init_k: usize = 0;
            errdefer for (idx.key_cols[0..init_k]) |*c| c.deinit(alloc);
            for (key_types, 0..) |kt, ki| {
                idx.key_cols[ki] = try OwnedColumn.init(alloc, kt, row_count);
                init_k += 1;
            }
            for (ordered, 0..) |ref, dst_row| {
                const ch = chunks[ref.chunk_idx];
                for (ch.key_cols, 0..) |*src_col, ki| {
                    const val = readColumn(src_col.asColumn(), ref.local_row);
                    try idx.key_cols[ki].setRow(alloc, row_count, dst_row, val, idx.text_blob, &blob_pos);
                }
            }
            idx.key_tile_cols = try alloc.alloc(C.Column, key_types.len);
            for (idx.key_cols, idx.key_tile_cols) |*src, *dst| dst.* = src.asColumn();
        }

        if (row_count == 0) return .{ .ok = idx };

        // Group non-NULL keys preserving ascending build input order.
        const Group = struct {
            hash: u64 = 0,
            rep: u32 = 0,
            tail: u32 = 0,
            count: u32 = 0,
            used: bool = false,
        };
        const grp_cap = std.math.ceilPowerOfTwo(usize, @max(8, row_count * 2)) catch return error.OutOfMemory;
        const groups = try alloc.alloc(Group, grp_cap);
        defer alloc.free(groups);
        @memset(groups, .{});

        const next = try alloc.alloc(u32, row_count);
        defer alloc.free(next);
        const NONE: u32 = std.math.maxInt(u32);
        @memset(next, NONE);

        var num_groups: usize = 0;
        const mask = grp_cap - 1;
        for (0..row_count) |r| {
            const h = hashCols(idx.key_tile_cols, r) orelse {
                idx.has_null_key = true;
                continue;
            };
            idx.non_null_key_rows += 1;
            var slot: usize = @intCast(h & mask);
            while (true) {
                const g = &groups[slot];
                if (!g.used) {
                    g.* = .{
                        .hash = h,
                        .rep = @intCast(r),
                        .tail = @intCast(r),
                        .count = 1,
                        .used = true,
                    };
                    num_groups += 1;
                    break;
                }
                if (g.hash == h and colsEqual(idx.key_tile_cols, r, idx.key_tile_cols, g.rep)) {
                    if (require_unique) {
                        idx.deinit();
                        return .duplicate_build_key;
                    }
                    next[g.tail] = @intCast(r);
                    g.tail = @intCast(r);
                    g.count += 1;
                    break;
                }
                slot = (slot + 1) & mask;
            }
        }

        // Flatten CSR order slice and compact open-addressed bucket table.
        if (idx.non_null_key_rows > 0) {
            idx.order = try alloc.alloc(u32, idx.non_null_key_rows);
            const bcap = std.math.ceilPowerOfTwo(usize, @max(8, num_groups * 2)) catch return error.OutOfMemory;
            idx.buckets = try alloc.alloc(Bucket, bcap);
            @memset(idx.buckets, .{});
            const bmask = bcap - 1;
            var cursor: u32 = 0;
            for (groups) |g| {
                if (!g.used) continue;
                const first_pos = cursor;
                var cur: u32 = g.rep;
                while (cur != NONE) : (cur = next[cur]) {
                    idx.order[cursor] = cur;
                    cursor += 1;
                }
                var slot: usize = @intCast(g.hash & bmask);
                while (idx.buckets[slot].count != 0) slot = (slot + 1) & bmask;
                idx.buckets[slot] = .{ .hash = g.hash, .first_pos = first_pos, .count = g.count };
            }
        }

        // Frozen membership summary for single-column int/text key builds.
        if (key_types.len == 1 and key_types[0] == .int) {
            if (num_groups == 0) {
                idx.membership = .{ .sorted = &.{} };
            } else {
                const sorted = try alloc.alloc(i64, num_groups);
                errdefer alloc.free(sorted);
                var si: usize = 0;
                for (groups) |g| {
                    if (!g.used) continue;
                    sorted[si] = idx.key_cols[0].int_data[g.rep];
                    si += 1;
                }
                std.mem.sort(i64, sorted, {}, std.sort.asc(i64));
                const lo = sorted[0];
                const hi = sorted[sorted.len - 1];
                idx.min_int = lo;
                idx.max_int = hi;
                const span: u64 = @bitCast(hi -% lo);
                if (span < std.math.maxInt(u64) and span + 1 == sorted.len) {
                    idx.membership = .{ .range = .{ .lo = lo, .hi = hi } };
                    alloc.free(sorted);
                } else if (span < 65536 and (span / 64 + 1) <= sorted.len) {
                    const n_words: usize = @intCast(span / 64 + 1);
                    idx.membership_dense_bits = try alloc.alloc(u64, n_words);
                    @memset(idx.membership_dense_bits, 0);
                    for (sorted) |k| {
                        const off: usize = @intCast(@as(u64, @bitCast(k -% lo)));
                        setBit(idx.membership_dense_bits, off);
                    }
                    idx.membership = .{ .dense = .{ .base = lo, .bits = idx.membership_dense_bits } };
                    alloc.free(sorted);
                } else {
                    idx.membership_sorted = sorted;
                    idx.membership = .{ .sorted = idx.membership_sorted };
                }
            }
        } else if (key_types.len == 1 and key_types[0] == .text and num_groups > 0) {
            idx.unique_text_keys = try alloc.alloc(C.Text, num_groups);
            var ti: usize = 0;
            for (groups) |g| {
                if (!g.used) continue;
                idx.unique_text_keys[ti] = idx.key_cols[0].text_data[g.rep];
                ti += 1;
            }
        }

        return .{ .ok = idx };
    }

    pub fn isSingleIntKey(self: *const JoinIndex) bool {
        return self.key_count == 1 and self.key_types.len == 1 and self.key_types[0] == .int;
    }

    pub fn isSingleTextKey(self: *const JoinIndex) bool {
        return self.key_count == 1 and self.key_types.len == 1 and self.key_types[0] == .text;
    }

    /// Lock-free lookup returning matching build row indices in build input order.
    pub fn findMatches(self: *const JoinIndex, probe_key_cols: []const C.Column, probe_row: usize) []const u32 {
        if (self.buckets.len == 0) return &.{};
        const h = hashCols(probe_key_cols, probe_row) orelse return &.{};
        const mask = self.buckets.len - 1;
        var slot: usize = @intCast(h & mask);
        while (true) {
            const b = self.buckets[slot];
            if (b.count == 0) return &.{};
            if (b.hash == h and colsEqual(probe_key_cols, probe_row, self.key_tile_cols, self.order[b.first_pos])) {
                return self.order[b.first_pos..][0..b.count];
            }
            slot = (slot + 1) & mask;
        }
    }

    /// True if build row `b_row` could equal `probe_row` under SQL tuple `NOT IN`
    /// (every key column is NULL on either side or compares equal).
    pub fn tupleMayEqual(self: *const JoinIndex, probe_key_cols: []const C.Column, probe_row: usize, b_row: usize) bool {
        for (probe_key_cols, self.key_tile_cols) |pc, bc| {
            const pv = readColumn(pc, probe_row) orelse continue;
            const bv = readColumn(bc, b_row) orelse continue;
            if (!valuesEqual(pv, bv)) return false;
        }
        return true;
    }

    pub fn table(self: *const JoinIndex) C.JoinTable {
        return .{
            .rows = .{ .tiles = if (self.row_count > 0) self.tile_storage[0..1] else &.{} },
            .index = self,
            .build_empty = self.row_count == 0,
            .build_has_null = self.has_null_key,
            .membership = self.membership,
        };
    }

    pub fn fromTable(t: C.JoinTable) *const JoinIndex {
        return @ptrCast(@alignCast(t.index));
    }

    fn deinitFields(self: *JoinIndex) void {
        const alloc = self.allocator;
        for (self.schema) |f| alloc.free(f.name);
        if (self.schema.len > 0) alloc.free(self.schema);
        if (self.key_types.len > 0) alloc.free(self.key_types);
        for (self.payload_cols) |*c| c.deinit(alloc);
        if (self.payload_cols.len > 0) alloc.free(self.payload_cols);
        if (self.payload_tile_cols.len > 0) alloc.free(self.payload_tile_cols);
        for (self.key_cols) |*c| c.deinit(alloc);
        if (self.key_cols.len > 0) alloc.free(self.key_cols);
        if (self.key_tile_cols.len > 0) alloc.free(self.key_tile_cols);
        if (self.text_blob.len > 0) alloc.free(self.text_blob);
        if (self.buckets.len > 0) alloc.free(self.buckets);
        if (self.order.len > 0) alloc.free(self.order);
        if (self.membership_sorted.len > 0) alloc.free(self.membership_sorted);
        if (self.membership_dense_bits.len > 0) alloc.free(self.membership_dense_bits);
        if (self.unique_text_keys.len > 0) alloc.free(self.unique_text_keys);
    }

    pub fn deinit(self: *JoinIndex) void {
        const alloc = self.allocator;
        self.deinitFields();
        alloc.destroy(self);
    }
};

/// Atomic match bitmap owned by `ProbeStore` (never stored in `JoinIndex`),
/// keeping a sealed `JoinTable` strictly read-only across concurrent probes.
pub const MatchMarks = struct {
    words: []std.atomic.Value(u64),
    row_count: usize,

    pub fn init(alloc: std.mem.Allocator, row_count: usize) !MatchMarks {
        const nw = wordCount(row_count);
        const words: []std.atomic.Value(u64) = if (nw > 0) try alloc.alloc(std.atomic.Value(u64), nw) else &.{};
        for (words) |*w| w.* = .init(0);
        return .{ .words = words, .row_count = row_count };
    }

    pub fn deinit(self: *MatchMarks, alloc: std.mem.Allocator) void {
        if (self.words.len > 0) alloc.free(self.words);
        self.* = .{ .words = &.{}, .row_count = 0 };
    }

    pub fn mark(self: *MatchMarks, row: usize) void {
        const bit = @as(u64, 1) << @truncate(row);
        const w = &self.words[row >> 6];
        if ((w.load(.monotonic) & bit) != 0) return;
        _ = w.fetchOr(bit, .release);
    }

    pub fn isMarked(self: *const MatchMarks, row: usize) bool {
        const bit = @as(u64, 1) << @truncate(row);
        return (self.words[row >> 6].load(.acquire) & bit) != 0;
    }

    pub fn unmatchedCount(self: *const MatchMarks) usize {
        var unmatched: usize = 0;
        for (0..self.row_count) |r| {
            if (!self.isMarked(r)) unmatched += 1;
        }
        return unmatched;
    }

    pub fn collectUnmatched(self: *const MatchMarks, out: []u32) usize {
        var n: usize = 0;
        for (0..self.row_count) |r| {
            if (!self.isMarked(r)) {
                out[n] = @intCast(r);
                n += 1;
            }
        }
        return n;
    }
};
