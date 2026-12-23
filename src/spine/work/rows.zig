//! Shared key meaning, kept-row storage, and tile gather for spine steps.
//!
//! Imports only `std`, `../contract.zig`, and `../../core/bytes.zig` — never sees
//! SQL, Parquet, CSV, or the driver. Grouping, join, sort, and window use this
//! file so NULL handling, dictionary decoding, `-0.0`/`NaN` rules, and text
//! equality/ordering live in one place.
const std = @import("std");
const C = @import("../contract.zig");
const bytes = @import("../../core/bytes.zig");
const Allocator = std.mem.Allocator;
const rows = @This();

// ---------------------------------------------------------------------------
// 1. Bitmaps and key meaning
// ---------------------------------------------------------------------------

pub const hash_seed: u64 = 0x9e37_79b9_7f4a_7c15;

pub const Value = union(C.Type) {
    boolean: bool,
    int: i64,
    double: f64,
    text: C.Text,
};

pub fn wordCount(n: usize) usize {
    return (n + 63) / 64;
}

/// Empty `valid` / `keep` slice means every lane is present/kept.
pub inline fn isValid(bits: []const u64, row: usize) bool {
    if (bits.len == 0) return true;
    return (bits[row >> 6] & (@as(u64, 1) << @truncate(row))) != 0;
}

pub inline fn isKept(keep: []const u64, row: usize) bool {
    return isValid(keep, row);
}

pub inline fn setBit(bits: []u64, row: usize) void {
    bits[row >> 6] |= @as(u64, 1) << @truncate(row);
}

pub inline fn clearBit(bits: []u64, row: usize) void {
    bits[row >> 6] &= ~(@as(u64, 1) << @truncate(row));
}

pub fn countKept(tile: C.Tile) usize {
    if (tile.keep.len == 0) return tile.len;
    var kept: usize = 0;
    for (0..tile.len) |r| {
        if (isKept(tile.keep, r)) kept += 1;
    }
    return kept;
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

/// Read lane `row` across plain and dictionary columns. Checks validity first
/// so an absent lane (or its dictionary code) is never read.
pub fn valueAt(col: C.Column, row: usize) ?Value {
    if (!isValid(col.valid, row)) return null;
    return switch (col.data) {
        .boolean => |s| .{ .boolean = s[row] },
        .int => |s| .{ .int = s[row] },
        .double => |s| .{ .double = s[row] },
        .text => |s| .{ .text = s[row] },
        .dictionary => |d| {
            const code = d.codes[row];
            return switch (d.values) {
                .boolean => |s| .{ .boolean = s[code] },
                .int => |s| .{ .int = s[code] },
                .double => |s| .{ .double = s[code] },
                .text => |s| .{ .text = s[code] },
            };
        },
    };
}

/// Read a boolean predicate lane; SQL NULL evaluates to `false`.
pub fn boolAt(col: C.Column, row: usize) error{ExpectedBooleanColumn}!bool {
    if (columnType(col) != .boolean) return error.ExpectedBooleanColumn;
    const v = valueAt(col, row) orelse return false;
    return v.boolean;
}

/// Canonical bit pattern matching DuckDB and zpq's existing float semantics
/// (`result_program.zig`, `rank.zig`, `engine/join.zig`): `NaN == NaN` and `-0.0 == +0.0`.
pub inline fn canonDoubleBits(v: f64) u64 {
    if (std.math.isNan(v)) return 0x7ff8_0000_0000_0000;
    if (v == 0.0) return 0;
    return @bitCast(v);
}

/// Total SQL/DuckDB ordering for doubles: `-0.0 == +0.0`, `NaN == NaN`, `NaN > +inf`.
pub fn orderDouble(a: f64, b: f64) std.math.Order {
    const an = std.math.isNan(a);
    const bn = std.math.isNan(b);
    if (an or bn) {
        if (an and bn) return .eq;
        return if (an) .gt else .lt;
    }
    if (a < b) return .lt;
    if (a > b) return .gt;
    return .eq;
}

pub fn equalValue(a: Value, b: Value) bool {
    if (@as(C.Type, a) != @as(C.Type, b)) return false;
    return switch (a) {
        .boolean => |av| av == b.boolean,
        .int => |av| av == b.int,
        .double => |av| canonDoubleBits(av) == canonDoubleBits(b.double),
        .text => |av| bytes.keyEql(av, b.text),
    };
}

pub fn orderValue(a: Value, b: Value) std.math.Order {
    std.debug.assert(@as(C.Type, a) == @as(C.Type, b));
    return switch (a) {
        .boolean => |av| std.math.order(@intFromBool(av), @intFromBool(b.boolean)),
        .int => |av| std.math.order(av, b.int),
        .double => |av| orderDouble(av, b.double),
        .text => |av| bytes.keyOrder(av, b.text),
    };
}

/// Equality where SQL `NULL == NULL` (GROUP BY, DISTINCT, PARTITION BY).
pub fn equalOpt(a: ?Value, b: ?Value) bool {
    if (a == null or b == null) return a == null and b == null;
    return equalValue(a.?, b.?);
}

pub fn orderOpt(a: ?Value, b: ?Value, desc: bool, nulls_first: bool) std.math.Order {
    if (a == null or b == null) {
        if (a == null and b == null) return .eq;
        const a_first = (a == null and nulls_first) or (a != null and !nulls_first);
        return if (a_first) .lt else .gt;
    }
    const raw = orderValue(a.?, b.?);
    return if (desc) raw.invert() else raw;
}

pub fn hashUpdate(h: *std.hash.Wyhash, val: ?Value) void {
    const v = val orelse {
        h.update(&.{0});
        return;
    };
    const tag: u8 = @as(u8, @intFromEnum(@as(C.Type, v))) + 1;
    h.update(&.{tag});
    switch (v) {
        .boolean => |b| h.update(&.{@intFromBool(b)}),
        .int => |x| h.update(std.mem.asBytes(&x)),
        .double => |x| {
            const bits = canonDoubleBits(x);
            h.update(std.mem.asBytes(&bits));
        },
        .text => |s| {
            const len: u64 = s.len;
            h.update(std.mem.asBytes(&len));
            h.update(s);
        },
    }
}

pub fn hashValue(val: Value) u64 {
    var h = std.hash.Wyhash.init(hash_seed);
    hashUpdate(&h, val);
    return h.final();
}

pub fn hashOpt(val: ?Value) u64 {
    var h = std.hash.Wyhash.init(hash_seed);
    hashUpdate(&h, val);
    return h.final();
}

/// Composite key hash where any NULL lane returns `null` (SQL equi-join: `NULL != NULL`).
pub fn hashKeyNonNull(cols: []const C.Column, row: usize) ?u64 {
    var h = std.hash.Wyhash.init(hash_seed);
    for (cols) |col| {
        const v = valueAt(col, row) orelse return null;
        hashUpdate(&h, v);
    }
    return h.final();
}

/// Composite key equality where `NULL != NULL` (SQL equi-join).
pub fn equalKeysNonNull(
    a_cols: []const C.Column,
    a_row: usize,
    b_cols: []const C.Column,
    b_row: usize,
) bool {
    if (a_cols.len != b_cols.len) return false;
    for (a_cols, b_cols) |ac, bc| {
        const av = valueAt(ac, a_row) orelse return false;
        const bv = valueAt(bc, b_row) orelse return false;
        if (!equalValue(av, bv)) return false;
    }
    return true;
}

/// Composite key hash where `NULL == NULL` (GROUP BY, DISTINCT, PARTITION BY).
pub fn hashKey(cols: []const C.Column, row: usize) u64 {
    var h = std.hash.Wyhash.init(hash_seed);
    for (cols) |col| hashUpdate(&h, valueAt(col, row));
    return h.final();
}

/// Composite key equality where `NULL == NULL` (GROUP BY, DISTINCT, PARTITION BY).
pub fn equalKeys(
    a_cols: []const C.Column,
    a_row: usize,
    b_cols: []const C.Column,
    b_row: usize,
) bool {
    if (a_cols.len != b_cols.len) return false;
    for (a_cols, b_cols) |ac, bc| {
        if (!equalOpt(valueAt(ac, a_row), valueAt(bc, b_row))) return false;
    }
    return true;
}

pub fn orderColumnAt(
    a_col: C.Column,
    a_row: usize,
    b_col: C.Column,
    b_row: usize,
    desc: bool,
    nulls_first: bool,
) std.math.Order {
    return orderOpt(valueAt(a_col, a_row), valueAt(b_col, b_row), desc, nulls_first);
}

pub fn equalColumnAt(a_col: C.Column, a_row: usize, b_col: C.Column, b_row: usize) bool {
    return equalOpt(valueAt(a_col, a_row), valueAt(b_col, b_row));
}

// ---------------------------------------------------------------------------
// 2. Kept rows
// ---------------------------------------------------------------------------

pub const ColumnBuf = union(C.Type) {
    boolean: std.ArrayList(bool),
    int: std.ArrayList(i64),
    double: std.ArrayList(f64),
    text: std.ArrayList(Span),

    pub const Span = struct { start: usize, len: usize };

    pub fn init(ty: C.Type) ColumnBuf {
        return switch (ty) {
            .boolean => .{ .boolean = .empty },
            .int => .{ .int = .empty },
            .double => .{ .double = .empty },
            .text => .{ .text = .empty },
        };
    }

    pub fn deinit(self: *ColumnBuf, alloc: Allocator) void {
        switch (self.*) {
            inline else => |*list| list.deinit(alloc),
        }
    }

    pub fn shrink(self: *ColumnBuf, n: usize) void {
        switch (self.*) {
            inline else => |*list| list.items.len = @min(list.items.len, n),
        }
    }
};

/// One owned column with lazy packed `u64` validity bits (no bitmap allocated
/// until the first NULL arrives).
pub const OwnedCol = struct {
    ty: C.Type,
    valid: std.ArrayList(u64) = .empty,
    has_null: bool = false,
    data: ColumnBuf,

    pub fn init(ty: C.Type) OwnedCol {
        return .{ .ty = ty, .data = .init(ty) };
    }

    pub fn deinit(self: *OwnedCol, alloc: Allocator) void {
        self.valid.deinit(alloc);
        self.data.deinit(alloc);
    }

    pub inline fn isValidAt(self: *const OwnedCol, row: usize) bool {
        if (!self.has_null) return true;
        return isValid(self.valid.items, row);
    }

    pub fn markNull(self: *OwnedCol, alloc: Allocator, row_idx: usize) !void {
        const needed = wordCount(row_idx + 1);
        try self.valid.ensureTotalCapacity(alloc, needed);
        if (!self.has_null) {
            const full_words = row_idx >> 6;
            const rem: u6 = @truncate(row_idx);
            for (0..full_words) |_| self.valid.appendAssumeCapacity(std.math.maxInt(u64));
            const last: u64 = if (rem == 0) 0 else (@as(u64, 1) << rem) - 1;
            self.valid.appendAssumeCapacity(last);
            self.has_null = true;
            return;
        }
        while (self.valid.items.len < needed) self.valid.appendAssumeCapacity(0);
        clearBit(self.valid.items, row_idx);
    }

    pub fn markPresent(self: *OwnedCol, alloc: Allocator, row_idx: usize) !void {
        if (!self.has_null) return;
        const needed = wordCount(row_idx + 1);
        try self.valid.ensureTotalCapacity(alloc, needed);
        while (self.valid.items.len < needed) self.valid.appendAssumeCapacity(0);
        setBit(self.valid.items, row_idx);
    }

    pub fn shrink(self: *OwnedCol, prev_len: usize) void {
        self.data.shrink(prev_len);
        if (!self.has_null) return;
        if (prev_len == 0) {
            self.valid.items.len = 0;
            self.has_null = false;
            return;
        }
        const nw = wordCount(prev_len);
        if (self.valid.items.len > nw) self.valid.items.len = nw;
        const rem: u6 = @truncate(prev_len);
        if (rem != 0 and self.valid.items.len == nw) {
            self.valid.items[nw - 1] &= (@as(u64, 1) << rem) - 1;
        }
    }
};

/// Owned columnar row buffer used by workers to keep filtered/incoming rows
/// together with each row's logical `Position`. Text lives in one byte buffer
/// indexed by `Span`, so growing never invalidates earlier slices.
pub const RowSet = struct {
    allocator: Allocator,
    cols: []OwnedCol,
    text_bytes: std.ArrayList(u8) = .empty,
    positions: std.ArrayList(C.Position) = .empty,
    len: usize = 0,

    pub fn initTypes(alloc: Allocator, types: []const C.Type) !RowSet {
        const cols = try alloc.alloc(OwnedCol, types.len);
        for (types, cols) |ty, *c| c.* = .init(ty);
        return .{ .allocator = alloc, .cols = cols };
    }

    pub fn initSchema(alloc: Allocator, schema: C.Schema) !RowSet {
        const cols = try alloc.alloc(OwnedCol, schema.len);
        for (schema, cols) |f, *c| c.* = .init(f.ty);
        return .{ .allocator = alloc, .cols = cols };
    }

    pub fn initColumns(alloc: Allocator, columns: []const C.Column) !RowSet {
        const cols = try alloc.alloc(OwnedCol, columns.len);
        for (columns, cols) |src, *c| c.* = .init(columnType(src));
        return .{ .allocator = alloc, .cols = cols };
    }

    pub fn deinit(self: *RowSet) void {
        for (self.cols) |*c| c.deinit(self.allocator);
        if (self.cols.len > 0) self.allocator.free(self.cols);
        self.text_bytes.deinit(self.allocator);
        self.positions.deinit(self.allocator);
        self.* = undefined;
    }

    pub fn rollback(self: *RowSet, prev_len: usize, prev_bytes: usize) void {
        self.len = prev_len;
        self.text_bytes.items.len = prev_bytes;
        self.positions.items.len = @min(self.positions.items.len, prev_len);
        for (self.cols) |*c| c.shrink(prev_len);
    }

    fn checkColumns(self: *const RowSet, columns: []const C.Column) error{SchemaMismatch}!void {
        if (columns.len != self.cols.len) return error.SchemaMismatch;
        for (self.cols, columns) |dst, src| {
            if (dst.ty != columnType(src)) return error.SchemaMismatch;
        }
    }

    fn pushText(self: *RowSet, list: *std.ArrayList(ColumnBuf.Span), s: C.Text) !void {
        const start_off = self.text_bytes.items.len;
        try self.text_bytes.appendSlice(self.allocator, s);
        try list.append(self.allocator, .{ .start = start_off, .len = s.len });
    }

    /// Append one row by lane index, rolling back completely on error.
    pub fn appendRow(self: *RowSet, columns: []const C.Column, row: usize, pos: C.Position) !void {
        try self.checkColumns(columns);
        const prev_len = self.len;
        const prev_bytes = self.text_bytes.items.len;
        errdefer self.rollback(prev_len, prev_bytes);

        try self.appendRowUnchecked(columns, row, pos);
    }

    fn appendRowUnchecked(self: *RowSet, columns: []const C.Column, row: usize, pos: C.Position) !void {
        const alloc = self.allocator;
        const dst_row = self.len;
        for (self.cols, columns) |*dst, src| {
            const val = rows.valueAt(src, row) orelse {
                try dst.markNull(alloc, dst_row);
                switch (dst.data) {
                    .boolean => |*l| try l.append(alloc, false),
                    .int => |*l| try l.append(alloc, 0),
                    .double => |*l| try l.append(alloc, 0),
                    .text => |*l| try l.append(alloc, .{ .start = 0, .len = 0 }),
                }
                continue;
            };
            try dst.markPresent(alloc, dst_row);
            switch (val) {
                .boolean => |b| try dst.data.boolean.append(alloc, b),
                .int => |x| try dst.data.int.append(alloc, x),
                .double => |x| try dst.data.double.append(alloc, x),
                .text => |s| try self.pushText(&dst.data.text, s),
            }
        }
        try self.positions.append(alloc, pos);
        self.len += 1;
    }

    /// Append all kept lanes of `columns`, stamping each row's logical `Position`.
    /// Validates the schema upfront and rolls back the entire call on error.
    pub fn appendKeptCols(
        self: *RowSet,
        columns: []const C.Column,
        keep: []const u64,
        len: usize,
        segment: u64,
        first: u64,
    ) !usize {
        try self.checkColumns(columns);
        const prev_len = self.len;
        const prev_bytes = self.text_bytes.items.len;
        errdefer self.rollback(prev_len, prev_bytes);

        var added: usize = 0;
        for (0..len) |r| {
            if (!isKept(keep, r)) continue;
            const pos: C.Position = .{
                .segment = segment,
                .row = try std.math.add(u64, first, r),
            };
            try self.appendRowUnchecked(columns, r, pos);
            added += 1;
        }
        return added;
    }

    pub fn appendKept(self: *RowSet, tile: C.Tile) !usize {
        return self.appendKeptCols(tile.columns, tile.keep, tile.len, tile.segment, tile.first);
    }

    /// Append every row of `other`, preserving `Position` and rolling back on error.
    pub fn appendSet(self: *RowSet, other: *const RowSet) !void {
        if (other.cols.len != self.cols.len) return error.SchemaMismatch;
        for (self.cols, other.cols) |dst, src| {
            if (dst.ty != src.ty) return error.SchemaMismatch;
        }
        if (other.len == 0) return;

        const prev_len = self.len;
        const prev_bytes = self.text_bytes.items.len;
        errdefer self.rollback(prev_len, prev_bytes);

        const alloc = self.allocator;
        const base = self.text_bytes.items.len;
        try self.text_bytes.appendSlice(alloc, other.text_bytes.items);
        try self.positions.appendSlice(alloc, other.positions.items);
        for (self.cols, other.cols) |*dst, src| {
            if (dst.has_null or src.has_null) {
                const needed = wordCount(prev_len + other.len);
                try dst.valid.ensureTotalCapacity(alloc, needed);
                if (!dst.has_null) {
                    const full_words = prev_len >> 6;
                    const rem: u6 = @truncate(prev_len);
                    for (0..full_words) |_| dst.valid.appendAssumeCapacity(std.math.maxInt(u64));
                    if (rem != 0) dst.valid.appendAssumeCapacity((@as(u64, 1) << rem) - 1);
                    dst.has_null = true;
                }
                while (dst.valid.items.len < needed) dst.valid.appendAssumeCapacity(0);
                for (0..other.len) |i| {
                    if (src.isValidAt(i)) {
                        setBit(dst.valid.items, prev_len + i);
                    } else {
                        clearBit(dst.valid.items, prev_len + i);
                    }
                }
            }
            switch (dst.data) {
                .boolean => |*l| try l.appendSlice(alloc, src.data.boolean.items),
                .int => |*l| try l.appendSlice(alloc, src.data.int.items),
                .double => |*l| try l.appendSlice(alloc, src.data.double.items),
                .text => |*l| {
                    try l.ensureUnusedCapacity(alloc, src.data.text.items.len);
                    for (src.data.text.items) |sp| {
                        l.appendAssumeCapacity(.{
                            .start = if (sp.len == 0) 0 else base + sp.start,
                            .len = sp.len,
                        });
                    }
                },
            }
        }
        self.len += other.len;
    }

    pub inline fn isValidAt(self: *const RowSet, col_idx: usize, row: usize) bool {
        return self.cols[col_idx].isValidAt(row);
    }

    pub inline fn textAt(self: *const RowSet, col_idx: usize, row: usize) C.Text {
        const sp = self.cols[col_idx].data.text.items[row];
        return self.text_bytes.items[sp.start .. sp.start + sp.len];
    }

    pub fn valueAt(self: *const RowSet, col_idx: usize, row: usize) ?Value {
        const col = &self.cols[col_idx];
        if (!col.isValidAt(row)) return null;
        return switch (col.data) {
            .boolean => |l| .{ .boolean = l.items[row] },
            .int => |l| .{ .int = l.items[row] },
            .double => |l| .{ .double = l.items[row] },
            .text => .{ .text = self.textAt(col_idx, row) },
        };
    }

    pub fn compareCol(
        self: *const RowSet,
        col_idx: usize,
        a: usize,
        b: usize,
        desc: bool,
        nulls_first: bool,
    ) std.math.Order {
        return orderOpt(self.valueAt(col_idx, a), self.valueAt(col_idx, b), desc, nulls_first);
    }

    pub fn equalCol(self: *const RowSet, col_idx: usize, a: usize, b: usize) bool {
        return equalOpt(self.valueAt(col_idx, a), self.valueAt(col_idx, b));
    }

    /// Composite row hash where `NULL == NULL`.
    pub fn hashRow(self: *const RowSet, col_indices: []const usize, row: usize) u64 {
        var h = std.hash.Wyhash.init(hash_seed);
        for (col_indices) |ci| hashUpdate(&h, self.valueAt(ci, row));
        return h.final();
    }

    /// Composite row equality where `NULL == NULL`.
    pub fn equalRows(self: *const RowSet, col_indices: []const usize, a: usize, b: usize) bool {
        for (col_indices) |ci| {
            if (!equalOpt(self.valueAt(ci, a), self.valueAt(ci, b))) return false;
        }
        return true;
    }
};

// ---------------------------------------------------------------------------
// 3. Gather
// ---------------------------------------------------------------------------

pub const Source = union(enum) {
    columns: []const C.Column,
    set: *const RowSet,

    pub fn colCount(self: Source) usize {
        return switch (self) {
            .columns => |cols| cols.len,
            .set => |s| s.cols.len,
        };
    }

    pub fn colType(self: Source, col_idx: usize) C.Type {
        return switch (self) {
            .columns => |cols| columnType(cols[col_idx]),
            .set => |s| s.cols[col_idx].ty,
        };
    }

    pub fn valueAt(self: Source, col_idx: usize, row: usize) ?Value {
        return switch (self) {
            .columns => |cols| rows.valueAt(cols[col_idx], row),
            .set => |s| s.valueAt(col_idx, row),
        };
    }
};

pub const GatherOptions = struct {
    segment: u64 = 0,
    first: u64 = 0,
    /// When true, copy gathered text bytes into one contiguous allocation per
    /// column. When false, borrow `C.Text` slices directly from `src`.
    copy_text: bool = true,
};

inline fn indexAt(indices: anytype, i: usize) ?usize {
    const Child = @typeInfo(@TypeOf(indices)).pointer.child;
    return if (Child == ?usize) indices[i] else indices[i];
}

fn gatherColumnImpl(
    alloc: Allocator,
    src: Source,
    col_idx: usize,
    indices: anytype,
    copy_text: bool,
) !C.Column {
    const ty = src.colType(col_idx);
    const n = indices.len;
    if (n == 0) {
        return .{
            .valid = &.{},
            .data = switch (ty) {
                .boolean => .{ .boolean = &.{} },
                .int => .{ .int = &.{} },
                .double => .{ .double = &.{} },
                .text => .{ .text = &.{} },
            },
        };
    }

    var any_null = false;
    var total_text: usize = 0;
    for (0..n) |i| {
        const row = indexAt(indices, i) orelse {
            any_null = true;
            continue;
        };
        const v = src.valueAt(col_idx, row) orelse {
            any_null = true;
            continue;
        };
        if (ty == .text and copy_text) total_text += v.text.len;
    }

    const valid: []u64 = if (any_null) try alloc.alloc(u64, wordCount(n)) else &.{};
    errdefer if (valid.len > 0) alloc.free(valid);
    if (any_null) @memset(valid, 0);

    switch (ty) {
        .boolean => {
            const out = try alloc.alloc(bool, n);
            errdefer alloc.free(out);
            for (0..n) |i| {
                const row = indexAt(indices, i) orelse {
                    out[i] = false;
                    continue;
                };
                if (src.valueAt(col_idx, row)) |v| {
                    out[i] = v.boolean;
                    if (any_null) setBit(valid, i);
                } else {
                    out[i] = false;
                }
            }
            return .{ .valid = valid, .data = .{ .boolean = out } };
        },
        .int => {
            const out = try alloc.alloc(i64, n);
            errdefer alloc.free(out);
            for (0..n) |i| {
                const row = indexAt(indices, i) orelse {
                    out[i] = 0;
                    continue;
                };
                if (src.valueAt(col_idx, row)) |v| {
                    out[i] = v.int;
                    if (any_null) setBit(valid, i);
                } else {
                    out[i] = 0;
                }
            }
            return .{ .valid = valid, .data = .{ .int = out } };
        },
        .double => {
            const out = try alloc.alloc(f64, n);
            errdefer alloc.free(out);
            for (0..n) |i| {
                const row = indexAt(indices, i) orelse {
                    out[i] = 0;
                    continue;
                };
                if (src.valueAt(col_idx, row)) |v| {
                    out[i] = v.double;
                    if (any_null) setBit(valid, i);
                } else {
                    out[i] = 0;
                }
            }
            return .{ .valid = valid, .data = .{ .double = out } };
        },
        .text => {
            const out = try alloc.alloc(C.Text, n);
            errdefer alloc.free(out);
            const blob: []u8 = if (copy_text and total_text > 0) try alloc.alloc(u8, total_text) else &.{};
            errdefer if (blob.len > 0) alloc.free(blob);
            var pos: usize = 0;
            for (0..n) |i| {
                const row = indexAt(indices, i) orelse {
                    out[i] = "";
                    continue;
                };
                if (src.valueAt(col_idx, row)) |v| {
                    if (copy_text and v.text.len > 0) {
                        const dst = blob[pos..][0..v.text.len];
                        @memcpy(dst, v.text);
                        pos += v.text.len;
                        out[i] = dst;
                    } else {
                        out[i] = v.text;
                    }
                    if (any_null) setBit(valid, i);
                } else {
                    out[i] = "";
                }
            }
            return .{ .valid = valid, .data = .{ .text = out } };
        },
    }
}

/// Gather one column by optional row numbers (`null` produces a typed NULL row).
pub fn gatherColumn(
    alloc: Allocator,
    src: Source,
    col_idx: usize,
    indices: []const ?usize,
    copy_text: bool,
) !C.Column {
    return gatherColumnImpl(alloc, src, col_idx, indices, copy_text);
}

/// Gather one column by non-optional row numbers.
pub fn gatherColumnSome(
    alloc: Allocator,
    src: Source,
    col_idx: usize,
    indices: []const usize,
    copy_text: bool,
) !C.Column {
    return gatherColumnImpl(alloc, src, col_idx, indices, copy_text);
}

/// Gather all columns of `src` into `dst` (allocations owned by `alloc`, typically an arena).
pub fn gatherColumns(
    alloc: Allocator,
    src: Source,
    indices: []const ?usize,
    dst: []C.Column,
    copy_text: bool,
) !void {
    const n_cols = src.colCount();
    if (dst.len != n_cols) return error.SchemaMismatch;
    for (0..n_cols) |ci| {
        dst[ci] = try gatherColumnImpl(alloc, src, ci, indices, copy_text);
    }
}

/// Gather all columns of `src` by non-optional row numbers into `dst`.
pub fn gatherColumnsSome(
    alloc: Allocator,
    src: Source,
    indices: []const usize,
    dst: []C.Column,
    copy_text: bool,
) !void {
    const n_cols = src.colCount();
    if (dst.len != n_cols) return error.SchemaMismatch;
    for (0..n_cols) |ci| {
        dst[ci] = try gatherColumnImpl(alloc, src, ci, indices, copy_text);
    }
}

/// Build one `C.Tile` from optional row numbers (`null` = padded NULL row).
/// Allocations are owned by `alloc` (typically an arena reset after the tile is consumed).
pub fn gather(
    alloc: Allocator,
    src: Source,
    indices: []const ?usize,
    opts: GatherOptions,
) !C.Tile {
    const cols = try alloc.alloc(C.Column, src.colCount());
    try gatherColumns(alloc, src, indices, cols, opts.copy_text);
    return .{
        .columns = cols,
        .len = indices.len,
        .segment = opts.segment,
        .first = opts.first,
    };
}

/// Build one `C.Tile` from non-optional row numbers.
pub fn gatherSome(
    alloc: Allocator,
    src: Source,
    indices: []const usize,
    opts: GatherOptions,
) !C.Tile {
    const cols = try alloc.alloc(C.Column, src.colCount());
    try gatherColumnsSome(alloc, src, indices, cols, opts.copy_text);
    return .{
        .columns = cols,
        .len = indices.len,
        .segment = opts.segment,
        .first = opts.first,
    };
}

/// Chunk `indices` into owned `<= max_tile_rows` tiles (`segment = 0`, consecutive `first`).
pub fn gatherTiles(
    alloc: Allocator,
    src: Source,
    indices: []const usize,
    max_tile_rows: usize,
    copy_text: bool,
) ![]C.Tile {
    if (max_tile_rows == 0) return error.ZeroTileRows;
    if (indices.len == 0) return &.{};
    const n_tiles = (indices.len + max_tile_rows - 1) / max_tile_rows;
    const tiles = try alloc.alloc(C.Tile, n_tiles);
    var off: usize = 0;
    for (tiles) |*t| {
        const take = @min(max_tile_rows, indices.len - off);
        t.* = try gatherSome(alloc, src, indices[off..][0..take], .{
            .segment = 0,
            .first = off,
            .copy_text = copy_text,
        });
        off += take;
    }
    return tiles;
}

// ---------------------------------------------------------------------------
// 4. Unit tests
// ---------------------------------------------------------------------------

test "double canonicalization, ordering, equality, and hashing agree" {
    const t = std.testing;
    const neg_zero: f64 = -0.0;
    const pos_zero: f64 = 0.0;
    const qnan: f64 = std.math.nan(f64);
    const neg_nan: f64 = @bitCast(@as(u64, 0xfff8_0000_0000_0001));
    const snan: f64 = @bitCast(@as(u64, 0x7ff0_0000_0000_0001));
    const neg_inf: f64 = -std.math.inf(f64);
    const pos_inf: f64 = std.math.inf(f64);

    try t.expectEqual(canonDoubleBits(neg_zero), canonDoubleBits(pos_zero));
    try t.expectEqual(canonDoubleBits(qnan), canonDoubleBits(neg_nan));
    try t.expectEqual(canonDoubleBits(qnan), canonDoubleBits(snan));
    try t.expectEqual(std.math.Order.eq, orderDouble(neg_zero, pos_zero));
    try t.expectEqual(std.math.Order.eq, orderDouble(qnan, neg_nan));
    try t.expectEqual(std.math.Order.eq, orderDouble(qnan, snan));
    try t.expectEqual(std.math.Order.gt, orderDouble(qnan, pos_inf));
    try t.expectEqual(std.math.Order.lt, orderDouble(pos_inf, neg_nan));
    try t.expectEqual(std.math.Order.lt, orderDouble(neg_inf, neg_zero));
    try t.expectEqual(std.math.Order.lt, orderDouble(pos_zero, 1.5));

    try t.expect(equalValue(.{ .double = neg_zero }, .{ .double = pos_zero }));
    try t.expect(equalValue(.{ .double = qnan }, .{ .double = snan }));
    try t.expect(!equalValue(.{ .double = pos_inf }, .{ .double = qnan }));
    try t.expectEqual(hashValue(.{ .double = neg_zero }), hashValue(.{ .double = pos_zero }));
    try t.expectEqual(hashValue(.{ .double = qnan }), hashValue(.{ .double = neg_nan }));
    try t.expectEqual(hashValue(.{ .double = qnan }), hashValue(.{ .double = snan }));
    try t.expect(hashValue(.{ .double = pos_inf }) != hashValue(.{ .double = qnan }));
}

test "text equality and ordering use bytes.keyEql and bytes.keyOrder" {
    const t = std.testing;
    const samples = [_]C.Text{
        "",
        "a",
        "1234567",
        "12345678",
        "prefix_0123456789_0123456789_aa",
        "prefix_0123456789_0123456789_ab",
        "prefix_0123456789_0123456789_aaa",
        "a_much_longer_string_exceeding_64_bytes_0123456789_0123456789_abcdef",
        "a_much_longer_string_exceeding_64_bytes_0123456789_0123456789_abcdeg",
    };
    for (samples) |a| {
        try t.expect(equalValue(.{ .text = a }, .{ .text = a }));
        try t.expectEqual(std.math.Order.eq, orderValue(.{ .text = a }, .{ .text = a }));
        for (samples) |b| {
            try t.expectEqual(std.mem.eql(u8, a, b), equalValue(.{ .text = a }, .{ .text = b }));
            try t.expectEqual(std.mem.order(u8, a, b), orderValue(.{ .text = a }, .{ .text = b }));
        }
    }
    try t.expect(!equalOpt(null, .{ .text = "" }));
    try t.expect(equalOpt(null, null));
    try t.expect(hashOpt(null) != hashOpt(.{ .text = "" }));
}

test "plain and dictionary columns respect validity before reading absent lanes" {
    const t = std.testing;
    // Out-of-range codes on absent lanes must never be dereferenced.
    const cols = [_]C.Column{
        .{ .valid = &.{0b01}, .data = .{ .dictionary = .{ .values = .{ .boolean = &.{true} }, .codes = &.{ 0, 9999 } } } },
        .{ .valid = &.{0b01}, .data = .{ .dictionary = .{ .values = .{ .int = &.{42} }, .codes = &.{ 0, 9999 } } } },
        .{ .valid = &.{0b01}, .data = .{ .dictionary = .{ .values = .{ .double = &.{-0.0} }, .codes = &.{ 0, 9999 } } } },
        .{ .valid = &.{0b01}, .data = .{ .dictionary = .{ .values = .{ .text = &.{"ok"} }, .codes = &.{ 0, 9999 } } } },
        .{ .data = .{ .boolean = &.{ true, false } } },
        .{ .data = .{ .int = &.{ 42, -7 } } },
        .{ .data = .{ .double = &.{ 0.0, 2.0 } } },
        .{ .data = .{ .text = &.{ "ok", "no" } } },
    };

    try t.expectEqual(C.Type.boolean, columnType(cols[0]));
    try t.expectEqual(C.Type.int, columnType(cols[1]));
    try t.expectEqual(C.Type.double, columnType(cols[2]));
    try t.expectEqual(C.Type.text, columnType(cols[3]));

    try t.expectEqual(true, try boolAt(cols[0], 0));
    try t.expectEqual(false, try boolAt(cols[0], 1));
    try t.expectError(error.ExpectedBooleanColumn, boolAt(cols[1], 0));

    try t.expect(equalKeysNonNull(cols[0..4], 0, cols[4..8], 0));
    try t.expectEqual(hashKeyNonNull(cols[0..4], 0), hashKeyNonNull(cols[4..8], 0));
    try t.expect(equalKeys(cols[0..4], 0, cols[4..8], 0));
    try t.expectEqual(hashKey(cols[0..4], 0), hashKey(cols[4..8], 0));

    // Absent lane in dict side: NULL != NULL for join, NULL == NULL for group.
    try t.expectEqual(@as(?u64, null), hashKeyNonNull(cols[0..4], 1));
    try t.expect(!equalKeysNonNull(cols[0..4], 1, cols[0..4], 1));
    try t.expect(equalKeys(cols[0..4], 1, cols[0..4], 1));
    try t.expectEqual(hashKey(cols[0..4], 1), hashKey(cols[0..4], 1));
    try t.expect(hashKey(cols[0..4], 1) != hashKey(cols[4..8], 1));

    // Composite text framing must distinguish ("ab","c") from ("a","bc").
    const f1 = [_]C.Column{ .{ .data = .{ .text = &.{"ab"} } }, .{ .data = .{ .text = &.{"c"} } } };
    const f2 = [_]C.Column{ .{ .data = .{ .text = &.{"a"} } }, .{ .data = .{ .text = &.{"bc"} } } };
    try t.expect(hashKey(&f1, 0) != hashKey(&f2, 0));
    try t.expect(!equalKeys(&f1, 0, &f2, 0));

    // orderOpt across ASC/DESC and NULLS FIRST/LAST.
    try t.expectEqual(std.math.Order.lt, orderOpt(null, .{ .int = 1 }, false, true));
    try t.expectEqual(std.math.Order.gt, orderOpt(null, .{ .int = 1 }, false, false));
    try t.expectEqual(std.math.Order.lt, orderOpt(null, .{ .int = 1 }, true, true));
    try t.expectEqual(std.math.Order.gt, orderOpt(null, .{ .int = 1 }, true, false));
    try t.expectEqual(std.math.Order.lt, orderOpt(.{ .int = 1 }, .{ .int = 2 }, false, true));
    try t.expectEqual(std.math.Order.gt, orderOpt(.{ .int = 1 }, .{ .int = 2 }, true, true));
    try t.expectEqual(std.math.Order.eq, orderOpt(null, null, true, false));
}

test "RowSet keeps masked lanes with Position, merges across 64-row boundaries, and rolls back cleanly" {
    const t = std.testing;
    const schema: C.Schema = &.{
        .{ .name = "k", .ty = .int, .nullable = true },
        .{ .name = "s", .ty = .text, .nullable = true },
    };

    var set_a = try RowSet.initSchema(t.allocator, schema);
    defer set_a.deinit();
    var set_b = try RowSet.initSchema(t.allocator, schema);
    defer set_b.deinit();
    var set_c = try RowSet.initSchema(t.allocator, schema);
    defer set_c.deinit();

    // 70 all-valid rows in set_a (no validity bitmap allocated yet).
    var a_ints: [70]i64 = undefined;
    var a_strs: [70]C.Text = undefined;
    for (0..70) |i| {
        a_ints[i] = @intCast(i);
        a_strs[i] = if (i % 3 == 0) "" else "hello";
    }
    const added_a = try set_a.appendKept(.{
        .segment = 2,
        .first = 10,
        .len = 70,
        .columns = &.{
            .{ .data = .{ .int = &a_ints } },
            .{ .data = .{ .text = &a_strs } },
        },
    });
    try t.expectEqual(@as(usize, 70), added_a);
    try t.expect(!set_a.cols[0].has_null);
    try t.expectEqual(@as(usize, 0), set_a.cols[0].valid.items.len);
    try t.expectEqual(@as(u64, 2), set_a.positions.items[0].segment);
    try t.expectEqual(@as(u64, 10), set_a.positions.items[0].row);
    try t.expectEqual(@as(u64, 79), set_a.positions.items[69].row);

    // 5 rows in set_b with keep mask and poisoned absent lanes.
    const added_b = try set_b.appendKept(.{
        .segment = 3,
        .first = 0,
        .len = 5,
        .keep = &.{0b10110}, // keeps lanes 1, 2, 4
        .columns = &.{
            .{ .valid = &.{0b00110}, .data = .{ .int = &.{ 999, 101, 102, 999, 104 } } },
            .{ .valid = &.{0b00010}, .data = .{ .dictionary = .{ .values = .{ .text = &.{"kept"} }, .codes = &.{ 9999, 0, 9999, 9999, 9999 } } } },
        },
    });
    try t.expectEqual(@as(usize, 3), added_b);
    try t.expect(set_b.cols[0].has_null);
    try t.expect(set_b.cols[1].has_null);

    // (non-null + null) across word boundary at row 70..72.
    try set_a.appendSet(&set_b);
    try t.expectEqual(@as(usize, 73), set_a.len);
    try t.expect(set_a.isValidAt(1, 69));
    try t.expect(set_a.isValidAt(1, 70));
    try t.expectEqualStrings("kept", set_a.textAt(1, 70));
    try t.expect(!set_a.isValidAt(1, 71));
    try t.expect(!set_a.isValidAt(1, 72));
    try t.expect(!set_a.isValidAt(0, 72));
    try t.expectEqual(@as(u64, 3), set_a.positions.items[70].segment);
    try t.expectEqual(@as(u64, 1), set_a.positions.items[70].row);

    // (null + non-null) and (null + null).
    try set_c.appendSet(&set_b);
    try set_c.appendSet(&set_a);
    try t.expectEqual(@as(usize, 76), set_c.len);
    try t.expect(set_c.isValidAt(1, 0));
    try t.expect(!set_c.isValidAt(1, 1));
    try t.expect(set_c.isValidAt(1, 3));
    try t.expect(set_c.isValidAt(1, 72));
    try t.expect(!set_c.isValidAt(1, 75));

    // Rollback masks tail bits and resets has_null at 0.
    const saved_len = set_c.len;
    const saved_bytes = set_c.text_bytes.items.len;
    try set_c.appendRow(&.{
        .{ .valid = &.{0}, .data = .{ .int = &.{0} } },
        .{ .data = .{ .text = &.{"extra"} } },
    }, 0, .{ .segment = 9, .row = 0 });
    set_c.rollback(saved_len, saved_bytes);
    try t.expectEqual(saved_len, set_c.len);
    try t.expectEqual(saved_bytes, set_c.text_bytes.items.len);
    try t.expectEqual(@as(u64, 0), set_c.cols[0].valid.items[1] >> 12);
    set_c.rollback(0, 0);
    try t.expect(!set_c.cols[0].has_null);
    try t.expectEqual(@as(usize, 0), set_c.cols[0].valid.items.len);

    // Position overflow fails cleanly without partial append.
    const before_ovf = set_b.len;
    try t.expectError(error.Overflow, set_b.appendKept(.{
        .segment = 0,
        .first = std.math.maxInt(u64),
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &.{ 1, 2 } } },
            .{ .data = .{ .text = &.{ "a", "b" } } },
        },
    }));
    try t.expectEqual(before_ovf, set_b.len);
}

test "RowSet appendKept and appendSet survive allocation failure at every step" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, struct {
        fn run(alloc: Allocator) !void {
            const schema: C.Schema = &.{
                .{ .name = "k", .ty = .int, .nullable = true },
                .{ .name = "s", .ty = .text, .nullable = true },
            };
            var dst = try RowSet.initSchema(alloc, schema);
            defer dst.deinit();
            var src = try RowSet.initSchema(alloc, schema);
            defer src.deinit();

            _ = try dst.appendKept(.{
                .segment = 0,
                .first = 0,
                .len = 2,
                .columns = &.{
                    .{ .data = .{ .int = &.{ 1, 2 } } },
                    .{ .data = .{ .text = &.{ "aa", "bb" } } },
                },
            });
            _ = try src.appendKept(.{
                .segment = 1,
                .first = 0,
                .len = 3,
                .keep = &.{0b101},
                .columns = &.{
                    .{ .valid = &.{0b001}, .data = .{ .int = &.{ 3, 99, 99 } } },
                    .{ .valid = &.{0b100}, .data = .{ .text = &.{ "", "", "cc" } } },
                },
            });
            try dst.appendSet(&src);
            try std.testing.expectEqual(@as(usize, 4), dst.len);
            try std.testing.expect(!dst.isValidAt(0, 3));
            try std.testing.expectEqualStrings("cc", dst.textAt(1, 3));
        }
    }.run, .{});
}

test "gather supports optional padding, dictionary decode, empty sources, and copy_text independence" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. Gather from columns (plain + poisoned dict) with null padding and all-present valid omission.
    const cols = [_]C.Column{
        .{ .data = .{ .int = &.{ 10, 20, 30 } } },
        .{ .valid = &.{0b011}, .data = .{ .dictionary = .{ .values = .{ .text = &.{ "x", "yy" } }, .codes = &.{ 0, 1, 9999 } } } },
    };
    const all_ok = try gather(a, .{ .columns = &cols }, &.{ 1, 0 }, .{ .segment = 4, .first = 8, .copy_text = false });
    try t.expectEqual(@as(usize, 2), all_ok.len);
    try t.expectEqual(@as(u64, 4), all_ok.segment);
    try t.expectEqual(@as(u64, 8), all_ok.first);
    try t.expectEqual(@as(usize, 0), all_ok.columns[0].valid.len);
    try t.expectEqual(@as(usize, 0), all_ok.columns[1].valid.len);
    try t.expectEqual(@as(i64, 20), all_ok.columns[0].data.int[0]);
    try t.expectEqualStrings("yy", all_ok.columns[1].data.text[0]);
    try t.expectEqualStrings("x", all_ok.columns[1].data.text[1]);

    const padded = try gather(a, .{ .columns = &cols }, &.{ 0, null, 2 }, .{ .copy_text = false });
    try t.expect(!isValid(padded.columns[0].valid, 1));
    try t.expect(isValid(padded.columns[0].valid, 0));
    try t.expect(isValid(padded.columns[0].valid, 2));
    try t.expect(isValid(padded.columns[1].valid, 0));
    try t.expect(!isValid(padded.columns[1].valid, 1));
    try t.expect(!isValid(padded.columns[1].valid, 2));

    // 2. Empty source with all-null indices yields typed NULL-padded rows.
    const empty_cols = [_]C.Column{
        .{ .data = .{ .boolean = &.{} } },
        .{ .data = .{ .double = &.{} } },
        .{ .data = .{ .text = &.{} } },
    };
    const empty_pad = try gather(a, .{ .columns = &empty_cols }, &.{ null, null }, .{});
    try t.expectEqual(@as(usize, 2), empty_pad.len);
    for (empty_pad.columns) |col| {
        try t.expect(!isValid(col.valid, 0));
        try t.expect(!isValid(col.valid, 1));
    }

    // 3. copy_text = true survives RowSet.deinit(); gatherTiles chunks with consecutive `first`.
    var set = try RowSet.initSchema(t.allocator, &.{.{ .name = "s", .ty = .text, .nullable = true }});
    _ = try set.appendKept(.{
        .len = 3,
        .columns = &.{.{ .valid = &.{0b101}, .data = .{ .text = &.{ "alpha", "", "gamma" } } }},
    });
    const tiles = try gatherTiles(a, .{ .set = &set }, &.{ 2, 1, 0 }, 2, true);
    set.deinit();
    try t.expectEqual(@as(usize, 2), tiles.len);
    try t.expectEqual(@as(u64, 0), tiles[0].first);
    try t.expectEqual(@as(u64, 2), tiles[1].first);
    try t.expectEqualStrings("gamma", tiles[0].columns[0].data.text[0]);
    try t.expect(!isValid(tiles[0].columns[0].valid, 1));
    try t.expectEqualStrings("alpha", tiles[1].columns[0].data.text[0]);

    // 4. Non-optional gatherColumnSome zero-length allocation check.
    const empty_col = try gatherColumnSome(t.allocator, .{ .columns = &cols }, 1, &.{}, true);
    try t.expectEqual(@as(usize, 0), empty_col.valid.len);
    try t.expectEqual(@as(usize, 0), empty_col.data.text.len);
}
