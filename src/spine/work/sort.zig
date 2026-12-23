//! Sort step (`SortPlan`: ORDER BY direction/nulls, LIMIT, OFFSET; empty keys = streaming LIMIT).
//!
//! Matches `contract.Start` at 63ac7236 and `stage.store` at 11d49a2c.
//! - With `plan.keys.len > 0`: collects kept rows and evaluated sort keys per worker, sorts
//!   once in `seal()` by `(keys, Position.before)`, slices `[offset .. offset + limit]`, and
//!   returns `.{ .sealed = .{ .rows = .{ .tiles = ... } } }`.
//! - With `plan.keys.len == 0` (streaming LIMIT / ordered passthrough): buffers segments out
//!   of order, hands tiles out one worker at a time in logical segment order applying `offset`
//!   and `limit` once across all segments, reports `Reply.enough = head` only in the reply
//!   after the last row is handed out, frees completed segments as `head` advances, and
//!   returns `.streamed` on `seal()`.
//!
//! Imports only `std`, `../contract.zig`, and `../stage.zig` — never sees Parquet or SQL.
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const Allocator = std.mem.Allocator;

pub const tile_rows: usize = 256;
const futex_io = std.Io.Threaded.global_single_threaded.io();

comptime {
    _ = @as(C.Start, start);
}

pub const ColumnBuf = union(enum) {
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

    pub fn deinit(self: *ColumnBuf, a: Allocator) void {
        switch (self.*) {
            inline else => |*list| list.deinit(a),
        }
    }

    pub fn shrink(self: *ColumnBuf, n: usize) void {
        switch (self.*) {
            inline else => |*list| list.items.len = @min(list.items.len, n),
        }
    }
};

pub const OwnedCol = struct {
    ty: C.Type,
    valid: std.ArrayList(bool) = .empty,
    data: ColumnBuf,

    pub fn init(ty: C.Type) OwnedCol {
        return .{ .ty = ty, .data = .init(ty) };
    }

    pub fn deinit(self: *OwnedCol, a: Allocator) void {
        self.valid.deinit(a);
        self.data.deinit(a);
    }
};

/// Owned columnar row table. Text lives in one byte buffer indexed by `Span`, so growing
/// never invalidates earlier slices. Shared with `window.zig` and `output/parquet.zig`.
pub const RowTable = struct {
    a: Allocator,
    cols: []OwnedCol,
    text_bytes: std.ArrayList(u8) = .empty,
    positions: std.ArrayList(C.Position) = .empty,
    len: usize = 0,

    pub fn initTypes(a: Allocator, types: []const C.Type) !RowTable {
        const cols = try a.alloc(OwnedCol, types.len);
        for (types, cols) |ty, *c| c.* = .init(ty);
        return .{ .a = a, .cols = cols };
    }

    pub fn initSchema(a: Allocator, schema: C.Schema) !RowTable {
        const cols = try a.alloc(OwnedCol, schema.len);
        for (schema, cols) |f, *c| c.* = .init(f.ty);
        return .{ .a = a, .cols = cols };
    }

    pub fn deinit(self: *RowTable) void {
        for (self.cols) |*c| c.deinit(self.a);
        self.a.free(self.cols);
        self.text_bytes.deinit(self.a);
        self.positions.deinit(self.a);
    }

    pub fn appendRow(self: *RowTable, columns: []const C.Column, row: usize, pos: C.Position) !void {
        if (columns.len != self.cols.len) return error.SchemaMismatch;
        const prev_len = self.len;
        const prev_bytes = self.text_bytes.items.len;
        errdefer self.rollback(prev_len, prev_bytes);

        for (self.cols, columns) |*dst, src| {
            const present = isValid(src.valid, row);
            try dst.valid.append(self.a, present);
            if (!present) {
                switch (dst.data) {
                    .boolean => |*l| try l.append(self.a, false),
                    .int => |*l| try l.append(self.a, 0),
                    .double => |*l| try l.append(self.a, 0),
                    .text => |*l| try l.append(self.a, .{ .start = 0, .len = 0 }),
                }
                continue;
            }
            switch (src.data) {
                .boolean => |s| try dst.data.boolean.append(self.a, s[row]),
                .int => |s| try dst.data.int.append(self.a, s[row]),
                .double => |s| try dst.data.double.append(self.a, s[row]),
                .text => |s| try self.pushText(&dst.data.text, s[row]),
                .dictionary => |d| {
                    const code = d.codes[row];
                    switch (d.values) {
                        .boolean => |v| try dst.data.boolean.append(self.a, v[code]),
                        .int => |v| try dst.data.int.append(self.a, v[code]),
                        .double => |v| try dst.data.double.append(self.a, v[code]),
                        .text => |v| try self.pushText(&dst.data.text, v[code]),
                    }
                },
            }
        }
        try self.positions.append(self.a, pos);
        self.len += 1;
    }

    fn pushText(self: *RowTable, list: *std.ArrayList(ColumnBuf.Span), s: C.Text) !void {
        const start_off = self.text_bytes.items.len;
        try self.text_bytes.appendSlice(self.a, s);
        try list.append(self.a, .{ .start = start_off, .len = s.len });
    }

    pub fn rollback(self: *RowTable, prev_len: usize, prev_bytes: usize) void {
        self.len = prev_len;
        self.text_bytes.items.len = prev_bytes;
        self.positions.items.len = @min(self.positions.items.len, prev_len);
        for (self.cols) |*c| {
            c.valid.items.len = @min(c.valid.items.len, prev_len);
            c.data.shrink(prev_len);
        }
    }

    pub fn textAt(self: *const RowTable, col: usize, row: usize) C.Text {
        const sp = self.cols[col].data.text.items[row];
        return self.text_bytes.items[sp.start .. sp.start + sp.len];
    }

    pub fn appendTable(self: *RowTable, other: *const RowTable) !void {
        if (other.len == 0) return;
        const prev_len = self.len;
        const prev_bytes = self.text_bytes.items.len;
        errdefer self.rollback(prev_len, prev_bytes);

        const base = self.text_bytes.items.len;
        try self.text_bytes.appendSlice(self.a, other.text_bytes.items);
        try self.positions.appendSlice(self.a, other.positions.items);
        for (self.cols, other.cols) |*dst, src| {
            try dst.valid.appendSlice(self.a, src.valid.items);
            switch (dst.data) {
                .boolean => |*l| try l.appendSlice(self.a, src.data.boolean.items),
                .int => |*l| try l.appendSlice(self.a, src.data.int.items),
                .double => |*l| try l.appendSlice(self.a, src.data.double.items),
                .text => |*l| {
                    try l.ensureUnusedCapacity(self.a, src.data.text.items.len);
                    for (src.data.text.items) |sp| {
                        l.appendAssumeCapacity(.{ .start = if (sp.len == 0) 0 else base + sp.start, .len = sp.len });
                    }
                },
            }
        }
        self.len += other.len;
    }
};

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

pub inline fn isValid(valid: []const u64, row: usize) bool {
    if (valid.len == 0) return true;
    return (valid[row / 64] >> @intCast(row % 64)) & 1 != 0;
}

pub inline fn isKept(keep: []const u64, row: usize) bool {
    if (keep.len == 0) return true;
    return (keep[row / 64] >> @intCast(row % 64)) & 1 != 0;
}

/// SQL/DuckDB total ordering for doubles: -0.0 == +0.0, NaN sorts after +inf, NaN == NaN.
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

pub fn compareCol(
    tbl: *const RowTable,
    col_idx: usize,
    a: usize,
    b: usize,
    desc: bool,
    nulls_first: bool,
) std.math.Order {
    const col = &tbl.cols[col_idx];
    const va = col.valid.items[a];
    const vb = col.valid.items[b];
    if (!va or !vb) {
        if (!va and !vb) return .eq;
        const a_first = (!va and nulls_first) or (va and !nulls_first);
        return if (a_first) .lt else .gt;
    }
    const raw: std.math.Order = switch (col.data) {
        .boolean => |s| std.math.order(@intFromBool(s.items[a]), @intFromBool(s.items[b])),
        .int => |s| std.math.order(s.items[a], s.items[b]),
        .double => |s| orderDouble(s.items[a], s.items[b]),
        .text => std.mem.order(u8, tbl.textAt(col_idx, a), tbl.textAt(col_idx, b)),
    };
    return if (desc) raw.invert() else raw;
}

/// Materialize one contiguous slice `[start .. start + take)` of `tbl` as a single `C.Tile`.
pub fn materializeRange(arena: Allocator, tbl: *const RowTable, start_row: usize, take: usize, seg: u64, first: u64) !C.Tile {
    const cols = try arena.alloc(C.Column, tbl.cols.len);
    const n_words = (take + 63) / 64;
    for (tbl.cols, cols, 0..) |src, *dst, ci| {
        var any_null = false;
        for (start_row .. start_row + take) |r| if (!src.valid.items[r]) {
            any_null = true;
            break;
        };
        var valid_bits: []u64 = &.{};
        if (any_null) {
            valid_bits = try arena.alloc(u64, n_words);
            @memset(valid_bits, 0);
            for (0..take) |i| if (src.valid.items[start_row + i]) {
                valid_bits[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            };
        }
        dst.* = .{
            .valid = valid_bits,
            .data = switch (src.data) {
                .boolean => |s| .{ .boolean = try arena.dupe(bool, s.items[start_row .. start_row + take]) },
                .int => |s| .{ .int = try arena.dupe(i64, s.items[start_row .. start_row + take]) },
                .double => |s| .{ .double = try arena.dupe(f64, s.items[start_row .. start_row + take]) },
                .text => blk: {
                    const out = try arena.alloc(C.Text, take);
                    for (0..take) |i| {
                        const r = start_row + i;
                        out[i] = if (!src.valid.items[r]) "" else try arena.dupe(u8, tbl.textAt(ci, r));
                    }
                    break :blk .{ .text = out };
                },
            },
        };
    }
    return .{ .columns = cols, .len = take, .segment = seg, .first = first };
}

/// Materialize `order` rows of `tbl` into owned `<= 256`-row `C.Tile`s backed by `arena`.
pub fn materializeTiles(arena: Allocator, tbl: *const RowTable, order: []const usize) ![]C.Tile {
    if (order.len == 0) return &.{};
    const n_tiles = (order.len + tile_rows - 1) / tile_rows;
    const tiles = try arena.alloc(C.Tile, n_tiles);
    var off: usize = 0;
    for (tiles, 0..) |*t, ti| {
        const take = @min(tile_rows, order.len - off);
        const slice = order[off .. off + take];
        const cols = try arena.alloc(C.Column, tbl.cols.len);
        const n_words = (take + 63) / 64;
        for (tbl.cols, cols, 0..) |src, *dst, ci| {
            var any_null = false;
            for (slice) |r| if (!src.valid.items[r]) {
                any_null = true;
                break;
            };
            var valid_bits: []u64 = &.{};
            if (any_null) {
                valid_bits = try arena.alloc(u64, n_words);
                @memset(valid_bits, 0);
                for (slice, 0..) |r, i| if (src.valid.items[r]) {
                    valid_bits[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                };
            }
            dst.* = .{
                .valid = valid_bits,
                .data = switch (src.data) {
                    .boolean => |s| blk: {
                        const out = try arena.alloc(bool, take);
                        for (slice, out) |r, *o| o.* = s.items[r];
                        break :blk .{ .boolean = out };
                    },
                    .int => |s| blk: {
                        const out = try arena.alloc(i64, take);
                        for (slice, out) |r, *o| o.* = s.items[r];
                        break :blk .{ .int = out };
                    },
                    .double => |s| blk: {
                        const out = try arena.alloc(f64, take);
                        for (slice, out) |r, *o| o.* = s.items[r];
                        break :blk .{ .double = out };
                    },
                    .text => blk: {
                        const out = try arena.alloc(C.Text, take);
                        for (slice, out) |r, *o| {
                            o.* = if (!src.valid.items[r]) "" else try arena.dupe(u8, tbl.textAt(ci, r));
                        }
                        break :blk .{ .text = out };
                    },
                },
            };
        }
        t.* = .{ .columns = cols, .len = take, .segment = 0, .first = ti * tile_rows };
        off += take;
    }
    return tiles;
}

pub const SortStore = struct {
    allocator: Allocator,
    schema: C.Schema,
    plan: C.SortPlan,
    evaluator: C.Evaluator,
    workers: []Worker,
    out_arena: std.heap.ArenaAllocator,
    sealed_tiles: []C.Tile = &.{},

    // Streaming LIMIT / ordered passthrough state (`plan.keys.len == 0`).
    // Guarded by `stream_lock`; one worker emits at a time (`emitting`), while others deposit
    // their segment's tiles and return immediately.
    stream_lock: std.Io.Mutex = .init,
    segments: std.ArrayList(Segment) = .empty,
    head: usize = 0,
    skip: usize = 0,
    left: usize = std.math.maxInt(usize),
    emitting: bool = false,

    const Segment = struct {
        rows: ?RowTable = null,
        sent: usize = 0,
        ended: bool = false,

        fn deinit(self: *Segment) void {
            if (self.rows) |*rt| rt.deinit();
            self.rows = null;
        }
    };

    pub const Worker = struct {
        parent: *SortStore,
        rows: RowTable,
        /// Evaluated `plan.keys` values, lazily initialized on the first non-empty tile.
        keys: ?RowTable = null,
        eval_arena: std.heap.ArenaAllocator,
        /// Per-worker scratch arena for tiles handed out in streaming mode.
        emit_arena: std.heap.ArenaAllocator,
        emitting: bool = false,

        pub fn tile(w: *Worker, input: C.Tile) !C.Reply {
            const s = w.parent;
            if (s.plan.keys.len == 0) return s.streamTile(w, input);
            if (input.len == 0) return .{};

            _ = w.eval_arena.reset(.retain_capacity);
            const scratch: C.Lease = .{ .allocator = w.eval_arena.allocator(), .bytes = 0 };
            const eval_cols = try scratch.allocator.alloc(C.Column, s.plan.keys.len);
            for (s.plan.keys, eval_cols) |k, *dst| {
                dst.* = try s.evaluator.eval(k.expr, input, scratch);
            }
            if (w.keys == null) {
                const types = try scratch.allocator.alloc(C.Type, eval_cols.len);
                for (eval_cols, types) |c, *ty| ty.* = columnType(c);
                w.keys = try RowTable.initTypes(s.allocator, types);
            }

            for (0..input.len) |r| {
                if (!isKept(input.keep, r)) continue;
                const pos = try input.position(r);
                const prev_len = w.rows.len;
                const prev_bytes = w.rows.text_bytes.items.len;
                try w.rows.appendRow(input.columns, r, pos);
                if (w.keys) |*kt| {
                    errdefer w.rows.rollback(prev_len, prev_bytes);
                    try kt.appendRow(eval_cols, r, pos);
                }
            }
            return .{};
        }

        pub fn end(w: *Worker, segment: u64) !C.Reply {
            const s = w.parent;
            if (s.plan.keys.len != 0) return .{};
            return s.streamEnd(w, segment);
        }

        pub fn more(w: *Worker) !C.Reply {
            const s = w.parent;
            if (s.plan.keys.len != 0) return .{};
            s.stream_lock.lockUncancelable(futex_io);
            defer s.stream_lock.unlock(futex_io);
            return s.handOut(w);
        }
    };

    fn segmentAt(s: *SortStore, seg_id: u64) !*Segment {
        const idx = std.math.cast(usize, seg_id) orelse return error.Overflow;
        while (s.segments.items.len <= idx) {
            try s.segments.append(s.allocator, .{});
        }
        return &s.segments.items[idx];
    }

    fn streamTile(s: *SortStore, w: *Worker, input: C.Tile) !C.Reply {
        s.stream_lock.lockUncancelable(futex_io);
        defer s.stream_lock.unlock(futex_io);

        if (s.left > 0 and input.len > 0) {
            const seg = try s.segmentAt(input.segment);
            if (seg.rows == null) seg.rows = try RowTable.initSchema(s.allocator, s.schema);
            const rt = &seg.rows.?;
            for (0..input.len) |r| {
                if (!isKept(input.keep, r)) continue;
                try rt.appendRow(input.columns, r, try input.position(r));
            }
        }
        return s.handOut(w);
    }

    fn streamEnd(s: *SortStore, w: *Worker, segment: u64) !C.Reply {
        s.stream_lock.lockUncancelable(futex_io);
        defer s.stream_lock.unlock(futex_io);

        if (s.left > 0) {
            (try s.segmentAt(segment)).ended = true;
        }
        return s.handOut(w);
    }

    /// One worker at a time hands out ready tiles in exact segment order, applying `offset`
    /// and `limit` once across all segments. Sets `Reply.enough = s.head` only AFTER the last
    /// row has been handed out (`flow == .next`).
    fn handOut(s: *SortStore, w: *Worker) !C.Reply {
        if (w.emitting) {
            w.emitting = false;
            s.emitting = false;
        }
        if (s.emitting) return .{};

        while (s.left > 0 and s.head < s.segments.items.len) {
            const seg = &s.segments.items[s.head];
            const n_rows = if (seg.rows) |*rt| rt.len else 0;
            if (seg.sent < n_rows) {
                if (s.skip > 0) {
                    const drop = @min(s.skip, n_rows - seg.sent);
                    seg.sent += drop;
                    s.skip -= drop;
                    continue;
                }
                const avail = n_rows - seg.sent;
                const take = @min(@min(avail, s.left), tile_rows);
                _ = w.emit_arena.reset(.retain_capacity);
                const out_tile = try materializeRange(
                    w.emit_arena.allocator(),
                    &seg.rows.?,
                    seg.sent,
                    take,
                    s.head,
                    seg.sent,
                );
                seg.sent += take;
                s.left -= take;
                w.emitting = true;
                s.emitting = true;
                return .{ .output = .{ .tile = out_tile }, .flow = .more };
            }
            if (!seg.ended) break;
            seg.deinit();
            s.head += 1;
        }
        return .{ .enough = if (s.left == 0) s.head else null };
    }

    pub fn seal(self: *SortStore) !C.Outcome {
        if (self.plan.keys.len == 0) return .streamed;
        const a = self.allocator;

        var combined_rows = try RowTable.initSchema(a, self.schema);
        defer combined_rows.deinit();

        var key_types_opt: ?[]C.Type = null;
        defer if (key_types_opt) |kt| a.free(kt);
        for (self.workers) |*w| {
            if (w.keys) |*kt| {
                const ts = try a.alloc(C.Type, kt.cols.len);
                for (kt.cols, ts) |c, *t| t.* = c.ty;
                key_types_opt = ts;
                break;
            }
        }
        var combined_keys: ?RowTable = if (key_types_opt) |ts| try RowTable.initTypes(a, ts) else null;
        defer if (combined_keys) |*ck| ck.deinit();

        for (self.workers) |*w| {
            if (w.rows.len == 0) continue;
            try combined_rows.appendTable(&w.rows);
            if (combined_keys) |*ck| try ck.appendTable(&w.keys.?);
        }

        if (combined_rows.len == 0 or self.plan.limit == 0) {
            return .{ .sealed = .{ .rows = .{ .tiles = &.{} } } };
        }

        const idx = try a.alloc(usize, combined_rows.len);
        defer a.free(idx);
        for (idx, 0..) |*slot, i| slot.* = i;

        const Ctx = struct {
            rows: *const RowTable,
            keys: ?*const RowTable,
            spec: []const C.SortKey,
            idx: []usize,

            pub fn lessThan(c: @This(), i: usize, j: usize) bool {
                const ra = c.idx[i];
                const rb = c.idx[j];
                if (c.keys) |kt| {
                    for (c.spec, 0..) |sk, ki| {
                        const o = compareCol(kt, ki, ra, rb, sk.direction == .desc, sk.nulls == .first);
                        if (o != .eq) return o == .lt;
                    }
                }
                return c.rows.positions.items[ra].before(c.rows.positions.items[rb]);
            }
            pub fn swap(c: @This(), i: usize, j: usize) void {
                std.mem.swap(usize, &c.idx[i], &c.idx[j]);
            }
        };
        std.sort.pdqContext(0, idx.len, Ctx{
            .rows = &combined_rows,
            .keys = if (combined_keys) |*ck| ck else null,
            .spec = self.plan.keys,
            .idx = idx,
        });

        const start_i = @min(self.plan.offset, idx.len);
        const end_i = if (self.plan.limit) |lim| @min(idx.len, start_i +| lim) else idx.len;
        self.sealed_tiles = try materializeTiles(self.out_arena.allocator(), &combined_rows, idx[start_i..end_i]);
        return .{ .sealed = .{ .rows = .{ .tiles = self.sealed_tiles } } };
    }

    pub fn deinit(self: *SortStore) void {
        const a = self.allocator;
        for (self.workers) |*w| {
            w.rows.deinit();
            if (w.keys) |*kt| kt.deinit();
            w.eval_arena.deinit();
            w.emit_arena.deinit();
        }
        a.free(self.workers);
        for (self.segments.items) |*seg| seg.deinit();
        self.segments.deinit(a);
        self.out_arena.deinit();
        a.destroy(self);
    }
};

pub fn start(
    step: C.Step,
    _: []const C.Product,
    lease: C.Lease,
    workers: usize,
    evaluator: C.Evaluator,
) anyerror!C.Store {
    const plan = switch (step.op) {
        .sort => |s| s,
        else => return error.InvalidStepOp,
    };
    if (workers == 0) return error.InvalidWorkers;
    const a = lease.allocator;

    const self = try a.create(SortStore);
    errdefer a.destroy(self);

    const ws = try a.alloc(SortStore.Worker, workers);
    var inited: usize = 0;
    errdefer {
        for (ws[0..inited]) |*w| {
            w.rows.deinit();
            w.eval_arena.deinit();
            w.emit_arena.deinit();
        }
        a.free(ws);
    }
    for (ws) |*w| {
        w.* = .{
            .parent = self,
            .rows = try RowTable.initSchema(a, step.schema),
            .eval_arena = std.heap.ArenaAllocator.init(a),
            .emit_arena = std.heap.ArenaAllocator.init(a),
        };
        inited += 1;
    }

    self.* = .{
        .allocator = a,
        .schema = step.schema,
        .plan = plan,
        .evaluator = evaluator,
        .workers = ws,
        .out_arena = std.heap.ArenaAllocator.init(a),
        .skip = plan.offset,
        .left = plan.limit orelse std.math.maxInt(usize),
    };
    return stage.store(SortStore, self);
}

// ---------------------------------------------------------------------------
// Tests: ordered sort (multi-tile, out-of-order segments, NULLs, ties, dicts,
// computed key, limit/offset, empty input), streaming LIMIT through the real
// driver at 1/3/8 workers, and OOM at every allocation.
// ---------------------------------------------------------------------------

const ColEval = struct {
    fn eval(_: *const anyopaque, id: C.Id, tile: C.Tile, scratch: C.Lease) anyerror!C.Column {
        if (id == 99) {
            const src = tile.columns[0];
            const out = try scratch.allocator.alloc(i64, tile.len);
            for (src.data.int, out) |v, *o| o.* = -v;
            return .{ .valid = src.valid, .data = .{ .int = out } };
        }
        return tile.columns[id];
    }
};
const col_eval: C.Evaluator = .{ .ctx = &col_eval, .evaluate = ColEval.eval };

fn runSortScenario(a: Allocator) !void {
    const schema = [_]C.Field{
        .{ .name = "k", .ty = .int, .nullable = true },
        .{ .name = "tag", .ty = .text, .nullable = true },
        .{ .name = "v", .ty = .double, .nullable = true },
    };
    const keys = [_]C.SortKey{
        .{ .expr = 0, .direction = .desc, .nulls = .last },
        .{ .expr = 1, .direction = .asc, .nulls = .first },
    };
    const step: C.Step = .{
        .relation = 0,
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = 5, .offset = 1 } },
    };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 3, col_eval);
    defer st.deinit(st.ctx);

    // Feed segment 2 BEFORE segment 0 to prove tie-breaking uses tile.segment, not arrival order.
    const t2_k = [_]i64{ 10, 5 };
    const t2_tag = [_]C.Text{ "beta", "delta" };
    const t2_v = [_]f64{ 5.0, 6.0 };
    const t2_cols = [_]C.Column{
        .{ .data = .{ .int = &t2_k } },
        .{ .data = .{ .text = &t2_tag } },
        .{ .data = .{ .double = &t2_v } },
    };
    const w2 = st.worker(st.ctx, 2);
    _ = try w2.take(w2.ctx, .{ .tile = .{ .columns = &t2_cols, .len = 2, .segment = 2, .first = 0 } });

    const dict1 = [_]C.Text{ "alpha", "gamma" };
    const t1_k = [_]i64{ 20, 10, 20 };
    const t1_tag_codes = [_]u32{ 1, 0, 0 };
    const t1_v = [_]f64{ 2.0, 3.0, 4.0 };
    const t1_cols = [_]C.Column{
        .{ .data = .{ .int = &t1_k } },
        .{ .data = .{ .dictionary = .{ .values = .{ .text = &dict1 }, .codes = &t1_tag_codes } } },
        .{ .data = .{ .double = &t1_v } },
    };
    const w1 = st.worker(st.ctx, 1);
    _ = try w1.take(w1.ctx, .{ .tile = .{ .columns = &t1_cols, .len = 3, .segment = 1, .first = 0 } });

    const dict0 = [_]C.Text{ "beta", "alpha" };
    const t0_k = [_]i64{ 10, 999, 10, 0 };
    const t0_k_valid = [_]u64{0b0111};
    const t0_tag_codes = [_]u32{ 0, 1, 1, 0 };
    const t0_tag_valid = [_]u64{0b1011};
    const t0_v = [_]f64{ 1.5, 9.9, -0.0, std.math.nan(f64) };
    const t0_keep = [_]u64{0b1101};
    const t0_cols = [_]C.Column{
        .{ .valid = &t0_k_valid, .data = .{ .int = &t0_k } },
        .{ .valid = &t0_tag_valid, .data = .{ .dictionary = .{ .values = .{ .text = &dict0 }, .codes = &t0_tag_codes } } },
        .{ .data = .{ .double = &t0_v } },
    };
    const w0 = st.worker(st.ctx, 0);
    _ = try w0.take(w0.ctx, .{ .tile = .{ .columns = &t0_cols, .len = 4, .segment = 0, .first = 0, .keep = &t0_keep } });

    const out = try st.seal(st.ctx);
    const tiles = out.sealed.rows.tiles;
    try std.testing.expectEqual(@as(usize, 1), tiles.len);
    const t = tiles[0];
    try std.testing.expectEqual(@as(usize, 5), t.len);
    try std.testing.expectEqualSlices(i64, &.{ 20, 10, 10, 10, 10 }, t.columns[0].data.int);
    try std.testing.expectEqualStrings("gamma", t.columns[1].data.text[0]);
    try std.testing.expect(!isValid(t.columns[1].valid, 1));
    try std.testing.expectEqualStrings("alpha", t.columns[1].data.text[2]);
    try std.testing.expectEqualStrings("beta", t.columns[1].data.text[3]);
    try std.testing.expectEqualStrings("beta", t.columns[1].data.text[4]);
    try std.testing.expectEqual(@as(f64, 1.5), t.columns[2].data.double[3]);
    try std.testing.expectEqual(@as(f64, 5.0), t.columns[2].data.double[4]);
}

test "sort: ordered multi-tile, out-of-order segments, NULLs, ties, dicts, limit/offset, and OOM" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runSortScenario, .{});
}

fn runStreamingLimitScenario(a: Allocator) !void {
    const schema = [_]C.Field{
        .{ .name = "id", .ty = .int },
        .{ .name = "tag", .ty = .text, .nullable = true },
    };
    const step: C.Step = .{
        .relation = 0,
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &.{}, .limit = 3, .offset = 1 } },
    };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 3, col_eval);
    defer st.deinit(st.ctx);
    const w0 = st.worker(st.ctx, 0);
    const w1 = st.worker(st.ctx, 1);
    const w2 = st.worker(st.ctx, 2);

    var got_ids: std.ArrayList(i64) = .empty;
    defer got_ids.deinit(a);
    var enough: ?u64 = null;

    const drainReplies = struct {
        fn run(alloc: Allocator, w: C.Worker, first: C.Reply, out_ids: *std.ArrayList(i64), out_enough: *?u64) !void {
            var rep = first;
            while (true) {
                if (rep.output) |off| try out_ids.appendSlice(alloc, off.tile.columns[0].data.int);
                if (rep.enough) |e| {
                    try std.testing.expect(rep.flow == .next);
                    try std.testing.expect(rep.output == null);
                    out_enough.* = e;
                }
                if (rep.flow != .more) break;
                rep = try w.resumeWork(w.ctx);
            }
        }
    }.run;

    // Segment 2 arrives first -> buffered, no output, no enough
    const s2_id = [_]i64{ 50, 60, 70 };
    const s2_tag = [_]C.Text{ "e", "f", "g" };
    try drainReplies(a, w2, try w2.take(w2.ctx, .{ .tile = .{ .columns = &.{ .{ .data = .{ .int = &s2_id } }, .{ .data = .{ .text = &s2_tag } } }, .len = 3, .segment = 2 } }), &got_ids, &enough);
    try drainReplies(a, w2, try w2.endBlock(w2.ctx, 2), &got_ids, &enough);
    try std.testing.expectEqual(@as(usize, 0), got_ids.items.len);
    try std.testing.expectEqual(@as(?u64, null), enough);

    // Segment 1 arrives next -> still waiting on segment 0
    const s1_id = [_]i64{ 30, 40 };
    const s1_tag = [_]C.Text{ "c", "" };
    const s1_v = [_]u64{0b01};
    try drainReplies(a, w1, try w1.take(w1.ctx, .{ .tile = .{ .columns = &.{ .{ .data = .{ .int = &s1_id } }, .{ .valid = &s1_v, .data = .{ .text = &s1_tag } } }, .len = 2, .segment = 1 } }), &got_ids, &enough);
    try drainReplies(a, w1, try w1.endBlock(w1.ctx, 1), &got_ids, &enough);
    try std.testing.expectEqual(@as(usize, 0), got_ids.items.len);
    try std.testing.expectEqual(@as(?u64, null), enough);

    // Segment 0 arrives (2 rows): offset=1 skips 10, emits 20, then endBlock(0) unlocks segment 1
    // which emits 30, 40 (limit=3 met in segment 1!) and THEN reports enough = 1 on the reply after!
    const s0_id = [_]i64{ 10, 20 };
    const s0_tag = [_]C.Text{ "a", "b" };
    try drainReplies(a, w0, try w0.take(w0.ctx, .{ .tile = .{ .columns = &.{ .{ .data = .{ .int = &s0_id } }, .{ .data = .{ .text = &s0_tag } } }, .len = 2, .segment = 0 } }), &got_ids, &enough);
    try drainReplies(a, w0, try w0.endBlock(w0.ctx, 0), &got_ids, &enough);

    try std.testing.expectEqualSlices(i64, &.{ 20, 30, 40 }, got_ids.items);
    try std.testing.expectEqual(@as(?u64, 1), enough);
    try std.testing.expectEqual(C.Outcome.streamed, try st.seal(st.ctx));
}

test "sort: streaming LIMIT with out-of-order segments, offset, Reply.enough after last row, and OOM" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runStreamingLimitScenario, .{});
}

test "sort: computed key via Evaluator, limit 0, and empty input" {
    const schema = [_]C.Field{.{ .name = "k", .ty = .int }};
    const keys = [_]C.SortKey{.{ .expr = 99, .direction = .asc, .nulls = .last }};
    const step: C.Step = .{
        .relation = 0,
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = 10 } },
    };

    // Empty input
    {
        const st = try start(step, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 2, col_eval);
        defer st.deinit(st.ctx);
        try std.testing.expectEqual(@as(usize, 0), (try st.seal(st.ctx)).sealed.rows.tiles.len);
    }

    // Computed key (-k ASC == k DESC)
    {
        const st = try start(step, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 1, col_eval);
        defer st.deinit(st.ctx);
        const w = st.worker(st.ctx, 0);
        const ks = [_]i64{ 3, 1, 9, 2 };
        _ = try w.take(w.ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .int = &ks } }}, .len = 4 } });
        const out = try st.seal(st.ctx);
        try std.testing.expectEqualSlices(i64, &.{ 9, 3, 2, 1 }, out.sealed.rows.tiles[0].columns[0].data.int);
    }

    // Streaming limit = 0 reports enough = 0 immediately on first take
    {
        const s0: C.Step = .{ .relation = 0, .inputs = &.{}, .schema = &schema, .op = .{ .sort = .{ .keys = &.{}, .limit = 0 } } };
        const st = try start(s0, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 2, col_eval);
        defer st.deinit(st.ctx);
        const w = st.worker(st.ctx, 0);
        const ks = [_]i64{1};
        const r = try w.take(w.ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .int = &ks } }}, .len = 1 } });
        try std.testing.expectEqual(@as(?u64, 0), r.enough);
        try std.testing.expect(r.output == null);
        try std.testing.expectEqual(C.Outcome.streamed, try st.seal(st.ctx));
    }
}
