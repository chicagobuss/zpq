//! The two steps of a join: one collects the rows of one side by key, the other looks the other side's rows up.
//!
//! INNER, LEFT, SEMI, ANTI and SQL's NOT IN, each with the rest of its ON condition where there is one. That
//! rest is evaluated for each pair of rows before a LEFT JOIN decides that a row found no partner. A row's
//! partners come out in the order the other side was read in, whatever the number of workers.
//!
//! Where no row can find two, the tile itself goes on: `keep` leaves out the rows that aren't wanted, and what the
//! others found stands beside them. Nothing of the tile is copied, and codes stay codes. Otherwise the pairs come out
//! in tiles of their own, and while there are more of them the step answers `more` and is called again.
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const R = @import("rows.zig");
const JoinIndex = @import("join_table.zig").JoinIndex;
const KeyIndex = @import("key_index.zig").KeyIndex;
const Finder = @import("join_find.zig").Finder;
const Hits = @import("join_find.zig").Hits;
const Bits = @import("join_keep.zig").Bits;
const mark = @import("../shapes.zig").mark;
const K = @import("keys.zig");
const Found = K.Rows.Found;
const Scratch = @import("../../core/scratch.zig").Scratch;
const Allocator = std.mem.Allocator;

const default_out_cap: usize = R.block;

/// How many hits ahead of its use a loop asks for a key's rows.
const ahead = 16;

comptime {
    _ = @as(C.Start, startBuild);
    _ = @as(C.Start, startProbe);
}

fn hasKept(t: C.Tile) bool {
    if (t.keep.len == 0) return t.len > 0;
    for (0..t.len) |r| if (R.valid(t.keep, r)) return true;
    return false;
}

fn gatherRows(alloc: Allocator, src: []const C.Column, idx: []const usize, dst: []C.Column) !void {
    const n = idx.len;
    var any_null = false;
    for (src) |col| if (col.valid.len > 0) {
        any_null = true;
        break;
    };
    for (src, dst) |col, *out| {
        const valid_bits: []u64 = if (any_null) try alloc.alloc(u64, (n + 63) / 64) else &.{};
        if (any_null) @memset(valid_bits, 0);
        switch (col.data) {
            .int => {
                const buf = try alloc.alloc(i64, n);
                const vals = col.data.int;
                for (idx, 0..) |r, i| {
                    if (!any_null or R.valid(col.valid, r)) {
                        buf[i] = vals[r];
                        if (any_null) valid_bits[i >> 6] |= @as(u64, 1) << @truncate(i);
                    } else buf[i] = 0;
                }
                out.* = .{ .valid = valid_bits, .data = .{ .int = buf } };
            },
            else => {
                const opt = try alloc.alloc(?usize, n);
                defer alloc.free(opt);
                for (idx, opt) |r, *o| o.* = r;
                var one = [_]C.Column{undefined};
                try gatherOpt(alloc, &.{col}, opt, one[0..]);
                out.* = one[0];
            },
        }
    }
}

fn gatherOpt(alloc: Allocator, src: []const C.Column, idx: []const ?usize, dst: []C.Column) !void {
    var plain = true;
    for (src) |col| {
        switch (col.data) {
            .boolean, .int, .wide, .double, .bytes => {},
            else => plain = false,
        }
    }
    if (!plain) {
        const tile = try R.gather(alloc, .{ .columns = src }, .{ .opt = idx }, .{ .copy_text = false });
        @memcpy(dst, tile.columns);
        return;
    }
    const n = idx.len;
    var any_null = false;
    for (idx) |row| {
        if (row == null) {
            any_null = true;
            break;
        }
    }
    if (!any_null) {
        for (src) |col| if (col.valid.len > 0) {
            any_null = true;
            break;
        };
    }
    for (src, dst) |col, *out| {
        const valid_bits: []u64 = if (any_null) try alloc.alloc(u64, (n + 63) / 64) else &.{};
        if (any_null) @memset(valid_bits, 0);
        switch (col.data) {
            .boolean => {
                const buf = try alloc.alloc(bool, n);
                for (idx, 0..) |row, i| {
                    if (row) |r| {
                        if (R.valid(col.valid, r)) {
                            buf[i] = col.data.boolean[r];
                            if (any_null) valid_bits[i >> 6] |= @as(u64, 1) << @truncate(i);
                        } else buf[i] = false;
                    } else buf[i] = false;
                }
                out.* = .{ .valid = valid_bits, .data = .{ .boolean = buf } };
            },
            .int => {
                const buf = try alloc.alloc(i64, n);
                for (idx, 0..) |row, i| {
                    if (row) |r| {
                        if (R.valid(col.valid, r)) {
                            buf[i] = col.data.int[r];
                            if (any_null) valid_bits[i >> 6] |= @as(u64, 1) << @truncate(i);
                        } else buf[i] = 0;
                    } else buf[i] = 0;
                }
                out.* = .{ .valid = valid_bits, .data = .{ .int = buf } };
            },
            .wide => {
                const buf = try alloc.alloc(i128, n);
                for (idx, 0..) |row, i| {
                    if (row) |r| {
                        if (R.valid(col.valid, r)) {
                            buf[i] = col.data.wide[r];
                            if (any_null) valid_bits[i >> 6] |= @as(u64, 1) << @truncate(i);
                        } else buf[i] = 0;
                    } else buf[i] = 0;
                }
                out.* = .{ .valid = valid_bits, .data = .{ .wide = buf } };
            },
            .double => {
                const buf = try alloc.alloc(f64, n);
                for (idx, 0..) |row, i| {
                    if (row) |r| {
                        if (R.valid(col.valid, r)) {
                            buf[i] = col.data.double[r];
                            if (any_null) valid_bits[i >> 6] |= @as(u64, 1) << @truncate(i);
                        } else buf[i] = 0;
                    } else buf[i] = 0;
                }
                out.* = .{ .valid = valid_bits, .data = .{ .double = buf } };
            },
            .bytes => {
                const buf = try alloc.alloc(C.Text, n);
                for (idx, 0..) |row, i| {
                    if (row) |r| {
                        if (R.valid(col.valid, r)) {
                            buf[i] = col.data.bytes[r];
                            if (any_null) valid_bits[i >> 6] |= @as(u64, 1) << @truncate(i);
                        } else buf[i] = "";
                    } else buf[i] = "";
                }
                out.* = .{ .valid = valid_bits, .data = .{ .bytes = buf } };
            },
            else => unreachable,
        }
    }
}

fn residualTrue(col: C.Column, row: usize) error{ExpectedBooleanColumn}!bool {
    if (R.columnType(col) != .boolean) return error.ExpectedBooleanColumn;
    const v = R.value(col, row) orelse return false;
    return v.boolean;
}

// ---------------------------------------------------------------------------
// Build step
// ---------------------------------------------------------------------------

const Run = struct {
    worker: usize,
    start: usize,
    len: usize,
    first: C.Position,
};

const ConcatFrom = enum { payload, keys };

/// Output buffers for one concatenated tile. Filled on worker 0, then copied
/// by every drain worker over disjoint 64-row ranges.
const ConcatHold = struct {
    bools: [][]bool = &.{},
    ints: [][]i64 = &.{},
    wides: [][]i128 = &.{},
    doubles: [][]f64 = &.{},
    texts: [][]C.Text = &.{},
    valid_mut: [][]u64 = &.{},
    text_blobs: [][]u8 = &.{},
    any_null: []bool = &.{},
    run_out: []usize = &.{},
    run_text: []usize = &.{},
    ncols: usize = 0,
};

/// Column store for collected join rows. Plain tiles are copied a column at a
/// time; kept, dictionary, and text tiles still decode row by row.
const HeldCols = struct {
    allocator: Allocator,
    cols: []HeldCol,
    text_bytes: std.ArrayList(u8) = .empty,
    len: usize = 0,

    const HeldCol = struct {
        ty: C.Lane,
        nulls: R.NullBits = .{},
        boolean: std.ArrayList(bool) = .empty,
        int: std.ArrayList(i64) = .empty,
        wide: std.ArrayList(i128) = .empty,
        double: std.ArrayList(f64) = .empty,
        bytes: std.ArrayList(Span) = .empty,

        const Span = struct { start: usize, len: usize };
    };

    fn initSlots(alloc: Allocator, schema: C.Schema, slots: []const usize) !HeldCols {
        const cols = try alloc.alloc(HeldCol, slots.len);
        for (slots, cols) |slot, *c| c.* = .{ .ty = schema[slot].lane() };
        return .{ .allocator = alloc, .cols = cols };
    }

    fn initColumns(alloc: Allocator, columns: []const C.Column) !HeldCols {
        const cols = try alloc.alloc(HeldCol, columns.len);
        for (columns, cols) |src, *c| c.* = .{ .ty = R.columnType(src) };
        return .{ .allocator = alloc, .cols = cols };
    }

    fn deinit(self: *HeldCols) void {
        self.release();
        if (self.cols.len > 0) self.allocator.free(self.cols);
        self.* = undefined;
    }

    /// Give back all rows.
    fn release(self: *HeldCols) void {
        for (self.cols) |*c| {
            c.nulls.deinit(self.allocator);
            c.boolean.clearAndFree(self.allocator);
            c.int.clearAndFree(self.allocator);
            c.wide.clearAndFree(self.allocator);
            c.double.clearAndFree(self.allocator);
            c.bytes.clearAndFree(self.allocator);
        }
        self.text_bytes.clearAndFree(self.allocator);
        self.len = 0;
    }

    fn value(self: *const HeldCols, col_idx: usize, row: usize) ?R.Value {
        const col = &self.cols[col_idx];
        if (!col.nulls.isValidAt(row)) return null;
        return switch (col.ty) {
            .boolean => .{ .boolean = col.boolean.items[row] },
            .int => .{ .int = col.int.items[row] },
            .wide => .{ .wide = col.wide.items[row] },
            .double => .{ .double = col.double.items[row] },
            .bytes => blk: {
                const sp = col.bytes.items[row];
                break :blk .{ .bytes = self.text_bytes.items[sp.start .. sp.start + sp.len] };
            },
        };
    }

    fn appendTile(self: *HeldCols, columns: []const C.Column, tile: C.Tile) !usize {
        if (columns.len != self.cols.len) return error.SchemaMismatch;
        for (self.cols, columns) |dst, src| {
            if (dst.ty != R.columnType(src)) return error.SchemaMismatch;
        }
        var kept: usize = 0;
        if (tile.keep.len == 0) {
            kept = tile.len;
        } else {
            for (0..tile.len) |r| if (R.valid(tile.keep, r)) {
                kept += 1;
            };
        }
        if (kept == 0) return 0;

        const start = self.len;
        errdefer self.shrink(start);

        const plain = tile.keep.len == 0 and allPlain(columns);
        if (plain) {
            try self.appendPlain(columns, kept);
        } else {
            try self.appendDecoded(columns, tile);
        }
        self.len += kept;
        return kept;
    }

    fn allPlain(columns: []const C.Column) bool {
        for (columns) |col| switch (col.data) {
            .boolean, .int, .wide, .double => {},
            else => return false,
        };
        return true;
    }

    fn appendPlain(self: *HeldCols, columns: []const C.Column, kept: usize) !void {
        const alloc = self.allocator;
        for (self.cols, columns) |*dst, src| {
            switch (dst.ty) {
                .bytes => unreachable,
                inline else => |lane| {
                    const list = &@field(dst, @tagName(lane));
                    try R.reserve(list, alloc, kept);
                    list.appendSliceAssumeCapacity(@field(src.data, @tagName(lane))[0..kept]);
                },
            }
            try dst.nulls.appendValid(alloc, self.len, src.valid, kept);
        }
    }

    fn appendDecoded(self: *HeldCols, columns: []const C.Column, tile: C.Tile) !void {
        const alloc = self.allocator;
        for (0..tile.len) |r| {
            if (!R.valid(tile.keep, r)) continue;
            const dst_row = self.len;
            for (self.cols, columns) |*dst, src| {
                if (R.value(src, r)) |v| {
                    try dst.nulls.markPresent(alloc, dst_row);
                    switch (v) {
                        .boolean => |b| try dst.boolean.append(alloc, b),
                        .int => |x| try dst.int.append(alloc, x),
                        .wide => |x| try dst.wide.append(alloc, x),
                        .double => |x| try dst.double.append(alloc, x),
                        .bytes => |s| {
                            const off = self.text_bytes.items.len;
                            try self.text_bytes.appendSlice(alloc, s);
                            try dst.bytes.append(alloc, .{ .start = off, .len = s.len });
                        },
                    }
                } else {
                    try dst.nulls.markNull(alloc, dst_row);
                    switch (dst.ty) {
                        .boolean => try dst.boolean.append(alloc, false),
                        .int => try dst.int.append(alloc, 0),
                        .wide => try dst.wide.append(alloc, 0),
                        .double => try dst.double.append(alloc, 0),
                        .bytes => try dst.bytes.append(alloc, .{ .start = 0, .len = 0 }),
                    }
                }
            }
            self.len += 1;
        }
        // appendDecoded updates len per row; caller also adds kept. Undo that.
        self.len -= keptCount(tile);
    }

    fn keptCount(tile: C.Tile) usize {
        if (tile.keep.len == 0) return tile.len;
        var n: usize = 0;
        for (0..tile.len) |r| if (R.valid(tile.keep, r)) {
            n += 1;
        };
        return n;
    }

    fn shrink(self: *HeldCols, n: usize) void {
        self.len = n;
        for (self.cols) |*c| {
            c.boolean.items.len = @min(c.boolean.items.len, n);
            c.int.items.len = @min(c.int.items.len, n);
            c.wide.items.len = @min(c.wide.items.len, n);
            c.double.items.len = @min(c.double.items.len, n);
            c.bytes.items.len = @min(c.bytes.items.len, n);
            c.nulls.shrink(n);
        }
    }
};

const BuildStore = struct {
    const Reply = stage.Reply(@This());
    alloc: Allocator,
    lease_bytes: usize,
    evaluator: C.Evaluator,
    schema: C.Schema,
    /// The columns of `schema` that are held. None if only the keys are wanted.
    holds: []const usize,
    keys: []const C.ProgramId,
    /// For each key the held column that it is.
    key_slots: []const ?usize,
    /// The keys that are no column of the rows, so they are kept beside them.
    computed: []const C.ProgramId,
    workers: []Worker,
    wants: KeyIndex.Wants,
    index: union(enum) { not_yet, keys: KeyIndex, matches: *JoinIndex } = .not_yet,
    /// Whether the index is filled, and whether it can be handed out.
    filled: bool = false,
    finished: bool = false,
    tile_arena: std.heap.ArenaAllocator,
    payload_tile: C.Tile = .{ .columns = &.{}, .len = 0 },
    key_tile: C.Tile = .{ .columns = &.{}, .len = 0 },
    runs: []Run = &.{},
    nrows: usize = 0,
    payload_hold: ConcatHold = .{},
    keys_hold: ConcatHold = .{},

    pub const Worker = struct {
        store: *BuildStore,
        n: usize,
        payload: HeldCols,
        /// By `computed`.
        keys: ?HeldCols = null,
        runs: std.ArrayList(Run) = .empty,
        drains: usize = 0,
        /// Of the rows it brought into one tile, if their only key is a whole number.
        bounds: K.Bounds = .{},
        eval_memory: Scratch,

        fn init(store: *BuildStore, n: usize, workers: usize) !Worker {
            return .{
                .store = store,
                .n = n,
                .payload = try HeldCols.initSlots(store.alloc, store.schema, store.holds),
                .eval_memory = .of(store.alloc, store.lease_bytes, workers),
            };
        }

        fn deinit(w: *Worker) void {
            w.payload.deinit();
            if (w.keys) |*k| k.deinit();
            w.runs.deinit(w.store.alloc);
            w.eval_memory.deinit();
        }

        pub fn tile(w: *Worker, t: C.Tile) !Reply {
            const store = w.store;
            if (t.columns.len != store.schema.len) return error.SchemaMismatch;
            for (t.columns, store.schema) |col, field| {
                if (R.columnType(col) != field.lane()) return error.SchemaMismatch;
            }
            if (!hasKept(t)) return .{};

            w.eval_memory.clear();
            const scratch: C.Lease = .{
                .allocator = w.eval_memory.allocator(),
                .bytes = store.lease_bytes,
            };
            const key_cols = try scratch.allocator.alloc(C.Column, store.computed.len);
            for (store.computed, key_cols) |kid, *dst| {
                dst.* = try store.evaluator.eval(kid, t, scratch);
            }
            if (w.keys == null and key_cols.len > 0) w.keys = try HeldCols.initColumns(store.alloc, key_cols);

            const prev_len = w.payload.len;
            const held = try scratch.allocator.alloc(C.Column, store.holds.len);
            for (store.holds, held) |slot, *column| column.* = t.columns[slot];
            const added = try w.payload.appendTile(held, t);
            if (w.keys) |*ks| {
                _ = ks.appendTile(key_cols, t) catch |err| {
                    return if (err == error.SchemaMismatch) error.KeyTypeMismatch else err;
                };
            }
            if (added == 0) return .{};
            // A worker reads a segment alone, so what it keeps of one is a single run, however long the tiles are.
            const runs = w.runs.items;
            if (runs.len > 0 and runs[runs.len - 1].first.segment == t.segment) {
                runs[runs.len - 1].len += added;
                return .{};
            }
            var first_lane: usize = 0;
            if (t.keep.len > 0) {
                while (first_lane < t.len and !R.valid(t.keep, first_lane)) first_lane += 1;
            }
            try w.runs.append(store.alloc, .{
                .worker = w.n,
                .start = prev_len,
                .len = added,
                .first = try t.position(first_lane),
            });
            return .{};
        }

        /// All workers' rows are in one tile by now. Keeping them here too would take the same memory again for as long
        /// as the other side is read.
        fn release(w: *Worker) void {
            w.payload.release();
            if (w.keys) |*keys| keys.release();
        }

        /// Each worker counts its own rounds. A shared count could move on while others are still in the round before.
        pub fn drain(w: *Worker) !C.Drained {
            const s = w.store;
            const round = w.drains;
            w.drains += 1;
            if (round > 0 and s.filled) return .done;
            const again = try s.oneRound(round, .{ .n = w.n, .of = s.workers.len });
            // How many rows there are only the first worker knows yet.
            if (round == 0 and w.n == 0 and s.workers.len > 1 and (!K.whole_words or s.nrows <= few_rows)) try s.fillAlone(1);
            return if (again) .again else .done;
        }
    };

    /// So few rows are done before other workers would have started.
    const few_rows = 1 << 14;

    /// All rows go into one tile, in the order of the input, and then into the index. True if there is another round.
    fn oneRound(s: *BuildStore, round: usize, share: K.Share) !bool {
        switch (round) {
            0 => if (share.n == 0) try s.allocBuild(),
            1 => s.copyBuild(share),
            2 => {
                var n = share.n;
                while (n < s.workers.len) : (n += share.of) s.workers[n].release();
                if (share.n == 0) try s.makeIndex();
            },
            else => return switch (s.index) {
                .not_yet => unreachable,
                .keys => |*index| index.fill(round - 3, share),
                .matches => |index| index.fill(round - 3, share),
            },
        }
        return true;
    }

    /// All rounds from one on, by one worker.
    fn fillAlone(s: *BuildStore, from: usize) !void {
        var round = from;
        while (try s.oneRound(round, .{ .n = 0, .of = 1 })) round += 1;
        s.filled = true;
    }

    fn allocBuild(s: *BuildStore) !void {
        const alloc = s.alloc;
        const tiles = s.tile_arena.allocator();

        var nruns: usize = 0;
        var nrows: usize = 0;
        for (s.workers) |*w| {
            nruns += w.runs.items.len;
            nrows += w.payload.len;
        }
        const runs = try alloc.alloc(Run, nruns);
        var ri: usize = 0;
        for (s.workers) |*w| {
            for (w.runs.items) |run| {
                runs[ri] = run;
                ri += 1;
            }
        }
        std.mem.sort(Run, runs, {}, struct {
            fn lessThan(_: void, a: Run, b: Run) bool {
                return a.first.before(b.first);
            }
        }.lessThan);

        s.runs = runs;
        s.nrows = nrows;
        if (nrows == 0) {
            s.payload_tile = try emptyTile(tiles, s.schema);
            s.key_tile = .{ .columns = &.{}, .len = 0 };
        } else {
            const held = try allocConcat(tiles, s.workers, runs, nrows, .payload, &s.payload_hold);
            const columns = try tiles.alloc(C.Column, s.schema.len);
            @memset(columns, .{ .data = .omitted });
            for (s.holds, held.columns) |slot, column| columns[slot] = column;
            s.payload_tile = .{ .columns = columns, .len = nrows };
            const computed: []const C.Column = if (s.computed.len == 0) &.{} else //
                (try allocConcat(tiles, s.workers, runs, nrows, .keys, &s.keys_hold)).columns;
            const keys = try tiles.alloc(C.Column, s.keys.len);
            var next: usize = 0;
            for (s.key_slots, keys) |slot, *key| if (slot) |column| {
                key.* = s.payload_tile.columns[column];
            } else {
                key.* = computed[next];
                next += 1;
            };
            s.key_tile = .{ .columns = keys, .len = nrows };
        }
        for (s.workers) |*w| w.eval_memory.release();
    }

    fn copyBuild(s: *BuildStore, share: K.Share) void {
        const begin, const end = share.part(s.nrows);
        if (begin == end) return;
        copyConcatRange(s.workers, s.runs, &s.payload_hold, begin, end, .payload);
        if (s.computed.len > 0) copyConcatRange(s.workers, s.runs, &s.keys_hold, begin, end, .keys);
        if (s.wholeKeys()) |key| s.workers[share.n].bounds = .of(key.data.int, key.valid, begin, end);
    }

    /// The key's column, if there is only one and it is a whole number.
    fn wholeKeys(s: *const BuildStore) ?C.Column {
        const keys = s.key_tile.columns;
        return if (keys.len == 1 and keys[0].data == .int) keys[0] else null;
    }

    fn makeIndex(s: *BuildStore) !void {
        var all: K.Bounds = .{};
        for (s.workers) |*w| all = all.with(w.bounds);
        const bounds = if (s.wholeKeys() != null) all else null;
        const keys = s.key_tile.columns;
        // Each is made before `index` says that it is there. With `try` inside of the union it would say so first, and
        // `deinit` would release what memory had run out for.
        switch (s.wants) {
            .keys => {
                const index: KeyIndex = try .init(s.alloc, keys, s.nrows, bounds, .keys, s.workers.len);
                s.index = .{ .keys = index };
            },
            .numbers => {
                const index: *JoinIndex = try .create(s.alloc, s.schema, s.payload_tile, keys, bounds, s.workers.len);
                s.index = .{ .matches = index };
            },
        }
    }

    pub fn seal(s: *BuildStore) !C.Outcome {
        const first = !s.finished;
        if (first and s.workers[0].drains == 0) try s.fillAlone(0);
        s.finished = true;
        switch (s.index) {
            .not_yet => unreachable,
            .keys => |*index| {
                if (first) try index.finish(&.{});
                return .{ .sealed = .{ .keys = index.sealed() } };
            },
            .matches => |index| {
                if (first) try index.finish();
                return .{ .sealed = .{ .matches = index.sealed() } };
            },
        }
    }

    pub fn deinit(s: *BuildStore) void {
        switch (s.index) {
            .not_yet => {},
            inline .keys, .matches => |*index| index.*.deinit(),
        }
        if (s.runs.len > 0) s.alloc.free(s.runs);
        s.tile_arena.deinit();
        for (s.workers) |*w| w.deinit();
        if (s.workers.len > 0) s.alloc.free(s.workers);
        s.alloc.destroy(s);
    }
};

fn heldOf(workers: []BuildStore.Worker, run: Run, from: ConcatFrom) !*const HeldCols {
    return switch (from) {
        .payload => &workers[run.worker].payload,
        .keys => &workers[run.worker].keys.?,
    };
}

fn allocConcat(alloc: Allocator, workers: []BuildStore.Worker, runs: []const Run, nrows: usize, from: ConcatFrom, hold: *ConcatHold) !C.Tile {
    const sample = try heldOf(workers, runs[0], from);
    const ncols = sample.cols.len;
    const cols = try alloc.alloc(C.Column, ncols);
    hold.ncols = ncols;
    hold.valid_mut = try alloc.alloc([]u64, ncols);
    hold.any_null = try alloc.alloc(bool, ncols);
    @memset(hold.any_null, false);
    var text_lens = try alloc.alloc(usize, ncols);
    @memset(text_lens, 0);

    hold.run_out = try alloc.alloc(usize, runs.len + 1);
    hold.run_text = try alloc.alloc(usize, runs.len * ncols);
    var out_row: usize = 0;
    var text_used = try alloc.alloc(usize, ncols);
    @memset(text_used, 0);
    for (runs, 0..) |run, ri| {
        hold.run_out[ri] = out_row;
        const set = try heldOf(workers, run, from);
        for (set.cols, 0..) |*col, ci| {
            hold.run_text[ri * ncols + ci] = text_used[ci];
            if (col.nulls.has_null) hold.any_null[ci] = true;
            if (col.ty == .bytes) {
                for (col.bytes.items[run.start..][0..run.len]) |sp| {
                    text_lens[ci] += sp.len;
                    text_used[ci] += sp.len;
                }
            }
        }
        out_row += run.len;
    }
    hold.run_out[runs.len] = out_row;

    hold.bools = try alloc.alloc([]bool, ncols);
    hold.ints = try alloc.alloc([]i64, ncols);
    hold.wides = try alloc.alloc([]i128, ncols);
    hold.doubles = try alloc.alloc([]f64, ncols);
    hold.texts = try alloc.alloc([]C.Text, ncols);
    hold.text_blobs = try alloc.alloc([]u8, ncols);

    for (sample.cols, cols, 0..) |*src, *dst, ci| {
        hold.valid_mut[ci] = if (hold.any_null[ci]) try alloc.alloc(u64, (nrows + 63) / 64) else &.{};
        if (hold.any_null[ci]) @memset(hold.valid_mut[ci], 0);
        hold.bools[ci] = &.{};
        hold.ints[ci] = &.{};
        hold.wides[ci] = &.{};
        hold.doubles[ci] = &.{};
        hold.texts[ci] = &.{};
        dst.valid = hold.valid_mut[ci];
        dst.data = switch (src.ty) {
            .boolean => blk: {
                hold.bools[ci] = try alloc.alloc(bool, nrows);
                break :blk .{ .boolean = hold.bools[ci] };
            },
            .int => blk: {
                hold.ints[ci] = try alloc.alloc(i64, nrows);
                break :blk .{ .int = hold.ints[ci] };
            },
            .wide => blk: {
                hold.wides[ci] = try alloc.alloc(i128, nrows);
                break :blk .{ .wide = hold.wides[ci] };
            },
            .double => blk: {
                hold.doubles[ci] = try alloc.alloc(f64, nrows);
                break :blk .{ .double = hold.doubles[ci] };
            },
            .bytes => blk: {
                hold.texts[ci] = try alloc.alloc(C.Text, nrows);
                break :blk .{ .bytes = hold.texts[ci] };
            },
        };
        hold.text_blobs[ci] = if (src.ty == .bytes and text_lens[ci] > 0) try alloc.alloc(u8, text_lens[ci]) else &.{};
    }
    return .{ .columns = cols, .len = nrows };
}

fn copyConcatRange(workers: []BuildStore.Worker, runs: []const Run, hold: *const ConcatHold, begin: usize, end: usize, from: ConcatFrom) void {
    const ncols = hold.ncols;
    for (runs, 0..) |run, ri| {
        const run_begin = hold.run_out[ri];
        const run_end = hold.run_out[ri + 1];
        if (run_end <= begin) continue;
        if (run_begin >= end) break;
        const set = heldOf(workers, run, from) catch return;
        const skip = if (begin > run_begin) begin - run_begin else 0;
        const stop = if (end < run_end) end - run_begin else run.len;
        const n = stop - skip;
        const out_row = run_begin + skip;
        const s0 = run.start + skip;
        for (set.cols, 0..) |*src, ci| {
            switch (src.ty) {
                .boolean => @memcpy(hold.bools[ci][out_row..][0..n], src.boolean.items[s0..][0..n]),
                .int => @memcpy(hold.ints[ci][out_row..][0..n], src.int.items[s0..][0..n]),
                .wide => @memcpy(hold.wides[ci][out_row..][0..n], src.wide.items[s0..][0..n]),
                .double => @memcpy(hold.doubles[ci][out_row..][0..n], src.double.items[s0..][0..n]),
                .bytes => {
                    var text_at = hold.run_text[ri * ncols + ci];
                    for (src.bytes.items[run.start..][0..skip]) |sp| text_at += sp.len;
                    for (src.bytes.items[s0..][0..n], 0..) |sp, i| {
                        if (sp.len == 0) {
                            hold.texts[ci][out_row + i] = "";
                        } else {
                            const slice = set.text_bytes.items[sp.start .. sp.start + sp.len];
                            const dst_bytes = hold.text_blobs[ci][text_at..][0..sp.len];
                            @memcpy(dst_bytes, slice);
                            hold.texts[ci][out_row + i] = dst_bytes;
                            text_at += sp.len;
                        }
                    }
                },
            }
            if (hold.any_null[ci]) {
                for (0..n) |i| {
                    if (set.value(ci, s0 + i) != null) {
                        const bit = out_row + i;
                        hold.valid_mut[ci][bit >> 6] |= @as(u64, 1) << @truncate(bit);
                    }
                }
            }
        }
    }
}

fn emptyTile(alloc: Allocator, schema: C.Schema) !C.Tile {
    const cols = try alloc.alloc(C.Column, schema.len);
    for (schema, cols) |field, *col| {
        col.* = .{
            .data = switch (field.lane()) {
                .boolean => .{ .boolean = &.{} },
                .int => .{ .int = &.{} },
                .wide => .{ .wide = &.{} },
                .double => .{ .double = &.{} },
                .bytes => .{ .bytes = &.{} },
            },
        };
    }
    return .{ .columns = cols, .len = 0 };
}

pub fn startBuild(
    step: C.Step,
    _: []const C.Product,
    lease: C.Lease,
    workers: usize,
    evaluator: C.Evaluator,
) anyerror!C.RunningStep {
    const wants: KeyIndex.Wants, const keys = switch (step.op) {
        .keys => |plan| .{ .keys, plan.keys },
        .build => |plan| .{ .numbers, plan.keys },
        else => return error.UnexpectedStepOp,
    };
    if (workers == 0) return error.ZeroWorkers;
    if (keys.len == 0) return error.EmptyJoinKeys;

    const alloc = lease.allocator;
    const store = try alloc.create(BuildStore);
    errdefer alloc.destroy(store);
    store.* = .{
        .alloc = alloc,
        .lease_bytes = lease.bytes,
        .evaluator = evaluator,
        .schema = step.schema,
        .holds = if (wants == .keys) &.{} else step.op.build.holds,
        .keys = keys,
        .key_slots = &.{},
        .computed = &.{},
        .wants = wants,
        .workers = &.{},
        .tile_arena = .init(alloc),
    };
    errdefer store.tile_arena.deinit();
    const arena = store.tile_arena.allocator();
    store.key_slots = if (wants == .numbers) step.op.build.key_slots else none: {
        const slots = try arena.alloc(?usize, keys.len);
        @memset(slots, null);
        break :none slots;
    };
    std.debug.assert(store.key_slots.len == keys.len);
    for (store.key_slots) |slot| std.debug.assert(slot == null or std.mem.indexOfScalar(usize, store.holds, slot.?) != null);
    var computed: std.ArrayList(C.ProgramId) = .empty;
    for (keys, store.key_slots) |key, slot| if (slot == null) try computed.append(arena, key);
    store.computed = computed.items;
    store.workers = try alloc.alloc(BuildStore.Worker, workers);
    var built: usize = 0;
    errdefer {
        for (store.workers[0..built]) |*w| w.deinit();
        alloc.free(store.workers);
    }
    for (store.workers, 0..) |*w, n| {
        w.* = try BuildStore.Worker.init(store, n, workers);
        built += 1;
    }
    return stage.running(BuildStore, store);
}

// ---------------------------------------------------------------------------
// Probe step
// ---------------------------------------------------------------------------

/// A tile with fewer matches than one in so many lanes is left behind, and its matches go on in one of their own.
const sparse = 3;

/// Some columns of a pair of rows, by the side that they come from, each once.
const Sides = struct {
    this: []const usize,
    held: []const usize,

    fn of(a: Allocator, lists: []const []const C.ProbePlan.From) !Sides {
        var this: std.ArrayList(usize) = .empty;
        var held: std.ArrayList(usize) = .empty;
        for (lists) |columns| for (columns) |column| {
            const side, const slot = switch (column) {
                .this => |slot| .{ &this, slot },
                .held => |slot| .{ &held, slot },
            };
            if (std.mem.indexOfScalar(usize, side.items, slot) == null) try side.append(a, slot);
        };
        return .{ .this = this.items, .held = held.items };
    }
};

/// How large a probe's tiles may be, apart from the memory. Tests have smaller ones.
pub const Sizes = struct {
    /// So many pairs of rows go on at once.
    out: usize = default_out_cap,
    /// Up to so many held rows, a held column goes on as it is, with the rows' numbers as its codes. Whoever takes it may
    /// remember something for each code, and forgets that with the segment. So there mustn't be more than a small
    /// segment is worth.
    coded: usize = 1 << 16,
};

/// The values of a column that isn't in codes.
fn plainOf(column: C.Column) C.Plain {
    return switch (column.data) {
        .dictionary, .omitted => unreachable, // what is held is plain
        inline else => |values, tag| @unionInit(C.Plain, @tagName(tag), values),
    };
}

/// Which lanes have a value in a column of the other side, if row `rows[i]` stands in lane `lanes[i]` and `found` says the
/// same lanes. The others are NULL if `nulls`.
fn presentIn(a: Allocator, valid: []const u64, lanes: []const u32, rows: []const u32, found: Bits, nulls: bool) ![]u64 {
    if (!nulls and valid.len == 0) return &.{};
    const present = try a.dupe(u64, found.words);
    if (valid.len > 0) for (lanes, rows) |lane, row| if (!R.valid(valid, row)) {
        present[lane >> 6] &= ~(@as(u64, 1) << @truncate(lane));
    };
    return present;
}

/// A column of the other side for a tile of `len` lanes: row `rows[i]` stands in lane `lanes[i]`, and `found` says the
/// same lanes. The others are NULL if `nulls`, and otherwise nobody looks at them.
fn fetchBeside(
    a: Allocator,
    column: C.Column,
    len: usize,
    lanes: []const u32,
    rows: []const u32,
    found: Bits,
    nulls: bool,
) !C.Column {
    switch (column.data) {
        .dictionary, .omitted => unreachable, // what is held is plain
        inline else => |values, tag| {
            const T = std.meta.Elem(@TypeOf(values));
            const own = try a.alloc(T, len);
            if (lanes.len < len) @memset(own, if (T == C.Text) "" else std.mem.zeroes(T));
            for (lanes, rows) |lane, row| own[lane] = values[row];
            const present = try presentIn(a, column.valid, lanes, rows, found, nulls);
            return .{ .valid = present, .data = @unionInit(@FieldType(C.Column, "data"), @tagName(tag), own) };
        },
    }
}

const ProbeStore = struct {
    const Reply = stage.Reply(@This());
    alloc: Allocator,
    lease_bytes: usize,
    evaluator: C.Evaluator,
    keys: []const C.ProgramId,
    /// The rest of the ON condition.
    also: ?C.ProgramId,
    /// By what a row stays, or null if it goes out with each that it finds. Then `nulls` says whether one that finds
    /// none goes out too.
    keeps: ?C.ProbePlan.When,
    nulls: bool,
    index: *const JoinIndex,
    out: []const C.ProbePlan.From,
    out_schema: C.Schema,
    /// What a pair of rows is made for: to test it with `also`, and to do that or put it out.
    tests: Sides,
    pairs: Sides,
    arena: std.heap.ArenaAllocator,
    out_cap: usize,
    /// Whether held columns go on as they are, see `Sizes`.
    coded: bool,
    /// Whether no row can go out twice. Then the tile itself goes on, and none of its columns is copied unless only few
    /// of its rows are left.
    once: bool,
    workers: []Worker,

    /// How many rows the tile has.
    fn kept(t: C.Tile) usize {
        if (t.keep.len == 0) return t.len;
        var n: usize = 0;
        for (t.keep) |word| n += @popCount(word);
        return n;
    }

    /// The same rows in a tile without gaps, if it has many. Where none is left out behind a join, all that stands
    /// beside it has a value or a NULL in every lane.
    fn closeUp(a: Allocator, t: C.Tile) !C.Tile {
        const n = kept(t);
        if (n == 0 or n >= t.len / sparse) return t;
        const lanes = try a.alloc(u32, n);
        var from: usize = 0;
        _ = R.nextBlock(t, &from, lanes);
        const columns = try a.alloc(C.Column, t.columns.len);
        for (t.columns, columns) |column, *to| to.* = try R.pick(a, column, lanes);
        return shortened(t, columns, n);
    }

    /// A tile of only some of its rows, which have these columns. They keep their order among all of the segment's.
    fn shortened(t: C.Tile, columns: []const C.Column, n: usize) C.Tile {
        var out = t;
        out.columns = columns;
        out.len = n;
        out.keep = &.{};
        out.asked = &.{};
        return out;
    }

    pub const Worker = struct {
        store: *ProbeStore,
        out_probe: []usize,
        out_build: []?usize,
        cand_probe: []usize,
        cand_build: []usize,
        key_memory: Scratch,
        eval_memory: Scratch,
        /// Owns the most recently emitted tile buffers; cleared at the start of
        /// `emit()`, never in `finishTile()`, so the reply stays valid downstream.
        out_memory: Scratch,
        probe_key_cols: []C.Column = &.{},
        finder: Finder,
        borrowed: ?C.Tile = null,
        current_segment: ?u64 = null,
        out_ordinal: u64 = 0,
        /// The kept rows of the tile that are at hand, and those that found something.
        lanes: []const u32 = &.{},
        lane_room: [R.block]u32 = undefined,
        hits: Hits = .{},
        /// Where the next ones begin in the tile.
        next_lane: usize = 0,
        /// Which of the hits it is the turn of, how many of the rows it found are through, and whether any fits.
        at: usize = 0,
        match_idx: usize = 0,
        matched_any: bool = false,
        /// Which of `lanes`, if those without a hit go out too.
        lane_at: usize = 0,

        fn init(store: *ProbeStore, workers: usize) !Worker {
            const alloc = store.alloc;
            const cap = store.out_cap;
            const has_res = store.also != null;

            const out_probe = try alloc.alloc(usize, cap);
            errdefer alloc.free(out_probe);
            const out_build: []?usize = if (store.pairs.held.len > 0) try alloc.alloc(?usize, cap) else &.{};
            errdefer if (out_build.len > 0) alloc.free(out_build);
            const cand_probe: []usize = if (has_res) try alloc.alloc(usize, cap) else &.{};
            errdefer if (cand_probe.len > 0) alloc.free(cand_probe);
            const cand_build: []usize = if (has_res) try alloc.alloc(usize, cap) else &.{};
            errdefer if (cand_build.len > 0) alloc.free(cand_build);

            return .{
                .store = store,
                .out_probe = out_probe,
                .out_build = out_build,
                .cand_probe = cand_probe,
                .cand_build = cand_build,
                .key_memory = .of(alloc, store.lease_bytes, workers),
                .eval_memory = .of(alloc, store.lease_bytes, workers),
                .out_memory = .of(alloc, store.lease_bytes, workers),
                .finder = .init(alloc, &store.index.keys, &store.index.rows, workers, store.lease_bytes),
            };
        }

        fn deinit(w: *Worker) void {
            const alloc = w.store.alloc;
            if (w.out_probe.len > 0) alloc.free(w.out_probe);
            if (w.out_build.len > 0) alloc.free(w.out_build);
            if (w.cand_probe.len > 0) alloc.free(w.cand_probe);
            if (w.cand_build.len > 0) alloc.free(w.cand_build);
            w.finder.deinit();
            w.key_memory.deinit();
            w.eval_memory.deinit();
            w.out_memory.deinit();
        }

        pub fn tile(w: *Worker, input: C.Tile) !Reply {
            if (w.borrowed != null) return error.TileStillInProgress;
            const store = w.store;
            for (store.out, store.out_schema) |from, field| if (from == .this) {
                const columns = input.columns;
                if (from.this >= columns.len or R.columnType(columns[from.this]) != field.lane()) return error.SchemaMismatch;
            };
            if (w.current_segment == null or w.current_segment.? != input.segment) {
                w.current_segment = input.segment;
                w.out_ordinal = 0;
            }

            if (store.once) w.out_memory.clear();
            const t = if (store.once and store.nulls) try closeUp(w.out_memory.allocator(), input) else input;
            w.key_memory.clear();
            const key_scratch: C.Lease = .{
                .allocator = w.key_memory.allocator(),
                .bytes = store.lease_bytes,
            };
            const pkeys = try key_scratch.allocator.alloc(C.Column, store.keys.len);
            for (store.keys, pkeys) |kid, *dst| {
                dst.* = try store.evaluator.eval(kid, t, key_scratch);
            }

            w.probe_key_cols = pkeys;
            try w.finder.start(pkeys, t.len, t.segment);
            if (store.once) return w.passOn(t);
            w.borrowed = t;
            w.next_lane = 0;
            w.lanes = &.{};
            w.lane_at = 0;
            w.hits.len = 0;
            w.at = 0;
            return w.step();
        }

        pub fn more(w: *Worker) !Reply {
            if (w.borrowed == null) return .{};
            return w.step();
        }

        pub fn endSegment(w: *Worker, _: u64, _: ?C.Rest) !Reply {
            w.current_segment = null;
            w.out_ordinal = 0;
            return .{};
        }

        /// The rest of the ON condition for probe row `p_row` and the first `n` build rows in `cand_build`.
        fn evalResidualBatch(w: *Worker, t: C.Tile, p_row: usize, n: usize) !C.Column {
            const store = w.store;
            @memset(w.cand_probe[0..n], p_row);
            w.eval_memory.clear();
            const a = w.eval_memory.allocator();
            const row = try w.pairOf(a, t);
            const held = store.index.payload_tile.columns;
            for (store.tests.this) |slot| try gatherRows(a, t.columns[slot..][0..1], w.cand_probe[0..n], row[slot..][0..1]);
            for (store.tests.held) |slot| {
                try gatherRows(a, held[slot..][0..1], w.cand_build[0..n], row[t.columns.len + slot ..][0..1]);
            }
            const cand_tile: C.Tile = .{ .columns = row, .len = n, .segment = t.segment };
            return store.evaluator.eval(store.also.?, cand_tile, .{
                .allocator = a,
                .bytes = store.lease_bytes,
            });
        }

        /// The columns of a pair of rows: those of `t` and after them the held ones. Nothing is in them yet.
        fn pairOf(w: *const Worker, a: Allocator, t: C.Tile) ![]C.Column {
            const row = try a.alloc(C.Column, t.columns.len + w.store.index.payload_tile.columns.len);
            @memset(row, .{ .data = .omitted });
            return row;
        }

        /// Those of them that go on. The first `width` are this side's.
        fn goesOn(w: *const Worker, a: Allocator, row: []const C.Column, width: usize) ![]const C.Column {
            const out = try a.alloc(C.Column, w.store.out.len);
            for (out, w.store.out) |*column, from| column.* = switch (from) {
                .this => |slot| row[slot],
                .held => |slot| row[width + slot],
            };
            return out;
        }

        fn anyPasses(w: *Worker, t: C.Tile, p_row: usize, n: usize) !bool {
            if (n == 0) return false;
            const mask = try w.evalResidualBatch(t, p_row, n);
            for (0..n) |bi| if (try residualTrue(mask, bi)) return true;
            return false;
        }

        /// True if any candidate build row passes the optional residual predicate.
        fn hasPassingMatch(w: *Worker, t: C.Tile, p_row: usize, found: Found) !bool {
            if (w.store.also == null) return found.len > 0;
            var m: usize = 0;
            while (m < found.len) {
                const n = @min(w.store.out_cap, found.len - m);
                for (w.cand_build[0..n], found.first + m..) |*row, place| row.* = w.store.index.rows.at(place);
                if (try w.anyPasses(t, p_row, n)) return true;
                m += n;
            }
            return false;
        }

        /// SQL NOT IN semantics: empty build keeps all rows; non-NULL build and
        /// probe use hash lookup; otherwise any row matching non-NULL columns
        /// (with NULL treated as wildcard) and passing the residual eliminates it.
        fn notInEliminated(w: *Worker, t: C.Tile, p_row: usize, found: Found) !bool {
            const store = w.store;
            const index = store.index;
            if (index.row_count == 0) return false;
            const whole = for (w.probe_key_cols) |key| {
                if (!R.valid(key.valid, p_row)) break false;
            } else true;
            if (!index.keys.hasNull() and whole) return w.hasPassingMatch(t, p_row, found);
            if (store.also == null) {
                if (store.keys.len == 1 and index.keys.hasNull()) return true;
                for (0..index.row_count) |br| {
                    if (index.tupleMayEqual(w.probe_key_cols, p_row, br)) return true;
                }
                return false;
            }
            var b_idx: usize = 0;
            while (b_idx < index.row_count) {
                var bn: usize = 0;
                while (b_idx < index.row_count and bn < store.out_cap) : (b_idx += 1) {
                    if (index.tupleMayEqual(w.probe_key_cols, p_row, b_idx)) {
                        w.cand_build[bn] = b_idx;
                        bn += 1;
                    }
                }
                if (try w.anyPasses(t, p_row, bn)) return true;
            }
            return false;
        }

        fn emit(w: *Worker, t: C.Tile, out_len: usize, has_more: bool) !Reply {
            const store = w.store;
            if (out_len == 0) {
                std.debug.assert(!has_more);
                return .{};
            }
            w.out_memory.clear();
            const a = w.out_memory.allocator();
            const width = t.columns.len;
            const row = try w.pairOf(a, t);
            for (store.pairs.this) |slot| try gatherRows(a, t.columns[slot..][0..1], w.out_probe[0..out_len], row[slot..][0..1]);
            if (store.pairs.held.len > 0) {
                const held = store.index.payload_tile.columns;
                const rows = try a.alloc(usize, out_len);
                const all = for (w.out_build[0..out_len], rows) |from, *to| {
                    to.* = from orelse break false;
                } else true;
                for (store.pairs.held) |slot| if (all) {
                    try gatherRows(a, held[slot..][0..1], rows, row[width + slot ..][0..1]);
                } else {
                    try gatherOpt(a, held[slot..][0..1], w.out_build[0..out_len], row[width + slot ..][0..1]);
                };
            }
            var out: C.Tile = .{ .columns = row, .len = out_len, .segment = t.segment, .first = w.out_ordinal };
            w.out_ordinal = try std.math.add(u64, w.out_ordinal, out_len);
            mark(.join_pairs, out_len);
            const reply: Reply = .{ .flow = if (has_more) .more else .next };
            if (!store.nulls) if (store.also) |condition| {
                const fits: Bits = try .init(a, out_len);
                fits.others(out);
                try w.onlyTrue(condition, out, fits);
                out.keep = fits.keep(out_len) orelse return reply;
            };
            out.columns = try w.goesOn(a, row, width);
            return .{ .output = .{ .tile = out }, .flow = reply.flow };
        }

        fn finishTile(w: *Worker, t: C.Tile, out_len: usize) !Reply {
            w.borrowed = null;
            w.probe_key_cols = &.{};
            w.key_memory.clear();
            w.eval_memory.clear();
            return w.emit(t, out_len, false);
        }

        /// For a join in which no row goes out twice.
        fn passOn(w: *Worker, t: C.Tile) !Reply {
            defer {
                w.probe_key_cols = &.{};
                w.key_memory.clear();
            }
            const store = w.store;
            const a = w.out_memory.allocator();
            if (store.keeps == .not_in or !store.index.alone()) return w.askEach(a, t);

            const fetches = store.pairs.held.len > 0;
            const most = kept(t);
            const lanes = try a.alloc(u32, most);
            const rows = try a.alloc(u32, if (fetches) most else 0);
            var n: usize = 0;
            var from: usize = 0;
            while (R.nextBlock(t, &from, &w.lane_room)) |some| {
                mark(.join_passes_on, some.each.len);
                w.finder.find(if (fetches) .numbers else .keys, some, &w.hits);
                const found = w.hits.len;
                @memcpy(lanes[n..][0..found], w.hits.lanes[0..found]);
                if (fetches) for (rows[n..][0..found], w.hits.numbers[0..found]) |*row, number| {
                    row.* = store.index.rows.firstOf(number);
                };
                n += found;
            }
            return w.withPartners(a, t, lanes[0..n], if (fetches) rows[0..n] else &.{});
        }

        /// Each row by itself, since it can find many or its key may be NULL.
        fn askEach(w: *Worker, a: Allocator, t: C.Tile) !Reply {
            const fits: Bits = try .init(a, t.len);
            var from: usize = 0;
            while (R.nextBlock(t, &from, &w.lane_room)) |some| {
                mark(.join_passes_on, some.each.len);
                w.finder.find(.numbers, some, &w.hits);
                w.at = 0;
                for (some.each) |lane| {
                    const found = w.foundBy(lane);
                    const yes = if (w.store.keeps == .not_in)
                        try w.notInEliminated(t, lane, found)
                    else
                        try w.hasPassingMatch(t, lane, found);
                    if (yes) fits.set(lane);
                }
            }
            return w.keep(a, t, fits);
        }

        /// The tile, but of its rows only those that found something, or only the others.
        fn keep(w: *Worker, a: Allocator, t: C.Tile, found: Bits) !Reply {
            if (w.store.keeps.? != .there) found.others(t);
            var out = t;
            out.passed_filter = null;
            out.keep = found.keep(t.len) orelse return .{};
            out.columns = try w.goesOn(a, t.columns, t.columns.len);
            return .{ .output = .{ .tile = out } };
        }

        /// Row `rows[i]` is what lane `lanes[i]` found, unless nobody reads anything of it. It stands beside it, in this
        /// tile or in one with only these.
        fn withPartners(w: *Worker, a: Allocator, t: C.Tile, lanes: []const u32, rows: []const u32) !Reply {
            const store = w.store;
            const width = t.columns.len;
            const held = store.index.payload_tile.columns;
            const pairs = if (store.keeps == null) store.pairs else store.tests;
            const few = pairs.held.len > 0 and !store.nulls and lanes.len < t.len / sparse;

            const row = try w.pairOf(a, t);
            var out = t;
            if (few) {
                mark(.join_picks_few, lanes.len);
                for (pairs.this) |slot| row[slot] = try R.pick(a, t.columns[slot], lanes);
                if (!store.coded) for (pairs.held) |slot| {
                    row[width + slot] = try R.pick(a, held[slot], rows);
                };
                out = shortened(t, row, lanes.len);
            } else @memcpy(row[0..width], t.columns);
            out.passed_filter = null;
            const fits: Bits = try .init(a, out.len);
            if (few) fits.others(out) else fits.setAll(lanes);
            if (store.coded and pairs.held.len > 0) {
                mark(.join_hands_on_codes, lanes.len);
                const codes = if (few or lanes.len == t.len) rows else try inLanes(a, t.len, lanes, rows);
                for (pairs.held) |slot| {
                    const column = held[slot];
                    const present = if (few)
                        (try R.pick(a, .{ .valid = column.valid, .data = .omitted }, rows)).valid
                    else
                        try presentIn(a, column.valid, lanes, rows, fits, store.nulls);
                    // The rows that are held stay the same all the time, so any name will do.
                    row[width + slot] = .{ .valid = present, .data = .{
                        .dictionary = .{ .values = plainOf(column), .codes = codes, .id = 0 },
                    } };
                }
            } else if (!few) for (pairs.held) |slot| {
                row[width + slot] = try fetchBeside(a, held[slot], t.len, lanes, rows, fits, store.nulls);
            };

            if (store.also) |condition| {
                out.columns = row;
                out.keep = fits.words;
                try w.onlyTrue(condition, out, fits);
                if (store.nulls) for (pairs.held) |slot| {
                    for (@constCast(row[width + slot].valid[0..fits.words.len]), fits.words) |*valid, word| valid.* &= word;
                };
            }
            if (store.keeps != null) {
                if (!few) return w.keep(a, t, fits);
                const stay: Bits = try .init(a, t.len);
                for (lanes, 0..) |lane, i| if (R.valid(fits.words, i)) stay.set(lane);
                return w.keep(a, t, stay);
            }
            out.keep = if (store.nulls) t.keep else fits.keep(out.len) orelse return .{};
            out.columns = try w.goesOn(a, row, width);
            return .{ .output = .{ .tile = out } };
        }

        fn inLanes(a: Allocator, len: usize, lanes: []const u32, rows: []const u32) ![]const u32 {
            const codes = try a.alloc(u32, len);
            @memset(codes, 0);
            for (lanes, rows) |lane, row| codes[lane] = row;
            return codes;
        }

        /// Which rows of a tile of pairs the rest of the condition is true for. Only those keep their bit.
        fn onlyTrue(w: *Worker, condition: C.ProgramId, pairs: C.Tile, fits: Bits) !void {
            if (fits.none()) return;
            w.eval_memory.clear();
            const scratch: C.Lease = .{ .allocator = w.eval_memory.allocator(), .bytes = w.store.lease_bytes };
            const column = try w.store.evaluator.eval(condition, pairs, scratch);
            for (fits.words, 0..) |*word, at| {
                var left = word.*;
                while (left != 0) : (left &= left - 1) {
                    const bit = @ctz(left);
                    if (!try residualTrue(column, at * 64 + bit)) word.* &= ~(@as(u64, 1) << @intCast(bit));
                }
            }
        }

        /// What this row found, if rows are asked about in order. `at` goes on to the next hit.
        fn foundBy(w: *Worker, lane: u32) Found {
            if (w.at == w.hits.len or w.hits.lanes[w.at] != lane) return .{};
            defer w.at += 1;
            return w.store.index.rows.of(w.hits.numbers[w.at]);
        }

        fn step(w: *Worker) !Reply {
            const store = w.store;
            const t = w.borrowed.?;
            var out_len: usize = 0;
            while (true) {
                const through = if (store.nulls) w.lane_at == w.lanes.len else w.at == w.hits.len;
                if (through) {
                    const lanes = R.nextBlock(t, &w.next_lane, &w.lane_room) orelse return w.finishTile(t, out_len);
                    w.finder.find(.numbers, lanes, &w.hits);
                    w.lanes = lanes.each;
                    w.lane_at = 0;
                    w.at = 0;
                    w.match_idx = 0;
                    w.matched_any = false;
                }
                const all = if (store.nulls) try w.pairOrPad(t, &out_len) else w.pairAll(&out_len);
                if (!all) return w.emit(t, out_len, true);
            }
        }

        inline fn pair(w: *Worker, out_len: *usize, row: u32, build: ?u32) void {
            w.out_probe[out_len.*] = row;
            if (w.out_build.len > 0) w.out_build[out_len.*] = if (build) |held| held else null;
            out_len.* += 1;
        }

        /// Each hit at hand with each row that it found. False if there is no more room and some are left.
        fn pairAll(w: *Worker, out_len: *usize) bool {
            var n = out_len.*;
            defer out_len.* = n;
            var from = w.match_idx;
            const held = &w.store.index.rows;
            const numbers = w.hits.numbers[0..w.hits.len];
            for (w.at..numbers.len) |at| {
                if (at + ahead < numbers.len) held.fetch(numbers[at + ahead]);
                const found = held.of(numbers[at]);
                for (from..found.len) |match| {
                    if (n == w.out_probe.len) {
                        w.at = at;
                        w.match_idx = match;
                        return false;
                    }
                    w.pair(&n, w.hits.lanes[at], held.at(found.first + match));
                }
                from = 0;
            }
            w.at = numbers.len;
            w.match_idx = 0;
            return true;
        }

        /// Each row at hand with those that it found and that the rest of the condition is true for, or alone if there
        /// is none. False if there is no more room and some are left.
        fn pairOrPad(w: *Worker, t: C.Tile, out_len: *usize) !bool {
            while (w.lane_at < w.lanes.len) {
                const row = w.lanes[w.lane_at];
                const hit = w.at < w.hits.len and w.hits.lanes[w.at] == row;
                if (hit and !try w.pairSome(t, row, w.store.index.rows.of(w.hits.numbers[w.at]), out_len)) return false;
                if (!w.matched_any) {
                    if (out_len.* == w.store.out_cap) return false;
                    w.pair(out_len, row, null);
                }
                w.at += @intFromBool(hit);
                w.lane_at += 1;
                w.match_idx = 0;
                w.matched_any = false;
            }
            return true;
        }

        /// One row with what it found from `match_idx` on.
        fn pairSome(w: *Worker, t: C.Tile, row: u32, found: Found, out_len: *usize) !bool {
            const held = &w.store.index.rows;
            while (w.match_idx < found.len) {
                const n = @min(w.store.out_cap - out_len.*, found.len - w.match_idx);
                if (n == 0) return false;
                const first = found.first + w.match_idx;
                const passes: ?C.Column = if (w.store.also == null) null else column: {
                    for (w.cand_build[0..n], first..) |*build, place| build.* = held.at(place);
                    break :column try w.evalResidualBatch(t, row, n);
                };
                for (first..first + n, 0..) |place, i| {
                    if (passes) |column| if (!try residualTrue(column, i)) continue;
                    w.matched_any = true;
                    w.pair(out_len, row, held.at(place));
                }
                w.match_idx += n;
            }
            return true;
        }
    };

    pub fn deinit(s: *ProbeStore) void {
        for (s.workers) |*w| w.deinit();
        if (s.workers.len > 0) s.alloc.free(s.workers);
        s.arena.deinit();
        s.alloc.destroy(s);
    }
};

pub fn startProbe(
    step: C.Step,
    products: []const C.Product,
    lease: C.Lease,
    workers: usize,
    evaluator: C.Evaluator,
) anyerror!C.RunningStep {
    return startProbeWith(step, products, lease, workers, evaluator, .{});
}

pub fn startProbeWith(
    step: C.Step,
    products: []const C.Product,
    lease: C.Lease,
    workers: usize,
    evaluator: C.Evaluator,
    sizes: Sizes,
) anyerror!C.RunningStep {
    const plan = switch (step.op) {
        .probe => |p| p,
        else => return error.UnexpectedStepOp,
    };
    if (workers == 0) return error.ZeroWorkers;
    if (sizes.out == 0) return error.ZeroOutputCap;

    const table = switch (plan.does) {
        .keep => return error.UnexpectedStepOp, // see join_keep.zig
        inline .keep_if, .pair => |does| does.table,
    };
    const index: *const JoinIndex = .of(try table.from(step, products));
    if (plan.out.len != step.schema.len) return error.SchemaMismatch;
    for (plan.out, step.schema) |from, field| if (from == .held) {
        if (plan.does != .pair or from.held >= index.schema.len) return error.SchemaMismatch;
        if (index.schema[from.held].lane() != field.lane()) return error.SchemaMismatch;
    };

    const alloc = lease.allocator;
    const store = try alloc.create(ProbeStore);
    errdefer alloc.destroy(store);
    store.* = .{
        .alloc = alloc,
        .lease_bytes = lease.bytes,
        .evaluator = evaluator,
        .keys = plan.keys,
        .also = plan.also(),
        .keeps = if (plan.does == .keep_if) plan.does.keep_if.when else null,
        .nulls = plan.does == .pair and plan.does.pair.unmatched == .nulls,
        .index = index,
        .out = plan.out,
        .out_schema = step.schema,
        .tests = undefined,
        .pairs = undefined,
        .arena = .init(alloc),
        .out_cap = sizes.out,
        .coded = index.row_count <= sizes.coded,
        .once = plan.does == .keep_if or index.alone(),
        .workers = &.{},
    };
    errdefer store.arena.deinit();
    store.tests = try .of(store.arena.allocator(), &.{plan.reads});
    store.pairs = try .of(store.arena.allocator(), &.{ plan.out, plan.reads });
    store.workers = try alloc.alloc(ProbeStore.Worker, workers);
    var built: usize = 0;
    errdefer {
        for (store.workers[0..built]) |*w| w.deinit();
        alloc.free(store.workers);
    }
    for (store.workers) |*w| {
        w.* = try ProbeStore.Worker.init(store, workers);
        built += 1;
    }
    return stage.running(ProbeStore, store);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const test_io = std.Io.Threaded.global_single_threaded.io();

/// Thread-safe bounded allocator used only by multi-threaded tests here.
/// Real steps receive an already thread-safe lease allocator from the driver.
const BudgetLease = struct {
    backing: Allocator,
    mutex: std.Io.Mutex = .init,
    limit: usize,
    used: usize = 0,
    peak: usize = 0,

    fn lease(self: *BudgetLease) C.Lease {
        return .{ .allocator = .{ .ptr = self, .vtable = &vtable }, .bytes = self.limit };
    }

    const vtable: Allocator.VTable = .{
        .alloc = allocFn,
        .resize = resizeFn,
        .remap = remapFn,
        .free = freeFn,
    };

    fn allocFn(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(test_io);
        defer self.mutex.unlock(test_io);
        if (self.used > self.limit or len > self.limit - self.used) return null;
        const p = self.backing.rawAlloc(len, alignment, ret) orelse return null;
        self.used += len;
        self.peak = @max(self.peak, self.used);
        return p;
    }

    fn resizeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(test_io);
        defer self.mutex.unlock(test_io);
        if (new_len > buf.len and new_len - buf.len > self.limit - self.used) return false;
        if (!self.backing.rawResize(buf, alignment, new_len, ret)) return false;
        self.used = self.used - buf.len + new_len;
        self.peak = @max(self.peak, self.used);
        return true;
    }

    fn remapFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(test_io);
        defer self.mutex.unlock(test_io);
        if (new_len > buf.len and new_len - buf.len > self.limit - self.used) return null;
        const p = self.backing.rawRemap(buf, alignment, new_len, ret) orelse return null;
        self.used = self.used - buf.len + new_len;
        self.peak = @max(self.peak, self.used);
        return p;
    }

    fn freeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(test_io);
        defer self.mutex.unlock(test_io);
        self.backing.rawFree(buf, alignment, ret);
        self.used -= buf.len;
    }
};

/// Fresh and grown heap bytes are 0xFF, so a validity bitmap that forgets to
/// clear new words cannot pass by luck.
const FillAllocator = struct {
    backing: Allocator,

    fn allocator(self: *FillAllocator) Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable: Allocator.VTable = .{
        .alloc = allocFn,
        .resize = resizeFn,
        .remap = remapFn,
        .free = freeFn,
    };

    fn allocFn(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *FillAllocator = @ptrCast(@alignCast(ctx));
        const p = self.backing.rawAlloc(len, alignment, ret) orelse return null;
        @memset(p[0..len], 0xFF);
        return p;
    }

    fn resizeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const self: *FillAllocator = @ptrCast(@alignCast(ctx));
        if (!self.backing.rawResize(buf, alignment, new_len, ret)) return false;
        if (new_len > buf.len) @memset(buf.ptr[buf.len..new_len], 0xFF);
        return true;
    }

    fn remapFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const self: *FillAllocator = @ptrCast(@alignCast(ctx));
        const p = self.backing.rawRemap(buf, alignment, new_len, ret) orelse return null;
        if (new_len > buf.len) @memset(p[buf.len..new_len], 0xFF);
        return p;
    }

    fn freeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *FillAllocator = @ptrCast(@alignCast(ctx));
        @memset(buf, 0xFF);
        self.backing.rawFree(buf, alignment, ret);
    }
};

const TestEval = struct {
    /// Program ids:
    /// 0..99   -> direct column passthrough (`tile.columns[id]`)
    /// 100+c   -> `int(tile.columns[c]) + 1` (computed join key)
    /// 200     -> residual: `col[1] < col[3]`
    /// 201     -> residual: `col[1] == col[3]`
    /// 202     -> residual: `col[1] > 1000`
    /// 203     -> residual: `col[1] >= col[3]`
    fn evalFn(_: *const anyopaque, program: C.ProgramId, tile: C.Tile, scratch: C.Lease) anyerror!C.Column {
        const id = program.index();
        if (id < 100) return tile.columns[id];
        if (id < 200) {
            const ci = id - 100;
            const src = tile.columns[ci];
            const out = try scratch.allocator.alloc(i64, tile.len);
            const valid_bits = try scratch.allocator.alloc(u64, (tile.len + 63) / 64);
            @memset(valid_bits, 0);
            var has_null = false;
            for (0..tile.len) |r| {
                if (!R.valid(tile.keep, r)) continue;
                if (R.value(src, r)) |v| {
                    valid_bits[r >> 6] |= @as(u64, 1) << @truncate(r);
                    out[r] = v.int + 1;
                } else {
                    has_null = true;
                    out[r] = 0;
                }
            }
            return .{ .valid = if (has_null) valid_bits else &.{}, .data = .{ .int = out } };
        }
        const out = try scratch.allocator.alloc(bool, tile.len);
        for (0..tile.len) |r| {
            const a = R.value(tile.columns[1], r);
            const b = R.value(tile.columns[3], r);
            out[r] = switch (id) {
                200 => if (a != null and b != null) a.?.int < b.?.int else false,
                201 => if (a != null and b != null) a.?.int == b.?.int else false,
                202 => if (a != null) a.?.int > 1000 else false,
                203 => if (a != null and b != null) a.?.int >= b.?.int else false,
                else => return error.UnknownProgram,
            };
        }
        return .{ .data = .{ .boolean = out } };
    }

    fn evaluator() C.Evaluator {
        const S = struct {
            var tag: u8 = 0;
        };
        return .{ .ctx = &S.tag, .evaluate = evalFn };
    }
};

/// The probe of a join that has all rows of its other side, sealed by step 0. All columns of both go on.
fn probeOf(comptime this: usize, comptime held: usize, kind: C.Join.Kind, keys: []const C.ProgramId, also: ?C.ProgramId) C.Step.Op {
    const out = comptime out: {
        var all: [this + held]C.ProbePlan.From = undefined;
        for (0..this) |slot| all[slot] = .{ .this = slot };
        for (0..held) |slot| all[this + slot] = .{ .held = slot };
        break :out all;
    };
    const table: C.Sealed(C.Matches) = .{ .step = .of(0) };
    const does: C.ProbePlan.Does = switch (kind) {
        .inner => .{ .pair = .{ .table = table, .unmatched = .drop, .also = also } },
        .left => .{ .pair = .{ .table = table, .unmatched = .nulls, .also = also } },
        .semi => .{ .keep_if = .{ .table = table, .when = .there, .also = also } },
        .anti => .{ .keep_if = .{ .table = table, .when = .not_there, .also = also } },
        .not_in => .{ .keep_if = .{ .table = table, .when = .not_in, .also = also } },
    };
    // Those that the programs from 200 on read.
    const reads: []const C.ProbePlan.From = &.{ .{ .this = 1 }, .{ .held = 1 } };
    return .{ .probe = .{ .keys = keys, .does = does, .out = &out, .reads = if (also == null) &.{} else reads } };
}

fn driveWorkerTile(w: C.StepWorker, tile: C.Tile, out: *R.RowSet) !void {
    var reply = try w.tile(w.ctx, tile);
    if (reply.output) |o| _ = try out.append(o.tile);
    while (reply.flow == .more) {
        reply = try w.more(w.ctx);
        if (reply.output) |o| _ = try out.append(o.tile);
    }
    if (reply.flow == .not_proven) return error.UnexpectedNotProven;
}

fn sortedPerm(alloc: Allocator, set: *const R.RowSet) ![]usize {
    const perm = try alloc.alloc(usize, set.len);
    for (perm, 0..) |*slot, i| slot.* = i;
    const Ctx = struct {
        positions: []const C.Position,
        fn lt(ctx: @This(), a: usize, b: usize) bool {
            return ctx.positions[a].before(ctx.positions[b]);
        }
    };
    std.mem.sort(usize, perm, Ctx{ .positions = set.positions.items }, Ctx.lt);
    return perm;
}

fn expectRowSetsEqual(alloc: Allocator, a: *const R.RowSet, b: *const R.RowSet) !void {
    try std.testing.expectEqual(a.len, b.len);
    try std.testing.expectEqual(a.cols.len, b.cols.len);
    const pa = try sortedPerm(alloc, a);
    defer alloc.free(pa);
    const pb = try sortedPerm(alloc, b);
    defer alloc.free(pb);
    const sa: R.Source = .{ .set = a };
    const sb: R.Source = .{ .set = b };
    for (pa, pb) |ia, ib| {
        try std.testing.expectEqual(a.positions.items[ia].segment, b.positions.items[ib].segment);
        try std.testing.expectEqual(a.positions.items[ia].row, b.positions.items[ib].row);
        try std.testing.expect(R.equal(sa, ia, sb, ib, .equal));
    }
}

/// Programs below 100 are columns. 100 + c is COALESCE(c, -1), which hands back the column's own memory if no value is
/// missing in a tile.
const Filled = struct {
    const evaluator: C.Evaluator = .{ .ctx = undefined, .evaluate = eval };

    fn eval(_: *const anyopaque, program: C.ProgramId, tile: C.Tile, scratch: C.Lease) anyerror!C.Column {
        const column = tile.columns[program.index() % 100];
        if (program.index() < 100 or column.valid.len == 0) return column;
        const out = try scratch.allocator.dupe(i64, column.data.int);
        for (out, 0..) |*value, lane| if (!C.isSet(column.valid, lane)) {
            value.* = -1;
        };
        return .{ .data = .{ .int = out } };
    }
};

test "join: a key is a column if the plan says so, not if it looks like one in a worker's first tile" {
    const t = std.testing;
    const held: C.Schema = &.{
        .{ .name = "a", .meaning = .{ .int = .{} } },
        .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "n", .meaning = .{ .int = .{} } },
    };
    const sevens: C.Column = .{ .data = .{ .int = &.{ 7, 7, 7, 7 } } };
    const whole: C.Column = .{ .data = .{ .int = &.{ 1, 2, 3 } } };
    const gaps: C.Column = .{ .valid = &.{0b110}, .data = .{ .int = &.{ 0, 2, 5 } } };
    for ([_]bool{ false, true }) |gaps_first| for ([_]usize{ 1, 2 }) |workers| {
        const build = try startBuild(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = held,
            .op = .{ .build = .{ .keys = &.{ .of(0), .of(101) }, .holds = &.{ 0, 1, 2 }, .key_slots = &.{ 0, null } } },
        }, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, Filled.evaluator);
        defer build.deinit(build.ctx);
        for (0..2) |segment| {
            const with_gaps = (segment == 0) == gaps_first;
            const w = build.worker(build.ctx, segment % workers);
            _ = try w.tile(w.ctx, .{ .segment = segment, .len = 3, .columns = &.{
                sevens,
                if (with_gaps) gaps else whole,
                .{ .data = .{ .int = if (with_gaps) &.{ 4, 5, 6 } else &.{ 1, 2, 3 } } },
            } });
        }
        const table = (try build.seal(build.ctx)).sealed;

        const probe = try startProbe(.{
            .relation = .of(1),
            .inputs = &.{.of(0)},
            .schema = &(held[0..2].* ++ held[0..3].*),
            .op = probeOf(2, 3, .inner, &.{ .of(0), .of(1) }, null),
        }, &.{table}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, 1, Filled.evaluator);
        defer probe.deinit(probe.ctx);
        var out = try R.RowSet.initSchema(t.allocator, &(held[0..2].* ++ held[0..3].*));
        defer out.deinit();
        try driveWorkerTile(probe.worker(probe.ctx, 0), .{ .len = 4, .columns = &.{
            sevens,
            .{ .data = .{ .int = &.{ -1, 2, 3, 5 } } },
        } }, &out);
        const want: []const i64 = if (gaps_first) &.{ 4, 5, 2, 3, 6 } else &.{ 4, 2, 5, 3, 6 };
        try t.expectEqual(want.len, out.len);
        for (want, 0..) |n, row| try t.expectEqual(n, out.value(4, row).?.int);
    };
}

test "join: key set variants, 1/3/8-thread out-of-order parity, and tight budget rollback" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const dim_schema: C.Schema = &.{
        .{ .name = "dk", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "dv", .meaning = .{ .int = .{} }, .nullable = false },
    };
    const build_step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = dim_schema,
        .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{ 0, 1 }, .key_slots = &.{0} } },
    };

    const MemCase = struct { keys: []const i64, valid: []const u64, tag: ?std.meta.Tag(C.Membership) };
    const cases = [_]MemCase{
        .{ .keys = &.{ 10, 12, 11 }, .valid = &.{}, .tag = .range },
        .{ .keys = &.{ 100, 102, 105, 110 }, .valid = &.{}, .tag = .dense },
        .{ .keys = &.{ 10, 10, 12 }, .valid = &.{}, .tag = .dense },
        .{ .keys = &.{ -1_000_000, 0, 1_000_000 }, .valid = &.{}, .tag = .dense },
        .{ .keys = &.{ -10_000_000, 0, 10_000_000 }, .valid = &.{}, .tag = .sorted },
        .{ .keys = &.{ 99, 100 }, .valid = &.{0}, .tag = null },
    };
    for (cases) |mc| {
        var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
        const vals = [_]i64{ 1, 2, 3, 4 };
        const store = try startBuild(build_step, &.{}, bl.lease(), 1, eval);
        defer {
            store.deinit(store.ctx);
            t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
        }
        const w = store.worker(store.ctx, 0);
        _ = try w.tile(w.ctx, .{
            .len = mc.keys.len,
            .columns = &.{
                .{ .valid = mc.valid, .data = .{ .int = mc.keys } },
                .{ .data = .{ .int = vals[0..mc.keys.len] } },
            },
        });
        const jt = (try store.seal(store.ctx)).sealed.matches;
        const tag = mc.tag orelse {
            try t.expect(JoinIndex.of(jt).keys.hasNull());
            try t.expectEqual(.none, std.meta.activeTag(jt.key_set));
            continue;
        };
        try t.expectEqual(tag, std.meta.activeTag(jt.key_set.membership));
        try t.expect(jt.key_set.membership.mayContain(mc.keys[0], mc.keys[0]));
        try t.expect(!jt.key_set.membership.mayContain(999999, 999999));
    }

    {
        var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
        const bs = try startBuild(build_step, &.{}, bl.lease(), 1, eval);
        defer {
            bs.deinit(bs.ctx);
            t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
        }
        const jt = (try bs.seal(bs.ctx)).sealed.matches;
        try t.expectEqual(0, JoinIndex.of(jt).row_count);
        try t.expect(!JoinIndex.of(jt).keys.hasNull());
        try t.expectEqual(.none, std.meta.activeTag(jt.key_set));
    }

    const out_schema: C.Schema = &.{
        .{ .name = "pk", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "pv", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "dk", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "dv", .meaning = .{ .int = .{} }, .nullable = false },
    };
    const probe_step: C.Step = .{
        .relation = .of(1),
        .inputs = &.{.of(0)},
        .schema = out_schema,
        .op = probeOf(2, 2, .inner, &.{.of(0)}, null),
    };
    const dim_tiles = [_]C.Tile{
        .{ .segment = 0, .len = 3, .columns = &.{ .{ .data = .{ .int = &.{ 1, 2, 3 } } }, .{ .data = .{ .int = &.{ 10, 20, 30 } } } } },
        .{ .segment = 1, .len = 3, .columns = &.{ .{ .data = .{ .int = &.{ 4, 5, 6 } } }, .{ .data = .{ .int = &.{ 40, 50, 60 } } } } },
        .{ .segment = 2, .len = 2, .columns = &.{ .{ .data = .{ .int = &.{ 7, 8 } } }, .{ .data = .{ .int = &.{ 70, 80 } } } } },
    };
    const probe_tiles = [_]C.Tile{
        .{ .segment = 0, .len = 4, .columns = &.{ .{ .data = .{ .int = &.{ 2, 99, 5, 1 } } }, .{ .data = .{ .int = &.{ 100, 101, 102, 103 } } } } },
        .{ .segment = 1, .len = 4, .columns = &.{ .{ .data = .{ .int = &.{ 8, 3, 4, 100 } } }, .{ .data = .{ .int = &.{ 200, 201, 202, 203 } } } } },
        .{ .segment = 2, .len = 3, .columns = &.{ .{ .data = .{ .int = &.{ 6, 7, 0 } } }, .{ .data = .{ .int = &.{ 300, 301, 302 } } } } },
        .{ .segment = 3, .len = 2, .columns = &.{ .{ .data = .{ .int = &.{ 2, 4 } } }, .{ .data = .{ .int = &.{ 400, 401 } } } } },
    };

    var ref: ?R.RowSet = null;
    defer if (ref) |*r| r.deinit();

    for ([_]usize{ 1, 3, 8 }) |nw| {
        var bl: BudgetLease = .{ .backing = t.allocator, .limit = 4 << 20 };
        const bs = try startBuild(build_step, &.{}, bl.lease(), nw, eval);
        defer {
            bs.deinit(bs.ctx);
            t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
        }
        {
            var next_idx: std.atomic.Value(usize) = .init(0);
            var err_slot: std.atomic.Value(bool) = .init(false);
            const Runner = struct {
                fn run(st: C.RunningStep, wi: usize, tiles: []const C.Tile, cursor: *std.atomic.Value(usize), bad: *std.atomic.Value(bool)) void {
                    const w = st.worker(st.ctx, wi);
                    while (true) {
                        const i = cursor.fetchAdd(1, .monotonic);
                        if (i >= tiles.len) return;
                        _ = w.tile(w.ctx, tiles[tiles.len - 1 - i]) catch {
                            bad.store(true, .release);
                            return;
                        };
                    }
                }
            };
            var threads: [8]?std.Thread = @splat(null);
            for (0..nw) |wi| threads[wi] = try std.Thread.spawn(.{}, Runner.run, .{ bs, wi, &dim_tiles, &next_idx, &err_slot });
            for (0..nw) |wi| threads[wi].?.join();
            try t.expect(!err_slot.load(.acquire));
        }
        {
            var again = true;
            while (again) {
                again = false;
                for (0..nw) |wi| {
                    const w = bs.worker(bs.ctx, wi);
                    if (try w.drain(w.ctx) == .again) again = true;
                }
            }
        }
        const jt = (try bs.seal(bs.ctx)).sealed.matches;
        const ps = try startProbeWith(probe_step, &.{.{ .matches = jt }}, bl.lease(), nw, eval, .{ .out = 2 });
        defer ps.deinit(ps.ctx);

        var cols: [8]R.RowSet = undefined;
        for (0..nw) |wi| cols[wi] = try R.RowSet.initSchema(t.allocator, out_schema);
        defer for (0..nw) |wi| cols[wi].deinit();
        {
            var next_idx: std.atomic.Value(usize) = .init(0);
            var err_slot: std.atomic.Value(bool) = .init(false);
            const Runner = struct {
                fn run(st: C.RunningStep, wi: usize, tiles: []const C.Tile, cursor: *std.atomic.Value(usize), out: *R.RowSet, bad: *std.atomic.Value(bool)) void {
                    const w = st.worker(st.ctx, wi);
                    while (true) {
                        const i = cursor.fetchAdd(1, .monotonic);
                        if (i >= tiles.len) return;
                        _ = driveWorkerTile(w, tiles[tiles.len - 1 - i], out) catch {
                            bad.store(true, .release);
                            return;
                        };
                    }
                }
            };
            var threads: [8]?std.Thread = @splat(null);
            for (0..nw) |wi| threads[wi] = try std.Thread.spawn(.{}, Runner.run, .{ ps, wi, &probe_tiles, &next_idx, &cols[wi], &err_slot });
            for (0..nw) |wi| threads[wi].?.join();
            try t.expect(!err_slot.load(.acquire));
        }

        var merged = try R.RowSet.initSchema(t.allocator, out_schema);
        errdefer merged.deinit();
        for (0..nw) |wi| try merged.appendSet(&cols[wi]);
        if (ref) |*want| {
            defer merged.deinit();
            try expectRowSetsEqual(t.allocator, want, &merged);
        } else {
            try t.expectEqual(@as(usize, 10), merged.len);
            ref = merged;
        }
    }

    for ([_]usize{ 0, 64, 256, 512 }) |lim| {
        var bl: BudgetLease = .{ .backing = t.allocator, .limit = lim };
        if (startBuild(build_step, &.{}, bl.lease(), 1, eval)) |bs| {
            const w = bs.worker(bs.ctx, 0);
            _ = w.tile(w.ctx, dim_tiles[0]) catch {};
            bs.deinit(bs.ctx);
        } else |_| {}
        try t.expectEqual(@as(usize, 0), bl.used);
    }
}

test "join: LEFT JOIN multi-match, NULLs, .more resume, consecutive ordinals, residual ON, and empty build" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const b_schema: C.Schema = &.{
        .{ .name = "bk", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "bv", .meaning = .{ .int = .{} }, .nullable = false },
    };
    const out_schema: C.Schema = &.{
        .{ .name = "pk", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "pv", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "bk", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "bv", .meaning = .{ .int = .{} }, .nullable = true },
    };
    const build_step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = b_schema,
        .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{ 0, 1 }, .key_slots = &.{0} } },
    };
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
    const bs = try startBuild(build_step, &.{}, bl.lease(), 2, eval);
    defer {
        bs.deinit(bs.ctx);
        t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
    }
    _ = try bs.worker(bs.ctx, 1).tile(bs.worker(bs.ctx, 1).ctx, .{
        .segment = 1,
        .len = 4,
        .columns = &.{
            .{ .valid = &.{0b0111}, .data = .{ .int = &.{ 2, 2, 3, 999 } } },
            .{ .data = .{ .int = &.{ 40, 50, 300, 999 } } },
        },
    });
    _ = try bs.worker(bs.ctx, 0).tile(bs.worker(bs.ctx, 0).ctx, .{
        .segment = 0,
        .len = 4,
        .columns = &.{
            .{ .data = .{ .int = &.{ 2, 2, 2, 9 } } },
            .{ .data = .{ .int = &.{ 10, 20, 30, 900 } } },
        },
    });
    const jt = (try bs.seal(bs.ctx)).sealed.matches;

    const probe_tile: C.Tile = .{
        .segment = 7,
        .len = 4,
        .columns = &.{
            .{ .valid = &.{0b0111}, .data = .{ .int = &.{ 2, 1, 3, 999 } } },
            .{ .data = .{ .int = &.{ 25, 5, 500, 0 } } },
        },
    };

    {
        const ps = try startProbeWith(.{
            .relation = .of(1),
            .inputs = &.{.of(0)},
            .schema = out_schema,
            .op = probeOf(2, 2, .left, &.{.of(0)}, null),
        }, &.{.{ .matches = jt }}, bl.lease(), 1, eval, .{ .out = 2 });
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_schema);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);

        const want_bv = [_]?i64{ 10, 20, 30, 40, 50, null, 300, null };
        try t.expectEqual(want_bv.len, out.len);
        for (want_bv, 0..) |wv, i| {
            try t.expectEqual(@as(u64, 7), out.positions.items[i].segment);
            try t.expectEqual(@as(u64, i), out.positions.items[i].row);
            if (wv) |v| {
                try t.expectEqual(v, out.value(3, i).?.int);
            } else {
                try t.expect(out.value(2, i) == null and out.value(3, i) == null);
            }
        }
    }

    {
        const ps = try startProbeWith(.{
            .relation = .of(2),
            .inputs = &.{.of(0)},
            .schema = out_schema,
            .op = probeOf(2, 2, .left, &.{.of(0)}, .of(200)),
        }, &.{.{ .matches = jt }}, bl.lease(), 1, eval, .{ .out = 2 });
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_schema);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);

        const want_bv = [_]?i64{ 30, 40, 50, null, null, null };
        try t.expectEqual(want_bv.len, out.len);
        for (want_bv, 0..) |wv, i| {
            try t.expectEqual(@as(u64, 7), out.positions.items[i].segment);
            try t.expectEqual(@as(u64, i), out.positions.items[i].row);
            if (wv) |v| try t.expectEqual(v, out.value(3, i).?.int) else try t.expect(out.value(3, i) == null);
        }
    }

    {
        const ps = try startProbeWith(.{
            .relation = .of(3),
            .inputs = &.{.of(0)},
            .schema = out_schema,
            .op = probeOf(2, 2, .left, &.{.of(0)}, .of(203)),
        }, &.{.{ .matches = jt }}, bl.lease(), 1, eval, .{ .out = 2 });
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_schema);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);

        const want_bv = [_]?i64{ 10, 20, null, 300, null };
        try t.expectEqual(want_bv.len, out.len);
        for (want_bv, 0..) |wv, i| {
            try t.expectEqual(@as(u64, i), out.positions.items[i].row);
            if (wv) |v| try t.expectEqual(v, out.value(3, i).?.int) else try t.expect(out.value(3, i) == null);
        }
    }

    {
        const eb = try startBuild(build_step, &.{}, bl.lease(), 1, eval);
        defer eb.deinit(eb.ctx);
        const ejt = (try eb.seal(eb.ctx)).sealed.matches;
        const ps = try startProbe(.{
            .relation = .of(4),
            .inputs = &.{.of(0)},
            .schema = out_schema,
            .op = probeOf(2, 2, .left, &.{.of(0)}, null),
        }, &.{.{ .matches = ejt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_schema);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);
        try t.expectEqual(@as(usize, 4), out.len);
        for (0..4) |i| {
            try t.expectEqual(@as(u64, i), out.positions.items[i].row);
            try t.expect(out.value(2, i) == null and out.value(3, i) == null);
        }
    }
}

test "join: a shared UNION ALL build probed concurrently by two independent probes and self-join" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const s: C.Schema = &.{
        .{ .name = "k", .meaning = .text, .nullable = false },
        .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false },
    };
    const out_s: C.Schema = &.{
        .{ .name = "lk", .meaning = .text, .nullable = false },
        .{ .name = "lv", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "rk", .meaning = .text, .nullable = false },
        .{ .name = "rv", .meaning = .{ .int = .{} }, .nullable = false },
    };
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
    const bs = try startBuild(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = s,
        .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{ 0, 1 }, .key_slots = &.{0} } },
    }, &.{}, bl.lease(), 1, eval);
    defer {
        bs.deinit(bs.ctx);
        t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
    }
    const w = bs.worker(bs.ctx, 0);
    _ = try w.tile(w.ctx, .{
        .segment = 0,
        .len = 2,
        .columns = &.{ .{ .data = .{ .bytes = &.{ "alpha", "beta" } } }, .{ .data = .{ .int = &.{ 1, 2 } } } },
    });
    _ = try w.tile(w.ctx, .{
        .segment = 1,
        .len = 2,
        .columns = &.{ .{ .data = .{ .bytes = &.{ "alpha", "gamma" } } }, .{ .data = .{ .int = &.{ 3, 4 } } } },
    });
    const jt = (try bs.seal(bs.ctx)).sealed.matches;
    try t.expectEqual(@as(usize, 1), jt.rows.tiles.len);

    const p1 = try startProbe(.{
        .relation = .of(1),
        .inputs = &.{.of(0)},
        .schema = out_s,
        .op = probeOf(2, 2, .inner, &.{.of(0)}, null),
    }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
    defer p1.deinit(p1.ctx);
    const p2 = try startProbe(.{
        .relation = .of(2),
        .inputs = &.{.of(0)},
        .schema = out_s,
        .op = probeOf(2, 2, .inner, &.{.of(0)}, null),
    }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
    defer p2.deinit(p2.ctx);

    var out1 = try R.RowSet.initSchema(t.allocator, out_s);
    defer out1.deinit();
    var out2 = try R.RowSet.initSchema(t.allocator, out_s);
    defer out2.deinit();

    const ProbeCtx = struct {
        store: C.RunningStep,
        tile: C.Tile,
        out: *R.RowSet,
        ok: bool = false,
        fn run(ctx: *@This()) void {
            driveWorkerTile(ctx.store.worker(ctx.store.ctx, 0), ctx.tile, ctx.out) catch return;
            ctx.ok = true;
        }
    };
    var c1: ProbeCtx = .{ .store = p1, .tile = jt.rows.tiles[0], .out = &out1 };
    var c2: ProbeCtx = .{
        .store = p2,
        .tile = .{
            .segment = 0,
            .len = 1,
            .columns = &.{ .{ .data = .{ .bytes = &.{"beta"} } }, .{ .data = .{ .int = &.{99} } } },
        },
        .out = &out2,
    };
    const t1 = try std.Thread.spawn(.{}, ProbeCtx.run, .{&c1});
    const t2 = try std.Thread.spawn(.{}, ProbeCtx.run, .{&c2});
    t1.join();
    t2.join();

    try t.expect(c1.ok and c2.ok);
    const names = jt.key_set.keys.bytes;
    try t.expectEqual(3, names.len);
    for (names[1..], names[0 .. names.len - 1]) |name, before| try t.expect(std.mem.lessThan(u8, before, name));
    try t.expectEqual(@as(usize, 6), out1.len);
    try t.expectEqual(@as(usize, 1), out2.len);
}

test "join edge cases: SEMI, ANTI, NOT IN, computed keys, dict/double/bool, keep/poison, frame" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };

    {
        const s: C.Schema = &.{
            .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
            .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false },
        };
        const bs = try startBuild(.{ .relation = .of(0), .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{ 0, 1 }, .key_slots = &.{0} } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        _ = try bs.worker(bs.ctx, 0).tile(bs.worker(bs.ctx, 0).ctx, .{
            .len = 3,
            .columns = &.{
                .{ .valid = &.{0b011}, .data = .{ .int = &.{ 1, 2, 777 } } },
                .{ .data = .{ .int = &.{ 10, 20, 30 } } },
            },
        });
        const jt = (try bs.seal(bs.ctx)).sealed.matches;
        try t.expect(JoinIndex.of(jt).keys.hasNull());
        const probe_tile: C.Tile = .{
            .len = 3,
            .columns = &.{
                .{ .valid = &.{0b011}, .data = .{ .int = &.{ 1, 3, 888 } } },
                .{ .data = .{ .int = &.{ 100, 200, 300 } } },
            },
        };
        for ([_]struct { kind: C.Join.Kind, want: []const i64 }{
            .{ .kind = .semi, .want = &.{100} },
            .{ .kind = .anti, .want = &.{ 200, 300 } },
            .{ .kind = .not_in, .want = &.{} },
        }) |tc| {
            const ps = try startProbe(.{
                .relation = .of(1),
                .inputs = &.{.of(0)},
                .schema = s,
                .op = probeOf(2, 0, tc.kind, &.{.of(0)}, null),
            }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
            defer ps.deinit(ps.ctx);
            var out = try R.RowSet.initSchema(t.allocator, s);
            defer out.deinit();
            try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);
            try t.expectEqual(tc.want.len, out.len);
            for (tc.want, 0..) |wv, i| try t.expectEqual(wv, out.value(1, i).?.int);
        }
        const ps_res = try startProbe(.{
            .relation = .of(2),
            .inputs = &.{.of(0)},
            .schema = s,
            .op = probeOf(2, 0, .not_in, &.{.of(0)}, .of(202)),
        }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
        defer ps_res.deinit(ps_res.ctx);
        var out_res = try R.RowSet.initSchema(t.allocator, s);
        defer out_res.deinit();
        try driveWorkerTile(ps_res.worker(ps_res.ctx, 0), probe_tile, &out_res);
        try t.expectEqual(@as(usize, 3), out_res.len);
    }

    {
        const s: C.Schema = &.{
            .{ .name = "a", .meaning = .{ .int = .{} }, .nullable = true },
            .{ .name = "b", .meaning = .text, .nullable = true },
        };
        const bs = try startBuild(.{ .relation = .of(0), .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{ .of(0), .of(1) }, .holds = &.{ 0, 1 }, .key_slots = &.{ 0, 1 } } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        _ = try bs.worker(bs.ctx, 0).tile(bs.worker(bs.ctx, 0).ctx, .{
            .len = 2,
            .columns = &.{
                .{ .valid = &.{0b01}, .data = .{ .int = &.{ 1, 999 } } },
                .{ .data = .{ .dictionary = .{ .values = .{ .bytes = &.{ "x", "y" } }, .codes = &.{ 0, 1 } } } },
            },
        });
        const jt = (try bs.seal(bs.ctx)).sealed.matches;
        const ps = try startProbe(.{
            .relation = .of(1),
            .inputs = &.{.of(0)},
            .schema = s,
            .op = probeOf(2, 0, .not_in, &.{ .of(0), .of(1) }, null),
        }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, s);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), .{
            .len = 3,
            .columns = &.{
                .{ .data = .{ .int = &.{ 1, 1, 1 } } },
                .{ .data = .{ .bytes = &.{ "x", "z", "y" } } },
            },
        }, &out);
        try t.expectEqual(@as(usize, 1), out.len);
        try t.expectEqualStrings("z", out.value(1, 0).?.bytes);
    }

    {
        const s: C.Schema = &.{
            .{ .name = "d", .meaning = .{ .float = .f64 }, .nullable = false },
            .{ .name = "b", .meaning = .boolean, .nullable = false },
            .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = false },
        };
        const bs = try startBuild(.{ .relation = .of(0), .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{ .of(0), .of(1), .of(102) }, .holds = &.{ 0, 1, 2 }, .key_slots = &.{ 0, 1, null } } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        const nan = std.math.nan(f64);
        _ = try bs.worker(bs.ctx, 0).tile(bs.worker(bs.ctx, 0).ctx, .{
            .len = 2,
            .columns = &.{
                .{ .data = .{ .dictionary = .{ .values = .{ .double = &.{ -0.0, nan } }, .codes = &.{ 0, 1 } } } },
                .{ .data = .{ .dictionary = .{ .values = .{ .boolean = &.{ true, false } }, .codes = &.{ 0, 1 } } } },
                .{ .data = .{ .dictionary = .{ .values = .{ .int = &.{ 10, 20 } }, .codes = &.{ 0, 1 } } } },
            },
        });
        const jt = (try bs.seal(bs.ctx)).sealed.matches;
        const out_s: C.Schema = &.{ s[0], s[1], s[2], s[0], s[1], s[2] };
        const ps = try startProbe(.{
            .relation = .of(1),
            .inputs = &.{.of(0)},
            .schema = out_s,
            .op = probeOf(3, 3, .inner, &.{ .of(0), .of(1), .of(2) }, null),
        }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_s);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), .{
            .len = 2,
            .columns = &.{
                .{ .data = .{ .double = &.{ 0.0, nan } } },
                .{ .data = .{ .boolean = &.{ true, false } } },
                .{ .data = .{ .int = &.{ 11, 21 } } },
            },
        }, &out);
        try t.expectEqual(@as(usize, 2), out.len);
    }

    {
        const s: C.Schema = &.{.{ .name = "s", .meaning = .text, .nullable = true }};
        const bs = try startBuild(.{ .relation = .of(0), .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{0}, .key_slots = &.{0} } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        _ = try bs.worker(bs.ctx, 0).tile(bs.worker(bs.ctx, 0).ctx, .{
            .len = 3,
            .keep = &.{0b101},
            .columns = &.{.{
                .valid = &.{0b001},
                .data = .{ .dictionary = .{ .values = .{ .bytes = &.{"ok"} }, .codes = &.{ 0, 9999, 9999 } } },
            }},
        });
        const jt = (try bs.seal(bs.ctx)).sealed.matches;
        try t.expectEqual(@as(usize, 2), jt.rows.tiles[0].len);
        const ps = try startProbe(.{
            .relation = .of(1),
            .inputs = &.{.of(0)},
            .schema = s,
            .op = probeOf(1, 0, .semi, &.{.of(0)}, null),
        }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, s);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), .{
            .len = 3,
            .keep = &.{0b101},
            .columns = &.{.{
                .valid = &.{0b001},
                .data = .{ .dictionary = .{ .values = .{ .bytes = &.{"ok"} }, .codes = &.{ 0, 8888, 8888 } } },
            }},
        }, &out);
        try t.expectEqual(@as(usize, 1), out.len);
        try t.expectEqualStrings("ok", out.value(0, 0).?.bytes);
    }

    {
        const s: C.Schema = &.{.{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true }};
        const step: C.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{0}, .key_slots = &.{0} } } };
        const bs1 = try startBuild(step, &.{}, bl.lease(), 1, eval);
        defer bs1.deinit(bs1.ctx);
        _ = try bs1.worker(bs1.ctx, 0).tile(bs1.worker(bs1.ctx, 0).ctx, .{
            .len = 3,
            .columns = &.{.{ .valid = &.{0b001}, .data = .{ .int = &.{ 7, 1, 1 } } }},
        });
        try t.expect((try bs1.seal(bs1.ctx)) == .sealed);
    }

    {
        const s: C.Schema = &.{.{ .name = "k", .meaning = .{ .int = .{} } }};
        const bs = try startBuild(.{ .relation = .of(0), .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{0}, .key_slots = &.{0} } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        try t.expectError(error.UnexpectedFrame, bs.worker(bs.ctx, 0).frame(bs.worker(bs.ctx, 0).ctx, .{ .rows = 0, .format = "", .retain = undefined }));
    }
}

test "join: nullable keys stay null past 64 rows, 1 and 3 workers, dirty allocator" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const schema: C.Schema = &.{
        .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false },
    };
    const n: usize = 80;
    const tile_len: usize = 16;
    var keys: [n]i64 = undefined;
    var vals: [n]i64 = undefined;
    var valid_words: [(n + 63) / 64]u64 = @splat(0);
    var present: usize = 0;
    for (0..n) |i| {
        vals[i] = @intCast(i);
        if (i % 3 == 0) {
            keys[i] = 0;
        } else {
            keys[i] = @intCast(i + 100);
            valid_words[i >> 6] |= @as(u64, 1) << @truncate(i);
            present += 1;
        }
    }

    var tiles: [n / tile_len]C.Tile = undefined;
    var tile_cols: [n / tile_len][2]C.Column = undefined;
    var tile_valid: [n / tile_len][1]u64 = undefined;
    for (0..tiles.len) |ti| {
        tile_valid[ti][0] = 0;
        const start = ti * tile_len;
        for (0..tile_len) |r| {
            if (R.valid(valid_words[0..], start + r)) {
                tile_valid[ti][0] |= @as(u64, 1) << @truncate(r);
            }
        }
        tile_cols[ti] = .{
            .{ .valid = tile_valid[ti][0..], .data = .{ .int = keys[start..][0..tile_len] } },
            .{ .data = .{ .int = vals[start..][0..tile_len] } },
        };
        tiles[ti] = .{
            .segment = ti,
            .len = tile_len,
            .columns = tile_cols[ti][0..],
        };
    }

    for ([_]usize{ 1, 3 }) |nw| {
        var fill: FillAllocator = .{ .backing = t.allocator };
        var bl: BudgetLease = .{ .backing = fill.allocator(), .limit = 1 << 20 };
        const bs = try startBuild(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = schema,
            .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{ 0, 1 }, .key_slots = &.{0} } },
        }, &.{}, bl.lease(), nw, eval);
        defer {
            bs.deinit(bs.ctx);
            t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
        }
        for (tiles, 0..) |tile, ti| {
            const wi = ti % nw;
            _ = try bs.worker(bs.ctx, wi).tile(bs.worker(bs.ctx, wi).ctx, tile);
        }
        var again = true;
        while (again) {
            again = false;
            for (0..nw) |wi| {
                const w = bs.worker(bs.ctx, wi);
                if (try w.drain(w.ctx) == .again) again = true;
            }
        }
        const jt = (try bs.seal(bs.ctx)).sealed.matches;
        const idx: *const JoinIndex = .of(jt);
        try t.expect(idx.keys.hasNull());
        try t.expectEqual(n, idx.row_count);
        var seen_present: usize = 0;
        // Rows are concatenated in Position order, which is segment then row.
        for (0..n) |i| {
            const got = R.value(idx.payload_tile.columns[0], i);
            if (i % 3 == 0) {
                try t.expect(got == null);
            } else {
                try t.expect(got != null);
                try t.expectEqual(@as(i64, @intCast(i + 100)), got.?.int);
                seen_present += 1;
            }
        }
        try t.expectEqual(present, seen_present);
        try t.expectEqual(present, idx.keys.with_key);
    }
}

test "join: a dictionary key is looked up once per entry and reused while its id stays" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const schema: C.Schema = &.{
        .{ .name = "k", .meaning = .text, .nullable = true },
        .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false },
    };
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
    const bs = try startBuild(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = schema,
        .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{ 0, 1 }, .key_slots = &.{0} } },
    }, &.{}, bl.lease(), 1, eval);
    defer bs.deinit(bs.ctx);
    _ = try bs.worker(bs.ctx, 0).tile(bs.worker(bs.ctx, 0).ctx, .{
        .len = 3,
        .columns = &.{
            .{ .data = .{ .bytes = &.{ "aa", "bb", "cc" } } },
            .{ .data = .{ .int = &.{ 1, 2, 3 } } },
        },
    });
    const jt = (try bs.seal(bs.ctx)).sealed.matches;

    const probe_schema: C.Schema = &.{
        .{ .name = "k", .meaning = .text, .nullable = true },
        .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "k", .meaning = .text, .nullable = true },
        .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false },
    };
    const ps = try startProbe(.{
        .relation = .of(1),
        .inputs = &.{.of(0)},
        .schema = probe_schema,
        .op = probeOf(2, 2, .inner, &.{.of(0)}, null),
    }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
    defer ps.deinit(ps.ctx);

    const values: []const C.Text = &.{ "aa", "zz", "cc" };
    const codes_a: []const u32 = &.{ 0, 1, 2, 0 };
    const codes_b: []const u32 = &.{ 2, 0, 1 };
    var out = try R.RowSet.initSchema(t.allocator, probe_schema);
    defer out.deinit();
    try driveWorkerTile(ps.worker(ps.ctx, 0), .{
        .segment = 0,
        .len = 4,
        .columns = &.{
            .{ .valid = &.{0b1101}, .data = .{ .dictionary = .{ .values = .{ .bytes = values }, .codes = codes_a, .id = 7 } } },
            .{ .data = .{ .int = &.{ 10, 20, 30, 40 } } },
        },
    }, &out);
    try driveWorkerTile(ps.worker(ps.ctx, 0), .{
        .segment = 0,
        .len = 3,
        .columns = &.{
            .{ .data = .{ .dictionary = .{ .values = .{ .bytes = values }, .codes = codes_b, .id = 7 } } },
            .{ .data = .{ .int = &.{ 50, 60, 70 } } },
        },
    }, &out);
    // First tile: aa, cc, aa (NULL skipped, zz misses). Second: cc, aa (zz misses).
    try t.expectEqual(@as(usize, 5), out.len);
    const want_v: []const i64 = &.{ 10, 30, 40, 50, 60 };
    const want_b: []const i64 = &.{ 1, 3, 1, 3, 1 };
    for (want_v, want_b, 0..) |v, b, row| {
        try t.expectEqual(v, out.value(1, row).?.int);
        try t.expectEqual(b, out.value(3, row).?.int);
    }
}
