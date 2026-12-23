//! ORDER BY with LIMIT and OFFSET. Without keys it keeps the order of the input, for rows that are read more than once.
//!
//! With a limit, a worker never holds much more than the first `offset + limit` rows it has seen: now and then it drops
//! the rest, and from then on it compares every row with the last one it kept. Sealing sorts references to all workers'
//! rows, not the rows. Rows that are equal in every key come out in the order of the input.
//!
//! Where the read goes best first, a point comes after which nothing better can follow, and the rest need not be read.
//! What a footer promises need not be true, so where that point is must not depend on which worker was quick. Hence
//! each segment's rows stay by themselves until all segments before it are in, and only those before it have a say.
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const rows = @import("rows.zig");
const Allocator = std.mem.Allocator;

pub const tile_rows: usize = 256;
/// How many rows more than are wanted come together, at the least, before the worst of them are dropped.
const min_slack: usize = 64;
const futex_io = std.Io.Threaded.global_single_threaded.io();

comptime {
    _ = @as(C.Start, start);
}

/// Rows with their keys and their places in the input.
const Held = struct {
    rows: rows.RowSet,
    /// By key. Null until a tile has shown which types they have, and if there are none.
    keys: ?rows.RowSet = null,
    /// The first `cap` rows are the best of all so far, in order. Whatever comes after the last of them can go.
    best: bool = false,

    fn init(s: *const SortStore) !Held {
        return .{ .rows = try .initSchema(s.allocator, s.schema) };
    }

    fn deinit(h: *Held) void {
        h.rows.deinit();
        if (h.keys) |*keys| keys.deinit();
    }

    /// Give everything back. What is left can still be given back once more.
    fn clear(h: *Held) void {
        const a = h.rows.allocator;
        h.deinit();
        h.* = .{ .rows = .{ .allocator = a, .cols = &.{} } };
    }

    fn keySource(h: *const Held) rows.Source {
        return if (h.keys) |*keys| .{ .set = keys } else .{ .columns = &.{} };
    }

    /// Take row `r` of `from`, which stands at `at` in the input, unless `cap` better ones are here.
    fn offer(h: *Held, s: *const SortStore, from: rows.Source, keys: rows.Source, r: usize, at: C.Position) !void {
        const cap = s.cap.?;
        if (h.best) switch (order(s.plan.keys, keys, r, h.keySource(), cap - 1)) {
            .lt => {},
            .eq => if (!at.before(h.rows.positions.items[cap - 1])) return,
            .gt => return,
        };
        try h.rows.appendFrom(from, r);
        try h.rows.positions.append(s.allocator, at);
        if (h.keys) |*all| try all.appendFrom(keys, r);
        if (h.rows.len >= cap +| @max(cap, min_slack)) try h.keepBest(s);
    }

    /// Drop all but the best `cap`, and put those in order.
    fn keepBest(h: *Held, s: *const SortStore) !void {
        const a = s.allocator;
        const cap = s.cap.?;
        const refs = try a.alloc(Ref, h.rows.len);
        defer a.free(refs);
        for (refs, 0..) |*ref, r| ref.* = .{ .held = h, .row = r };
        std.mem.sortUnstable(Ref, refs, s, Ref.before);

        var kept: Held = try .init(s);
        errdefer kept.deinit();
        if (h.keys) |*keys| kept.keys = try .initLike(a, keys);
        for (refs[0..@min(cap, refs.len)]) |ref| {
            try kept.rows.appendFrom(.{ .set = &h.rows }, ref.row);
            try kept.rows.positions.append(a, h.rows.positions.items[ref.row]);
            if (kept.keys) |*keys| try keys.appendFrom(h.keySource(), ref.row);
        }
        kept.best = kept.rows.len == cap;
        h.deinit();
        h.* = kept;
    }
};

/// One row, wherever it is held.
const Ref = struct {
    held: *const Held,
    row: usize,

    fn before(s: *const SortStore, a: Ref, b: Ref) bool {
        return switch (order(s.plan.keys, a.held.keySource(), a.row, b.held.keySource(), b.row)) {
            .lt => true,
            .gt => false,
            .eq => a.held.rows.positions.items[a.row].before(b.held.rows.positions.items[b.row]),
        };
    }
};

fn order(by: []const C.SortKey, a: rows.Source, a_row: usize, b: rows.Source, b_row: usize) std.math.Order {
    for (by, 0..) |key, i| {
        const found = orderBy(key, a.value(i, a_row), b.value(i, b_row));
        if (found != .eq) return found;
    }
    return .eq;
}

fn orderBy(key: C.SortKey, a: ?rows.Value, b: ?rows.Value) std.math.Order {
    return rows.order(a, b, key.direction == .desc, key.nulls == .first);
}

fn checkSchema(schema: C.Schema, cols: []const C.Column) error{SchemaMismatch}!void {
    if (cols.len != schema.len) return error.SchemaMismatch;
    for (schema, cols) |f, col| {
        if (f.lane() != rows.columnType(col)) return error.SchemaMismatch;
    }
}

pub const SortStore = struct {
    const Reply = stage.Reply(@This());
    allocator: Allocator,
    schema: C.Schema,
    plan: C.SortPlan,
    /// How many rows are wanted, those that OFFSET skips included. Null for all.
    cap: ?usize,
    evaluator: C.Evaluator,
    workers: []Worker,
    /// The product: one block for each column of a tile.
    sorted: Scratch,

    // For a read that goes best first, under the lock:
    lock: std.Io.Mutex = .init,
    /// The visits before this one are all in, and `first` holds the best rows of them together.
    next: u64 = 0,
    first: Held,
    /// What visit `next` and those after it brought, as far as they have ended.
    waiting: std.ArrayList(?Visit) = .empty,
    /// Nothing more counts: there was enough, or putting visits together failed halfway. Doing that again could count
    /// rows twice.
    enough: bool = false,
    broken: bool = false,

    const Visit = struct { held: Held, rest: C.Rest };

    pub const Worker = struct {
        shared: *SortStore,
        held: Held,
        scratch: Scratch,

        pub fn tile(w: *Worker, input: C.Tile) !Reply {
            const s = w.shared;
            if (input.len == 0 or s.cap == 0) return .{};
            try checkSchema(s.schema, input.columns);

            w.scratch.clear();
            const lease: C.Lease = .{ .allocator = w.scratch.allocator(), .bytes = 0 };
            const keys = try lease.allocator.alloc(C.Column, s.plan.keys.len);
            for (s.plan.keys, keys) |key, *column| column.* = try s.evaluator.eval(key.expr, input, lease);
            const held = &w.held;
            if (held.keys == null and keys.len > 0) held.keys = try .initColumns(s.allocator, keys);

            const cap = s.cap orelse {
                _ = try held.rows.append(input);
                if (held.keys) |*all| _ = try all.appendCols(keys, input);
                return .{};
            };
            for (0..input.len) |r| if (C.isSet(input.keep, r)) {
                const at: C.Position = .{ .segment = input.segment, .row = try std.math.add(u64, input.first, r) };
                try held.offer(s, .{ .columns = input.columns }, .{ .columns = keys }, r, at);
            };
            if (!held.best and held.rows.len >= cap) try held.keepBest(s);
            return .{};
        }

        pub fn endSegment(w: *Worker, segment: u64, rest: ?C.Rest) !Reply {
            const s = w.shared;
            const visit: Visit = .{ .held = w.held, .rest = rest orelse return .{} };
            if (s.cap == null) return .{};
            s.lock.lockUncancelable(futex_io);
            defer s.lock.unlock(futex_io);
            if (s.enough or s.broken) return .{};
            errdefer s.broken = true;
            const n: usize = @intCast(segment - s.next);
            while (s.waiting.items.len <= n) try s.waiting.append(s.allocator, null);
            const fresh: Held = try .init(s);
            s.waiting.items[n] = visit;
            w.held = fresh;
            return .{ .enough = try s.settle() };
        }
    };

    /// Put together what is in without a gap. The answer is the last visit that matters, once that is certain.
    fn settle(s: *SortStore) !?u64 {
        const cap = s.cap.?;
        while (s.waiting.items.len > 0) {
            const visit = if (s.waiting.items[0]) |*visit| visit else return null;
            const first = &s.first;
            const more = &visit.held;
            if (first.keys == null) if (more.keys) |*keys| {
                first.keys = try .initLike(s.allocator, keys);
            };
            for (0..more.rows.len) |r|
                try first.offer(s, .{ .set = &more.rows }, more.keySource(), r, more.rows.positions.items[r]);
            if (first.rows.len > cap or (first.rows.len == cap and !first.best)) try first.keepBest(s);
            const best = visit.rest.best;
            visit.held.deinit();
            _ = s.waiting.orderedRemove(0);
            s.next += 1;
            // A row that is equal in the first key could still come first by another key, or by its place in the file.
            if (best) |column| if (first.best) {
                const last = first.keys.?.value(0, cap - 1);
                if (orderBy(s.plan.keys[0], last, rows.value(column, 0)) != .lt) continue;
                s.enough = true;
                s.freeWaiting();
                return s.next - 1;
            };
        }
        return null;
    }

    fn freeWaiting(s: *SortStore) void {
        for (s.waiting.items) |*visit| if (visit.*) |*one| one.held.deinit();
        s.waiting.clearAndFree(s.allocator);
    }

    pub fn seal(s: *SortStore) !C.Outcome {
        const a = s.allocator;
        // Once there was enough, what the workers still hold comes from segments that don't count.
        if (s.enough) for (s.workers) |*w| w.held.clear();
        var total = s.first.rows.len;
        for (s.workers) |*w| total += w.held.rows.len;
        const refs = try a.alloc(Ref, total);
        defer a.free(refs);
        var n: usize = 0;
        for (0..s.workers.len + 1) |i| {
            const held = if (i < s.workers.len) &s.workers[i].held else &s.first;
            for (0..held.rows.len) |r| {
                refs[n] = .{ .held = held, .row = r };
                n += 1;
            }
        }
        std.mem.sortUnstable(Ref, refs, @as(*const SortStore, s), Ref.before);
        const from = @min(s.plan.offset, refs.len);
        const wanted = refs[from..if (s.plan.limit) |limit| @min(refs.len, from +| limit) else refs.len];

        // The keys have done their work, and the tiles need the room.
        for (s.workers) |*w| {
            dropKeys(&w.held);
            w.scratch.release();
        }
        dropKeys(&s.first);

        const arena = s.sorted.allocator();
        const tiles = try arena.alloc(C.Tile, std.math.divCeil(usize, wanted.len, tile_rows) catch unreachable);
        for (tiles, 0..) |*tile, i| {
            const at = i * tile_rows;
            const slice = wanted[at..@min(at + tile_rows, wanted.len)];
            const columns = try arena.alloc(C.Column, s.schema.len);
            for (s.schema, columns, 0..) |field, *column, slot| {
                column.* = try rows.columnFrom(arena, field.lane(), slice.len, Picked{ .refs = slice, .slot = slot }, true);
            }
            tile.* = .{ .columns = columns, .len = slice.len, .first = at };
        }
        for (s.workers) |*w| w.held.clear();
        s.first.clear();
        return .{ .sealed = .{ .rows = .{ .tiles = tiles } } };
    }

    const Picked = struct {
        refs: []const Ref,
        slot: usize,

        pub fn at(p: Picked, i: usize) ?rows.Value {
            return p.refs[i].held.rows.value(p.slot, p.refs[i].row);
        }
    };

    fn dropKeys(held: *Held) void {
        if (held.keys) |*keys| keys.deinit();
        held.keys = null;
    }

    pub fn deinit(s: *SortStore) void {
        const a = s.allocator;
        for (s.workers) |*w| {
            w.held.deinit();
            w.scratch.deinit();
        }
        s.freeWaiting();
        s.first.deinit();
        a.free(s.workers);
        s.sorted.deinit();
        a.destroy(s);
    }
};

pub fn start(
    step: C.Step,
    _: []const C.Product,
    lease: C.Lease,
    workers: usize,
    evaluator: C.Evaluator,
) anyerror!C.RunningStep {
    const plan = switch (step.op) {
        .sort => |s| s,
        else => return error.InvalidStepOp,
    };
    if (workers == 0) return error.InvalidWorkers;
    const a = lease.allocator;
    const s = try a.create(SortStore);
    errdefer a.destroy(s);
    s.* = .{
        .allocator = a,
        .schema = step.schema,
        .plan = plan,
        .cap = if (plan.limit) |limit| plan.offset +| limit else null,
        .evaluator = evaluator,
        .workers = &.{},
        .sorted = .init(a, 0),
        .first = undefined,
    };
    s.first = try .init(s);
    errdefer s.first.deinit();
    const list = try a.alloc(SortStore.Worker, workers);
    errdefer a.free(list);
    var made: usize = 0;
    errdefer for (list[0..made]) |*w| w.held.deinit();
    for (list) |*w| {
        w.* = .{ .shared = s, .held = try .init(s), .scratch = .of(a, lease.bytes, workers) };
        made += 1;
    }
    s.workers = list;
    return stage.running(SortStore, s);
}

// ---------------------------------------------------------------------------
// Tests: ordered sort (multi-tile, out-of-order segments, NULLs, ties, dicts,
// computed key, limit/offset), bounded top-N memory & compaction under tight
// budget, key-less CTE materialization in Position order, empty input, and OOM.
// ---------------------------------------------------------------------------

const ColEval = struct {
    fn eval(_: *const anyopaque, id: C.ProgramId, tile: C.Tile, scratch: C.Lease) anyerror!C.Column {
        if (id == C.ProgramId.of(99)) {
            const src = tile.columns[0];
            const out = try scratch.allocator.alloc(i64, tile.len);
            for (src.data.int, out) |v, *o| o.* = -v;
            return .{ .valid = src.valid, .data = .{ .int = out } };
        }
        return tile.columns[id.index()];
    }
};
const col_eval: C.Evaluator = .{ .ctx = &col_eval, .evaluate = ColEval.eval };

fn runSortScenario(a: Allocator) !void {
    const schema = [_]C.Field{
        .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "tag", .meaning = .text, .nullable = true },
        .{ .name = "v", .meaning = .{ .float = .f64 }, .nullable = true },
    };
    const keys = [_]C.SortKey{
        .{ .expr = .of(0), .direction = .desc, .nulls = .last },
        .{ .expr = .of(1), .direction = .asc, .nulls = .first },
    };
    const step: C.Step = .{
        .relation = .of(0),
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
        .{ .data = .{ .bytes = &t2_tag } },
        .{ .data = .{ .double = &t2_v } },
    };
    const w2 = st.worker(st.ctx, 2);
    _ = try w2.tile(w2.ctx, .{ .columns = &t2_cols, .len = 2, .segment = 2, .first = 0 });

    const dict1 = [_]C.Text{ "alpha", "gamma" };
    const t1_k = [_]i64{ 20, 10, 20 };
    const t1_tag_codes = [_]u32{ 1, 0, 0 };
    const t1_v = [_]f64{ 2.0, 3.0, 4.0 };
    const t1_cols = [_]C.Column{
        .{ .data = .{ .int = &t1_k } },
        .{ .data = .{ .dictionary = .{ .values = .{ .bytes = &dict1 }, .codes = &t1_tag_codes } } },
        .{ .data = .{ .double = &t1_v } },
    };
    const w1 = st.worker(st.ctx, 1);
    _ = try w1.tile(w1.ctx, .{ .columns = &t1_cols, .len = 3, .segment = 1, .first = 0 });

    const dict0 = [_]C.Text{ "beta", "alpha" };
    const t0_k = [_]i64{ 10, 999, 10, 0 };
    const t0_k_valid = [_]u64{0b0111};
    const t0_tag_codes = [_]u32{ 0, 1, 1, 0 };
    const t0_tag_valid = [_]u64{0b1011};
    const t0_v = [_]f64{ 1.5, 9.9, -0.0, std.math.nan(f64) };
    const t0_keep = [_]u64{0b1101};
    const t0_cols = [_]C.Column{
        .{ .valid = &t0_k_valid, .data = .{ .int = &t0_k } },
        .{ .valid = &t0_tag_valid, .data = .{ .dictionary = .{ .values = .{ .bytes = &dict0 }, .codes = &t0_tag_codes } } },
        .{ .data = .{ .double = &t0_v } },
    };
    const w0 = st.worker(st.ctx, 0);
    _ = try w0.tile(w0.ctx, .{ .columns = &t0_cols, .len = 4, .segment = 0, .first = 0, .keep = &t0_keep });

    const out = try st.seal(st.ctx);
    const tiles = out.sealed.rows.tiles;
    try std.testing.expectEqual(@as(usize, 1), tiles.len);
    const t = tiles[0];
    try std.testing.expectEqual(@as(usize, 5), t.len);
    try std.testing.expectEqualSlices(i64, &.{ 20, 10, 10, 10, 10 }, t.columns[0].data.int);
    try std.testing.expectEqualStrings("gamma", t.columns[1].data.bytes[0]);
    try std.testing.expect(!rows.valid(t.columns[1].valid, 1));
    try std.testing.expectEqualStrings("alpha", t.columns[1].data.bytes[2]);
    try std.testing.expectEqualStrings("beta", t.columns[1].data.bytes[3]);
    try std.testing.expectEqualStrings("beta", t.columns[1].data.bytes[4]);
    try std.testing.expectEqual(@as(f64, 1.5), t.columns[2].data.double[3]);
    try std.testing.expectEqual(@as(f64, 5.0), t.columns[2].data.double[4]);
}

test "sort: ordered multi-tile, out-of-order segments, NULLs, ties, dicts, limit/offset, and OOM" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runSortScenario, .{});
}

fn runBoundedCompactionScenario(a: Allocator) !void {
    const schema = [_]C.Field{
        .{ .name = "k", .meaning = .{ .int = .{} } },
        .{ .name = "s", .meaning = .text },
    };
    const keys = [_]C.SortKey{.{ .expr = .of(0), .direction = .desc, .nulls = .last }};
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = 5, .offset = 2 } },
    };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 1, col_eval);
    defer st.deinit(st.ctx);
    const w = st.worker(st.ctx, 0);

    // Feed 200 ascending rows (adversarial for DESC) across 4 tiles so compaction runs multiple times.
    var ks: [50]i64 = undefined;
    var ss: [50]C.Text = undefined;
    var bufs: [50][16]u8 = undefined;
    for (0..4) |ti| {
        for (0..50) |j| {
            const u: usize = ti * 50 + j;
            const v: i64 = @intCast(u);
            ks[j] = v;
            ss[j] = std.fmt.bufPrint(&bufs[j], "row_{d:0>4}", .{u}) catch unreachable;
        }
        const cols = [_]C.Column{
            .{ .data = .{ .int = &ks } },
            .{ .data = .{ .bytes = &ss } },
        };
        _ = try w.tile(w.ctx, .{ .columns = &cols, .len = 50, .segment = @intCast(ti), .first = 0 });
    }
    const out = try st.seal(st.ctx);
    const t = out.sealed.rows.tiles[0];
    try std.testing.expectEqual(@as(usize, 5), t.len);
    try std.testing.expectEqualSlices(i64, &.{ 197, 196, 195, 194, 193 }, t.columns[0].data.int);
    try std.testing.expectEqualStrings("row_0197", t.columns[1].data.bytes[0]);
    try std.testing.expectEqualStrings("row_0193", t.columns[1].data.bytes[4]);
}

test "sort: bounded top-N compaction OOM safety" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runBoundedCompactionScenario, .{});
}

/// Counts what is out, and the most that ever was.
const Tracked = struct {
    inner: Allocator,
    live: usize = 0,
    peak: usize = 0,

    fn allocator(self: *@This()) Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = allocFn,
            .resize = resizeFn,
            .remap = remapFn,
            .free = freeFn,
        } };
    }
    fn allocFn(ctx: *anyopaque, n: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        const p = self.inner.rawAlloc(n, alignment, ra) orelse return null;
        self.live += n;
        if (self.live > self.peak) self.peak = self.live;
        return p;
    }
    fn resizeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) bool {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        if (!self.inner.rawResize(buf, alignment, new_len, ra)) return false;
        self.live = self.live - buf.len + new_len;
        if (self.live > self.peak) self.peak = self.live;
        return true;
    }
    fn remapFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        const p = self.inner.rawRemap(buf, alignment, new_len, ra) orelse return null;
        self.live = self.live - buf.len + new_len;
        if (self.live > self.peak) self.peak = self.live;
        return p;
    }
    fn freeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        self.live -= buf.len;
        self.inner.rawFree(buf, alignment, ra);
    }
};

test "sort: bounded top-N keeps memory tiny over 100k rows with ties across segments" {
    var tracked: Tracked = .{ .inner = std.testing.allocator };
    const schema = [_]C.Field{
        .{ .name = "k", .meaning = .{ .int = .{} } },
        .{ .name = "id", .meaning = .{ .int = .{} } },
        .{ .name = "payload", .meaning = .text },
    };
    const keys = [_]C.SortKey{.{ .expr = .of(0), .direction = .desc, .nulls = .last }};
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = 5, .offset = 0 } },
    };
    const st = try start(step, &.{}, .{ .allocator = tracked.allocator(), .bytes = 1 << 20 }, 2, col_eval);
    defer st.deinit(st.ctx);

    // 100,000 rows (400 tiles x 250) with 64-byte text payloads (~8 MB raw if kept whole).
    // Equal top keys (k = 99999) appear in segments 10, 50, 200 (fed out of order).
    var ks: [250]i64 = undefined;
    var ids: [250]i64 = undefined;
    var ps: [250]C.Text = undefined;
    const blob: [64]u8 = @splat('x');
    for (0..400) |ti| {
        const seg = 399 - ti; // reverse segment arrival order
        for (0..250) |j| {
            const id: i64 = @intCast(seg * 250 + j);
            ks[j] = if ((seg == 10 and j == 3) or (seg == 50 and j == 7) or (seg == 200 and j == 1))
                99999
            else
                @mod(id * 2654435761, 90000);
            ids[j] = id;
            ps[j] = &blob;
        }
        const cols = [_]C.Column{
            .{ .data = .{ .int = &ks } },
            .{ .data = .{ .int = &ids } },
            .{ .data = .{ .bytes = &ps } },
        };
        const w = st.worker(st.ctx, ti % 2);
        _ = try w.tile(w.ctx, .{ .columns = &cols, .len = 250, .segment = @intCast(seg), .first = 0 });
    }

    const out = try st.seal(st.ctx);
    const t = out.sealed.rows.tiles[0];
    try std.testing.expectEqual(@as(usize, 5), t.len);
    // Top 3 must be the 3 tied k=99999 rows in ascending Position order (seg 10, 50, 200).
    try std.testing.expectEqualSlices(i64, &.{ 99999, 99999, 99999 }, t.columns[0].data.int[0..3]);
    try std.testing.expectEqualSlices(i64, &.{ 10 * 250 + 3, 50 * 250 + 7, 200 * 250 + 1 }, t.columns[1].data.int[0..3]);
    // Peak memory across 100k rows (~8 MB raw) must stay well under 256 KB.
    try std.testing.expect(tracked.peak < 256 * 1024);
}

test "sort: empty keys seals rows in logical Position order (reusable CTE materialization)" {
    const schema = [_]C.Field{.{ .name = "id", .meaning = .{ .int = .{} } }};
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{} },
    };
    const st = try start(step, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 3, col_eval);
    defer st.deinit(st.ctx);

    const s2 = [_]i64{ 50, 60 };
    const s0 = [_]i64{ 10, 20 };
    const s1 = [_]i64{ 30, 40 };
    _ = try st.worker(st.ctx, 2).tile(st.worker(st.ctx, 2).ctx, .{ .columns = &.{.{ .data = .{ .int = &s2 } }}, .len = 2, .segment = 2 });
    _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{ .columns = &.{.{ .data = .{ .int = &s0 } }}, .len = 2, .segment = 0 });
    _ = try st.worker(st.ctx, 1).tile(st.worker(st.ctx, 1).ctx, .{ .columns = &.{.{ .data = .{ .int = &s1 } }}, .len = 2, .segment = 1 });

    const out = try st.seal(st.ctx);
    try std.testing.expectEqualSlices(i64, &.{ 10, 20, 30, 40, 50, 60 }, out.sealed.rows.tiles[0].columns[0].data.int);
}

test "sort: computed key via Evaluator, limit 0, offset past end, and empty input" {
    const schema = [_]C.Field{.{ .name = "k", .meaning = .{ .int = .{} } }};
    const keys = [_]C.SortKey{.{ .expr = .of(99), .direction = .asc, .nulls = .last }};
    const step: C.Step = .{
        .relation = .of(0),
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
        _ = try w.tile(w.ctx, .{ .columns = &.{.{ .data = .{ .int = &ks } }}, .len = 4 });
        const out = try st.seal(st.ctx);
        try std.testing.expectEqualSlices(i64, &.{ 9, 3, 2, 1 }, out.sealed.rows.tiles[0].columns[0].data.int);
    }

    // Offset past end seals empty rows
    {
        const s_off: C.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = &schema, .op = .{ .sort = .{ .keys = &keys, .limit = 5, .offset = 10 } } };
        const st = try start(s_off, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 1, col_eval);
        defer st.deinit(st.ctx);
        const ks = [_]i64{ 1, 2, 3 };
        _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{ .columns = &.{.{ .data = .{ .int = &ks } }}, .len = 3 });
        try std.testing.expectEqual(@as(usize, 0), (try st.seal(st.ctx)).sealed.rows.tiles.len);
    }

    // Ordered sort with limit = 0 seals empty rows
    {
        const s0: C.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = &schema, .op = .{ .sort = .{ .keys = &keys, .limit = 0 } } };
        const st = try start(s0, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 2, col_eval);
        defer st.deinit(st.ctx);
        const ks = [_]i64{ 1, 2 };
        _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{ .columns = &.{.{ .data = .{ .int = &ks } }}, .len = 2 });
        try std.testing.expectEqual(@as(usize, 0), (try st.seal(st.ctx)).sealed.rows.tiles.len);
    }
}

// ---- reading best first ----

/// A segment as a reader that goes best first hands it over: `place` is where it stands in the file, `rest` the best
/// value that its footers promise for all segments after it.
const Stop = struct { place: u64, values: []const ?i64, rest: ?i64 };

const Early = struct { rows: []const i64, enough: ?u64 };

/// The first rows by value, and by place where that is equal. The segments end in the order `ends`, each at the worker
/// that comes with it. A row's second column says where it was in the file: its segment times 100, and its row.
fn firstOf(a: Allocator, plan: C.SortPlan, visits: []const Stop, ends: []const usize, workers: usize) !Early {
    const schema: C.Schema = &.{ .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = true }, .{ .name = "at", .meaning = .{ .int = .{} } } };
    const step: C.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = schema, .op = .{ .sort = plan } };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, workers, col_eval);
    defer st.deinit(st.ctx);
    var enough: ?u64 = null;
    for (ends) |n| {
        const reply = try give(st, &visits[n], n, n % workers);
        if (reply.enough) |last| {
            try std.testing.expectEqual(null, enough);
            enough = last;
        }
    }
    const tiles = (try st.seal(st.ctx)).sealed.rows.tiles;
    const found = if (tiles.len == 0) &.{} else tiles[0].columns[1].data.int;
    return .{ .rows = try std.testing.allocator.dupe(i64, found), .enough = enough };
}

/// The rows of visit `n`, a tile for each, and its end.
fn give(st: C.RunningStep, visit: *const Stop, n: usize, worker: usize) !C.Reply {
    const w = st.worker(st.ctx, worker);
    for (visit.values, 0..) |value, r| {
        const v = [1]i64{value orelse 0};
        const at = [1]i64{@intCast(visit.place * 100 + r)};
        const columns = [_]C.Column{
            .{ .valid = if (value == null) &.{0} else &.{}, .data = .{ .int = &v } },
            .{ .data = .{ .int = &at } },
        };
        _ = try w.tile(w.ctx, .{ .columns = &columns, .len = 1, .segment = visit.place, .first = r });
    }
    const best: ?C.Column = if (visit.rest) |*rest| .{ .data = .{ .int = rest[0..1] } } else null;
    return w.endSegment(w.ctx, n, .{ .best = best });
}

const smallest: []const C.SortKey = &.{.{ .expr = .of(0), .direction = .asc, .nulls = .last }};

fn expectFirst(plan: C.SortPlan, visits: []const Stop, ends: []const usize, want: []const i64, enough: ?u64) !void {
    for ([_]usize{ 1, 2, 3 }) |workers| {
        const got = try firstOf(std.testing.allocator, plan, visits, ends, workers);
        defer std.testing.allocator.free(got.rows);
        try std.testing.expectEqualSlices(i64, want, got.rows);
        try std.testing.expectEqual(enough, got.enough);
    }
}

test "sort: a footer that promises too little gives the same rows whichever worker was quick" {
    // The second segment holds a 1, though its footer says that nothing is under 10.
    const visits = [_]Stop{ .{ .place = 0, .values = &.{5}, .rest = 10 }, .{ .place = 1, .values = &.{1}, .rest = null } };
    const one: C.SortPlan = .{ .keys = smallest, .limit = 1 };
    try expectFirst(one, &visits, &.{ 0, 1 }, &.{0}, 0);
    try expectFirst(one, &visits, &.{ 1, 0 }, &.{0}, 0);
    // Two rows are wanted, so both count, and then what is there is what is true.
    const two: C.SortPlan = .{ .keys = smallest, .limit = 1, .offset = 1 };
    try expectFirst(two, &visits, &.{ 0, 1 }, &.{0}, null);
    try expectFirst(two, &visits, &.{ 1, 0 }, &.{0}, null);
}

test "sort: an equal value further on in the visits but earlier in the file comes first" {
    const visits = [_]Stop{
        .{ .place = 3, .values = &.{ 1, 7 }, .rest = 1 },
        .{ .place = 0, .values = &.{ 4, 1 }, .rest = 2 },
        .{ .place = 1, .values = &.{ 2, null }, .rest = null },
    };
    for ([_][3]usize{ .{ 0, 1, 2 }, .{ 0, 2, 1 }, .{ 1, 0, 2 }, .{ 1, 2, 0 }, .{ 2, 0, 1 }, .{ 2, 1, 0 } }) |ends| {
        try expectFirst(.{ .keys = smallest, .limit = 1 }, &visits, &ends, &.{1}, 1);
        try expectFirst(.{ .keys = smallest, .limit = 2 }, &visits, &ends, &.{ 1, 300 }, 1);
        try expectFirst(.{ .keys = smallest, .limit = 9 }, &visits, &ends, &.{ 1, 300, 100, 0, 301, 101 }, null);
    }
}

test "sort: with true footers, reading best first gives the rows that reading everything gives" {
    var prng: std.Random.DefaultPrng = .init(7);
    const random = prng.random();
    for (0..400) |_| {
        const key: C.SortKey = .{
            .expr = .of(0),
            .direction = if (random.boolean()) .asc else .desc,
            .nulls = if (random.boolean()) .first else .last,
        };
        const plan: C.SortPlan = .{
            .keys = &.{key},
            .limit = random.intRangeAtMost(usize, 1, 6),
            .offset = random.uintLessThan(usize, 3),
        };
        var values: [8][5]?i64 = undefined;
        var visits: [8]Stop = undefined;
        const n = random.intRangeAtMost(usize, 1, visits.len);
        for (visits[0..n], values[0..n], 0..) |*visit, *some, place| {
            for (some) |*v| v.* = if (random.uintLessThan(u8, 6) == 0) null else random.intRangeAtMost(i64, 0, 12);
            visit.* = .{ .place = place, .values = some[0..random.uintAtMost(usize, some.len)], .rest = null };
        }
        random.shuffle(Stop, visits[0..n]);
        // The best value after each, where the footers say. A NULL there is as good as not knowing.
        var best: ?rows.Value = null;
        var known = false;
        var i = n;
        while (i > 0) {
            i -= 1;
            visits[i].rest = if (known and best != null) best.?.int else null;
            for (visits[i].values) |v| {
                const one: ?rows.Value = if (v) |x| .{ .int = x } else null;
                if (!known or orderBy(key, one, best) == .lt) best = one;
                known = true;
            }
        }
        var ends: [8]usize = undefined;
        for (ends[0..n], 0..) |*end, at| end.* = at;
        const serial = try firstOf(std.testing.allocator, plan, visits[0..n], ends[0..n], 1);
        defer std.testing.allocator.free(serial.rows);
        random.shuffle(usize, ends[0..n]);
        try expectFirst(plan, visits[0..n], ends[0..n], serial.rows, serial.enough);
        for (visits[0..n]) |*visit| visit.rest = null;
        try expectFirst(plan, visits[0..n], ends[0..n], serial.rows, null);
    }
}

fn runEarly(a: Allocator) !void {
    const visits = [_]Stop{
        .{ .place = 1, .values = &.{ 3, 1, null }, .rest = 2 },
        .{ .place = 0, .values = &.{ 2, 5 }, .rest = 6 },
        .{ .place = 2, .values = &.{ 6, 7 }, .rest = null },
    };
    const got = try firstOf(a, .{ .keys = smallest, .limit = 2 }, &visits, &.{ 1, 2, 0 }, 2);
    std.testing.allocator.free(got.rows);
}

test "sort: running out of memory while segments wait for those before them leaves nothing behind" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runEarly, .{});
}

test "sort: what failed while visits were put together is not taken up again" {
    // Doing the first visit twice would find 1 and 1, and that nothing under 3 is left.
    const visits = [_]Stop{
        .{ .place = 0, .values = &.{ 1, 2 }, .rest = 3 },
        .{ .place = 1, .values = &.{4}, .rest = 5 },
        .{ .place = 2, .values = &.{6}, .rest = null },
    };
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &.{ .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = true }, .{ .name = "at", .meaning = .{ .int = .{} } } },
        .op = .{ .sort = .{ .keys = smallest, .limit = 2 } },
    };
    var fails: usize = 0;
    while (true) : (fails += 1) {
        var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{});
        const st = try start(step, &.{}, .{ .allocator = failing.allocator(), .bytes = 1 << 20 }, 2, col_eval);
        defer st.deinit(st.ctx);
        _ = try give(st, &visits[1], 1, 1);
        failing.fail_index = failing.alloc_index + fails;
        const failed = if (give(st, &visits[0], 0, 0)) |_| false else |_| true;
        if (!failed) break;
        failing.fail_index = std.math.maxInt(usize);
        try std.testing.expectEqual(null, (try give(st, &visits[2], 2, 1)).enough);
    }
    try std.testing.expect(fails > 5);
}

test "sort: visits that never settle the matter take no memory once they are in" {
    var tracked: Tracked = .{ .inner = std.heap.smp_allocator };
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &.{ .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = true }, .{ .name = "at", .meaning = .{ .int = .{} } } },
        .op = .{ .sort = .{ .keys = smallest, .limit = 1 } },
    };
    const st = try start(step, &.{}, .{ .allocator = tracked.allocator(), .bytes = 1 << 20 }, 1, col_eval);
    defer st.deinit(st.ctx);
    for (0..100_000) |n| {
        const visit: Stop = .{ .place = 100_000 - n, .values = &.{7}, .rest = 7 };
        try std.testing.expectEqual(null, (try give(st, &visit, n, 0)).enough);
    }
    const found = (try st.seal(st.ctx)).sealed.rows.tiles[0];
    try std.testing.expectEqualSlices(i64, &.{100}, found.columns[1].data.int);
    try std.testing.expect(tracked.peak < 32 * 1024);
}
