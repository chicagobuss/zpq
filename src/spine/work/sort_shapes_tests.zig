//! SHAPES and randomized equivalence tests for bulk multi-key top-k in `sort.zig`.
//!
//! Verifies byte-for-byte identical output against a simple row-by-row reference across:
//! - all 78 `shapes.Ways` encodings (plain, dictionary with unused/duplicate entries, dirty validity tails,
//!   poisoned dropped/NULL lanes, varied tile cuts),
//! - all 5 lanes (`int`, `wide`, `double` with ±0/±inf/±NaN, `bytes`, `boolean`),
//! - all 4 direction/NULL combinations (`ASC`/`DESC` × `NULLS FIRST`/`NULLS LAST`),
//! - multi-key tie-breaking, `OFFSET`, out-of-order segments, and 1, 3, and 8 workers,
//! - and checks that every bulk top-k fast path (`sort_topk_bulk`, `sort_topk_dict`, `sort_topk_choose`) runs.
const std = @import("std");
const C = @import("../contract.zig");
const shapes = @import("../shapes.zig");
const rows = @import("rows.zig");
const sort = @import("sort.zig");
const Allocator = std.mem.Allocator;

const ColEval = struct {
    fn eval(_: *const anyopaque, id: C.ProgramId, tile: C.Tile, _: C.Lease) anyerror!C.Column {
        return tile.columns[id.index()];
    }
};
const col_eval: C.Evaluator = .{ .ctx = &col_eval, .evaluate = ColEval.eval };

const RefRow = struct {
    row: usize,
    pos: C.Position,
};

fn expectedOrder(
    a: Allocator,
    plain: C.Tile,
    positions: []const C.Position,
    plan: C.SortPlan,
) ![]usize {
    const refs = try a.alloc(RefRow, plain.len);
    defer a.free(refs);
    for (refs, 0..) |*ref, i| ref.* = .{ .row = i, .pos = positions[i] };

    const Ctx = struct {
        plain: C.Tile,
        keys: []const C.SortKey,
        fn before(ctx: @This(), x: RefRow, y: RefRow) bool {
            for (ctx.keys) |k| {
                const av = rows.value(ctx.plain.columns[k.expr.index()], x.row);
                const bv = rows.value(ctx.plain.columns[k.expr.index()], y.row);
                const ord = rows.order(av, bv, k.direction == .desc, k.nulls == .first);
                if (ord != .eq) return ord == .lt;
            }
            return x.pos.before(y.pos);
        }
    };
    std.mem.sortUnstable(RefRow, refs, Ctx{ .plain = plain, .keys = plan.keys }, Ctx.before);

    const from = @min(plan.offset, refs.len);
    const to = if (plan.limit) |lim| @min(refs.len, from +| lim) else refs.len;
    const out = try a.alloc(usize, to - from);
    for (refs[from..to], out) |ref, *dst| dst.* = ref.row;
    return out;
}

fn expectTilesMatch(plain: C.Tile, want_rows: []const usize, got_tiles: []const C.Tile) !void {
    const t = std.testing;
    var total: usize = 0;
    for (got_tiles) |tile| total += tile.len;
    try t.expectEqual(want_rows.len, total);

    var idx: usize = 0;
    for (got_tiles) |tile| {
        try shapes.check(tile, null);
        for (0..tile.len) |lane| {
            const want_r = want_rows[idx];
            idx += 1;
            for (plain.columns, tile.columns) |pcol, gcol| {
                const x = rows.value(pcol, want_r);
                const y = rows.value(gcol, lane);
                try t.expectEqual(x == null, y == null);
                if (x) |xv| {
                    const yv = y.?;
                    if (xv == .double) {
                        const xb: u64 = @bitCast(xv.double);
                        const yb: u64 = @bitCast(yv.double);
                        try t.expectEqual(xb, yb);
                    } else {
                        try t.expect(xv.equal(yv));
                    }
                }
            }
        }
    }
}

const ExampleKind = enum { mixed_nulls, all_nulls, ascending_for_desc, const_first_key };

fn makePlain(a: Allocator, kind: ExampleKind, n: usize) !C.Tile {
    const ints = try a.alloc(i64, n);
    const wides = try a.alloc(i128, n);
    const doubles = try a.alloc(f64, n);
    const texts = try a.alloc(C.Text, n);
    const bools = try a.alloc(bool, n);
    const ids = try a.alloc(i64, n);
    const words = (n + 63) / 64;
    const v0 = try a.alloc(u64, words);
    const v1 = try a.alloc(u64, words);
    @memset(v0, 0);
    @memset(v1, 0);

    const pos_qnan = std.math.nan(f64);
    const neg_qnan: f64 = @bitCast(@as(u64, @bitCast(pos_qnan)) | (@as(u64, 1) << 63));
    const specials = [_]f64{ -std.math.inf(f64), -1.5, -0.0, 0.0, 1.5, std.math.inf(f64), pos_qnan, neg_qnan };
    const words_txt = [_]C.Text{ "", "a", "alpha", "beta", "gamma", "somewhat longer than eight" };
    var prng: std.Random.DefaultPrng = .init(0x5eed_cafe);
    const rand = prng.random();

    for (0..n) |i| {
        ids[i] = @intCast(i);
        switch (kind) {
            .mixed_nulls => {
                ints[i] = @intCast(rand.intRangeAtMost(i64, -12, 12));
                wides[i] = (@as(i128, @intCast(@mod(@as(i64, @intCast(i * 37)), 17) - 8)) << 64) + @as(i128, @intCast(i % 5));
                doubles[i] = specials[rand.uintLessThan(usize, specials.len)];
                texts[i] = words_txt[rand.uintLessThan(usize, words_txt.len)];
                bools[i] = rand.boolean();
                if (i % 5 != 0) v0[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                if (i % 7 != 2) v1[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            },
            .all_nulls => {
                ints[i] = @intCast(i);
                wides[i] = @intCast(i);
                doubles[i] = @floatFromInt(i);
                texts[i] = "never";
                bools[i] = i % 2 == 0;
            },
            .ascending_for_desc => {
                ints[i] = @intCast(i);
                wides[i] = @intCast(i);
                doubles[i] = @floatFromInt(i);
                texts[i] = words_txt[i % words_txt.len];
                bools[i] = i > n / 2;
                v0[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                v1[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            },
            .const_first_key => {
                ints[i] = if (i % 257 == 0) 43 else 42;
                wides[i] = @intCast(rand.intRangeAtMost(i64, -50, 50));
                doubles[i] = specials[rand.uintLessThan(usize, specials.len)];
                texts[i] = words_txt[rand.uintLessThan(usize, words_txt.len)];
                bools[i] = rand.boolean();
                if (i % 13 != 0) v0[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                if (i % 11 != 0) v1[i / 64] |= @as(u64, 1) << @intCast(i % 64);
            },
        }
    }
    const valid0: []const u64 = if (kind == .ascending_for_desc) &.{} else v0;
    const valid1: []const u64 = if (kind == .ascending_for_desc) &.{} else v1;

    return .{ .len = n, .columns = try a.dupe(C.Column, &.{
        .{ .valid = valid0, .data = .{ .int = ints } },
        .{ .valid = valid1, .data = .{ .wide = wides } },
        .{ .valid = valid0, .data = .{ .double = doubles } },
        .{ .valid = valid1, .data = .{ .bytes = texts } },
        .{ .valid = valid0, .data = .{ .boolean = bools } },
        .{ .data = .{ .int = ids } },
    }) };
}

const test_schema = [_]C.Field{
    .{ .name = "i", .meaning = .{ .int = .{} }, .nullable = true },
    .{ .name = "w", .meaning = .{ .decimal = .{ .precision = 38, .scale = 0 } }, .nullable = true },
    .{ .name = "d", .meaning = .{ .float = .f64 }, .nullable = true },
    .{ .name = "s", .meaning = .text, .nullable = true },
    .{ .name = "b", .meaning = .boolean, .nullable = true },
    .{ .name = "id", .meaning = .{ .int = .{} } },
};

test "sort shapes: bulk multi-key top-k matches slow reference across all 78 shapes and all fast paths run" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();

    const plans = [_]C.SortPlan{
        // Single-key across all 5 lanes and all 4 dir/null combos, with and without OFFSET.
        .{ .keys = &.{.{ .expr = .of(0), .direction = .desc, .nulls = .last }}, .limit = 10, .offset = 0 },
        .{ .keys = &.{.{ .expr = .of(0), .direction = .asc, .nulls = .first }}, .limit = 7, .offset = 5 },
        .{ .keys = &.{.{ .expr = .of(1), .direction = .desc, .nulls = .first }}, .limit = 8, .offset = 3 },
        .{ .keys = &.{.{ .expr = .of(2), .direction = .asc, .nulls = .last }}, .limit = 9, .offset = 2 },
        .{ .keys = &.{.{ .expr = .of(2), .direction = .desc, .nulls = .first }}, .limit = 1, .offset = 0 },
        .{ .keys = &.{.{ .expr = .of(3), .direction = .asc, .nulls = .first }}, .limit = 11, .offset = 4 },
        .{ .keys = &.{.{ .expr = .of(4), .direction = .desc, .nulls = .last }}, .limit = 6, .offset = 2 },
        // Multi-key (2 and 3 keys) with ties and mixed lanes + NULL placements.
        .{ .keys = &.{
            .{ .expr = .of(0), .direction = .asc, .nulls = .last },
            .{ .expr = .of(2), .direction = .desc, .nulls = .first },
        }, .limit = 12, .offset = 4 },
        .{ .keys = &.{
            .{ .expr = .of(4), .direction = .asc, .nulls = .first },
            .{ .expr = .of(3), .direction = .desc, .nulls = .last },
            .{ .expr = .of(1), .direction = .asc, .nulls = .last },
        }, .limit = 10, .offset = 3 },
        // cap > chunk_rows (1024): spans multiple chunks before held.best becomes true.
        .{ .keys = &.{.{ .expr = .of(0), .direction = .asc, .nulls = .last }}, .limit = 1100, .offset = 200 },
    };

    var seen_bulk = false;
    var seen_dict = false;
    var seen_choose = false;

    for (std.enums.values(ExampleKind)) |kind| {
        const plain = try makePlain(arena.allocator(), kind, 2300);
        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();

        var way_idx: usize = 0;
        while (ways.next()) |way| : (way_idx += 1) {
            errdefer {
                std.debug.print("kind={t}\n", .{kind});
                way.print();
            }
            const plan = plans[way_idx % plans.len];
            const workers = ([_]usize{ 1, 3, 8 })[way_idx % 3];

            const step: C.Step = .{
                .relation = .of(0),
                .inputs = &.{},
                .schema = &test_schema,
                .op = .{ .sort = plan },
            };
            const st = try sort.start(step, &.{}, .{ .allocator = t.allocator, .bytes = 4 << 20 }, workers, col_eval);
            defer st.deinit(st.ctx);

            const positions = try t.allocator.alloc(C.Position, plain.len);
            defer t.allocator.free(positions);

            for (&shapes.ran) |*flag| flag.store(false, .monotonic);

            var tile_idx: usize = 0;
            while (try way.next()) |tile| : (tile_idx += 1) {
                // Reverse segment numbers on odd ways so earlier segments arrive after later ones (`!strict_pos`).
                var fed = tile;
                if (way_idx % 2 == 1) fed.segment = 10_000 -| tile.segment;
                for (0..fed.len) |lane| {
                    if (way.row(lane)) |row| {
                        positions[row] = .{ .segment = fed.segment, .row = fed.first + lane };
                    }
                }
                const w = st.worker(st.ctx, tile_idx % workers);
                _ = try w.tile(w.ctx, fed);
            }

            if (shapes.ran[@backingInt(shapes.Path.sort_topk_bulk)].load(.monotonic)) seen_bulk = true;
            if (shapes.ran[@backingInt(shapes.Path.sort_topk_dict)].load(.monotonic)) seen_dict = true;
            if (shapes.ran[@backingInt(shapes.Path.sort_topk_choose)].load(.monotonic)) seen_choose = true;

            const out = try st.seal(st.ctx);
            const want = try expectedOrder(t.allocator, plain, positions, plan);
            defer t.allocator.free(want);
            try expectTilesMatch(plain, want, out.sealed.rows.tiles);
        }
    }

    try t.expect(seen_bulk);
    try t.expect(seen_dict);
    try t.expect(seen_choose);
}

test "sort shapes: randomized multi-key top-k across 1, 3, and 8 workers and out-of-order segments" {
    const t = std.testing;
    var prng: std.Random.DefaultPrng = .init(0xdead_beef_42);
    const rand = prng.random();

    for (0..40) |trial| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();

        const n = rand.intRangeAtMost(usize, 1, 2500);
        const kind = std.enums.values(ExampleKind)[trial % std.enums.values(ExampleKind).len];
        const plain = try makePlain(a, kind, n);

        const n_keys = rand.intRangeAtMost(usize, 1, 3);
        var keys_buf: [3]C.SortKey = undefined;
        for (0..n_keys) |ki| {
            keys_buf[ki] = .{
                .expr = .of(rand.uintLessThan(usize, 5)),
                .direction = if (rand.boolean()) .asc else .desc,
                .nulls = if (rand.boolean()) .first else .last,
            };
        }
        const plan: C.SortPlan = .{
            .keys = keys_buf[0..n_keys],
            .limit = rand.intRangeAtMost(usize, 1, 35),
            .offset = rand.uintLessThan(usize, 15),
        };
        const workers = ([_]usize{ 1, 3, 8 })[trial % 3];

        // Split plain into random-sized tiles with shuffled segment IDs and random keep masks.
        const step: C.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &test_schema,
            .op = .{ .sort = plan },
        };
        const st = try sort.start(step, &.{}, .{ .allocator = t.allocator, .bytes = 4 << 20 }, workers, col_eval);
        defer st.deinit(st.ctx);

        const positions = try a.alloc(C.Position, n);
        var segs: std.ArrayList(usize) = .empty;
        var off: usize = 0;
        var chunk_starts: std.ArrayList(usize) = .empty;
        var chunk_lens: std.ArrayList(usize) = .empty;
        while (off < n) {
            const cl = @min(n - off, rand.intRangeAtMost(usize, 1, 1200));
            try chunk_starts.append(a, off);
            try chunk_lens.append(a, cl);
            try segs.append(a, segs.items.len);
            off += cl;
        }
        rand.shuffle(usize, segs.items);

        for (segs.items, 0..) |idx, order_i| {
            const c_start = chunk_starts.items[idx];
            const c_len = chunk_lens.items[idx];
            // Build a sub-tile slice with exact row alignment (plain columns shifted by c_start).
            var sub_cols: [6]C.Column = undefined;
            for (plain.columns, &sub_cols) |pcol, *scol| {
                const sub_words = (c_len + 63) / 64;
                const sub_valid: []const u64 = if (pcol.valid.len == 0) &.{} else blk: {
                    const vb = try a.alloc(u64, sub_words);
                    @memset(vb, 0);
                    for (0..c_len) |j| {
                        if (C.isSet(pcol.valid, c_start + j)) vb[j / 64] |= @as(u64, 1) << @intCast(j % 64);
                    }
                    break :blk vb;
                };
                scol.* = .{
                    .valid = sub_valid,
                    .data = switch (pcol.data) {
                        .int => |v| .{ .int = v[c_start..][0..c_len] },
                        .wide => |v| .{ .wide = v[c_start..][0..c_len] },
                        .double => |v| .{ .double = v[c_start..][0..c_len] },
                        .bytes => |v| .{ .bytes = v[c_start..][0..c_len] },
                        .boolean => |v| .{ .boolean = v[c_start..][0..c_len] },
                        else => unreachable,
                    },
                };
            }
            const seg: u64 = @intCast(idx);
            const first: u64 = @intCast(c_start);
            for (0..c_len) |j| positions[c_start + j] = .{ .segment = seg, .row = first + j };
            const w = st.worker(st.ctx, order_i % workers);
            _ = try w.tile(w.ctx, .{
                .columns = &sub_cols,
                .len = c_len,
                .segment = seg,
                .first = first,
            });
        }

        const out = try st.seal(st.ctx);
        const want = try expectedOrder(a, plain, positions, plan);
        try expectTilesMatch(plain, want, out.sealed.rows.tiles);
    }
}

test "sort shapes: position u64 overflow only triggers on kept lanes" {
    const t = std.testing;
    const schema = [_]C.Field{.{ .name = "k", .meaning = .{ .int = .{} } }};
    const keys = [_]C.SortKey{.{ .expr = .of(0), .direction = .asc, .nulls = .last }};
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = 1 } },
    };
    const st = try sort.start(step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, 1, col_eval);
    defer st.deinit(st.ctx);
    const w = st.worker(st.ctx, 0);

    const ks = [_]i64{ 5, 1, 2 };
    const cols = [_]C.Column{.{ .data = .{ .int = &ks } }};
    // Lane 2 would overflow u64, but only lane 0 is kept -> must succeed.
    const keep0 = [_]u64{0b001};
    _ = try w.tile(w.ctx, .{ .columns = &cols, .len = 3, .first = std.math.maxInt(u64) - 1, .keep = &keep0 });
    // Lane 2 is kept and overflows -> must return error.Overflow.
    const keep2 = [_]u64{0b100};
    try t.expectError(error.Overflow, w.tile(w.ctx, .{
        .columns = &cols,
        .len = 3,
        .first = std.math.maxInt(u64) - 1,
        .keep = &keep2,
    }));
}
