//! GROUP BY over the same rows, said in every way that tiles can say them, with each of the ways it finds groups.
const std = @import("std");
const c = @import("../contract.zig");
const shapes = @import("../shapes.zig");
const group = @import("group.zig");
const rows = @import("rows.zig");
const A = std.mem.Allocator;
const t = std.testing;

fn column(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, _: c.Lease) anyerror!c.Column {
    return tile.columns[id.index()];
}
const evaluator: c.Evaluator = .{ .ctx = "", .evaluate = column };

const name: c.Field = .{ .name = "name", .meaning = .text, .nullable = true };
const size: c.Field = .{ .name = "size", .meaning = .float64, .nullable = true };
const kind: c.Field = .{ .name = "kind", .meaning = .int64, .nullable = true };
const n_field: c.Field = .{ .name = "n", .meaning = .int64 };
const totals_of: c.Schema = &.{
    n_field,
    n_field,
    .{ .name = "sum(v)", .meaning = .int128, .nullable = true },
    .{ .name = "sum(d)", .meaning = .float64, .nullable = true },
};
const totals: []const c.Total = &.{
    .{ .keep = .count },
    .{ .keep = .count, .arg = .of(3) },
    .{ .keep = .int, .arg = .of(3) },
    .{ .keep = .double, .arg = .of(4) },
};

const Plan = struct {
    keys: []const c.ProgramId,
    only_counts: bool = false,
    loop: c.GroupPlan.Loop,
    /// What a worker does with rows once it has many groups: they stay its own, go to the shares, or wait for these.
    then: enum { own, shared, waiting } = .own,
};
const by_name: []const c.ProgramId = &.{.of(0)};
const by_two: []const c.ProgramId = &.{ .of(1), .of(2) };
/// So few that the rows of a block are sorted by them.
const by_kind: []const c.ProgramId = &.{.of(2)};
/// So many pairs that no table of their codes is made.
const by_both: []const c.ProgramId = &.{ .of(2), .of(0) };
const groupings = [_][]const c.ProgramId{ by_name, by_two, by_kind, by_both };
const plans = [_]Plan{
    .{ .keys = by_name, .loop = .general },
    .{ .keys = by_name, .loop = .general, .then = .shared },
    .{ .keys = by_name, .loop = .coded },
    .{ .keys = by_name, .loop = .coded, .then = .shared },
    .{ .keys = by_name, .loop = .coded, .only_counts = true },
    .{ .keys = by_name, .loop = .coded, .then = .shared, .only_counts = true },
    .{ .keys = by_name, .loop = .general, .then = .waiting },
    .{ .keys = by_name, .loop = .coded, .then = .waiting },
    .{ .keys = by_two, .loop = .general },
    .{ .keys = by_two, .loop = .coded },
    .{ .keys = by_two, .loop = .coded, .only_counts = true },
    .{ .keys = by_kind, .loop = .general },
    .{ .keys = by_kind, .loop = .coded },
    .{ .keys = by_both, .loop = .coded },
};
/// So many that a worker with little memory soon has too many, and few enough that their codes still have room.
const different = 300;

fn stepOf(comptime plan: Plan) c.Step {
    var keys: c.Schema = &.{};
    for (plan.keys) |key| keys = keys ++ .{([_]c.Field{ name, size, kind })[key.index()]};
    const some = if (plan.only_counts) 1 else totals.len;
    return .{ .relation = .of(0), .inputs = &.{}, .schema = keys ++ totals_of[0..some], .op = .{ .group = .{
        .keys = plan.keys,
        .totals = totals[0..some],
        .loop = plan.loop,
    } } };
}

const Example = enum { all_there, some_null, all_null, empty };

/// Rows of two names in turn, so that those of one share never follow one another; then of all names. Some of these come
/// first there, so in later tiles there are rows of groups that a worker has and of others.
fn example(a: A, which: Example) !c.Tile {
    const len: usize = if (which == .empty) 0 else 2300;
    const names = try a.alloc(c.Text, len);
    const sizes = try a.alloc(f64, len);
    const kinds = try a.alloc(i64, len);
    const v = try a.alloc(i64, len);
    const d = try a.alloc(f64, len);
    const bits = try a.alloc([(2300 + 63) / 64]u64, 4);
    @memset(std.mem.sliceAsBytes(bits), 0);
    const special = [_]f64{ 0.0, -0.0, 1.5, std.math.nan(f64), -std.math.nan(f64), std.math.inf(f64) };
    var random: std.Random.DefaultPrng = .init(4);
    const r = random.random();
    for (0..len) |i| {
        const which_name = if (i < 900) i % (different - 100) else r.uintLessThan(usize, different);
        const before = if (which_name % 2 == 0) "" else "a longer name ";
        names[i] = try std.fmt.allocPrint(a, "{s}{d}", .{ before, which_name });
        sizes[i] = special[r.uintLessThan(usize, special.len)];
        kinds[i] = r.uintLessThan(u32, 3);
        v[i] = r.intRangeAtMost(i64, -1000, 1000);
        d[i] = @as(f64, @floatFromInt(r.intRangeAtMost(i32, -1000, 1000))) / 4; // these add up without a rest
        for (bits) |*word| if (which == .some_null and r.uintLessThan(u8, 9) > 0) {
            word[i / 64] |= @as(u64, 1) << @intCast(i % 64);
        };
    }
    var valid: [4][]const u64 = undefined;
    for (&valid, bits) |*some, *all| some.* = if (which == .all_there or which == .empty) &.{} else all;
    return .{ .len = len, .columns = try a.dupe(c.Column, &.{
        .{ .valid = valid[0], .data = .{ .bytes = names } },
        .{ .valid = valid[1], .data = .{ .double = sizes } },
        .{ .valid = valid[2], .data = .{ .int = kinds } },
        .{ .valid = valid[3], .data = .{ .int = v } },
        .{ .data = .{ .double = d } },
    }) };
}

const Group = struct { row: usize, count: i64 = 0, with_v: i64 = 0, v: i128 = 0, d: f64 = 0 };

fn same(a: ?rows.Value, b: ?rows.Value) bool {
    return if (a) |x| if (b) |y| x.equal(y) else false else b == null;
}

/// The groups by going through the rows once, with nothing clever.
fn groupsOf(a: A, input: c.Tile, keys: []const c.ProgramId) ![]const Group {
    var out: std.ArrayList(Group) = .empty;
    for (0..input.len) |i| {
        const at = for (out.items) |*one| {
            for (keys) |key| {
                const from = input.columns[key.index()];
                if (!same(rows.value(from, one.row), rows.value(from, i))) break;
            } else break one;
        } else blk: {
            try out.append(a, .{ .row = i });
            break :blk &out.items[out.items.len - 1];
        };
        at.count += 1;
        if (rows.value(input.columns[3], i)) |x| {
            at.with_v += 1;
            at.v += x.int;
        }
        at.d += input.columns[4].data.double[i];
    }
    return out.items;
}

fn expect(want: ?rows.Value, got: ?rows.Value) !void {
    if (!same(want, got)) {
        std.debug.print("want {any}, got {any}\n", .{ want, got });
        return error.TestExpectedEqual;
    }
}

const Running = struct {
    step: c.RunningStep,
    workers: usize,
    want: []const Group,
    plan: Plan,

    fn finish(s: Running, a: A, input: c.Tile) !void {
        var more = true;
        while (more) {
            more = false;
            for (0..s.workers) |id| {
                const worker = s.step.worker(s.step.ctx, id);
                if (try worker.drain(worker.ctx) == .again) more = true;
            }
        }
        const table = (try s.step.seal(s.step.ctx)).sealed.groups;
        try t.expectEqual(s.want.len, table.len);
        const every = try a.alloc(usize, table.len);
        for (every, 0..) |*index, i| index.* = i;
        const got = (try table.gather(table.ctx, every, .{ .allocator = a, .bytes = 0 })).columns;
        for (s.want, 0..) |one, i| {
            for (s.plan.keys, got[0..s.plan.keys.len]) |key, from|
                try expect(rows.value(input.columns[key.index()], one.row), rows.value(from, i));
            const calls = got[s.plan.keys.len..];
            try expect(.{ .int = one.count }, rows.value(calls[0], i));
            if (s.plan.only_counts) continue;
            try expect(.{ .int = one.with_v }, rows.value(calls[1], i));
            try expect(if (one.with_v > 0) .{ .wide = one.v } else null, rows.value(calls[2], i));
            try expect(.{ .double = one.d }, rows.value(calls[3], i));
        }
    }
};

/// For which forms of its (first) key a loop has run with which `keep`.
const Seen = std.EnumArray(shapes.Path, [shapes.Said.all.len][std.enums.values(shapes.Keep).len]bool);

test "engine group: the groups are the same in whatever way tiles say the rows, and every loop has run for each" {
    var seen: Seen = .initFill(@splat(@splat(false)));
    for (std.enums.values(Example)) |which| {
        errdefer std.debug.print("rows: {t}\n", .{which});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const plain = try example(arena.allocator(), which);
        var want: [groupings.len][]const Group = undefined;
        for (&want, groupings) |*groups, keys| groups.* = try groupsOf(arena.allocator(), plain, keys);
        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            var brief: std.heap.ArenaAllocator = .init(t.allocator);
            defer brief.deinit();
            var running: [plans.len]Running = undefined;
            var begun: usize = 0;
            defer for (running[0..begun]) |one| one.step.deinit(one.step.ctx);
            inline for (plans, &running) |plan, *one| {
                const workers = if (plan.then == .own) 1 else 3;
                // Room for what a worker knows of each code, twice in the dictionary and with some to spare. The groups
                // of a worker then take more than it may have for itself.
                const codes = 2 * different + 3;
                const bytes: usize = if (plan.then == .shared) 8 * workers * 3 * codes * @sizeOf(u32) else 1 << 40;
                const lease: c.Lease = .{ .allocator = t.allocator, .bytes = bytes };
                one.* = .{
                    .step = try group.startWith(comptime stepOf(plan), &.{}, lease, workers, evaluator, switch (plan.then) {
                        .own, .shared => null, // what such a lease gives
                        .waiting => .{
                            .own = 1,
                            .lists = .{ .plan = .{ .shares = 16, .chunk = 512 }, .waiting = 1 << 30 },
                            .cache = 1 << 20,
                        },
                    }),
                    .workers = workers,
                    .want = for (groupings, want) |keys, groups| {
                        if (keys.ptr == plan.keys.ptr) break groups;
                    } else unreachable,
                    .plan = plan,
                };
                begun += 1;
            }
            var tile_no: usize = 0;
            while (try way.next()) |tile| : (tile_no += 1) {
                for (&running, 0..) |one, number| {
                    errdefer std.debug.print("plan {d}\n", .{number});
                    shapes.forget();
                    // Segments go from one worker to the next.
                    const worker = one.step.worker(one.step.ctx, tile.segment / 2 % one.workers);
                    _ = try worker.tile(worker.ctx, tile);
                    for (std.enums.values(shapes.Path)) |path| if (shapes.rowsBy(path) > 0) {
                        const said = way.said(tile_no, one.plan.keys[0].index());
                        const form = for (shapes.Said.all, 0..) |form, i| {
                            if (std.meta.eql(form, said)) break i;
                        } else unreachable;
                        seen.getPtr(path)[form][@backingInt(way.keep(tile_no))] = true;
                    };
                }
            }
            for (running, 0..) |one, number| {
                errdefer std.debug.print("plan {d}\n", .{number});
                try one.finish(brief.allocator(), plain);
            }
        }
    }
    for (std.enums.values(shapes.Path)) |path| for (shapes.Said.all, 0..) |said, form| {
        const wanted = switch (path) {
            .group_by_key, .group_hands_over, .group_shared_by_key, .group_waits, .group_found_own, .group_split => true,
            // Both keys have to come in codes, and the other one stands beside this one.
            .group_by_grid, .group_counted_in_grid => said.data == .codes and
                shapes.Said.all[(form + shapes.Ways.apart) % shapes.Said.all.len].data == .codes,
            .group_by_code, .group_shared_by_code => said.data == .codes,
            // Too many pairs otherwise, if the other dictionary has more entries than values too.
            .group_by_pair => said.data == .codes and !said.data.codes.unused and !said.data.codes.twice,
            // What was looked up for one tile helps the next one only if the dictionary has a name.
            .group_counted => said.data == .codes and said.data.codes.named,
            // Ungrouped counts are checked in their own test below, and what settles a MIN or MAX in `settled.zig`.
            .group_count_bits,
            // What becomes of rows that wait doesn't go by the tile they came in. `group_lists_tests.zig` has more.
            .group_begins_lists,
            .group_by_run,
            .group_by_number, // `numbers.zig` has each form
            .group_left_out,
            .group_gives_rows,
            .group_all_wait,
            .group_spread,
            .group_drops_repeats,
            .group_drops_next, // `repeats.zig` has each form
            .group_sets_aside,
            .group_share_read,
            .distinct_waited,
            .distinct_bits,
            .distinct_bits_shared,
            .group_in_pieces,
            .group_settled,
            // It takes no tiles either, but what a reader has counted. `counted_tests.zig` has some.
            .group_by_times,
            // Only a plan with a join leaves keys out. `enough_tests.zig` has some.
            .group_by_enough,
            // Only a plan for the largest counts does. `cells_tests.zig` has some.
            .group_leaves_out,
            .cells_written,
            .cells_by_code,
            // Tiles this short never have so many values. `group_tests.zig` has some that do.
            .distinct_shared,
            // They take what an earlier step has made, and no tiles.
            .group_of_groups,
            .group_of_values,
            .distinct_marked,
            .limit_passes_on,
            .limit_cuts_lanes,
            .limit_cuts_kept,
            .limit_waits_whole,
            .limit_waits_kept,
            .flat_run,
            .flat_picked,
            .flat_by_code,
            .eval_tile_vec,
            .eval_tile_dict_subtree,
            .eval_tile_dict_single_code,
            .eval_tile_dict_sparse,
            .eval_arith_checked_vec,
            .eval_arith_pure_vec,
            .eval_arith_dict_lazy,
            .eval_arith_gathered,
            .eval_decimal_small,
            .eval_decimal_half,
            .eval_by_entry,
            .sort_topk_bulk,
            .sort_topk_dict,
            .sort_topk_choose,
            .first_keys_only,
            .order_dealt,
            .order_arranged,
            .bar_passed,
            .bar_dropped,
            .kept_copied,
            .kept_picked,
            .kept_checked,
            .heads_dealt,
            .heads_compared,
            .window_cut,
            .window_cut_by_value,
            .window_one_partition,
            .window_many_partitions,
            .window_other_part,
            .window_part_taken,
            .window_taken_back,
            .window_new_middle,
            .window_gone_back,
            .hash_each_value,
            .hash_through_codes,
            .join_by_number,
            .join_by_code,
            .join_by_hash,
            .join_by_entry,
            .join_passes_on,
            .join_marks,
            .join_picks_few,
            .join_hands_on_codes,
            .join_pairs,
            .join_sets_bits,
            => false,
        };
        // It takes no tile before the second one with a dictionary, and with some `keep` there is only one.
        const once = (path == .group_counted or path == .group_counted_in_grid) and
            std.mem.indexOfScalar(bool, &seen.get(path)[form], true) != null;
        if (wanted and !once) for (seen.get(path)[form], std.enums.values(shapes.Keep)) |yes, keep| if (!yes) {
            std.debug.print("{t} never ran for {any} with keep {t}\n", .{ path, said, keep });
            return error.TestUnexpectedResult;
        };
    };
}

fn evalUngrouped(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, lease: c.Lease) anyerror!c.Column {
    return switch (id.index()) {
        10 => blk: {
            const out = try lease.allocator.alloc(bool, tile.len);
            for (out, 0..) |*y, i| y.* = i % 2 == 0;
            break :blk .{ .data = .{ .boolean = out } };
        },
        11 => blk: {
            const out = try lease.allocator.alloc(bool, tile.len);
            @memset(out, false);
            break :blk .{ .data = .{ .boolean = out } };
        },
        12 => blk: {
            const out = try lease.allocator.alloc(bool, tile.len);
            @memset(out, true);
            break :blk .{ .data = .{ .boolean = out } };
        },
        else => tile.columns[id.index()],
    };
}

test "engine group: ungrouped counts match row-by-row across every tile shape and run from bitmasks" {
    const u_eval: c.Evaluator = .{ .ctx = "", .evaluate = evalUngrouped };
    const u_plans = [_]struct {
        totals: []const c.Total,
        schema: c.Schema,
        kind: enum { star, col, mixed, filtered, distinct_mix },
    }{
        .{ .kind = .star, .totals = &.{.{ .keep = .count }}, .schema = &.{n_field} },
        .{ .kind = .col, .totals = &.{.{ .keep = .count, .arg = .of(3) }}, .schema = &.{n_field} },
        .{ .kind = .mixed, .totals = totals, .schema = totals_of },
        .{
            .kind = .filtered,
            .totals = &.{
                .{ .keep = .count, .filter = .of(10) },
                .{ .keep = .count, .arg = .of(3), .filter = .of(10) },
                .{ .keep = .count, .filter = .of(11) },
                .{ .keep = .count, .arg = .of(3), .filter = .of(11) },
                .{ .keep = .count, .filter = .of(12) },
                .{ .keep = .count, .arg = .of(3), .filter = .of(12) },
            },
            .schema = &.{ n_field, n_field, n_field, n_field, n_field, n_field },
        },
        .{
            .kind = .distinct_mix,
            .totals = &.{
                .{ .keep = .count },
                .{ .keep = .count, .arg = .of(3), .distinct = .int },
            },
            .schema = &.{ n_field, n_field },
        },
    };

    var seen_col: [shapes.Said.all.len][std.enums.values(shapes.Keep).len]bool = @splat(@splat(false));
    for (std.enums.values(Example)) |which| {
        errdefer std.debug.print("rows: {t}\n", .{which});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const aa = arena.allocator();
        const plain = try example(aa, which);

        var want_star: i64 = 0;
        var want_v: i64 = 0;
        var want_sum_v: i128 = 0;
        var want_sum_d: f64 = 0;
        var distinct_v: std.AutoHashMapUnmanaged(i64, void) = .empty;
        for (0..plain.len) |i| {
            want_star += 1;
            if (rows.value(plain.columns[3], i)) |x| {
                want_v += 1;
                want_sum_v += x.int;
                try distinct_v.put(aa, x.int, {});
            }
            want_sum_d += plain.columns[4].data.double[i];
        }
        const want_distinct: i64 = @intCast(distinct_v.count());

        const worker_counts = [_]usize{ 1, 3 };
        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            var brief: std.heap.ArenaAllocator = .init(t.allocator);
            defer brief.deinit();
            var running: [worker_counts.len][u_plans.len]c.RunningStep = undefined;
            var begun: [worker_counts.len]usize = @splat(0);
            defer for (worker_counts, 0..) |_, wi| {
                for (running[wi][0..begun[wi]]) |one| one.deinit(one.ctx);
            };
            for (worker_counts, 0..) |workers, wi| {
                inline for (u_plans, &running[wi]) |p, *one| {
                    const step: c.Step = .{
                        .relation = .of(0),
                        .inputs = &.{},
                        .schema = p.schema,
                        .op = .{ .group = .{ .keys = &.{}, .totals = p.totals, .loop = .general } },
                    };
                    one.* = try group.start(step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 40 }, workers, u_eval);
                    begun[wi] += 1;
                }
            }

            var want_even: i64 = 0;
            var want_even_v: i64 = 0;
            var tile_no: usize = 0;
            var base_row: usize = 0;
            while (try way.next()) |tile| : (tile_no += 1) {
                for (0..tile.len) |lane| {
                    if (!c.isSet(tile.keep, lane)) continue;
                    const present = c.isSet(plain.columns[3].valid, base_row);
                    if (lane % 2 == 0) {
                        want_even += 1;
                        if (present) want_even_v += 1;
                    }
                    base_row += 1;
                }
                for (worker_counts, 0..) |workers, wi| {
                    inline for (u_plans, running[wi]) |p, one| {
                        shapes.forget();
                        const worker = one.worker(one.ctx, tile.segment / 2 % workers);
                        _ = try worker.tile(worker.ctx, tile);
                        try t.expect(shapes.rowsBy(.group_count_bits) == tile.len);
                        if (p.kind == .col and workers == 1) {
                            const said = way.said(tile_no, 3);
                            const form = for (shapes.Said.all, 0..) |f, i| {
                                if (std.meta.eql(f, said)) break i;
                            } else unreachable;
                            seen_col[form][@backingInt(way.keep(tile_no))] = true;
                        }
                    }
                }
            }
            try t.expectEqual(plain.len, base_row);

            for (worker_counts, 0..) |workers, wi| {
                inline for (u_plans, running[wi]) |p, one| {
                    var more = true;
                    while (more) {
                        more = false;
                        for (0..workers) |id| {
                            const worker = one.worker(one.ctx, id);
                            if (try worker.drain(worker.ctx) == .again) more = true;
                        }
                    }
                    const table = (try one.seal(one.ctx)).sealed.groups;
                    try t.expectEqual(@as(usize, 1), table.len);
                    const got = (try table.gather(table.ctx, &.{0}, .{ .allocator = brief.allocator(), .bytes = 0 })).columns;
                    switch (p.kind) {
                        .star => try expect(.{ .int = want_star }, rows.value(got[0], 0)),
                        .col => try expect(.{ .int = want_v }, rows.value(got[0], 0)),
                        .mixed => {
                            try expect(.{ .int = want_star }, rows.value(got[0], 0));
                            try expect(.{ .int = want_v }, rows.value(got[1], 0));
                            try expect(if (want_v > 0) .{ .wide = want_sum_v } else null, rows.value(got[2], 0));
                            try expect(if (want_star > 0) .{ .double = want_sum_d } else null, rows.value(got[3], 0));
                        },
                        .filtered => {
                            try expect(.{ .int = want_even }, rows.value(got[0], 0));
                            try expect(.{ .int = want_even_v }, rows.value(got[1], 0));
                            try expect(.{ .int = 0 }, rows.value(got[2], 0));
                            try expect(.{ .int = 0 }, rows.value(got[3], 0));
                            try expect(.{ .int = want_star }, rows.value(got[4], 0));
                            try expect(.{ .int = want_v }, rows.value(got[5], 0));
                        },
                        .distinct_mix => {
                            try expect(.{ .int = want_star }, rows.value(got[0], 0));
                            try expect(.{ .int = want_distinct }, rows.value(got[1], 0));
                        },
                    }
                }
            }
        }
    }

    for (shapes.Said.all, 0..) |said, form| {
        for (seen_col[form], std.enums.values(shapes.Keep)) |yes, keep| if (!yes) {
            std.debug.print("group_count_bits never ran for {any} with keep {t}\n", .{ said, keep });
            return error.TestUnexpectedResult;
        };
    }

    // Tile.position overflow preserves exact kept-lane semantics on the fast path.
    const pos_step: c.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &.{n_field},
        .op = .{ .group = .{ .keys = &.{}, .totals = &.{.{ .keep = .count }}, .loop = .general } },
    };
    const vals = [_]i64{ 1, 2 };
    for ([_]struct { keep: []const u64, overflows: bool, want: i64 }{
        .{ .keep = &.{0b00}, .overflows = false, .want = 0 },
        .{ .keep = &.{0b01}, .overflows = false, .want = 1 },
        .{ .keep = &.{0b10}, .overflows = true, .want = 0 },
        .{ .keep = &.{}, .overflows = true, .want = 0 },
    }) |case| {
        const step = try group.start(pos_step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, 1, u_eval);
        defer step.deinit(step.ctx);
        const w = step.worker(step.ctx, 0);
        const tile: c.Tile = .{
            .len = 2,
            .first = std.math.maxInt(u64),
            .keep = case.keep,
            .columns = &.{.{ .data = .{ .int = &vals } }},
        };
        if (case.overflows) {
            try t.expectError(error.Overflow, w.tile(w.ctx, tile));
        } else {
            _ = try w.tile(w.ctx, tile);
            while (try w.drain(w.ctx) == .again) {}
            const table = (try step.seal(step.ctx)).sealed.groups;
            var brief: std.heap.ArenaAllocator = .init(t.allocator);
            defer brief.deinit();
            const got = (try table.gather(table.ctx, &.{0}, .{ .allocator = brief.allocator(), .bytes = 0 })).columns;
            try expect(.{ .int = case.want }, rows.value(got[0], 0));
        }
    }
}
test "engine group: arg_min and arg_max match across tile shapes, dictionaries, keep masks, and workers" {
    for ([_]Example{ .all_there, .some_null, .all_null, .empty }) |which| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const aa = arena.allocator();
        const plain = try example(aa, which);
        const want_grp = try groupsOf(aa, plain, by_name);

        // Compute oracle for grouped (by name) and ungrouped arg_max(name, v) / arg_min(v, name).
        const ArgWant = struct { mx_n: ?c.Text = null, mx_n_v: i64 = 0, mx_n_r: usize = 0, mn_v: ?i64 = null, mn_v_n: c.Text = "", mn_v_r: usize = 0 };
        const want_by_g = try aa.alloc(ArgWant, want_grp.len);
        @memset(want_by_g, .{});
        var want_all: ArgWant = .{};
        for (0..plain.len) |r| {
            const rn = rows.value(plain.columns[0], r) orelse continue;
            const rv = rows.value(plain.columns[3], r) orelse continue;
            const g_idx = for (want_grp, 0..) |wg, i| {
                if (same(rows.value(plain.columns[0], wg.row), rn)) break i;
            } else unreachable;
            for ([_]*ArgWant{ &want_by_g[g_idx], &want_all }) |dst| {
                if (dst.mx_n == null or rv.int > dst.mx_n_v or (rv.int == dst.mx_n_v and r < dst.mx_n_r)) {
                    dst.mx_n = rn.bytes;
                    dst.mx_n_v = rv.int;
                    dst.mx_n_r = r;
                }
                if (dst.mn_v == null or std.mem.order(u8, rn.bytes, dst.mn_v_n) == .lt or
                    (std.mem.eql(u8, rn.bytes, dst.mn_v_n) and r < dst.mn_v_r))
                {
                    dst.mn_v = rv.int;
                    dst.mn_v_n = rn.bytes;
                    dst.mn_v_r = r;
                }
            }
        }

        const grp_step: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                name,
                .{ .name = "mx_n", .meaning = .text, .nullable = true },
                .{ .name = "mn_v", .meaning = .int64, .nullable = true },
            },
            .op = .{ .group = .{
                .keys = by_name,
                .totals = &.{
                    .{ .keep = .arg_max, .arg = .of(0), .arg2 = .of(3) },
                    .{ .keep = .arg_min, .arg = .of(3), .arg2 = .of(0) },
                },
            } },
        };
        const all_step: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                .{ .name = "mx_n", .meaning = .text, .nullable = true },
                .{ .name = "mn_v", .meaning = .int64, .nullable = true },
            },
            .op = .{ .group = .{
                .keys = &.{},
                .totals = &.{
                    .{ .keep = .arg_max, .arg = .of(0), .arg2 = .of(3) },
                    .{ .keep = .arg_min, .arg = .of(3), .arg2 = .of(0) },
                },
            } },
        };

        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            const worker_counts = [_]usize{ 1, 3 };
            var st_g: [worker_counts.len]c.RunningStep = undefined;
            var st_a: [worker_counts.len]c.RunningStep = undefined;
            var begun: usize = 0;
            defer for (0..begun) |wi| {
                st_g[wi].deinit(st_g[wi].ctx);
                st_a[wi].deinit(st_a[wi].ctx);
            };
            for (worker_counts, 0..) |workers, wi| {
                st_g[wi] = try group.start(grp_step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, evaluator);
                errdefer st_g[wi].deinit(st_g[wi].ctx);
                st_a[wi] = try group.start(all_step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, evaluator);
                begun += 1;
            }
            while (try way.next()) |tile| {
                for (worker_counts, 0..) |workers, wi| {
                    const wg = st_g[wi].worker(st_g[wi].ctx, tile.segment % workers);
                    _ = try wg.tile(wg.ctx, tile);
                    const wa = st_a[wi].worker(st_a[wi].ctx, tile.segment % workers);
                    _ = try wa.tile(wa.ctx, tile);
                }
            }
            for (worker_counts, 0..) |workers, wi| {
                for ([_]c.RunningStep{ st_g[wi], st_a[wi] }) |st| {
                    var more = true;
                    while (more) {
                        more = false;
                        for (0..workers) |id| {
                            const w = st.worker(st.ctx, id);
                            if (try w.drain(w.ctx) == .again) more = true;
                        }
                    }
                }
                var brief: std.heap.ArenaAllocator = .init(t.allocator);
                defer brief.deinit();
                const ba = brief.allocator();

                const tg = (try st_g[wi].seal(st_g[wi].ctx)).sealed.groups;
                try t.expectEqual(want_grp.len, tg.len);
                const idxs = try ba.alloc(usize, tg.len);
                for (idxs, 0..) |*idx, i| idx.* = i;
                const gg = (try tg.gather(tg.ctx, idxs, .{ .allocator = ba, .bytes = 0 })).columns;
                for (want_by_g, 0..) |w, i| {
                    try expect(if (w.mx_n) |s| .{ .bytes = s } else null, rows.value(gg[1], i));
                    try expect(if (w.mn_v) |v| .{ .int = v } else null, rows.value(gg[2], i));
                }

                const ta = (try st_a[wi].seal(st_a[wi].ctx)).sealed.groups;
                try t.expectEqual(@as(usize, 1), ta.len);
                const ga = (try ta.gather(ta.ctx, &.{0}, .{ .allocator = ba, .bytes = 0 })).columns;
                try expect(if (want_all.mx_n) |s| .{ .bytes = s } else null, rows.value(ga[0], 0));
                try expect(if (want_all.mn_v) |v| .{ .int = v } else null, rows.value(ga[1], 0));
            }
        }
    }
}

test "engine group: approx_count_distinct matches across tile shapes, dictionaries, keep masks, and workers" {
    const hll = @import("hll.zig");
    for ([_]Example{ .all_there, .some_null, .all_null, .empty }) |which| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const aa = arena.allocator();
        const plain = try example(aa, which);
        const want_grp = try groupsOf(aa, plain, by_name);

        const HllWant = struct {
            s_bytes: [hll.registers]u8 = @splat(0),
            s_w32: [hll.registers]u8 = @splat(0),
            s_w64: [hll.registers]u8 = @splat(0),
        };
        const want_by_g = try aa.alloc(HllWant, want_grp.len);
        @memset(want_by_g, .{});
        var want_all: HllWant = .{};
        for (0..plain.len) |r| {
            const rn = rows.value(plain.columns[0], r);
            const rv = rows.value(plain.columns[3], r);
            const g_idx = for (want_grp, 0..) |wg, i| {
                if (same(rows.value(plain.columns[0], wg.row), rn)) break i;
            } else unreachable;
            for ([_]*HllWant{ &want_by_g[g_idx], &want_all }) |dst| {
                if (rn) |n| hll.insert(&dst.s_bytes, hll.hashInfallible(.bytes, n.bytes));
                if (rv) |v| {
                    hll.insert(&dst.s_w32, hll.hashInfallible(.w32, v.int));
                    hll.insert(&dst.s_w64, hll.hashInfallible(.w64, v.int));
                }
            }
        }

        const grp_step: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                name,
                .{ .name = "hb", .meaning = c.Meaning.int64 },
                .{ .name = "h32", .meaning = c.Meaning.int64 },
                .{ .name = "h64", .meaning = c.Meaning.int64 },
            },
            .op = .{ .group = .{
                .keys = by_name,
                .totals = &.{
                    .{ .keep = .hll_bytes, .arg = .of(0) },
                    .{ .keep = .hll_w32, .arg = .of(3) },
                    .{ .keep = .hll_w64, .arg = .of(3) },
                },
            } },
        };
        const all_step: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                .{ .name = "hb", .meaning = c.Meaning.int64 },
                .{ .name = "h32", .meaning = c.Meaning.int64 },
                .{ .name = "h64", .meaning = c.Meaning.int64 },
            },
            .op = .{ .group = .{
                .keys = &.{},
                .totals = &.{
                    .{ .keep = .hll_bytes, .arg = .of(0) },
                    .{ .keep = .hll_w32, .arg = .of(3) },
                    .{ .keep = .hll_w64, .arg = .of(3) },
                },
            } },
        };

        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            const worker_counts = [_]usize{ 1, 3 };
            var st_g: [worker_counts.len]c.RunningStep = undefined;
            var st_a: [worker_counts.len]c.RunningStep = undefined;
            var begun: usize = 0;
            defer for (0..begun) |wi| {
                st_g[wi].deinit(st_g[wi].ctx);
                st_a[wi].deinit(st_a[wi].ctx);
            };
            for (worker_counts, 0..) |workers, wi| {
                st_g[wi] = try group.start(grp_step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, evaluator);
                errdefer st_g[wi].deinit(st_g[wi].ctx);
                st_a[wi] = try group.start(all_step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, evaluator);
                begun += 1;
            }
            while (try way.next()) |tile| {
                for (worker_counts, 0..) |workers, wi| {
                    const wg = st_g[wi].worker(st_g[wi].ctx, tile.segment % workers);
                    _ = try wg.tile(wg.ctx, tile);
                    const wa = st_a[wi].worker(st_a[wi].ctx, tile.segment % workers);
                    _ = try wa.tile(wa.ctx, tile);
                }
            }
            for (worker_counts, 0..) |workers, wi| {
                for ([_]c.RunningStep{ st_g[wi], st_a[wi] }) |st| {
                    var more = true;
                    while (more) {
                        more = false;
                        for (0..workers) |id| {
                            const w = st.worker(st.ctx, id);
                            if (try w.drain(w.ctx) == .again) more = true;
                        }
                    }
                }
                var brief: std.heap.ArenaAllocator = .init(t.allocator);
                defer brief.deinit();
                const ba = brief.allocator();

                const tg = (try st_g[wi].seal(st_g[wi].ctx)).sealed.groups;
                try t.expectEqual(want_grp.len, tg.len);
                const idxs = try ba.alloc(usize, tg.len);
                for (idxs, 0..) |*idx, i| idx.* = i;
                const gg = (try tg.gather(tg.ctx, idxs, .{ .allocator = ba, .bytes = 0 })).columns;
                for (want_by_g, 0..) |w, i| {
                    try expect(.{ .int = hll.count(&w.s_bytes) }, rows.value(gg[1], i));
                    try expect(.{ .int = hll.count(&w.s_w32) }, rows.value(gg[2], i));
                    try expect(.{ .int = hll.count(&w.s_w64) }, rows.value(gg[3], i));
                }

                const ta = (try st_a[wi].seal(st_a[wi].ctx)).sealed.groups;
                try t.expectEqual(@as(usize, 1), ta.len);
                const ga = (try ta.gather(ta.ctx, &.{0}, .{ .allocator = ba, .bytes = 0 })).columns;
                try expect(.{ .int = hll.count(&want_all.s_bytes) }, rows.value(ga[0], 0));
                try expect(.{ .int = hll.count(&want_all.s_w32) }, rows.value(ga[1], 0));
                try expect(.{ .int = hll.count(&want_all.s_w64) }, rows.value(ga[2], 0));
            }
        }
    }
}

test "engine group: quantile_cont matches across tile shapes, dictionaries, keep masks, and workers" {
    const quantileAt = struct {
        fn go(xs: []const f64, q: f64) ?f64 {
            if (xs.len == 0) return null;
            const rn = @as(f64, @floatFromInt(xs.len - 1)) * q;
            const frn: usize = @intFromFloat(@floor(rn));
            const crn: usize = @intFromFloat(@ceil(rn));
            if (frn == crn) return xs[frn];
            const d = rn - @as(f64, @floatFromInt(frn));
            return @mulAdd(f64, xs[frn], 1.0 - d, xs[crn] * d);
        }
    }.go;

    for ([_]Example{ .all_there, .some_null, .all_null, .empty }) |which| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const aa = arena.allocator();
        const plain = try example(aa, which);
        const want_grp = try groupsOf(aa, plain, by_name);

        var all_vals: std.ArrayList(f64) = .empty;
        const grp_vals = try aa.alloc(std.ArrayList(f64), want_grp.len);
        for (grp_vals) |*gv| gv.* = .empty;
        for (0..plain.len) |r| {
            const rn = rows.value(plain.columns[0], r);
            const rv = rows.value(plain.columns[3], r) orelse continue;
            const fv: f64 = @floatFromInt(rv.int);
            try all_vals.append(aa, fv);
            const g_idx = for (want_grp, 0..) |wg, i| {
                if (same(rows.value(plain.columns[0], wg.row), rn)) break i;
            } else unreachable;
            try grp_vals[g_idx].append(aa, fv);
        }
        std.sort.pdq(f64, all_vals.items, {}, std.sort.asc(f64));
        for (grp_vals) |*gv| std.sort.pdq(f64, gv.items, {}, std.sort.asc(f64));

        const ans = [_]c.Answer{
            .{ .of = 0, .as = .{ .quantile = 0.25 } },
            .{ .of = 0, .as = .{ .quantile = 0.5 } },
            .{ .of = 0, .as = .{ .quantile = 0.9 } },
        };
        const grp_step: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                name,
                .{ .name = "q25", .meaning = c.Meaning.float64, .nullable = true },
                .{ .name = "q50", .meaning = c.Meaning.float64, .nullable = true },
                .{ .name = "q90", .meaning = c.Meaning.float64, .nullable = true },
            },
            .op = .{ .group = .{
                .keys = by_name,
                .totals = &.{.{ .keep = .quantile_int, .arg = .of(3) }},
                .answers = &ans,
            } },
        };
        const all_step: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                .{ .name = "q25", .meaning = c.Meaning.float64, .nullable = true },
                .{ .name = "q50", .meaning = c.Meaning.float64, .nullable = true },
                .{ .name = "q90", .meaning = c.Meaning.float64, .nullable = true },
            },
            .op = .{ .group = .{
                .keys = &.{},
                .totals = &.{.{ .keep = .quantile_int, .arg = .of(3) }},
                .answers = &ans,
            } },
        };

        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            const worker_counts = [_]usize{ 1, 3 };
            var st_g: [worker_counts.len]c.RunningStep = undefined;
            var st_a: [worker_counts.len]c.RunningStep = undefined;
            var begun: usize = 0;
            defer for (0..begun) |wi| {
                st_g[wi].deinit(st_g[wi].ctx);
                st_a[wi].deinit(st_a[wi].ctx);
            };
            for (worker_counts, 0..) |workers, wi| {
                st_g[wi] = try group.start(grp_step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, evaluator);
                errdefer st_g[wi].deinit(st_g[wi].ctx);
                st_a[wi] = try group.start(all_step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, evaluator);
                begun += 1;
            }
            while (try way.next()) |tile| {
                for (worker_counts, 0..) |workers, wi| {
                    const wg = st_g[wi].worker(st_g[wi].ctx, tile.segment % workers);
                    _ = try wg.tile(wg.ctx, tile);
                    const wa = st_a[wi].worker(st_a[wi].ctx, tile.segment % workers);
                    _ = try wa.tile(wa.ctx, tile);
                }
            }
            for (worker_counts, 0..) |workers, wi| {
                for ([_]c.RunningStep{ st_g[wi], st_a[wi] }) |st| {
                    var more = true;
                    while (more) {
                        more = false;
                        for (0..workers) |id| {
                            const w = st.worker(st.ctx, id);
                            if (try w.drain(w.ctx) == .again) more = true;
                        }
                    }
                }
                var brief: std.heap.ArenaAllocator = .init(t.allocator);
                defer brief.deinit();
                const ba = brief.allocator();

                const tg = (try st_g[wi].seal(st_g[wi].ctx)).sealed.groups;
                try t.expectEqual(want_grp.len, tg.len);
                const idxs = try ba.alloc(usize, tg.len);
                for (idxs, 0..) |*idx, i| idx.* = i;
                const gg = (try tg.gather(tg.ctx, idxs, .{ .allocator = ba, .bytes = 0 })).columns;
                for (grp_vals, 0..) |gv, i| {
                    for ([_]f64{ 0.25, 0.5, 0.9 }, 1..) |q, col| {
                        try expect(if (quantileAt(gv.items, q)) |v| .{ .double = v } else null, rows.value(gg[col], i));
                    }
                }

                const ta = (try st_a[wi].seal(st_a[wi].ctx)).sealed.groups;
                try t.expectEqual(@as(usize, 1), ta.len);
                const ga = (try ta.gather(ta.ctx, &.{0}, .{ .allocator = ba, .bytes = 0 })).columns;
                for ([_]f64{ 0.25, 0.5, 0.9 }, 0..) |q, col| {
                    try expect(if (quantileAt(all_vals.items, q)) |v| .{ .double = v } else null, rows.value(ga[col], 0));
                }
            }
        }
    }
}

test "engine group: string_agg matches across tile shapes, dictionaries, keep masks, and workers" {
    const joinAll = struct {
        fn go(aa: std.mem.Allocator, xs: []const c.Text, sep: []const u8) !?[]const u8 {
            if (xs.len == 0) return null;
            var out: std.ArrayList(u8) = .empty;
            for (xs, 0..) |x, i| {
                if (i > 0) try out.appendSlice(aa, sep);
                try out.appendSlice(aa, x);
            }
            return out.items;
        }
    }.go;

    for ([_]Example{ .all_there, .some_null, .all_null, .empty }) |which| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const aa = arena.allocator();
        const plain = try example(aa, which);
        const want_grp = try groupsOf(aa, plain, by_name);

        var all_vals: std.ArrayList(c.Text) = .empty;
        const grp_vals = try aa.alloc(std.ArrayList(c.Text), want_grp.len);
        for (grp_vals) |*gv| gv.* = .empty;
        for (0..plain.len) |r| {
            const rn = rows.value(plain.columns[0], r);
            const rv = rows.value(plain.columns[0], r) orelse continue;
            try all_vals.append(aa, rv.bytes);
            const g_idx = for (want_grp, 0..) |wg, i| {
                if (same(rows.value(plain.columns[0], wg.row), rn)) break i;
            } else unreachable;
            try grp_vals[g_idx].append(aa, rv.bytes);
        }

        const ans = [_]c.Answer{
            .{ .of = 0, .as = .{ .joined = "|" } },
            .{ .of = 0, .as = .{ .joined = "" } },
        };
        const grp_step: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                name,
                .{ .name = "piped", .meaning = .text, .nullable = true },
                .{ .name = "bare", .meaning = .text, .nullable = true },
            },
            .op = .{ .group = .{
                .keys = by_name,
                .totals = &.{.{ .keep = .text_list, .arg = .of(0) }},
                .answers = &ans,
            } },
        };
        const all_step: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                .{ .name = "piped", .meaning = .text, .nullable = true },
                .{ .name = "bare", .meaning = .text, .nullable = true },
            },
            .op = .{ .group = .{
                .keys = &.{},
                .totals = &.{.{ .keep = .text_list, .arg = .of(0) }},
                .answers = &ans,
            } },
        };

        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            const worker_counts = [_]usize{ 1, 3 };
            var st_g: [worker_counts.len]c.RunningStep = undefined;
            var st_a: [worker_counts.len]c.RunningStep = undefined;
            var begun: usize = 0;
            defer for (0..begun) |wi| {
                st_g[wi].deinit(st_g[wi].ctx);
                st_a[wi].deinit(st_a[wi].ctx);
            };
            for (worker_counts, 0..) |workers, wi| {
                st_g[wi] = try group.start(grp_step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, evaluator);
                errdefer st_g[wi].deinit(st_g[wi].ctx);
                st_a[wi] = try group.start(all_step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, evaluator);
                begun += 1;
            }
            while (try way.next()) |tile| {
                for (worker_counts, 0..) |workers, wi| {
                    const wg = st_g[wi].worker(st_g[wi].ctx, tile.segment % workers);
                    _ = try wg.tile(wg.ctx, tile);
                    const wa = st_a[wi].worker(st_a[wi].ctx, tile.segment % workers);
                    _ = try wa.tile(wa.ctx, tile);
                }
            }
            for (worker_counts, 0..) |workers, wi| {
                for ([_]c.RunningStep{ st_g[wi], st_a[wi] }) |st| {
                    var more = true;
                    while (more) {
                        more = false;
                        for (0..workers) |id| {
                            const w = st.worker(st.ctx, id);
                            if (try w.drain(w.ctx) == .again) more = true;
                        }
                    }
                }
                var brief: std.heap.ArenaAllocator = .init(t.allocator);
                defer brief.deinit();
                const ba = brief.allocator();

                const tg = (try st_g[wi].seal(st_g[wi].ctx)).sealed.groups;
                try t.expectEqual(want_grp.len, tg.len);
                const idxs = try ba.alloc(usize, tg.len);
                for (idxs, 0..) |*idx, i| idx.* = i;
                const gg = (try tg.gather(tg.ctx, idxs, .{ .allocator = ba, .bytes = 0 })).columns;
                for (grp_vals, 0..) |gv, i| {
                    for ([_][]const u8{ "|", "" }, 1..) |sep, col| {
                        try expect(if (try joinAll(ba, gv.items, sep)) |v| .{ .bytes = v } else null, rows.value(gg[col], i));
                    }
                }

                const ta = (try st_a[wi].seal(st_a[wi].ctx)).sealed.groups;
                try t.expectEqual(@as(usize, 1), ta.len);
                const ga = (try ta.gather(ta.ctx, &.{0}, .{ .allocator = ba, .bytes = 0 })).columns;
                for ([_][]const u8{ "|", "" }, 0..) |sep, col| {
                    try expect(if (try joinAll(ba, all_vals.items, sep)) |v| .{ .bytes = v } else null, rows.value(ga[col], 0));
                }
            }
        }
    }
}

test "engine group: exact variance and stddev match across tile shapes, dictionaries, keep masks, and workers" {
    const variance = @import("variance.zig");
    for ([_]Example{ .all_there, .some_null, .all_null, .empty }) |which| {
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const aa = arena.allocator();
        const plain = try example(aa, which);
        const want_grp = try groupsOf(aa, plain, by_name);

        const want_by_g = try aa.alloc(variance.Accumulator, want_grp.len);
        @memset(want_by_g, .{});
        var want_all: variance.Accumulator = .{};
        defer {
            for (want_by_g) |*acc| acc.deinit(aa);
            want_all.deinit(aa);
        }
        for (0..plain.len) |r| {
            const rv = rows.value(plain.columns[4], r) orelse continue;
            try want_all.add(aa, rv.double);
            const g_idx = for (want_grp, 0..) |wg, i| {
                if (same(rows.value(plain.columns[0], wg.row), rows.value(plain.columns[0], r))) break i;
            } else unreachable;
            try want_by_g[g_idx].add(aa, rv.double);
        }

        const ans = [_]c.Answer{
            .{ .of = 0, .as = .var_pop },
            .{ .of = 0, .as = .var_samp },
            .{ .of = 0, .as = .stddev_pop },
            .{ .of = 0, .as = .stddev_samp },
        };
        const grp_step: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = &.{
                name,
                .{ .name = "vp", .meaning = c.Meaning.float64, .nullable = true },
                .{ .name = "vs", .meaning = c.Meaning.float64, .nullable = true },
                .{ .name = "sp", .meaning = c.Meaning.float64, .nullable = true },
                .{ .name = "ss", .meaning = c.Meaning.float64, .nullable = true },
            },
            .op = .{ .group = .{
                .keys = by_name,
                .totals = &.{.{ .keep = .variance, .arg = .of(4) }},
                .answers = &ans,
            } },
        };
        const all_step: c.Step = .{
            .relation = .of(0),
            .inputs = &.{},
            .schema = grp_step.schema[1..],
            .op = .{ .group = .{
                .keys = &.{},
                .totals = &.{.{ .keep = .variance, .arg = .of(4) }},
                .answers = &ans,
            } },
        };

        var ways: shapes.Ways = try .init(t.allocator, plain);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            const worker_counts = [_]usize{ 1, 3 };
            var st_g: [worker_counts.len]c.RunningStep = undefined;
            var st_a: [worker_counts.len]c.RunningStep = undefined;
            var begun: usize = 0;
            defer for (0..begun) |wi| {
                st_g[wi].deinit(st_g[wi].ctx);
                st_a[wi].deinit(st_a[wi].ctx);
            };
            for (worker_counts, 0..) |workers, wi| {
                st_g[wi] = try group.start(grp_step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, evaluator);
                errdefer st_g[wi].deinit(st_g[wi].ctx);
                st_a[wi] = try group.start(all_step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, evaluator);
                begun += 1;
            }
            while (try way.next()) |tile| {
                for (worker_counts, 0..) |workers, wi| {
                    const wg = st_g[wi].worker(st_g[wi].ctx, tile.segment % workers);
                    _ = try wg.tile(wg.ctx, tile);
                    const wa = st_a[wi].worker(st_a[wi].ctx, tile.segment % workers);
                    _ = try wa.tile(wa.ctx, tile);
                }
            }
            for (worker_counts, 0..) |workers, wi| {
                for ([_]c.RunningStep{ st_g[wi], st_a[wi] }) |st| {
                    var more = true;
                    while (more) {
                        more = false;
                        for (0..workers) |id| {
                            const w = st.worker(st.ctx, id);
                            if (try w.drain(w.ctx) == .again) more = true;
                        }
                    }
                }
                var brief: std.heap.ArenaAllocator = .init(t.allocator);
                defer brief.deinit();
                const ba = brief.allocator();

                const tg = (try st_g[wi].seal(st_g[wi].ctx)).sealed.groups;
                try t.expectEqual(want_grp.len, tg.len);
                const idxs = try ba.alloc(usize, tg.len);
                for (idxs, 0..) |*idx, i| idx.* = i;
                const gg = (try tg.gather(tg.ctx, idxs, .{ .allocator = ba, .bytes = 0 })).columns;
                const kinds = [_]variance.Kind{ .var_pop, .var_samp, .stddev_pop, .stddev_samp };
                for (want_by_g, 0..) |w, i| {
                    for (kinds, 1..) |kind_v, col| {
                        try expect(if (w.answer(kind_v)) |v| .{ .double = v } else null, rows.value(gg[col], i));
                    }
                }

                const ta = (try st_a[wi].seal(st_a[wi].ctx)).sealed.groups;
                try t.expectEqual(@as(usize, 1), ta.len);
                const ga = (try ta.gather(ta.ctx, &.{0}, .{ .allocator = ba, .bytes = 0 })).columns;
                for (kinds, 0..) |kind_v, col| {
                    try expect(if (want_all.answer(kind_v)) |v| .{ .double = v } else null, rows.value(ga[col], 0));
                }
            }
        }
    }
}
