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

const Plan = struct { keys: []const c.ProgramId, only_counts: bool = false, loop: c.GroupPlan.Loop, shared: bool };
const by_name: []const c.ProgramId = &.{.of(0)};
const by_two: []const c.ProgramId = &.{ .of(1), .of(2) };
const plans = [_]Plan{
    .{ .keys = by_name, .loop = .general, .shared = false },
    .{ .keys = by_name, .loop = .general, .shared = true },
    .{ .keys = by_name, .loop = .coded, .shared = false },
    .{ .keys = by_name, .loop = .coded, .shared = true },
    .{ .keys = by_name, .loop = .coded, .shared = false, .only_counts = true },
    .{ .keys = by_name, .loop = .coded, .shared = true, .only_counts = true },
    .{ .keys = by_two, .loop = .general, .shared = false },
    .{ .keys = by_two, .loop = .coded, .shared = false },
};
/// So many that a worker with little memory soon has too many, and few enough that their codes still have room.
const different = 300;

fn stepOf(comptime plan: Plan) c.Step {
    const keys: c.Schema = if (plan.keys.len == 1) &.{name} else &.{ size, kind };
    const some = if (plan.only_counts) 1 else totals.len;
    return .{ .relation = .of(0), .inputs = &.{}, .schema = keys ++ totals_of[0..some], .op = .{ .group = .{
        .keys = plan.keys,
        .totals = totals[0..some],
        .loop = plan.loop,
    } } };
}

const Example = enum { all_there, some_null, all_null, empty };

/// Rows of two names in turn, so that those of one share never follow one another; then of all names.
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
        const which_name = if (i < 900) i % different else r.uintLessThan(usize, different);
        const before = if (which_name % 2 == 0) "" else "a longer name ";
        names[i] = try std.fmt.allocPrint(a, "{s}{d}", .{ before, which_name });
        sizes[i] = special[r.uintLessThan(usize, special.len)];
        kinds[i] = r.uintLessThan(u32, 5);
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

test "spine group: the groups are the same in whatever way tiles say the rows, and every loop has run for each" {
    var seen: Seen = .initFill(@splat(@splat(false)));
    for (std.enums.values(Example)) |which| {
        errdefer std.debug.print("rows: {t}\n", .{which});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const plain = try example(arena.allocator(), which);
        const want = [_][]const Group{
            try groupsOf(arena.allocator(), plain, by_name),
            try groupsOf(arena.allocator(), plain, by_two),
        };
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
                const workers = if (plan.shared) 3 else 1;
                // Room for what a worker knows of each code, twice in the dictionary and with some to spare. The groups
                // of a worker then take more than it may have for itself.
                const codes = 2 * different + 3;
                const bytes: usize = if (plan.shared) 8 * workers * 3 * codes * @sizeOf(u32) else 1 << 40;
                const lease: c.Lease = .{ .allocator = t.allocator, .bytes = bytes };
                one.* = .{
                    .step = try group.start(comptime stepOf(plan), &.{}, lease, workers, evaluator),
                    .workers = workers,
                    .want = want[plan.keys.len - 1],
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
            .group_by_key, .group_hands_over, .group_shared_by_key => true,
            // Both keys have to come in codes, and the other one stands beside this one.
            .group_by_grid => said.data == .codes and
                shapes.Said.all[(form + shapes.Ways.apart) % shapes.Said.all.len].data == .codes,
            .group_by_code, .group_shared_by_code => said.data == .codes,
            // What was looked up for one tile helps the next one only if the dictionary has a name.
            .group_counted => said.data == .codes and said.data.codes.named,
            // Tiles this short never have so many values. `group_tests.zig` has some that do.
            .distinct_shared,
            .limit_passes_on,
            .limit_cuts_lanes,
            .limit_cuts_kept,
            .limit_waits_whole,
            .limit_waits_kept,
            .eval_tile_vec,
            .eval_tile_dict_subtree,
            .eval_tile_dict_single_code,
            .eval_tile_dict_sparse,
            .eval_arith_checked_vec,
            .eval_arith_pure_vec,
            .eval_arith_dict_lazy,
            .eval_arith_gathered,
            .sort_topk_bulk,
            .sort_topk_dict,
            .sort_topk_choose,
            .first_keys_only,
            .kept_copied,
            .kept_picked,
            .kept_checked,
            .hash_each_value,
            .hash_through_codes,
            .join_by_number,
            .join_by_code,
            .join_by_hash,
            .join_passes_on,
            .join_picks_few,
            .join_pairs,
            .join_sets_bits,
            => false,
        };
        // It takes no tile before the second one with a dictionary, and with some `keep` there is only one.
        const once = path == .group_counted and std.mem.indexOfScalar(bool, &seen.get(path)[form], true) != null;
        if (wanted and !once) for (seen.get(path)[form], std.enums.values(shapes.Keep)) |yes, keep| if (!yes) {
            std.debug.print("{t} never ran for {any} with keep {t}\n", .{ path, said, keep });
            return error.TestUnexpectedResult;
        };
    };
}
