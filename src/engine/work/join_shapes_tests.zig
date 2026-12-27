//! Joins of every kind over the same rows, said in every way that tiles can say them: first the rows that are looked
//! up, then those that are collected. What comes out is compared with going through all pairs of rows.
const std = @import("std");
const c = @import("../contract.zig");
const shapes = @import("../shapes.zig");
const join = @import("join.zig");
const rows = @import("rows.zig");
const JoinIndex = @import("join_table.zig").JoinIndex;
const KeyIndex = @import("key_index.zig").KeyIndex;
const join_keep = @import("join_keep.zig");
const join_span = @import("join_span.zig");
const A = std.mem.Allocator;
const t = std.testing;

/// Both sides have these columns.
const schema: c.Schema = &.{
    .{ .name = "name", .meaning = .text, .nullable = true },
    .{ .name = "size", .meaning = .float64, .nullable = true },
    .{ .name = "kind", .meaning = .int64, .nullable = true },
    .{ .name = "far", .meaning = .int64, .nullable = true },
    .{ .name = "v", .meaning = .int64, .nullable = true },
    .{ .name = "row", .meaning = .int64 },
    .{ .name = "big", .meaning = .uint64, .nullable = true },
    .{ .name = "huge", .meaning = .uint64, .nullable = true },
    .{ .name = "vast", .meaning = .{ .decimal = .{ .precision = 38, .scale = 0 } }, .nullable = true },
};
const name = 0;
const size = 1;
const kind = 2;
const far = 3;
const v = 4;
const number = 5;
/// None of these fits into 64 bits with a sign: some lie close together on both sides of that limit, some nearly as far
/// apart as a UINT64 can, and some farther.
const big = 6;
const huge = 7;
const vast = 8;

/// `v` of the one side is less than that of the other.
const rest: c.ProgramId = .of(100);

fn evaluate(_: *const anyopaque, id: c.ProgramId, tile: c.Tile, scratch: c.Lease) anyerror!c.Column {
    if (id != rest) return tile.columns[id.index()];
    const out = try scratch.allocator.alloc(bool, tile.len);
    const bits = try scratch.allocator.alloc(u64, (tile.len + 63) / 64);
    @memset(bits, 0);
    @memset(out, true); // also a NULL's value says yes
    for (out, 0..) |*yes, i| {
        if (!c.isSet(tile.keep, i)) continue; // no row, so nothing to look at
        yes.* = isLess(rows.value(tile.columns[v], i), rows.value(tile.columns[schema.len + v], i)) orelse continue;
        bits[i / 64] |= @as(u64, 1) << @intCast(i % 64);
    }
    return .{ .valid = bits, .data = .{ .boolean = out } };
}
const evaluator: c.Evaluator = .{ .ctx = "", .evaluate = evaluate };

fn isLess(a: ?rows.Value, b: ?rows.Value) ?bool {
    return (a orelse return null).int < (b orelse return null).int;
}

/// `span`: the keys that are asked for got their bits while they were read. `few`: not all columns go on.
const Plan = struct { kind: c.Join.Kind, keys: []const usize, rest: bool = false, span: bool = false, few: bool = false };
const plans = plans: {
    var out: []const Plan = &.{};
    for ([_][]const usize{ &.{name}, &.{kind}, &.{far}, &.{ size, name }, &.{ kind, v }, &.{ kind, far }, &.{big}, &.{huge}, &.{vast} }) |keys| {
        for ([_]c.Join.Kind{ .inner, .left, .semi, .anti, .not_in }) |how| {
            out = out ++ [_]Plan{.{ .kind = how, .keys = keys }};
        }
    }
    for ([_]c.Join.Kind{ .inner, .left, .semi, .anti, .not_in }) |how| {
        out = out ++ [_]Plan{.{ .kind = how, .keys = &.{name}, .rest = true }};
    }
    for ([_]c.Join.Kind{ .semi, .anti, .not_in }) |how| {
        out = out ++ [_]Plan{.{ .kind = how, .keys = &.{kind}, .span = true }};
    }
    for ([_]c.Join.Kind{ .inner, .left, .semi, .anti, .not_in }) |how| for ([_]bool{ false, true }) |also| {
        for ([_][]const usize{ &.{name}, &.{kind} }) |keys| out = out ++ [_]Plan{.{ .kind = how, .keys = keys, .rest = also, .few = true }};
    };
    break :plans out;
};

const Example = enum { all_there, some_null, all_null, empty, one_each, scattered };

/// Few rows have one key, and some none on the other side. With `one_each` no two have the same, and with `scattered`
/// they are in no order either. Then few of many rows have one that is also among fewer.
fn example(a: A, which: Example, most: usize, seed: u64) !c.Tile {
    const len: usize = if (which == .empty) 0 else most;
    const names = try a.alloc(c.Text, len);
    const sizes = try a.alloc(f64, len);
    const numbers = try a.alloc([4]i64, len);
    const bits = try a.alloc([32]u64, v + 1);
    @memset(std.mem.sliceAsBytes(bits), 0);
    const special = [_]f64{ 0.0, -0.0, 1.5, std.math.nan(f64), -std.math.nan(f64), std.math.inf(f64) };
    var random: std.Random.DefaultPrng = .init(seed);
    const r = random.random();
    for (names, sizes, 0..) |*text, *double, i| {
        const one = keyOf(which, i, len) orelse r.uintLessThan(u32, 90);
        text.* = try std.fmt.allocPrint(a, "{s}{d}", .{ if (one % 2 == 0) "" else "a longer name ", one });
        double.* = special[r.uintLessThan(usize, special.len)];
        for (bits) |*word| if (which != .all_null and r.uintLessThan(u8, 12) > 0) {
            word[i / 64] |= @as(u64, 1) << @intCast(i % 64);
        };
    }
    for (numbers, 0..) |*its, i| {
        const one: i64 = @intCast(keyOf(which, i, len) orelse r.uintLessThan(u32, 90));
        its.* = .{ one - 5, (one - 5) * 1_000_000_007, r.intRangeAtMost(i64, -9, 9), @intCast(i) };
    }
    const columns = try a.alloc(c.Column, schema.len);
    columns[name] = .{ .data = .{ .bytes = names } };
    columns[size] = .{ .data = .{ .double = sizes } };
    for (columns[kind..big], 0..) |*column, which_number| {
        const own = try a.alloc(i64, len);
        for (own, numbers) |*to, its| to.* = its[which_number];
        column.* = .{ .data = .{ .int = own } };
    }
    if (which != .all_there and which != .empty) for (columns[0..bits.len], bits) |*column, *own| {
        column.valid = own;
    };
    for (columns[big..], columns[kind..][0..3], 0..) |*column, like, which_number| {
        const own = try a.alloc(i128, len);
        for (own, numbers) |*to, its| to.* = switch (which_number) {
            0 => @as(i128, its[0]) + (1 << 63),
            1 => (@as(i128, its[0]) + 5) << 53,
            else => @as(i128, its[0]) << 70,
        };
        column.* = .{ .valid = like.valid, .data = .{ .wide = own } };
    }
    return .{ .len = len, .columns = columns };
}

fn keyOf(which: Example, i: usize, len: usize) ?usize {
    return switch (which) {
        .one_each => i,
        .scattered => i * 371 % len,
        else => null,
    };
}

const Pair = struct { row: usize, with: ?usize = null };

/// All pairs that come out, in order.
fn pairsOf(a: A, plan: Plan, probe: c.Tile, build: c.Tile) ![]const Pair {
    var out: std.ArrayList(Pair) = .empty;
    for (0..probe.len) |row| {
        var any = false;
        for (0..build.len) |with| {
            const fits = for (plan.keys) |key| {
                const x = rows.value(probe.columns[key], row);
                const y = rows.value(build.columns[key], with);
                // Nobody knows whether NULL is the other one, and that is enough for NOT IN to leave a row out.
                if (x == null or y == null) if (plan.kind == .not_in) continue else break false;
                if (!x.?.equal(y.?)) break false;
            } else !plan.rest or
                isLess(rows.value(probe.columns[v], row), rows.value(build.columns[v], with)) orelse false;
            if (!fits) continue;
            any = true;
            if (plan.kind == .inner or plan.kind == .left) try out.append(a, .{ .row = row, .with = with });
        }
        const alone = switch (plan.kind) {
            .inner => false,
            .semi => any,
            .left, .anti, .not_in => !any,
        };
        if (alone) try out.append(a, .{ .row = row });
    }
    return out.items;
}

fn idsOf(comptime keys: []const usize) []const c.ProgramId {
    comptime var out: []const c.ProgramId = &.{};
    inline for (keys) |key| out = out ++ [_]c.ProgramId{.of(key)};
    return out;
}

const lease: c.Lease = .{ .allocator = t.allocator, .bytes = 1 << 30 };

/// The columns that go on if all do, and if few do. One of them comes twice then, and no key is among them.
fn goesOn(comptime plan: Plan) []const c.ProbePlan.From {
    const both = plan.kind == .inner or plan.kind == .left;
    if (plan.few) return if (both) &.{ .{ .held = number }, .{ .this = number }, .{ .held = number } } else &.{ .{ .this = number }, .{ .this = v } };
    comptime var out: []const c.ProbePlan.From = &.{};
    inline for (0..schema.len) |slot| out = out ++ [_]c.ProbePlan.From{.{ .this = slot }};
    if (both) inline for (0..schema.len) |slot| {
        out = out ++ [_]c.ProbePlan.From{.{ .held = slot }};
    };
    return out;
}

/// What a join holds of its other side: the rows, or only the keys.
const Held = struct {
    rows: c.RunningStep,
    /// The rows with only the columns that `Plan.few` and `rest` read.
    few: c.RunningStep,
    keys: c.RunningStep,
    /// The keys as if a footer had said where they lie, if they lie close together.
    span: ?c.RunningStep,

    fn start(comptime keys: []const usize, workers: usize) !Held {
        return startWith(lease, keys, workers);
    }

    fn startWith(own: c.Lease, comptime keys: []const usize, workers: usize) !Held {
        comptime var slots: []const ?usize = &.{};
        inline for (keys) |key| slots = slots ++ [_]?usize{key};
        const ids = comptime idsOf(keys);
        const step: c.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = schema, .op = .{ .build = .{
            .keys = ids,
            .holds = &.{ name, size, kind, far, v, number, big, huge, vast },
            .key_slots = slots,
        } } };
        const all = try join.startBuild(step, &.{}, own, workers, evaluator);
        errdefer all.deinit(all.ctx);
        var only = step;
        only.op = .{ .build = .{ .keys = ids, .holds = &.{ v, number }, .key_slots = &@as([keys.len]?usize, @splat(null)) } };
        const few = try join.startBuild(only, &.{}, own, workers, evaluator);
        errdefer few.deinit(few.ctx);
        only.op = .{ .keys = .{ .keys = ids } };
        const some = try join.startBuild(only, &.{}, own, workers, evaluator);
        errdefer some.deinit(some.ctx);
        only.op.keys.span = .{ .lo = -5, .hi = 2000 };
        const close = keys.len == 1 and keys[0] == kind;
        return .{ .rows = all, .few = few, .keys = some, .span = if (close) try join_span.start(only, &.{}, own, workers, evaluator) else null };
    }

    fn deinit(h: Held) void {
        h.rows.deinit(h.rows.ctx);
        h.few.deinit(h.few.ctx);
        h.keys.deinit(h.keys.ctx);
        if (h.span) |span| span.deinit(span.ctx);
    }

    fn take(h: Held, workers: usize, tile: c.Tile) !void {
        try collect(h.rows, workers, tile);
        try collect(h.few, workers, tile);
        try collect(h.keys, workers, tile);
        if (h.span) |span| try collect(span, workers, tile);
    }

    /// The products of steps 0 to 3. Without a span that of step 2 is step 1's again.
    fn sealed(h: Held, workers: usize) !Products {
        const keys = try seal(h.keys, workers);
        const span = if (h.span) |span| try seal(span, workers) else keys;
        return .{ try seal(h.rows, workers), keys, span, try seal(h.few, workers) };
    }
};

fn collect(step: c.RunningStep, workers: usize, tile: c.Tile) !void {
    const worker = step.worker(step.ctx, tile.segment % workers);
    _ = try worker.tile(worker.ctx, tile);
}

/// The workers take turns, each with its part of a round.
fn seal(step: c.RunningStep, workers: usize) !c.Product {
    var again = true;
    while (again) {
        again = false;
        for (0..workers) |n| {
            const worker = step.worker(step.ctx, n);
            again = try worker.drain(worker.ctx) == .again or again;
        }
    }
    return (try step.seal(step.ctx)).sealed;
}

const Products = [4]c.Product;

const Probe = struct {
    step: c.RunningStep,
    plan: Plan,
    want: []const Pair,
    probe: c.Tile,
    build: c.Tile,
    out: []const c.ProbePlan.From,
    done: usize = 0,

    /// It hands out few rows at once, so that it has to go on in the middle of a block and among one row's partners.
    fn start(comptime plan: Plan, held: Products, want: []const Pair, probe: c.Tile, build: c.Tile) !Probe {
        return startWith(lease, plan, held, want, probe, build);
    }

    fn startWith(
        memory: c.Lease,
        comptime plan: Plan,
        held: Products,
        want: []const Pair,
        probe: c.Tile,
        build: c.Tile,
    ) !Probe {
        const both = plan.kind == .inner or plan.kind == .left;
        const out = comptime goesOn(plan);
        const keys = comptime idsOf(plan.keys);
        const also = if (plan.rest) rest else null;
        const bound: c.Join = .{ .kind = plan.kind, .left_keys = keys, .right_keys = keys, .residual = also };
        const rows_of: c.Sealed(c.Matches) = .{ .step = .of(if (plan.few) 3 else 0) };
        const when: c.ProbePlan.When = switch (plan.kind) {
            .anti => .not_there,
            .not_in => .not_in,
            else => .there,
        };
        const reads: []const c.ProbePlan.From = if (plan.rest) &.{ .{ .this = v }, .{ .held = v } } else &.{};
        const op: c.ProbePlan = .{ .keys = keys, .out = out, .reads = reads, .does = if (bound.asksOnlyForKeys())
            .{ .keep = .{ .table = .{ .step = .of(if (plan.span) 2 else 1) }, .when = when } }
        else if (both)
            .{ .pair = .{ .table = rows_of, .unmatched = if (plan.kind == .left) .nulls else .drop, .also = also } }
        else
            .{ .keep_if = .{ .table = rows_of, .when = when, .also = also } } };
        const step: c.Step = .{
            .relation = .of(4),
            .inputs = &.{ .of(0), .of(1), .of(2), .of(3) },
            .schema = comptime schema: {
                var fields: []const c.Field = &.{};
                for (out) |from| fields = fields ++ [_]c.Field{schema[
                    switch (from) {
                        inline else => |slot| slot,
                    }
                ]};
                break :schema fields;
            },
            .op = .{ .probe = op },
        };
        const running = if (op.does == .keep)
            try join_keep.start(step, &held, memory, 1, evaluator)
        else
            try join.startProbeWith(step, &held, memory, 1, evaluator, .{ .out = 700, .coded = if (plan.few) 0 else 1 << 16 });
        return .{ .step = running, .plan = plan, .want = want, .probe = probe, .build = build, .out = out };
    }

    fn take(p: *Probe, tile: c.Tile) !void {
        const worker = p.step.worker(p.step.ctx, 0);
        var reply = try worker.tile(worker.ctx, tile);
        while (true) {
            if (reply.output) |offer| try p.compare(offer.tile);
            if (reply.flow != .more) return;
            reply = try worker.more(worker.ctx);
        }
    }

    fn compare(p: *Probe, got: c.Tile) !void {
        try shapes.check(got, null);
        // All columns are gathered alike, so with most plans it is enough to know which rows they come from.
        const every = p.plan.keys.len == 1 and p.plan.keys[0] == name;
        for (0..got.len) |i| {
            if (!c.isSet(got.keep, i)) continue;
            try t.expect(p.done < p.want.len);
            const pair = p.want[p.done];
            try t.expectEqual(p.out.len, got.columns.len);
            for (got.columns, p.out, 0..) |column, from, at| {
                const want = switch (from) {
                    .this => |its| if (every or its == number) rows.value(p.probe.columns[its], pair.row) else continue,
                    .held => |its| if (!every and its != number) continue else if (pair.with) |with|
                        rows.value(p.build.columns[its], with)
                    else
                        null,
                };
                const value = rows.value(column, i);
                const same = if (want) |x| if (value) |y| x.equal(y) else false else value == null;
                if (!same) {
                    std.debug.print("row {d}, column {d}: want {any}, got {any}\n", .{ p.done, at, want, value });
                    return error.TestExpectedEqual;
                }
            }
            p.done += 1;
        }
    }
};

const key_sets = [_][]const usize{ &.{name}, &.{kind}, &.{far}, &.{ size, name }, &.{ kind, v }, &.{ kind, far }, &.{big}, &.{huge}, &.{vast} };

fn tableOf(tables: [key_sets.len]Products, keys: []const usize) Products {
    return for (key_sets, tables) |some, table| {
        if (std.mem.eql(usize, some, keys)) break table;
    } else unreachable;
}

fn formOf(said: shapes.Said) usize {
    return for (shapes.Said.all, 0..) |form, i| {
        if (std.meta.eql(form, said)) break i;
    } else unreachable;
}

/// For which forms of its first key a way to look rows up has run with which `keep`.
const Seen = [shapes.Said.all.len][std.enums.values(shapes.Keep).len]bool;
const paths = [_]shapes.Path{
    .join_by_number,
    .join_by_code,
    .join_by_hash,
    .join_by_entry,
    .join_passes_on,
    .join_picks_few,
    .join_hands_on_codes,
    .join_pairs,
};
const others = [_]Example{ .some_null, .all_there, .empty, .one_each, .scattered };

test "engine join: whatever way tiles say the side that asks, its rows find the same ones" {
    var seen: [paths.len]Seen = @splat(@splat(@splat(false)));
    for (std.enums.values(Example)) |which| for (others) |other| {
        // Not every pair of them: what the one side has of the other is only how many NULLs it has, or no rows. And
        // whether few find one.
        if (which != .some_null and other != .some_null and !(which == .scattered and other == .one_each)) continue;
        errdefer std.debug.print("probe {t}, build {t}\n", .{ which, other });
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const probe = try example(arena.allocator(), which, 1300, 5);
        const build = try example(arena.allocator(), other, 110, 6);
        var want: [plans.len][]const Pair = undefined;
        for (plans, &want) |plan, *pairs| pairs.* = try pairsOf(arena.allocator(), plan, probe, build);

        var steps: [key_sets.len]Held = undefined;
        var tables: [key_sets.len]Products = undefined;
        inline for (key_sets, &steps, &tables) |keys, *step, *table| {
            step.* = try .start(keys, 1);
            if (build.len > 0) try step.take(1, build);
            table.* = try step.sealed(1);
            // A row that can find only one other goes on in its tile, and any other in a tile of pairs.
            const index: *const JoinIndex = .of(table[0].matches);
            try t.expectEqual(other == .one_each or other == .scattered or other == .empty, index.alone());
            // Whole numbers (single or packed tuple) have to be close together to have a bit each.
            const packed_close = keys.len == 2 and keys[0] == kind and keys[1] == v;
            const packed_table = keys.len == 2 and keys[0] == kind and keys[1] == far;
            const close = ((keys.len == 1 and (keys[0] == kind or keys[0] == big)) or packed_close) and build.len > 0;
            try t.expectEqual(close, index.keys.finder == .bits);
            try t.expectEqual(close, KeyIndex.of(table[1].keys).finder == .set);
            const alone = keys.len == 1 and (keys[0] == big or keys[0] == huge);
            if (build.len > 0) try t.expectEqual(packed_close or packed_table or alone, index.keys.pack != null);
        }
        defer for (steps) |step| step.deinit();

        var ways: shapes.Ways = try .init(t.allocator, probe);
        defer ways.deinit();
        while (ways.next()) |way| {
            errdefer way.print();
            var probes: [plans.len]Probe = undefined;
            inline for (plans, &probes, want) |plan, *one, pairs|
                one.* = try .start(plan, tableOf(tables, plan.keys), pairs, probe, build);
            defer for (probes) |one| one.step.deinit(one.step.ctx);
            var tile_no: usize = 0;
            while (try way.next()) |tile| : (tile_no += 1) for (&probes) |*one| {
                errdefer std.debug.print("plan {any}\n", .{one.plan});
                shapes.forget();
                try one.take(tile);
                const said = way.said(tile_no, one.plan.keys[0]);
                const form = formOf(said);
                for (paths, &seen) |path, *its| if (shapes.rowsBy(path) > 0) {
                    its[form][@backingInt(way.keep(tile_no))] = true;
                };
            };
            for (probes) |one| {
                errdefer std.debug.print("plan {any}\n", .{one.plan});
                try t.expectEqual(one.want.len, one.done);
            }
        }
    };
    for (paths, seen) |path, its| try expectAll(path, its);
}

test "engine join: whatever way tiles say the side that is collected, its rows are found" {
    var sets_bits: Seen = @splat(@splat(false));
    for (std.enums.values(Example)) |which| {
        errdefer std.debug.print("build {t}\n", .{which});
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const probe = try example(arena.allocator(), .some_null, 90, 7);
        const build = try example(arena.allocator(), which, 1300, 8);
        var want: [plans.len][]const Pair = undefined;
        for (plans, &want) |plan, *pairs| pairs.* = try pairsOf(arena.allocator(), plan, probe, build);
        var ways: shapes.Ways = try .init(t.allocator, build);
        defer ways.deinit();
        var workers: usize = 1;
        while (ways.next()) |way| : (workers = 4 - workers) {
            errdefer way.print();
            var steps: [key_sets.len]Held = undefined;
            var tables: [key_sets.len]Products = undefined;
            inline for (key_sets, &steps) |keys, *step| step.* = try .start(keys, workers);
            defer for (steps) |step| step.deinit();
            var tile_no: usize = 0;
            while (try way.next()) |tile| : (tile_no += 1) {
                shapes.forget();
                for (steps) |step| try step.take(workers, tile);
                if (shapes.rowsBy(.join_sets_bits) > 0) sets_bits[formOf(way.said(tile_no, kind))][@backingInt(way.keep(tile_no))] = true;
            }
            for (steps, &tables) |step, *table| table.* = try step.sealed(workers);
            inline for (plans, want) |plan, pairs| {
                errdefer std.debug.print("plan {any}\n", .{plan});
                var one: Probe = try .start(plan, tableOf(tables, plan.keys), pairs, probe, build);
                defer one.step.deinit(one.step.ctx);
                try one.take(probe);
                try t.expectEqual(pairs.len, one.done);
            }
        }
    }
    try expectAll(.join_sets_bits, sets_bits);
}

fn expectAll(path: shapes.Path, seen: Seen) !void {
    for (shapes.Said.all, seen) |said, by_keep| {
        if ((path == .join_by_code or path == .join_by_entry) and said.data != .codes) continue;
        for (by_keep, std.enums.values(shapes.Keep)) |yes, keep| if (!yes) {
            std.debug.print("{t} never ran for {any} with keep {t}\n", .{ path, said, keep });
            return error.TestUnexpectedResult;
        };
    }
}

test "engine join: a key outside of what the footers say is an error, whatever the join asks for" {
    const step: c.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = schema[kind..][0..1],
        .op = .{ .keys = .{ .keys = &.{.of(0)}, .span = .{ .lo = 10, .hi = 20 } } },
    };
    for ([_]i64{ 9, 21, std.math.minInt(i64) }) |outside| {
        const span = try join_span.start(step, &.{}, lease, 1, evaluator);
        defer span.deinit(span.ctx);
        // In a lane that is left out, or where it is NULL, it is no key.
        const tile: c.Tile = .{ .len = 3, .keep = &.{0b101}, .columns = &.{
            .{ .valid = &.{0b011}, .data = .{ .int = &.{ 20, outside, outside } } },
        } };
        try collect(span, 1, tile);
        var other = tile;
        other.keep = &.{};
        try t.expectError(error.StatisticsMismatch, collect(span, 1, other));
    }
}

/// Every plan with this key over a tile without most of its rows, one without any and one without the few.
fn joinFew(
    a: A,
    held: Products,
    probe: c.Tile,
    build: c.Tile,
    keeps: [3][]const u64,
    want: *const [plans.len][]const Pair,
) !void {
    inline for (plans, want) |plan, pairs| if (plan.keys.len == 1 and plan.keys[0] == name) {
        errdefer if (a.ptr == t.allocator.ptr) std.debug.print("plan {any}\n", .{plan});
        var one: Probe = try .startWith(.{ .allocator = a, .bytes = lease.bytes }, plan, held, pairs, probe, build);
        defer one.step.deinit(one.step.ctx);
        for (keeps) |keep| {
            var tile = probe;
            tile.keep = keep;
            try one.take(tile);
        }
        try t.expectEqual(pairs.len, one.done);
    };
}

test "engine join: tiles with few rows left, and what if there is no memory for them" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]Example{ .some_null, .one_each }) |other| {
        const build = try example(a, other, 110, 6);
        const probe = try example(a, .some_null, 1300, 5);
        var keeps: [3][]u64 = undefined;
        for (&keeps) |*keep| {
            keep.* = try a.alloc(u64, (probe.len + 63) / 64);
            @memset(keep.*, 0);
        }
        for (0..probe.len) |row| keeps[if (row % 7 == 3) 0 else 2][row / 64] |= @as(u64, 1) << @intCast(row % 64);
        var want: [plans.len][]const Pair = undefined;
        for (plans, &want) |plan, *pairs| {
            var in_order: std.ArrayList(Pair) = .empty;
            const all = try pairsOf(a, plan, probe, build);
            for (keeps) |keep| for (all) |pair| if (c.isSet(keep, pair.row)) try in_order.append(a, pair);
            pairs.* = in_order.items;
        }
        const step: Held = try .start(&.{name}, 1);
        defer step.deinit();
        try step.take(1, build);
        const held = try step.sealed(1);
        shapes.forget();
        try joinFew(t.allocator, held, probe, build, keeps, &want);
        try t.expectEqual(other == .one_each, shapes.rowsBy(.join_picks_few) > 0);
        try t.checkAllAllocationFailures(t.allocator, joinFew, .{ held, probe, build, keeps, &want });
    }
}

fn holdAll(a: A, comptime keys: []const usize, workers: usize, tiles: []const c.Tile) !void {
    const held: Held = try .startWith(.{ .allocator = a, .bytes = lease.bytes }, keys, workers);
    defer held.deinit();
    for (tiles) |tile| try held.take(workers, tile);
    _ = try held.sealed(workers);
}

test "engine join: wherever memory runs out for the side that is held, what is there is released" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    for ([_]Example{ .some_null, .one_each }) |which| {
        const build = try example(arena.allocator(), which, 110, 6);
        // Two segments, so that two workers have rows.
        var tiles: [2]c.Tile = @splat(build);
        tiles[1].segment = 1;
        inline for (key_sets) |keys| for ([_]usize{ 1, 2 }) |workers| {
            errdefer std.debug.print("{t}, keys {any}, {d} workers\n", .{ which, keys, workers });
            const Of = struct {
                fn hold(a: A, n: usize, all: []const c.Tile) !void {
                    return holdAll(a, keys, n, all);
                }
            };
            try t.checkAllAllocationFailures(t.allocator, Of.hold, .{ workers, tiles[0..workers] });
        };
    }
}
