//! The expressions of one query. The binder and the chooser look inside them; a step only evaluates them, by id.
//!
//! What an operator means, and what type it gives, is decided by the expression code zpq already has. This file turns
//! a tile into the batch that code reads, and its result back into a column.

const std = @import("std");
const c = @import("../contract.zig");
const eval_table = @import("eval_table.zig");
const eval_tile = @import("eval_tile.zig");
const eval_arith = @import("eval_arith.zig");
const bound_expr = @import("bound_expr.zig");
const lp = @import("liteparser_c");
const ast = @import("../../core/expr/ast.zig");
const eval = @import("../../core/expr/eval.zig");
const expressions = @import("../../core/expr/parser.zig");
const Lower = @import("../../core/expr/sql_lower.zig").Lower;
const filters = @import("../../core/filter/parser.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const filter_eval = @import("../../core/filter/eval.zig");
const Selection = @import("../../core/filter/selection.zig").SelectionVector;
const resolver_mod = @import("../../core/resolver.zig");
const types = @import("../../core/types.zig");
const Diag = @import("../../core/diag.zig").Diag;
const tree = @import("tree.zig");
const shifted = @import("shifted.zig");
const Shift = shifted.Shift;

/// Where a column goes when columns that nobody uses are dropped, and whether only its presence is left.
pub const Place = struct { slot: usize, presence: bool = false };

fn sameMap(a: []const ?Place, b: []const ?Place) bool {
    if (a.len != b.len) return false;
    for (a, b) |x, y| if (!std.meta.eql(x, y)) return false;
    return true;
}

comptime {
    // Adding a field to any plan/call struct must update the shared program visitor below.
    std.debug.assert(@typeInfo(c.RowsPlan).@"struct".field_names.len == 2);
    std.debug.assert(@typeInfo(c.Grouping).@"struct".field_names.len == 2);
    std.debug.assert(@typeInfo(c.Call).@"struct".field_names.len == 7);
    std.debug.assert(@typeInfo(c.Join).@"struct".field_names.len == 8);
    std.debug.assert(@typeInfo(c.Windowing).@"struct".field_names.len == 4);
    std.debug.assert(@typeInfo(c.WindowPlan).@"struct".field_names.len == 2);
    std.debug.assert(@typeInfo(c.SortPlan).@"struct".field_names.len == 4);
    std.debug.assert(@typeInfo(c.SortKey).@"struct".field_names.len == 3);
    std.debug.assert(@typeInfo(c.ReadPlan).@"struct".field_names.len == 12);
    std.debug.assert(@typeInfo(c.GroupPlan).@"struct".field_names.len == 8);
    std.debug.assert(@typeInfo(c.Regrouping).@"struct".field_names.len == 2);
    std.debug.assert(@typeInfo(c.RegroupPlan).@"struct".field_names.len == 4);
    std.debug.assert(@typeInfo(c.Total).@"struct".field_names.len == 5);
    std.debug.assert(@typeInfo(c.KeysPlan).@"struct".field_names.len == 3);
    std.debug.assert(@typeInfo(c.BuildPlan).@"struct".field_names.len == 5);
    std.debug.assert(@typeInfo(c.ProbePlan).@"struct".field_names.len == 4);
    std.debug.assert(@typeInfo(c.LimitPlan).@"struct".field_names.len == 2);
}

/// Distinguishes scalar subquery slots from real input slots and grouped slots during binding.
pub const scalar_slot: usize = tree.scalar_slot;

pub const Program = struct {
    does: union(enum) {
        /// The input column itself, passed on as it is: a dictionary stays a dictionary.
        column: usize,
        /// A sealed scalar subquery slot broadcast across every lane of a tile.
        scalar: c.ScalarId,
        /// Explicit type/scale/lane coercion inserted by the binder (barrier to `choose.origin`).
        coerce: struct { input: c.ProgramId, from: c.Meaning, to: c.Meaning, beyond: Programs.Beyond = .fails },
        value: bound_expr.BoundExpr,
        /// True where the row passes. False and unknown are the same to a filter.
        condition: filter_ast.Filter,
        /// Condition with post-aggregate `UINT64` or `round(int, neg)` expression leaves bound natively.
        bound_condition: bound_expr.BoundPred,
    },
    /// Its result. The name is the expression as a person would write it.
    field: c.Field,
    /// The input columns it reads, in ascending order.
    reads: []const usize,
    /// Meaning of each slot in `reads` (parallel to `reads`), used to bridge tiles to `core/expr` and `core/filter`.
    read_meanings: []const c.Meaning = &.{},
    /// What it wants of each slot in `reads` (parallel to `reads`). A `column` wants what its result is wanted for.
    wants: []const Wants = &.{},
    /// Sealed scalar slots read by this program (appended after `reads` when evaluating).
    scalars: []const c.ScalarId = &.{},
    /// Meaning of each slot in `scalars` (parallel to `scalars`).
    scalar_meanings: []const c.Meaning = &.{},
};

const Wants = c.ReadSlot.Wants;

pub const Programs = struct {
    pub const Admit = @import("admit.zig").Admit;
    pub const Rules = expressions.Rules;
    /// Which calls can be read from the total of a column.
    pub const sources = shifted.sources;

    pub const ProgramInput = enum { first, second, both };
    pub const ProgramUse = struct {
        input: ProgramInput,
        project_slot: ?usize = null,
        /// What the result is wanted for.
        wants: Wants = .value,
    };

    pub const RemapCache = struct {
        entries: std.ArrayList(Entry) = .empty,

        const Entry = struct {
            old: c.ProgramId,
            map: []const ?Place,
            new: c.ProgramId,
        };

        fn lookup(cache: *const RemapCache, old: c.ProgramId, map: []const ?Place) ?c.ProgramId {
            for (cache.entries.items) |e| {
                if (e.old == old and sameMap(e.map, map)) return e.new;
            }
            return null;
        }
    };

    arena: std.mem.Allocator,
    parse: *lp.arena_t,
    diag: ?*Diag = null,
    rules: Rules = Rules.sql,
    list: std.ArrayList(Program) = .empty,

    pub fn evaluator(p: *const Programs) c.Evaluator {
        return .{ .ctx = p, .evaluate = evaluate, .first_failure = failureOf, .bind = bindScalars };
    }

    pub const Failure = eval_tile.Failure;

    /// The first kept physical lane in `0..tile.len` where `id` raises a deterministic row error, or null if none.
    /// `OutOfMemory` and `Canceled` propagate immediately; never writes `Diag`.
    pub fn firstFailure(p: *const Programs, id: c.ProgramId, tile: c.Tile, scratch: c.Lease) anyerror!?Failure {
        return p.firstFailureWith(&.{}, id, tile, scratch);
    }

    pub fn firstFailureWith(
        p: *const Programs,
        scalars: []const ?c.ScalarValue,
        id: c.ProgramId,
        tile: c.Tile,
        scratch: c.Lease,
    ) anyerror!?Failure {
        const program = p.of(id);
        if (program.does == .column or program.does == .scalar or tile.len == 0) return null;
        const work = try withScalars(scratch.allocator, program, scalars, tile);
        if (program.does == .value) {
            var bridge_state: LegacyBridge = .{
                .reads = work.reads,
                .read_meanings = work.meanings,
            };
            return eval_arith.firstBoundFailure(
                program.does.value,
                work.reads,
                work.meanings,
                work.tile,
                scratch.allocator,
                bridge_state.bridge(),
            );
        }
        const words = eval_tile.wordCount(tile.len);
        const probe_keep = try scratch.allocator.alloc(u64, words);
        @memset(probe_keep, 0);
        var row_arena = std.heap.ArenaAllocator.init(scratch.allocator);
        defer row_arena.deinit();

        for (0..words) |w| {
            const base = w * 64;
            const rem = @min(64, tile.len - base);
            var bits = eval_tile.fullMask(rem);
            if (tile.keep.len > 0) bits &= tile.keep[w];
            while (bits != 0) : (bits &= bits - 1) {
                const bi: u6 = @intCast(@ctz(bits));
                const row = base + bi;
                const bit = @as(u64, 1) << bi;
                probe_keep[w] = bit;
                defer probe_keep[w] = 0;
                _ = row_arena.reset(.retain_capacity);
                var single = tile;
                single.keep = probe_keep;
                _ = evaluateImpl(p, scalars, id, single, .{ .allocator = row_arena.allocator(), .bytes = scratch.bytes }) catch |err| {
                    if (err == error.OutOfMemory or err == error.Canceled) return err;
                    return .{ .row = row, .err = err };
                };
            }
        }
        return null;
    }

    pub fn of(p: *const Programs, id: c.ProgramId) Program {
        return p.list.items[id.index()];
    }

    pub const VisitMode = enum { visit, map };

    /// One exhaustive list of every `ProgramId` held by a bound relation operation (no `else`).
    pub fn forEachRelationProgram(
        comptime mode: VisitMode,
        arena: if (mode == .map) std.mem.Allocator else void,
        does: @FieldType(c.Bound.Relation, "does"),
        cb: anytype,
    ) anyerror!(if (mode == .map) @FieldType(c.Bound.Relation, "does") else void) {
        switch (does) {
            .source, .regroup, .union_all => return if (mode == .map) does else {},
            .rows => |rows| {
                const out = try forEachRows(mode, arena, rows, cb);
                return if (mode == .map) .{ .rows = out } else {};
            },
            .group => |g| {
                const keys = try forEachIds(mode, arena, g.keys, .first, cb);
                const calls = try forEachCalls(mode, arena, g.calls, cb);
                return if (mode == .map) .{ .group = .{ .keys = keys, .calls = calls } } else {};
            },
            .join => |j| {
                const left_keys = try forEachIds(mode, arena, j.left_keys, .first, cb);
                const right_keys = try forEachIds(mode, arena, j.right_keys, .second, cb);
                const residual = try forEachOptId(mode, j.residual, .{ .input = .both }, cb);
                if (mode != .map) return;
                // All else about it stays, whatever that is.
                var join = j;
                join.left_keys = left_keys;
                join.right_keys = right_keys;
                join.residual = residual;
                return .{ .join = join };
            },
            .window => |w| {
                const partition = try forEachIds(mode, arena, w.partition, .first, cb);
                const order = try forEachSortKeys(mode, arena, w.order, cb);
                const calls = try forEachWindowCalls(mode, arena, w.calls, cb);
                return if (mode == .map) .{ .window = .{
                    .partition = partition,
                    .order = order,
                    .calls = calls,
                    .kept = w.kept,
                } } else {};
            },
            .sort => |s| {
                const keys = try forEachSortKeys(mode, arena, s.keys, cb);
                return if (mode == .map) .{ .sort = .{
                    .keys = keys,
                    .limit = s.limit,
                    .offset = s.offset,
                } } else {};
            },
        }
    }

    /// One exhaustive list of every `ProgramId` held by a physical step operation (no `else`).
    pub fn forEachStepProgram(op: c.Step.Op, cb: anytype) anyerror!void {
        switch (op) {
            .read => |r| if (r.filter) |rf| try cb.call(rf.program, .{ .input = .first }),
            .rows => |rows| _ = try forEachRows(.visit, {}, rows, cb),
            .group => |g| {
                _ = try forEachIds(.visit, {}, g.keys, .first, cb);
                for (g.totals) |total| {
                    try forEachOptId(.visit, total.arg, .{ .input = .first }, cb);
                    try forEachOptId(.visit, total.arg2, .{ .input = .first }, cb);
                    try forEachOptId(.visit, total.filter, .{ .input = .first }, cb);
                }
            },
            .keys => |k| _ = try forEachIds(.visit, {}, k.keys, .first, cb),
            .build => |b| _ = try forEachIds(.visit, {}, b.keys, .first, cb),
            .probe => |pr| {
                _ = try forEachIds(.visit, {}, pr.keys, .first, cb);
                _ = try forEachOptId(.visit, pr.also(), .{ .input = .both }, cb);
            },
            .sort => |s| _ = try forEachSortKeys(.visit, {}, s.keys, cb),
            .window => |w| {
                _ = try forEachIds(.visit, {}, w.asked.partition, .first, cb);
                _ = try forEachSortKeys(.visit, {}, w.asked.order, cb);
                _ = try forEachWindowCalls(.visit, {}, w.asked.calls, cb);
            },
            // The programs of what it adds up are those of the step that made the groups.
            .regroup, .limit, .scalar => {},
        }
    }

    fn forEachOptId(comptime mode: VisitMode, opt: ?c.ProgramId, use: ProgramUse, cb: anytype) anyerror!(if (mode == .map) ?c.ProgramId else void) {
        if (opt) |id| {
            const res = try cb.call(id, use);
            return if (mode == .map) res else {};
        }
        return if (mode == .map) null else {};
    }

    fn forEachIds(
        comptime mode: VisitMode,
        arena: if (mode == .map) std.mem.Allocator else void,
        ids: []const c.ProgramId,
        input: ProgramInput,
        cb: anytype,
    ) anyerror!(if (mode == .map) []const c.ProgramId else void) {
        if (mode == .visit) {
            for (ids) |id| try cb.call(id, .{ .input = input });
            return;
        }
        const out = try arena.alloc(c.ProgramId, ids.len);
        for (ids, out) |id, *dst| dst.* = try cb.call(id, .{ .input = input });
        return out;
    }

    fn forEachRows(
        comptime mode: VisitMode,
        arena: if (mode == .map) std.mem.Allocator else void,
        rows: c.RowsPlan,
        cb: anytype,
    ) anyerror!(if (mode == .map) c.RowsPlan else void) {
        const filter = try forEachOptId(mode, rows.filter, .{ .input = .first }, cb);
        const proj = rows.project orelse return if (mode == .map) .{ .filter = filter, .project = null } else {};
        if (mode == .visit) {
            for (proj, 0..) |id, slot| try cb.call(id, .{ .input = .first, .project_slot = slot });
            return;
        }
        const out = try arena.alloc(c.ProgramId, proj.len);
        for (proj, out, 0..) |id, *dst, slot| dst.* = try cb.call(id, .{ .input = .first, .project_slot = slot });
        return .{ .filter = filter, .project = out };
    }

    fn forEachCalls(
        comptime mode: VisitMode,
        arena: if (mode == .map) std.mem.Allocator else void,
        calls: []const c.Call,
        cb: anytype,
    ) anyerror!(if (mode == .map) []const c.Call else void) {
        if (mode == .visit) {
            for (calls) |call| {
                _ = try forEachOptId(.visit, call.arg, argUse(call), cb);
                _ = try forEachOptId(.visit, call.arg2, .{ .input = .first, .wants = .value }, cb);
                _ = try forEachOptId(.visit, call.filter, .{ .input = .first }, cb);
            }
            return;
        }
        const out = try arena.alloc(c.Call, calls.len);
        for (calls, out) |call, *dst| dst.* = .{
            .kind = call.kind,
            .arg = try forEachOptId(.map, call.arg, argUse(call), cb),
            .arg2 = try forEachOptId(.map, call.arg2, .{ .input = .first, .wants = .value }, cb),
            .filter = try forEachOptId(.map, call.filter, .{ .input = .first }, cb),
            .distinct = call.distinct,
            .param = call.param,
            .sep = call.sep,
        };
        return out;
    }

    fn argUse(call: c.Call) ProgramUse {
        return .{ .input = .first, .wants = if (call.kind == .count and !call.distinct) .presence else .value };
    }

    fn forEachSortKeys(
        comptime mode: VisitMode,
        arena: if (mode == .map) std.mem.Allocator else void,
        keys: []const c.SortKey,
        cb: anytype,
    ) anyerror!(if (mode == .map) []const c.SortKey else void) {
        if (mode == .visit) {
            for (keys) |key| try cb.call(key.expr, .{ .input = .first });
            return;
        }
        const out = try arena.alloc(c.SortKey, keys.len);
        for (keys, out) |key, *dst| dst.* = .{
            .expr = try cb.call(key.expr, .{ .input = .first }),
            .direction = key.direction,
            .nulls = key.nulls,
        };
        return out;
    }

    fn forEachWindowCalls(
        comptime mode: VisitMode,
        arena: if (mode == .map) std.mem.Allocator else void,
        calls: []const c.WindowCall,
        cb: anytype,
    ) anyerror!(if (mode == .map) []const c.WindowCall else void) {
        const out = if (mode == .map) try arena.dupe(c.WindowCall, calls);
        for (calls, 0..) |call, i| {
            const start = try forEachFrameEnd(mode, call.frame.start, cb);
            const end = try forEachFrameEnd(mode, call.frame.end, cb);
            if (mode == .map) out[i].frame = .{ .rows = call.frame.rows, .start = start, .end = end };
        }
        for (calls, 0..) |call, i| switch (call.what) {
            .row_number, .rank, .dense_rank, .percent_rank, .cume_dist, .ntile => {},
            .away => |away| {
                const arg = try cb.call(away.arg, .{ .input = .first });
                const other = try forEachOptId(mode, away.other, .{ .input = .first }, cb);
                if (mode == .map) out[i].what = .{ .away = .{ .arg = arg, .by = away.by, .other = other } };
            },
            .nth => |nth| {
                const arg = try cb.call(nth.arg, .{ .input = .first });
                if (mode == .map) out[i].what = .{ .nth = .{ .arg = arg, .n = nth.n, .from_end = nth.from_end } };
            },
            .total => |total| {
                const new = try forEachCalls(mode, arena, &.{total}, cb);
                if (mode == .map) out[i].what = .{ .total = new[0] };
            },
        };
        if (mode == .map) return out;
    }

    fn forEachFrameEnd(
        comptime mode: VisitMode,
        end: c.WindowFrame.End,
        cb: anytype,
    ) anyerror!(if (mode == .map) c.WindowFrame.End else void) {
        if (end != .to) return if (mode == .map) end;
        const key = try cb.call(end.to.key, .{ .input = .first });
        const bound = try cb.call(end.to.bound, .{ .input = .first });
        if (mode == .map) return .{ .to = .{ .key = key, .bound = bound, .rises = end.to.rises } };
    }

    /// Return a `ProgramId` reading the remapped slots in `map`. One of which only the presence is left is a BOOLEAN from
    /// here on, and `id` asks no more of it. Leaves the original `Program` untouched and
    /// reuses cached IDs when two operations share a program under an identical map.
    pub fn remap(p: *Programs, cache: *RemapCache, id: c.ProgramId, map: []const ?Place) !c.ProgramId {
        const prog = p.of(id);
        const identity = for (prog.reads) |slot| {
            if (map[slot].?.slot != slot or map[slot].?.presence) break false;
        } else true;
        if (identity) return id;
        if (cache.lookup(id, map)) |cached| return cached;

        const reads = try p.arena.alloc(usize, prog.reads.len);
        const read_meanings = try p.arena.dupe(c.Meaning, prog.read_meanings);
        for (prog.reads, reads, read_meanings) |slot, *dst, *meaning| {
            const place = map[slot].?;
            dst.* = place.slot;
            if (place.presence) meaning.* = .boolean;
        }
        var field = prog.field;
        if (prog.does == .column) field.meaning = read_meanings[0];
        const new_id = try p.add(.{
            .does = switch (prog.does) {
                .column => |slot| .{ .column = map[slot].?.slot },
                .scalar => prog.does,
                .coerce => |co| .{ .coerce = .{
                    .input = try p.remap(cache, co.input, map),
                    .from = co.from,
                    .to = co.to,
                    .beyond = co.beyond,
                } },
                // Bound expressions and filters index `reads` locally (0..reads.len-1), so slot remapping leaves them intact.
                .value, .condition, .bound_condition => prog.does,
            },
            .field = field,
            .reads = reads,
            .read_meanings = read_meanings,
            .wants = prog.wants,
            .scalars = prog.scalars,
            .scalar_meanings = prog.scalar_meanings,
        });
        try cache.entries.append(p.arena, .{
            .old = id,
            .map = try p.arena.dupe(?Place, map),
            .new = new_id,
        });
        return new_id;
    }

    pub fn column(p: *Programs, fields: c.Schema, slot: usize) !c.ProgramId {
        return p.add(.{
            .does = .{ .column = slot },
            .field = fields[slot],
            .reads = try p.arena.dupe(usize, &.{slot}),
            .read_meanings = try p.arena.dupe(c.Meaning, &.{fields[slot].meaning}),
            .wants = &.{.value},
        });
    }

    /// Null unless it is a column of whole numbers, as it is or with a constant added or taken away.
    pub fn shift(p: *const Programs, id: c.ProgramId) ?Shift {
        const program = p.of(id);
        const sum = switch (program.does) {
            .column => |slot| {
                const own = wholeNumber(program.field.meaning) orelse return null;
                return .{ .slot = slot, .from = own, .to = own };
            },
            .value => |expr| expr,
            else => return null,
        };
        if (sum != .call) return null;
        const minus = switch (eval_table.binOpOf(sum.call.bound) orelse return null) {
            .add => false,
            .sub => true,
            else => return null,
        };
        const left, const right = .{ sum.call.args[0].*, sum.call.args[1].* };
        const column_, const number = if (left == .col) .{ left, right } else .{ right, left };
        if (column_ != .col or number != .literal or (minus and left != .col)) return null;
        const n = number.literal.int_lit orelse return null;
        return .{
            .slot = program.reads[column_.col.local],
            .by = std.math.cast(i64, if (minus) std.math.negate(n) catch return null else n) orelse return null,
            .from = wholeNumber(column_.col.meaning) orelse return null,
            .to = wholeNumber(sum.meaning()) orelse return null,
        };
    }

    fn wholeNumber(meaning: c.Meaning) ?ast.IntType {
        return if (meaning == .int and meaning.lane() == .int) ast.IntType.ofMeaning(meaning) else null;
    }

    /// The number `x` in every row, or NULL.
    pub fn constant(p: *Programs, meaning: c.Meaning, x: ?i64) !c.ProgramId {
        return p.literal(
            meaning,
            if (x) |n| .{ .int_const = n } else .null_const,
            if (x) |n| try std.fmt.allocPrint(p.arena, "{d}", .{n}) else "NULL",
        );
    }

    /// The same for a value of any lane, which has to be that of `meaning`.
    pub fn literal(p: *Programs, meaning: c.Meaning, val: eval_table.Val, name: []const u8) !c.ProgramId {
        return p.add(.{
            .does = .{ .value = .{ .literal = .{
                .meaning = meaning,
                .val = val,
                .int_lit = if (val == .int_const) val.int_const else null,
            } } },
            .field = .{ .name = name, .meaning = meaning, .nullable = val == .null_const },
            .reads = &.{},
            .read_meanings = &.{},
        });
    }

    pub fn coerce(p: *Programs, input: c.ProgramId, to: c.Meaning) !c.ProgramId {
        return p.coerceWith(input, to, .fails);
    }

    /// What a value becomes that has more digits than the DECIMAL it is taken to.
    pub const Beyond = enum {
        fails,
        /// A number that no DECIMAL is, for a key: compared with values of that type, it equals none of them.
        equals_none,
    };

    pub fn coerceWith(p: *Programs, input: c.ProgramId, to: c.Meaning, beyond: Beyond) !c.ProgramId {
        const src = p.of(input);
        if (!needsCoerce(src.field.meaning, to)) return input;
        for (p.list.items, 0..) |existing, i| {
            if (existing.does == .coerce and existing.does.coerce.input == input and existing.does.coerce.to.eql(to)) {
                return .of(i);
            }
        }
        return p.add(.{
            .does = .{ .coerce = .{ .input = input, .from = src.field.meaning, .to = to, .beyond = beyond } },
            .field = .{ .name = src.field.name, .meaning = to, .nullable = src.field.nullable },
            .reads = src.reads,
            .read_meanings = src.read_meanings,
            .wants = src.wants,
            .scalars = src.scalars,
            .scalar_meanings = src.scalar_meanings,
        });
    }

    /// Re-type a bare SQL `NULL` literal column to `to`, materializing an all-null column in `to.lane()`.
    pub fn coerceNull(p: *Programs, input: c.ProgramId, to: c.Meaning) !c.ProgramId {
        const src = p.of(input);
        return p.add(.{
            .does = .{ .coerce = .{ .input = input, .from = .null_only, .to = to } },
            .field = .{ .name = src.field.name, .meaning = to, .nullable = true },
            .reads = src.reads,
            .read_meanings = src.read_meanings,
            .wants = src.wants,
        });
    }

    /// True if converting `from` to `to` changes runtime representation (scale, lane, or int/dec -> double).
    pub fn needsCoerce(from: c.Meaning, to: c.Meaning) bool {
        if (from.eql(to)) return false;
        if (from.lane() != to.lane()) return true;
        return switch (from) {
            .decimal => |a| switch (to) {
                .decimal => |b| a.scale != b.scale,
                else => true,
            },
            .int => to != .int,
            .float => to != .float,
            else => true,
        };
    }

    /// `node`, whose column references are slot names (`slotName`) of an input with these `fields`.
    pub fn value(p: *Programs, fields: c.Schema, node: *const tree.Node, reads: []const usize) !c.ProgramId {
        return p.valueWithScalars(fields, node, reads, &.{});
    }

    pub fn valueWithScalars(
        p: *Programs,
        fields: c.Schema,
        node: *const tree.Node,
        reads: []const usize,
        scalar_fields: c.Schema,
    ) !c.ProgramId {
        return p.valueWithScalarsPostAgg(fields, node, reads, scalar_fields, &.{});
    }

    pub fn valueWithScalarsPostAgg(
        p: *Programs,
        fields: c.Schema,
        node: *const tree.Node,
        reads: []const usize,
        scalar_fields: c.Schema,
        post_agg: []const bool,
    ) !c.ProgramId {
        if (node.kind == lp.LP_EXPR_COLUMN_REF) {
            if (tree.slotOf(node)) |slot| if (slot >= scalar_slot) {
                const sid: c.ScalarId = .of(slot - scalar_slot);
                const field = scalar_fields[sid.index()];
                return p.add(.{
                    .does = .{ .scalar = sid },
                    .field = field,
                    .reads = &.{},
                    .read_meanings = &.{},
                    .scalars = try p.arena.dupe(c.ScalarId, &.{sid}),
                    .scalar_meanings = try p.arena.dupe(c.Meaning, &.{field.meaning}),
                });
            };
            return p.column(fields, reads[0]);
        }
        const rw = try p.rewriteScalars(fields, node, reads, scalar_fields);
        try checkFlagStringColumnClash(p.arena, fields, rw.node, p.diag);
        var lower: Lower = .{ .arena = p.arena, .lp_arena = p.parse };
        const sr = resolver_mod.SchemaResolver.initSlots(rw.fields, rw.reads);
        const read_meanings = try p.meaningsFor(rw.fields, rw.reads);
        const bound = bound_expr.bindSyntaxWith(p.arena, try lower.expression(rw.node, 0), &sr, read_meanings, p.rules, p.diag, post_agg) catch |err|
            return p.named(rw.fields, err);
        const meaning = bound.resultMeaning();
        const read_nullable = try p.arena.alloc(bool, rw.reads.len);
        for (rw.reads, read_nullable) |slot, *dst| dst.* = rw.fields[slot].nullable;
        return p.add(.{
            .does = .{ .value = bound },
            .field = .{ .name = try p.nameOf(rw.node, rw.fields), .meaning = meaning, .nullable = bound.mayBeNull(read_nullable) },
            .reads = reads,
            .read_meanings = read_meanings[0..reads.len],
            .wants = try p.wantsOf(node, reads),
            .scalars = rw.scalars,
            .scalar_meanings = rw.scalar_meanings,
        });
    }

    /// The parsers know a column only by its slot, and so does what they say of it. Whoever reads that knows its name.
    fn named(p: *const Programs, fields: c.Schema, err: anytype) @TypeOf(err) {
        if (p.diag) |diag| if (tree.slotNamed(diag.column.get())) |slot| {
            if (slot < fields.len) diag.column.set(fields[slot].name);
        };
        return err;
    }

    pub fn condition(p: *Programs, fields: c.Schema, node: *const tree.Node, reads: []const usize) !c.ProgramId {
        return p.conditionWithScalars(fields, node, reads, &.{});
    }

    /// Filter on synthetic set-operation tag aggregate slot(s):
    /// - `intersect = false` (`EXCEPT`): `slot == 0`
    /// - `intersect = true` (`INTERSECT`): `slot == 0 AND (slot + 1) == 1`
    pub fn setOpTagFilter(p: *Programs, slot: usize, intersect: bool) !c.ProgramId {
        if (!intersect) {
            const reads = try p.arena.dupe(usize, &.{slot});
            const meanings = try p.arena.dupe(c.Meaning, &.{c.Meaning.int64});
            const wants = try p.arena.dupe(Wants, &.{.value});
            return p.add(.{
                .does = .{ .condition = .{ .int64 = .{ .col_idx = 0, .op = .Eq, .value = 0 } } },
                .field = .{ .name = "__except", .meaning = .boolean },
                .reads = reads,
                .read_meanings = meanings,
                .wants = wants,
            });
        }
        const reads = try p.arena.dupe(usize, &.{ slot, slot + 1 });
        const meanings = try p.arena.dupe(c.Meaning, &.{ c.Meaning.int64, c.Meaning.int64 });
        const wants = try p.arena.dupe(Wants, &.{ .value, .value });
        const children = try p.arena.dupe(filter_ast.Filter, &.{
            .{ .int64 = .{ .col_idx = 0, .op = .Eq, .value = 0 } },
            .{ .int64 = .{ .col_idx = 1, .op = .Eq, .value = 1 } },
        });
        return p.add(.{
            .does = .{ .condition = .{ .and_filter = .{ .children = children } } },
            .field = .{ .name = "__intersect", .meaning = .boolean },
            .reads = reads,
            .read_meanings = meanings,
            .wants = wants,
        });
    }

    pub fn conditionWithScalars(
        p: *Programs,
        fields: c.Schema,
        node: *const tree.Node,
        reads: []const usize,
        scalar_fields: c.Schema,
    ) !c.ProgramId {
        return p.conditionWithScalarsPostAgg(fields, node, reads, scalar_fields, &.{});
    }

    pub fn conditionWithScalarsPostAgg(
        p: *Programs,
        fields: c.Schema,
        node: *const tree.Node,
        reads: []const usize,
        scalar_fields: c.Schema,
        post_agg: []const bool,
    ) !c.ProgramId {
        const rw = try p.rewriteScalars(fields, node, reads, scalar_fields);
        try checkFlagStringColumnClash(p.arena, fields, rw.node, p.diag);
        var lower: Lower = .{ .arena = p.arena, .lp_arena = p.parse };
        const sr = resolver_mod.SchemaResolver.initSlots(rw.fields, rw.reads);
        const pred_syn = try lower.predicate(rw.node, 0);
        const has_post_agg = for (post_agg) |f| {
            if (f) break true;
        } else false;
        const saved_diag: ?Diag = if (has_post_agg and p.diag != null) p.diag.?.* else null;
        if (filters.bindSyntaxWith(p.arena, pred_syn, sr.resolver(), p.rules, p.diag)) |bound| {
            const read_meanings = try p.meaningsFor(fields, reads);
            return p.add(.{
                .does = .{ .condition = bound },
                .field = .{ .name = try p.nameOf(rw.node, rw.fields), .meaning = .boolean },
                .reads = reads,
                .read_meanings = read_meanings,
                .wants = try p.wantsOf(node, reads),
                .scalars = rw.scalars,
                .scalar_meanings = rw.scalar_meanings,
            });
        } else |err| {
            if (!has_post_agg or (err != error.Unsigned64Operand and err != error.TypeMismatch)) return p.named(rw.fields, err);
            if (p.diag) |d| d.* = saved_diag.?;
            const read_meanings = try p.meaningsFor(rw.fields, rw.reads);
            const bound_pred = bound_expr.bindPredWith(p.arena, pred_syn, &sr, read_meanings, p.rules, p.diag, post_agg) catch |err2|
                return p.named(rw.fields, err2);
            return p.add(.{
                .does = .{ .bound_condition = bound_pred },
                .field = .{ .name = try p.nameOf(rw.node, rw.fields), .meaning = .boolean },
                .reads = reads,
                .read_meanings = read_meanings[0..reads.len],
                .wants = try p.wantsOf(node, reads),
                .scalars = rw.scalars,
                .scalar_meanings = rw.scalar_meanings,
            });
        }
    }

    /// What `node` wants of each slot it reads.
    fn wantsOf(p: *Programs, node: *const tree.Node, reads: []const usize) ![]const Wants {
        const wants = try p.arena.alloc(Wants, reads.len);
        @memset(wants, .presence);
        var mark: struct {
            reads: []const usize,
            wants: []Wants,

            pub fn enter(m: *@This(), at: *tree.Node) !tree.Walk {
                if (tree.presenceOf(at) != null) return .skip;
                const slot = tree.slotOf(at) orelse return .children;
                if (slot >= scalar_slot) return .skip;
                m.wants[std.mem.indexOfScalar(usize, m.reads, slot).?] = .value;
                return .skip;
            }
        } = .{ .reads = reads, .wants = wants };
        try tree.walk(@constCast(node), &mark);
        return wants;
    }

    const Rewritten = struct {
        node: *const tree.Node,
        fields: c.Schema,
        reads: []const usize,
        scalars: []const c.ScalarId = &.{},
        scalar_meanings: []const c.Meaning = &.{},
    };

    fn rewriteScalars(
        p: *Programs,
        fields: c.Schema,
        node: *const tree.Node,
        reads: []const usize,
        scalar_fields: c.Schema,
    ) !Rewritten {
        if (scalar_fields.len == 0) return .{ .node = node, .fields = fields, .reads = reads };
        const Find = struct {
            found: bool = false,
            pub fn enter(f: *@This(), n: *tree.Node) !tree.Walk {
                if (tree.slotOf(n)) |slot| if (slot >= scalar_slot) {
                    f.found = true;
                    return .stop;
                };
                return .children;
            }
        };
        var find: Find = .{};
        try tree.walk(@constCast(node), &find);
        if (!find.found) return .{ .node = node, .fields = fields, .reads = reads };

        const copy = try tree.clone(p.parse, node);
        var sids: std.ArrayList(c.ScalarId) = .empty;
        var sfields: std.ArrayList(c.Field) = .empty;
        var smeanings: std.ArrayList(c.Meaning) = .empty;
        const Rewrite = struct {
            p: *Programs,
            base: usize,
            scalar_fields: c.Schema,
            sids: *std.ArrayList(c.ScalarId),
            sfields: *std.ArrayList(c.Field),
            smeanings: *std.ArrayList(c.Meaning),
            pub fn enter(r: *@This(), n: *tree.Node) !tree.Walk {
                const slot = tree.slotOf(n) orelse return .children;
                if (slot < scalar_slot) return .skip;
                const sid: c.ScalarId = .of(slot - scalar_slot);
                const idx = std.mem.indexOfScalar(c.ScalarId, r.sids.items, sid) orelse blk: {
                    const f = r.scalar_fields[sid.index()];
                    try r.sids.append(r.p.arena, sid);
                    try r.sfields.append(r.p.arena, f);
                    try r.smeanings.append(r.p.arena, f.meaning);
                    break :blk r.sids.items.len - 1;
                };
                try tree.setSlot(r.p.arena, n, r.base + idx);
                return .skip;
            }
        };
        var rewrite: Rewrite = .{
            .p = p,
            .base = fields.len,
            .scalar_fields = scalar_fields,
            .sids = &sids,
            .sfields = &sfields,
            .smeanings = &smeanings,
        };
        try tree.walk(copy, &rewrite);
        const combined_fields = try std.mem.concat(p.arena, c.Field, &.{ fields, sfields.items });
        const combined_reads = try p.arena.alloc(usize, reads.len + sids.items.len);
        @memcpy(combined_reads[0..reads.len], reads);
        for (0..sids.items.len) |i| combined_reads[reads.len + i] = fields.len + i;
        return .{
            .node = copy,
            .fields = combined_fields,
            .reads = combined_reads,
            .scalars = sids.items,
            .scalar_meanings = smeanings.items,
        };
    }

    /// Reject `--filter` tokens on string/binary columns that are not single-quoted and match a column name
    /// (`s = t` or `s = "t"`), matching `core/filter/parser.zig:stringValue`.
    fn checkFlagStringColumnClash(arena: std.mem.Allocator, fields: c.Schema, root: *const tree.Node, diag: ?*Diag) !void {
        const checkPair = struct {
            fn go(a: std.mem.Allocator, fs: c.Schema, lhs: ?*const tree.Node, rhs: ?*const tree.Node, dg: ?*Diag) !void {
                const l = lhs orelse return;
                const r = rhs orelse return;
                if (r.kind != lp.LP_EXPR_FLAG_TOKEN) return;
                const slot = tree.slotOf(l) orelse return;
                if (slot >= fs.len) return;
                const m = fs[slot].meaning;
                if (m != .text and m != .json and m != .binary) return;
                const tok = std.mem.span(r.u.literal.value);
                if (tok.len == 0 or tok[0] == '\'' or std.ascii.eqlIgnoreCase(tok, "NULL")) return;
                const unq = try tree.unquoteIdent(a, tok);
                for (fs) |f| {
                    if (std.mem.eql(u8, f.name, unq)) {
                        Diag.set(dg, fs[slot].name, .non_literal_value);
                        return error.BadValue;
                    }
                }
            }
        }.go;

        var stack: std.ArrayList(*const tree.Node) = .empty;
        defer stack.deinit(arena);
        try stack.append(arena, root);
        while (stack.pop()) |cur| {
            switch (cur.kind) {
                lp.LP_EXPR_BINARY_OP => {
                    const b = cur.u.binary;
                    switch (b.op) {
                        lp.LP_OP_EQ, lp.LP_OP_NE, lp.LP_OP_LT, lp.LP_OP_LE, lp.LP_OP_GT, lp.LP_OP_GE, lp.LP_OP_LIKE, lp.LP_OP_ILIKE => {
                            try checkPair(arena, fields, b.left, b.right, diag);
                        },
                        lp.LP_OP_AND, lp.LP_OP_OR => {
                            if (b.right) |rn| try stack.append(arena, rn);
                            if (b.left) |ln| try stack.append(arena, ln);
                        },
                        else => {},
                    }
                },
                lp.LP_EXPR_UNARY_OP => if (cur.u.unary.operand) |op| try stack.append(arena, op),
                lp.LP_EXPR_BETWEEN => {
                    try checkPair(arena, fields, cur.u.between.expr, cur.u.between.low, diag);
                    try checkPair(arena, fields, cur.u.between.expr, cur.u.between.high, diag);
                },
                lp.LP_EXPR_IN => for (tree.list(cur.u.in.values)) |v| try checkPair(arena, fields, cur.u.in.expr, v, diag),
                lp.LP_EXPR_CASE => {
                    for (tree.list(cur.u.case_.when_exprs)) |w| try stack.append(arena, w);
                    if (cur.u.case_.else_expr) |el| try stack.append(arena, el);
                },
                lp.LP_EXPR_FUNCTION => for (tree.list(cur.u.function.args)) |arg| try stack.append(arena, arg),
                else => {},
            }
        }
    }

    fn meaningsFor(p: *Programs, fields: c.Schema, reads: []const usize) ![]const c.Meaning {
        const out = try p.arena.alloc(c.Meaning, reads.len);
        for (reads, out) |slot, *dst| dst.* = fields[slot].meaning;
        return out;
    }

    /// What a condition asks of single columns, one demand for each comparison, plus disjunctions of AND branches.
    pub const Demands = struct {
        list: std.ArrayList(Demand) = .empty,
        disj: std.ArrayList([]const []const DemandNode) = .empty,
        scalars: std.ArrayList(ScalarDemand) = .empty,
        /// Every row that passes the condition meets all demands. If this is set, every other row fails one.
        exact: bool = true,
    };
    pub const Demand = struct { slot: usize, set: c.KeySet, keep_null: bool, from_or: bool = false };
    pub const DemandNode = union(enum) {
        column: Demand,
        any: []const []const DemandNode,
    };
    pub const ScalarDemand = struct {
        slot: usize,
        scalar: c.ScalarId,
        op: c.KeySet.Cmp,
    };

    const max_cut_depth: usize = 16;
    const max_cut_leaves: usize = 64;

    /// Whether there can be a row it fails on, as a division by zero does. There is none if it only passes a column on,
    /// or compares columns with constants or with each other.
    pub fn canFail(p: *const Programs, id: c.ProgramId) bool {
        const program = p.of(id);
        return switch (program.does) {
            .column, .scalar => false,
            .value => |bound| bound != .literal,
            .coerce, .bound_condition => true,
            .condition => |filter| computes(filter, program.read_meanings),
        };
    }

    /// Whether a grouping can fail on some rows, so that it matters which ones it gets.
    pub fn groupCanFail(p: *const Programs, group: c.Grouping) bool {
        for (group.keys) |key| if (p.canFail(key)) return true;
        for (group.calls) |call| {
            if (call.filter) |filter| if (p.canFail(filter)) return true;
            if (call.arg2) |arg2| if (p.canFail(arg2)) return true;
            const arg = call.arg orelse continue;
            if (call.kind == .approx_count_distinct) {
                const m = p.of(arg).field.meaning;
                if (m == .timestamp and m.timestamp.unit == .millis) return true;
            }
            // The sum of numbers this wide may not fit.
            if (p.canFail(arg) or p.of(arg).field.lane() == .wide) return true;
        }
        return false;
    }

    fn computes(filter: filter_ast.Filter, meanings: []const c.Meaning) bool {
        return switch (filter) {
            .and_filter, .or_filter => |all| for (all.children) |one| {
                if (computes(one, meanings)) break true;
            } else false,
            .int32, .int64, .uint64, .float, .double, .decimal, .string, .boolean, .null_check, .like => false,
            // Two columns whose values are compared as they are. Others may have to be converted first.
            .expr => |both| both.left.* != .col_ref or both.right.* != .col_ref or !eval_arith.canCompareExpr(both, meanings),
            else => true,
        };
    }

    pub fn demands(p: *const Programs, a: std.mem.Allocator, id: c.ProgramId) !Demands {
        var all: Demands = .{};
        const prog = p.of(id);
        if (prog.scalars.len > 0) all.exact = false;
        if (prog.does != .condition) {
            all.exact = false;
            return all;
        }
        try collect(a, prog.does.condition, prog.reads, prog.read_meanings, prog.scalars, prog.scalar_meanings, &all);
        return all;
    }

    fn realSlot(reads: []const usize, col_idx: usize) ?usize {
        return if (col_idx < reads.len) reads[col_idx] else null;
    }

    fn cmpOp(op: filter_ast.Operator) c.KeySet.Cmp {
        return switch (op) {
            .Eq => .eq,
            .NotEq => .ne,
            .Lt => .lt,
            .LtEq => .le,
            .Gt => .gt,
            .GtEq => .ge,
        };
    }

    fn collect(
        a: std.mem.Allocator,
        filter: filter_ast.Filter,
        reads: []const usize,
        meanings: []const c.Meaning,
        scalars: []const c.ScalarId,
        scalar_meanings: []const c.Meaning,
        all: *Demands,
    ) !void {
        const one: Demand = switch (filter) {
            .and_filter => |every| {
                for (every.children) |child| try collect(a, child, reads, meanings, scalars, scalar_meanings, all);
                if (every.null_member) all.exact = false;
                return;
            },
            .or_filter => |any| {
                if (any.null_member) all.exact = false;
                if (try oneOf(a, any, reads, meanings)) |single| {
                    try all.list.append(a, single);
                    return;
                }
                var leaves: usize = 0;
                if (try collectDisjunction(a, any, reads, meanings, 0, &leaves, &all.exact)) |branches| {
                    try all.disj.append(a, branches);
                } else {
                    all.exact = false;
                }
                return;
            },
            .expr => |ec| {
                all.exact = false;
                if (scalars.len > 0 and ec.left.* == .col_ref and ec.right.* == .col_ref) {
                    const li = ec.left.col_ref.col_idx;
                    const ri = ec.right.col_ref.col_idx;
                    const n = reads.len;
                    const pair: ?struct { real: usize, sc: usize, op: filter_ast.Operator } =
                        if (li < n and ri >= n)
                            .{ .real = li, .sc = ri - n, .op = ec.op }
                        else if (ri < n and li >= n)
                            .{ .real = ri, .sc = li - n, .op = switch (ec.op) {
                                .Eq => .Eq,
                                .NotEq => .NotEq,
                                .Lt => .Gt,
                                .LtEq => .GtEq,
                                .Gt => .Lt,
                                .GtEq => .LtEq,
                            } }
                        else
                            null;
                    if (pair) |pr| if (meanings[pr.real].eql(scalar_meanings[pr.sc])) {
                        try all.scalars.append(a, .{
                            .slot = reads[pr.real],
                            .scalar = scalars[pr.sc],
                            .op = cmpOp(pr.op),
                        });
                    };
                }
                return;
            },
            .null_check => |check| one: {
                const slot = realSlot(reads, check.col_idx) orelse {
                    all.exact = false;
                    return;
                };
                break :one .{
                    .slot = slot,
                    .set = if (check.is_not) .all else .none,
                    .keep_null = !check.is_not,
                };
            },
            .int32 => |leaf| one: {
                const slot = realSlot(reads, leaf.col_idx) orelse {
                    all.exact = false;
                    return;
                };
                const widened: filter_ast.Leaf(i64) = .{ .col_idx = leaf.col_idx, .op = leaf.op, .value = leaf.value };
                const set = try compared(a, widened);
                if (set == .all) all.exact = false;
                break :one .{ .slot = slot, .set = set, .keep_null = false };
            },
            .float => |leaf| one: {
                const slot = realSlot(reads, leaf.col_idx) orelse {
                    all.exact = false;
                    return;
                };
                const widened: filter_ast.Leaf(f64) = .{ .col_idx = leaf.col_idx, .op = leaf.op, .value = leaf.value };
                const set = try compared(a, widened);
                if (set == .all) all.exact = false;
                break :one .{ .slot = slot, .set = set, .keep_null = false };
            },
            .uint64 => |leaf| one: {
                const slot = realSlot(reads, leaf.col_idx) orelse {
                    all.exact = false;
                    return;
                };
                const lane = meanings[leaf.col_idx].lane();
                const widened: filter_ast.Leaf(i128) = .{ .col_idx = leaf.col_idx, .op = leaf.op, .value = leaf.value };
                const set = try comparedDecimal(a, widened, lane);
                if (set == .all) all.exact = false;
                break :one .{ .slot = slot, .set = set, .keep_null = false };
            },
            .decimal => |leaf| one: {
                const slot = realSlot(reads, leaf.col_idx) orelse {
                    all.exact = false;
                    return;
                };
                const lane = meanings[leaf.col_idx].lane();
                const set = try comparedDecimal(a, leaf, lane);
                if (set == .all) all.exact = false;
                break :one .{ .slot = slot, .set = set, .keep_null = false };
            },
            inline .int64, .double, .string, .boolean => |leaf| one: {
                const slot = realSlot(reads, leaf.col_idx) orelse {
                    all.exact = false;
                    return;
                };
                const set = try compared(a, leaf);
                if (set == .all) all.exact = false;
                break :one .{ .slot = slot, .set = set, .keep_null = false };
            },
            else => {
                all.exact = false;
                return;
            },
        };
        try all.list.append(a, one);
    }

    fn comparedDecimal(a: std.mem.Allocator, leaf: filter_ast.Leaf(i128), lane: c.Lane) !c.KeySet {
        if (lane == .wide) return compared(a, leaf);
        if (std.math.cast(i64, leaf.value)) |v| {
            return c.KeySet.compared(a, .{ .int = v }, cmpOp(leaf.op));
        }
        const above = leaf.value > 0;
        return switch (leaf.op) {
            .Eq => .none,
            .NotEq => .all,
            .Gt, .GtEq => if (above) .none else .all,
            .Lt, .LtEq => if (above) .all else .none,
        };
    }

    /// The values that pass a comparison with a constant. All of them, if there is no better way to say it.
    fn compared(a: std.mem.Allocator, leaf: anytype) !c.KeySet {
        const val: c.ScalarValue = switch (@TypeOf(leaf.value)) {
            i64 => .{ .int = leaf.value },
            i128 => .{ .wide = leaf.value },
            f64 => .{ .double = leaf.value },
            bool => .{ .boolean = leaf.value },
            c.Text => .{ .bytes = leaf.value },
            else => comptime unreachable,
        };
        return c.KeySet.compared(a, val, cmpOp(leaf.op));
    }

    /// Single leaf demand for a comparison or null check, without scalar cuts.
    fn leafDemand(
        a: std.mem.Allocator,
        filter: filter_ast.Filter,
        reads: []const usize,
        meanings: []const c.Meaning,
        exact: *bool,
    ) !?Demand {
        return switch (filter) {
            .null_check => |check| {
                const slot = realSlot(reads, check.col_idx) orelse return null;
                return .{
                    .slot = slot,
                    .set = if (check.is_not) .all else .none,
                    .keep_null = !check.is_not,
                };
            },
            .int32 => |leaf| {
                const slot = realSlot(reads, leaf.col_idx) orelse return null;
                const widened: filter_ast.Leaf(i64) = .{ .col_idx = leaf.col_idx, .op = leaf.op, .value = leaf.value };
                const set = try compared(a, widened);
                if (set == .all) exact.* = false;
                return .{ .slot = slot, .set = set, .keep_null = false };
            },
            .float => |leaf| {
                const slot = realSlot(reads, leaf.col_idx) orelse return null;
                const widened: filter_ast.Leaf(f64) = .{ .col_idx = leaf.col_idx, .op = leaf.op, .value = leaf.value };
                const set = try compared(a, widened);
                if (set == .all) exact.* = false;
                return .{ .slot = slot, .set = set, .keep_null = false };
            },
            .uint64 => |leaf| {
                const slot = realSlot(reads, leaf.col_idx) orelse return null;
                const lane = meanings[leaf.col_idx].lane();
                const widened: filter_ast.Leaf(i128) = .{ .col_idx = leaf.col_idx, .op = leaf.op, .value = leaf.value };
                const set = try comparedDecimal(a, widened, lane);
                if (set == .all) exact.* = false;
                return .{ .slot = slot, .set = set, .keep_null = false };
            },
            .decimal => |leaf| {
                const slot = realSlot(reads, leaf.col_idx) orelse return null;
                const lane = meanings[leaf.col_idx].lane();
                const set = try comparedDecimal(a, leaf, lane);
                if (set == .all) exact.* = false;
                return .{ .slot = slot, .set = set, .keep_null = false };
            },
            inline .int64, .double, .string, .boolean => |leaf| {
                const slot = realSlot(reads, leaf.col_idx) orelse return null;
                const set = try compared(a, leaf);
                if (set == .all) exact.* = false;
                return .{ .slot = slot, .set = set, .keep_null = false };
            },
            else => null,
        };
    }

    /// Collect a sound disjunction of non-empty AND branches for an `or_filter`.
    /// Returns null (and clears `exact`) if any branch is unconstrained or if depth/leaf bounds are exceeded.
    fn collectDisjunction(
        a: std.mem.Allocator,
        or_f: filter_ast.Composite,
        reads: []const usize,
        meanings: []const c.Meaning,
        depth: usize,
        leaves: *usize,
        exact: *bool,
    ) anyerror!?[]const []const DemandNode {
        if (or_f.children.len == 0 or depth >= max_cut_depth) {
            exact.* = false;
            return null;
        }
        if (or_f.null_member) exact.* = false;
        var branches: std.ArrayList([]const DemandNode) = .empty;
        for (or_f.children) |child| {
            if (child == .or_filter) {
                if (child.or_filter.children.len == 0) {
                    // Empty OR (`false` or `unknown` from e.g. `OR CAST(NULL AS BOOLEAN)` / `OR a = NULL`):
                    // never adds TRUE rows in a positive WHERE.
                    if (child.or_filter.null_member) exact.* = false;
                    continue;
                }
                // Flatten nested ORs into the same disjunction without DNF expansion.
                const sub = try collectDisjunction(a, child.or_filter, reads, meanings, depth + 1, leaves, exact) orelse {
                    exact.* = false;
                    return null;
                };
                try branches.appendSlice(a, sub);
                continue;
            }
            var branch: std.ArrayList(DemandNode) = .empty;
            const ok = try collectBranch(a, child, reads, meanings, depth + 1, leaves, exact, &branch);
            if (!ok or branch.items.len == 0 or leaves.* > max_cut_leaves) {
                exact.* = false;
                return null;
            }
            try branches.append(a, branch.items);
        }
        if (branches.items.len == 0) {
            exact.* = false;
            return null;
        }
        return branches.items;
    }

    fn collectBranch(
        a: std.mem.Allocator,
        node: filter_ast.Filter,
        reads: []const usize,
        meanings: []const c.Meaning,
        depth: usize,
        leaves: *usize,
        exact: *bool,
        out: *std.ArrayList(DemandNode),
    ) anyerror!bool {
        switch (node) {
            .and_filter => |every| {
                if (depth >= max_cut_depth) {
                    exact.* = false;
                    return false;
                }
                if (every.null_member) exact.* = false;
                for (every.children) |child| {
                    if (!try collectBranch(a, child, reads, meanings, depth + 1, leaves, exact, out)) return false;
                }
                return true;
            },
            .or_filter => |any| {
                if (any.null_member) exact.* = false;
                if (try oneOf(a, any, reads, meanings)) |single| {
                    leaves.* += 1;
                    if (leaves.* > max_cut_leaves) return false;
                    try out.append(a, .{ .column = single });
                    return true;
                }
                var sub_exact = exact.*;
                if (try collectDisjunction(a, any, reads, meanings, depth, leaves, &sub_exact)) |sub| {
                    exact.* = sub_exact;
                    try out.append(a, .{ .any = sub });
                } else {
                    // Dropping an unconstrained conjunct from an AND branch widens the branch soundly;
                    // the branch remains valid if another conjunct constrains it.
                    exact.* = false;
                }
                return leaves.* <= max_cut_leaves;
            },
            else => {
                if (try leafDemand(a, node, reads, meanings, exact)) |d| {
                    leaves.* += 1;
                    if (leaves.* > max_cut_leaves) return false;
                    try out.append(a, .{ .column = d });
                } else {
                    exact.* = false;
                }
                return true;
            },
        }
    }

    /// `x IN (...)`, `x = a OR x = b [OR x IS NULL]`, or `x < c OR x IS NULL` on one column.
    /// Null if the alternatives cannot be expressed as a single column's `KeySet` + `keep_null`.
    fn oneOf(
        a: std.mem.Allocator,
        any: filter_ast.Composite,
        reads: []const usize,
        meanings: []const c.Meaning,
    ) !?Demand {
        if (any.children.len == 0) return null;
        // Separate optional `col IS NULL` branches from non-null comparison branches on one column.
        var keep_null = false;
        var null_col_idx: ?usize = null;
        var first_non_null: ?filter_ast.Filter = null;
        var non_null_count: usize = 0;
        for (any.children) |child| {
            if (child == .null_check and !child.null_check.is_not) {
                keep_null = true;
                if (null_col_idx) |prev| {
                    if (prev != child.null_check.col_idx) return null;
                } else {
                    null_col_idx = child.null_check.col_idx;
                }
            } else {
                if (first_non_null == null) first_non_null = child;
                non_null_count += 1;
            }
        }
        if (non_null_count == 0) {
            const slot = realSlot(reads, null_col_idx.?) orelse return null;
            return .{ .slot = slot, .set = .none, .keep_null = true, .from_or = true };
        }
        // Single comparison + `col IS NULL` on the same column (e.g. `col < x OR col IS NULL`).
        if (non_null_count == 1 and keep_null) {
            var leaf_exact = true;
            const d = try leafDemand(a, first_non_null.?, reads, meanings, &leaf_exact) orelse return null;
            const null_slot = realSlot(reads, null_col_idx.?) orelse return null;
            if (d.slot != null_slot or !leaf_exact or d.set == .all) return null;
            return .{ .slot = d.slot, .set = d.set, .keep_null = true, .from_or = true };
        }
        switch (first_non_null.?) {
            .int32 => |first| {
                const slot = realSlot(reads, first.col_idx) orelse return null;
                if (null_col_idx) |nc| if (nc != first.col_idx) return null;
                const keys = try a.alloc(i64, non_null_count);
                var n: usize = 0;
                for (any.children) |child| {
                    if (child == .null_check and !child.null_check.is_not) continue;
                    if (child != .int32) return null;
                    if (child.int32.op != .Eq or child.int32.col_idx != first.col_idx) return null;
                    keys[n] = child.int32.value;
                    n += 1;
                }
                var d = dedupKeys(i64, slot, keys[0..n]);
                d.keep_null = keep_null;
                d.from_or = keep_null;
                return d;
            },
            .float => |first| {
                const slot = realSlot(reads, first.col_idx) orelse return null;
                if (null_col_idx) |nc| if (nc != first.col_idx) return null;
                const keys = try a.alloc(f64, non_null_count);
                var n: usize = 0;
                for (any.children) |child| {
                    if (child == .null_check and !child.null_check.is_not) continue;
                    if (child != .float) return null;
                    if (child.float.op != .Eq or child.float.col_idx != first.col_idx) return null;
                    keys[n] = child.float.value;
                    n += 1;
                }
                var d = dedupKeys(f64, slot, keys[0..n]);
                d.keep_null = keep_null;
                d.from_or = keep_null;
                return d;
            },
            .uint64 => |first| {
                const slot = realSlot(reads, first.col_idx) orelse return null;
                if (null_col_idx) |nc| if (nc != first.col_idx) return null;
                const lane = meanings[first.col_idx].lane();
                if (lane == .wide) {
                    const keys = try a.alloc(i128, non_null_count);
                    var n: usize = 0;
                    for (any.children) |child| {
                        if (child == .null_check and !child.null_check.is_not) continue;
                        if (child != .uint64) return null;
                        if (child.uint64.op != .Eq or child.uint64.col_idx != first.col_idx) return null;
                        keys[n] = child.uint64.value;
                        n += 1;
                    }
                    var d = dedupKeys(i128, slot, keys[0..n]);
                    d.keep_null = keep_null;
                    d.from_or = keep_null;
                    return d;
                }
                const keys = try a.alloc(i64, non_null_count);
                var n: usize = 0;
                for (any.children) |child| {
                    if (child == .null_check and !child.null_check.is_not) continue;
                    if (child != .uint64) return null;
                    if (child.uint64.op != .Eq or child.uint64.col_idx != first.col_idx) return null;
                    if (std.math.cast(i64, child.uint64.value)) |v| {
                        keys[n] = v;
                        n += 1;
                    }
                }
                if (n == 0) return .{ .slot = slot, .set = .none, .keep_null = keep_null, .from_or = keep_null };
                var d = dedupKeys(i64, slot, keys[0..n]);
                d.keep_null = keep_null;
                d.from_or = keep_null;
                return d;
            },
            .decimal => |first| {
                const slot = realSlot(reads, first.col_idx) orelse return null;
                if (null_col_idx) |nc| if (nc != first.col_idx) return null;
                const lane = meanings[first.col_idx].lane();
                if (lane == .wide) {
                    const keys = try a.alloc(i128, non_null_count);
                    var n: usize = 0;
                    for (any.children) |child| {
                        if (child == .null_check and !child.null_check.is_not) continue;
                        if (child != .decimal) return null;
                        if (child.decimal.op != .Eq or child.decimal.col_idx != first.col_idx) return null;
                        keys[n] = child.decimal.value;
                        n += 1;
                    }
                    var d = dedupKeys(i128, slot, keys[0..n]);
                    d.keep_null = keep_null;
                    d.from_or = keep_null;
                    return d;
                }
                const keys = try a.alloc(i64, non_null_count);
                var n: usize = 0;
                for (any.children) |child| {
                    if (child == .null_check and !child.null_check.is_not) continue;
                    if (child != .decimal) return null;
                    if (child.decimal.op != .Eq or child.decimal.col_idx != first.col_idx) return null;
                    if (std.math.cast(i64, child.decimal.value)) |v| {
                        keys[n] = v;
                        n += 1;
                    }
                }
                if (n == 0) return .{ .slot = slot, .set = .none, .keep_null = keep_null, .from_or = keep_null };
                var d = dedupKeys(i64, slot, keys[0..n]);
                d.keep_null = keep_null;
                d.from_or = keep_null;
                return d;
            },
            inline .int64, .double, .string => |first, tag| {
                const slot = realSlot(reads, first.col_idx) orelse return null;
                if (null_col_idx) |nc| if (nc != first.col_idx) return null;
                const T = @TypeOf(first.value);
                const keys = try a.alloc(T, non_null_count);
                var n: usize = 0;
                for (any.children) |child| {
                    if (child == .null_check and !child.null_check.is_not) continue;
                    if (child != tag) return null;
                    const leaf = @field(child, @tagName(tag));
                    if (leaf.op != .Eq or leaf.col_idx != first.col_idx) return null;
                    keys[n] = leaf.value;
                    n += 1;
                }
                var d = dedupKeys(T, slot, keys[0..n]);
                d.keep_null = keep_null;
                d.from_or = keep_null;
                return d;
            },
            else => return null,
        }
    }

    fn dedupKeys(comptime T: type, col_idx: usize, keys: []T) Demand {
        std.mem.sortUnstable(T, keys, {}, less(T));
        var n: usize = 1;
        for (keys[1..]) |key| if (less(T)({}, keys[n - 1], key)) {
            keys[n] = key;
            n += 1;
        };
        const set: c.KeySet = .{ .keys = @unionInit(c.Plain, kindOf(T), keys[0..n]) };
        return .{ .slot = col_idx, .set = set, .keep_null = false };
    }

    fn kindOf(comptime T: type) []const u8 {
        return switch (T) {
            i64 => "int",
            i128 => "wide",
            f64 => "double",
            bool => "boolean",
            c.Text => "bytes",
            else => comptime unreachable,
        };
    }

    /// The order a filter compares in: NaN is above every number.
    fn less(comptime T: type) fn (void, T, T) bool {
        return struct {
            fn less(_: void, x: T, y: T) bool {
                return if (T == c.Text) std.mem.lessThan(u8, x, y) else filter_ast.applyOp(T, x, .Lt, y);
            }
        }.less;
    }

    fn nameOf(p: *Programs, node: *const tree.Node, fields: c.Schema) ![]const u8 {
        return tree.readable(p.arena, p.parse, node, fields, &.{});
    }

    fn add(p: *Programs, program: Program) !c.ProgramId {
        try p.list.append(p.arena, program);
        return .of(p.list.items.len - 1);
    }
};

const BoundView = struct {
    programs: *const Programs,
    scalars: []const ?c.ScalarValue,
};

fn bindScalars(e: c.Evaluator, arena: std.mem.Allocator, scalars: []const ?c.ScalarValue) anyerror!c.Evaluator {
    const p: *const Programs = @ptrCast(@alignCast(e.ctx));
    const view_ptr = try arena.create(BoundView);
    view_ptr.* = .{ .programs = p, .scalars = scalars };
    return .{ .ctx = view_ptr, .evaluate = evaluateBound, .first_failure = failureOfBound };
}

const WorkInputs = struct {
    tile: c.Tile,
    reads: []const usize,
    meanings: []const c.Meaning,
};

fn withScalars(
    a: std.mem.Allocator,
    program: Program,
    scalars: []const ?c.ScalarValue,
    tile: c.Tile,
) !WorkInputs {
    if (program.scalars.len == 0) {
        return .{ .tile = tile, .reads = program.reads, .meanings = program.read_meanings };
    }
    const real_n = program.reads.len;
    const total_n = real_n + program.scalars.len;
    const ext_cols = try a.alloc(c.Column, tile.columns.len + program.scalars.len);
    @memcpy(ext_cols[0..tile.columns.len], tile.columns);
    const ext_reads = try a.alloc(usize, total_n);
    @memcpy(ext_reads[0..real_n], program.reads);
    const ext_meanings = try a.alloc(c.Meaning, total_n);
    @memcpy(ext_meanings[0..real_n], program.read_meanings);
    for (program.scalars, program.scalar_meanings, 0..) |sid, m, i| {
        if (sid.index() >= scalars.len) return error.ScalarNotReady;
        const val = scalars[sid.index()] orelse return error.ScalarNotReady;
        ext_cols[tile.columns.len + i] = try scalarColumn(a, val, m, tile.len);
        ext_reads[real_n + i] = tile.columns.len + i;
        ext_meanings[real_n + i] = m;
    }
    var work_tile = tile;
    work_tile.columns = ext_cols;
    return .{ .tile = work_tile, .reads = ext_reads, .meanings = ext_meanings };
}

fn evaluate(ctx: *const anyopaque, id: c.ProgramId, tile: c.Tile, scratch: c.Lease) anyerror!c.Column {
    return evaluateWith(@ptrCast(@alignCast(ctx)), &.{}, id, tile, scratch);
}

fn evaluateBound(ctx: *const anyopaque, id: c.ProgramId, tile: c.Tile, scratch: c.Lease) anyerror!c.Column {
    const v: *const BoundView = @ptrCast(@alignCast(ctx));
    return evaluateWith(v.programs, v.scalars, id, tile, scratch);
}

fn failureOf(ctx: *const anyopaque, id: c.ProgramId, tile: c.Tile, scratch: c.Lease) anyerror!?c.Failure {
    const p: *const Programs = @ptrCast(@alignCast(ctx));
    return p.firstFailure(id, tile, scratch);
}

fn failureOfBound(ctx: *const anyopaque, id: c.ProgramId, tile: c.Tile, scratch: c.Lease) anyerror!?c.Failure {
    const v: *const BoundView = @ptrCast(@alignCast(ctx));
    return v.programs.firstFailureWith(v.scalars, id, tile, scratch);
}

fn evaluateWith(
    p: *const Programs,
    scalars: []const ?c.ScalarValue,
    id: c.ProgramId,
    tile: c.Tile,
    scratch: c.Lease,
) anyerror!c.Column {
    const column = evaluateImpl(p, scalars, id, tile, scratch) catch |err| {
        if (err == error.OutOfMemory or err == error.Canceled or err == error.ColumnNotRead) return err;
        // Of several failing rows the first counts, or the length of a tile would decide which error is reported.
        if (try p.firstFailureWith(scalars, id, tile, scratch)) |fail| return fail.err;
        return err;
    };
    // Most of the ways to work it out go by what is in the tile, and the steps rely on it.
    std.debug.assert(column.data == .omitted or column.lane() == p.of(id).field.lane());
    if (std.debug.runtime_safety and !p.of(id).field.nullable) std.debug.assert(!hasNull(column, tile));
    return column;
}

/// Whether a row that counts is NULL. A field that says it never is becomes a REQUIRED column of a file, and what keeps
/// its rows has no room for a NULL.
fn hasNull(column: c.Column, tile: c.Tile) bool {
    if (column.data == .omitted or column.valid.len == 0) return false;
    for (0..tile.len) |lane| {
        if (c.isSet(column.valid, lane)) continue;
        if (tile.keep.len == 0 or c.isSet(tile.keep, lane)) return true;
    }
    return false;
}

fn evaluateImpl(
    p: *const Programs,
    scalars: []const ?c.ScalarValue,
    id: c.ProgramId,
    tile: c.Tile,
    scratch: c.Lease,
) anyerror!c.Column {
    const program = p.of(id);
    if (program.does == .column) return tile.columns[program.does.column];
    const a = scratch.allocator;
    if (program.does == .scalar) {
        const sid = program.does.scalar;
        if (sid.index() >= scalars.len) return error.ScalarNotReady;
        const val = scalars[sid.index()] orelse return error.ScalarNotReady;
        return scalarColumn(a, val, program.field.meaning, tile.len);
    }
    if (program.does == .coerce) {
        const co = program.does.coerce;
        const src = try evaluateImpl(p, scalars, co.input, tile, scratch);
        return coerceColumn(a, src, tile.len, tile.keep, co.from, co.to, co.beyond);
    }

    if (program.does == .value) {
        const work = try withScalars(a, program, scalars, tile);
        var bridge_state: LegacyBridge = .{
            .reads = work.reads,
            .read_meanings = work.meanings,
        };
        return eval_arith.evaluateBound(
            a,
            program.does.value,
            program.field.meaning,
            work.reads,
            work.meanings,
            work.tile,
            bridge_state.bridge(),
        );
    }

    if (program.does == .bound_condition) {
        const work = try withScalars(a, program, scalars, tile);
        var bridge_state: LegacyBridge = .{
            .reads = work.reads,
            .read_meanings = work.meanings,
        };
        return eval_arith.evaluateBoundPred(
            a,
            program.does.bound_condition,
            work.reads,
            work.meanings,
            work.tile,
            bridge_state.bridge(),
        );
    }

    const orig_filter = program.does.condition;
    var spec: SpecializeResult = .{ .filter = orig_filter };
    if (program.scalars.len > 0) {
        // Validate every scalar slot up front (including on empty tiles) before specializing away `withScalars`.
        for (program.scalars) |sid| {
            if (sid.index() >= scalars.len or scalars[sid.index()] == null) return error.ScalarNotReady;
        }
        spec = try specializeFilter(
            a,
            orig_filter,
            program.reads.len,
            program.read_meanings,
            program.scalars,
            program.scalar_meanings,
            scalars,
        );
    }

    const eval_work: WorkInputs = if (spec.needs_scalars)
        try withScalars(a, program, scalars, tile)
    else
        .{ .tile = tile, .reads = program.reads, .meanings = program.read_meanings };

    if (try eval_tile.evaluateFilter(a, spec.filter, eval_work.reads, eval_work.meanings, eval_work.tile)) |col| return col;

    var effective_keep = tile.keep;
    var active_filter: filter_ast.Filter = orig_filter;
    var fallback_work: WorkInputs = eval_work;
    switch (try eval_tile.narrowMixedAnd(a, spec.filter, eval_work.reads, eval_work.meanings, eval_work.tile)) {
        .none => {
            if (program.scalars.len > 0 and !spec.needs_scalars) {
                fallback_work = try withScalars(a, program, scalars, tile);
            }
        },
        .all_false => {
            const rows = try a.alloc(bool, tile.len);
            @memset(rows, false);
            return .{ .data = .{ .boolean = rows } };
        },
        .narrowed => |narrow| {
            effective_keep = narrow.mask;
            // Specialization replaces children 1-for-1 without flattening, so trailing slices align to `orig_filter`.
            const orig_children = orig_filter.and_filter.children;
            const orig_rem = orig_children[orig_children.len - narrow.remaining.len ..];
            active_filter = if (orig_rem.len == 1)
                orig_rem[0]
            else
                .{ .and_filter = .{ .children = orig_rem } };
            if (program.scalars.len > 0 and !spec.needs_scalars) {
                fallback_work = try withScalars(a, program, scalars, tile);
            }
        },
    }

    const columns = try a.alloc(filter_eval.Batch.Column, fallback_work.reads.len);
    const lookup = try a.alloc(?usize, fallback_work.reads.len);
    for (fallback_work.reads, fallback_work.meanings, 0..) |slot, meaning, local| {
        if (!filter_ast.reads(active_filter, local)) {
            lookup[local] = null;
            continue;
        }
        columns[local] = try batchColumn(a, fallback_work.tile.columns[slot], meaning, fallback_work.tile.len, effective_keep);
        lookup[local] = local;
    }
    var kept = try Selection.init(a, fallback_work.tile.len);
    if (effective_keep.len > 0) for (kept.mask, effective_keep) |*word, keep| {
        word.* &= keep;
    };
    const batch: filter_eval.Batch = .{ .cols = columns, .num_rows = fallback_work.tile.len, .sel = &kept };
    var passes = try Selection.init(a, fallback_work.tile.len);
    @memcpy(passes.mask, kept.mask);
    try filter_eval.evaluate(active_filter, &batch, &passes, lookup, a);
    return eval_tile.maskToBoolColumn(a, passes.mask, fallback_work.tile.len);
}

const always_false_filter: filter_ast.Filter = .{ .or_filter = .{ .children = &.{}, .null_member = true } };
const always_true_filter: filter_ast.Filter = .{ .and_filter = .{ .children = &.{}, .null_member = false } };

const SpecializeResult = struct {
    filter: filter_ast.Filter,
    changed: bool = false,
    needs_scalars: bool = false,
};

fn flipOp(op: filter_ast.Operator) filter_ast.Operator {
    return switch (op) {
        .Eq => .Eq,
        .NotEq => .NotEq,
        .Lt => .Gt,
        .LtEq => .GtEq,
        .Gt => .Lt,
        .GtEq => .LtEq,
    };
}

fn filterReadsScalar(f: filter_ast.Filter, real_n: usize) bool {
    return switch (f) {
        .and_filter, .or_filter => |comp| blk: {
            if (comp.in_set) |set| if (set.col_idx >= real_n) break :blk true;
            for (comp.children) |child| {
                if (filterReadsScalar(child, real_n)) break :blk true;
            }
            break :blk false;
        },
        .expr => |ec| exprReadsScalar(ec.left.*, real_n) or exprReadsScalar(ec.right.*, real_n),
        .expr_like => |m| exprReadsScalar(m.expr.*, real_n),
        .expr_in => |e| exprReadsScalar(e.expr.*, real_n),
        .expr_null_check => |m| exprReadsScalar(m.expr.*, real_n),
        .lookup => false,
        inline else => |leaf| leaf.col_idx >= real_n,
    };
}

fn exprReadsScalar(e: ast.Expr, real_n: usize) bool {
    return switch (e) {
        .literal => false,
        .col_ref => |cr| cr.col_idx >= real_n,
        .binop => |b| exprReadsScalar(b.left.*, real_n) or exprReadsScalar(b.right.*, real_n),
        .call => |call| for (call.args) |arg| {
            if (exprReadsScalar(arg.*, real_n)) break true;
        } else false,
        .case_ => |cs| blk: {
            for (cs.whens) |w| {
                if (filterReadsScalar(w.cond, real_n)) break :blk true;
                if (w.then) |then_e| if (exprReadsScalar(then_e.*, real_n)) break :blk true;
            }
            if (cs.else_) |else_e| if (exprReadsScalar(else_e.*, real_n)) break :blk true;
            break :blk false;
        },
    };
}

fn specializeFilter(
    a: std.mem.Allocator,
    filter: filter_ast.Filter,
    real_n: usize,
    real_meanings: []const c.Meaning,
    scalar_ids: []const c.ScalarId,
    scalar_meanings: []const c.Meaning,
    scalars: []const ?c.ScalarValue,
) !SpecializeResult {
    switch (filter) {
        .and_filter, .or_filter => |comp| {
            if (comp.in_set) |set| return .{ .filter = filter, .needs_scalars = set.col_idx >= real_n };
            var any_changed = false;
            var any_needs = false;
            const out = try a.alloc(filter_ast.Filter, comp.children.len);
            for (comp.children, out) |child, *dst| {
                const sub = try specializeFilter(a, child, real_n, real_meanings, scalar_ids, scalar_meanings, scalars);
                dst.* = sub.filter;
                if (sub.changed) any_changed = true;
                if (sub.needs_scalars) any_needs = true;
            }
            if (!any_changed) return .{ .filter = filter, .changed = false, .needs_scalars = any_needs };
            var rebuilt = comp;
            rebuilt.children = out;
            const wrapped: filter_ast.Filter = if (filter == .and_filter)
                .{ .and_filter = rebuilt }
            else
                .{ .or_filter = rebuilt };
            return .{ .filter = wrapped, .changed = true, .needs_scalars = any_needs };
        },
        .expr => |ec| {
            if (ec.left.* == .col_ref and ec.right.* == .col_ref) {
                const li = ec.left.col_ref.col_idx;
                const ri = ec.right.col_ref.col_idx;
                const pair: ?struct { real: usize, sc: usize, op: filter_ast.Operator } =
                    if (li < real_n and ri >= real_n)
                        .{ .real = li, .sc = ri - real_n, .op = ec.op }
                    else if (ri < real_n and li >= real_n)
                        .{ .real = ri, .sc = li - real_n, .op = flipOp(ec.op) }
                    else
                        null;
                if (pair) |pr| {
                    const sid = scalar_ids[pr.sc];
                    if (sid.index() >= scalars.len) return error.ScalarNotReady;
                    const val = scalars[sid.index()] orelse return error.ScalarNotReady;
                    if (scalarCompareLeaf(pr.real, pr.op, real_meanings[pr.real], val, scalar_meanings[pr.sc])) |leaf| {
                        return .{ .filter = leaf, .changed = true, .needs_scalars = false };
                    }
                    return .{ .filter = filter, .changed = false, .needs_scalars = true };
                }
            }
            return .{
                .filter = filter,
                .needs_scalars = exprReadsScalar(ec.left.*, real_n) or exprReadsScalar(ec.right.*, real_n),
            };
        },
        .null_check => |nc| {
            if (nc.col_idx >= real_n) {
                const sid = scalar_ids[nc.col_idx - real_n];
                if (sid.index() >= scalars.len) return error.ScalarNotReady;
                const val = scalars[sid.index()] orelse return error.ScalarNotReady;
                const is_null = val == .null_;
                return .{
                    .filter = if (is_null == !nc.is_not) always_true_filter else always_false_filter,
                    .changed = true,
                    .needs_scalars = false,
                };
            }
            return .{ .filter = filter };
        },
        .expr_null_check => |m| {
            if (m.expr.* == .col_ref and m.expr.col_ref.col_idx >= real_n) {
                const sid = scalar_ids[m.expr.col_ref.col_idx - real_n];
                if (sid.index() >= scalars.len) return error.ScalarNotReady;
                const val = scalars[sid.index()] orelse return error.ScalarNotReady;
                const is_null = val == .null_;
                return .{
                    .filter = if (is_null == !m.is_not) always_true_filter else always_false_filter,
                    .changed = true,
                    .needs_scalars = false,
                };
            }
            return .{ .filter = filter, .needs_scalars = exprReadsScalar(m.expr.*, real_n) };
        },
        .expr_like => |m| return .{ .filter = filter, .needs_scalars = exprReadsScalar(m.expr.*, real_n) },
        .expr_in => |e| return .{ .filter = filter, .needs_scalars = exprReadsScalar(e.expr.*, real_n) },
        .lookup => return .{ .filter = filter },
        inline .int32, .int64, .uint64, .float, .double, .decimal, .string, .boolean, .like => |leaf| return .{
            .filter = filter,
            .needs_scalars = leaf.col_idx >= real_n,
        },
    }
}

fn scalarCompareLeaf(
    col_idx: usize,
    op: filter_ast.Operator,
    real_m: c.Meaning,
    val: c.ScalarValue,
    scalar_m: c.Meaning,
) ?filter_ast.Filter {
    if (val == .null_ or real_m == .null_only or scalar_m == .null_only) return always_false_filter;
    return switch (real_m) {
        .boolean => if (scalar_m == .boolean and val == .boolean)
            .{ .boolean = .{ .col_idx = col_idx, .op = op, .value = val.boolean } }
        else
            null,
        .int => |ri| blk: {
            if (scalar_m != .int) break :blk null;
            const sv: i128 = switch (val) {
                .int => |x| x,
                .wide => |x| x,
                else => break :blk null,
            };
            if (!ri.signed) {
                if (std.math.cast(u64, sv)) |u| {
                    break :blk .{ .uint64 = .{ .col_idx = col_idx, .op = op, .value = u } };
                }
                break :blk .{ .decimal = .{ .col_idx = col_idx, .op = op, .value = sv } };
            }
            if (std.math.cast(i64, sv)) |x| {
                break :blk .{ .int64 = .{ .col_idx = col_idx, .op = op, .value = x } };
            }
            break :blk .{ .decimal = .{ .col_idx = col_idx, .op = op, .value = sv } };
        },
        .decimal => |rd| blk: {
            if (scalar_m != .decimal or scalar_m.decimal.scale != rd.scale) break :blk null;
            const sv: i128 = switch (val) {
                .int => |x| x,
                .wide => |x| x,
                else => break :blk null,
            };
            break :blk .{ .decimal = .{ .col_idx = col_idx, .op = op, .value = sv } };
        },
        .float => if (scalar_m == .float and val == .double)
            .{ .double = .{ .col_idx = col_idx, .op = op, .value = val.double } }
        else
            null,
        .date => if (scalar_m == .date and val == .int)
            .{ .int64 = .{ .col_idx = col_idx, .op = op, .value = val.int } }
        else
            null,
        .time => |rt| if (scalar_m == .time and scalar_m.time.unit == rt.unit and val == .int)
            .{ .int64 = .{ .col_idx = col_idx, .op = op, .value = val.int } }
        else
            null,
        .timestamp => |rts| if (scalar_m == .timestamp and scalar_m.timestamp.unit == rts.unit and val == .int)
            .{ .int64 = .{ .col_idx = col_idx, .op = op, .value = val.int } }
        else
            null,
        .int96 => blk: {
            if (scalar_m != .int96) break :blk null;
            const sv: i128 = switch (val) {
                .int => |x| x,
                .wide => |x| x,
                else => break :blk null,
            };
            break :blk .{ .decimal = .{ .col_idx = col_idx, .op = op, .value = sv } };
        },
        .text, .json, .binary, .uuid => if ((std.meta.activeTag(scalar_m) == std.meta.activeTag(real_m) or
            ((real_m == .text or real_m == .json) and (scalar_m == .text or scalar_m == .json))) and val == .bytes)
            .{ .string = .{ .col_idx = col_idx, .op = op, .value = val.bytes } }
        else
            null,
        .interval, .null_only => null,
    };
}

fn scalarColumn(a: std.mem.Allocator, val: c.ScalarValue, meaning: c.Meaning, len: usize) !c.Column {
    switch (val) {
        .null_ => {
            const valid = if (len == 0) &.{} else blk: {
                const bits = try a.alloc(u64, (len + 63) / 64);
                @memset(bits, 0);
                break :blk bits;
            };
            return .{ .valid = valid, .data = switch (meaning.lane()) {
                .boolean => blk: {
                    const s = try a.alloc(bool, len);
                    @memset(s, false);
                    break :blk .{ .boolean = s };
                },
                .int => blk: {
                    const s = try a.alloc(i64, len);
                    @memset(s, 0);
                    break :blk .{ .int = s };
                },
                .wide => blk: {
                    const s = try a.alloc(i128, len);
                    @memset(s, 0);
                    break :blk .{ .wide = s };
                },
                .double => blk: {
                    const s = try a.alloc(f64, len);
                    @memset(s, 0);
                    break :blk .{ .double = s };
                },
                .bytes => blk: {
                    const s = try a.alloc(c.Text, len);
                    @memset(s, "");
                    break :blk .{ .bytes = s };
                },
            } };
        },
        inline .boolean, .int, .wide, .double, .bytes => |v, tag| {
            const s = try a.alloc(@TypeOf(v), len);
            @memset(s, v);
            return .{ .data = @unionInit(@FieldType(c.Column, "data"), @tagName(tag), s) };
        },
    }
}

/// Single adapter behind which opaque `.legacy` subtrees and unmigrated `CASE` conditions call `core/expr` / `core/filter`.
const LegacyBridge = struct {
    reads: []const usize,
    read_meanings: []const c.Meaning,

    fn bridge(self: *const LegacyBridge) eval_arith.Bridge {
        return .{
            .ctx = self,
            .eval_legacy = evalLegacyExpr,
            .eval_filter = evalLegacyFilter,
        };
    }

    fn evalLegacyExpr(
        ctx: *const anyopaque,
        a: std.mem.Allocator,
        expr: ast.Expr,
        meaning: c.Meaning,
        tile: c.Tile,
        keep: []const u64,
    ) anyerror!c.Column {
        const self: *const LegacyBridge = @ptrCast(@alignCast(ctx));
        const columns = try a.alloc(filter_eval.Batch.Column, self.reads.len);
        const lookup = try a.alloc(?usize, self.reads.len);
        for (self.reads, self.read_meanings, 0..) |slot, rm, local| {
            columns[local] = try batchColumn(a, tile.columns[slot], rm, tile.len, keep);
            lookup[local] = local;
        }
        var kept = try Selection.init(a, tile.len);
        if (keep.len > 0) for (kept.mask, keep[0..kept.mask.len]) |*word, kw| {
            word.* &= kw;
        };
        const batch: filter_eval.Batch = .{ .cols = columns, .num_rows = tile.len, .sel = &kept };
        return tileColumn(a, try eval.evalGroupKeyExpr(a, &batch, lookup, expr), meaning, tile.len);
    }

    fn evalLegacyFilter(
        ctx: *const anyopaque,
        a: std.mem.Allocator,
        filter: filter_ast.Filter,
        tile: c.Tile,
        mask: []u64,
    ) anyerror!void {
        const self: *const LegacyBridge = @ptrCast(@alignCast(ctx));
        const columns = try a.alloc(filter_eval.Batch.Column, self.reads.len);
        const lookup = try a.alloc(?usize, self.reads.len);
        for (self.reads, self.read_meanings, 0..) |slot, rm, local| {
            if (!filter_ast.reads(filter, local)) {
                lookup[local] = null;
                continue;
            }
            columns[local] = try batchColumn(a, tile.columns[slot], rm, tile.len, mask);
            lookup[local] = local;
        }
        var kept = try Selection.init(a, tile.len);
        for (kept.mask, mask[0..kept.mask.len]) |*word, kw| word.* &= kw;
        const batch: filter_eval.Batch = .{ .cols = columns, .num_rows = tile.len, .sel = &kept };
        var passes = try Selection.init(a, tile.len);
        @memcpy(passes.mask, kept.mask);
        try filter_eval.evaluate(filter, &batch, &passes, lookup, a);
        @memcpy(mask[0..passes.mask.len], passes.mask);
    }
};

fn coerceColumn(
    a: std.mem.Allocator,
    col: c.Column,
    n: usize,
    keep: []const u64,
    from: c.Meaning,
    to: c.Meaning,
    beyond: Programs.Beyond,
) !c.Column {
    if (col.data == .omitted) return error.ColumnNotRead;
    if (from == .null_only) return eval_arith.materializeVal(a, .null_const, to.lane(), n);
    if (col.data == .dictionary) {
        const d = col.data.dictionary;
        const plain_vals = try coercePlain(a, d.values, &.{}, &.{}, from, to, beyond);
        // The same values and types give the same dictionary, so it keeps its id.
        return .{ .valid = col.valid, .data = .{ .dictionary = .{ .values = plain_vals, .codes = d.codes, .id = d.id } } };
    }
    const src_plain: c.Plain = switch (col.data) {
        .boolean => |v| .{ .boolean = v },
        .int => |v| .{ .int = v },
        .wide => |v| .{ .wide = v },
        .double => |v| .{ .double = v },
        .bytes => |v| .{ .bytes = v },
        .dictionary, .omitted => unreachable,
    };
    const out = try coercePlain(a, src_plain, col.valid, keep, from, to, beyond);
    return .{ .valid = col.valid, .data = switch (out) {
        .boolean => |v| .{ .boolean = v },
        .int => |v| .{ .int = v },
        .wide => |v| .{ .wide = v },
        .double => |v| .{ .double = v },
        .bytes => |v| .{ .bytes = v },
    } };
}

fn coercePlain(
    a: std.mem.Allocator,
    src: c.Plain,
    valid: []const u64,
    keep: []const u64,
    from: c.Meaning,
    to: c.Meaning,
    beyond: Programs.Beyond,
) !c.Plain {
    switch (to) {
        .decimal => |td| {
            const from_scale: i8 = switch (from) {
                .decimal => |fd| fd.scale,
                .int => 0,
                else => return error.UnsupportedType,
            };
            const by = td.scale - from_scale;
            const factor = ast.pow10(@intCast(@max(by, 0)));
            const divisor = ast.pow10(@intCast(@max(-by, 0)));
            const bound = ast.pow10(td.precision);
            switch (to.lane()) {
                inline .int, .wide => |lane| {
                    const T = if (lane == .int) i64 else i128;
                    const out = try a.alloc(T, plainLen(src));
                    for (out, 0..) |*dst, i| {
                        dst.* = 0;
                        if (!c.isSet(keep, i) or !c.isSet(valid, i)) continue;
                        const raw = readIntOrWide(src, i) orelse return error.UnsupportedType;
                        const scaled = rescaled(raw, factor, divisor) catch std.math.maxInt(i128);
                        if (scaled > -bound and scaled < bound) {
                            dst.* = @intCast(scaled);
                            continue;
                        }
                        if (beyond == .fails) return error.DecimalOverflow;
                        // More than any DECIMAL of this lane.
                        dst.* = std.math.maxInt(T);
                    }
                    return @unionInit(c.Plain, @tagName(lane), out);
                },
                else => unreachable,
            }
        },
        .float => |width| {
            const out = try a.alloc(f64, plainLen(src));
            if (from == .null_only) {
                @memset(out, 0);
                return .{ .double = out };
            }
            for (out, 0..) |*dst, i| {
                dst.* = 0;
                if (!c.isSet(keep, i) or !c.isSet(valid, i)) continue;
                dst.* = switch (src) {
                    .double => |v| v[i],
                    inline .int, .wide => |v| switch (from) {
                        .decimal => |d| ast.decimalToDouble(v[i], @intCast(d.scale)),
                        // Rounded once: by way of a DOUBLE an integer could end up beside the nearest FLOAT.
                        else => if (width == .f64) @floatFromInt(v[i]) else @as(f32, @floatFromInt(v[i])),
                    },
                    else => return error.UnsupportedType,
                };
            }
            return .{ .double = out };
        },
        .int => {
            if (from == .null_only and to.lane() == .int) {
                const out = try a.alloc(i64, plainLen(src));
                @memset(out, 0);
                return .{ .int = out };
            }
            if (to.lane() == .int and src == .int) return src;
            if (to.lane() == .int and src == .boolean) {
                const out = try a.alloc(i64, src.boolean.len);
                for (out, src.boolean, 0..) |*dst, v, i| dst.* = if (c.isSet(keep, i) and c.isSet(valid, i) and v) 1 else 0;
                return .{ .int = out };
            }
            if (to.lane() == .wide and src == .int) {
                const out = try a.alloc(i128, src.int.len);
                for (out, src.int, 0..) |*dst, v, i| dst.* = if (c.isSet(keep, i) and c.isSet(valid, i)) v else 0;
                return .{ .wide = out };
            }
            if (to.eql(.uint64) and src == .wide and from == .decimal and from.decimal.scale == 0) {
                for (src.wide, 0..) |v, i| if (c.isSet(keep, i) and c.isSet(valid, i)) {
                    if (v < 0 or v > std.math.maxInt(u64)) return error.Unsigned64OutOfRange;
                };
                return src;
            }
            return error.UnsupportedType;
        },
        // Days since 1970.
        .date => {
            if (from != .int or src != .int) return error.UnsupportedType;
            for (src.int, 0..) |v, i|
                if (c.isSet(keep, i) and c.isSet(valid, i) and @abs(v) > types.max_date_days) return error.DateOutOfRange;
            return src;
        },
        else => return error.UnsupportedType,
    }
}

/// One of the two is 1. With fewer decimals than before it is rounded, half away from zero.
inline fn rescaled(raw: i128, factor: i128, divisor: i128) error{DecimalOverflow}!i128 {
    if (divisor == 1) return std.math.mul(i128, raw, factor) catch error.DecimalOverflow;
    const more = @abs(@rem(raw, divisor)) * 2 >= divisor;
    return @divTrunc(raw, divisor) + if (more) std.math.sign(raw) else 0;
}

fn plainLen(p: c.Plain) usize {
    return switch (p) {
        inline else => |s| s.len,
    };
}

fn readIntOrWide(p: c.Plain, i: usize) ?i128 {
    return switch (p) {
        .int => |v| v[i],
        .wide => |v| v[i],
        else => null,
    };
}

/// A batch says which rows are present with one level per row, and has no dictionaries of its own here. A lane that
/// `keep` leaves out can hold anything, a code beyond the dictionary too, so its value is no more read than a NULL's.
fn batchColumn(
    a: std.mem.Allocator,
    column: c.Column,
    meaning: c.Meaning,
    n: usize,
    keep: []const u64,
) !filter_eval.Batch.Column {
    const words = (n + 63) / 64;
    const valid = if (column.valid.len > words) column.valid[0..words] else column.valid;
    const keep_slice = if (keep.len > words) keep[0..words] else keep;
    const readable = if (keep_slice.len == 0) valid else if (valid.len == 0) keep_slice else blk: {
        const both = try a.alloc(u64, words);
        for (both, keep_slice, valid) |*word, kept, v| word.* = kept & v;
        break :blk both;
    };
    const levels: ?[]u32 = if (valid.len == 0) null else try a.alloc(u32, n);
    if (levels) |all| for (all, 0..) |*level, i| {
        level.* = @intFromBool(c.isSet(valid, i));
    };
    return switch (column.data) {
        .dictionary => |dictionary| switch (dictionary.values) {
            inline else => |values, tag| try view(a, @field(c.Lane, @tagName(tag)), meaning, try spread(a, values, dictionary.codes[0..n], readable), readable, levels),
        },
        // The reader left it out because no one but a filter it has settled reads it.
        .omitted => error.ColumnNotRead,
        inline else => |values, tag| try view(a, @field(c.Lane, @tagName(tag)), meaning, values[0..n], readable, levels),
    };
}

fn view(
    a: std.mem.Allocator,
    comptime lane: c.Lane,
    meaning: c.Meaning,
    values: anytype,
    readable: []const u64,
    levels: ?[]const u32,
) !filter_eval.Batch.Column {
    const max_def: u32 = if (levels == null) 0 else 1;
    const has_nulls = levels != null;
    if (meaning == .null_only) {
        const out = try a.alloc(i32, values.len);
        @memset(out, 0);
        const null_defs = try a.alloc(u32, values.len);
        @memset(null_defs, 0);
        return .{ .i32 = .{ .values = out, .def_levels = null_defs, .max_def = 1, .has_nulls = values.len > 0 } };
    }
    if (meaning == .decimal) {
        if (lane == .wide) {
            return .{ .i128 = .{ .values = values, .def_levels = levels, .max_def = max_def, .has_nulls = has_nulls } };
        }
        if (lane == .int) {
            const out = try a.alloc(i128, values.len);
            for (out, values, 0..) |*dst, v, i| dst.* = if (c.isSet(readable, i)) v else 0;
            return .{ .i128 = .{ .values = out, .def_levels = levels, .max_def = max_def, .has_nulls = has_nulls } };
        }
        return error.UnsupportedType;
    }
    if ((meaning == .date or (meaning == .time and meaning.time.unit == .millis)) and lane == .int) {
        const out = try a.alloc(i32, values.len);
        for (out, values, 0..) |*dst, v, i| {
            dst.* = if (c.isSet(readable, i)) std.math.cast(i32, v) orelse return error.Overflow else 0;
        }
        return .{ .i32 = .{ .values = out, .def_levels = levels, .max_def = max_def, .has_nulls = has_nulls } };
    }
    if (meaning == .int and meaning.int.bits <= 32 and lane == .int) {
        const out = try a.alloc(i32, values.len);
        for (out, values, 0..) |*dst, v, i| {
            if (!c.isSet(readable, i)) {
                dst.* = 0;
            } else if (meaning.int.signed) {
                dst.* = std.math.cast(i32, v) orelse return error.Overflow;
            } else {
                const u = std.math.cast(u32, v) orelse return error.Overflow;
                dst.* = @bitCast(u);
            }
        }
        return .{ .i32 = .{ .values = out, .def_levels = levels, .max_def = max_def, .has_nulls = has_nulls } };
    }
    if (meaning == .int and !meaning.int.signed and meaning.int.bits == 64 and lane == .wide) {
        const out = try a.alloc(i64, values.len);
        for (out, values, 0..) |*dst, v, i| {
            if (!c.isSet(readable, i)) {
                dst.* = 0;
            } else {
                const u = std.math.cast(u64, v) orelse return error.Overflow;
                dst.* = @bitCast(u);
            }
        }
        return .{ .i64 = .{ .values = out, .def_levels = levels, .max_def = max_def, .has_nulls = has_nulls } };
    }
    if (meaning == .float and meaning.float == .f32 and lane == .double) {
        const out = try a.alloc(f32, values.len);
        for (out, values, 0..) |*dst, v, i| dst.* = if (c.isSet(readable, i)) @floatCast(v) else 0;
        return .{ .f32 = .{ .values = out, .def_levels = levels, .max_def = max_def, .has_nulls = has_nulls } };
    }
    const flat: filter_eval.ColumnT(@typeInfo(@TypeOf(values)).pointer.child) = .{
        .values = values,
        .def_levels = levels,
        .max_def = max_def,
        .has_nulls = has_nulls,
    };
    return switch (lane) {
        .boolean => .{ .boolean = flat },
        .int => .{ .i64 = flat },
        .wide => .{ .i128 = flat },
        .double => .{ .f64 = flat },
        .bytes => .{ .string = flat },
    };
}

fn spread(a: std.mem.Allocator, values: anytype, codes: []const u32, readable: []const u64) !@TypeOf(values) {
    const T = @typeInfo(@TypeOf(values)).pointer.child;
    const rows = try a.alloc(T, codes.len);
    for (rows, codes, 0..) |*row, code, i| row.* = if (c.isSet(readable, i)) values[code] else switch (T) {
        c.Text => "",
        bool => false,
        else => 0,
    };
    return rows;
}

fn tileColumn(a: std.mem.Allocator, column: filter_eval.Batch.Column, meaning: c.Meaning, n: usize) !c.Column {
    return switch (column) {
        inline .i32, .i64, .i128, .f32, .f64, .string, .boolean => |flat, tag| result: {
            var valid: []u64 = &.{};
            if (flat.def_levels) |levels| {
                valid = try a.alloc(u64, (n + 63) / 64);
                @memset(valid, 0);
                for (levels, 0..) |level, i| if (level >= flat.max_def) {
                    valid[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                };
            }
            const values = if (flat.codes) |codes| try spread(a, flat.dict, codes, valid) else flat.values;
            // Boolean expressions from `core/expr` (e.g. `x > 0`, `TRUE`) evaluate as i64 0/1 with def_levels.
            if (meaning == .boolean and tag == .i64) {
                const out = try a.alloc(bool, n);
                for (out, values, 0..) |*dst, v, i| dst.* = if (c.isSet(valid, i)) v != 0 else false;
                break :result .{ .valid = valid, .data = .{ .boolean = out } };
            }
            // Unsigned 64-bit values live in `.wide` (`i128`); `core/expr` stores raw u64 bits in `.i64`.
            if (meaning == .int and !meaning.int.signed and meaning.int.bits == 64 and tag == .i64) {
                const out = try a.alloc(i128, n);
                for (out, values, 0..) |*dst, v, i| dst.* = if (c.isSet(valid, i)) @as(u64, @bitCast(v)) else 0;
                break :result .{ .valid = valid, .data = .{ .wide = out } };
            }
            // Narrow DECIMAL (precision <= 18) lives in the `.int` lane; `core/expr` computes it in `.i128`.
            if (meaning.lane() == .int and tag == .i128) {
                const out = try a.alloc(i64, n);
                for (out, values, 0..) |*dst, v, i| dst.* = if (c.isSet(valid, i))
                    std.math.cast(i64, v) orelse return error.DecimalOverflow
                else
                    0;
                break :result .{ .valid = valid, .data = .{ .int = out } };
            }
            break :result .{ .valid = valid, .data = switch (tag) {
                .i32 => blk: {
                    const out = try a.alloc(i64, n);
                    const unsigned = meaning == .int and !meaning.int.signed;
                    for (out, values, 0..) |*dst, v, i| {
                        if (!c.isSet(valid, i)) {
                            dst.* = 0;
                        } else if (unsigned) {
                            dst.* = @as(u32, @bitCast(v));
                        } else {
                            dst.* = v;
                        }
                    }
                    break :blk .{ .int = out };
                },
                .i64 => .{ .int = values },
                .i128 => .{ .wide = values },
                .f32 => blk: {
                    const out = try a.alloc(f64, n);
                    for (out, values, 0..) |*dst, v, i| dst.* = if (c.isSet(valid, i)) v else 0;
                    break :blk .{ .double = out };
                },
                .f64 => .{ .double = values },
                .string => .{ .bytes = values },
                .boolean => .{ .boolean = values },
            } };
        },
    };
}
