//! The expressions of one query. The binder and the chooser look inside them; a step only evaluates them, by id.
//!
//! What an operator means, and what type it gives, is decided by the expression code zpq already has. This file turns
//! a tile into the batch that code reads, and its result back into a column.

const std = @import("std");
const c = @import("../contract.zig");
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
const Diag = @import("../../core/diag.zig").Diag;
const tree = @import("tree.zig");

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
    std.debug.assert(@typeInfo(c.Call).@"struct".field_names.len == 4);
    std.debug.assert(@typeInfo(c.Join).@"struct".field_names.len == 4);
    std.debug.assert(@typeInfo(c.WindowPlan).@"struct".field_names.len == 3);
    std.debug.assert(@typeInfo(c.SortPlan).@"struct".field_names.len == 3);
    std.debug.assert(@typeInfo(c.SortKey).@"struct".field_names.len == 3);
    std.debug.assert(@typeInfo(c.ReadPlan).@"struct".field_names.len == 7);
    std.debug.assert(@typeInfo(c.GroupPlan).@"struct".field_names.len == 4);
    std.debug.assert(@typeInfo(c.Total).@"struct".field_names.len == 4);
    std.debug.assert(@typeInfo(c.BuildPlan).@"struct".field_names.len == 2);
    std.debug.assert(@typeInfo(c.ProbePlan).@"struct".field_names.len == 4);
    std.debug.assert(@typeInfo(c.LimitPlan).@"struct".field_names.len == 2);
}

pub const Program = struct {
    does: union(enum) {
        /// The input column itself, passed on as it is: a dictionary stays a dictionary.
        column: usize,
        /// Explicit type/scale/lane coercion inserted by the binder (barrier to `choose.origin`).
        coerce: struct { input: c.ProgramId, from: c.Meaning, to: c.Meaning },
        value: bound_expr.BoundExpr,
        /// True where the row passes. False and unknown are the same to a filter.
        condition: filter_ast.Filter,
    },
    /// Its result. The name is the expression as a person would write it.
    field: c.Field,
    /// The input columns it reads, in ascending order.
    reads: []const usize,
    /// Meaning of each slot in `reads` (parallel to `reads`), used to bridge tiles to `core/expr` and `core/filter`.
    read_meanings: []const c.Meaning = &.{},
    /// What it wants of each slot in `reads` (parallel to `reads`). A `column` wants what its result is wanted for.
    wants: []const Wants = &.{},
};

const Wants = c.ReadSlot.Wants;

pub const Programs = struct {
    pub const Admit = @import("admit.zig").Admit;
    pub const Rules = expressions.Rules;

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
        return .{ .ctx = p, .evaluate = evaluate };
    }

    pub const Failure = eval_tile.Failure;

    /// The first kept physical lane in `0..tile.len` where `id` raises a deterministic row error, or null if none.
    /// `OutOfMemory` and `Canceled` propagate immediately; never writes `Diag`.
    pub fn firstFailure(p: *const Programs, id: c.ProgramId, tile: c.Tile, scratch: c.Lease) anyerror!?Failure {
        const program = p.of(id);
        if (program.does == .column or tile.len == 0) return null;
        if (program.does == .value) {
            var bridge_state: LegacyBridge = .{
                .reads = program.reads,
                .read_meanings = program.read_meanings,
            };
            return eval_arith.firstBoundFailure(
                program.does.value,
                program.reads,
                program.read_meanings,
                tile,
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
                _ = evaluate(p, id, single, .{ .allocator = row_arena.allocator(), .bytes = scratch.bytes }) catch |err| {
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
            .source, .union_all => return if (mode == .map) does else {},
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
                return if (mode == .map) .{ .join = .{
                    .kind = j.kind,
                    .left_keys = left_keys,
                    .right_keys = right_keys,
                    .residual = residual,
                } } else {};
            },
            .window => |w| {
                const partition = try forEachIds(mode, arena, w.partition, .first, cb);
                const order = try forEachSortKeys(mode, arena, w.order, cb);
                const calls = try forEachWindowCalls(mode, arena, w.calls, cb);
                return if (mode == .map) .{ .window = .{
                    .partition = partition,
                    .order = order,
                    .calls = calls,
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
                    try forEachOptId(.visit, total.filter, .{ .input = .first }, cb);
                }
            },
            .build => |b| _ = try forEachIds(.visit, {}, b.keys, .first, cb),
            .probe => |pr| {
                _ = try forEachIds(.visit, {}, pr.keys, .first, cb);
                _ = try forEachOptId(.visit, pr.residual, .{ .input = .both }, cb);
            },
            .sort => |s| _ = try forEachSortKeys(.visit, {}, s.keys, cb),
            .window => |w| {
                _ = try forEachIds(.visit, {}, w.partition, .first, cb);
                _ = try forEachSortKeys(.visit, {}, w.order, cb);
                _ = try forEachWindowCalls(.visit, {}, w.calls, cb);
            },
            .limit => {},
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
                _ = try forEachOptId(.visit, call.filter, .{ .input = .first }, cb);
            }
            return;
        }
        const out = try arena.alloc(c.Call, calls.len);
        for (calls, out) |call, *dst| dst.* = .{
            .kind = call.kind,
            .arg = try forEachOptId(.map, call.arg, argUse(call), cb),
            .filter = try forEachOptId(.map, call.filter, .{ .input = .first }, cb),
            .distinct = call.distinct,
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
        if (mode == .visit) {
            for (calls) |call| switch (call) {
                .rank => {},
                .partition_sum => |arg| try cb.call(arg, .{ .input = .first }),
            };
            return;
        }
        const out = try arena.alloc(c.WindowCall, calls.len);
        for (calls, out) |call, *dst| dst.* = switch (call) {
            .rank => .rank,
            .partition_sum => |arg| .{ .partition_sum = try cb.call(arg, .{ .input = .first }) },
        };
        return out;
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
                .coerce => |co| .{ .coerce = .{
                    .input = try p.remap(cache, co.input, map),
                    .from = co.from,
                    .to = co.to,
                } },
                // Bound expressions and filters index `reads` locally (0..reads.len-1), so slot remapping leaves them intact.
                .value, .condition => prog.does,
            },
            .field = field,
            .reads = reads,
            .read_meanings = read_meanings,
            .wants = prog.wants,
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

    pub fn coerce(p: *Programs, input: c.ProgramId, to: c.Meaning) !c.ProgramId {
        const src = p.of(input);
        if (!needsCoerce(src.field.meaning, to)) return input;
        return p.add(.{
            .does = .{ .coerce = .{ .input = input, .from = src.field.meaning, .to = to } },
            .field = .{ .name = src.field.name, .meaning = to, .nullable = src.field.nullable },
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
        if (node.kind == lp.LP_EXPR_COLUMN_REF) return p.column(fields, reads[0]);
        try checkFlagStringColumnClash(p.arena, fields, node, p.diag);
        var lower: Lower = .{ .arena = p.arena, .lp_arena = p.parse };
        const sr = resolver_mod.SchemaResolver.initSlots(fields, reads);
        const read_meanings = try p.meaningsFor(fields, reads);
        const bound = try bound_expr.bindSyntax(p.arena, try lower.expression(node, 0), &sr, read_meanings, p.rules, p.diag);
        const meaning = bound.resultMeaning();
        return p.add(.{
            .does = .{ .value = bound },
            .field = .{ .name = try p.nameOf(node, fields), .meaning = meaning, .nullable = true },
            .reads = reads,
            .read_meanings = read_meanings,
            .wants = try p.wantsOf(node, reads),
        });
    }

    pub fn condition(p: *Programs, fields: c.Schema, node: *const tree.Node, reads: []const usize) !c.ProgramId {
        try checkFlagStringColumnClash(p.arena, fields, node, p.diag);
        var lower: Lower = .{ .arena = p.arena, .lp_arena = p.parse };
        const sr = resolver_mod.SchemaResolver.initSlots(fields, reads);
        const bound = try filters.bindSyntaxWith(p.arena, try lower.predicate(node, 0), sr.resolver(), p.rules, p.diag);
        const read_meanings = try p.meaningsFor(fields, reads);
        return p.add(.{
            .does = .{ .condition = bound },
            .field = .{ .name = try p.nameOf(node, fields), .meaning = .boolean },
            .reads = reads,
            .read_meanings = read_meanings,
            .wants = try p.wantsOf(node, reads),
        });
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
                m.wants[std.mem.indexOfScalar(usize, m.reads, slot).?] = .value;
                return .skip;
            }
        } = .{ .reads = reads, .wants = wants };
        try tree.walk(@constCast(node), &mark);
        return wants;
    }

    /// Reject `--filter` tokens on string/binary columns that are not single-quoted and match a column name
    /// (`s = t` or `s = "t"`), matching `core/filter/parser.zig:stringValue`.
    fn checkFlagStringColumnClash(arena: std.mem.Allocator, fields: c.Schema, root: *const tree.Node, diag: ?*Diag) !void {
        const checkPair = struct {
            fn go(fs: c.Schema, lhs: ?*const tree.Node, rhs: ?*const tree.Node, dg: ?*Diag) !void {
                const l = lhs orelse return;
                const r = rhs orelse return;
                if (r.kind != lp.LP_EXPR_FLAG_TOKEN) return;
                const slot = tree.slotOf(l) orelse return;
                if (slot >= fs.len) return;
                const m = fs[slot].meaning;
                if (m != .text and m != .binary) return;
                const tok = std.mem.span(r.u.literal.value);
                if (tok.len == 0 or tok[0] == '\'' or std.ascii.eqlIgnoreCase(tok, "NULL")) return;
                const unq = tree.unquoteIdent(tok);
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
                            try checkPair(fields, b.left, b.right, diag);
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
                    try checkPair(fields, cur.u.between.expr, cur.u.between.low, diag);
                    try checkPair(fields, cur.u.between.expr, cur.u.between.high, diag);
                },
                lp.LP_EXPR_IN => for (tree.list(cur.u.in.values)) |v| try checkPair(fields, cur.u.in.expr, v, diag),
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

    /// What a condition asks of single columns, one demand for each comparison.
    pub const Demands = struct {
        list: std.ArrayList(Demand) = .empty,
        /// Every row that passes the condition meets all demands. If this is set, every other row fails one.
        exact: bool = true,
    };
    pub const Demand = struct { slot: usize, set: c.KeySet, keep_null: bool };

    /// Whether there can be a row it fails on, as a division by zero does. There is none if it only passes a column on,
    /// or compares columns with constants.
    pub fn canFail(p: *const Programs, id: c.ProgramId) bool {
        return switch (p.of(id).does) {
            .column => false,
            .coerce, .value => true,
            .condition => |filter| computes(filter),
        };
    }

    fn computes(filter: filter_ast.Filter) bool {
        return switch (filter) {
            .and_filter, .or_filter => |all| for (all.children) |one| {
                if (computes(one)) break true;
            } else false,
            .int32, .int64, .uint64, .float, .double, .decimal, .string, .boolean, .null_check, .like => false,
            else => true,
        };
    }

    pub fn demands(p: *const Programs, a: std.mem.Allocator, id: c.ProgramId) !Demands {
        var all: Demands = .{};
        const prog = p.of(id);
        try collect(a, prog.does.condition, prog.reads, prog.read_meanings, &all);
        return all;
    }

    fn collect(
        a: std.mem.Allocator,
        filter: filter_ast.Filter,
        reads: []const usize,
        meanings: []const c.Meaning,
        all: *Demands,
    ) !void {
        const one: Demand = switch (filter) {
            .and_filter => |every| {
                for (every.children) |child| try collect(a, child, reads, meanings, all);
                if (every.null_member) all.exact = false;
                return;
            },
            .or_filter => |any| try oneOf(a, any, reads, meanings) orelse {
                all.exact = false;
                return;
            },
            .null_check => |check| .{
                .slot = reads[check.col_idx],
                .set = if (check.is_not) .all else .none,
                .keep_null = !check.is_not,
            },
            .int32 => |leaf| one: {
                const widened: filter_ast.Leaf(i64) = .{ .col_idx = leaf.col_idx, .op = leaf.op, .value = leaf.value };
                const set = try compared(a, widened);
                if (set == .all) all.exact = false;
                break :one .{ .slot = reads[leaf.col_idx], .set = set, .keep_null = false };
            },
            .float => |leaf| one: {
                const widened: filter_ast.Leaf(f64) = .{ .col_idx = leaf.col_idx, .op = leaf.op, .value = leaf.value };
                const set = try compared(a, widened);
                if (set == .all) all.exact = false;
                break :one .{ .slot = reads[leaf.col_idx], .set = set, .keep_null = false };
            },
            .uint64 => |leaf| one: {
                const lane = meanings[leaf.col_idx].lane();
                const widened: filter_ast.Leaf(i128) = .{ .col_idx = leaf.col_idx, .op = leaf.op, .value = leaf.value };
                const set = try comparedDecimal(a, widened, lane);
                if (set == .all) all.exact = false;
                break :one .{ .slot = reads[leaf.col_idx], .set = set, .keep_null = false };
            },
            .decimal => |leaf| one: {
                const lane = meanings[leaf.col_idx].lane();
                const set = try comparedDecimal(a, leaf, lane);
                if (set == .all) all.exact = false;
                break :one .{ .slot = reads[leaf.col_idx], .set = set, .keep_null = false };
            },
            inline .int64, .double, .string, .boolean => |leaf| one: {
                const set = try compared(a, leaf);
                if (set == .all) all.exact = false;
                break :one .{ .slot = reads[leaf.col_idx], .set = set, .keep_null = false };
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
            return compared(a, filter_ast.Leaf(i64){ .col_idx = leaf.col_idx, .op = leaf.op, .value = v });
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
        const v = leaf.value;
        const T = @TypeOf(v);
        if (leaf.op == .Eq) return .{ .keys = @unionInit(c.Plain, kindOf(T), try a.dupe(T, &.{v})) };
        if (T == bool) return if (leaf.op == .NotEq) .{ .keys = .{ .boolean = try a.dupe(bool, &.{!v}) } } else .all;
        return if (leaf.op == .NotEq) .all else .{ .range = @unionInit(c.Range, kindOf(T), switch (leaf.op) {
            .Eq, .NotEq => unreachable,
            .Gt, .GtEq => .{ .lower = v, .lower_inclusive = leaf.op == .GtEq },
            .Lt, .LtEq => .{ .upper = v, .upper_inclusive = leaf.op == .LtEq },
        }) };
    }

    /// `x IN (...)`, or the same written with OR. Null if the alternatives are anything but values of one column.
    fn oneOf(
        a: std.mem.Allocator,
        any: filter_ast.Composite,
        reads: []const usize,
        meanings: []const c.Meaning,
    ) !?Demand {
        if (any.children.len == 0) return null;
        switch (any.children[0]) {
            .int32 => |first| {
                const keys = try a.alloc(i64, any.children.len);
                for (keys, any.children) |*key, child| {
                    if (child != .int32) return null;
                    if (child.int32.op != .Eq or child.int32.col_idx != first.col_idx) return null;
                    key.* = child.int32.value;
                }
                return dedupKeys(i64, reads[first.col_idx], keys);
            },
            .float => |first| {
                const keys = try a.alloc(f64, any.children.len);
                for (keys, any.children) |*key, child| {
                    if (child != .float) return null;
                    if (child.float.op != .Eq or child.float.col_idx != first.col_idx) return null;
                    key.* = child.float.value;
                }
                return dedupKeys(f64, reads[first.col_idx], keys);
            },
            .uint64 => |first| {
                const lane = meanings[first.col_idx].lane();
                const slot = reads[first.col_idx];
                if (lane == .wide) {
                    const keys = try a.alloc(i128, any.children.len);
                    for (keys, any.children) |*key, child| {
                        if (child != .uint64) return null;
                        if (child.uint64.op != .Eq or child.uint64.col_idx != first.col_idx) return null;
                        key.* = child.uint64.value;
                    }
                    return dedupKeys(i128, slot, keys);
                }
                const keys = try a.alloc(i64, any.children.len);
                var n: usize = 0;
                for (any.children) |child| {
                    if (child != .uint64) return null;
                    if (child.uint64.op != .Eq or child.uint64.col_idx != first.col_idx) return null;
                    if (std.math.cast(i64, child.uint64.value)) |v| {
                        keys[n] = v;
                        n += 1;
                    }
                }
                if (n == 0) return .{ .slot = slot, .set = .none, .keep_null = false };
                return dedupKeys(i64, slot, keys[0..n]);
            },
            .decimal => |first| {
                const lane = meanings[first.col_idx].lane();
                const slot = reads[first.col_idx];
                if (lane == .wide) {
                    const keys = try a.alloc(i128, any.children.len);
                    for (keys, any.children) |*key, child| {
                        if (child != .decimal) return null;
                        if (child.decimal.op != .Eq or child.decimal.col_idx != first.col_idx) return null;
                        key.* = child.decimal.value;
                    }
                    return dedupKeys(i128, slot, keys);
                }
                const keys = try a.alloc(i64, any.children.len);
                var n: usize = 0;
                for (any.children) |child| {
                    if (child != .decimal) return null;
                    if (child.decimal.op != .Eq or child.decimal.col_idx != first.col_idx) return null;
                    if (std.math.cast(i64, child.decimal.value)) |v| {
                        keys[n] = v;
                        n += 1;
                    }
                }
                if (n == 0) return .{ .slot = slot, .set = .none, .keep_null = false };
                return dedupKeys(i64, slot, keys[0..n]);
            },
            inline .int64, .double, .string => |first, tag| {
                const T = @TypeOf(first.value);
                const keys = try a.alloc(T, any.children.len);
                for (keys, any.children) |*key, child| {
                    if (child != tag) return null;
                    const leaf = @field(child, @tagName(tag));
                    if (leaf.op != .Eq or leaf.col_idx != first.col_idx) return null;
                    key.* = leaf.value;
                }
                return dedupKeys(T, reads[first.col_idx], keys);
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
        return tree.readable(p.arena, p.parse, node, fields);
    }

    fn add(p: *Programs, program: Program) !c.ProgramId {
        try p.list.append(p.arena, program);
        return .of(p.list.items.len - 1);
    }
};

fn evaluate(ctx: *const anyopaque, id: c.ProgramId, tile: c.Tile, scratch: c.Lease) anyerror!c.Column {
    const p: *const Programs = @ptrCast(@alignCast(ctx));
    const column = try workOut(ctx, id, tile, scratch);
    // Most of the ways to work it out go by what is in the tile, and the steps rely on it.
    std.debug.assert(column.data == .omitted or column.lane() == p.of(id).field.lane());
    return column;
}

fn workOut(ctx: *const anyopaque, id: c.ProgramId, tile: c.Tile, scratch: c.Lease) anyerror!c.Column {
    const p: *const Programs = @ptrCast(@alignCast(ctx));
    const program = p.of(id);
    if (program.does == .column) return tile.columns[program.does.column];
    const a = scratch.allocator;
    if (program.does == .coerce) {
        const co = program.does.coerce;
        const src = try evaluate(ctx, co.input, tile, scratch);
        return coerceColumn(a, src, tile.len, tile.keep, co.from, co.to);
    }

    if (program.does == .value) {
        var bridge_state: LegacyBridge = .{
            .reads = program.reads,
            .read_meanings = program.read_meanings,
        };
        return eval_arith.evaluateBound(
            a,
            program.does.value,
            program.field.meaning,
            program.reads,
            program.read_meanings,
            tile,
            bridge_state.bridge(),
        );
    }

    var effective_keep = tile.keep;
    var active_filter: ?filter_ast.Filter = null;
    if (program.does == .condition) {
        const filter = program.does.condition;
        if (try eval_tile.evaluateFilter(a, filter, program.reads, program.read_meanings, tile)) |col| return col;
        switch (try eval_tile.narrowMixedAnd(a, filter, program.reads, program.read_meanings, tile)) {
            .none => active_filter = filter,
            .all_false => {
                const rows = try a.alloc(bool, tile.len);
                @memset(rows, false);
                return .{ .data = .{ .boolean = rows } };
            },
            .narrowed => |narrow| {
                effective_keep = narrow.mask;
                active_filter = if (narrow.remaining.len == 1)
                    narrow.remaining[0]
                else
                    .{ .and_filter = .{ .children = narrow.remaining } };
            },
        }
    }

    const columns = try a.alloc(filter_eval.Batch.Column, program.reads.len);
    const lookup = try a.alloc(?usize, program.reads.len);
    for (program.reads, program.read_meanings, 0..) |slot, meaning, local| {
        if (active_filter) |f| if (!filter_ast.reads(f, local)) {
            lookup[local] = null;
            continue;
        };
        columns[local] = try batchColumn(a, tile.columns[slot], meaning, tile.len, effective_keep);
        lookup[local] = local;
    }
    var kept = try Selection.init(a, tile.len);
    if (effective_keep.len > 0) for (kept.mask, effective_keep) |*word, keep| {
        word.* &= keep;
    };
    const batch: filter_eval.Batch = .{ .cols = columns, .num_rows = tile.len, .sel = &kept };
    switch (program.does) {
        .column, .coerce, .value => unreachable,
        .condition => {
            var passes = try Selection.init(a, tile.len);
            @memcpy(passes.mask, kept.mask);
            try filter_eval.evaluate(active_filter.?, &batch, &passes, lookup, a);
            return eval_tile.maskToBoolColumn(a, passes.mask, tile.len);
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
) !c.Column {
    if (col.data == .omitted) return error.ColumnNotRead;
    if (col.data == .dictionary) {
        const d = col.data.dictionary;
        const plain_vals = try coercePlain(a, d.values, &.{}, &.{}, from, to);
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
    const out = try coercePlain(a, src_plain, col.valid, keep, from, to);
    _ = n;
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
) !c.Plain {
    switch (to) {
        .decimal => |td| {
            const from_scale: i8 = switch (from) {
                .decimal => |fd| fd.scale,
                .int => 0,
                else => return error.UnsupportedType,
            };
            if (td.scale < from_scale) return error.UnsupportedType;
            const factor = ast.pow10(@intCast(td.scale - from_scale));
            const bound = ast.pow10(td.precision);
            if (to.lane() == .int) {
                const len = plainLen(src);
                const out = try a.alloc(i64, len);
                for (out, 0..) |*dst, i| {
                    if (!c.isSet(keep, i) or !c.isSet(valid, i)) {
                        dst.* = 0;
                        continue;
                    }
                    const raw = readIntOrWide(src, i) orelse return error.UnsupportedType;
                    const scaled = std.math.mul(i128, raw, factor) catch return error.DecimalOverflow;
                    if (scaled >= bound or scaled <= -bound) return error.DecimalOverflow;
                    dst.* = std.math.cast(i64, scaled) orelse return error.DecimalOverflow;
                }
                return .{ .int = out };
            }
            const len = plainLen(src);
            const out = try a.alloc(i128, len);
            for (out, 0..) |*dst, i| {
                if (!c.isSet(keep, i) or !c.isSet(valid, i)) {
                    dst.* = 0;
                    continue;
                }
                const raw = readIntOrWide(src, i) orelse return error.UnsupportedType;
                const scaled = std.math.mul(i128, raw, factor) catch return error.DecimalOverflow;
                if (scaled >= bound or scaled <= -bound) return error.DecimalOverflow;
                dst.* = scaled;
            }
            return .{ .wide = out };
        },
        .float => |width| {
            const out = try a.alloc(f64, plainLen(src));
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
            if (to.lane() == .wide and src == .int) {
                const out = try a.alloc(i128, src.int.len);
                for (out, src.int, 0..) |*dst, v, i| dst.* = if (c.isSet(keep, i) and c.isSet(valid, i)) v else 0;
                return .{ .wide = out };
            }
            return error.UnsupportedType;
        },
        else => return error.UnsupportedType,
    }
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
