//! Immutable materialized stage batches for CTEs and derived tables, charged to the query's `SharedBudget`.
//! Reuses `query.execBoundPlan` for joined stages and `write.typedColumns` / `write.groupedColumns` for batch conversion; adds no executor.

const std = @import("std");
const binder = @import("bind.zig");
const plan = @import("plan.zig");
const query = @import("query.zig");
const sources = @import("sources.zig");
const schema = @import("../../core/schema.zig");
const decimal_mod = @import("../../core/parquet/decimal.zig");
const core_memory = @import("../../core/memory.zig");
const expr_agg = @import("../../core/expr/agg.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const filter_eval = @import("../../core/filter/eval.zig");
const selection = @import("../../core/filter/selection.zig");
const scan = @import("../../core/scan.zig");
const folded_answer = @import("../folded_answer.zig");
const engine_write = @import("../write.zig");

const Batch = filter_eval.Batch;

pub const Materialized = struct {
    charged: core_memory.Charged,
    arena: std.heap.ArenaAllocator,
    typed: ?scan.TypedAnswer = null,
    charge: usize,
    batch: Batch,
    rows: usize,

    pub fn deinit(self: *Materialized) void {
        const gpa = self.charged.child;
        const ledger = self.charged.budget;
        if (self.typed) |*t| t.deinit(gpa);
        self.arena.deinit();
        ledger.release(self.charge);
        gpa.destroy(self);
    }
};

pub const Cache = struct {
    gpa: std.mem.Allocator,
    ledger: *core_memory.SharedBudget,
    files: *const sources.Sources,
    options: query.Options,
    entries: []?*Materialized,
    entries_charge: usize,
    materializations: usize = 0,

    pub fn init(gpa: std.mem.Allocator, ledger: *core_memory.SharedBudget, files: *const sources.Sources, options: query.Options, n_stages: usize) !Cache {
        const bytes = std.math.mul(usize, n_stages, @sizeOf(?*Materialized)) catch return error.ExceededMemoryBudget;
        const charge = ledger.drawExact(bytes) orelse return error.ExceededMemoryBudget;
        errdefer ledger.release(charge);
        const entries = try gpa.alloc(?*Materialized, n_stages);
        @memset(entries, null);
        return .{ .gpa = gpa, .ledger = ledger, .files = files, .options = options, .entries = entries, .entries_charge = charge };
    }

    pub fn deinit(self: *Cache) void {
        for (self.entries) |entry| if (entry) |mat| mat.deinit();
        self.gpa.free(self.entries);
        self.ledger.release(self.entries_charge);
        self.* = undefined;
    }

    pub fn materializeAll(self: *Cache, stages: []const *const plan.Plan, decline: *?binder.Decline) !void {
        for (0..stages.len) |i| _ = try self.ensure(@fromBackingInt(@intCast(i)), stages, decline);
    }
    pub fn ensure(self: *Cache, id: plan.StageId, stages: []const *const plan.Plan, decline: *?binder.Decline) !*const Materialized {
        if (self.entries[@backingInt(id)]) |mat| return mat;
        std.debug.assert(stages[@backingInt(id)].stages.len == 0);
        var plan_charged: core_memory.Charged = .{ .child = self.gpa, .budget = self.ledger };
        var plan_arena = std.heap.ArenaAllocator.init(plan_charged.allocator());
        defer plan_arena.deinit();
        var ans = query.execBoundPlan(self.gpa, self.ledger, plan_arena.allocator(), stages[@backingInt(id)], self.files, self, decline, self.options, true) catch |err|
            return mapRefusal(&plan_charged, err);
        defer ans.deinit(self.gpa, self.ledger);
        const mat = try materializeAnswer(self.gpa, self.ledger, &ans, decline);
        self.entries[@backingInt(id)] = mat;
        self.materializations += 1;
        return mat;
    }
    pub fn get(self: *const Cache, id: plan.StageId) *const Materialized {
        return self.entries[@backingInt(id)].?;
    }
};

/// Evaluate a consumer binding's own `StageRef.filter` against an immutable materialized batch.
pub fn selectBinding(a: std.mem.Allocator, src: *const Materialized, filter: ?filter_ast.Filter) !?selection.SelectionVector {
    const f = filter orelse return null;
    var sel = try selection.SelectionVector.init(a, src.rows);
    if (src.rows == 0) return sel;
    const lookup = try a.alloc(?usize, src.batch.cols.len);
    for (lookup, 0..) |*slot, i| slot.* = i;
    try filter_eval.evaluate(f, &src.batch, &sel, lookup, a);
    return sel;
}

/// Convert a finished typed or row-shaped answer into an owned immutable `Batch` via `write.typedColumns` or `write.groupedColumns`.
pub fn materializeAnswer(gpa: std.mem.Allocator, ledger: *core_memory.SharedBudget, answer: *folded_answer.Answer, decline: *?binder.Decline) !*Materialized {
    const cols = answer.result.output.group_cols orelse {
        decline.* = .column_type;
        return error.RebuildDeclined;
    };
    const types = answer.result.state.group_col_types orelse {
        decline.* = .column_type;
        return error.RebuildDeclined;
    };
    for (types) |ty| {
        if (ty.lane == .avg or ty.lane == .avg_dec or (ty.lane == .dec and ty.source != null and decimal_mod.kindFromSchema(&ty.source.?) == null)) {
            decline.* = .column_type;
            return error.RebuildDeclined;
        }
    }
    if (answer.result.output.typed) |typed| {
        const charge = ledger.drawExact(@sizeOf(Materialized)) orelse return error.ExceededMemoryBudget;
        errdefer ledger.release(charge);
        const mat = try gpa.create(Materialized);
        errdefer gpa.destroy(mat);
        mat.* = .{
            .charged = .{ .child = gpa, .budget = ledger },
            .arena = undefined,
            .charge = charge,
            .batch = .{ .cols = &.{}, .num_rows = typed.rows },
            .rows = typed.rows,
        };
        mat.arena = .init(mat.charged.allocator());
        errdefer mat.arena.deinit();
        const ma = mat.arena.allocator();
        const norm_types = normalizeStageTypes(ma, types) catch |err| return mapRefusal(&mat.charged, err);
        const outs = engine_write.typedColumns(ma, cols, norm_types, typed) catch |err| return mapRefusal(&mat.charged, err);
        const batch_cols = ma.alloc(Batch.Column, outs.items.len) catch |err| return mapRefusal(&mat.charged, err);
        for (outs.items, batch_cols) |out, *dst| dst.* = out.col;
        mat.typed = answer.result.output.typed;
        answer.result.output.typed = null;
        mat.charge += answer.charge;
        answer.charge = 0;
        mat.batch.cols = batch_cols;
        releaseUnusedLanes(gpa, ledger, &mat.typed.?, mat.batch.cols, &mat.charge);
        return mat;
    }
    const rows = answer.result.output.group_rows orelse {
        decline.* = .column_type;
        return error.RebuildDeclined;
    };
    var scratch_charged: core_memory.Charged = .{ .child = gpa, .budget = ledger };
    var scratch = std.heap.ArenaAllocator.init(scratch_charged.allocator());
    defer scratch.deinit();
    const sa = scratch.allocator();
    const norm_types = normalizeStageTypes(sa, types) catch |err| return mapRefusal(&scratch_charged, err);
    const grouped = engine_write.groupedColumns(sa, cols, norm_types, rows) catch |err| return mapRefusal(&scratch_charged, err);
    const charge = ledger.drawExact(@sizeOf(Materialized)) orelse return error.ExceededMemoryBudget;
    errdefer ledger.release(charge);
    const mat = try gpa.create(Materialized);
    errdefer gpa.destroy(mat);
    mat.* = .{ .charged = .{ .child = gpa, .budget = ledger }, .arena = undefined, .charge = charge, .batch = .{ .cols = &.{}, .num_rows = rows.len }, .rows = rows.len };
    mat.arena = .init(mat.charged.allocator());
    errdefer mat.arena.deinit();
    mat.batch.cols = copyCols(mat.arena.allocator(), grouped.items) catch |err| return mapRefusal(&mat.charged, err);
    return mat;
}

fn normalizeStageTypes(a: std.mem.Allocator, types: []const scan.GroupColType) ![]scan.GroupColType {
    const norm_types = try a.dupe(scan.GroupColType, types);
    for (types, norm_types) |ty, *nt| {
        // Keep UINT_8/16/32 in rebuild's zero-extended i64 lane rather than letting retypeOutputCol narrow to raw i32.
        if (ty.lane == .i64) if (ty.source) |src| if (schema.isUnsignedIntTo32(src)) {
            nt.source = null;
        };
    }
    return norm_types;
}

/// Free wide value lanes replaced by `retypeOutputCol` and unused non-null def slices.
/// Never frees `.string` defs: `TypedAnswer.deinit` walks `l.values` and `l.defs` together.
fn releaseUnusedLanes(
    gpa: std.mem.Allocator,
    ledger: *core_memory.SharedBudget,
    typed: *scan.TypedAnswer,
    cols: []const Batch.Column,
    charge: *usize,
) void {
    var freed: usize = 0;
    for (typed.columns, cols) |*src, dst| switch (src.*) {
        .i64 => |*l| {
            if (dst != .i64) {
                freed += l.values.len * @sizeOf(i64);
                gpa.free(l.values);
                l.values = &.{};
            }
            if (!l.nulls) {
                freed += l.defs.len * @sizeOf(u32);
                gpa.free(l.defs);
                l.defs = &.{};
            }
        },
        .f64 => |*l| {
            if (dst != .f64) {
                freed += l.values.len * @sizeOf(f64);
                gpa.free(l.values);
                l.values = &.{};
            }
            if (!l.nulls) {
                freed += l.defs.len * @sizeOf(u32);
                gpa.free(l.defs);
                l.defs = &.{};
            }
        },
        .dec => |*l| {
            if (!l.nulls) {
                freed += l.defs.len * @sizeOf(u32);
                gpa.free(l.defs);
                l.defs = &.{};
            }
        },
        .string, .avg, .avg_dec => {},
    };
    const drop = @min(charge.* -| @sizeOf(Materialized), freed);
    if (drop > 0) {
        ledger.release(drop);
        charge.* -= drop;
    }
}

fn mapRefusal(charged: *const core_memory.Charged, err: anyerror) anyerror {
    return if (charged.refused.load(.monotonic) and err == error.OutOfMemory) error.ExceededMemoryBudget else err;
}

fn copyCols(a: std.mem.Allocator, outs: []const expr_agg.OutputCol) ![]Batch.Column {
    const cols = try a.alloc(Batch.Column, outs.len);
    for (outs, cols) |out, *dst| switch (out.col) {
        inline else => |col, tag| {
            const vals = try a.alloc(std.meta.Elem(@TypeOf(col.values)), col.values.len);
            if (comptime tag == .string) {
                var total: usize = 0;
                for (col.values) |s| total += s.len;
                const blob = try a.alloc(u8, total);
                var at: usize = 0;
                for (col.values, vals) |s, *v| {
                    if (s.len > 0) @memcpy(blob[at..][0..s.len], s);
                    v.* = blob[at..][0..s.len];
                    at += s.len;
                }
            } else if (vals.len > 0) @memcpy(vals, col.values);
            const defs: ?[]u32 = if (col.def_levels) |src_dl| try a.dupe(u32, src_dl) else null;
            dst.* = @unionInit(Batch.Column, @tagName(tag), .{ .values = vals, .def_levels = defs, .max_def = col.max_def, .has_nulls = col.has_nulls });
        },
    };
    return cols;
}
