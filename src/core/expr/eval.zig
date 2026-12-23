//! Expression evaluator. Turns an `Expr` AST into a typed
//! `Batch.Column` of length `batch.num_rows`.
//!
//! Strategy: recursive descent over the AST, producing a `.i64` or
//! `.f64` Column at each level. Promotion happens at two boundaries:
//!
//!   1. Column-ref load — INT32/INT64 widen to i64; FLOAT/DOUBLE widen
//!      to f64. The parser pre-computed the target type per col_ref.
//!   2. Binop child eval — both children are forced to the binop's
//!      `result_type` before the kernel runs. So binop kernels see
//!      same-typed slices.
//!
//! Kernels are small and per-(op, T) — comptime-generated to avoid
//! a runtime switch in the hot loop. Four ops × two types = eight
//! specializations.
//!
//! Scope:
//!   - Flat columns, REQUIRED or OPTIONAL: a NULL operand makes its row's
//!     result NULL (definition levels on the result), and that row is never
//!     computed, so it raises no fault. LIST/MAP columns return
//!     error.NestedNotSupported.
//!   - Integer division truncates (matches Zig `/` on integers). To
//!     get true-division semantics, write `i / 1.0` to force f64.

const std = @import("std");
const ast = @import("ast.zig");
const filter_eval = @import("../filter/eval.zig");
const schema = @import("../schema.zig");
const decimal_mod = @import("../parquet/decimal.zig");
const selection = @import("../filter/selection.zig");
const calendar = @import("calendar.zig");
const text_cast = @import("text_cast.zig");
const text_format = @import("text_format.zig");
const regex = @import("regex.zig");
const case_map = @import("case_map.zig");
const program = @import("program.zig");
const plan_facts = @import("plan_facts.zig");
const path_registry = @import("../path_registry.zig");

pub const Error = error{
    BadColumn,
    TypeMismatch,
    NullableNotSupported,
    NestedNotSupported,
    DivisionByZero,
    UnsupportedCoalesce,
    /// An unsigned 64-bit value of 2^63 or more in integer arithmetic, which runs in the signed i64 lane.
    Unsigned64OutOfRange,
    /// An exact DECIMAL result needs more digits than its type's precision (at most 38).
    DecimalOverflow,
    /// An integer `+`, `-`, `*` or `/` whose exact result does not fit the signed 64-bit lane. The query fails rather
    /// than wrap or turn to floating point, as DuckDB does.
    IntegerOverflowAdd,
    IntegerOverflowSub,
    IntegerOverflowMul,
    IntegerOverflowDiv,
    /// `abs` of the minimum of its integer type (DuckDB: "Overflow on abs(-2147483648)").
    IntegerOverflowAbs,
    /// `lpad` / `rpad` with an empty pad of a text that needs padding (DuckDB: "Insufficient padding in LPAD.").
    InsufficientPadding,
    /// A `CAST` whose value does not fit the type it casts to, or is NaN or infinite (DuckDB: "Conversion Error").
    ConversionOutOfRange,
    Int96CastDateOutOfRange,
    Int96CastTimestampOutOfRange,
    Int96CastVarcharOutOfRange,
    Int96DateTruncOutOfRange,
    Int96DatePartOutOfRange,
    Int96StrftimeOutOfRange,
    Int96DateDiffOutOfRange,
    Int96DateNameOutOfRange,
    Int96EpochOutOfRange,
    Int96EpochNsOutOfRange,
    Int96OutOfRange,
    /// A side of a WHERE comparison of two expressions does not fit the DECIMAL type both convert to
    /// (`filter_eval.commonDec`), as DuckDB's conversion fails.
    ComparisonValueOutOfRange,
    /// A text that is no number of the type it is cast to.
    ConversionInvalid,
    DecodeInvalidUtf8,
    InvalidBinaryValue,
    /// A DECIMAL column reached exact evaluation without its unscaled values (see `ColumnT.unscaled`).
    DecimalUnavailable,
    /// A CASE condition over a repeated (nested) column.
    NestedFilterNotSupported,
    /// A string function reached a column decoded to its byte lengths alone (`ColumnT.byte_lengths`). The decoder
    /// refills every column an aggregate reads before it evaluates, so this is an engine fault, not a query's.
    LengthsOnlyColumn,
} || std.mem.Allocator.Error || calendar.Error || regex.Error;

const Batch = filter_eval.Batch;
const ColumnT = filter_eval.ColumnT;

/// Batch-local DAG for windowed DOUBLE and checked INT32/INT64 arithmetic. Checked integer operations keep exact
/// expression-major error precedence (`evalExpr`) across windows using O(1) fault state (`PlanFault`) with no
/// full-batch replay. CASE, functions, DECIMAL and unsigned 64-bit operands stay on the general evaluator.
///
/// A root tied to the query's program is read from it (`program.Walk`): its nodes in the order the tree flattens them,
/// a node two roots share found by its program index. A root with no program, or asked for as the reference
/// (`Program.tree_plans`), is flattened from its tree and its common subtrees found by `Expr.eql`. Both make the same
/// nodes in the same order, so a plan, its size estimates and its results do not depend on which it came from.
pub const FloatPlan = struct {
    nodes: std.ArrayList(Node) = .empty,
    /// Where each node of the program the roots are tied to sits in `nodes`, and the walk's stack: they grow with the
    /// plan, not with the program.
    at: std.array_hash_map.Auto(u32, u32) = .empty,
    frames: std.ArrayList(program.Walk.Frame) = .empty,
    /// The program the nodes of `at` belong to.
    prog: ?*const program.Program = null,
    /// A node came from a program, which the route mark says.
    from_program: bool = false,

    pub const Lane = enum { f64, i64 };

    pub const PlanFault = struct {
        node: usize,
        /// 0 = narrowMinOverflow, 1 = kernel (overflow / div0), 2 = narrowRange.
        phase: u8,
        err: Error,

        pub fn earlierThan(self: PlanFault, other: PlanFault) bool {
            return if (self.node != other.node) self.node < other.node else self.phase < other.phase;
        }
    };

    pub const WindowResult = union(enum) {
        cols: []Batch.Column,
        fault: PlanFault,
    };

    const Node = struct { src: Src, lane: Lane, children: ?[2]usize, used_f64: bool = false, used_i64: bool = false };

    const Src = union(enum) {
        tree: *const ast.Expr,
        lit_f64: f64,
        lit_i64: i64,
        col: *const ast.ColRef,
        op: struct { op: ast.Op, int: ?ast.IntType },
        cast_double,
    };

    pub fn nodeLane(self: *const FloatPlan, idx: usize) Lane {
        return self.nodes.items[idx].lane;
    }

    pub fn liveBytesPerRow(self: *const FloatPlan) usize {
        // Group IDs and selection included. A nullable result needs levels; narrow inputs need both their narrow
        // source and widened lane. Counting borrowed inputs too leaves headroom for the whole expression tree.
        var bytes: usize = 8;
        for (self.nodes.items) |node| bytes += switch (node.src) {
            .lit_f64, .lit_i64 => 8,
            .col => |c| if (c.physical_type == .FLOAT or c.physical_type == .INT32) 16 else 12,
            .op => 12,
            .cast_double => 8,
            .tree => |e| switch (e.*) {
                .literal => 8,
                .col_ref => |c| if (c.physical_type == .FLOAT or c.physical_type == .INT32) 16 else 12,
                else => 12,
            },
        };
        return bytes;
    }

    pub fn deinit(self: *FloatPlan, a: std.mem.Allocator) void {
        self.nodes.deinit(a);
        self.at.deinit(a);
        self.frames.deinit(a);
    }

    /// Null declines the whole fused path before any accumulator is touched. Bound expressions are compared, so
    /// independently parsed occurrences of a common subtree share one result in each batch.
    pub fn add(
        self: *FloatPlan,
        a: std.mem.Allocator,
        batch: *const Batch,
        lookup: []const ?usize,
        e: *const ast.Expr,
    ) std.mem.Allocator.Error!?usize {
        // A root answers in its lane, which its caller folds: a DECIMAL root (`sum(1.50)`) would hand a DECIMAL fold
        // a double where it reads unscaled integers. A DECIMAL literal stays welcome under a DOUBLE operation.
        const ty = e.typeOf();
        if (ty != .f64 and ty != .i64) return null;
        // A sibling can decline after adding children. Discard those operations
        // (which may fault) and their indices together. Both lists only append.
        const start = self.nodes.items.len;
        const indexed = self.at.count();
        const root = if (plan_facts.planFrom(e.*, .float_plan)) |r|
            if (self.prog == null or self.prog == r.program)
                try self.addProgram(a, batch, lookup, r)
            else
                try self.addTree(a, batch, lookup, e)
        else
            try self.addTree(a, batch, lookup, e);
        const idx = root orelse {
            self.nodes.shrinkRetainingCapacity(start);
            self.at.shrinkRetainingCapacity(indexed);
            return null;
        };
        if (self.nodes.items[idx].lane == .i64) self.nodes.items[idx].used_i64 = true;
        return idx;
    }

    fn isAt(self: *const FloatPlan, node: u32) bool {
        return self.at.contains(node);
    }

    fn isIntOp(op: ast.Op) bool {
        return op == .add or op == .sub or op == .mul or op == .intdiv or op == .mod;
    }

    fn isLiteralNode(node: Node) bool {
        return switch (node.src) {
            .lit_f64, .lit_i64 => true,
            .tree => |e| e.* == .literal,
            else => false,
        };
    }

    fn markUse(self: *FloatPlan, lane: Lane, li: usize, ri: usize) void {
        if (lane == .f64) {
            self.nodes.items[li].used_f64 = true;
            self.nodes.items[ri].used_f64 = true;
        } else {
            self.nodes.items[li].used_i64 = true;
            self.nodes.items[ri].used_i64 = true;
        }
    }

    fn binopLane(kind: ast.Type, op: ast.Op, ln: Node, rn: Node) ?Lane {
        if (kind == .f64) return if (op == .concat) null else .f64;
        if (kind == .i64 and isIntOp(op) and ln.lane == .i64 and rn.lane == .i64) return .i64;
        return null;
    }

    /// The node that reads column `idx`, from whichever source: a bare column root and a tree that reads the same
    /// column share one, as the tree's flattener shares them.
    fn leafColumn(self: *const FloatPlan, idx: usize) ?usize {
        for (self.nodes.items, 0..) |node, i| switch (node.src) {
            .col => |c| if (c.col_idx == idx) return i,
            .tree => |t| if (t.* == .col_ref and t.col_ref.col_idx == idx) return i,
            else => {},
        };
        return null;
    }

    /// `r`'s tree, read from its program. Each node is checked as the tree's flattener checks it, before anything
    /// after it is looked at, and a node that fails declines the plan.
    fn addProgram(
        self: *FloatPlan,
        a: std.mem.Allocator,
        batch: *const Batch,
        lookup: []const ?usize,
        r: *const ast.Ref,
    ) std.mem.Allocator.Error!?usize {
        const prog = r.program;
        self.prog = prog;
        try self.frames.ensureTotalCapacity(a, program.Walk.frames(prog, r.node));
        var walk = program.Walk.init(prog, self.frames.allocatedSlice(), r.node);
        while (walk.next(self, isAt)) |k| {
            const n = prog.nodes[k];
            var children: ?[2]usize = null;
            var lane: Lane = .f64;
            const src: Src = switch (n.tag) {
                .lit => switch (prog.attrs[n.aux].lit) {
                    .str, .bool_, .null_, .i128 => return null,
                    .i64 => |x| blk: {
                        lane = .i64;
                        break :blk .{ .lit_i64 = x };
                    },
                    .f64 => |x| .{ .lit_f64 = x },
                    .dec => |x| .{ .lit_f64 = x.f },
                },
                .col => blk: {
                    const c = &prog.attrs[n.aux].col;
                    if (self.leafColumn(c.col_idx)) |i| {
                        try self.at.put(a, k, @intCast(i));
                        continue;
                    }
                    lane = self.leafAdmits(batch, lookup, c) orelse return null;
                    break :blk .{ .col = c };
                },
                .binop => blk: {
                    const bin = prog.attrs[n.aux].bin;
                    const kind: ast.Type = switch (n.kind) {
                        .f64 => .f64,
                        .i64 => .i64,
                        else => return null,
                    };
                    const li = self.at.get(n.a).?;
                    const ri = self.at.get(n.b).?;
                    lane = binopLane(kind, bin.op, self.nodes.items[li], self.nodes.items[ri]) orelse return null;
                    self.markUse(lane, li, ri);
                    children = .{ li, ri };
                    break :blk .{ .op = .{ .op = bin.op, .int = bin.int } };
                },
                .call => blk: {
                    const ca = prog.attrs[n.aux].call;
                    if (n.b != 1 or ca.lenient) return null;
                    const child = self.at.get(prog.args[n.a]) orelse return null;
                    const clane = self.nodes.items[child].lane;
                    if ((ca.func == .cast_i64 and clane == .i64) or (ca.func == .cast_double and clane == .f64)) {
                        try self.at.put(a, k, @intCast(child));
                        continue;
                    }
                    if (ca.func != .cast_double) return null;
                    self.nodes.items[child].used_i64 = true;
                    lane = .f64;
                    children = .{ child, child };
                    break :blk .cast_double;
                },
                else => return null,
            };
            try self.nodes.append(a, .{ .src = src, .lane = lane, .children = children });
            try self.at.put(a, k, @intCast(self.nodes.items.len - 1));
        }
        self.from_program = true;
        return self.at.get(r.node).?;
    }

    /// A DOUBLE or signed INT32/INT64/BOOLEAN column (flat or dictionary-coded) this batch holds unnested.
    fn leafAdmits(_: *const FloatPlan, batch: *const Batch, lookup: []const ?usize, c: *const ast.ColRef) ?Lane {
        const p = lookup[c.col_idx] orelse return null;
        const col = batch.cols[p];
        if (col.nullInfo().max_rep != 0 or col.levelsOnly() or col.hist() != null) return null;
        if (col == .boolean and col.codes() != null) return null;
        if (c.expr_type == .f64 and (col == .f64 or col == .f32)) return .f64;
        if (c.expr_type == .i64 and !c.unsigned_64 and (col == .i32 or col == .i64 or col == .boolean)) return .i64;
        return null;
    }

    fn addTree(
        self: *FloatPlan,
        a: std.mem.Allocator,
        batch: *const Batch,
        lookup: []const ?usize,
        e: *const ast.Expr,
    ) std.mem.Allocator.Error!?usize {
        for (self.nodes.items, 0..) |node, i| switch (node.src) {
            .tree => |t| if (t.eql(e.*)) return i,
            else => {},
        };
        if (e.* == .col_ref) if (self.leafColumn(e.col_ref.col_idx)) |i| return i;
        var lane: Lane = .f64;
        const children: ?[2]usize = switch (e.*) {
            .literal => |l| switch (l) {
                .str, .bool_, .null_, .i128 => return null,
                .i64 => blk: {
                    lane = .i64;
                    break :blk null;
                },
                .f64, .dec => null,
            },
            .col_ref => |*c| blk: {
                lane = self.leafAdmits(batch, lookup, c) orelse return null;
                break :blk null;
            },
            .binop => |b| blk: {
                const left = (try self.addTree(a, batch, lookup, b.left)) orelse return null;
                const right = (try self.addTree(a, batch, lookup, b.right)) orelse return null;
                lane = binopLane(b.result_type, b.op, self.nodes.items[left], self.nodes.items[right]) orelse return null;
                self.markUse(lane, left, right);
                break :blk .{ left, right };
            },
            .call => |c| blk: {
                if (c.args.len != 1 or c.lenient) return null;
                const child = (try self.addTree(a, batch, lookup, c.args[0])) orelse return null;
                const clane = self.nodes.items[child].lane;
                if ((c.func == .cast_i64 and clane == .i64) or (c.func == .cast_double and clane == .f64)) return child;
                if (c.func != .cast_double) return null;
                self.nodes.items[child].used_i64 = true;
                lane = .f64;
                break :blk .{ child, child };
            },
            .case_ => return null,
        };
        try self.nodes.append(a, .{ .src = .{ .tree = e }, .lane = lane, .children = children });
        return self.nodes.items.len - 1;
    }

    fn asF64Operand(a: std.mem.Allocator, col: Batch.Column, node: Node, num_rows: usize) Error!Batch.Column {
        if (col == .f64) return col;
        if (col == .i64) {
            const out = try a.alloc(f64, col.i64.values.len);
            for (col.i64.values, out) |v, *o| o.* = @floatFromInt(v);
            return withNullsOf(.{ .f64 = .{ .values = out } }, col);
        }
        const v: f64 = switch (node.src) {
            .lit_i64 => |x| @floatFromInt(x),
            .tree => |e| @floatFromInt(e.literal.i64),
            else => return error.TypeMismatch,
        };
        return literalAsColumn(a, .{ .f64 = v }, num_rows);
    }

    fn evalKernel(comptime T: type, a: std.mem.Allocator, op: ast.Op, l: Batch.Column, r: Batch.Column, consumed: Consumed) Error!Batch.Column {
        if (columnHasNullRows(l) or columnHasNullRows(r)) return evalGroupKeyNumericBinOp(T, a, op, l, r, consumed);
        const lv = if (T == i64) l.i64.values else l.f64.values;
        const rv = if (T == i64) r.i64.values else r.f64.values;
        const vals = try applyKernel(T, a, op, lv, rv, consumed);
        return if (T == i64) .{ .i64 = .{ .values = vals } } else .{ .f64 = .{ .values = vals } };
    }

    /// Evaluate one window of the DAG, stopping once `limit_fault` cannot be beaten. A fault returns `.fault` with
    /// `(node, phase, err)` so callers resolve competing faults across remaining windows in O(1) extra memory.
    pub fn evaluateWindow(
        self: *const FloatPlan,
        a: std.mem.Allocator,
        batch: *const Batch,
        lookup: []const ?usize,
        limit_fault: ?PlanFault,
    ) Error!WindowResult {
        if (self.from_program) path_registry.note(.float_plan_program);
        const stop_at = if (limit_fault) |lf| @min(lf.node + 1, self.nodes.items.len) else self.nodes.items.len;
        const values = try a.alloc(Batch.Column, stop_at);
        const consumed: Consumed = .{ .sel = batch.sel };
        for (self.nodes.items[0..stop_at], values, 0..) |node, *out, ni| {
            const at_limit = if (limit_fault) |lf| ni == lf.node else false;
            if (node.children) |ch| {
                if (node.src == .cast_double or (node.src == .tree and node.src.tree.* == .call)) {
                    out.* = try asF64Operand(a, values[ch[0]], self.nodes.items[ch[0]], batch.num_rows);
                    continue;
                }
                const op: ast.Op = switch (node.src) {
                    .op => |o| o.op,
                    .tree => |e| e.binop.op,
                    else => unreachable,
                };
                const int_ty: ?ast.IntType = switch (node.src) {
                    .op => |o| o.int,
                    .tree => |e| e.binop.int,
                    else => unreachable,
                };
                if (node.lane == .f64) {
                    if (at_limit and limit_fault.?.phase <= 1) break;
                    const l = try asF64Operand(a, values[ch[0]], self.nodes.items[ch[0]], batch.num_rows);
                    const r = try asF64Operand(a, values[ch[1]], self.nodes.items[ch[1]], batch.num_rows);
                    out.* = evalKernel(f64, a, op, l, r, consumed) catch |err| {
                        if (err == error.OutOfMemory) return err;
                        return .{ .fault = .{ .node = ni, .phase = 1, .err = err } };
                    };
                } else {
                    if (at_limit and limit_fault.?.phase == 0) break;
                    const l = values[ch[0]];
                    const r = values[ch[1]];
                    if (op == .intdiv) if (int_ty) |t| switch (t) {
                        .i8, .i16, .i32 => narrowMinOverflow(@intCast(t.minValue()), l, r, consumed) catch |err| {
                            if (err == error.OutOfMemory) return err;
                            return .{ .fault = .{ .node = ni, .phase = 0, .err = err } };
                        },
                        else => {},
                    };
                    if (at_limit and limit_fault.?.phase <= 1) break;
                    const res = evalKernel(i64, a, op, l, r, consumed) catch |err| {
                        if (err == error.OutOfMemory) return err;
                        return .{ .fault = .{ .node = ni, .phase = 1, .err = err } };
                    };
                    if (at_limit and limit_fault.?.phase <= 2) break;
                    narrowRangeValues(op, int_ty, res.i64.values, consumed, l, r) catch |err| {
                        if (err == error.OutOfMemory) return err;
                        return .{ .fault = .{ .node = ni, .phase = 2, .err = err } };
                    };
                    out.* = res;
                }
            } else switch (node.src) {
                .lit_f64 => |v| out.* = try literalAsColumn(a, .{ .f64 = v }, batch.num_rows),
                .lit_i64 => |v| out.* = try literalAsColumn(
                    a,
                    if (node.used_f64 and !node.used_i64) .{ .f64 = @floatFromInt(v) } else .{ .i64 = v },
                    batch.num_rows,
                ),
                .col => |c| out.* = if (node.lane == .i64)
                    try colRefAsColumn(a, batch, lookup, c.*)
                else
                    try evalAs(a, batch, lookup, .{ .col_ref = c.* }, .f64),
                .tree => |e| out.* = if (e.* == .literal) switch (e.literal) {
                    .i64 => |x| try literalAsColumn(
                        a,
                        if (node.used_f64 and !node.used_i64) .{ .f64 = @floatFromInt(x) } else .{ .i64 = x },
                        batch.num_rows,
                    ),
                    .f64 => |x| try literalAsColumn(a, .{ .f64 = x }, batch.num_rows),
                    .dec => |x| try literalAsColumn(a, .{ .f64 = x.f }, batch.num_rows),
                    .str, .bool_, .null_, .i128 => unreachable,
                } else if (node.lane == .i64)
                    try colRefAsColumn(a, batch, lookup, e.col_ref)
                else
                    try evalAs(a, batch, lookup, e.*, .f64),
                .op, .cast_double => unreachable,
            }
        }
        if (limit_fault) |lf| return .{ .fault = lf };
        return .{ .cols = values };
    }

    /// Retaining all DAG results bounds scratch by nodes x rows. Inputs are borrowed; literals and arithmetic use
    /// the same conversion and kernels as evalAs/evalBinOp, including NULL propagation, IEEE division and checked int.
    pub fn evaluate(
        self: *const FloatPlan,
        a: std.mem.Allocator,
        batch: *const Batch,
        lookup: []const ?usize,
    ) Error![]Batch.Column {
        return switch (try self.evaluateWindow(a, batch, lookup, null)) {
            .cols => |v| v,
            .fault => |f| f.err,
        };
    }
};

/// Test overrides are local to the caller; the environment knob exercises every path on every host.
pub threadlocal var forced_batch_rows: ?usize = null;

pub fn floatBatchRows(live_bytes_per_row: usize, fixed_bytes: usize, option: ?usize) usize {
    const forced = forced_batch_rows orelse option;
    if (forced) |rows| return if (rows == 0) 0 else @max(64, std.mem.alignBackward(usize, rows, 64));
    const budget = @import("../hw.zig").l2BytesPerWorkerOrDefault();
    // Keep a quarter of each sibling's L2 share for the decoder, aggregate state and unrelated hot data.
    const available = (budget - budget / 4) -| fixed_bytes;
    return std.mem.alignBackward(usize, available / @max(1, live_bytes_per_row), 64);
}

/// Evaluate `e` against `batch`, returning a freshly-allocated column
/// (owned by `arena`) of length `batch.num_rows`. `column_lookup` maps
/// AST col_ref indices to positions in `batch.cols`, mirroring
/// `filter_eval.evaluate`'s contract.
pub fn evalExpr(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    e: ast.Expr,
) Error!Batch.Column {
    return switch (e) {
        .literal => |lit| literalAsColumn(arena, lit, batch.num_rows),
        .col_ref => |c| try colRefAsColumn(arena, batch, column_lookup, c),
        .binop => |b| try evalBinOp(arena, batch, column_lookup, b),
        .call => |c| try evalCall(arena, batch, column_lookup, c),
        .case_ => |c| try evalCase(arena, batch, column_lookup, c, false),
    };
}

/// Evaluate a GROUP BY key expression. Unlike `evalExpr`, nullable
/// source columns are allowed — null rows serialize as absent keys.
/// Binops propagate null when either operand is null.
pub fn evalGroupKeyExpr(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    e: ast.Expr,
) Error!Batch.Column {
    return switch (e) {
        .literal => |lit| literalAsColumn(arena, lit, batch.num_rows),
        .col_ref => |c| try colRefAsGroupKeyColumn(arena, batch, column_lookup, c),
        .binop => |b| try evalGroupKeyBinOp(arena, batch, column_lookup, b),
        .call => |c| try evalCall(arena, batch, column_lookup, c),
        .case_ => |c| try evalCase(arena, batch, column_lookup, c, true),
    };
}

/// A searched CASE over the batch's wanted rows (`batch.sel`, else all). Each WHEN's condition is evaluated over the
/// rows no earlier WHEN took, its branch over just the rows it takes, so a branch's faults (`1 / 0`) count only where
/// it is chosen; ELSE takes the rest, and without one they are NULL. A row the batch does not want is NULL. Branches
/// evaluate as the caller does: `key` with the null-aware key evaluator.
fn evalCase(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    c: ast.Case,
    key: bool,
) Error!Batch.Column {
    const n = batch.num_rows;
    var remaining = if (batch.sel) |s| try s.cloneAlloc(arena) else try selection.SelectionVector.init(arena, n);
    var result = try RowAssembly.init(arena, n, c.result_type, c.dec);
    for (0..c.whens.len + 1) |w| {
        if (!remaining.any()) break;
        const is_else = w == c.whens.len;
        var taken = try remaining.cloneAlloc(arena);
        if (!is_else) {
            const unrestricted: Batch = .{ .cols = batch.cols, .num_rows = n };
            try filter_eval.evaluate(c.whens[w].cond, &unrestricted, &taken, column_lookup, arena);
        }
        for (remaining.mask, taken.mask) |*r, t| r.* &= ~t;
        const branch = (if (is_else) c.else_ else c.whens[w].then) orelse continue;
        if (!taken.any()) continue;
        const restricted = batch.restrictedTo(&taken);
        const col = if (key)
            try evalGroupKeyExpr(arena, &restricted, column_lookup, branch.*)
        else
            try evalExpr(arena, &restricted, column_lookup, branch.*);
        try result.take(&taken, col, branch.*);
    }
    return result.finish();
}

/// A result built row by row from columns that each supply some of its rows (CASE's branches, coalesce's arguments),
/// in the result's lane: a value converted exactly (a DECIMAL to the result's scale, an error past its precision), a
/// row no column supplies a value for NULL.
const RowAssembly = struct {
    out: union(enum) { i64: []i64, f64: []f64, str: [][]const u8, dec: []i128 },
    def: []u32,
    dec: ?ast.Dec,

    fn init(arena: std.mem.Allocator, n: usize, result_type: ast.Type, dec: ?ast.Dec) Error!RowAssembly {
        const def = try arena.alloc(u32, n);
        @memset(def, 0);
        return .{ .def = def, .dec = dec, .out = switch (result_type) {
            .i64 => .{ .i64 = blk: {
                const v = try arena.alloc(i64, n);
                @memset(v, 0);
                break :blk v;
            } },
            .f64 => .{ .f64 = blk: {
                const v = try arena.alloc(f64, n);
                @memset(v, 0);
                break :blk v;
            } },
            .str => .{ .str = blk: {
                const v = try arena.alloc([]const u8, n);
                @memset(v, "");
                break :blk v;
            } },
            .dec => .{ .dec = blk: {
                const v = try arena.alloc(i128, n);
                @memset(v, 0);
                break :blk v;
            } },
        } };
    }

    /// `col`'s value, evaluated from `e`, at each row of `rows` where it is present.
    fn take(self: *RowAssembly, rows: *const selection.SelectionVector, col: Batch.Column, e: ast.Expr) Error!void {
        const scale: u8 = if (e.typeOf() == .dec) e.decSpec().?.scale else 0;
        for (0..self.def.len) |i| {
            if (!rows.isActive(i) or rowIsNull(col, i)) continue;
            self.def[i] = 1;
            switch (self.out) {
                .i64 => |v| v[i] = switch (col) {
                    .i64 => |x| x.values[i],
                    else => return error.TypeMismatch,
                },
                .f64 => |v| v[i] = switch (col) {
                    .f64 => |x| x.values[i],
                    .i64 => |x| @floatFromInt(x.values[i]),
                    .i128 => |x| ast.decimalToDouble(x.values[i], scale),
                    else => return error.TypeMismatch,
                },
                .str => |v| v[i] = switch (col) {
                    .string => |x| if (x.codes) |codes| x.dict[codes[i]] else x.values[i],
                    else => return error.TypeMismatch,
                },
                // To the result's scale, exactly; a value its precision cannot hold is an error, never rounded.
                .dec => |v| {
                    const raw: i128 = switch (col) {
                        .i128 => |x| x.values[i],
                        .i64 => |x| x.values[i],
                        .i32 => |x| x.values[i],
                        else => return error.TypeMismatch,
                    };
                    if (self.dec) |spec| {
                        const scaled = std.math.mul(i128, raw, ast.pow10(spec.scale - scale)) catch return error.DecimalOverflow;
                        if (@abs(scaled) >= @as(u128, @intCast(spec.bound()))) return error.DecimalOverflow;
                        v[i] = scaled;
                    } else {
                        v[i] = raw;
                    }
                },
            }
        }
    }

    fn finish(self: RowAssembly) Batch.Column {
        const has_nulls = std.mem.indexOfScalar(u32, self.def, 0) != null;
        const levels: ?[]const u32 = if (has_nulls) self.def else null;
        return switch (self.out) {
            .i64 => |v| .{ .i64 = .{ .values = v, .def_levels = levels, .max_def = 1, .has_nulls = has_nulls } },
            .f64 => |v| .{ .f64 = .{ .values = v, .def_levels = levels, .max_def = 1, .has_nulls = has_nulls } },
            .str => |v| .{ .string = .{ .values = v, .def_levels = levels, .max_def = 1, .has_nulls = has_nulls } },
            .dec => |v| .{ .i128 = .{ .values = v, .def_levels = levels, .max_def = 1, .has_nulls = has_nulls } },
        };
    }
};

fn rowIsNull(col: Batch.Column, row: usize) bool {
    return switch (col) {
        inline else => |c| if (c.def_levels) |dl| dl[row] < c.max_def else false,
    };
}

fn colHasNulls(col: Batch.Column) bool {
    return switch (col) {
        inline else => |c| c.def_levels != null and c.max_def > 0,
    };
}

fn colRefAsGroupKeyColumn(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    c: ast.ColRef,
) Error!Batch.Column {
    const pos = column_lookup[c.col_idx] orelse return error.BadColumn;
    const col = batch.cols[pos];
    switch (col) {
        inline else => |cc| if (cc.max_rep > 0) return error.NestedNotSupported,
    }
    const nulls = col.nullInfo();

    return switch (c.expr_type) {
        .i64 => .{ .i64 = .{
            .values = try widenColRefToI64(arena, col, c),
            .def_levels = nulls.def_levels,
            .max_def = nulls.max_def,
            .rep_levels = switch (col) {
                inline else => |cc| cc.rep_levels,
            },
            .max_rep = nulls.max_rep,
            .has_nulls = switch (col) {
                inline else => |cc| cc.has_nulls,
            },
        } },
        .f64 => .{ .f64 = .{
            .values = try widenToF64(arena, col),
            .def_levels = nulls.def_levels,
            .max_def = nulls.max_def,
            .rep_levels = switch (col) {
                inline else => |cc| cc.rep_levels,
            },
            .max_rep = nulls.max_rep,
            .has_nulls = switch (col) {
                inline else => |cc| cc.has_nulls,
            },
        } },
        .str => .{ .string = .{
            .values = try strValues(arena, col),
            .def_levels = nulls.def_levels,
            .max_def = nulls.max_def,
            .rep_levels = switch (col) {
                inline else => |cc| cc.rep_levels,
            },
            .max_rep = nulls.max_rep,
            .has_nulls = switch (col) {
                inline else => |cc| cc.has_nulls,
            },
        } },
        .dec => .{ .i128 = try unscaledView(arena, col) },
    };
}

fn evalGroupKeyBinOp(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    b: ast.BinOp,
) Error!Batch.Column {
    if (b.result_type == .dec) return .{ .i128 = try decBinOp(arena, batch, column_lookup, b) };
    if (b.result_type == .i64 and b.right.* == .literal and b.right.literal == .i64) {
        const l_raw = try evalGroupKeyExpr(arena, batch, column_lookup, b.left.*);
        const l_col = try keyOperandAs(arena, l_raw, b.left.*, .i64);
        const consumed: Consumed = .{ .sel = batch.sel };
        const rv = b.right.literal.i64;
        if (b.op == .intdiv) if (b.int) |t| switch (t) {
            .i8, .i16, .i32 => if (rv == -1) {
                const min_v: i64 = @intCast(t.minValue());
                for (l_col.i64.values, 0..) |lv, i| {
                    if (lv == min_v and !rowIsNull(l_col, i) and consumed.has(i)) return error.IntegerOverflowDiv;
                }
            },
            else => {},
        };
        const res = try evalGroupKeyNumericConstBinOp(arena, b.op, l_col, rv, consumed);
        try narrowRangeValues(b.op, b.int, res.i64.values, consumed, l_col, null);
        return res;
    }
    const l_raw = try evalGroupKeyExpr(arena, batch, column_lookup, b.left.*);
    const r_raw = try evalGroupKeyExpr(arena, batch, column_lookup, b.right.*);
    const l_col = try keyOperandAs(arena, l_raw, b.left.*, b.result_type);
    const r_col = try keyOperandAs(arena, r_raw, b.right.*, b.result_type);

    // The same SQL-width checks as `evalBinOp`: a key, or an argument of a function, overflows as the bare expression does.
    const consumed: Consumed = .{ .sel = batch.sel };
    if (b.result_type == .i64 and b.op == .intdiv) if (b.int) |t| switch (t) {
        .i8, .i16, .i32 => try narrowMinOverflow(@intCast(t.minValue()), l_col, r_col, consumed),
        else => {},
    };
    return switch (b.result_type) {
        .i64 => narrowRange(b, try evalGroupKeyNumericBinOp(i64, arena, b.op, l_col, r_col, consumed), l_col, r_col, consumed),
        .f64 => evalGroupKeyNumericBinOp(f64, arena, b.op, l_col, r_col, consumed),
        .str => evalGroupKeyConcatBinOp(arena, l_col, r_col),
        .dec => unreachable,
    };
}

/// A binop operand converted to its result lane, for group keys (and for unsigned 64-bit columns, via `evalAs`). The
/// parser types `i8 + 0.5` as f64 but leaves each side its own type; reading an i64 operand's lane as f64 reinterpreted
/// its bits (2 became 1e-323). An unsigned 64-bit column converts by value, and in the i64 lane must stay below 2^63.
fn keyOperandAs(arena: std.mem.Allocator, col: Batch.Column, e: ast.Expr, target: ast.Type) Error!Batch.Column {
    const unsigned_64 = e == .col_ref and e.col_ref.unsigned_64;
    switch (target) {
        .str => return if (col == .string) col else error.TypeMismatch,
        // Exact operands go through `decColumnAt`, which rescales them to the result.
        .dec => return error.TypeMismatch,
        .i64 => {
            if (col != .i64) return error.TypeMismatch;
            if (unsigned_64) for (col.i64.values, 0..) |v, i| {
                if (v < 0 and !rowIsNull(col, i)) return error.Unsigned64OutOfRange;
            };
            return col;
        },
        .f64 => switch (col) {
            .f64 => return col,
            .i64 => |c| {
                const out = try arena.alloc(f64, c.values.len);
                for (c.values, out) |v, *o| o.* = if (unsigned_64)
                    @floatFromInt(@as(u64, @bitCast(v)))
                else
                    @floatFromInt(v);
                return .{ .f64 = .{
                    .values = out,
                    .def_levels = c.def_levels,
                    .max_def = c.max_def,
                    .has_nulls = c.has_nulls,
                } };
            },
            .i128 => |c| return .{ .f64 = .{
                .values = try decToF64(arena, c.values, e),
                .def_levels = c.def_levels,
                .max_def = c.max_def,
                .has_nulls = c.has_nulls,
            } },
            else => return error.TypeMismatch,
        },
    }
}

fn evalGroupKeyNumericConstBinOp(
    arena: std.mem.Allocator,
    op: ast.Op,
    l_col: Batch.Column,
    rv: i64,
    consumed: Consumed,
) Error!Batch.Column {
    const l_vals = l_col.i64.values;
    const out = try arena.alloc(i64, l_vals.len);
    const needs_nulls = colHasNulls(l_col);
    if (!needs_nulls) {
        switch (op) {
            .intdiv => {
                if (rv == 0) {
                    for (0..l_vals.len) |i| if (consumed.has(i)) return error.DivisionByZero;
                    @memset(out, 0);
                } else if (rv == -1) {
                    for (l_vals, out, 0..) |lv, *o, i| {
                        if (lv == std.math.minInt(i64)) {
                            if (consumed.has(i)) return error.IntegerOverflowDiv;
                            o.* = 0;
                        } else o.* = -lv;
                    }
                } else {
                    for (l_vals, out) |lv, *o| o.* = @divTrunc(lv, rv);
                }
            },
            .mod => {
                if (rv == 0) {
                    for (0..l_vals.len) |i| if (consumed.has(i)) return error.DivisionByZero;
                    @memset(out, 0);
                } else if (rv == -1) {
                    @memset(out, 0);
                } else {
                    for (l_vals, out) |lv, *o| o.* = @rem(lv, rv);
                }
            },
            else => {
                for (l_vals, out, 0..) |lv, *o, i| {
                    o.* = applyScalarKernel(i64, op, lv, rv) catch |err| if (consumed.has(i)) return err else 0;
                }
            },
        }
        return .{ .i64 = .{
            .values = out,
            .def_levels = null,
            .max_def = 0,
            .has_nulls = false,
        } };
    }
    const def_out = try arena.alloc(u32, l_vals.len);
    var any_null = false;
    for (l_vals, out, def_out, 0..) |lv, *o, *d, i| {
        if (rowIsNull(l_col, i)) {
            d.* = 0;
            o.* = 0;
            any_null = true;
            continue;
        }
        d.* = 1;
        o.* = applyScalarKernel(i64, op, lv, rv) catch |err| if (consumed.has(i)) return err else 0;
    }
    return .{ .i64 = .{
        .values = out,
        .def_levels = def_out,
        .max_def = 1,
        .has_nulls = any_null,
    } };
}

fn evalGroupKeyNumericBinOp(
    comptime T: type,
    arena: std.mem.Allocator,
    op: ast.Op,
    l_col: Batch.Column,
    r_col: Batch.Column,
    consumed: Consumed,
) Error!Batch.Column {
    const l_vals = if (T == i64) l_col.i64.values else l_col.f64.values;
    const r_vals = if (T == i64) r_col.i64.values else r_col.f64.values;
    std.debug.assert(l_vals.len == r_vals.len);

    const out = try arena.alloc(T, l_vals.len);
    const needs_nulls = colHasNulls(l_col) or colHasNulls(r_col);
    var def_out: ?[]u32 = null;
    if (needs_nulls) {
        def_out = try arena.alloc(u32, l_vals.len);
    }

    var any_null = false;
    for (l_vals, r_vals, 0..) |lv, rv, i| {
        if (rowIsNull(l_col, i) or rowIsNull(r_col, i)) {
            if (def_out) |dl| dl[i] = 0;
            out[i] = 0;
            any_null = true;
            continue;
        }
        if (def_out) |dl| dl[i] = 1;
        out[i] = applyScalarKernel(T, op, lv, rv) catch |err| if (consumed.has(i)) return err else 0;
    }

    // `has_nulls` set from the rows, as readers that narrow a selection by a computed value's NULLs check it.
    if (T == i64) {
        return .{ .i64 = .{
            .values = out,
            .def_levels = def_out,
            .max_def = if (needs_nulls) 1 else 0,
            .has_nulls = any_null,
        } };
    }
    return .{ .f64 = .{
        .values = out,
        .def_levels = def_out,
        .max_def = if (needs_nulls) 1 else 0,
        .has_nulls = any_null,
    } };
}

fn evalGroupKeyConcatBinOp(
    arena: std.mem.Allocator,
    l_col: Batch.Column,
    r_col: Batch.Column,
) Error!Batch.Column {
    const l_vals = l_col.string.values;
    const r_vals = r_col.string.values;
    std.debug.assert(l_vals.len == r_vals.len);

    const out = try arena.alloc([]const u8, l_vals.len);
    const needs_nulls = colHasNulls(l_col) or colHasNulls(r_col);
    var def_out: ?[]u32 = null;
    if (needs_nulls) {
        def_out = try arena.alloc(u32, l_vals.len);
    }

    var any_null = false;
    for (l_vals, r_vals, 0..) |lv, rv, i| {
        if (rowIsNull(l_col, i) or rowIsNull(r_col, i)) {
            if (def_out) |dl| dl[i] = 0;
            out[i] = "";
            any_null = true;
            continue;
        }
        if (def_out) |dl| dl[i] = 1;
        const buf = try arena.alloc(u8, lv.len + rv.len);
        @memcpy(buf[0..lv.len], lv);
        @memcpy(buf[lv.len..], rv);
        out[i] = buf;
    }

    return .{ .string = .{
        .values = out,
        .def_levels = def_out,
        .max_def = if (needs_nulls) 1 else 0,
        .has_nulls = any_null,
    } };
}

/// `x % y` on a DOUBLE or FLOAT: C's `fmod`, with one answer on every host. Where fmod has none (an infinite dividend or a
/// zero divisor, neither operand NaN) it is the negative quiet NaN, `-nan`, as DuckDB prints it on x86_64 Linux, where glibc
/// returns x86's default NaN. Zig's fmod returns the hardware's default NaN, positive on ARM, and Apple's libm a positive
/// one even on Intel, so the sign is set here. A NaN operand comes back with its own sign.
pub fn floatRem(comptime T: type, x: T, y: T) T {
    const r = @rem(x, y);
    if (std.math.isNan(r) and !std.math.isNan(x) and !std.math.isNan(y)) return -std.math.nan(T);
    return r;
}

pub fn applyScalarKernel(comptime T: type, op: ast.Op, a: T, b: T) Error!T {
    // A DOUBLE divides by zero to infinity or NaN, as `/` does; `//` and the integers and DECIMALs raise it.
    if (@typeInfo(T) != .int) return switch (op) {
        .add => a + b,
        .sub => a - b,
        .mul => a * b,
        .div => a / b,
        .mod => floatRem(T, a, b),
        .intdiv => if (b == 0) error.DivisionByZero else a / b,
        .neg => -b,
        .concat => error.TypeMismatch,
    };
    if (rowFault(T, op, a, b)) |fault| return fault;
    return switch (op) {
        .add => a + b,
        .sub => a - b,
        .mul => a * b,
        .div, .intdiv => @divTrunc(a, b),
        .mod => if (b == -1) 0 else @rem(a, b),
        .concat, .neg => error.TypeMismatch,
    };
}

/// The rows whose results a query consumes: those in the batch's selection when it has one (a WHERE, an aggregate's
/// FILTER), all of them otherwise. A row left out holds whatever its columns do, so an overflow or a zero divisor on
/// it is not the query's to fail on. Null rows never reach the integer kernels: the vector path refuses nullable
/// operands and the null-aware key path skips them.
pub const Consumed = struct {
    sel: ?*const selection.SelectionVector = null,

    pub fn has(self: Consumed, i: usize) bool {
        const s = self.sel orelse return true;
        return s.isActive(i);
    }
};

/// What `a op b` raises on signed integers, if anything: an overflow, or a zero divisor. The one definition the
/// kernels check rows against. The remainder of the minimum by -1 is 0, which fits; its quotient does not.
fn rowFault(comptime T: type, op: ast.Op, a: T, b: T) ?Error {
    return switch (op) {
        .add => if (@addWithOverflow(a, b)[1] != 0) error.IntegerOverflowAdd else null,
        .sub => if (@subWithOverflow(a, b)[1] != 0) error.IntegerOverflowSub else null,
        .mul => if (@mulWithOverflow(a, b)[1] != 0) error.IntegerOverflowMul else null,
        .div, .mod, .intdiv => if (b == 0)
            error.DivisionByZero
        else if (op != .mod and a == std.math.minInt(T) and b == -1)
            error.IntegerOverflowDiv
        else
            null,
        .concat, .neg => error.TypeMismatch,
    };
}

/// After a kernel saw a fault somewhere in `a op b`: the first one on a row the query consumes, if any. Rare, so a
/// plain row loop.
fn firstConsumedFault(comptime T: type, op: ast.Op, a: []const T, b: []const T, consumed: Consumed) Error!void {
    for (a, b, 0..) |x, y, i| {
        if (!consumed.has(i)) continue;
        if (rowFault(T, op, x, y)) |fault| return fault;
    }
}

/// `out = a op b` for `+`, `-` or `*` on signed integers, exact: a vector of lanes at a time with the hardware's
/// overflow flags OR-ed together, and one branch for the whole slice, so the check costs next to nothing. Only when a
/// flag is set are the rows looked at, and only a consumed row's overflow fails the query.
fn checkedIntKernel(
    comptime T: type,
    comptime op: ast.Op,
    out: []T,
    a: []const T,
    b: []const T,
    consumed: Consumed,
) Error!void {
    const L = std.simd.suggestVectorLength(T) orelse 1;
    const V = @Vector(L, T);
    var overflow: @Vector(L, u1) = @splat(0);
    var i: usize = 0;
    while (i + L <= a.len) : (i += L) {
        const x: V = a[i..][0..L].*;
        const y: V = b[i..][0..L].*;
        const r = switch (op) {
            .add => @addWithOverflow(x, y),
            .sub => @subWithOverflow(x, y),
            .mul => @mulWithOverflow(x, y),
            else => @compileError("checkedIntKernel: + - * only"),
        };
        out[i..][0..L].* = r[0];
        overflow |= r[1];
    }
    var tail: u1 = 0;
    while (i < a.len) : (i += 1) {
        const r = switch (op) {
            .add => @addWithOverflow(a[i], b[i]),
            .sub => @subWithOverflow(a[i], b[i]),
            .mul => @mulWithOverflow(a[i], b[i]),
            else => unreachable,
        };
        out[i] = r[0];
        tail |= r[1];
    }
    if ((@reduce(.Or, overflow) | tail) != 0) try firstConsumedFault(T, op, a, b, consumed);
}

/// Evaluate `e` and coerce the result to `target` if needed. Only
/// widening is supported (i64 → f64); narrowing is rejected.
fn evalAs(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    e: ast.Expr,
    target: ast.Type,
) Error!Batch.Column {
    // A DECIMAL operand of a DOUBLE result: a literal's double is already the correctly converted value; a column or
    // anything computed converts its exact value once (`decToF64`, DuckDB's cast), never through the decoder's
    // f64 view, whose powers of ten past 10^22 are rounded.
    if (target == .f64 and e.typeOf() == .dec) switch (e) {
        .literal => |l| {
            const out = try arena.alloc(f64, batch.num_rows);
            @memset(out, switch (l) {
                .dec => |d| d.f,
                .i128 => |v| @floatFromInt(v),
                else => unreachable,
            });
            return .{ .f64 = .{ .values = out } };
        },
        else => {},
    };
    // NULL rows keep their levels through every conversion; `evalBinOp` leaves them uncomputed.
    const result = try evalExpr(arena, batch, column_lookup, e);
    // Only binop operands come through here; an unsigned 64-bit column among them needs the same care as in a key.
    if (e == .col_ref and e.col_ref.unsigned_64) return keyOperandAs(arena, result, e, target);
    if (e.typeOf() == target) return result;
    if (target == .f64 and result == .i128) {
        return withNullsOf(.{ .f64 = .{ .values = try decToF64(arena, result.i128.values, e) } }, result);
    }
    // Promotion: i64 → f64. The reverse never happens for valid ASTs
    // (the parser sets binop.result_type via Type.promote).
    if (target == .f64 and e.typeOf() == .i64) {
        const src = result.i64.values;
        const out = try arena.alloc(f64, src.len);
        for (src, 0..) |v, i| out[i] = @floatFromInt(v);
        return withNullsOf(.{ .f64 = .{ .values = out } }, result);
    }
    return error.TypeMismatch;
}

fn literalAsColumn(arena: std.mem.Allocator, lit: ast.Literal, num_rows: usize) Error!Batch.Column {
    return switch (lit) {
        .i64 => |v| blk: {
            const out = try arena.alloc(i64, num_rows);
            @memset(out, v);
            break :blk .{ .i64 = .{ .values = out } };
        },
        .i128 => |v| blk: {
            const out = try arena.alloc(i128, num_rows);
            @memset(out, v);
            break :blk .{ .i128 = .{ .values = out } };
        },
        .f64 => |v| blk: {
            const out = try arena.alloc(f64, num_rows);
            @memset(out, v);
            break :blk .{ .f64 = .{ .values = out } };
        },
        .str => |v| blk: {
            // Constant string column: all rows point at the same backing
            // bytes (literal lifetime is bounded by the parser arena
            // which must outlive the encode call). No per-row alloc.
            const out = try arena.alloc([]const u8, num_rows);
            @memset(out, v);
            break :blk .{ .string = .{ .values = out } };
        },
        .dec => |d| blk: {
            const out = try arena.alloc(i128, num_rows);
            @memset(out, d.unscaled);
            break :blk .{ .i128 = .{ .values = out } };
        },
        .bool_ => |v| blk: {
            const out = try arena.alloc(i64, num_rows);
            @memset(out, @intFromBool(v));
            break :blk .{ .i64 = .{ .values = out } };
        },
        // No row has a value: the levels are all below the maximum.
        .null_ => blk: {
            const out = try arena.alloc(i64, num_rows);
            @memset(out, 0);
            const def = try arena.alloc(u32, num_rows);
            @memset(def, 0);
            break :blk .{ .i64 = .{ .values = out, .def_levels = def, .max_def = 1, .has_nulls = num_rows > 0 } };
        },
    };
}

fn colRefAsColumn(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    c: ast.ColRef,
) Error!Batch.Column {
    const pos = column_lookup[c.col_idx] orelse return error.BadColumn;
    const col = batch.cols[pos];
    try rejectNested(col);
    // The values as they are (borrowed where the lane matches), under the column's own levels.
    return withNullsOf(switch (c.expr_type) {
        .i64 => .{ .i64 = .{ .values = try widenColRefToI64(arena, col, c) } },
        .f64 => .{ .f64 = .{ .values = try widenToF64(arena, col) } },
        .str => .{ .string = .{ .values = try strValues(arena, col) } },
        .dec => .{ .i128 = .{ .values = (try unscaledView(arena, col)).values } },
    }, col);
}

fn evalBinOp(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    b: ast.BinOp,
) Error!Batch.Column {
    if (b.result_type == .dec) return .{ .i128 = try decBinOp(arena, batch, column_lookup, b) };
    const l_col = try evalAs(arena, batch, column_lookup, b.left.*, b.result_type);
    const r_col = try evalAs(arena, batch, column_lookup, b.right.*, b.result_type);

    const consumed: Consumed = .{ .sel = batch.sel };
    // The rows are computed in the i64 lane; the minimum of a narrower SQL type over -1 overflows in that type.
    if (b.result_type == .i64 and b.op == .intdiv) if (b.int) |t| switch (t) {
        .i8, .i16, .i32 => try narrowMinOverflow(@intCast(t.minValue()), l_col, r_col, consumed),
        else => {},
    };
    // A NULL on either side makes the row NULL, never computed, so its placeholder raises no fault. Only a batch with
    // a NULL row pays for that; the rest run the vector kernels below.
    if (columnHasNullRows(l_col) or columnHasNullRows(r_col)) return switch (b.result_type) {
        .i64 => try narrowRange(b, try evalGroupKeyNumericBinOp(i64, arena, b.op, l_col, r_col, consumed), l_col, r_col, consumed),
        .f64 => evalGroupKeyNumericBinOp(f64, arena, b.op, l_col, r_col, consumed),
        .str => evalGroupKeyConcatBinOp(arena, l_col, r_col),
        .dec => unreachable,
    };
    return switch (b.result_type) {
        .i64 => try narrowRange(b, .{ .i64 = .{
            .values = try applyKernel(i64, arena, b.op, l_col.i64.values, r_col.i64.values, consumed),
        } }, l_col, r_col, consumed),
        .f64 => .{ .f64 = .{
            .values = try applyKernel(f64, arena, b.op, l_col.f64.values, r_col.f64.values, consumed),
        } },
        .str => .{ .string = .{ .values = try concatKernel(arena, l_col.string.values, r_col.string.values) } },
        .dec => unreachable,
    };
}

/// `res`, the `+`, `-` or `*` of two integers computed in the i64 lane, checked against the SQL type DuckDB resolves for the
/// pair when that is narrower (`SMALLINT + TINYINT` of 32767 and 127 is an overflow error there, and 32894 here without
/// this): a result outside the type, in a row the query consumes and that is not NULL, fails as the lane's own overflow
/// does. One min/max pass over the slice; only a value outside the type sends it looking at its row.
fn narrowRange(b: ast.BinOp, res: Batch.Column, l: Batch.Column, r: Batch.Column, consumed: Consumed) Error!Batch.Column {
    try narrowRangeValues(b.op, b.int, res.i64.values, consumed, l, r);
    return res;
}

/// `narrowRange` over the result values alone. `l` and `r`, when given, are the operands whose NULL rows are skipped;
/// the register evaluator folds the operands' validity into `consumed` instead and gives none.
pub fn narrowRangeValues(
    op: ast.Op,
    int: ?ast.IntType,
    values: []const i64,
    consumed: Consumed,
    l: ?Batch.Column,
    r: ?Batch.Column,
) Error!void {
    if (op != .add and op != .sub and op != .mul) return;
    const t = int orelse return;
    switch (t) {
        .i8, .i16, .i32, .u8, .u16, .u32 => {},
        .i64, .i128, .u64 => return,
    }
    const lo: i64 = @intCast(t.minValue());
    const hi: i64 = @intCast(t.maxValue());
    var least: i64 = std.math.maxInt(i64);
    var most: i64 = std.math.minInt(i64);
    for (values) |v| {
        least = @min(least, v);
        most = @max(most, v);
    }
    if (least >= lo and most <= hi) return;
    for (values, 0..) |v, i| {
        if (v >= lo and v <= hi) continue;
        if (!consumed.has(i)) continue;
        if (l) |lc| if (rowIsNull(lc, i)) continue;
        if (r) |rc| if (rowIsNull(rc, i)) continue;
        return switch (op) {
            .add => error.IntegerOverflowAdd,
            .sub => error.IntegerOverflowSub,
            else => error.IntegerOverflowMul,
        };
    }
}

/// `minimum // -1` of a SQL integer type narrower than the i64 lane the rows are computed in: an overflow DuckDB
/// raises, in a row the query consumes and that is not NULL. (`minimum % -1` is 0, which fits.)
fn narrowMinOverflow(min: i64, l: Batch.Column, r: Batch.Column, consumed: Consumed) Error!void {
    return narrowMinOverflowRows(min, l.i64.values, r.i64.values, consumed, l, r);
}

/// `narrowMinOverflow` over the operand values alone; `l` and `r` are as in `narrowRangeValues`.
pub fn narrowMinOverflowRows(
    min: i64,
    lv: []const i64,
    rv: []const i64,
    consumed: Consumed,
    l: ?Batch.Column,
    r: ?Batch.Column,
) Error!void {
    for (lv, rv, 0..) |x, y, i| {
        if (x != min or y != -1) continue;
        if (!consumed.has(i)) continue;
        if (l) |lc| if (rowIsNull(lc, i)) continue;
        if (r) |rc| if (rowIsNull(rc, i)) continue;
        return error.IntegerOverflowDiv;
    }
}

// ============================================================
// Exact DECIMAL
// ============================================================

/// Whole-batch exact CSE. Evaluate roots on demand in aggregate order: fallible expression trees cannot be
/// evaluated window-first without changing which error wins. Operand normalization stays left-before-right.
///
/// As `FloatPlan`, a root tied to the query's program is read from it and any other from its tree. A program node is
/// evaluated by a loop with an explicit stack that takes the steps the recursion over the tree takes, in its order: a
/// root's left operand and its rescale, then the right's, then the node. A node an earlier root evaluated is read where
/// it is, so which of two failing roots is reported does not depend on which root interned a shared node first.
pub const ExactPlan = struct {
    nodes: std.ArrayList(Node) = .empty,
    /// Where each node of the program the roots are tied to sits in `nodes`, and the walk's stack.
    at: std.AutoHashMapUnmanaged(u32, u32) = .empty,
    frames: std.ArrayList(program.Walk.Frame) = .empty,
    prog: ?*const program.Program = null,
    /// A node came from a program, which the route mark says.
    from_program: bool = false,

    const Node = struct { src: Src, value: ?Batch.Column = null };

    /// A tree node, compared with a later tree by `Expr.eql`; or a program node and the plan nodes of its operands
    /// (`no_kid` for a leaf).
    const Src = union(enum) {
        tree: *const ast.Expr,
        prog: struct { node: u32, kids: [2]u32 },
    };
    const no_kid = std.math.maxInt(u32);

    /// What a node weighs in an estimate of the bytes in flight per row: the composite and selection, then each node's
    /// lane and levels, at i128 for an expression whose product may not fit 64 bits.
    pub fn liveBytesPerRow(self: *const ExactPlan) usize {
        var bytes: usize = 8;
        for (self.nodes.items) |node| bytes += switch (node.src) {
            .tree => |e| switch (e.*) {
                .literal => 8,
                .col_ref => 12,
                else => 20,
            },
            .prog => |p| switch (self.prog.?.nodes[p.node].tag) {
                .lit => 8,
                .col => 12,
                else => 20,
            },
        };
        return bytes;
    }

    pub fn deinit(self: *ExactPlan, a: std.mem.Allocator) void {
        self.nodes.deinit(a);
        self.at.deinit(a);
        self.frames.deinit(a);
    }

    pub fn add(
        self: *ExactPlan,
        a: std.mem.Allocator,
        batch: *const Batch,
        lookup: []const ?usize,
        e: *const ast.Expr,
    ) std.mem.Allocator.Error!?usize {
        if (plan_facts.planFrom(e.*, .exact_plan)) |r| if (self.prog == null or self.prog == r.program)
            return self.addProgram(a, batch, lookup, r);
        return self.addTree(a, batch, lookup, e);
    }

    fn isAt(self: *const ExactPlan, node: u32) bool {
        return self.at.contains(node);
    }

    /// The node that reads column `idx`, from whichever source: a bare column root and a tree that reads the same
    /// column share one, as the tree's flattener shares them.
    fn leafColumn(self: *const ExactPlan, idx: usize) ?usize {
        for (self.nodes.items, 0..) |node, i| switch (node.src) {
            .tree => |t| if (t.* == .col_ref and t.col_ref.col_idx == idx) return i,
            .prog => |p| {
                const n = self.prog.?.nodes[p.node];
                if (n.tag == .col and self.prog.?.attrs[n.aux].col.col_idx == idx) return i;
            },
        };
        return null;
    }

    /// `r`'s tree, read from its program, each node checked as the tree's flattener checks it.
    fn addProgram(
        self: *ExactPlan,
        a: std.mem.Allocator,
        batch: *const Batch,
        lookup: []const ?usize,
        r: *const ast.Ref,
    ) std.mem.Allocator.Error!?usize {
        const prog = r.program;
        self.prog = prog;
        try self.frames.ensureTotalCapacity(a, program.Walk.frames(prog, r.node));
        var walk = program.Walk.init(prog, self.frames.allocatedSlice(), r.node);
        while (walk.next(self, isAt)) |k| {
            const n = prog.nodes[k];
            var kids: [2]u32 = .{ no_kid, no_kid };
            switch (n.tag) {
                .lit => switch (prog.attrs[n.aux].lit) {
                    .str, .f64, .bool_, .null_, .i128 => return null,
                    else => {},
                },
                .col => {
                    const c = &prog.attrs[n.aux].col;
                    if (self.leafColumn(c.col_idx)) |i| {
                        try self.at.put(a, k, @intCast(i));
                        continue;
                    }
                    if (c.expr_type != .dec and c.expr_type != .i64) return null;
                    if (c.unsigned_64 or c.unsigned_32 or c.int_type == .i128) return null;
                    const col = batch.cols[lookup[c.col_idx] orelse return null];
                    if (col.codes() != null or col.levelsOnly() or col.nullInfo().max_rep != 0) return null;
                },
                .binop => {
                    const bin = prog.attrs[n.aux].bin;
                    const op = bin.op;
                    if (n.kind != .dec or bin.dec == null or op == .div or op == .mod or op == .concat) return null;
                    kids = .{ self.at.get(n.a).?, self.at.get(n.b).? };
                },
                else => return null,
            }
            try self.nodes.append(a, .{ .src = .{ .prog = .{ .node = k, .kids = kids } } });
            try self.at.put(a, k, @intCast(self.nodes.items.len - 1));
        }
        self.from_program = true;
        return self.at.get(r.node).?;
    }

    fn addTree(
        self: *ExactPlan,
        a: std.mem.Allocator,
        batch: *const Batch,
        lookup: []const ?usize,
        e: *const ast.Expr,
    ) std.mem.Allocator.Error!?usize {
        for (self.nodes.items, 0..) |node, i| switch (node.src) {
            .tree => |t| if (t.eql(e.*)) return i,
            else => {},
        };
        if (e.* == .col_ref) if (self.leafColumn(e.col_ref.col_idx)) |i| return i;
        switch (e.*) {
            .literal => |l| if (l == .str or l == .f64 or l == .bool_ or l == .null_ or l == .i128) return null,
            .col_ref => |c| {
                if (c.expr_type != .dec and c.expr_type != .i64) return null;
                if (c.unsigned_64 or c.unsigned_32 or c.int_type == .i128) return null;
                const col = batch.cols[lookup[c.col_idx] orelse return null];
                if (col.codes() != null or col.levelsOnly() or col.nullInfo().max_rep != 0) return null;
            },
            .binop => |b| {
                if (b.result_type != .dec or b.dec == null or b.op == .div or b.op == .mod or b.op == .concat) return null;
                _ = (try self.addTree(a, batch, lookup, b.left)) orelse return null;
                _ = (try self.addTree(a, batch, lookup, b.right)) orelse return null;
            },
            else => return null,
        }
        try self.nodes.append(a, .{ .src = .{ .tree = e } });
        return self.nodes.items.len - 1;
    }

    pub fn evaluate(
        self: *ExactPlan,
        a: std.mem.Allocator,
        batch: *const Batch,
        lookup: []const ?usize,
        root: usize,
    ) Error!Batch.Column {
        if (self.nodes.items[root].value) |v| return v;
        const e = switch (self.nodes.items[root].src) {
            .tree => |t| t,
            .prog => return self.evaluateProgram(a, batch, lookup, root),
        };
        const v = if (e.* == .binop)
            try decBinOpLaneCached(a, batch, lookup, e.binop, self)
        else if (e.* == .col_ref and e.typeOf() == .dec)
            try exactColumn(batch.cols[lookup[e.col_ref.col_idx] orelse return error.BadColumn])
        else
            try evalGroupKeyExpr(a, batch, lookup, e.*);
        self.nodes.items[root].value = v;
        return v;
    }

    fn operand(
        self: *ExactPlan,
        a: std.mem.Allocator,
        batch: *const Batch,
        lookup: []const ?usize,
        e: ast.Expr,
    ) Error!Batch.Column {
        if (e == .col_ref) if (self.leafColumn(e.col_ref.col_idx)) |i|
            return self.evaluate(a, batch, lookup, i);
        for (self.nodes.items, 0..) |node, i| switch (node.src) {
            .tree => |t| if (t.eql(e)) return self.evaluate(a, batch, lookup, i),
            else => {},
        };
        unreachable;
    }

    const Frame = struct { node: u32, step: u8, left: DecSide = undefined };

    /// A program node's column. Walks the nodes under it that no earlier call evaluated, a loop in place of the tree's
    /// recursion, and nothing allocated per node but the columns the tree allocates.
    fn evaluateProgram(
        self: *ExactPlan,
        a: std.mem.Allocator,
        batch: *const Batch,
        lookup: []const ?usize,
        root: usize,
    ) Error!Batch.Column {
        path_registry.note(.exact_plan_program);
        const prog = self.prog.?;
        if (self.leafOf(root) != null) return self.leaf(a, batch, lookup, root);
        const stack = try a.alloc(Frame, program.Walk.frames(prog, self.nodes.items[root].src.prog.node));
        defer a.free(stack);
        stack[0] = .{ .node = @intCast(root), .step = 0 };
        var top: usize = 1;
        while (top > 0) {
            const f = &stack[top - 1];
            const p = self.nodes.items[f.node].src.prog;
            const n = prog.nodes[p.node];
            const attr = prog.attrs[n.aux].bin;
            const spec = attr.dec.?;
            const ls = prog.prop(.dec, prog.nodes[p.node].a).?;
            const rs = prog.prop(.dec, prog.nodes[p.node].b).?;
            const lhs_scale, const rhs_scale = switch (attr.op) {
                .add, .sub => .{ spec.scale, spec.scale },
                .mul => .{ ls.scale, rs.scale },
                .div, .mod, .intdiv, .concat, .neg => unreachable,
            };
            switch (f.step) {
                0 => {
                    f.step = 1;
                    if (try self.pending(a, batch, lookup, p.kids[0])) {
                        stack[top] = .{ .node = p.kids[0], .step = 0 };
                        top += 1;
                    }
                },
                1 => {
                    f.left = try self.side(a, batch, lookup, p.kids[0], ls, lhs_scale);
                    f.step = 2;
                    if (try self.pending(a, batch, lookup, p.kids[1])) {
                        stack[top] = .{ .node = p.kids[1], .step = 0 };
                        top += 1;
                    }
                },
                else => {
                    const right = try self.side(a, batch, lookup, p.kids[1], rs, rhs_scale);
                    const v = try decCombine(a, batch, attr.op, spec, ls, rs, f.left, right, true);
                    self.nodes.items[f.node].value = v;
                    top -= 1;
                },
            }
        }
        return self.nodes.items[root].value.?;
    }

    /// A leaf plan node, from whichever source: a bare column root's tree, or a program node. Null for a binary node.
    const Leaf = union(enum) { col: ast.ColRef, lit: ast.Literal };

    fn leafOf(self: *const ExactPlan, i: usize) ?Leaf {
        switch (self.nodes.items[i].src) {
            .tree => |t| return switch (t.*) {
                .col_ref => |c| .{ .col = c },
                .literal => |l| .{ .lit = l },
                else => null,
            },
            .prog => |p| {
                const prog = self.prog.?;
                const n = prog.nodes[p.node];
                return switch (n.tag) {
                    .col => .{ .col = prog.attrs[n.aux].col },
                    .lit => .{ .lit = prog.attrs[n.aux].lit },
                    else => null,
                };
            },
        }
    }

    /// Whether operand `i` is a binary node whose subtree is still to be evaluated. A column it is is evaluated here,
    /// where the tree evaluates it, and a literal is read as a scalar and is no column at all.
    fn pending(
        self: *ExactPlan,
        a: std.mem.Allocator,
        batch: *const Batch,
        lookup: []const ?usize,
        i: u32,
    ) Error!bool {
        if (self.nodes.items[i].value != null) return false;
        const l = self.leafOf(i) orelse return true;
        if (l == .col) _ = try self.leaf(a, batch, lookup, i);
        return false;
    }

    /// The column of leaf `i`, as the tree evaluates a root that is one.
    fn leaf(
        self: *ExactPlan,
        a: std.mem.Allocator,
        batch: *const Batch,
        lookup: []const ?usize,
        i: usize,
    ) Error!Batch.Column {
        if (self.nodes.items[i].value) |v| return v;
        const v = switch (self.leafOf(i).?) {
            .col => |c| blk: {
                if (c.expr_type == .dec)
                    break :blk try exactColumn(batch.cols[lookup[c.col_idx] orelse return error.BadColumn]);
                break :blk try evalGroupKeyExpr(a, batch, lookup, .{ .col_ref = c });
            },
            .lit => |l| try evalGroupKeyExpr(a, batch, lookup, .{ .literal = l }),
        };
        self.nodes.items[i].value = v;
        return v;
    }

    /// Operand `i` of a node, read as an exact operand at `scale`: a literal as a scalar, anything else from the column
    /// already evaluated, with its rescale. `own` is the operand's own DECIMAL type.
    fn side(
        self: *ExactPlan,
        a: std.mem.Allocator,
        batch: *const Batch,
        lookup: []const ?usize,
        i: u32,
        own: ast.Dec,
        scale: u8,
    ) Error!DecSide {
        _ = lookup;
        const l = self.leafOf(i);
        if (l != null and l.? == .lit and l.?.lit != .null_) {
            const lit: ast.Expr = .{ .literal = l.?.lit };
            const one = try decColumnAt(a, try literalAsColumn(a, lit.literal, 1), lit, scale, null);
            return .{ .op = .{ .scalar = one.values[0] }, .nulls = null };
        }
        const unsigned_32 = l != null and l.? == .col and l.?.col.unsigned_32;
        return decOperandOf(a, self.nodes.items[i].value.?, own, unsigned_32, false, scale, batch.sel);
    }
};

/// A decoded DECIMAL column's exact values under its null layout, in the lane of the width they were decoded at
/// (`.i32`, `.i64` or `.i128`, borrowed); refused, not approximated, when it has none.
pub fn exactColumn(col: Batch.Column) Error!Batch.Column {
    switch (col) {
        .i128 => return col,
        inline .f64, .i32, .i64 => |c, physical_tag| {
            if (c.max_rep > 0) return error.NestedNotSupported;
            const u = c.unscaled orelse
                return if (physical_tag == .f64) error.DecimalUnavailable else error.TypeMismatch;
            return switch (u) {
                inline else => |vals, tag| @unionInit(Batch.Column, @tagName(tag), .{
                    .values = vals,
                    .def_levels = c.def_levels,
                    .max_def = c.max_def,
                    .has_nulls = c.has_nulls,
                }),
            };
        },
        else => return error.TypeMismatch,
    }
}

/// `exactColumn` widened to i128 (a copy unless it already is).
pub fn unscaledView(arena: std.mem.Allocator, col: Batch.Column) Error!ColumnT(i128) {
    switch (try exactColumn(col)) {
        .i128 => |c| return c,
        inline .i32, .i64 => |c| {
            const out = try arena.alloc(i128, c.values.len);
            for (c.values, out) |v, *o| o.* = v;
            return .{ .values = out, .def_levels = c.def_levels, .max_def = c.max_def, .has_nulls = c.has_nulls };
        },
        else => unreachable,
    }
}

/// `e`'s exact values (`col`, as evaluated) as unscaled integers at `scale`, which is at least `e`'s own: an integer
/// widens, a DECIMAL at a smaller scale multiplies up. Null layout kept; a null slot holds whatever the decoder left,
/// so it is never multiplied (it must not fail the row group). Errors rather than wraps past i128.
fn decColumnAt(
    arena: std.mem.Allocator,
    col: Batch.Column,
    e: ast.Expr,
    scale: u8,
    /// Rows outside it are not checked (see `Batch.sel`).
    sel: ?*const selection.SelectionVector,
) Error!ColumnT(i128) {
    const own = e.decSpec() orelse return error.TypeMismatch;
    return decColumnOf(arena, col, own, e == .col_ref and e.col_ref.unsigned_32, e.isInt128(), scale, sel);
}

/// `decColumnAt` of a column whose expression has the DECIMAL type `own`; `unsigned_32` is a 32-bit column annotated
/// unsigned, which widens by zero extension. When `check_38` is set (an INT128 operand entering DECIMAL arithmetic),
/// values must fit DECIMAL(38, scale), catching 39-digit integers and rescaling overflows even when i128 fits.
fn decColumnOf(
    arena: std.mem.Allocator,
    col: Batch.Column,
    own: ast.Dec,
    unsigned_32: bool,
    check_38: bool,
    scale: u8,
    sel: ?*const selection.SelectionVector,
) Error!ColumnT(i128) {
    std.debug.assert(scale >= own.scale);
    const factor = ast.pow10(scale - own.scale);
    switch (col) {
        .i128 => |c| {
            if (factor == 1) {
                if (check_38) {
                    const dec_bound: u128 = @intCast(ast.pow10(ast.Dec.max_precision));
                    for (c.values, 0..) |v, i| {
                        if (@abs(v) >= dec_bound) {
                            if ((c.def_levels != null and rowIsNull(col, i)) or (sel != null and !sel.?.isActive(i))) continue;
                            return error.DecimalOverflow;
                        }
                    }
                }
                return c;
            }
            const out = try arena.alloc(i128, c.values.len);
            // |v| <= limit multiplies without leaving i128 (or DECIMAL(38) when `check_38` is set).
            const max_unscaled: i128 = if (check_38) ast.pow10(ast.Dec.max_precision) - 1 else std.math.maxInt(i128);
            const limit = @divTrunc(max_unscaled, factor);
            for (c.values, out, 0..) |v, *o, i| {
                if (v > limit or v < -limit) {
                    if ((c.def_levels != null and rowIsNull(col, i)) or (sel != null and !sel.?.isActive(i))) {
                        o.* = 0;
                        continue;
                    }
                    return error.DecimalOverflow;
                }
                o.* = v * factor;
            }
            return .{ .values = out, .def_levels = c.def_levels, .max_def = c.max_def, .has_nulls = c.has_nulls };
        },
        inline .i32, .i64, .boolean => |c| {
            const out = try arena.alloc(i128, c.values.len);
            if (factor > ast.pow10(19)) {
                // Only a target scale past 19 gets here, where a 64-bit value times the factor can leave i128.
                for (c.values, out, 0..) |v, *o, i| {
                    if ((c.def_levels != null and rowIsNull(col, i)) or (sel != null and !sel.?.isActive(i))) {
                        o.* = 0;
                        continue;
                    }
                    o.* = std.math.mul(i128, widenInt(v, unsigned_32), factor) catch return error.DecimalOverflow;
                }
            } else for (c.values, out) |v, *o| {
                // |v| < 2^64 and factor <= 10^19: the product stays under 2^127.
                o.* = widenInt(v, unsigned_32) * factor;
            }
            return .{ .values = out, .def_levels = c.def_levels, .max_def = c.max_def, .has_nulls = c.has_nulls };
        },
        else => return error.TypeMismatch,
    }
}

inline fn widenInt(v: anytype, unsigned_32: bool) i128 {
    return switch (@TypeOf(v)) {
        bool => @intFromBool(v),
        i32 => if (unsigned_32) @as(u32, @bitCast(v)) else v,
        else => v,
    };
}

/// One side of an exact binop, read in place: a literal as a scalar, a 64-bit lane (a decoded INT64 decimal, an
/// integer expression) with its rescale folded into the read, and anything else as unscaled i128 at the target scale.
const DecOperand = union(enum) {
    scalar: i128,
    /// Unscaled values that need no rescale.
    i64: []const i64,
    /// Values times `factor` (at most 10^19, so a 64-bit value times it stays inside i128).
    i64s: struct { v: []const i64, factor: i128 },
    i128: []const i128,
};

/// An exact operand and its null layout.
const DecSide = struct { op: DecOperand, nulls: ?Batch.Column };

/// `e` as an exact operand at `scale`, and its null layout.
fn decOperandCached(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    e: ast.Expr,
    scale: u8,
    plan: ?*ExactPlan,
) Error!DecSide {
    // A NULL is not a scalar: it reads as the column of one null row, which carries the null layout.
    if (e == .literal and e.literal != .null_) {
        const one = try decColumnAt(arena, try literalAsColumn(arena, e.literal, 1), e, scale, null);
        return .{ .op = .{ .scalar = one.values[0] }, .nulls = null };
    }
    // A DECIMAL column is read from the decoder's integers, a DECIMAL binop at its narrowest lane; anything else is
    // evaluated first.
    var raw: Batch.Column = undefined;
    if (plan) |p| {
        raw = try p.operand(arena, batch, column_lookup, e);
    } else if (e == .col_ref and e.typeOf() == .dec) {
        const col = batch.cols[column_lookup[e.col_ref.col_idx] orelse return error.BadColumn];
        raw = try exactColumn(col);
    } else if (e == .binop and e.binop.result_type == .dec) {
        raw = try decBinOpLane(arena, batch, column_lookup, e.binop);
    } else {
        raw = try evalGroupKeyExpr(arena, batch, column_lookup, e);
    }
    return decOperandOf(arena, raw, e.decSpec().?, e == .col_ref and e.col_ref.unsigned_32, e.isInt128(), scale, batch.sel);
}

/// The exact operand of the column `raw` an expression of DECIMAL type `own` evaluated to, at `scale`.
fn decOperandOf(
    arena: std.mem.Allocator,
    raw: Batch.Column,
    own: ast.Dec,
    unsigned_32: bool,
    check_38: bool,
    scale: u8,
    sel: ?*const selection.SelectionVector,
) Error!DecSide {
    const nulls: ?Batch.Column = if (columnHasNullRows(raw)) raw else null;
    const factor = ast.pow10(scale - own.scale);
    if (raw == .i64 and !unsigned_32) {
        if (factor == 1) return .{ .op = .{ .i64 = raw.i64.values }, .nulls = nulls };
        if (factor <= ast.pow10(19)) {
            return .{ .op = .{ .i64s = .{ .v = raw.i64.values, .factor = factor } }, .nulls = nulls };
        }
    }
    return .{ .op = .{ .i128 = (try decColumnOf(arena, raw, own, unsigned_32, check_38, scale, sel)).values }, .nulls = nulls };
}

/// Whether some row of `col` is null. An OPTIONAL column with no nulls has levels but none below max, and not every
/// builder of a column sets `has_nulls`, so the levels decide.
fn columnHasNullRows(col: Batch.Column) bool {
    return switch (col) {
        inline else => |c| if (c.def_levels) |dl| for (dl) |d| {
            if (d < c.max_def) break true;
        } else false else false,
    };
}

/// `b` (a DECIMAL or INT128 `+`, `-`, `*`, `//`, `%`) over the batch, in the i128 lane every exact expression result takes.
fn decBinOp(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    b: ast.BinOp,
) Error!ColumnT(i128) {
    if (b.dec == null) return int128BinOp(arena, batch, column_lookup, b);
    switch (try decBinOpLane(arena, batch, column_lookup, b)) {
        .i128 => |c| return c,
        .i64 => |c| {
            const out = try arena.alloc(i128, c.values.len);
            for (c.values, out) |v, *o| o.* = v;
            return .{ .values = out, .def_levels = c.def_levels, .max_def = c.max_def, .has_nulls = c.has_nulls };
        },
        else => unreachable,
    }
}

fn widenToI128(arena: std.mem.Allocator, col: Batch.Column, e: ast.Expr) Error!ColumnT(i128) {
    const unsigned_64 = e == .col_ref and e.col_ref.unsigned_64;
    const unsigned_32 = e == .col_ref and e.col_ref.unsigned_32;
    return switch (col) {
        .i128 => |c| c,
        .i64 => |c| blk: {
            const out = try arena.alloc(i128, c.values.len);
            for (c.values, out) |v, *o| o.* = if (unsigned_64) @as(u64, @bitCast(v)) else v;
            break :blk .{ .values = out, .def_levels = c.def_levels, .max_def = c.max_def, .has_nulls = c.has_nulls };
        },
        .i32 => |c| blk: {
            const out = try arena.alloc(i128, c.values.len);
            for (c.values, out) |v, *o| o.* = if (unsigned_32) @as(u32, @bitCast(v)) else v;
            break :blk .{ .values = out, .def_levels = c.def_levels, .max_def = c.max_def, .has_nulls = c.has_nulls };
        },
        .boolean => |c| blk: {
            const out = try arena.alloc(i128, c.values.len);
            for (c.values, out) |v, *o| o.* = @intFromBool(v);
            break :blk .{ .values = out, .def_levels = c.def_levels, .max_def = c.max_def, .has_nulls = c.has_nulls };
        },
        else => error.TypeMismatch,
    };
}

/// Checked 128-bit integer arithmetic (`+`, `-`, `*`, `//`, `%`) for HUGEINT operands, without DECIMAL's 38-digit cap.
fn int128BinOp(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    b: ast.BinOp,
) Error!ColumnT(i128) {
    const l_raw = try evalGroupKeyExpr(arena, batch, column_lookup, b.left.*);
    const r_raw = try evalGroupKeyExpr(arena, batch, column_lookup, b.right.*);
    const l_col = try widenToI128(arena, l_raw, b.left.*);
    const r_col = try widenToI128(arena, r_raw, b.right.*);
    const n = batch.num_rows;
    const out = try arena.alloc(i128, n);
    const l_wrap: Batch.Column = .{ .i128 = l_col };
    const r_wrap: Batch.Column = .{ .i128 = r_col };
    const needs_nulls = colHasNulls(l_wrap) or colHasNulls(r_wrap);
    const def_out: ?[]u32 = if (needs_nulls) try arena.alloc(u32, n) else null;
    const consumed: Consumed = .{ .sel = batch.sel };
    var any_null = false;
    for (l_col.values, r_col.values, out, 0..) |lv, rv, *o, i| {
        if (rowIsNull(l_wrap, i) or rowIsNull(r_wrap, i)) {
            if (def_out) |dl| dl[i] = 0;
            o.* = 0;
            any_null = true;
            continue;
        }
        if (def_out) |dl| dl[i] = 1;
        o.* = applyScalarKernel(i128, b.op, lv, rv) catch |err| if (consumed.has(i)) return err else 0;
    }
    return .{
        .values = out,
        .def_levels = def_out,
        .max_def = if (needs_nulls) 1 else 0,
        .has_nulls = any_null,
    };
}

/// `b` over the batch, at the narrowest lane its type allows: a result of at most 18 digits in `.i64`, which an
/// enclosing operation then reads without widening. A sum or difference brings both sides to the result scale first;
/// a product multiplies the operands as they are, its scale being their scales' sum. Each result must stay under
/// 10^precision, so a value too wide for the type is an error, not a wrap. A row null on either side is null, and is
/// never computed: its slots hold whatever the decoder left.
fn decBinOpLane(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    b: ast.BinOp,
) Error!Batch.Column {
    return decBinOpLaneCached(arena, batch, column_lookup, b, null);
}

fn decBinOpLaneCached(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    b: ast.BinOp,
    plan: ?*ExactPlan,
) Error!Batch.Column {
    if (b.dec == null) return .{ .i128 = try int128BinOp(arena, batch, column_lookup, b) };
    if (b.op == .mod) return decModLane(arena, batch, column_lookup, b);
    const spec = b.dec.?;
    const lhs_scale, const rhs_scale = switch (b.op) {
        .add, .sub => .{ spec.scale, spec.scale },
        .mul => .{ b.left.decSpec().?.scale, b.right.decSpec().?.scale },
        .div, .mod, .intdiv, .concat, .neg => unreachable,
    };
    const l = try decOperandCached(arena, batch, column_lookup, b.left.*, lhs_scale, plan);
    const r = try decOperandCached(arena, batch, column_lookup, b.right.*, rhs_scale, plan);
    return decCombine(arena, batch, b.op, spec, b.left.decSpec().?, b.right.decSpec().?, l, r, plan != null);
}

/// A DECIMAL `+`, `-` or `*` of exact operands `l` and `r` of types `ls` and `rs`, at its result type `spec`: the lane
/// kernels, with the operand and result bounds. `planned` is a plan's evaluation, which retries a failed checked 64-bit
/// lane on the wide kernel.
fn decCombine(
    arena: std.mem.Allocator,
    batch: *const Batch,
    op_kind: ast.Op,
    spec: ast.Dec,
    lspec: ast.Dec,
    rspec: ast.Dec,
    l: DecSide,
    r: DecSide,
    planned: bool,
) Error!Batch.Column {
    const n = batch.num_rows;
    const bound: u128 = @intCast(spec.bound());
    // `+` and `-` first bring both sides to their common type, as the SQL engines cast them: a value that does not
    // fit it (an integer 1 against DECIMAL(38,38), 10^37 against a scale-1 operand) is an error there, so here too.
    // A product takes its operands as they are.
    // Below the 38-digit cap the common type holds every value either side's type can, so only a capped one checks.
    const operand_bound: u128 = switch (op_kind) {
        .add, .sub => blk: {
            const digits = @as(u16, @max(lspec.precision - lspec.scale, rspec.precision - rspec.scale)) +
                @max(lspec.scale, rspec.scale);
            break :blk if (digits <= ast.Dec.max_precision)
                std.math.maxInt(u128)
            else
                @intCast(ast.Dec.common(lspec, rspec).bound());
        },
        else => std.math.maxInt(u128),
    };
    const def: ?[]u32 = if (l.nulls != null or r.nulls != null) try arena.alloc(u32, n) else null;
    if (def) |d| for (d, 0..) |*dv, i| {
        const is_null = (l.nulls != null and rowIsNull(l.nulls.?, i)) or (r.nulls != null and rowIsNull(r.nulls.?, i));
        dv.* = @intFromBool(!is_null);
    };
    // A physical int64 result also fits every logical precision above 18. A failed checked lane retries the
    // canonical wide kernel before any root reaches an aggregate; NULL and inactive overflow remain non-errors.
    if (planned and spec.precision > 18) {
        switch (op_kind) {
            inline .add, .sub, .mul => |op| switch (l.op) {
                inline .scalar, .i64 => |lv, lt| switch (r.op) {
                    inline .scalar, .i64 => |rv, rt| {
                        const ls = if (lt == .scalar) std.math.cast(i64, lv) else @as(?i64, 0);
                        const rs = if (rt == .scalar) std.math.cast(i64, rv) else @as(?i64, 0);
                        if (ls != null and rs != null) {
                            const out = try arena.alloc(i64, n);
                            if (decChecked64(op, lt, rt, lv, rv, out, def, operand_bound, batch.sel)) {
                                return .{ .i64 = .{
                                    .values = out,
                                    .def_levels = def,
                                    .max_def = if (def != null) 1 else 0,
                                    .has_nulls = def != null,
                                } };
                            }
                            arena.free(out);
                        }
                    },
                    else => {},
                },
                else => {},
            },
            else => unreachable,
        }
    }
    // Under 10^18 every value fits i64, which the bound check enforces.
    const narrow = spec.precision <= 18;
    switch (op_kind) {
        inline .add, .sub, .mul => |op| switch (l.op) {
            inline else => |lv, lt| switch (r.op) {
                inline else => |rv, rt| inline for (.{ i64, i128 }) |Out| if ((Out == i64) == narrow) {
                    const out = try arena.alloc(Out, n);
                    if (def) |d|
                        try decKernel(op, lt, rt, true, lv, rv, out, d, bound, operand_bound, batch.sel)
                    else
                        try decKernel(op, lt, rt, false, lv, rv, out, &.{}, bound, operand_bound, batch.sel);
                    const col: ColumnT(Out) = if (def) |d|
                        .{ .values = out, .def_levels = d, .max_def = 1, .has_nulls = true }
                    else
                        .{ .values = out };
                    return if (Out == i64) .{ .i64 = col } else .{ .i128 = col };
                },
            },
        },
        .div, .mod, .intdiv, .concat, .neg => unreachable,
    }
    unreachable;
}

/// `l % r` of exact operands: both at the result's scale (the larger of theirs), then the remainder of the unscaled
/// integers, with the sign of the dividend, as DuckDB's. A zero divisor is an error in a row that is read and not NULL;
/// a NULL on either side is NULL, never computed. The remainder is smaller than the divisor, so it fits the type.
fn decModLane(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    b: ast.BinOp,
) Error!Batch.Column {
    const scale = b.dec.?.scale;
    const l = try decRows(arena, batch, column_lookup, b.left.*, scale);
    const r = try decRows(arena, batch, column_lookup, b.right.*, scale);
    const n = batch.num_rows;
    const out = try arena.alloc(i128, n);
    const def: ?[]u32 = if (l.nulls != null or r.nulls != null) try arena.alloc(u32, n) else null;
    for (out, l.v, r.v, 0..) |*o, x, y, i| {
        const is_null = (l.nulls != null and rowIsNull(l.nulls.?, i)) or (r.nulls != null and rowIsNull(r.nulls.?, i));
        if (def) |d| d[i] = @intFromBool(!is_null);
        if (is_null or y == 0) {
            o.* = 0;
            if (!is_null and (batch.sel == null or batch.sel.?.isActive(i))) return error.DivisionByZero;
            continue;
        }
        o.* = @rem(x, y);
    }
    return .{ .i128 = .{ .values = out, .def_levels = def, .max_def = if (def != null) 1 else 0, .has_nulls = def != null } };
}

fn decChecked64(
    comptime op: ast.Op,
    comptime lt: std.meta.Tag(DecOperand),
    comptime rt: std.meta.Tag(DecOperand),
    l: anytype,
    r: anytype,
    out: []i64,
    def: ?[]const u32,
    operand_bound: u128,
    sel: ?*const selection.SelectionVector,
) bool {
    for (out, 0..) |*v, i| {
        if (def != null and def.?[i] == 0) {
            v.* = 0;
            continue;
        }
        const x: i64 = if (lt == .scalar) @intCast(l) else l[i];
        const y: i64 = if (rt == .scalar) @intCast(r) else r[i];
        const result = switch (op) {
            .add => @addWithOverflow(x, y),
            .sub => @subWithOverflow(x, y),
            .mul => @mulWithOverflow(x, y),
            else => comptime unreachable,
        };
        if (result[1] != 0 or (op != .mul and (@as(u128, @abs(x)) >= operand_bound or
            @as(u128, @abs(y)) >= operand_bound)))
        {
            if (sel != null and !sel.?.isActive(i)) {
                v.* = 0;
                continue;
            }
            return false;
        }
        v.* = result[0];
    }
    return true;
}

/// Row `i` of an operand, unscaled at the binop's scale.
inline fn decAt(comptime tag: std.meta.Tag(DecOperand), op: anytype, i: usize) i128 {
    return switch (tag) {
        .scalar => op,
        .i64 => op[i],
        .i64s => @as(i128, op.v[i]) * op.factor,
        .i128 => op[i],
    };
}

fn decKernel(
    comptime op: ast.Op,
    comptime lt: std.meta.Tag(DecOperand),
    comptime rt: std.meta.Tag(DecOperand),
    comptime nullable: bool,
    l: anytype,
    r: anytype,
    out: anytype,
    def: []const u32,
    bound: u128,
    operand_bound: u128,
    sel: ?*const selection.SelectionVector,
) Error!void {
    for (out, 0..) |*o, i| {
        if (nullable and def[i] == 0) {
            o.* = 0;
            continue;
        }
        const v: ?i128 = switch (op) {
            inline .add, .sub => |aop| blk: {
                const x = decAt(lt, l, i);
                const y = decAt(rt, r, i);
                if (@abs(x) >= operand_bound or @abs(y) >= operand_bound) break :blk null;
                break :blk (if (aop == .add) std.math.add(i128, x, y) else std.math.sub(i128, x, y)) catch null;
            },
            // Two unscaled 64-bit values multiply wide, which cannot overflow.
            .mul => if (lt == .i64 and rt == .i64)
                std.math.mulWide(i64, l[i], r[i])
            else
                mulExact(decAt(lt, l, i), decAt(rt, r, i)) catch null,
            else => comptime unreachable,
        };
        if (v == null or @abs(v.?) >= bound) {
            // Only a row the filter keeps is an error; the selection is read on this path alone.
            if (sel != null and !sel.?.isActive(i)) {
                o.* = 0;
                continue;
            }
            return error.DecimalOverflow;
        }
        o.* = @intCast(v.?);
    }
}

/// Operands that fit 64 bits take one widening multiply, which cannot overflow; only wider ones pay for the checked
/// 128-bit product.
inline fn mulExact(x: i128, y: i128) error{Overflow}!i128 {
    if (std.math.cast(i64, x)) |x64| if (std.math.cast(i64, y)) |y64| return std.math.mulWide(i64, x64, y64);
    return std.math.mul(i128, x, y);
}

/// Exact values of `e` (unscaled) as doubles: each converted once, the way decode converts a decimal column.
fn decToF64(arena: std.mem.Allocator, values: []const i128, e: ast.Expr) Error![]f64 {
    const out = try arena.alloc(f64, values.len);
    if (e.isInt128()) {
        for (values, out) |v, *o| o.* = @floatFromInt(v);
        return out;
    }
    const scale = (e.decSpec() orelse return error.TypeMismatch).scale;
    for (values, out) |v, *o| o.* = ast.decimalToDouble(v, scale);
    return out;
}

/// String concat kernel: produces `[a[i] ++ b[i]]` for each row. One
/// arena allocation per row's joined bytes; the outer slice is a single
/// allocation. Could be folded later by sharing a bump-pointer in a
/// shared backing buffer if profiling shows the per-row malloc hurts.
fn concatKernel(
    arena: std.mem.Allocator,
    a: []const []const u8,
    b: []const []const u8,
) Error![]const []const u8 {
    std.debug.assert(a.len == b.len);
    const out = try arena.alloc([]const u8, a.len);
    for (a, b, 0..) |x, y, i| {
        const buf = try arena.alloc(u8, x.len + y.len);
        @memcpy(buf[0..x.len], x);
        @memcpy(buf[x.len..], y);
        out[i] = buf;
    }
    return out;
}

/// `coalesce(arg1, arg2, ..., default)` — return the first non-null
/// value per row. First-slice scope: only `coalesce(<col_ref>, <literal>)`.
/// Multi-arg with non-literal trailing fallbacks lands when we have
/// a real workload that needs it.
///
/// Semantics:
///   - Walk the column's def_levels per row.
///   - def_level == max_def → row is present → output = col.values[i]
///   - def_level <  max_def → row is null → output = literal default
/// Output column is REQUIRED (no nulls).
fn evalCall(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    c: ast.Call,
) Error!Batch.Column {
    switch (c.func) {
        .coalesce => return evalCoalesce(arena, batch, column_lookup, c.args, c.result_type, c.dec),
        .strlen => return evalStrlen(arena, batch, column_lookup, c.args[0].*),
        .make_date => return if (c.args.len == 3) evalMakeDate3(arena, batch, column_lookup, c) else evalTemporal(arena, batch, column_lookup, c),
        .epoch_ms, .make_timestamp, .date_trunc, .date_part => return evalTemporal(arena, batch, column_lookup, c),
        .widen_timestamp_ns => {
            const arg = c.args[0].*;
            const col = (try evalGroupKeyExpr(arena, batch, column_lookup, arg)).i64;
            const factor: i128 = switch (arg.temporal().?) {
                .date => ns_per_day,
                .ts_ms => std.time.ns_per_ms,
                .ts_us => std.time.ns_per_us,
                .ts_ns => 1,
                .time_ms, .time_us, .time_ns => return error.TypeMismatch,
            };
            const out = try arena.alloc(i128, col.values.len);
            for (col.values, out) |v, *o| o.* = @as(i128, v) * factor;
            return .{ .i128 = .{ .values = out, .def_levels = col.def_levels, .max_def = col.max_def, .has_nulls = col.has_nulls } };
        },
        .store_timestamp_ns, .epoch, .to_epoch_ms, .to_epoch_us, .to_epoch_ns => return evalEpoch(arena, batch, column_lookup, c),
        .date_diff => return evalDateDiff(arena, batch, column_lookup, c),
        .strftime => return evalStrftime(arena, batch, column_lookup, c),
        .regexp_replace => return evalRegexpReplace(arena, batch, column_lookup, c, false),
        .cast_text => return evalCastText(arena, batch, column_lookup, c.args[0].*, c.lenient),
        .decode => return evalDecode(arena, batch, column_lookup, c.args[0].*),
        .abs => return evalAbs(arena, batch, column_lookup, c),
        .length => return evalLength(arena, batch, column_lookup, c.args[0].*),
        .substring, .left, .right, .upper, .lower, .trim, .ltrim, .rtrim, .replace, .lpad, .rpad, .split_part, .regexp_extract, .repeat => return evalStringFn(arena, batch, column_lookup, c),
        .ascii => return evalAscii(arena, batch, column_lookup, c.args[0].*),
        .chr => return evalChr(arena, batch, column_lookup, c.args[0].*),
        .cast_i8, .cast_i16, .cast_i32, .cast_i64, .cast_double, .cast_dec, .cast_date, .cast_timestamp, .cast_bool => return evalCast(arena, batch, column_lookup, c),
        .floor, .ceil, .sqrt, .round, .trunc => return evalMath(arena, batch, column_lookup, c),
        .math => return evalMathFn(arena, batch, column_lookup, c),
        .str_test, .regexp_matches => return evalStringTest(arena, batch, column_lookup, c),
        .strpos => return evalStrpos(arena, batch, column_lookup, c),
        .concat_ws => return evalConcatWs(arena, batch, column_lookup, c),
        .date_name, .last_day => return evalDateName(arena, batch, column_lookup, c),
        .sign => return evalSign(arena, batch, column_lookup, c),
        .least, .greatest => return evalLeastGreatest(arena, batch, column_lookup, c),
    }
}

/// The text of a string argument as the batch holds it: a bare column as decoded (codes and all), anything else
/// evaluated first.
fn stringArgument(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, arg: ast.Expr) Error!struct { col: Batch.Column, s: ColumnT([]const u8) } {
    const col = if (arg == .col_ref)
        batch.cols[column_lookup[arg.col_ref.col_idx] orelse return error.BadColumn]
    else
        try evalGroupKeyExpr(arena, batch, column_lookup, arg);
    const s = switch (col) {
        .string => |v| v,
        else => return error.TypeMismatch,
    };
    if (s.max_rep > 0) return error.NestedNotSupported;
    // A column decoded to lengths alone (for `= ''`) has no texts to work on.
    if (s.codes == null and s.values.len != s.rowCount()) return error.LengthsOnlyColumn;
    return .{ .col = col, .s = s };
}

/// Characters of `text`: its UTF-8 code points (a continuation byte starts none).
pub fn charCount(text: []const u8) usize {
    var n: usize = 0;
    for (text) |b| n += @intFromBool(b & 0xC0 != 0x80);
    return n;
}

/// The byte offset where character `k` (0-based) starts; the length for `k` at or past the end.
fn charOffset(text: []const u8, k: usize) usize {
    if (k == 0) return 0;
    var seen: usize = 0;
    for (text, 0..) |b, i| {
        if (b & 0xC0 != 0x80) {
            if (seen == k) return i;
            seen += 1;
        }
    }
    return text.len;
}

/// Characters `lo..hi` (1-based, inclusive, already clipped to the text) of `text`.
fn charRange(text: []const u8, n: usize, lo: i128, hi: i128) []const u8 {
    const first = @max(lo, 1);
    const last = @min(hi, @as(i128, @intCast(n)));
    if (first > last) return "";
    return text[charOffset(text, @intCast(first - 1))..charOffset(text, @intCast(last))];
}

/// Characters `skip..skip+take` (0-based) without scanning past the slice; matches `charCount` + `charRange`.
fn charRangeFromStart(text: []const u8, skip: usize, take: usize) []const u8 {
    if (take == 0 or skip >= text.len) return "";
    const end = skip +| take;
    const end_lim = @min(text.len, end);
    var non_ascii: u8 = 0;
    for (text[0..end_lim]) |b| non_ascii |= b;
    if (non_ascii < 0x80 and (end_lim == text.len or text[end_lim] & 0xC0 != 0x80)) return text[skip..end_lim];
    var seen: usize = 0;
    var start_byte: ?usize = null;
    for (text, 0..) |b, i| {
        if (b & 0xC0 != 0x80) {
            if (seen == skip) start_byte = if (skip == 0) 0 else i;
            if (seen == end) return text[start_byte.?..i];
            seen += 1;
        }
    }
    return if (start_byte) |sb| text[sb..] else "";
}

/// A mapped text: a slice of the input, or `bytes[start..end]` of the buffer results are built in (an offset, as the
/// buffer moves while it grows).
const Mapped = union(enum) { text: []const u8, built: [2]usize };

fn appendMapped(bytes: *std.ArrayList(u8), arena: std.mem.Allocator, parts: []const []const u8) Error!Mapped {
    const start = bytes.items.len;
    for (parts) |p| try bytes.appendSlice(arena, p);
    return .{ .built = .{ start, bytes.items.len } };
}

/// Whether `cp` is one of the space separators (Unicode category Zs) above U+00A0, the characters DuckDB's `trim` strips
/// beside U+0020 and U+00A0. Found by asking DuckDB 2.0.0 about every code point: a tab, a line break, NEL and the
/// zero-width spaces stay.
fn isWideSpace(cp: u21) bool {
    return switch (cp) {
        0x1680, 0x2000...0x200A, 0x202F, 0x205F, 0x3000 => true,
        else => false,
    };
}

/// The byte length of the space that opens `s`, 0 if it does not open with one.
fn spaceAtStart(s: []const u8) usize {
    if (s.len == 0) return 0;
    if (s[0] == ' ') return 1;
    if (s.len >= 2 and s[0] == 0xC2 and s[1] == 0xA0) return 2;
    if (s.len >= 3 and s[0] >= 0xE1 and s[0] <= 0xE3) {
        const cp = std.unicode.utf8Decode(s[0..3]) catch return 0;
        if (isWideSpace(cp)) return 3;
    }
    return 0;
}

/// The byte length of the space that closes `s`, 0 if it does not close with one. A three-byte space starts with a lead
/// byte, which no continuation byte of another character can be.
fn spaceAtEnd(s: []const u8) usize {
    if (s.len == 0) return 0;
    if (s[s.len - 1] == ' ') return 1;
    if (s.len >= 2 and s[s.len - 2] == 0xC2 and s[s.len - 1] == 0xA0) return 2;
    if (s.len >= 3 and s[s.len - 3] >= 0xE1 and s[s.len - 3] <= 0xE3) {
        const cp = std.unicode.utf8Decode(s[s.len - 3 ..]) catch return 0;
        if (isWideSpace(cp)) return 3;
    }
    return 0;
}

/// Map ASCII and Unicode case one code point to one (`upper` / `lower`). Specializing on `to_upper` keeps the
/// per-byte loop branch-free on function tag (avoiding layout-sensitive taken-branch penalties), and scanning an
/// unchanged ASCII prefix returns the original slice without touching `bytes`.
fn mapCase(comptime to_upper: bool, arena: std.mem.Allocator, bytes: *std.ArrayList(u8), text: []const u8) Error!Mapped {
    var at: usize = 0;
    while (at < text.len) : (at += 1) {
        const b = text[at];
        if (b >= 0x80) break;
        if (comptime to_upper) {
            if (b >= 'a' and b <= 'z') break;
        } else {
            if (b >= 'A' and b <= 'Z') break;
        }
    }
    if (at == text.len) return .{ .text = text };
    const start = bytes.items.len;
    try bytes.ensureUnusedCapacity(arena, text.len);
    const out = bytes.allocatedSlice()[start .. start + text.len];
    @memcpy(out[0..at], text[0..at]);
    // Pure ASCII fast path: 1 byte in -> 1 byte out, zero per-byte capacity checks or branch on function tag.
    var changed = text[at] < 0x80;
    while (at < text.len) : (at += 1) {
        const b = text[at];
        if (b >= 0x80) break;
        out[at] = if (comptime to_upper) std.ascii.toUpper(b) else std.ascii.toLower(b);
    }
    bytes.items.len = start + at;
    if (at == text.len) return .{ .built = .{ start, bytes.items.len } };
    while (at < text.len) {
        const b = text[at];
        if (b < 0x80) {
            const m = if (comptime to_upper) std.ascii.toUpper(b) else std.ascii.toLower(b);
            changed = changed or m != b;
            try bytes.append(arena, m);
            at += 1;
            continue;
        }
        const n = std.unicode.utf8ByteSequenceLength(b) catch 1;
        const cp = if (n > 1 and at + n <= text.len) std.unicode.utf8Decode(text[at..][0..n]) catch null else null;
        const mapped = if (cp) |x| (if (comptime to_upper) case_map.upper(x) else case_map.lower(x)) else null;
        if (mapped) |m| {
            var buf: [4]u8 = undefined;
            const len = std.unicode.utf8Encode(@intCast(m), &buf) catch unreachable;
            changed = changed or m != cp.?;
            try bytes.appendSlice(arena, buf[0..len]);
            at += n;
        } else {
            // Bytes that are no UTF-8 code point pass through as they are.
            try bytes.append(arena, b);
            at += 1;
        }
    }
    if (!changed) {
        bytes.shrinkRetainingCapacity(start);
        return .{ .text = text };
    }
    return .{ .built = .{ start, bytes.items.len } };
}

/// One text through a string function; `bytes` holds what is built. Characters are code points, positions 1-based.
fn applyStringFn(arena: std.mem.Allocator, bytes: *std.ArrayList(u8), scratch: *regex.Scratch, c: ast.Call, text: []const u8) Error!Mapped {
    const int = struct {
        fn at(call: ast.Call, k: usize) i128 {
            return call.args[k].literal.i64;
        }
    }.at;
    switch (c.func) {
        .substring => {
            const start = int(c, 1);
            if (c.args.len == 3 and start > 0) {
                const len = int(c, 2);
                if (len >= 0) {
                    const skip = std.math.cast(usize, start - 1) orelse return .{ .text = "" };
                    const take: usize = @intCast(@min(len, @as(i128, @intCast(text.len))));
                    return .{ .text = charRangeFromStart(text, skip, take) };
                }
            }
            const n: i128 = @intCast(charCount(text));
            const pos: i128 = if (start > 0) start else if (start < 0) n + start + 1 else 0;
            var lo = pos;
            var hi = n;
            if (c.args.len == 3) {
                const len = int(c, 2);
                if (len >= 0) {
                    hi = pos + len - 1;
                } else {
                    lo = pos + len;
                    hi = pos - 1;
                }
            }
            return .{ .text = charRange(text, @intCast(n), lo, hi) };
        },
        .left, .right => {
            const n: i128 = @intCast(charCount(text));
            const k = int(c, 1);
            return .{ .text = switch (c.func) {
                .left => charRange(text, @intCast(n), 1, if (k >= 0) k else n + k),
                else => charRange(text, @intCast(n), if (k >= 0) n - k + 1 else -k + 1, n),
            } };
        },
        .upper => return mapCase(true, arena, bytes, text),
        .lower => return mapCase(false, arena, bytes, text),
        .trim, .ltrim, .rtrim => {
            var lo: usize = 0;
            var hi: usize = text.len;
            if (c.func != .rtrim) while (lo < hi) {
                const n = spaceAtStart(text[lo..hi]);
                if (n == 0) break;
                lo += n;
            };
            if (c.func != .ltrim) while (hi > lo) {
                const n = spaceAtEnd(text[lo..hi]);
                if (n == 0) break;
                hi -= n;
            };
            return .{ .text = text[lo..hi] };
        },
        .replace => {
            const from = c.args[1].literal.str;
            const to = c.args[2].literal.str;
            if (from.len == 0 or std.mem.indexOf(u8, text, from) == null) return .{ .text = text };
            const start = bytes.items.len;
            var at: usize = 0;
            while (std.mem.indexOfPos(u8, text, at, from)) |hit| {
                try bytes.appendSlice(arena, text[at..hit]);
                try bytes.appendSlice(arena, to);
                at = hit + from.len;
            }
            try bytes.appendSlice(arena, text[at..]);
            return .{ .built = .{ start, bytes.items.len } };
        },
        .lpad, .rpad => {
            const want = int(c, 1);
            if (want <= 0) return .{ .text = "" };
            const n = charCount(text);
            if (n >= want) return .{ .text = charRange(text, n, 1, want) };
            const pad = c.args[2].literal.str;
            const pad_chars = charCount(pad);
            if (pad_chars == 0) return error.InsufficientPadding;
            const need: usize = @intCast(want - @as(i128, @intCast(n)));
            const start = bytes.items.len;
            if (c.func == .rpad) try bytes.appendSlice(arena, text);
            var left_over = need;
            while (left_over > 0) {
                const take = @min(left_over, pad_chars);
                try bytes.appendSlice(arena, charRange(pad, pad_chars, 1, @intCast(take)));
                left_over -= take;
            }
            if (c.func == .lpad) try bytes.appendSlice(arena, text);
            return .{ .built = .{ start, bytes.items.len } };
        },
        .repeat => {
            const times = int(c, 1);
            if (times <= 0 or text.len == 0) return .{ .text = "" };
            // DuckDB's longest text.
            if (@as(i128, @intCast(text.len)) * times > std.math.maxInt(u32)) return error.ConversionOutOfRange;
            const start = bytes.items.len;
            var left: usize = @intCast(times);
            while (left > 0) : (left -= 1) try bytes.appendSlice(arena, text);
            return .{ .built = .{ start, bytes.items.len } };
        },
        .split_part => return .{ .text = splitPart(text, c.args[1].literal.str, int(c, 2)) },
        .regexp_extract => return .{ .text = try c.extract.?.apply(scratch, text) },
        else => unreachable,
    }
}

/// The `n`th field of `text` split by `sep`, as DuckDB's `split_part`: 1-based, a negative `n` from the end, `""` for
/// zero or beyond the fields; an empty `sep` makes each character a field. Fields are cut left to right, not overlapping.
fn splitPart(text: []const u8, sep: []const u8, n: i128) []const u8 {
    if (n == 0) return "";
    if (sep.len == 0) {
        const chars: i128 = @intCast(charCount(text));
        const at = if (n > 0) n else chars + n + 1;
        if (at < 1 or at > chars) return "";
        return charRange(text, @intCast(chars), at, at);
    }
    var want = n;
    if (n < 0) {
        var fields: i128 = 1;
        var from: usize = 0;
        while (std.mem.indexOfPos(u8, text, from, sep)) |hit| : (from = hit + sep.len) fields += 1;
        want = fields + n + 1;
        if (want < 1) return "";
    }
    var start: usize = 0;
    var k: i128 = 1;
    while (true) : (k += 1) {
        const hit = std.mem.indexOfPos(u8, text, start, sep);
        if (k == want) return text[start .. hit orelse text.len];
        start = (hit orelse return "") + sep.len;
    }
}

/// The string functions of one text and constants, applied once per distinct text: per dictionary entry where the
/// chunk is coded, per value otherwise (the last text's answer is kept for a run of equal ones). A NULL row stays NULL
/// and only a row the batch wants can fault.
fn evalStringFn(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    const arg = try stringArgument(arena, batch, column_lookup, c.args[0].*);
    const s = arg.s;
    const inputs = if (s.codes != null) s.dict else s.values;
    var bytes: std.ArrayList(u8) = .empty;
    var scratch: regex.Scratch = .init(arena);
    const mapped = try arena.alloc(Mapped, inputs.len);
    var last: ?usize = null;
    for (inputs, mapped, 0..) |text, *m, i| {
        m.* = .{ .text = "" };
        if (s.codes == null and (rowIsNull(arg.col, i) or (batch.sel != null and !batch.sel.?.isActive(i)))) continue;
        if (last) |l| if (std.mem.eql(u8, inputs[l], text)) {
            m.* = mapped[l];
            continue;
        };
        last = i;
        m.* = try applyStringFn(arena, &bytes, &scratch, c, text);
    }
    const texts = try arena.alloc([]const u8, inputs.len);
    for (mapped, texts) |m, *t| t.* = switch (m) {
        .text => |x| x,
        .built => |b| bytes.items[b[0]..b[1]],
    };
    const values = if (s.codes) |codes| blk: {
        const out = try arena.alloc([]const u8, codes.len);
        for (codes, out) |code, *o| o.* = if (code < texts.len) texts[code] else "";
        break :blk out;
    } else texts;
    return .{ .string = .{ .values = values, .def_levels = s.def_levels, .max_def = s.max_def, .has_nulls = s.has_nulls } };
}

/// `starts_with`, `ends_with`, `contains` and `regexp_matches` of a text against a constant: a BOOLEAN lane (0 or 1) that is
/// NULL where the text is. A coded column is tested once per dictionary entry.
fn evalStringTest(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    if (c.func == .str_test and ((c.args[0].* == .literal and c.args[0].literal == .null_) or
        (c.args[1].* == .literal and c.args[1].literal == .null_)))
        return literalAsColumn(arena, .null_, batch.num_rows);
    const arg = try stringArgument(arena, batch, column_lookup, c.args[0].*);
    const s = arg.s;
    var scratch: regex.Scratch = .init(arena);
    const needle: []const u8 = if (c.func == .str_test) c.args[1].literal.str else "";
    const tested: []const []const u8 = if (s.codes != null) s.dict else s.values;
    const results = try arena.alloc(i64, tested.len);
    for (tested, results, 0..) |text, *r, i| {
        r.* = 0;
        // A NULL or unselected row's text is a placeholder.
        if (s.codes == null and (rowIsNull(arg.col, i) or (batch.sel != null and !batch.sel.?.isActive(i)))) continue;
        r.* = @intFromBool(if (c.func == .str_test) c.str_test.?.holds(text, needle) else try c.match.?.apply(&scratch, text));
    }
    const out = if (s.codes) |codes| blk: {
        const o = try arena.alloc(i64, codes.len);
        for (codes, o) |code, *x| x.* = if (code < results.len) results[code] else 0;
        break :blk o;
    } else results;
    return .{ .i64 = .{ .values = out, .def_levels = s.def_levels, .max_def = s.max_def, .has_nulls = s.has_nulls } };
}

const day_names = [_][]const u8{ "Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday" };
const month_names = [_][]const u8{ "January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December" };

/// `dayname(t)`, `monthname(t)` and `last_day(t)`; an infinite time is NULL.
fn evalDateName(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    const arg = c.args[0].*;
    const col, const temporal = try calendarInput(arena, batch, column_lookup, arg, c.func, false);
    if (col != .i64) return error.TypeMismatch;
    const in = col.i64;
    if (in.max_rep > 0) return error.NestedNotSupported;
    const unit = temporal.?;
    const n = in.values.len;
    const def = try arena.alloc(u32, n);
    const names: [][]const u8 = if (c.func == .date_name) try arena.alloc([]const u8, n) else &.{};
    const days: []i64 = if (c.func == .last_day) try arena.alloc(i64, n) else &.{};
    var any_null = false;
    for (0..n) |i| {
        def[i] = 0;
        if (c.func == .date_name) names[i] = "" else days[i] = 0;
        if (rowIsNull(col, i) or calendar.infinity(unit, in.values[i]) != null) {
            any_null = true;
            continue;
        }
        const v = in.values[i];
        if (c.func == .date_name) {
            names[i] = switch (c.part.?) {
                .dow => day_names[@intCast(try calendar.part(.dow, unit, v))],
                else => month_names[@intCast(try calendar.part(.month, unit, v) - 1)],
            };
        } else {
            const day = try temporalCast(true, unit, null, arg.isUtc(), v);
            const civil = calendar.civilFromDays(day);
            const next = if (civil.m == 12) calendar.daysFromCivil(civil.y + 1, 1, 1) else calendar.daysFromCivil(civil.y, civil.m + 1, 1);
            // The first day of the next month must be a DATE, as DuckDB computes it.
            if (next > std.math.maxInt(i32) - 1) {
                if (batch.sel != null and !batch.sel.?.isActive(i)) {
                    any_null = true;
                    continue;
                }
                return error.ConversionOutOfRange;
            }
            days[i] = next - 1;
        }
        def[i] = 1;
    }
    if (c.func == .date_name) return .{ .string = .{ .values = names, .def_levels = def, .max_def = 1, .has_nulls = any_null } };
    return .{ .i64 = .{ .values = days, .def_levels = def, .max_def = 1, .has_nulls = any_null } };
}

/// `strpos(s, 'x')`: the 1-based character position of the first `x`, 0 for none; an empty `x` is at 1.
fn evalStrpos(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    if ((c.args[0].* == .literal and c.args[0].literal == .null_) or
        (c.args[1].* == .literal and c.args[1].literal == .null_))
        return literalAsColumn(arena, .null_, batch.num_rows);
    const arg = try stringArgument(arena, batch, column_lookup, c.args[0].*);
    const s = arg.s;
    const needle = c.args[1].literal.str;
    const tested: []const []const u8 = if (s.codes != null) s.dict else s.values;
    const results = try arena.alloc(i64, tested.len);
    for (tested, results) |text, *r| {
        r.* = if (std.mem.indexOf(u8, text, needle)) |at| @intCast(charCount(text[0..at]) + 1) else 0;
    }
    const out = if (s.codes) |codes| blk: {
        const o = try arena.alloc(i64, codes.len);
        for (codes, o) |code, *x| x.* = if (code < results.len) results[code] else 0;
        break :blk o;
    } else results;
    return .{ .i64 = .{ .values = out, .def_levels = s.def_levels, .max_def = s.max_def, .has_nulls = s.has_nulls } };
}

/// `concat_ws('sep', a, b, ...)`: the non-NULL arguments joined by the separator, empty where all are NULL.
fn evalConcatWs(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    const sep = c.args[0].literal.str;
    const n = batch.num_rows;
    const parts = try arena.alloc(StringRows, c.args.len - 1);
    for (c.args[1..], parts) |a, *p| p.* = try stringRows(arena, batch, column_lookup, a.*);
    var bytes: std.ArrayList(u8) = .empty;
    const ends = try arena.alloc(usize, n);
    for (0..n) |i| {
        var first = true;
        for (parts) |p| {
            if (rowIsNull(p.col, i)) continue;
            if (!first) try bytes.appendSlice(arena, sep);
            try bytes.appendSlice(arena, p.values[i]);
            first = false;
        }
        ends[i] = bytes.items.len;
    }
    const values = try arena.alloc([]const u8, n);
    var start: usize = 0;
    for (values, ends) |*v, end| {
        v.* = bytes.items[start..end];
        start = end;
    }
    return .{ .string = .{ .values = values } };
}

const StringRows = struct { col: Batch.Column, values: []const []const u8 };

/// The text of every row of a text argument, a coded column expanded.
fn stringRows(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, a: ast.Expr) Error!StringRows {
    const arg = try stringArgument(arena, batch, column_lookup, a);
    const s = arg.s;
    if (s.codes) |codes| {
        const out = try arena.alloc([]const u8, codes.len);
        for (codes, out) |code, *o| o.* = if (code < s.dict.len) s.dict[code] else "";
        return .{ .col = arg.col, .values = out };
    }
    return .{ .col = arg.col, .values = s.values };
}

/// The code point `text` starts with, 0 for the empty text.
fn firstCodePoint(text: []const u8) i64 {
    if (text.len == 0) return 0;
    const len = std.unicode.utf8ByteSequenceLength(text[0]) catch return text[0];
    if (len > text.len) return text[0];
    return std.unicode.utf8Decode(text[0..len]) catch text[0];
}

/// `ascii(s)`: the code point of the first character, 0 for the empty text.
fn evalAscii(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, arg_expr: ast.Expr) Error!Batch.Column {
    const arg = try stringArgument(arena, batch, column_lookup, arg_expr);
    const s = arg.s;
    const out = try arena.alloc(i64, s.rowCount());
    if (s.codes) |codes| {
        const of_entry = try arena.alloc(i64, s.dict.len);
        for (s.dict, of_entry) |v, *x| x.* = firstCodePoint(v);
        for (codes, out) |code, *o| o.* = if (code < of_entry.len) of_entry[code] else 0;
    } else for (s.values, out) |v, *o| {
        o.* = firstCodePoint(v);
    }
    return .{ .i64 = .{ .values = out, .def_levels = s.def_levels, .max_def = s.max_def, .has_nulls = s.has_nulls } };
}

/// The text of code point `v`, or null where it is none: past Unicode, negative or a surrogate.
fn codePointText(buf: *[4]u8, v: i64) ?[]const u8 {
    const cp = std.math.cast(u21, v) orelse return null;
    const n = std.unicode.utf8Encode(cp, buf) catch return null;
    return buf[0..n];
}

/// `chr(n)`: the one-character text of code point `n`. A code point that is none is an error in a row the batch wants and
/// that is not NULL.
fn evalChr(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, arg_expr: ast.Expr) Error!Batch.Column {
    const col = try evalGroupKeyExpr(arena, batch, column_lookup, arg_expr);
    if (col != .i64) return error.TypeMismatch;
    const in = col.i64;
    if (in.max_rep > 0) return error.NestedNotSupported;
    const values = try arena.alloc([]const u8, in.values.len);
    for (in.values, values, 0..) |v, *out, i| {
        var buf: [4]u8 = undefined;
        if (codePointText(&buf, v)) |text| {
            out.* = try arena.dupe(u8, text);
        } else {
            out.* = "";
            if (!rowIsNull(col, i) and (batch.sel == null or batch.sel.?.isActive(i))) return error.ConversionOutOfRange;
        }
    }
    return .{ .string = .{ .values = values, .def_levels = in.def_levels, .max_def = in.max_def, .has_nulls = in.has_nulls } };
}

/// `length(s)`: characters of each text, once per dictionary entry where the chunk is coded.
fn evalLength(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, arg_expr: ast.Expr) Error!Batch.Column {
    const arg = try stringArgument(arena, batch, column_lookup, arg_expr);
    const s = arg.s;
    const out = try arena.alloc(i64, s.rowCount());
    if (s.codes) |codes| {
        const lens = try arena.alloc(i64, s.dict.len);
        defer arena.free(lens);
        for (s.dict, lens) |v, *l| l.* = @intCast(charCount(v));
        for (codes, out) |code, *o| o.* = if (code < lens.len) lens[code] else 0;
    } else for (s.values, out) |v, *o| {
        o.* = @intCast(charCount(v));
    }
    return .{ .i64 = .{ .values = out, .def_levels = s.def_levels, .max_def = s.max_def, .has_nulls = s.has_nulls } };
}

/// `abs(x)`: the magnitude in the argument's type. A NULL row stays NULL. Only a row the batch wants can fault: an
/// integer whose magnitude its type cannot hold (the column's SQL type for a bare column, BIGINT otherwise).
fn evalAbs(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    const arg = c.args[0].*;
    if (arg.typeOf() == .dec) return evalAbsDecimal(arena, batch, column_lookup, arg);
    const col = try evalGroupKeyExpr(arena, batch, column_lookup, arg);
    switch (col) {
        .i64 => |in| {
            if (in.max_rep > 0) return error.NestedNotSupported;
            const out = try arena.alloc(i64, in.values.len);
            const t = c.int orelse .i64;
            for (in.values, out, 0..) |v, *o, i| {
                o.* = v;
                if (v >= 0) continue;
                if (std.math.negate(v)) |m| {
                    if (t.holds(m)) {
                        o.* = m;
                        continue;
                    }
                } else |_| {}
                if (rowIsNull(col, i) or (batch.sel != null and !batch.sel.?.isActive(i))) {
                    o.* = 0;
                    continue;
                }
                return error.IntegerOverflowAbs;
            }
            return .{ .i64 = .{ .values = out, .def_levels = in.def_levels, .max_def = in.max_def, .has_nulls = in.has_nulls } };
        },
        .f64 => |in| {
            if (in.max_rep > 0) return error.NestedNotSupported;
            const out = try arena.alloc(f64, in.values.len);
            for (in.values, out) |v, *o| o.* = @abs(v);
            return .{ .f64 = .{ .values = out, .def_levels = in.def_levels, .max_def = in.max_def, .has_nulls = in.has_nulls } };
        },
        else => return error.TypeMismatch,
    }
}

/// `abs` of an exact DECIMAL or INT128: its unscaled integers, read as any exact operand is, at their own scale.
fn evalAbsDecimal(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, arg: ast.Expr) Error!Batch.Column {
    if (arg.isInt128()) {
        const col = try evalGroupKeyExpr(arena, batch, column_lookup, arg);
        const in = try widenToI128(arena, col, arg);
        const out = try arena.alloc(i128, in.values.len);
        for (in.values, out, 0..) |v, *o, i| {
            if (v >= 0) {
                o.* = v;
                continue;
            }
            if (std.math.negate(v)) |m| {
                o.* = m;
                continue;
            } else |_| {}
            if (rowIsNull(col, i) or (batch.sel != null and !batch.sel.?.isActive(i))) {
                o.* = 0;
                continue;
            }
            return error.IntegerOverflowAbs;
        }
        return .{ .i128 = .{ .values = out, .def_levels = in.def_levels, .max_def = in.max_def, .has_nulls = in.has_nulls } };
    }
    const o = try decOperandCached(arena, batch, column_lookup, arg, arg.decSpec().?.scale, null);
    const n = batch.num_rows;
    const out = try arena.alloc(i128, n);
    switch (o.op) {
        .scalar => |v| @memset(out, @as(i128, @intCast(@abs(v)))),
        .i64 => |vs| for (vs, out) |v, *r| {
            r.* = @intCast(@abs(@as(i128, v)));
        },
        .i64s => |x| for (x.v, out) |v, *r| {
            r.* = @intCast(@abs(@as(i128, v) * x.factor));
        },
        // |v| < 10^38, so the magnitude fits i128 as the value did.
        .i128 => |vs| for (vs, out) |v, *r| {
            r.* = @intCast(@abs(v));
        },
    }
    const def: ?[]u32 = if (o.nulls) |nc| blk: {
        const d = try arena.alloc(u32, n);
        for (d, 0..) |*dv, i| dv.* = @intFromBool(!rowIsNull(nc, i));
        break :blk d;
    } else null;
    return .{ .i128 = .{ .values = out, .def_levels = def, .max_def = if (def != null) 1 else 0, .has_nulls = def != null } };
}

/// `x` rounded to a whole number, a tie to the even one: how DuckDB takes a DOUBLE to an integer.
fn roundHalfEven(x: f64) f64 {
    const t = @trunc(x);
    if (@abs(x - t) != 0.5) return @round(x);
    return if (@mod(t, 2) == 0) t else @round(x);
}

/// `v / d` rounded half away from zero, d > 0: how DuckDB takes a DECIMAL to an integer or to fewer places.
fn divRoundHalfAway(v: i128, d: i128) i128 {
    const q = @divTrunc(v, d);
    const r = @rem(v, d);
    if (@as(u128, @abs(r)) * 2 < @as(u128, @intCast(d))) return q;
    return if (v < 0) q - 1 else q + 1;
}

/// A DOUBLE as the integer type `t`: NaN, an infinity and what rounds outside the type are conversion errors.
fn doubleAsInt(t: ast.IntType, x: f64) Error!i64 {
    if (!std.math.isFinite(x)) return error.ConversionOutOfRange;
    const r = roundHalfEven(x);
    // The type's range as doubles: its minimum, and its maximum plus one (a power of two, so exact).
    const low: f64 = @floatFromInt(t.minValue());
    const high: f64 = @floatFromInt(t.maxValue() + 1);
    if (!(r >= low and r < high)) return error.ConversionOutOfRange;
    return @intFromFloat(r);
}

/// An exact operand's unscaled rows at `scale` (at least its own; an integer expression counts as scale 0), its
/// definition levels, and the column its NULLs are read from.
const DecRows = struct { v: []i128, def: ?[]u32, nulls: ?Batch.Column };

fn decRows(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, arg: ast.Expr, scale: u8) Error!DecRows {
    const o = try decOperandCached(arena, batch, column_lookup, arg, scale, null);
    const n = batch.num_rows;
    const v = try arena.alloc(i128, n);
    switch (o.op) {
        .scalar => |x| @memset(v, x),
        .i64 => |vs| for (vs, v) |x, *r| {
            r.* = x;
        },
        .i64s => |x| for (x.v, v) |y, *r| {
            r.* = @as(i128, y) * x.factor;
        },
        .i128 => |vs| @memcpy(v, vs),
    }
    const def: ?[]u32 = if (o.nulls) |nc| blk: {
        const d = try arena.alloc(u32, n);
        for (d, 0..) |*dv, i| dv.* = @intFromBool(!rowIsNull(nc, i));
        break :blk d;
    } else null;
    return .{ .v = v, .def = def, .nulls = o.nulls };
}

fn decColumn(rows: DecRows, v: []i128) Batch.Column {
    return .{ .i128 = .{ .values = v, .def_levels = rows.def, .max_def = if (rows.def != null) 1 else 0, .has_nulls = rows.def != null } };
}

fn f64Column(v: []f64, def: ?[]const u32, max_def: u32, has_nulls: bool) Batch.Column {
    return .{ .f64 = .{ .values = v, .def_levels = def, .max_def = max_def, .has_nulls = has_nulls } };
}

/// `floor`, `ceil`, `sqrt` and `round` of a number, row by row as DuckDB does. A DECIMAL floors and ceils to DECIMAL(p, 0)
/// and rounds half away from zero (past its precision is `DecimalOverflow`, in a row that is read); an integer or a DOUBLE
/// floors and ceils to a DOUBLE, `sqrt` is a DOUBLE and NaN below zero.
fn evalMath(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    const arg = c.args[0].*;
    const n = batch.num_rows;
    const digits: i32 = if (c.args.len == 2) @intCast(c.args[1].literal.i64) else 0;
    if (arg.isInt128()) {
        const col = try evalGroupKeyExpr(arena, batch, column_lookup, arg);
        const in = try widenToI128(arena, col, arg);
        if (c.func == .round or c.func == .trunc) return .{ .i128 = in };
        const out = try arena.alloc(f64, n);
        for (in.values, out) |v, *r| {
            const x: f64 = @floatFromInt(v);
            r.* = if (c.func == .sqrt) @sqrt(x) else x;
        }
        return f64Column(out, in.def_levels, in.max_def, in.has_nulls);
    }
    if (arg.typeOf() == .dec) {
        const spec = arg.decSpec().?;
        const rows = try decRows(arena, batch, column_lookup, arg, spec.scale);
        if (c.func == .sqrt) {
            const out = try arena.alloc(f64, n);
            for (rows.v, out) |x, *r| r.* = @sqrt(ast.decimalToDouble(x, spec.scale));
            return f64Column(out, rows.def, if (rows.def != null) 1 else 0, rows.def != null);
        }
        const out = try arena.alloc(i128, n);
        const divisor = ast.pow10(spec.scale);
        for (rows.v, out, 0..) |x, *r, i| {
            r.* = switch (c.func) {
                .floor => @divFloor(x, divisor),
                .ceil => -@divFloor(-x, divisor),
                .trunc => @divTrunc(x, divisor),
                else => ast.roundDecimal(x, spec.scale, digits) catch {
                    if (quietDecimalRow(batch, rows.nulls, i)) {
                        r.* = 0;
                        continue;
                    }
                    return error.DecimalOverflow;
                },
            };
            if (@abs(r.*) >= @as(u128, @intCast(ast.pow10(c.dec.?.precision)))) {
                if (quietDecimalRow(batch, rows.nulls, i)) r.* = 0 else return error.DecimalOverflow;
            }
        }
        return decColumn(rows, out);
    }
    const col = try evalGroupKeyExpr(arena, batch, column_lookup, arg);
    switch (col) {
        .i64 => |in| {
            if (in.max_rep > 0) return error.NestedNotSupported;
            if (c.func == .round or c.func == .trunc) return col;
            const out = try arena.alloc(f64, n);
            for (in.values, out) |v, *r| {
                const x: f64 = @floatFromInt(v);
                r.* = if (c.func == .sqrt) @sqrt(x) else x;
            }
            return f64Column(out, in.def_levels, in.max_def, in.has_nulls);
        },
        .f64 => |in| {
            if (in.max_rep > 0) return error.NestedNotSupported;
            const out = try arena.alloc(f64, n);
            for (in.values, out) |v, *r| r.* = switch (c.func) {
                .sqrt => @sqrt(v),
                .floor => @floor(v),
                .ceil => @ceil(v),
                .trunc => @trunc(v),
                else => ast.roundDouble(v, digits),
            };
            return f64Column(out, in.def_levels, in.max_def, in.has_nulls);
        },
        else => return error.TypeMismatch,
    }
}

const libm = struct {
    extern "c" fn cbrt(x: f64) f64;
    extern "c" fn asin(x: f64) f64;
    extern "c" fn acos(x: f64) f64;
    extern "c" fn atan(x: f64) f64;
    extern "c" fn sinh(x: f64) f64;
    extern "c" fn cosh(x: f64) f64;
    extern "c" fn tanh(x: f64) f64;
    extern "c" fn atan2(y: f64, x: f64) f64;
};

/// `x` and `y` through the C library's function, as DuckDB calls it (`MathFn` names the ones it agrees with).
fn mathOf(m: ast.MathFn, x: f64, y: f64) f64 {
    return switch (m) {
        .cbrt => libm.cbrt(x),
        .asin => libm.asin(x),
        .acos => libm.acos(x),
        .atan => libm.atan(x),
        .sinh => libm.sinh(x),
        .cosh => libm.cosh(x),
        .tanh => libm.tanh(x),
        .degrees => x * (180.0 / std.math.pi),
        .radians => x * (std.math.pi / 180.0),
        .atan2 => libm.atan2(x, y),
    };
}

/// One argument of a `math` call as doubles: integers and DECIMALs convert, a DOUBLE is as it is.
fn doubleArg(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, a: ast.Expr) Error!struct { values: []const f64, nulls: Batch.Column } {
    const n = batch.num_rows;
    if (a.typeOf() == .dec) {
        const spec = a.decSpec().?;
        const rows = try decRows(arena, batch, column_lookup, a, spec.scale);
        const vals = try arena.alloc(f64, n);
        for (rows.v, vals) |x, *r| r.* = ast.decimalToDouble(x, spec.scale);
        return .{ .values = vals, .nulls = rows.nulls orelse .{ .f64 = .{ .values = &.{} } } };
    }
    const col = try evalGroupKeyExpr(arena, batch, column_lookup, a);
    switch (col) {
        .i64 => |in| {
            if (in.max_rep > 0) return error.NestedNotSupported;
            const vals = try arena.alloc(f64, n);
            for (in.values, vals) |v, *r| r.* = @floatFromInt(v);
            return .{ .values = vals, .nulls = col };
        },
        .f64 => |in| {
            if (in.max_rep > 0) return error.NestedNotSupported;
            return .{ .values = in.values, .nulls = col };
        },
        else => return error.TypeMismatch,
    }
}

/// `ln`, `exp`, `pow`, ... of numbers: a row is NULL if any argument is.
fn evalMathFn(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    const n = batch.num_rows;
    const first = try doubleArg(arena, batch, column_lookup, c.args[0].*);
    const second = if (c.args.len == 2) try doubleArg(arena, batch, column_lookup, c.args[1].*) else null;
    const out = try arena.alloc(f64, n);
    const def = try arena.alloc(u32, n);
    var any_null = false;
    for (out, def, 0..) |*o, *d, i| {
        if (rowIsNull(first.nulls, i) or (second != null and rowIsNull(second.?.nulls, i))) {
            o.* = 0;
            d.* = 0;
            any_null = true;
            continue;
        }
        o.* = mathOf(c.math.?, first.values[i], if (second) |sc| sc.values[i] else 0);
        d.* = 1;
    }
    return f64Column(out, def, 1, any_null);
}

/// `sign(x)`: -1, 0 or 1, 0 for NaN and either zero.
fn evalSign(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    const arg = c.args[0].*;
    const n = batch.num_rows;
    const out = try arena.alloc(i64, n);
    if (arg.isInt128()) {
        const col = try evalGroupKeyExpr(arena, batch, column_lookup, arg);
        const in = try widenToI128(arena, col, arg);
        for (in.values, out) |x, *r| r.* = if (x > 0) 1 else if (x < 0) -1 else 0;
        return .{ .i64 = .{ .values = out, .def_levels = in.def_levels, .max_def = in.max_def, .has_nulls = in.has_nulls } };
    }
    if (arg.typeOf() == .dec) {
        const spec = arg.decSpec().?;
        const rows = try decRows(arena, batch, column_lookup, arg, spec.scale);
        for (rows.v, out) |x, *r| r.* = if (x > 0) 1 else if (x < 0) -1 else 0;
        const def = rows.def;
        return .{ .i64 = .{ .values = out, .def_levels = def, .max_def = if (def != null) 1 else 0, .has_nulls = def != null } };
    }
    const col = try evalGroupKeyExpr(arena, batch, column_lookup, arg);
    switch (col) {
        .i64 => |in| {
            if (in.max_rep > 0) return error.NestedNotSupported;
            for (in.values, out) |v, *r| r.* = if (v > 0) 1 else if (v < 0) -1 else 0;
            return .{ .i64 = .{ .values = out, .def_levels = in.def_levels, .max_def = in.max_def, .has_nulls = in.has_nulls } };
        },
        .f64 => |in| {
            if (in.max_rep > 0) return error.NestedNotSupported;
            for (in.values, out) |v, *r| r.* = if (v > 0) 1 else if (v < 0) -1 else 0;
            return .{ .i64 = .{ .values = out, .def_levels = in.def_levels, .max_def = in.max_def, .has_nulls = in.has_nulls } };
        },
        else => return error.TypeMismatch,
    }
}

/// NaN above every number, as DuckDB orders it: `a` is below `b`.
fn belowNanLast(a: f64, b: f64) bool {
    if (std.math.isNan(a)) return false;
    return std.math.isNan(b) or a < b;
}

/// `least` / `greatest`: per row the smallest or largest argument that is not NULL, NULL where all are. The arguments are
/// read in the result's lane: integers as they are, a DOUBLE result converts integers and DECIMALs, a DECIMAL result
/// reads every argument at its scale.
fn evalLeastGreatest(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    const n = batch.num_rows;
    const largest = c.func == .greatest;
    const def = try arena.alloc(u32, n);
    @memset(def, 0);
    switch (c.result_type) {
        .i64 => {
            const out = try arena.alloc(i64, n);
            @memset(out, 0);
            for (c.args) |a| {
                const col = try evalGroupKeyExpr(arena, batch, column_lookup, a.*);
                if (col != .i64 or col.i64.max_rep > 0) return error.TypeMismatch;
                for (col.i64.values, out, def, 0..) |v, *o, *d, i| {
                    if (rowIsNull(col, i)) continue;
                    if (d.* == 0 or (if (largest) v > o.* else v < o.*)) o.* = v;
                    d.* = 1;
                }
            }
            return .{ .i64 = .{ .values = out, .def_levels = def, .max_def = 1, .has_nulls = std.mem.indexOfScalar(u32, def, 0) != null } };
        },
        .f64 => {
            const out = try arena.alloc(f64, n);
            @memset(out, 0);
            for (c.args) |a| {
                const vals = try arena.alloc(f64, n);
                var nulls: ?Batch.Column = null;
                if (a.typeOf() == .dec) {
                    const spec = a.decSpec().?;
                    const rows = try decRows(arena, batch, column_lookup, a.*, spec.scale);
                    for (rows.v, vals) |x, *r| r.* = ast.decimalToDouble(x, spec.scale);
                    nulls = rows.nulls;
                } else {
                    const col = try evalGroupKeyExpr(arena, batch, column_lookup, a.*);
                    nulls = col;
                    switch (col) {
                        .i64 => |in| for (in.values, vals) |v, *r| {
                            r.* = @floatFromInt(v);
                        },
                        .f64 => |in| @memcpy(vals, in.values),
                        else => return error.TypeMismatch,
                    }
                }
                for (vals, out, def, 0..) |v, *o, *d, i| {
                    if (nulls) |nc| if (rowIsNull(nc, i)) continue;
                    if (d.* == 0 or (if (largest) belowNanLast(o.*, v) else belowNanLast(v, o.*))) o.* = v;
                    d.* = 1;
                }
            }
            return f64Column(out, def, 1, std.mem.indexOfScalar(u32, def, 0) != null);
        },
        .dec => {
            const out = try arena.alloc(i128, n);
            @memset(out, 0);
            if (c.dec) |spec| {
                for (c.args) |a| {
                    const rows = try decRows(arena, batch, column_lookup, a.*, spec.scale);
                    for (rows.v, out, def, 0..) |v, *o, *d, i| {
                        if (rows.nulls) |nc| if (rowIsNull(nc, i)) continue;
                        if (d.* == 0 or (if (largest) v > o.* else v < o.*)) o.* = v;
                        d.* = 1;
                    }
                }
            } else {
                for (c.args) |a| {
                    const col = try evalGroupKeyExpr(arena, batch, column_lookup, a.*);
                    const in = try widenToI128(arena, col, a.*);
                    for (in.values, out, def, 0..) |v, *o, *d, i| {
                        if (rowIsNull(col, i)) continue;
                        if (d.* == 0 or (if (largest) v > o.* else v < o.*)) o.* = v;
                        d.* = 1;
                    }
                }
            }
            return .{ .i128 = .{ .values = out, .def_levels = def, .max_def = 1, .has_nulls = std.mem.indexOfScalar(u32, def, 0) != null } };
        },
        .str => {
            const out = try arena.alloc([]const u8, n);
            @memset(out, "");
            for (c.args) |a| {
                const rows = try stringRows(arena, batch, column_lookup, a.*);
                for (rows.values, out, def, 0..) |v, *o, *d, i| {
                    if (rowIsNull(rows.col, i)) continue;
                    const ord = std.mem.order(u8, v, o.*);
                    if (d.* == 0 or (if (largest) ord == .gt else ord == .lt)) o.* = v;
                    d.* = 1;
                }
            }
            return .{ .string = .{ .values = out, .def_levels = def, .max_def = 1, .has_nulls = std.mem.indexOfScalar(u32, def, 0) != null } };
        },
    }
}

/// The rows a `TRY_CAST` turns NULL: it copies the argument's definition levels the first time a row fails, then clears that
/// row's. A `CAST` (not lenient) never marks one.
const CastNulls = struct {
    arena: std.mem.Allocator,
    n: usize,
    base: ?[]const u32,
    def: ?[]u32 = null,

    fn mark(self: *CastNulls, i: usize) Error!void {
        if (self.def == null) {
            const d = try self.arena.alloc(u32, self.n);
            if (self.base) |b| @memcpy(d, b[0..self.n]) else @memset(d, 1);
            self.def = d;
        }
        self.def.?[i] = 0;
    }

    fn levels(self: CastNulls, base_max_def: u32) u32 {
        return if (self.def != null) 1 else base_max_def;
    }

    fn defLevels(self: CastNulls) ?[]const u32 {
        return self.def orelse self.base;
    }

    fn hasNulls(self: CastNulls, base_has: bool) bool {
        return self.def != null or base_has;
    }
};

/// A failed conversion of the row `i`: NULL for `TRY_CAST`, the error otherwise, but only in a row that is read and not NULL.
inline fn castFails(c: ast.Call, nulls: *CastNulls, batch: *const Batch, col: Batch.Column, i: usize, err: Error) Error!i64 {
    if (c.lenient) {
        try nulls.mark(i);
        return 0;
    }
    if (quietRow(batch, col, i)) return 0;
    return err;
}

/// Calendar operations use microseconds, DuckDB's default INT96 read precision. Floor before splitting into
/// calendar fields so the last nanosecond of a day belongs to that day. The exact source lane stays available
/// for comparisons, keys and aggregates. A DATE cast can use the day directly even outside TIMESTAMP's range.
fn calendarInput(
    arena: std.mem.Allocator,
    batch: *const Batch,
    lookup: []const ?usize,
    arg: ast.Expr,
    func: ast.Func,
    lenient: bool,
) Error!struct { Batch.Column, ?ast.Temporal } {
    const col = try evalGroupKeyExpr(arena, batch, lookup, arg);
    return calendarColumn(arena, batch, arg, func, lenient, col);
}

fn calendarColumn(arena: std.mem.Allocator, batch: *const Batch, arg: ast.Expr, func: ast.Func, lenient: bool, col: Batch.Column) Error!struct { Batch.Column, ?ast.Temporal } {
    if (!arg.isInt96()) return .{ col, arg.temporal() };
    const in = col.i128;
    const to_date = func == .cast_date;
    const inf: i128 = if (to_date) std.math.maxInt(i32) else std.math.maxInt(i64);
    const out = try arena.alloc(i64, in.values.len);
    var nulls: CastNulls = .{ .arena = arena, .n = out.len, .base = in.def_levels };
    for (in.values, out, 0..) |v, *o, i| {
        const ticks = if (to_date) @divFloor(v, ns_per_day) else @divFloor(v, std.time.ns_per_us);
        // INT96 has no infinity. A finite instant must never acquire a sentinel on conversion.
        if (ticks > -inf and ticks < inf) {
            o.* = @intCast(ticks);
        } else if (quietRow(batch, col, i)) {
            o.* = 0;
        } else if (lenient) {
            try nulls.mark(i);
            o.* = 0;
        } else return switch (func) {
            .cast_date => error.Int96CastDateOutOfRange,
            .cast_timestamp => error.Int96CastTimestampOutOfRange,
            .cast_text => error.Int96CastVarcharOutOfRange,
            .date_trunc => error.Int96DateTruncOutOfRange,
            .date_part => error.Int96DatePartOutOfRange,
            .strftime => error.Int96StrftimeOutOfRange,
            .date_diff => error.Int96DateDiffOutOfRange,
            .date_name, .last_day => error.Int96DateNameOutOfRange,
            .epoch, .to_epoch_us, .to_epoch_ms => error.Int96EpochOutOfRange,
            else => unreachable,
        };
    }
    return .{ .{ .i64 = .{
        .values = out,
        .def_levels = nulls.defLevels(),
        .max_def = nulls.levels(in.max_def),
        .has_nulls = nulls.hasNulls(in.has_nulls),
    } }, if (to_date) .date else .ts_us };
}

/// `CAST(x AS TINYINT | SMALLINT | INTEGER | BIGINT | DOUBLE | DECIMAL(p, s))`, converted as DuckDB does: an
/// integer to another by range, a DECIMAL to an integer or to fewer places half away from zero, a DOUBLE to an integer
/// half to even and to a DECIMAL as `round(x * 10^s)` in double; a text by DuckDB's reading of it (`text_cast.zig`). A value
/// that does not fit is `ConversionOutOfRange` (`ConversionInvalid` for a text), but only in a row the batch wants and the
/// data does not make NULL; `TRY_CAST` makes such a row NULL instead.
fn evalCast(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    const arg = c.args[0].*;
    if (arg.isInt96()) return (try calendarInput(arena, batch, column_lookup, arg, c.func, c.lenient))[0];
    if (arg.typeOf() == .dec) return evalCastDecimal(arena, batch, column_lookup, c, arg);
    const col = try evalGroupKeyExpr(arena, batch, column_lookup, arg);
    const target_dec: ast.Dec = c.dec orelse .{ .precision = 38, .scale = 0 };
    switch (col) {
        .string => |in| return evalCastFromText(arena, batch, c, col, in),
        .i64 => |in| {
            if (in.max_rep > 0) return error.NestedNotSupported;
            const n = in.values.len;
            var nulls: CastNulls = .{ .arena = arena, .n = n, .base = in.def_levels };
            switch (c.func) {
                .cast_i64, .cast_bool => return col,
                .cast_i8, .cast_i16, .cast_i32 => {
                    const t = c.int.?;
                    const out = try arena.alloc(i64, n);
                    for (in.values, out, 0..) |v, *o, i| {
                        o.* = v;
                        if (t.holds(v)) continue;
                        o.* = try castFails(c, &nulls, batch, col, i, error.ConversionOutOfRange);
                    }
                    return .{ .i64 = .{ .values = out, .def_levels = nulls.defLevels(), .max_def = nulls.levels(in.max_def), .has_nulls = nulls.hasNulls(in.has_nulls) } };
                },
                .cast_double => {
                    const out = try arena.alloc(f64, n);
                    for (in.values, out) |v, *o| o.* = @floatFromInt(v);
                    return .{ .f64 = .{ .values = out, .def_levels = in.def_levels, .max_def = in.max_def, .has_nulls = in.has_nulls } };
                },
                .cast_date, .cast_timestamp => {
                    if (arg == .literal and arg.literal == .null_) return col;
                    const unit = arg.temporal().?;
                    const out = try arena.alloc(i64, n);
                    for (in.values, out, 0..) |v, *o, i| {
                        o.* = temporalCast(c.func == .cast_date, unit, c.temporal, arg.isUtc(), v) catch
                            try castFails(c, &nulls, batch, col, i, error.ConversionOutOfRange);
                    }
                    return .{ .i64 = .{ .values = out, .def_levels = nulls.defLevels(), .max_def = nulls.levels(in.max_def), .has_nulls = nulls.hasNulls(in.has_nulls) } };
                },
                .cast_dec => {
                    const out = try arena.alloc(i128, n);
                    const factor = ast.pow10(target_dec.scale);
                    const bound = ast.pow10(target_dec.precision);
                    const unsigned = arg == .col_ref and arg.col_ref.unsigned_64;
                    for (in.values, out, 0..) |stored, *o, i| {
                        const v: i128 = if (unsigned) @as(u64, @bitCast(stored)) else stored;
                        const scaled = std.math.mul(i128, v, factor) catch null;
                        if (scaled != null and @abs(scaled.?) < @as(u128, @intCast(bound))) {
                            o.* = scaled.?;
                        } else o.* = try castFails(c, &nulls, batch, col, i, error.ConversionOutOfRange);
                    }
                    return .{ .i128 = .{ .values = out, .def_levels = nulls.defLevels(), .max_def = nulls.levels(in.max_def), .has_nulls = nulls.hasNulls(in.has_nulls) } };
                },
                else => unreachable,
            }
        },
        .f64 => |in| {
            if (in.max_rep > 0) return error.NestedNotSupported;
            const n = in.values.len;
            var nulls: CastNulls = .{ .arena = arena, .n = n, .base = in.def_levels };
            switch (c.func) {
                .cast_double => return col,
                .cast_i8, .cast_i16, .cast_i32, .cast_i64 => {
                    const t = c.int.?;
                    const out = try arena.alloc(i64, n);
                    for (in.values, out, 0..) |v, *o, i| {
                        o.* = doubleAsInt(t, v) catch try castFails(c, &nulls, batch, col, i, error.ConversionOutOfRange);
                    }
                    return .{ .i64 = .{ .values = out, .def_levels = nulls.defLevels(), .max_def = nulls.levels(in.max_def), .has_nulls = nulls.hasNulls(in.has_nulls) } };
                },
                .cast_dec => {
                    const out = try arena.alloc(i128, n);
                    const factor = ast.double_powers_of_ten[target_dec.scale];
                    // The bound is the DOUBLE nearest 10^precision, as in DuckDB: 1e38 has 39 digits even though the DOUBLE
                    // is a little below 10^38. It also keeps the integer conversion defined, and NaN is below nothing.
                    const bound = ast.double_powers_of_ten[target_dec.precision];
                    for (in.values, out, 0..) |v, *o, i| {
                        const scaled = @round(v * factor);
                        if (@abs(scaled) < bound) {
                            o.* = @intFromFloat(scaled);
                        } else o.* = @intCast(try castFails(c, &nulls, batch, col, i, error.ConversionOutOfRange));
                    }
                    return .{ .i128 = .{ .values = out, .def_levels = nulls.defLevels(), .max_def = nulls.levels(in.max_def), .has_nulls = nulls.hasNulls(in.has_nulls) } };
                },
                else => unreachable,
            }
        },
        else => return error.TypeMismatch,
    }
}

/// `evalCast` of a text: each distinct text read once (a dictionary-coded column's entries, memoized by code), a text that is no
/// number of the target type a NULL for `TRY_CAST` and `ConversionInvalid` otherwise, in a row that is read and not NULL.
fn evalCastFromText(arena: std.mem.Allocator, batch: *const Batch, c: ast.Call, col: Batch.Column, in: anytype) Error!Batch.Column {
    if (in.max_rep > 0) return error.NestedNotSupported;
    // A column decoded to lengths alone (for `= ''`) has no texts to read.
    if (in.codes == null and in.values.len != in.rowCount()) return error.LengthsOnlyColumn;
    const n = in.rowCount();
    var nulls: CastNulls = .{ .arena = arena, .n = n, .base = in.def_levels };
    const is_double = c.func == .cast_double;
    const t = c.int orelse .i64;
    const outs: []f64 = if (is_double) try arena.alloc(f64, n) else &.{};
    const outi: []i64 = if (is_double) &.{} else try arena.alloc(i64, n);
    // Per dictionary entry: 0 unread, 1 read, 2 not a number of the type.
    const state: []u8 = if (in.codes != null) try arena.alloc(u8, in.dict.len) else &.{};
    @memset(state, 0);
    const memo_i: []i64 = if (in.codes != null and !is_double) try arena.alloc(i64, in.dict.len) else &.{};
    const memo_d: []f64 = if (in.codes != null and is_double) try arena.alloc(f64, in.dict.len) else &.{};
    var scratch: std.ArrayList(u8) = .empty;
    for (0..n) |i| {
        if (is_double) outs[i] = 0 else outi[i] = 0;
        if (quietRow(batch, col, i)) continue;
        const text = if (in.codes) |codes| in.dict[codes[i]] else in.values[i];
        // Read once per distinct entry when the column is coded.
        var ok = false;
        var vi: i64 = 0;
        var vd: f64 = 0;
        if (in.codes) |codes| {
            const k = codes[i];
            if (state[k] == 0) {
                if (is_double) {
                    if (text_cast.parseDouble(&scratch, arena, text)) |v| {
                        memo_d[k] = v;
                        state[k] = 1;
                    } else state[k] = 2;
                } else {
                    if (text_cast.parseInt(text)) |v| {
                        memo_i[k] = v;
                        state[k] = 1;
                    } else state[k] = 2;
                }
            }
            ok = state[k] == 1;
            if (ok) {
                if (is_double) vd = memo_d[k] else vi = memo_i[k];
            }
        } else if (is_double) {
            if (text_cast.parseDouble(&scratch, arena, text)) |v| {
                ok = true;
                vd = v;
            }
        } else if (text_cast.parseInt(text)) |v| {
            ok = true;
            vi = v;
        }
        if (ok and !is_double and !t.holds(vi)) ok = false;
        if (!ok) {
            _ = try castFails(c, &nulls, batch, col, i, error.ConversionInvalid);
            continue;
        }
        if (is_double) outs[i] = vd else outi[i] = vi;
    }
    if (is_double) return .{ .f64 = .{ .values = outs, .def_levels = nulls.defLevels(), .max_def = nulls.levels(in.max_def), .has_nulls = nulls.hasNulls(in.has_nulls) } };
    return .{ .i64 = .{ .values = outi, .def_levels = nulls.defLevels(), .max_def = nulls.levels(in.max_def), .has_nulls = nulls.hasNulls(in.has_nulls) } };
}

/// A row nobody reads: unwanted by the batch's selection, or NULL in the data.
fn quietRow(batch: *const Batch, col: Batch.Column, i: usize) bool {
    return rowIsNull(col, i) or (batch.sel != null and !batch.sel.?.isActive(i));
}

/// `quietRow` for an exact operand, whose NULLs (if it has any) are in `nulls`.
fn quietDecimalRow(batch: *const Batch, nulls: ?Batch.Column, i: usize) bool {
    if (nulls) |nc| if (rowIsNull(nc, i)) return true;
    return batch.sel != null and !batch.sel.?.isActive(i);
}

const us_per_day: i64 = 86_400_000_000;
const ms_per_day: i64 = 86_400_000;
const ns_per_day: i64 = 86_400_000_000_000;

/// `make_date(year, month, day)`: a NULL in any argument is NULL; a month or day the calendar has not, or a date DuckDB's
/// DATE cannot hold, fails the query in a row it consumes.
fn evalMakeDate3(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    const y = try evalGroupKeyExpr(arena, batch, column_lookup, c.args[0].*);
    const m = try evalGroupKeyExpr(arena, batch, column_lookup, c.args[1].*);
    const d = try evalGroupKeyExpr(arena, batch, column_lookup, c.args[2].*);
    if (y != .i64 or m != .i64 or d != .i64) return error.TypeMismatch;
    if (y.i64.max_rep > 0 or m.i64.max_rep > 0 or d.i64.max_rep > 0) return error.NestedNotSupported;
    const n = y.i64.values.len;
    const out = try arena.alloc(i64, n);
    const needs_def = colHasNulls(y) or colHasNulls(m) or colHasNulls(d);
    const def: ?[]u32 = if (needs_def) try arena.alloc(u32, n) else null;
    var any_null = false;
    for (out, 0..) |*o, i| {
        const is_null = rowIsNull(y, i) or rowIsNull(m, i) or rowIsNull(d, i);
        if (def) |dl| dl[i] = @intFromBool(!is_null);
        o.* = 0;
        if (is_null) {
            any_null = true;
            continue;
        }
        o.* = calendar.makeDate(y.i64.values[i], m.i64.values[i], d.i64.values[i]) catch |err| {
            if (batch.sel != null and !batch.sel.?.isActive(i)) continue;
            return err;
        };
    }
    return .{ .i64 = .{ .values = out, .def_levels = def, .max_def = if (needs_def) 1 else 0, .has_nulls = any_null } };
}

/// `strftime(t, format)`: each time as text by the compiled format; NULL for NULL, and a row the query does not consume is
/// left empty, so a time it cannot print raises no error.
fn evalStrftime(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    const arg = c.args[0].*;
    const raw = try evalGroupKeyExpr(arena, batch, column_lookup, arg);
    const col, const temporal = try calendarColumn(arena, batch, arg, c.func, false, raw);
    const in = switch (col) {
        .i64 => |v| v,
        else => return error.TypeMismatch,
    };
    if (in.max_rep > 0) return error.NestedNotSupported;
    const t = temporal.?;
    const n = in.values.len;
    var bytes: std.ArrayList(u8) = .empty;
    // Offsets, as the buffer moves while it grows.
    const ends = try arena.alloc([2]usize, n);
    for (in.values, ends, 0..) |v, *e, i| {
        const start = bytes.items.len;
        if (!(rowIsNull(col, i) or (batch.sel != null and !batch.sel.?.isActive(i)))) try c.format.?.renderFraction(arena, &bytes, t, v, if (arg.isInt96()) @intCast(@mod(raw.i128.values[i], 1000)) else 0);
        e.* = .{ start, bytes.items.len };
    }
    const values = try arena.alloc([]const u8, n);
    for (ends, values) |e, *out| out.* = bytes.items[e[0]..e[1]];
    return .{ .string = .{ .values = values, .def_levels = in.def_levels, .max_def = in.max_def, .has_nulls = in.has_nulls } };
}

/// `date_diff(part, start, end)`: BIGINT boundaries between two times of any unit, NULL where either is NULL or infinite.
fn evalDateDiff(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    const a, const ua = try calendarInput(arena, batch, column_lookup, c.args[1].*, c.func, false);
    const b, const ub = try calendarInput(arena, batch, column_lookup, c.args[2].*, c.func, false);
    if (a != .i64 or b != .i64) return error.TypeMismatch;
    if (a.i64.max_rep > 0 or b.i64.max_rep > 0) return error.NestedNotSupported;
    const n = a.i64.values.len;
    const out = try arena.alloc(i64, n);
    const def = try arena.alloc(u32, n);
    var any_null = false;
    for (out, def, 0..) |*o, *dl, i| {
        o.* = 0;
        dl.* = 0;
        if (rowIsNull(a, i) or rowIsNull(b, i)) {
            any_null = true;
            continue;
        }
        const r = calendar.diff(c.diff.?, ua.?, a.i64.values[i], ub.?, b.i64.values[i]) catch |err| {
            if (batch.sel != null and !batch.sel.?.isActive(i)) {
                any_null = true;
                continue;
            }
            return err;
        };
        if (r) |v| {
            o.* = v;
            dl.* = 1;
        } else any_null = true;
    }
    return .{ .i64 = .{ .values = out, .def_levels = def, .max_def = 1, .has_nulls = any_null } };
}

/// The count `func` (`to_epoch_ms`, `_us` or `_ns`) gives for the time `v` counted in `unit`, as DuckDB 2.0 counts it, or
/// null for an infinite time. A DATE counts its own days (an error where microseconds or nanoseconds overflow); a
/// TIMESTAMP_MS and a TIMESTAMP_NS reach microseconds first (milliseconds exactly, nanoseconds floored for `epoch_us`
/// and to the nearest, a tie away from zero, for `epoch_ms`), and milliseconds round half away from zero from those;
/// only a TIMESTAMP_NS gives its own nanoseconds.
fn epochCount(func: ast.Func, unit: ast.Temporal, v: i64) error{ConversionOutOfRange}!?i64 {
    if (unit == .date) {
        if (v == std.math.maxInt(i32) or v == -std.math.maxInt(i32)) return null;
        return switch (func) {
            .to_epoch_ms => v * (us_per_day / 1000),
            .to_epoch_us => std.math.mul(i64, v, us_per_day) catch error.ConversionOutOfRange,
            .to_epoch_ns => std.math.mul(i64, v, ns_per_day) catch error.ConversionOutOfRange,
            else => unreachable,
        };
    }
    if (v == std.math.maxInt(i64) or v == -std.math.maxInt(i64)) return null;
    if (func == .to_epoch_ns and unit == .ts_ns) return v;
    const us: i64 = switch (unit) {
        .ts_us => v,
        .ts_ms => std.math.mul(i64, v, 1000) catch return error.ConversionOutOfRange,
        // `epoch_us` floors the nanoseconds; `epoch_ms` takes them to the nearest microsecond first, as a cast does.
        .ts_ns => if (func == .to_epoch_us) @divFloor(v, 1000) else roundDivAway(v, 1000),
        .date, .time_ms, .time_us, .time_ns => unreachable,
    };
    return switch (func) {
        .to_epoch_us => us,
        // DuckDB goes through TIMESTAMP_MS and back, so a count whose microseconds do not fit is an error.
        .to_epoch_ms => blk: {
            const ms = roundDivAway(us, 1000);
            _ = std.math.mul(i64, ms, 1000) catch return error.ConversionOutOfRange;
            break :blk ms;
        },
        .to_epoch_ns => std.math.mul(i64, us, 1000) catch error.ConversionOutOfRange,
        else => unreachable,
    };
}

/// `epoch(t)`: the seconds since the epoch as a double, a TIMESTAMP's microseconds over a million and a DATE's days times
/// a day's seconds; null for an infinite time.
fn epochSeconds(unit: ast.Temporal, utc: bool, v: i64) error{ConversionOutOfRange}!?f64 {
    if (unit == .date) {
        if (v == std.math.maxInt(i32) or v == -std.math.maxInt(i32)) return null;
        return @as(f64, @floatFromInt(v)) * 86_400.0;
    }
    const us = (try epochCount(.to_epoch_us, unit, v)) orelse return null;
    // A TIMESTAMP WITH TIME ZONE adds its whole milliseconds, over a thousand, to the rest of its microseconds, over a million.
    // The rest is the floor remainder: `ms * 1000` is past the minimum for the earliest finite times.
    if (utc) {
        const ms = @divFloor(us, 1000);
        return @as(f64, @floatFromInt(ms)) / 1000.0 + @as(f64, @floatFromInt(@mod(us, 1000))) / 1e6;
    }
    return @as(f64, @floatFromInt(us)) / 1e6;
}

/// Materialize selected, present INT96 instants as INT64 nanoseconds without touching NULL placeholders.
pub fn narrowInt96(arena: std.mem.Allocator, in: filter_eval.ColumnT(i128), sel: ?*const selection.SelectionVector) !filter_eval.ColumnT(i64) {
    const out = try arena.alloc(i64, in.values.len);
    for (in.values, out, 0..) |v, *o, i| {
        const present = if (in.def_levels) |dl| dl[i] >= in.max_def else true;
        o.* = if (present and (sel == null or sel.?.isActive(i))) std.math.cast(i64, v) orelse return error.Int96OutOfRange else 0;
    }
    return .{ .values = out, .def_levels = in.def_levels, .max_def = in.max_def, .has_nulls = in.has_nulls };
}

/// `epoch`, `epoch_ms`, `epoch_us` and `epoch_ns` of a time. An infinite time is NULL; a row a selection leaves out
/// raises no error.
fn evalEpoch(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call) Error!Batch.Column {
    const arg = c.args[0].*;
    if ((c.func == .to_epoch_ns or c.func == .store_timestamp_ns) and arg.isInt96()) {
        const col = try evalGroupKeyExpr(arena, batch, column_lookup, arg);
        return .{ .i64 = narrowInt96(arena, col.i128, batch.sel) catch |err| switch (err) {
            error.Int96OutOfRange => if (c.func == .store_timestamp_ns) return err else return error.Int96EpochNsOutOfRange,
            else => |e| return e,
        } };
    }
    const col, const temporal = try calendarInput(arena, batch, column_lookup, arg, c.func, false);
    if (col != .i64) return error.TypeMismatch;
    const in = col.i64;
    if (in.max_rep > 0) return error.NestedNotSupported;
    const unit = temporal.?;
    const n = in.values.len;
    const def = try arena.alloc(u32, n);
    const ints: []i64 = if (c.func == .epoch) &.{} else try arena.alloc(i64, n);
    const floats: []f64 = if (c.func == .epoch) try arena.alloc(f64, n) else &.{};
    var any_null = false;
    for (0..n) |i| {
        def[i] = 0;
        if (c.func == .epoch) floats[i] = 0 else ints[i] = 0;
        if (rowIsNull(col, i)) {
            any_null = true;
            continue;
        }
        const got: ?union(enum) { i: i64, f: f64 } = blk: {
            if (c.func == .epoch) {
                const r = epochSeconds(unit, arg.isUtc(), in.values[i]) catch |err| {
                    if (batch.sel != null and !batch.sel.?.isActive(i)) break :blk null;
                    return err;
                };
                break :blk if (r) |f| .{ .f = f } else null;
            }
            const r = epochCount(c.func, unit, in.values[i]) catch |err| {
                if (batch.sel != null and !batch.sel.?.isActive(i)) break :blk null;
                return err;
            };
            break :blk if (r) |k| .{ .i = k } else null;
        };
        if (got) |g| {
            switch (g) {
                .i => |k| ints[i] = k,
                .f => |f| floats[i] = f,
            }
            def[i] = 1;
        } else any_null = true;
    }
    if (c.func == .epoch) return .{ .f64 = .{ .values = floats, .def_levels = def, .max_def = 1, .has_nulls = any_null } };
    return .{ .i64 = .{ .values = ints, .def_levels = def, .max_def = 1, .has_nulls = any_null } };
}

const roundDivAway = calendar.roundDivAway;

/// `CAST(v AS DATE)` (`to_date`) or `CAST(v AS TIMESTAMP)` of `v` counted in `unit`, as DuckDB 2.0 casts it. A day is the
/// floor of the time over a day (so a time before 1970 is the day before); a TIMESTAMP_NS reaches microseconds to the
/// nearest, a tie away from zero (the DATE of one nanosecond before the epoch is 1970-01-01); a DATE and a TIMESTAMP_MS
/// reach microseconds exactly, and one beyond the range of a TIMESTAMP is `ConversionOutOfRange`. Infinity stays infinity.
/// A UTC-adjusted value is read in UTC, as the date parts do; but a UTC-adjusted nanosecond (TIMESTAMPTZ_NS) floors to
/// its day from the nanosecond, not the microsecond nearest it.
/// `unit` is the argument's, `utc` its time-zone flag: a UTC-adjusted nanosecond (DuckDB's TIMESTAMPTZ_NS) floors to
/// its day from the nanosecond itself, a plain TIMESTAMP_NS from the microsecond nearest it. A TIMESTAMP_MS reaches
/// microseconds first, an error past an i64 of them (the millisecond count of a day 2^31 from the epoch).
fn temporalCast(to_date: bool, unit: ast.Temporal, target: ?ast.Temporal, utc: bool, v: i64) error{ConversionOutOfRange}!i64 {
    if (unit.isTimeOfDay()) {
        // Exact widening to a finer TIME unit (`parser.timeInUnit`): ms -> us (*1000), ms -> ns (*1e6), us -> ns (*1000).
        const factor: i64 = switch (unit) {
            .time_ms => if (target == .time_ns) 1_000_000 else 1_000,
            .time_us => if (target == .time_ns) 1_000 else 1,
            .time_ns => 1,
            else => unreachable,
        };
        return std.math.mul(i64, v, factor) catch return error.ConversionOutOfRange;
    }
    const ts_infinity: i64 = std.math.maxInt(i64);
    const date_infinity: i64 = std.math.maxInt(i32);
    if (unit == .date) {
        if (to_date) return v;
        if (v == date_infinity) return ts_infinity;
        if (v == -date_infinity) return -ts_infinity;
        return std.math.mul(i64, v, us_per_day) catch error.ConversionOutOfRange;
    }
    if (v == ts_infinity) return if (to_date) date_infinity else ts_infinity;
    if (v == -ts_infinity) return if (to_date) -date_infinity else -ts_infinity;
    if (unit == .ts_ns and utc and to_date) return @divFloor(v, ns_per_day);
    const us: i64 = switch (unit) {
        .ts_us => v,
        .ts_ms => std.math.mul(i64, v, 1000) catch return error.ConversionOutOfRange,
        .ts_ns => roundDivAway(v, 1000),
        .date, .time_ms, .time_us, .time_ns => unreachable,
    };
    return if (to_date) @divFloor(us, us_per_day) else us;
}

test "epoch counts and seconds are DuckDB 2.0.0's, an infinite time is NULL" {
    const T = std.testing;
    const inf = std.math.maxInt(i64);
    try T.expectEqual(@as(?i64, 1577836800123), try epochCount(.to_epoch_ms, .ts_us, 1577836800123456));
    try T.expectEqual(@as(?i64, 0), try epochCount(.to_epoch_ms, .ts_us, -1));
    try T.expectEqual(@as(?i64, 1), try epochCount(.to_epoch_ms, .ts_us, 500));
    try T.expectEqual(@as(?i64, -1), try epochCount(.to_epoch_ms, .ts_us, -500));
    // Nanoseconds reach microseconds first, then milliseconds, each half away from zero.
    try T.expectEqual(@as(?i64, 0), try epochCount(.to_epoch_ms, .ts_ns, 499_499));
    try T.expectEqual(@as(?i64, 1), try epochCount(.to_epoch_ms, .ts_ns, 499_500));
    // `epoch_us` of nanoseconds floors: 500 ns is 0 µs, -1 ns is -1 µs, the last nanosecond of a microsecond stays in it.
    try T.expectEqual(@as(?i64, -1), try epochCount(.to_epoch_us, .ts_ns, -500));
    try T.expectEqual(@as(?i64, 0), try epochCount(.to_epoch_us, .ts_ns, 500));
    try T.expectEqual(@as(?i64, 0), try epochCount(.to_epoch_us, .ts_ns, 999));
    try T.expectEqual(@as(?i64, -1), try epochCount(.to_epoch_us, .ts_ns, -1));
    try T.expectEqual(@as(?i64, 1), try epochCount(.to_epoch_us, .ts_ns, 1_999));
    try T.expectEqual(@as(?f64, 2636275384.731065), try epochSeconds(.ts_ns, false, 2636275384731065826));
    try T.expectEqual(@as(?i64, 1577836800123456789), try epochCount(.to_epoch_ns, .ts_ns, 1577836800123456789));
    try T.expectEqual(@as(?i64, 1577836800000), try epochCount(.to_epoch_ms, .date, 18262));
    try T.expectEqual(@as(?i64, null), try epochCount(.to_epoch_us, .ts_us, inf));
    try T.expectEqual(@as(?i64, null), try epochCount(.to_epoch_ms, .date, std.math.maxInt(i32)));
    // What does not fit, or cannot go back to microseconds, is an error.
    try T.expectError(error.ConversionOutOfRange, epochCount(.to_epoch_us, .date, 200_000_000));
    try T.expectError(error.ConversionOutOfRange, epochCount(.to_epoch_ns, .ts_us, 9_223_372_036_854_776));
    try T.expectError(error.ConversionOutOfRange, epochCount(.to_epoch_ms, .ts_us, 9_223_372_036_854_775_500));
    try T.expectEqual(@as(?f64, 1577836800.123456), try epochSeconds(.ts_us, false, 1577836800123456));
    try T.expectEqual(@as(?f64, -1e-06), try epochSeconds(.ts_us, false, -1));
    try T.expectEqual(@as(?f64, 1577836800.0), try epochSeconds(.date, false, 18262));
    // A UTC-adjusted time adds its whole milliseconds, over a thousand, to the rest of its microseconds, over a million.
    try T.expectEqual(@as(?f64, 4724991793.3989935), try epochSeconds(.ts_us, true, 4724991793398994));
    try T.expectEqual(@as(?f64, 4724991793.398994), try epochSeconds(.ts_us, false, 4724991793398994));
    try T.expectEqual(@as(?f64, null), try epochSeconds(.ts_us, false, -inf));
    // The earliest finite times: `ms * 1000` of the floor quotient is past the minimum there, the remainder is not.
    try T.expectEqual(@as(?f64, -9223372036854.775), try epochSeconds(.ts_us, true, -9223372036854775806));
    try T.expectEqual(@as(?f64, -9223372036854.775), try epochSeconds(.ts_us, true, -9223372036854775805));
    try T.expectEqual(@as(?f64, -9223372036854.773), try epochSeconds(.ts_us, true, -9223372036854775001));
    try T.expectEqual(@as(?f64, -9223372036854.775), try epochSeconds(.ts_us, true, -9223372036854775000));
    try T.expectEqual(@as(?f64, -9223372036854.775), try epochSeconds(.ts_us, false, -9223372036854775806));
    try T.expectEqual(@as(?f64, null), try epochSeconds(.ts_us, true, -inf));
    try T.expectEqual(@as(?f64, 9223372036854.775), try epochSeconds(.ts_us, true, 9223372036854775806));
}

test "an invalid DOUBLE or FLOAT remainder is the same negative NaN on every host, and a NaN operand keeps its sign" {
    const inf = std.math.inf(f64);
    const pos_nan = std.math.nan(f64);
    const neg_nan = -std.math.nan(f64);
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    // Runtime operands: LLVM folds a constant `frem` to its own positive NaN, not the hardware's or the libm's.
    var xs = [_]f64{ inf, -inf, 5, -5, inf, -inf, 0, pos_nan, neg_nan, 5, 5, -7.5 };
    var ys = [_]f64{ 1, 1, 0, -0.0, 0, inf, 0, 1, 1, pos_nan, neg_nan, 2 };
    const want = [_]u64{
        0xfff8000000000000, 0xfff8000000000000, 0xfff8000000000000, 0xfff8000000000000,
        0xfff8000000000000, 0xfff8000000000000, 0xfff8000000000000, 0x7ff8000000000000,
        0xfff8000000000000, 0x7ff8000000000000, 0xfff8000000000000, @bitCast(@as(f64, -1.5)),
    };
    std.mem.doNotOptimizeAway(&xs);
    std.mem.doNotOptimizeAway(&ys);
    const out = try applyKernel(f64, arena_state.allocator(), .mod, &xs, &ys, .{});
    for (out, xs, ys, want) |got, x, y, w| {
        try std.testing.expectEqual(w, @as(u64, @bitCast(got)));
        try std.testing.expectEqual(w, @as(u64, @bitCast(try applyScalarKernel(f64, .mod, x, y))));
    }
    var xs32 = [_]f32{ std.math.inf(f32), 1, -std.math.nan(f32) };
    var ys32 = [_]f32{ 1, 0, 1 };
    std.mem.doNotOptimizeAway(&xs32);
    std.mem.doNotOptimizeAway(&ys32);
    for (xs32, ys32) |x, y| try std.testing.expectEqual(@as(u32, 0xffc00000), @as(u32, @bitCast(floatRem(f32, x, y))));
}

test "negating a DOUBLE flips its sign bit, a zero's and a NaN's included" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const left = [_]f64{ 0, 0, 0, 0, 0 };
    const right = [_]f64{ 0.0, -0.0, std.math.nan(f64), -std.math.nan(f64), 1.5 };
    const out = try applyKernel(f64, arena_state.allocator(), .neg, &left, &right, .{});
    const want = [_]u64{
        @bitCast(@as(f64, -0.0)),
        @bitCast(@as(f64, 0.0)),
        @bitCast(-std.math.nan(f64)),
        @bitCast(std.math.nan(f64)),
        @bitCast(@as(f64, -1.5)),
    };
    for (out, want) |got, w| try std.testing.expectEqual(w, @as(u64, @bitCast(got)));
    for (right, want) |r, w| try std.testing.expectEqual(w, @as(u64, @bitCast(try applyScalarKernel(f64, .neg, 0, r))));
}

test "casting between DATE and TIMESTAMP matches DuckDB 2.0.0" {
    const T = std.testing;
    // TIMESTAMP to DATE floors: the last microsecond of 1969 is 1969-12-31, the epoch is 1970-01-01.
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_us, null, false, -1));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_us, null, false, 0));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_us, null, false, us_per_day - 1));
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_us, null, false, -us_per_day));
    try T.expectEqual(@as(i64, -2), try temporalCast(true, .ts_us, null, false, -us_per_day - 1));
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_ms, null, false, -1));
    try T.expectEqual(@as(i64, 1), try temporalCast(true, .ts_ms, null, false, ms_per_day));
    // A TIMESTAMP_NS reaches microseconds half away from zero first: -1 ns is the epoch, -500 ns the microsecond before.
    try T.expectEqual(@as(i64, 0), try temporalCast(false, .ts_ns, null, false, -1));
    try T.expectEqual(@as(i64, -1), try temporalCast(false, .ts_ns, null, false, -999));
    try T.expectEqual(@as(i64, -1), try temporalCast(false, .ts_ns, null, false, -500));
    try T.expectEqual(@as(i64, 0), try temporalCast(false, .ts_ns, null, false, -499));
    try T.expectEqual(@as(i64, 1), try temporalCast(false, .ts_ns, null, false, 500));
    try T.expectEqual(@as(i64, 1), try temporalCast(false, .ts_ns, null, false, 999));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_ns, null, false, -1));
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_ns, null, false, -500));
    // DATE and TIMESTAMP_MS to TIMESTAMP are exact; one past the TIMESTAMP range is an error.
    try T.expectEqual(@as(i64, 19782 * us_per_day), try temporalCast(false, .date, null, false, 19782));
    try T.expectEqual(@as(i64, -999_000), try temporalCast(false, .ts_ms, null, false, -999));
    try T.expectEqual(@as(i64, 106751991 * us_per_day), try temporalCast(false, .date, null, false, 106751991));
    try T.expectError(error.ConversionOutOfRange, temporalCast(false, .date, null, false, 106751992));
    try T.expectError(error.ConversionOutOfRange, temporalCast(false, .ts_ms, null, false, std.math.maxInt(i64) - 1));
    // Infinity maps to infinity, both ways and in every unit.
    try T.expectEqual(@as(i64, std.math.maxInt(i64)), try temporalCast(false, .date, null, false, std.math.maxInt(i32)));
    try T.expectEqual(@as(i64, -std.math.maxInt(i32)), try temporalCast(true, .ts_ns, null, false, -std.math.maxInt(i64)));
    try T.expectEqual(@as(i64, std.math.maxInt(i64)), try temporalCast(false, .ts_ms, null, false, std.math.maxInt(i64)));
    // Identity casts.
    try T.expectEqual(@as(i64, -165), try temporalCast(true, .date, null, false, -165));
    try T.expectEqual(@as(i64, -47524859999999), try temporalCast(false, .ts_us, null, false, -47524859999999));
    // A TIMESTAMP_MS past the microsecond range is an error to a DATE too, not a wrapped day count; one below the
    // TIMESTAMP minimum (290309-12-22 BC) is still a time, and a DATE floors on.
    try T.expectError(error.ConversionOutOfRange, temporalCast(true, .ts_ms, null, false, 185542587187200000));
    try T.expectEqual(@as(i64, 106751991), try temporalCast(true, .ts_ms, null, false, 9223372036854775));
    try T.expectEqual(@as(i64, -106751992), try temporalCast(true, .ts_ms, null, false, -9223372036854775));
    try T.expectEqual(@as(i64, -9223372022400000000), try temporalCast(false, .ts_ms, null, false, -9223372022400000));
    try T.expectEqual(@as(i64, -9223372022400001000), try temporalCast(false, .ts_ms, null, false, -9223372022400001));
    // UTC-adjusted nanoseconds floor to their day: one before the epoch is the day before, not the epoch's.
    try T.expectEqual(@as(i64, -1), try temporalCast(true, .ts_ns, null, true, -1));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_ns, null, false, -1));
    try T.expectEqual(@as(i64, 0), try temporalCast(true, .ts_ns, null, true, ns_per_day - 1));
    // TIME widening: exact scaling to finer units.
    try T.expectEqual(@as(i64, 45296789000), try temporalCast(false, .time_ms, .time_us, false, 45296789));
    try T.expectEqual(@as(i64, 45296789000000), try temporalCast(false, .time_ms, .time_ns, false, 45296789));
    try T.expectEqual(@as(i64, 45296789001000), try temporalCast(false, .time_us, .time_ns, false, 45296789001));
    try T.expectEqual(@as(i64, 86400_000_000_000), try temporalCast(false, .time_ms, .time_ns, false, 86400_000));
}

/// `evalCast` of an exact DECIMAL or INT128 argument, read at its own scale.
fn evalCastDecimal(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, c: ast.Call, arg: ast.Expr) Error!Batch.Column {
    const is_i128 = arg.isInt128();
    const spec: ast.Dec = if (is_i128) ast.Dec.ofInt(38) else arg.decSpec().?;
    var v: []const i128 = undefined;
    var def: ?[]const u32 = null;
    var nulls_col: ?Batch.Column = null;
    if (is_i128) {
        const col = try evalGroupKeyExpr(arena, batch, column_lookup, arg);
        const in = try widenToI128(arena, col, arg);
        v = in.values;
        def = in.def_levels;
        if (columnHasNullRows(col)) nulls_col = col;
    } else {
        const rows = try decRows(arena, batch, column_lookup, arg, spec.scale);
        v = rows.v;
        def = rows.def;
        nulls_col = rows.nulls;
    }
    const n = batch.num_rows;
    const levels: u32 = if (def != null) 1 else 0;
    var nulls: CastNulls = .{ .arena = arena, .n = n, .base = def };
    switch (c.func) {
        .cast_double => {
            const out = try arena.alloc(f64, n);
            for (v, out) |x, *r| r.* = if (is_i128) @floatFromInt(x) else ast.decimalToDouble(x, spec.scale);
            return .{ .f64 = .{ .values = out, .def_levels = def, .max_def = levels, .has_nulls = def != null } };
        },
        .cast_i8, .cast_i16, .cast_i32, .cast_i64 => {
            const t = c.int.?;
            const out = try arena.alloc(i64, n);
            const divisor = ast.pow10(spec.scale);
            for (v, out, 0..) |x, *r, i| {
                const q = if (is_i128) x else divRoundHalfAway(x, divisor);
                if (t.holds(q)) {
                    r.* = @intCast(q);
                } else if (c.lenient) {
                    try nulls.mark(i);
                    r.* = 0;
                } else if (quietDecimalRow(batch, nulls_col, i)) {
                    r.* = 0;
                } else return error.ConversionOutOfRange;
            }
            return .{ .i64 = .{ .values = out, .def_levels = nulls.defLevels(), .max_def = nulls.levels(levels), .has_nulls = nulls.hasNulls(def != null) } };
        },
        .cast_dec => {
            const target = c.dec.?;
            const bound: u128 = @intCast(ast.pow10(target.precision));
            const out = try arena.alloc(i128, n);
            for (v, out, 0..) |x, *r, i| {
                const scaled: ?i128 = if (target.scale >= spec.scale)
                    std.math.mul(i128, x, ast.pow10(target.scale - spec.scale)) catch null
                else
                    divRoundHalfAway(x, ast.pow10(spec.scale - target.scale));
                if (scaled != null and @abs(scaled.?) < bound) {
                    r.* = scaled.?;
                } else if (c.lenient) {
                    try nulls.mark(i);
                    r.* = 0;
                } else if (quietDecimalRow(batch, nulls_col, i)) {
                    r.* = 0;
                } else return error.ConversionOutOfRange;
            }
            return .{ .i128 = .{ .values = out, .def_levels = nulls.defLevels(), .max_def = nulls.levels(levels), .has_nulls = nulls.hasNulls(def != null) } };
        },
        else => return error.TypeMismatch,
    }
}

/// `CAST(x AS VARCHAR)` of a number, BOOLEAN, DECIMAL, DATE or TIMESTAMP: each row's text as DuckDB prints it
/// (`text_format.zig`), NULL where the argument is, a row the query does not consume left empty.
fn evalFormat(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, arg: ast.Expr, lenient: bool) Error!Batch.Column {
    const col, const temporal = try calendarInput(arena, batch, column_lookup, arg, .cast_text, lenient);
    const n: usize = switch (col) {
        inline .i64, .f64, .i128 => |v| blk: {
            if (v.max_rep > 0) return error.NestedNotSupported;
            break :blk v.values.len;
        },
        else => return error.TypeMismatch,
    };
    var bytes: std.ArrayList(u8) = .empty;
    const ends = try arena.alloc(usize, n);
    const utc = arg.isUtc();
    const is_bool = arg.isBoolean();
    const is_float = arg == .col_ref and arg.col_ref.physical_type == .FLOAT;
    const scale: u8 = if (arg.typeOf() == .dec) arg.decSpec().?.scale else 0;
    for (0..n) |i| {
        if (!quietRow(batch, col, i)) switch (col) {
            .i64 => |v| if (is_bool)
                try text_format.writeBool(&bytes, arena, v.values[i] != 0)
            else if (temporal) |unit|
                switch (unit) {
                    .date => try text_format.writeDate(&bytes, arena, v.values[i]),
                    .ts_ms, .ts_us, .ts_ns => try text_format.writeTimestamp(&bytes, arena, unit, utc, v.values[i]),
                    .time_ms, .time_us, .time_ns => try text_format.writeTime(&bytes, arena, unit, utc, v.values[i]),
                }
            else
                try text_format.writeInt(&bytes, arena, v.values[i]),
            .f64 => |v| if (is_float)
                try text_format.writeFloat(&bytes, arena, f32, @floatCast(v.values[i]))
            else
                try text_format.writeFloat(&bytes, arena, f64, v.values[i]),
            .i128 => |v| try text_format.writeDecimal(&bytes, arena, v.values[i], scale),
            else => unreachable,
        };
        ends[i] = bytes.items.len;
    }
    const views = try arena.alloc([]const u8, n);
    var start: usize = 0;
    for (views, ends) |*view, end| {
        view.* = bytes.items[start..end];
        start = end;
    }
    return switch (col) {
        inline .i64, .f64, .i128 => |v| .{ .string = .{ .values = views, .def_levels = v.def_levels, .max_def = v.max_def, .has_nulls = v.has_nulls } },
        else => unreachable,
    };
}

/// `CAST(s AS VARCHAR)`: text as it is (a bare column read as decoded, codes and all); a BLOB formatted with DuckDB's
/// `\xHH` escapes; any other argument printed (`evalFormat`).
fn evalCastText(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, arg: ast.Expr, lenient: bool) Error!Batch.Column {
    if (arg.typeOf() != .str) return evalFormat(arena, batch, column_lookup, arg, lenient);
    const col = if (arg == .col_ref)
        batch.cols[column_lookup[arg.col_ref.col_idx] orelse return error.BadColumn]
    else
        try evalGroupKeyExpr(arena, batch, column_lookup, arg);
    const s = switch (col) {
        .string => |s| s,
        else => return error.TypeMismatch,
    };
    if (s.max_rep > 0) return error.NestedNotSupported;
    // A column decoded to lengths alone (for `= ''`) has no texts to pass on.
    if (s.codes == null and s.values.len != s.rowCount()) return error.LengthsOnlyColumn;
    return switch (arg.bytesKind()) {
        .text => col,
        .blob, .fixed => formatBytesColumn(false, arena, batch, col, s),
        .uuid => formatBytesColumn(true, arena, batch, col, s),
        .interval => error.TypeMismatch,
    };
}

fn formatBytesColumn(comptime is_uuid: bool, arena: std.mem.Allocator, batch: *const Batch, col: Batch.Column, s: ColumnT([]const u8)) Error!Batch.Column {
    var bytes: std.ArrayList(u8) = .empty;
    if (s.codes) |codes| {
        if (is_uuid) {
            const done = try arena.alloc(bool, s.dict.len);
            @memset(done, false);
            const starts = try arena.alloc(usize, s.dict.len);
            const ends = try arena.alloc(usize, s.dict.len);
            for (codes, 0..) |code, i| {
                if (quietRow(batch, col, i) or code >= s.dict.len or done[code]) continue;
                starts[code] = bytes.items.len;
                try text_format.writeUuid(&bytes, arena, s.dict[code]);
                ends[code] = bytes.items.len;
                done[code] = true;
            }
            const values = try arena.alloc([]const u8, codes.len);
            for (codes, values, 0..) |code, *o, i| {
                o.* = if (quietRow(batch, col, i) or code >= s.dict.len or !done[code]) "" else bytes.items[starts[code]..ends[code]];
            }
            return .{ .string = .{ .values = values, .def_levels = s.def_levels, .max_def = s.max_def, .has_nulls = s.has_nulls } };
        }
        const ends = try arena.alloc(usize, s.dict.len);
        for (s.dict, ends) |entry, *end| {
            try text_format.writeBlob(&bytes, arena, entry);
            end.* = bytes.items.len;
        }
        const dict = try arena.alloc([]const u8, s.dict.len);
        var start: usize = 0;
        for (dict, ends) |*view, end| {
            view.* = bytes.items[start..end];
            start = end;
        }
        const values = try arena.alloc([]const u8, codes.len);
        for (codes, values) |code, *o| o.* = if (code < dict.len) dict[code] else "";
        return .{ .string = .{ .values = values, .def_levels = s.def_levels, .max_def = s.max_def, .has_nulls = s.has_nulls } };
    }
    const n = s.values.len;
    const ends = try arena.alloc(usize, n);
    for (s.values, ends, 0..) |v, *end, i| {
        if (!quietRow(batch, col, i)) {
            if (is_uuid) try text_format.writeUuid(&bytes, arena, v) else try text_format.writeBlob(&bytes, arena, v);
        }
        end.* = bytes.items.len;
    }
    const views = try arena.alloc([]const u8, n);
    var start: usize = 0;
    for (views, ends) |*view, end| {
        view.* = bytes.items[start..end];
        start = end;
    }
    return .{ .string = .{ .values = views, .def_levels = s.def_levels, .max_def = s.max_def, .has_nulls = s.has_nulls } };
}

/// `decode(b)`: validates that every active non-NULL BLOB value is valid UTF-8, returning the bytes unchanged as VARCHAR.
fn evalDecode(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, arg: ast.Expr) Error!Batch.Column {
    if (arg == .literal and arg.literal == .null_) {
        const vals = try arena.alloc([]const u8, batch.num_rows);
        @memset(vals, "");
        const def = try arena.alloc(u32, batch.num_rows);
        @memset(def, 0);
        return .{ .string = .{ .values = vals, .def_levels = def, .max_def = 1, .has_nulls = batch.num_rows > 0 } };
    }
    const input = try stringArgument(arena, batch, column_lookup, arg);
    const s = input.s;
    if (s.codes) |codes| {
        const checked = try arena.alloc(bool, s.dict.len);
        @memset(checked, false);
        const values = try arena.alloc([]const u8, codes.len);
        for (codes, values, 0..) |code, *o, i| {
            if (quietRow(batch, input.col, i) or code >= s.dict.len) {
                o.* = "";
                continue;
            }
            if (!checked[code]) {
                if (!std.unicode.utf8ValidateSlice(s.dict[code])) return error.DecodeInvalidUtf8;
                checked[code] = true;
            }
            o.* = s.dict[code];
        }
        return .{ .string = .{ .values = values, .def_levels = s.def_levels, .max_def = s.max_def, .has_nulls = s.has_nulls } };
    }
    for (s.values, 0..) |v, i| {
        if (quietRow(batch, input.col, i)) continue;
        if (!std.unicode.utf8ValidateSlice(v)) return error.DecodeInvalidUtf8;
    }
    return input.col;
}

/// Coded grouping consumes this view directly; ordinary expression consumers retain their row value lanes.
pub fn evalCodedKey(arena: std.mem.Allocator, batch: *const Batch, lookup: []const ?usize, e: ast.Expr) Error!Batch.Column {
    if (e == .col_ref) return batch.cols[lookup[e.col_ref.col_idx] orelse return error.BadColumn];
    if (e != .call or e.call.func != .regexp_replace) return error.TypeMismatch;
    return evalRegexpReplace(arena, batch, lookup, e.call, true);
}

/// `regexp_replace` over a string column: a dictionary-coded column is replaced once per entry and read back by code,
/// a plain one row by row, skipping NULL rows and rows the batch does not want. A text without a match is borrowed,
/// not copied; replaced texts share one buffer.
fn evalRegexpReplace(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    c: ast.Call,
    comptime keep_codes: bool,
) Error!Batch.Column {
    const arg = c.args[0].*;
    const col = if (arg == .col_ref)
        batch.cols[column_lookup[arg.col_ref.col_idx] orelse return error.BadColumn]
    else
        try evalGroupKeyExpr(arena, batch, column_lookup, arg);
    const s = switch (col) {
        .string => |v| v,
        else => return error.TypeMismatch,
    };
    if (s.max_rep > 0) return error.NestedNotSupported;
    // A column decoded to lengths alone (for `= ''`) has no texts to replace.
    if (s.codes == null and s.values.len != s.rowCount()) return error.LengthsOnlyColumn;
    const replace = c.replace.?;
    var scratch: regex.Scratch = .init(arena);
    var bytes: std.ArrayList(u8) = .empty;
    const inputs = if (s.codes != null) s.dict else s.values;
    // Ends in `bytes` of each replaced text, recorded as offsets because the buffer moves as it grows.
    const ends = try arena.alloc(regex.Replace.Result, inputs.len);
    // Neighbouring rows often repeat a text (a visit's hits share a Referer), so the last one's answer is kept.
    var last: ?usize = null;
    for (inputs, ends, 0..) |text, *end, i| {
        end.* = .unchanged;
        if (s.codes == null and (rowIsNull(col, i) or (batch.sel != null and !batch.sel.?.isActive(i)))) continue;
        if (last) |l| if (std.mem.eql(u8, inputs[l], text)) {
            end.* = ends[l];
            continue;
        };
        last = i;
        end.* = try replace.applyBorrowing(&scratch, &bytes, text);
    }
    const mapped = try arena.alloc([]const u8, inputs.len);
    for (inputs, ends, mapped) |text, end, *m| m.* = switch (end) {
        .unchanged => text,
        .borrowed => |view| view,
        .built => |bounds| bytes.items[bounds[0]..bounds[1]],
    };
    if (keep_codes and s.codes != null) return .{ .string = .{
        .values = &.{},
        .codes = s.codes,
        .dict = mapped,
        .def_levels = s.def_levels,
        .max_def = s.max_def,
        .has_nulls = s.has_nulls,
    } };
    const values = if (s.codes) |codes| blk: {
        const out = try arena.alloc([]const u8, codes.len);
        for (codes, out) |code, *o| o.* = if (code < mapped.len) mapped[code] else "";
        break :blk out;
    } else mapped;
    return .{ .string = .{
        .values = values,
        .def_levels = s.def_levels,
        .max_def = s.max_def,
        .has_nulls = s.has_nulls,
    } };
}

/// `out[i] = f(t, in[i])` over an i64 column, a fault counting only at a present row `sel` wants.
inline fn mapRows(
    col: Batch.Column,
    sel: ?*const selection.SelectionVector,
    out: []i64,
    comptime f: fn (?ast.Temporal, i64) calendar.Error!i64,
    t: ?ast.Temporal,
) Error!void {
    for (col.i64.values, out, 0..) |v, *o, i| o.* = f(t, v) catch |err| fault: {
        if (rowIsNull(col, i) or (sel != null and !sel.?.isActive(i))) break :fault 0;
        return err;
    };
}

/// The date/time functions, integer to integer row by row: a NULL stays NULL, and only a row the batch wants
/// (`batch.sel`) can fault, as in arithmetic.
fn evalTemporal(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    c: ast.Call,
) Error!Batch.Column {
    const arg = c.args[c.args.len - 1].*;
    if (c.func == .date_part and c.part == .nanosecond and arg.isInt96()) {
        const in = (try evalGroupKeyExpr(arena, batch, column_lookup, arg)).i128;
        const out = try arena.alloc(i64, in.values.len);
        for (in.values, out) |v, *o| o.* = @intCast(@mod(v, std.time.ns_per_min));
        return .{ .i64 = .{ .values = out, .def_levels = in.def_levels, .max_def = in.max_def, .has_nulls = in.has_nulls } };
    }
    const col, const t = try calendarInput(arena, batch, column_lookup, arg, c.func, false);
    const in = switch (col) {
        .i64 => |v| v,
        else => return error.TypeMismatch,
    };
    if (in.max_rep > 0) return error.NestedNotSupported;
    const out = try arena.alloc(i64, in.values.len);
    // A `make_date` or `make_timestamp` a TRY_CAST's text bound to when it was no time (`Call.lenient`).
    if (c.lenient) {
        @memset(out, 0);
        const def = try arena.alloc(u32, out.len);
        @memset(def, 0);
        return .{ .i64 = .{ .values = out, .def_levels = def, .max_def = 1, .has_nulls = out.len > 0 } };
    }
    // The function and part are fixed for the call, so each pair gets its own loop with constant divisors.
    switch (c.func) {
        .make_date => try mapRows(col, batch.sel, out, struct {
            fn f(_: ?ast.Temporal, v: i64) calendar.Error!i64 {
                return if (std.math.cast(i32, v) != null) v else error.DateOutOfRange;
            }
        }.f, t),
        .epoch_ms => try mapRows(col, batch.sel, out, struct {
            fn f(_: ?ast.Temporal, v: i64) calendar.Error!i64 {
                return std.math.mul(i64, v, std.time.us_per_ms) catch error.TimestampOutOfRange;
            }
        }.f, t),
        // Bound only over a TIMESTAMP literal's microseconds, which its parse kept in range.
        .make_timestamp => @memcpy(out, in.values),
        // An infinite time truncates to the TIMESTAMP infinity of its sign, as DuckDB's does.
        .date_trunc => switch (c.part.?) {
            .nanosecond, .dow, .isodow, .doy => unreachable,
            inline else => |p| try mapRows(col, batch.sel, out, struct {
                fn f(tt: ?ast.Temporal, v: i64) calendar.Error!i64 {
                    if (calendar.infinity(tt.?, v)) |sign| return @as(i64, sign) * std.math.maxInt(i64);
                    return calendar.trunc(p, tt.?, v);
                }
            }.f, t),
        },
        .date_part => {
            switch (c.part.?) {
                inline else => |p| try mapRows(col, batch.sel, out, struct {
                    fn f(tt: ?ast.Temporal, v: i64) calendar.Error!i64 {
                        return calendar.partOf(p, tt.?, v) catch |err| if (err == error.InfiniteDate) 0 else err;
                    }
                }.f, t),
            }
            // An infinite time has no calendar fields: DuckDB's part of one is NULL.
            var def: ?[]u32 = null;
            for (in.values, 0..) |v, i| if (calendar.infinity(t.?, v) != null and !rowIsNull(col, i)) {
                const d = def orelse blk: {
                    const fresh = try arena.alloc(u32, in.values.len);
                    for (fresh, 0..) |*x, r| x.* = @intFromBool(!rowIsNull(col, r));
                    break :blk fresh;
                };
                d[i] = 0;
                def = d;
            };
            if (def) |d| return .{ .i64 = .{ .values = out, .def_levels = d, .max_def = 1, .has_nulls = true } };
        },
        .widen_timestamp_ns, .store_timestamp_ns, .coalesce, .strlen, .decode, .regexp_replace, .cast_text, .abs, .length, .substring, .left, .right, .upper, .lower, .trim, .ltrim, .rtrim, .replace, .lpad, .rpad, .split_part, .regexp_extract, .date_diff, .strftime, .cast_i8, .cast_i16, .cast_i32, .cast_i64, .cast_double, .cast_dec, .cast_date, .cast_timestamp, .cast_bool, .floor, .ceil, .sqrt, .round, .least, .greatest, .epoch, .to_epoch_ms, .to_epoch_us, .to_epoch_ns, .math, .sign, .trunc, .str_test, .regexp_matches, .strpos, .concat_ws, .date_name, .last_day, .ascii, .chr, .repeat => unreachable,
    }
    return .{ .i64 = .{
        .values = out,
        .def_levels = in.def_levels,
        .max_def = in.max_def,
        .has_nulls = in.has_nulls,
    } };
}

/// Byte length of each string; a NULL string's row stays NULL (its definition level carries over). A dictionary-coded
/// column is measured once per entry and looked up by code.
fn evalStrlen(arena: std.mem.Allocator, batch: *const Batch, column_lookup: []const ?usize, arg: ast.Expr) Error!Batch.Column {
    // A bare column is read as decoded, codes and all; anything else evaluates first.
    const col = if (arg == .col_ref)
        batch.cols[column_lookup[arg.col_ref.col_idx] orelse return error.BadColumn]
    else
        try evalGroupKeyExpr(arena, batch, column_lookup, arg);
    const s = switch (col) {
        .string => |s| s,
        else => return error.TypeMismatch,
    };
    if (s.max_rep > 0) return error.NestedNotSupported;
    const rows = s.rowCount();
    const out = try arena.alloc(i64, rows);
    if (s.codes) |codes| {
        const lens = try arena.alloc(i64, s.dict.len);
        defer arena.free(lens);
        for (s.dict, lens) |v, *l| l.* = @intCast(v.len);
        for (codes, out) |code, *o| o.* = if (code < lens.len) lens[code] else 0;
    } else for (s.values, out) |v, *o| {
        o.* = @intCast(v.len);
    }
    return .{ .i64 = .{ .values = out, .def_levels = s.def_levels, .max_def = s.max_def, .has_nulls = s.has_nulls } };
}

fn evalCoalesce(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    args: []const *ast.Expr,
    result_type: ast.Type,
    c_dec: ?ast.Dec,
) Error!Batch.Column {
    // The kernels below serve the common `coalesce(column, literal | column)`; any other arguments, as many as given,
    // take the general form.
    // A NULL or a BOOLEAN literal is no default value a kernel reads, and a DECIMAL meeting a DOUBLE converts from
    // its exact unscaled integer (`decimalToDouble`), never the decoder's double-rounded f64 view.
    const fast = args.len == 2 and args[0].* == .col_ref and
        ((args[1].* == .literal and args[1].literal != .null_ and args[1].literal != .bool_) or args[1].* == .col_ref) and
        !(result_type == .f64 and (args[0].typeOf() == .dec or args[1].typeOf() == .dec));
    if (!fast) return evalCoalesceAny(arena, batch, column_lookup, args, result_type, c_dec);

    // `coalesce(col, X)`. X is either a literal (the original form —
    // "use literal default for null rows") or another column ref
    // ("walk to the second column for null rows"). Cases dispatched
    // separately because the kernels touch different shapes.
    return switch (args[1].*) {
        .literal => |lit| try evalCoalesceColLit(arena, batch, column_lookup, args[0].col_ref, lit, result_type, c_dec),
        .col_ref => |rhs_ref| try evalCoalesceColCol(
            arena,
            batch,
            column_lookup,
            args[0].col_ref,
            rhs_ref,
            result_type,
            c_dec,
        ),
        else => unreachable,
    };
}

/// `coalesce` over any arguments: each evaluated, NULLs kept, over just the rows every earlier one left NULL, so its
/// faults (`coalesce(a, 100 / b)` where `b` is 0) count only where it is the answer; its present values are taken.
fn evalCoalesceAny(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    args: []const *ast.Expr,
    result_type: ast.Type,
    c_dec: ?ast.Dec,
) Error!Batch.Column {
    const n = batch.num_rows;
    var remaining = if (batch.sel) |s| try s.cloneAlloc(arena) else try selection.SelectionVector.init(arena, n);
    var result = try RowAssembly.init(arena, n, result_type, c_dec);
    for (args) |arg| {
        if (!remaining.any()) break;
        const col = try evalGroupKeyExpr(arena, &batch.restrictedTo(&remaining), column_lookup, arg.*);
        try result.take(&remaining, col, arg.*);
        for (result.def, 0..) |d, i| if (d == 1) remaining.set(i, false);
    }
    return result.finish();
}

fn evalCoalesceColLit(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    col_ref: ast.ColRef,
    lit: ast.Literal,
    result_type: ast.Type,
    c_dec: ?ast.Dec,
) Error!Batch.Column {
    const pos = column_lookup[col_ref.col_idx] orelse return error.BadColumn;
    const col = batch.cols[pos];

    // Reject nested (LIST/MAP). Null def levels are FINE here — coalesce
    // exists precisely to handle them.
    switch (col) {
        inline else => |cc| if (cc.max_rep > 0) return error.NestedNotSupported,
    }

    return switch (result_type) {
        .i64 => .{ .i64 = .{
            .values = try firstPresent(i64, arena, col, try coalesceI64(arena, col, col_ref), &.{try defaultI64(lit)}),
        } },
        .f64 => .{ .f64 = .{
            .values = try firstPresent(f64, arena, col, try coalesceF64(arena, col, col_ref), &.{try defaultF64(lit)}),
        } },
        .str => .{ .string = .{
            .values = try firstPresent([]const u8, arena, col, try strValues(arena, col), &.{try defaultStr(lit)}),
        } },
        .dec => blk: {
            const ref: ast.Expr = .{ .col_ref = col_ref };
            if (c_dec) |spec| {
                const a = try decColumnAt(arena, try exactView(col, ref), ref, spec.scale, batch.sel);
                const one = try literalAsColumn(arena, lit, 1);
                const fallback = try decColumnAt(arena, one, .{ .literal = lit }, spec.scale, null);
                const out = try firstPresent(i128, arena, .{ .i128 = a }, a.values, fallback.values[0..1]);
                break :blk .{ .i128 = .{ .values = try checkBound(out, spec, batch.sel) } };
            }
            const a = try widenToI128(arena, col, ref);
            const fv: i128 = switch (lit) {
                .i64 => |v| v,
                .i128 => |v| v,
                else => return error.TypeMismatch,
            };
            const out = try firstPresent(i128, arena, .{ .i128 = a }, a.values, &.{fv});
            break :blk .{ .i128 = .{ .values = out } };
        },
    };
}

/// The column a reference evaluates from, exact: a DECIMAL column's unscaled view, any other as decoded.
fn exactView(col: Batch.Column, e: ast.Expr) Error!Batch.Column {
    return if (e.typeOf() == .dec) exactColumn(col) else col;
}

fn checkBound(values: []i128, spec: ast.Dec, sel: ?*const selection.SelectionVector) Error![]i128 {
    const bound = spec.bound();
    for (values, 0..) |v, i| if (v >= bound or v <= -bound) {
        if (sel != null and !sel.?.isActive(i)) continue;
        return error.DecimalOverflow;
    };
    return values;
}

/// Two-column coalesce: per row, col_a's value if present, otherwise col_b's, otherwise NULL.
/// Strings borrow the source batch's values, which live in the same arena as the output.
fn evalCoalesceColCol(
    arena: std.mem.Allocator,
    batch: *const Batch,
    column_lookup: []const ?usize,
    lhs_ref: ast.ColRef,
    rhs_ref: ast.ColRef,
    result_type: ast.Type,
    c_dec: ?ast.Dec,
) Error!Batch.Column {
    const pos_a = column_lookup[lhs_ref.col_idx] orelse return error.BadColumn;
    const pos_b = column_lookup[rhs_ref.col_idx] orelse return error.BadColumn;
    const col_a = batch.cols[pos_a];
    const col_b = batch.cols[pos_b];

    // Reject nested. Nullable is FINE (it's the whole point).
    switch (col_a) {
        inline else => |c| if (c.max_rep > 0) return error.NestedNotSupported,
    }
    switch (col_b) {
        inline else => |c| if (c.max_rep > 0) return error.NestedNotSupported,
    }

    const levels = try bothNull(arena, col_a, col_b);
    const has_nulls = levels != null;
    return switch (result_type) {
        .i64 => .{ .i64 = .{
            .values = try firstPresent(
                i64,
                arena,
                col_a,
                try coalesceI64(arena, col_a, lhs_ref),
                try coalesceI64(arena, col_b, rhs_ref),
            ),
            .def_levels = levels,
            .max_def = 1,
            .has_nulls = has_nulls,
        } },
        .f64 => .{ .f64 = .{
            .values = try firstPresent(
                f64,
                arena,
                col_a,
                try coalesceF64(arena, col_a, lhs_ref),
                try coalesceF64(arena, col_b, rhs_ref),
            ),
            .def_levels = levels,
            .max_def = 1,
            .has_nulls = has_nulls,
        } },
        .str => .{ .string = .{
            .values = try firstPresent(
                []const u8,
                arena,
                col_a,
                try strValues(arena, col_a),
                try strValues(arena, col_b),
            ),
            .def_levels = levels,
            .max_def = 1,
            .has_nulls = has_nulls,
        } },
        .dec => blk: {
            const ea: ast.Expr = .{ .col_ref = lhs_ref };
            const eb: ast.Expr = .{ .col_ref = rhs_ref };
            if (c_dec) |spec| {
                const a = try decColumnAt(arena, try exactView(col_a, ea), ea, spec.scale, batch.sel);
                const b = try decColumnAt(arena, try exactView(col_b, eb), eb, spec.scale, batch.sel);
                const out = try firstPresent(i128, arena, .{ .i128 = a }, a.values, b.values);
                // A both-null row holds col_b's placeholder, which the bound check must not read as a value.
                const sel = if (levels) |l| try presentRows(arena, l, batch.sel) else batch.sel;
                break :blk .{ .i128 = .{
                    .values = try checkBound(out, spec, sel),
                    .def_levels = levels,
                    .max_def = 1,
                    .has_nulls = has_nulls,
                } };
            }
            const a = try widenToI128(arena, col_a, ea);
            const b = try widenToI128(arena, col_b, eb);
            const out = try firstPresent(i128, arena, .{ .i128 = a }, a.values, b.values);
            break :blk .{ .i128 = .{
                .values = out,
                .def_levels = levels,
                .max_def = 1,
                .has_nulls = has_nulls,
            } };
        },
    };
}

/// Definition levels (max_def 1) for the rows where both operands are null; null when there are none.
fn bothNull(arena: std.mem.Allocator, a: Batch.Column, b: Batch.Column) Error!?[]u32 {
    if (!colHasNulls(a) or !colHasNulls(b)) return null;
    const rows = colLen(a);
    var any = false;
    for (0..rows) |i| if (rowIsNull(a, i) and rowIsNull(b, i)) {
        any = true;
        break;
    };
    if (!any) return null;
    const levels = try arena.alloc(u32, rows);
    for (levels, 0..) |*l, i| l.* = @intFromBool(!(rowIsNull(a, i) and rowIsNull(b, i)));
    return levels;
}

/// `sel` narrowed to the rows `levels` holds present.
fn presentRows(
    arena: std.mem.Allocator,
    levels: []const u32,
    sel: ?*const selection.SelectionVector,
) Error!*const selection.SelectionVector {
    const out = try arena.create(selection.SelectionVector);
    out.* = try selection.SelectionVector.init(arena, levels.len);
    for (levels, 0..) |l, i| if (l == 0 or (sel != null and !sel.?.isActive(i))) out.set(i, false);
    return out;
}

/// A column's rows, however it holds them: one held by its codes alone has no values to count.
fn colLen(col: Batch.Column) usize {
    return switch (col) {
        inline else => |c| c.rowCount(),
    };
}

fn defaultI64(lit: ast.Literal) Error!i64 {
    return switch (lit) {
        .i64 => |v| v,
        else => error.TypeMismatch,
    };
}

fn defaultF64(lit: ast.Literal) Error!f64 {
    return switch (lit) {
        .i64 => |v| @floatFromInt(v),
        .i128 => |v| @floatFromInt(v),
        .f64 => |v| v,
        // A DOUBLE column's default `0.0` is a DECIMAL literal, which DuckDB casts to DOUBLE for the result.
        .dec => |d| d.f,
        else => error.TypeMismatch,
    };
}

fn defaultStr(lit: ast.Literal) Error![]const u8 {
    return switch (lit) {
        .str => |v| v,
        else => error.TypeMismatch,
    };
}

/// A coalesce operand in the i64 lane. An unsigned column in the i32 lane zero-extends: sign-extended, a UINT32
/// value of 2^31 or more came back negative.
fn coalesceI64(arena: std.mem.Allocator, col: Batch.Column, ref: ast.ColRef) Error![]const i64 {
    return switch (col) {
        .i32, .i64 => widenColRefToI64(arena, col, ref),
        else => error.TypeMismatch,
    };
}

fn coalesceF64(arena: std.mem.Allocator, col: Batch.Column, ref: ast.ColRef) Error![]const f64 {
    return switch (col) {
        .i32, .i64 => blk: {
            const ints = try widenColRefToI64(arena, col, ref);
            const out = try arena.alloc(f64, ints.len);
            for (ints, out) |v, *o| o.* = @floatFromInt(v);
            break :blk out;
        },
        .f32 => |c| blk: {
            const out = try arena.alloc(f64, c.values.len);
            for (c.values, out) |v, *o| o.* = v;
            break :blk out;
        },
        .f64 => |c| c.values,
        else => error.TypeMismatch,
    };
}

/// Per row, `a_vals` where `a` is present, else `b_vals` (one element: a literal). Where `b_vals` is a column's null
/// slot, the caller's levels mark the row NULL. PLAIN-encoded OPTIONAL columns leave null slots as placeholders, so
/// the def levels decide, never the values.
fn firstPresent(
    comptime T: type,
    arena: std.mem.Allocator,
    a: Batch.Column,
    a_vals: []const T,
    b_vals: []const T,
) Error![]T {
    const out = try arena.alloc(T, a_vals.len);
    const step: usize = @intFromBool(b_vals.len > 1);
    for (out, a_vals, 0..) |*o, va, i| o.* = if (!rowIsNull(a, i)) va else b_vals[i * step];
    return out;
}

/// Hand-coded kernel for binary arithmetic. Comptime-specialized per
/// (T, op) — the inner loop is straight-line scalar code that the
/// optimizer can vectorize. Division by zero in integer types returns
/// an error; in float it yields the IEEE-754 default (Inf / NaN), as
/// is conventional in numeric kernels.
fn applyKernel(
    comptime T: type,
    arena: std.mem.Allocator,
    op: ast.Op,
    a: []const T,
    b: []const T,
    consumed: Consumed,
) Error![]T {
    std.debug.assert(a.len == b.len);
    const out = try arena.alloc(T, a.len);
    try applyKernelInto(T, out, op, a, b, consumed);
    return out;
}

/// `applyKernel` into `out`, which the register evaluator owns and which must not overlap `a` or `b`: after a fault is
/// flagged the rows are read again to find the first consumed one.
pub fn applyKernelInto(
    comptime T: type,
    out: []T,
    op: ast.Op,
    a: []const T,
    b: []const T,
    consumed: Consumed,
) Error!void {
    std.debug.assert(a.len == b.len and out.len == a.len);
    if (@typeInfo(T) == .int) switch (op) {
        .add => return checkedIntKernel(T, .add, out, a, b, consumed),
        .sub => return checkedIntKernel(T, .sub, out, a, b, consumed),
        .mul => return checkedIntKernel(T, .mul, out, a, b, consumed),
        else => {},
    };
    switch (op) {
        .add => for (a, b, 0..) |x, y, i| {
            out[i] = x + y;
        },
        .sub => for (a, b, 0..) |x, y, i| {
            out[i] = x - y;
        },
        .mul => for (a, b, 0..) |x, y, i| {
            out[i] = x * y;
        },
        .neg => if (@typeInfo(T) == .int) return error.TypeMismatch else for (b, 0..) |y, i| {
            out[i] = -y;
        },
        .div, .intdiv, .mod => if (@typeInfo(T) == .int) {
            // A zero divisor or minInt / -1 leaves a 0 and a flag; then, as for + - *, only a consumed row fails.
            // (minInt % -1 is 0 and no fault.)
            var faulted = false;
            for (a, b, 0..) |x, y, i| {
                const bad = y == 0 or (op != .mod and x == std.math.minInt(T) and y == -1);
                faulted = faulted or bad;
                out[i] = if (bad or (op == .mod and y == -1)) 0 else if (op == .mod) @rem(x, y) else @divTrunc(x, y);
            }
            if (faulted) try firstConsumedFault(T, op, a, b, consumed);
        } else if (op == .mod) {
            for (a, b, 0..) |x, y, i| out[i] = floatRem(T, x, y);
        } else {
            var zero = false;
            for (a, b, 0..) |x, y, i| {
                zero = zero or y == 0;
                out[i] = x / y;
            }
            // `/` of a DOUBLE by zero is infinity or NaN; `//` of one is DuckDB's division-by-zero error.
            if (zero and op == .intdiv) for (b, 0..) |y, i| if (y == 0 and consumed.has(i)) return error.DivisionByZero;
        },
        // String concat is dispatched via concatKernel — should never
        // reach the numeric kernel.
        .concat => return error.TypeMismatch,
    }
}

/// Refuse a nested (repeated) operand: arithmetic over a list's elements has no row to put its result in.
fn rejectNested(col: Batch.Column) Error!void {
    switch (col) {
        inline else => |c| if (c.max_rep > 0) return error.NestedNotSupported,
    }
}

/// `out` under the null layout of `src`, the column it was converted from row for row.
fn withNullsOf(out: Batch.Column, src: Batch.Column) Batch.Column {
    var r = out;
    switch (r) {
        inline else => |*c| switch (src) {
            inline else => |sc| {
                c.def_levels = sc.def_levels;
                c.max_def = sc.max_def;
                c.has_nulls = sc.has_nulls;
            },
        },
    }
    return r;
}

/// Each row's dictionary value, widened; a row whose code has no entry is NULL and gets 0.
fn gatherDict(comptime Out: type, comptime In: type, comptime unsigned: bool, arena: std.mem.Allocator, codes: []const u32, dict: []const In) Error![]Out {
    const out = try arena.alloc(Out, codes.len);
    if (dict.len == 0) {
        @memset(out, 0);
    } else {
        for (codes, out) |k, *o| o.* = if (k < dict.len) (if (unsigned) @as(u32, @bitCast(dict[k])) else dict[k]) else 0;
    }
    return out;
}

/// `widenToI64` for a column reference: an unsigned column in the i32 lane zero-extends.
pub fn widenColRefToI64(arena: std.mem.Allocator, col: Batch.Column, c: ast.ColRef) Error![]i64 {
    if (c.unsigned_32 and col == .i32) {
        const ic = col.i32;
        if (ic.codesOnly()) return gatherDict(i64, i32, true, arena, ic.codes.?, ic.dict);
        const out = try arena.alloc(i64, ic.values.len);
        for (ic.values, 0..) |v, i| out[i] = @as(u32, @bitCast(v));
        return out;
    }
    return widenToI64(arena, col);
}

pub fn widenToI64(arena: std.mem.Allocator, col: Batch.Column) Error![]i64 {
    return switch (col) {
        .i32 => |c| if (c.codesOnly()) gatherDict(i64, i32, false, arena, c.codes.?, c.dict) else blk: {
            const out = try arena.alloc(i64, c.values.len);
            for (c.values, 0..) |v, i| out[i] = v;
            break :blk out;
        },
        // Already i64 — borrow the underlying values, no copy. Source
        // and destination live in the same arena (the per-RG decode
        // arena), so the borrow lives exactly as long as it needs to.
        // Pre-fix this was alloc + memcpy; profile (2026-05-07) showed
        // 14% of decode-heavy aggregate CPU was spent in this memcpy
        // for queries like `sum(int64_col)`.
        .i64 => |c| if (c.codesOnly()) gatherDict(i64, i64, false, arena, c.codes.?, c.dict) else @constCast(c.values),
        // BOOLEAN → 0/1 so it flows through the i64 aggregate path
        // (count/sum/min/max). Null slots carry a placeholder the caller's
        // selection mask has already cleared.
        .boolean => |c| blk: {
            const out = try arena.alloc(i64, c.values.len);
            for (c.values, 0..) |v, i| out[i] = @intFromBool(v);
            break :blk out;
        },
        else => return error.TypeMismatch,
    };
}

/// A text column's values by row: borrowed where the column holds them (BYTE_ARRAY is the only physical type that
/// maps to `Type.str`, so nothing widens), and gathered by code where it holds only codes, as the number lanes are
/// (`widenToI64`, `widenToF64`). A code past the dictionary is a NULL row's and reads as empty.
fn strValues(arena: std.mem.Allocator, col: Batch.Column) Error![]const []const u8 {
    const c = switch (col) {
        .string => |c| c,
        else => return error.TypeMismatch,
    };
    if (!c.codesOnly()) return c.values;
    const out = try arena.alloc([]const u8, c.codes.?.len);
    for (c.codes.?, out) |k, *o| o.* = if (k < c.dict.len) c.dict[k] else "";
    return out;
}

pub fn widenToF64(arena: std.mem.Allocator, col: Batch.Column) Error![]f64 {
    return switch (col) {
        .f32 => |c| if (c.codesOnly()) gatherDict(f64, f32, false, arena, c.codes.?, c.dict) else blk: {
            const out = try arena.alloc(f64, c.values.len);
            for (c.values, 0..) |v, i| out[i] = v;
            break :blk out;
        },
        // Already f64 — borrow, don't copy. See widenToI64 for the
        // why. (Same fix; same 14% memcpy.)
        .f64 => |c| if (c.codesOnly()) gatherDict(f64, f64, false, arena, c.codes.?, c.dict) else @constCast(c.values),
        // The col_ref's expr_type only resolves to .f64 for FLOAT or
        // DOUBLE physical types — a parser invariant. If we end up
        // here for INT32/INT64 it means evalAs is being called with
        // a target that doesn't match the column.
        else => return error.TypeMismatch,
    };
}

// ============================================================
// Tests
// ============================================================

const testing = std.testing;

test "least and greatest skip NULLs, are NULL only where every argument is, and put NaN above every number" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const xs = [_]i64{ 1, 0, 3, 0 };
    const xd = [_]u32{ 1, 0, 1, 0 };
    const ys = [_]i64{ 2, 0, 0, 5 };
    const yd = [_]u32{ 1, 0, 0, 1 };
    const cols = [_]Batch.Column{
        .{ .i64 = .{ .values = &xs, .def_levels = &xd, .max_def = 1 } },
        .{ .i64 = .{ .values = &ys, .def_levels = &yd, .max_def = 1 } },
    };
    const batch: Batch = .{ .cols = &cols, .num_rows = 4 };
    const lookup = [_]?usize{ 0, 1 };
    var x: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    var y: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } };
    const args = [_]*ast.Expr{ &x, &y };
    const least = try evalExpr(a, &batch, &lookup, .{ .call = .{ .func = .least, .args = &args, .result_type = .i64, .depth = 2 } });
    try testing.expectEqualSlices(u32, &.{ 1, 0, 1, 1 }, least.i64.def_levels.?);
    try testing.expectEqual(@as(i64, 1), least.i64.values[0]);
    try testing.expectEqual(@as(i64, 3), least.i64.values[2]);
    try testing.expectEqual(@as(i64, 5), least.i64.values[3]);
    const most = try evalExpr(a, &batch, &lookup, .{ .call = .{ .func = .greatest, .args = &args, .result_type = .i64, .depth = 2 } });
    try testing.expectEqual(@as(i64, 2), most.i64.values[0]);
    // NaN is above every number: it wins greatest and loses least.
    const nan = std.math.nan(f64);
    try testing.expect(belowNanLast(1, nan) and !belowNanLast(nan, 1) and !belowNanLast(nan, nan));
}

test "casts round as DuckDB does: a DOUBLE to the even integer, a DECIMAL half away from zero" {
    for ([_][2]f64{ .{ 2.5, 2 }, .{ 3.5, 4 }, .{ -2.5, -2 }, .{ -3.5, -4 }, .{ 0.5, 0 }, .{ 2.4999, 2 }, .{ 2.5001, 3 }, .{ -0.5, 0 } }) |c| {
        try testing.expectEqual(c[1], roundHalfEven(c[0]));
    }
    for ([_][3]i128{ .{ 250, 100, 3 }, .{ -250, 100, -3 }, .{ 249, 100, 2 }, .{ 5, 10, 1 }, .{ -5, 10, -1 }, .{ 4, 10, 0 }, .{ 2675, 10, 268 } }) |c| {
        try testing.expectEqual(c[2], divRoundHalfAway(c[0], c[1]));
    }
    // A DOUBLE that rounds outside the type, NaN and the infinities are conversion errors.
    try testing.expectEqual(@as(i64, 2147483647), try doubleAsInt(.i32, 2147483647.0));
    try testing.expectEqual(@as(i64, -2147483648), try doubleAsInt(.i32, -2147483648.4));
    try testing.expectError(error.ConversionOutOfRange, doubleAsInt(.i32, 2147483648.0));
    try testing.expectError(error.ConversionOutOfRange, doubleAsInt(.i8, 127.5));
    try testing.expectError(error.ConversionOutOfRange, doubleAsInt(.i64, 0x1p63));
    try testing.expectEqual(@as(i64, std.math.minInt(i64)), try doubleAsInt(.i64, -0x1p63));
    try testing.expectError(error.ConversionOutOfRange, doubleAsInt(.i64, std.math.nan(f64)));
    try testing.expectError(error.ConversionOutOfRange, doubleAsInt(.i16, std.math.inf(f64)));
}

/// `func(text, extra...)` through the string kernel, the extra arguments literals.
fn stringFn(func: ast.Func, text: []const u8, extra: []const ast.Expr) ![]const u8 {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const args = try a.alloc(*ast.Expr, extra.len + 1);
    args[0] = try a.create(ast.Expr);
    args[0].* = .{ .literal = .{ .str = text } };
    for (extra, args[1..]) |e, *slot| {
        slot.* = try a.create(ast.Expr);
        slot.*.* = e;
    }
    const call: ast.Call = .{ .func = func, .args = args, .result_type = .str, .depth = 1 };
    var bytes: std.ArrayList(u8) = .empty;
    var scratch: regex.Scratch = .init(a);
    const mapped = try applyStringFn(a, &bytes, &scratch, call, text);
    // Copy out of the arena the answer lives in.
    return std.testing.allocator.dupe(u8, switch (mapped) {
        .text => |t| t,
        .built => |b| bytes.items[b[0]..b[1]],
    });
}

test "split_part cuts fields left to right, from either end, and an empty separator makes characters" {
    const T = std.testing;
    // DuckDB 2.0.0's answers.
    try T.expectEqualStrings("b", splitPart("a,b,c", ",", 2));
    try T.expectEqualStrings("a", splitPart("a,b,c", ",", 1));
    try T.expectEqualStrings("c", splitPart("a,b,c", ",", -1));
    try T.expectEqualStrings("a", splitPart("a,b,c", ",", -3));
    for ([_]i128{ 0, 4, -4, std.math.maxInt(i64), std.math.minInt(i64) }) |n| try T.expectEqualStrings("", splitPart("a,b,c", ",", n));
    try T.expectEqualStrings("", splitPart("a,,c", ",", 2));
    try T.expectEqualStrings("", splitPart("a,b,", ",", 3));
    try T.expectEqualStrings("abc", splitPart("abc", ",", 1));
    try T.expectEqualStrings("b", splitPart("a::b::c", "::", 2));
    try T.expectEqualStrings("a", splitPart("aaa", "aa", 2));
    try T.expectEqualStrings("日本", splitPart("é,日本,x", ",", 2));
    try T.expectEqualStrings("", splitPart("", ",", 1));
    try T.expectEqualStrings("", splitPart("abc", "abc", 2));
    try T.expectEqualStrings("", splitPart("abc", "abc", -2));
    try T.expectEqualStrings("a", splitPart("abc", "", 1));
    try T.expectEqualStrings("c", splitPart("abc", "", -1));
    try T.expectEqualStrings("日", splitPart("éa日", "", 3));
    try T.expectEqualStrings("", splitPart("abc", "", 4));
    try T.expectEqualStrings("a", splitPart("abc", "", -3));
    try T.expectEqualStrings("", splitPart("abc", "", -4));
    try T.expectEqualStrings("", splitPart("", "", 1));
}

fn expectString(want: []const u8, func: ast.Func, text: []const u8, extra: []const ast.Expr) !void {
    const got = try stringFn(func, text, extra);
    defer std.testing.allocator.free(got);
    try std.testing.expectEqualStrings(want, got);
}

fn intArg(v: i64) ast.Expr {
    return .{ .literal = .{ .i64 = v } };
}

fn strArg(v: []const u8) ast.Expr {
    return .{ .literal = .{ .str = v } };
}

test "substring takes characters as DuckDB does: negative starts from the end, a negative length backwards" {
    // DuckDB 2.0.0's answers for 'héllo wörld' (11 characters, 13 bytes): rows are starts, columns the lengths.
    const s = "héllo wörld";
    const lens = [_]?i64{ null, -3, -1, 0, 1, 3, 5, 100 };
    const table = [_]struct { start: i64, want: [8][]const u8 }{
        .{ .start = -12, .want = .{ s, "", "", "", "", "hé", "héll", s } },
        .{ .start = -5, .want = .{ "wörld", "lo ", " ", "", "w", "wör", "wörld", "wörld" } },
        .{ .start = -1, .want = .{ "d", "örl", "l", "", "d", "d", "d", "d" } },
        .{ .start = 0, .want = .{ s, "", "", "", "", "hé", "héll", s } },
        .{ .start = 1, .want = .{ s, "", "", "", "h", "hél", "héllo", s } },
        .{ .start = 2, .want = .{ "éllo wörld", "h", "h", "", "é", "éll", "éllo ", "éllo wörld" } },
        .{ .start = 11, .want = .{ "d", "örl", "l", "", "d", "d", "d", "d" } },
        .{ .start = 12, .want = .{ "", "rld", "d", "", "", "", "", "" } },
        .{ .start = 13, .want = .{ "", "ld", "", "", "", "", "", "" } },
    };
    for (table) |row| for (lens, row.want) |len, want| {
        if (len) |l| try expectString(want, .substring, s, &.{ intArg(row.start), intArg(l) }) else try expectString(want, .substring, s, &.{intArg(row.start)});
    };
    try expectString("", .substring, "", &.{ intArg(1), intArg(3) });
    try expectString("日本", .substring, "日本語", &.{ intArg(1), intArg(2) });
}

test "substring positive start and length matches charRange on ASCII, multi-byte, invalid UTF-8 and NULL" {
    const samples = [_][]const u8{
        "",
        "abcdef",
        "héllo wörld",
        "日本語😀a",
        "\x80\x80",
        "\x80abc",
        "a\x80b",
        "a\x80",
        "\xC3a\xFF\x80\x81z",
        "ab\xC3\xA9c",
    };
    const starts = [_]i64{ 1, 2, 3, 5, 12, std.math.maxInt(i64) };
    const lens = [_]i64{ 0, 1, 2, 4, 20, std.math.maxInt(i64) };
    for (samples) |s| {
        const n = charCount(s);
        for (starts) |st| for (lens) |ln| {
            const want = charRange(s, n, st, @as(i128, st) + @as(i128, ln) - 1);
            try expectString(want, .substring, s, &.{ intArg(st), intArg(ln) });
        };
    }
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var vals = [_][]const u8{ "hello", "ignored" };
    var defs = [_]u32{ 1, 0 };
    const col: Batch.Column = .{ .string = .{ .values = &vals, .def_levels = &defs, .max_def = 1, .has_nulls = true } };
    var cols = [_]Batch.Column{col};
    const batch: Batch = .{ .cols = &cols, .num_rows = 2 };
    const cr: ast.ColRef = .{ .col_idx = 0, .physical_type = .BYTE_ARRAY, .expr_type = .str, .nullable = true };
    var args = [_]ast.Expr{ .{ .col_ref = cr }, intArg(1), intArg(3) };
    const ptrs = [_]*ast.Expr{ &args[0], &args[1], &args[2] };
    const expr: ast.Expr = .{ .call = .{ .func = .substring, .args = &ptrs, .result_type = .str, .depth = 1 } };
    const out = try evalGroupKeyExpr(arena.allocator(), &batch, &.{0}, expr);
    try std.testing.expectEqualStrings("hel", out.string.values[0]);
    try std.testing.expect(rowIsNull(out, 1));
}

test "upper and lower map code points as DuckDB does, and leave what it leaves" {
    try expectString("ABC DÉF 日本", .upper, "abc déf 日本", &.{});
    try expectString("abc déf 日本", .lower, "ABC DÉF 日本", &.{});
    try expectString("STRAẞE", .upper, "straße", &.{}); // ß -> ẞ, one code point to one
    try expectString("ß", .lower, "ẞ", &.{});
    try expectString("i", .lower, "İ", &.{});
    try expectString("I", .upper, "ı", &.{});
    try expectString("ασ", .lower, "ΑΣ", &.{}); // no final-sigma form
    try expectString("Ǆ", .upper, "ǅ", &.{});
    try expectString("ǰ", .upper, "ǰ", &.{}); // no single upper-case code point
    try expectString("ﬁ", .upper, "ﬁ", &.{});
    try expectString("😀X", .upper, "😀x", &.{});
    try expectString("", .upper, "", &.{});
    try expectString("", .lower, "", &.{});
    try expectString("resource/i-10000123456", .lower, "resource/i-10000123456", &.{});
    try expectString("RESOURCE/I-10000123456", .upper, "RESOURCE/I-10000123456", &.{});
    try expectString("prefix_abc", .lower, "prefix_ABC", &.{});
    try expectString("PREFIX_ABC", .upper, "PREFIX_abc", &.{});
    try expectString("日本", .lower, "日本", &.{});
    try expectString("prefix_日本", .lower, "prefix_日本", &.{});
    try expectString("prefix_abc_日本", .lower, "prefix_ABC_日本", &.{});
    try expectString("ⱥⱥⱥ", .lower, "ȺȺȺ", &.{}); // 2-byte UTF-8 expanding to 3-byte UTF-8
    // Bytes that are not UTF-8 pass through, the rest still maps.
    try expectString("A\xffB", .upper, "a\xffb", &.{});
    try expectString("a\xffb", .lower, "A\xffB", &.{});
    try expectString("\xff", .lower, "\xff", &.{});
    // The mapping table's own spot values (stride-2 pairs, the ends).
    try std.testing.expectEqual(@as(u32, 0x101), case_map.lower(0x100));
    try std.testing.expectEqual(@as(u32, 0x100), case_map.upper(0x101));
    try std.testing.expectEqual(@as(u32, 0x101), case_map.lower(0x101));
    try std.testing.expectEqual(@as(u32, 0x10428), case_map.lower(0x10400));
    try std.testing.expectEqual(@as(u32, 0x10FFFF), case_map.lower(0x10FFFF));
    try std.testing.expectEqual(@as(u32, 0), case_map.upper(0));
}

test "left, right, trim, replace and the pads match DuckDB's answers" {
    const s = "héllo wörld";
    try expectString("hél", .left, s, &.{intArg(3)});
    try expectString("héllo wö", .left, s, &.{intArg(-3)});
    try expectString("", .left, s, &.{intArg(0)});
    try expectString(s, .left, s, &.{intArg(100)});
    try expectString("", .left, s, &.{intArg(-100)});
    try expectString("rld", .right, s, &.{intArg(3)});
    try expectString("lo wörld", .right, s, &.{intArg(-3)});
    try expectString("", .right, s, &.{intArg(0)});
    try expectString(s, .right, s, &.{intArg(100)});
    try expectString("😀😀", .left, "😀😀x", &.{intArg(2)});
    // Unicode's space separators trim, as DuckDB 2.0.0's trim does; tabs, line breaks and zero-width spaces do not.
    try expectString("a b", .trim, "  a b  ", &.{});
    try expectString("a ", .ltrim, "  a ", &.{});
    try expectString("  a", .rtrim, "  a ", &.{});
    try expectString("", .trim, "   ", &.{});
    try expectString("a b", .trim, " \u{a0}\u{2003}a b\u{3000}\u{1680} ", &.{});
    try expectString("a\u{202f}", .ltrim, "\u{a0}\u{205f}a\u{202f}", &.{});
    try expectString("\u{a0}a", .rtrim, "\u{a0}a\u{2000}\u{200a}", &.{});
    try expectString("", .trim, "\u{a0}\u{2009}", &.{});
    for ([_][]const u8{ "\t", "\n", "\r", "\x0b", "\x0c", "\u{85}", "\u{180e}", "\u{200b}", "\u{2028}", "\u{feff}", "\u{2060}", "\u{3164}", "\u{ad}" }) |kept| {
        const text = try std.mem.concat(std.testing.allocator, u8, &.{ kept, "a", kept });
        defer std.testing.allocator.free(text);
        try expectString(text, .trim, text, &.{});
    }
    // A text that is no UTF-8 stops at its first byte that is no space: the lead byte of a space cut short is not one.
    try expectString("\xe2\x80", .trim, "\xe2\x80", &.{});
    try expectString("a\xe2\x80", .rtrim, "a\xe2\x80", &.{});
    try expectString("ba", .replace, "aaa", &.{ strArg("aa"), strArg("b") });
    try expectString("aaaaaa", .replace, "aaa", &.{ strArg("a"), strArg("aa") });
    try expectString(s, .replace, s, &.{ strArg(""), strArg("x") });
    try expectString("", .replace, "abcabc", &.{ strArg("abc"), strArg("") });
    try expectString("héllo world", .replace, s, &.{ strArg("ö"), strArg("o") });
    // Padding counts characters, cuts a longer text, and an empty pad only matters when padding is needed.
    try expectString("*-*héllo", .lpad, "héllo", &.{ intArg(8), strArg("*-") });
    try expectString("héllo*-*", .rpad, "héllo", &.{ intArg(8), strArg("*-") });
    try expectString("héllo", .lpad, "héllo", &.{ intArg(5), strArg("*") });
    try expectString("hél", .lpad, "héllo", &.{ intArg(3), strArg("*") });
    try expectString("hél", .rpad, "héllo", &.{ intArg(3), strArg("") });
    try expectString("", .lpad, "héllo", &.{ intArg(0), strArg("*") });
    try expectString("", .lpad, "héllo", &.{ intArg(-1), strArg("*") });
    try expectString("aba", .lpad, "", &.{ intArg(3), strArg("ab") });
    try expectString("日本日héllo", .lpad, "héllo", &.{ intArg(8), strArg("日本") });
    try std.testing.expectError(error.InsufficientPadding, stringFn(.lpad, "héllo", &.{ intArg(8), strArg("") }));
    try std.testing.expectError(error.InsufficientPadding, stringFn(.rpad, "héllo", &.{ intArg(8), strArg("") }));
    // `repeat` is whole copies, nothing for a count that is not positive, and an error past DuckDB's longest text.
    try expectString("ababab", .repeat, "ab", &.{intArg(3)});
    try expectString("日本日本", .repeat, "日本", &.{intArg(2)});
    try expectString("", .repeat, "ab", &.{intArg(0)});
    try expectString("", .repeat, "ab", &.{intArg(-4)});
    try expectString("", .repeat, "", &.{intArg(1_000_000_000_000)});
    try std.testing.expectError(error.ConversionOutOfRange, stringFn(.repeat, "abcdefgh", &.{intArg(2_147_483_647)}));
    // Characters, not bytes, and not grapheme clusters.
    try std.testing.expectEqual(@as(usize, 11), charCount("héllo wörld"));
    try std.testing.expectEqual(@as(usize, 2), charCount("a\u{301}"));
    try std.testing.expectEqual(@as(usize, 5), charCount("👨‍👩‍👧"));
}

test "a text column held by its codes alone reads in an expression as one that holds its values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    // The second row is NULL: its code is past the dictionary, as a join's padded row's is.
    const dict = [_][]const u8{ "hello", "wörld" };
    const codes = [_]u32{ 1, 2, 0, 1 };
    const vals = [_][]const u8{ "wörld", "", "hello", "wörld" };
    const defs = [_]u32{ 1, 0, 1, 1 };
    const cr: ast.ColRef = .{ .col_idx = 0, .physical_type = .BYTE_ARRAY, .expr_type = .str, .nullable = true };
    var args = [_]ast.Expr{ .{ .col_ref = cr }, intArg(2), intArg(3) };
    const ptrs = [_]*ast.Expr{ &args[0], &args[1], &args[2] };
    const expr: ast.Expr = .{ .call = .{ .func = .substring, .args = &ptrs, .result_type = .str, .depth = 1 } };
    var got: [2][]const []const u8 = undefined;
    const whole: Batch.Column = .{
        .string = .{ .values = &vals, .def_levels = &defs, .max_def = 1, .has_nulls = true },
    };
    var by_code = whole;
    by_code.string.values = &.{};
    by_code.string.codes = &codes;
    by_code.string.dict = &dict;
    for (&got, [_]Batch.Column{ whole, by_code }) |*out, col| {
        var cols = [_]Batch.Column{col};
        const batch: Batch = .{ .cols = &cols, .num_rows = 4 };
        out.* = (try evalGroupKeyExpr(arena.allocator(), &batch, &.{0}, expr)).string.values;
    }
    try std.testing.expectEqual(@as(usize, 4), got[1].len);
    for (got[0], got[1], defs) |held, coded, def| if (def == 1) try std.testing.expectEqualStrings(held, coded);
    try std.testing.expectEqualStrings("örl", got[1][0]);
}

test "ascii and chr: the first code point of a text, and the text of a code point" {
    try std.testing.expectEqual(@as(i64, 97), firstCodePoint("abc"));
    try std.testing.expectEqual(@as(i64, 0), firstCodePoint(""));
    try std.testing.expectEqual(@as(i64, 0xE9), firstCodePoint("é"));
    try std.testing.expectEqual(@as(i64, 0x65E5), firstCodePoint("日本"));
    try std.testing.expectEqual(@as(i64, 0x1F468), firstCodePoint("👨‍👩‍👧"));
    // A combining mark follows its base, so the first code point is the base.
    try std.testing.expectEqual(@as(i64, 'e'), firstCodePoint("e\u{301}"));
    var buf: [4]u8 = undefined;
    try std.testing.expectEqualStrings("a", codePointText(&buf, 97).?);
    try std.testing.expectEqualStrings("\x00", codePointText(&buf, 0).?);
    try std.testing.expectEqualStrings("€", codePointText(&buf, 0x20AC).?);
    try std.testing.expectEqualStrings("\u{10FFFF}", codePointText(&buf, 0x10FFFF).?);
    // None past Unicode's last code point, below zero or among the surrogates.
    try std.testing.expect(codePointText(&buf, 0x110000) == null);
    try std.testing.expect(codePointText(&buf, -1) == null);
    try std.testing.expect(codePointText(&buf, 0xD800) == null);
    try std.testing.expect(codePointText(&buf, 0xDFFF) == null);
    try std.testing.expect(codePointText(&buf, 2_147_483_647) == null);
}
