//! The register evaluator for a numeric aggregate argument, over the flat program (EXPR-CORE §4.2).
//!
//! It runs one root of a `Program` over a batch in windows: one forward loop over the instructions the root reads, each
//! window's results in a few registers a liveness pass shares, so memory follows the registers an expression needs and
//! not its length. It is **forced only**: a program whose `registers` flag is off, and every argument it cannot take,
//! stay on the tree evaluator (`eval.evalExpr`) byte for byte; nothing selects it automatically.
//!
//! What it takes (`Reason` names what it declines): `+ - * / % //` and DOUBLE negation over INT32, INT64, BOOLEAN,
//! FLOAT and DOUBLE flat columns and literals, in the lanes the binder gave. A DECIMAL, a string, a call, a CASE, a
//! nested or dictionary-coded or unsigned 64-bit column is the tree's.
//!
//! **Which fault wins is the tree's.** A node's kernel computes every row of a window; its flag, when set, sends one
//! scan over the rows the node *consumes* (`wanted` and present operands) to the first fault, so a NULL operand, a row
//! the filter dropped and a placeholder never fail a query (`eval.Consumed`). The kernels are the tree's own
//! (`applyKernelInto`, `narrowRangeValues`, `narrowMinOverflowRows`), so a node reports what it always reported. The
//! tree runs node by node over the whole batch and a window runs all nodes over some rows, so which of two failing
//! nodes is reported can differ. A fault in any window therefore discards every window's results and replays the batch
//! as **one window, nodes in array order, which is the tree's order** (the program is built left before right, a shared
//! node at its first use). That is `foldExactWindows`'s rule made general.
//!
//! **Memory** is drawn from the allocator the caller passes, which on every aggregate route is the row group's arena on
//! the query's ledger: the plan, the output column, then one block holding every register, the validity words and the
//! two constant scratch registers. The block is given back when the pass ends, on every path, so a replay draws the
//! batch's block in place of the window's.

const std = @import("std");
const ast = @import("ast.zig");
const eval = @import("eval.zig");
const filter_eval = @import("../filter/eval.zig");
const selection = @import("../filter/selection.zig");
const program_mod = @import("program.zig");
const vec = @import("vec.zig");
const path_registry = @import("../path_registry.zig");
const Atomic = @import("../wasm_atomic.zig").Value;

const Batch = filter_eval.Batch;
const Program = program_mod.Program;

pub const Error = eval.Error;

/// Why a root stays on the tree. Counted apart from the roots that ran, so a fallback is never coverage.
pub const Reason = enum {
    /// A node the register program has no instruction for: a call, a CASE, a predicate, DECIMAL or string arithmetic.
    shape,
    /// An operand whose lane does not convert to its operator's (a DOUBLE operand of an integer node).
    lane,
    /// A column the batch does not hold, or holds as something other than the lane's values.
    column,
    /// A dictionary-coded column: the tree materializes it, and keeps doing so.
    coded,
    /// A repeated (nested) column.
    nested,
    /// A selection that does not cover the batch's rows.
    selection,
    /// An unsigned 64-bit column, whose range check depends on where the tree first consumes it.
    unsigned_64,
    /// A batch of no rows.
    empty,
};
const reasons = @typeInfo(Reason).@"enum".field_names.len;

/// Process-wide totals: roots that ran on registers, those that stayed on the tree (by reason), windows run, and
/// batches replayed after a fault. Counted always, read by tests.
pub const counters = struct {
    pub var ran: Atomic(u64) = .init(0);
    pub var windows: Atomic(u64) = .init(0);
    pub var replays: Atomic(u64) = .init(0);
    /// A replay that found no fault: the windows and the whole batch disagreed. Never expected.
    pub var replay_clean: Atomic(u64) = .init(0);
    pub var declined: [reasons]Atomic(u64) = @splat(.init(0));

    pub fn reset() void {
        ran.store(0, .monotonic);
        windows.store(0, .monotonic);
        replays.store(0, .monotonic);
        replay_clean.store(0, .monotonic);
        for (&declined) |*d| d.store(0, .monotonic);
    }

    pub fn declinedFor(r: Reason) u64 {
        return declined[@backingInt(r)].load(.monotonic);
    }

    pub fn declinedTotal() u64 {
        var total: u64 = 0;
        for (&declined) |*d| total += d.load(.monotonic);
        return total;
    }
};

const none: u32 = std.math.maxInt(u32);

/// A value an instruction reads: another instruction's cell, or a literal's bits (`Plan.consts`) in the lane read.
const Operand = union(enum) { cell: u32, konst: u32 };

const Kind = enum { leaf, conv, bin };

const Instr = struct {
    kind: Kind,
    /// The program node it is for, which a fault is reported against.
    node: u32,
    lane: vec.Lane,
    dst: u32,
    a: Operand = .{ .cell = 0 },
    b: Operand = .{ .cell = 0 },
    op: ast.Op = .add,
    /// The binder's SQL integer type, for the narrow-type checks.
    int: ?ast.IntType = null,
    /// A leaf's column, as a position in the batch.
    pos: u32 = 0,
    unsigned_32: bool = false,
};

/// One value an instruction defines: where it lives, and what is known of it before any row is read.
const Cell = struct {
    lane: vec.Lane,
    /// A value register, or `none` for a borrowed column window or the output.
    reg: u32 = none,
    /// A validity register, or `none` when the value cannot hold NULL.
    bits: u32 = none,
    /// The column it comes from may hold NULL, or an operand it is computed from may.
    nullable: bool,
    last_use: u32 = 0,
    /// Allocation only: its registers have gone back to the free lists.
    freed: bool = false,
};

const Plan = struct {
    instrs: []Instr,
    cells: []Cell,
    consts: []u64,
    /// What was allocated for each, of which the three above are the used part: the allocator is given back these.
    instr_mem: []Instr,
    cell_mem: []Cell,
    const_mem: []u64,
    regs: u32,
    bit_regs: u32,
    /// The root's cell: its instruction writes the output.
    root: u32,
    lane: vec.Lane,
    /// The root may hold NULL, so the result carries definition levels.
    nullable: bool,

    /// Bytes a row of a window needs in registers, which sizes the window.
    fn liveBytesPerRow(self: Plan) usize {
        return (self.regs + 2) * 8 + (self.bit_regs + 1 + 7) / 8 + 1;
    }

    fn release(self: Plan, arena: std.mem.Allocator) void {
        arena.free(self.const_mem);
        arena.free(self.cell_mem);
        arena.free(self.instr_mem);
    }
};

const Compiled = union(enum) { plan: Plan, declined: Reason };

/// The forced root of `e`: its node in a program that asks for registers.
pub fn forcedRoot(e: ast.Expr) ?*const ast.Ref {
    const ref = switch (e) {
        .binop => |b| b.ref orelse return null,
        else => return null,
    };
    return if (ref.program.registers) ref else null;
}

fn kindLane(k: program_mod.Kind) ?vec.Lane {
    return switch (k) {
        .i64 => .i64,
        .f64 => .f64,
        else => null,
    };
}

const Compiler = struct {
    prog: *const Program,
    batch: *const Batch,
    lookup: []const ?usize,
    instrs: std.ArrayList(Instr),
    cells: std.ArrayList(Cell),
    consts: std.ArrayList(u64),
    /// Per node, the cell of its own lane and of its DOUBLE conversion; `none` until asked for.
    nat: []u32,
    conv: []u32,
    declined: Reason = .shape,

    const Declined = error{Declined};

    fn decline(self: *Compiler, why: Reason) Declined {
        self.declined = why;
        return error.Declined;
    }

    fn newCell(self: *Compiler, lane: vec.Lane, nullable: bool) u32 {
        self.cells.appendAssumeCapacity(.{ .lane = lane, .nullable = nullable });
        return @intCast(self.cells.items.len - 1);
    }

    fn konst(self: *Compiler, bits: u64) Operand {
        self.consts.appendAssumeCapacity(bits);
        return .{ .konst = @intCast(self.consts.items.len - 1) };
    }

    /// The batch position of the column a leaf reads, held to what a register load reads without the tree's help.
    fn column(self: *Compiler, c: ast.ColRef) Declined!u32 {
        if (c.expr_type != .i64 and c.expr_type != .f64) return self.decline(.shape);
        if (c.unsigned_64) return self.decline(.unsigned_64);
        if (c.col_idx >= self.lookup.len) return self.decline(.column);
        const pos = self.lookup[c.col_idx] orelse return self.decline(.column);
        if (pos >= self.batch.cols.len) return self.decline(.column);
        const n = self.batch.num_rows;
        switch (self.batch.cols[pos]) {
            inline else => |col, tag| {
                if (col.max_rep > 0) return self.decline(.nested);
                if (col.codes != null) return self.decline(.coded);
                if (col.levels_only_rows != 0 or col.hist != null) return self.decline(.column);
                if (col.values.len < n) return self.decline(.column);
                if (col.def_levels) |d| if (d.len < n) return self.decline(.column);
                const ok = switch (c.expr_type) {
                    .i64 => tag == .i32 or tag == .i64 or tag == .boolean,
                    else => tag == .f32 or tag == .f64,
                };
                if (!ok) return self.decline(.column);
            },
        }
        return @intCast(pos);
    }

    fn nullableCol(self: *Compiler, pos: u32) bool {
        return switch (self.batch.cols[pos]) {
            inline else => |col| col.def_levels != null and col.max_def > 0,
        };
    }

    /// Whether a leaf of lane `lane` reads the column's own values in place.
    fn borrows(self: *Compiler, ins: Instr) bool {
        return switch (self.batch.cols[ins.pos]) {
            .i64 => ins.lane == .i64,
            .f64 => ins.lane == .f64,
            else => false,
        };
    }

    /// The operand `j` as lane `want`, emitting the load or conversion it needs the first time it is asked for. Nothing
    /// emitted can fail at run time: a column that could has been declined here.
    fn operand(self: *Compiler, j: u32, want: vec.Lane) Declined!Operand {
        const n = self.prog.nodes[j];
        switch (n.tag) {
            .lit => switch (self.prog.attrs[n.aux].lit) {
                .i64 => |v| return switch (want) {
                    .i64 => self.konst(@bitCast(v)),
                    .f64 => self.konst(@bitCast(@as(f64, @floatFromInt(v)))),
                    else => self.decline(.lane),
                },
                .f64 => |v| return if (want == .f64) self.konst(@bitCast(v)) else self.decline(.lane),
                // An exact literal in DOUBLE arithmetic is its correctly rounded double, as the tree reads it.
                .dec => |d| return if (want == .f64) self.konst(@bitCast(d.f)) else self.decline(.lane),
                .str => return self.decline(.shape),
            },
            .col => {
                const c = self.prog.attrs[n.aux].col;
                const pos = try self.column(c);
                const natural: vec.Lane = if (c.expr_type == .i64) .i64 else .f64;
                if (want != natural and !(natural == .i64 and want == .f64)) return self.decline(.lane);
                const slot = if (want == natural) &self.nat[j] else &self.conv[j];
                if (slot.* == none) {
                    slot.* = self.newCell(want, self.nullableCol(pos));
                    self.instrs.appendAssumeCapacity(.{
                        .kind = .leaf,
                        .node = j,
                        .lane = want,
                        .dst = slot.*,
                        .pos = pos,
                        .unsigned_32 = c.unsigned_32,
                    });
                }
                return .{ .cell = slot.* };
            },
            .binop => {
                const natural = kindLane(n.kind) orelse return self.decline(.shape);
                const cell = self.nat[j];
                if (cell == none) return self.decline(.shape);
                if (want == natural) return .{ .cell = cell };
                if (!(natural == .i64 and want == .f64)) return self.decline(.lane);
                if (self.conv[j] == none) {
                    self.conv[j] = self.newCell(.f64, self.cells.items[cell].nullable);
                    // The conversion reads the cell it converts, which therefore lives until it.
                    self.noteUse(.{ .cell = cell }, @intCast(self.instrs.items.len));
                    self.instrs.appendAssumeCapacity(.{
                        .kind = .conv,
                        .node = j,
                        .lane = .f64,
                        .dst = self.conv[j],
                        .a = .{ .cell = cell },
                    });
                }
                return .{ .cell = self.conv[j] };
            },
            else => return self.decline(.shape),
        }
    }

    fn noteUse(self: *Compiler, o: Operand, at: u32) void {
        switch (o) {
            .cell => |c| self.cells.items[c].last_use = at,
            .konst => {},
        }
    }

    fn operandNullable(self: *Compiler, o: Operand) bool {
        return switch (o) {
            .cell => |c| self.cells.items[c].nullable,
            .konst => false,
        };
    }

    /// The instructions of `root` in the order the tree evaluates them: each operand in first-visit, left-before-right
    /// postorder, a node shared with an earlier visit read where it is. The array's order is only a topological one,
    /// and a root's own order is not the array's: another root that registered a shared node first puts it below nodes
    /// this root evaluates before it, and which of two failing nodes is reported follows the order they run in. An
    /// explicit stack walks it, so the depth of an expression costs a frame and no call.
    fn emit(self: *Compiler, root: u32, stack: []Frame) Declined!void {
        stack[0] = .{ .node = root, .step = 0 };
        var top: usize = 1;
        while (top > 0) {
            const f = &stack[top - 1];
            if (self.nat[f.node] != none) {
                top -= 1;
                continue;
            }
            const n = self.prog.nodes[f.node];
            if (f.step < 2) {
                const child = if (f.step == 0) n.a else n.b;
                f.step += 1;
                if (self.prog.nodes[child].tag == .binop and self.nat[child] == none) {
                    stack[top] = .{ .node = child, .step = 0 };
                    top += 1;
                }
                continue;
            }
            try self.emitBin(f.node);
            top -= 1;
        }
        if (self.nat[root] == none) return self.decline(.shape);
    }

    /// The instruction of binop `k`, after its operands' own.
    fn emitBin(self: *Compiler, k: u32) Declined!void {
        const n = self.prog.nodes[k];
        const lane = kindLane(n.kind) orelse return self.decline(.shape);
        const attr = self.prog.attrs[n.aux].bin;
        switch (attr.op) {
            .add, .sub, .mul, .div, .mod, .intdiv => {},
            .neg => if (lane == .i64) return self.decline(.shape),
            .concat => return self.decline(.shape),
        }
        const a = try self.operand(n.a, lane);
        const b = try self.operand(n.b, lane);
        const at: u32 = @intCast(self.instrs.items.len);
        self.noteUse(a, at);
        self.noteUse(b, at);
        const dst = self.newCell(lane, self.operandNullable(a) or self.operandNullable(b));
        self.nat[k] = dst;
        self.instrs.appendAssumeCapacity(.{
            .kind = .bin,
            .node = k,
            .lane = lane,
            .dst = dst,
            .a = a,
            .b = b,
            .op = attr.op,
            .int = attr.int,
        });
    }
};

/// A node on the walk's stack, and how many of its operands have been visited.
const Frame = struct { node: u32, step: u8 };

/// The instructions of `root`, or why it stays on the tree. Allocates from `arena`; the plan's arrays are the caller's
/// to give back (`Plan.release`).
fn compile(
    arena: std.mem.Allocator,
    prog: *const Program,
    root: u32,
    batch: *const Batch,
    lookup: []const ?usize,
) std.mem.Allocator.Error!Compiled {
    if (batch.num_rows == 0) return .{ .declined = .empty };
    if (batch.sel) |s| if (s.len != batch.num_rows) return .{ .declined = .selection };
    if (root >= prog.nodes.len or prog.nodes[root].tag != .binop) return .{ .declined = .shape };
    const total = @as(usize, root) + 1;

    // The nodes the root reads, found by a backward pass: operands sit below their node.
    const marks = try arena.alloc(bool, total);
    defer arena.free(marks);
    @memset(marks, false);
    marks[root] = true;
    var marked: usize = 0;
    var i: usize = total;
    while (i > 0) {
        i -= 1;
        if (!marks[i]) continue;
        marked += 1;
        const n = prog.nodes[i];
        switch (n.tag) {
            .lit, .col => {},
            .binop => {
                if (n.a >= i or n.b >= i) return .{ .declined = .shape };
                marks[n.a] = true;
                marks[n.b] = true;
            },
            else => return .{ .declined = .shape },
        }
    }

    // Each marked node is at most two instructions: a binop is one, and a column is a load in each lane it is read in,
    // a binop's conversion one more. Every instruction defines one cell, and a binop reads at most two literals.
    const cap = 2 * marked + 2;
    const maps = try arena.alloc(u32, 2 * total);
    defer arena.free(maps);
    @memset(maps, none);
    // The walk's stack: a path of distinct binops, at most as many as the root reads.
    const stack = try arena.alloc(Frame, marked);
    defer arena.free(stack);
    const instr_mem = try arena.alloc(Instr, cap);
    errdefer arena.free(instr_mem);
    const cell_mem = try arena.alloc(Cell, cap);
    errdefer arena.free(cell_mem);
    const const_mem = try arena.alloc(u64, cap);
    errdefer arena.free(const_mem);

    var c: Compiler = .{
        .prog = prog,
        .batch = batch,
        .lookup = lookup,
        .instrs = .initBuffer(instr_mem),
        .cells = .initBuffer(cell_mem),
        .consts = .initBuffer(const_mem),
        .nat = maps[0..total],
        .conv = maps[total..],
    };
    c.emit(root, stack) catch {
        arena.free(const_mem);
        arena.free(cell_mem);
        arena.free(instr_mem);
        return .{ .declined = c.declined };
    };

    // Registers by liveness. A result never lands on an operand's register: what is last read here goes back to the
    // free list only after the destination is chosen, because the kernels read their operands again to find a fault.
    const instrs = c.instrs.items;
    const cells = c.cells.items;
    const root_cell = c.nat[root];
    const free_val = try arena.alloc(u32, instrs.len + 1);
    defer arena.free(free_val);
    const free_bit = try arena.alloc(u32, instrs.len + 1);
    defer arena.free(free_bit);
    var nv: usize = 0;
    var nb: usize = 0;
    var regs: u32 = 0;
    var bit_regs: u32 = 0;
    for (instrs, 0..) |ins, at| {
        const cell = &cells[ins.dst];
        // A leaf of the column's own lane borrows the window; the root writes the output; the rest take a register.
        if (ins.dst != root_cell and !(ins.kind == .leaf and c.borrows(ins))) {
            if (nv > 0) {
                nv -= 1;
                cell.reg = free_val[nv];
            } else {
                cell.reg = regs;
                regs += 1;
            }
        }
        if (cell.nullable) {
            if (nb > 0) {
                nb -= 1;
                cell.bits = free_bit[nb];
            } else {
                cell.bits = bit_regs;
                bit_regs += 1;
            }
        }
        const operands = [2]?Operand{
            if (ins.kind == .leaf) null else ins.a,
            if (ins.kind == .bin) ins.b else null,
        };
        for (operands) |maybe| {
            const o = maybe orelse continue;
            const dead = &cells[
                switch (o) {
                    .cell => |x| x,
                    .konst => continue,
                }
            ];
            if (dead.last_use != at or dead.freed) continue;
            dead.freed = true;
            if (dead.reg != none) {
                free_val[nv] = dead.reg;
                nv += 1;
            }
            if (dead.bits != none) {
                free_bit[nb] = dead.bits;
                nb += 1;
            }
        }
    }
    return .{ .plan = .{
        .instrs = instrs,
        .cells = cells,
        .consts = c.consts.items,
        .instr_mem = instr_mem,
        .cell_mem = cell_mem,
        .const_mem = const_mem,
        .regs = regs,
        .bit_regs = bit_regs,
        .root = root_cell,
        .lane = cells[root_cell].lane,
        .nullable = cells[root_cell].nullable,
    } };
}

/// A fault a pass met: the error, the instruction that raised it and the check of that instruction, which tells two
/// faults of one node apart (`Phase`).
const Fault = struct { err: Error, instr: u32, phase: Phase };

/// The checks of one binary node, in the order the tree runs them over the whole batch: a narrow type's `//` overflow,
/// the lane's kernel, the narrow type's range. Which one raised a fault is part of what it is.
const Phase = enum(u8) { setup, narrow_division, kernel, narrow_range };

/// The result's storage: one value per row, and definition levels when the root can hold NULL.
const Output = struct {
    i64s: []i64 = &.{},
    f64s: []f64 = &.{},
    def: ?[]u32 = null,
    any_null: bool = false,

    fn init(arena: std.mem.Allocator, plan: *const Plan, n: usize) std.mem.Allocator.Error!Output {
        var o: Output = .{};
        switch (plan.lane) {
            .i64 => o.i64s = try arena.alloc(i64, n),
            else => o.f64s = try arena.alloc(f64, n),
        }
        errdefer o.freeValues(arena);
        if (plan.nullable) o.def = try arena.alloc(u32, n);
        return o;
    }

    fn freeValues(self: Output, arena: std.mem.Allocator) void {
        if (self.i64s.len != 0) arena.free(self.i64s);
        if (self.f64s.len != 0) arena.free(self.f64s);
    }

    fn free(self: Output, arena: std.mem.Allocator) void {
        if (self.def) |d| arena.free(d);
        self.freeValues(arena);
    }

    /// The column the tree would have produced, in the null layout of an evaluated binop: levels of one bit, only when
    /// some row is NULL. Nothing under a NULL row is read, and the kernel's placeholder there is zeroed.
    fn column(self: Output, arena: std.mem.Allocator) Batch.Column {
        var levels: ?[]const u32 = null;
        if (self.def) |d| {
            if (self.any_null) levels = d else arena.free(d);
        }
        const max_def: u32 = if (levels != null) 1 else 0;
        if (self.i64s.len != 0) return .{ .i64 = .{
            .values = self.i64s,
            .def_levels = levels,
            .max_def = max_def,
            .has_nulls = levels != null,
        } };
        return .{ .f64 = .{
            .values = self.f64s,
            .def_levels = levels,
            .max_def = max_def,
            .has_nulls = levels != null,
        } };
    }
};

/// The registers of one pass over a batch in windows of `cap` rows, in one block.
const Pass = struct {
    plan: *const Plan,
    batch: *const Batch,
    out: *Output,
    cap: usize,
    words: usize,
    block: []u64,
    views: []vec.Vec,
    /// Instructions run per window: all of them, except while a search for a fault's first row stops at the one that
    /// raised it, since a node after it has faults of its own that are not that fault's.
    stop: usize,
    /// The check of the current binary node, which a fault is reported with.
    phase: Phase = .setup,

    fn init(
        arena: std.mem.Allocator,
        plan: *const Plan,
        batch: *const Batch,
        out: *Output,
        cap: usize,
    ) std.mem.Allocator.Error!Pass {
        const words = vec.wordCount(cap);
        const views = try arena.alloc(vec.Vec, plan.cells.len);
        errdefer arena.free(views);
        const value_words = @as(usize, plan.regs) * cap + 2 * cap;
        const block = try arena.alloc(u64, value_words + (@as(usize, plan.bit_regs) + 1) * words);
        return .{
            .plan = plan,
            .batch = batch,
            .out = out,
            .cap = cap,
            .words = words,
            .block = block,
            .views = views,
            .stop = plan.instrs.len,
        };
    }

    fn deinit(self: Pass, arena: std.mem.Allocator) void {
        arena.free(self.block);
        arena.free(self.views);
    }

    fn reg(self: *Pass, comptime T: type, r: u32, len: usize) []T {
        const w = self.block[@as(usize, r) * self.cap ..][0..len];
        return @as([*]T, @ptrCast(w.ptr))[0..len];
    }

    fn scratch(self: *Pass, comptime T: type, side: usize, len: usize) []T {
        const w = self.block[(@as(usize, self.plan.regs) + side) * self.cap ..][0..len];
        return @as([*]T, @ptrCast(w.ptr))[0..len];
    }

    fn bitsReg(self: *Pass, r: u32, len: usize) []u64 {
        const start = (@as(usize, self.plan.regs) + 2) * self.cap;
        return self.block[start + @as(usize, r) * self.words ..][0..vec.wordCount(len)];
    }

    fn consumedWords(self: *Pass, len: usize) []u64 {
        return self.bitsReg(self.plan.bit_regs, len);
    }

    /// Every row of `[0, n)` in windows, stopping at the first fault.
    fn runWindows(self: *Pass, n: usize) ?Fault {
        var base: usize = 0;
        while (base < n) : (base += self.cap) {
            if (self.runWindow(base, @min(self.cap, n - base))) |f| return f;
        }
        return null;
    }

    /// Every instruction over rows `[base, base + len)`. A window starts on a word of the selection's mask, so its
    /// rows' bits are borrowed in place.
    fn runWindow(self: *Pass, base: usize, len: usize) ?Fault {
        std.debug.assert(base % 64 == 0 and len >= 1 and len <= self.cap);
        _ = counters.windows.fetchAdd(1, .monotonic);
        for (self.plan.instrs[0..self.stop], 0..) |*ins, at| switch (ins.kind) {
            .leaf => self.leaf(ins, base, len),
            .conv => self.conv(ins, len),
            .bin => {
                const r = switch (ins.lane) {
                    .i64 => self.bin(i64, ins, base, len),
                    else => self.bin(f64, ins, base, len),
                };
                r catch |err| return .{ .err = err, .instr = @intCast(at), .phase = self.phase };
            },
        };
        return null;
    }

    /// The validity of a column's rows `[base, base + len)`: its definition levels against its maximum, as bits.
    fn validity(self: *Pass, col: Batch.Column, bits: u32, base: usize, len: usize) vec.Validity {
        const levels, const max_def = switch (col) {
            inline else => |c| .{ c.def_levels, c.max_def },
        };
        const d = levels orelse return .all;
        const w = self.bitsReg(bits, len);
        var all = true;
        for (w, 0..) |*word, wi| {
            const start = wi * 64;
            const m = @min(64, len - start);
            var v: u64 = 0;
            for (d[base + start ..][0..m], 0..) |lv, b| v |= @as(u64, @intFromBool(lv >= max_def)) << @intCast(b);
            word.* = v;
            all = all and v == (if (m == 64) ~@as(u64, 0) else (@as(u64, 1) << @intCast(m)) - 1);
        }
        return if (all) .all else .{ .bits = w };
    }

    fn leaf(self: *Pass, ins: *const Instr, base: usize, len: usize) void {
        const cell = self.plan.cells[ins.dst];
        const col = self.batch.cols[ins.pos];
        const valid: vec.Validity = if (cell.nullable) self.validity(col, cell.bits, base, len) else .all;
        switch (ins.lane) {
            .i64 => {
                var life: vec.Life = .window;
                const v: []const i64 = switch (col) {
                    .i64 => |c| blk: {
                        life = .row_group;
                        break :blk c.values[base..][0..len];
                    },
                    .i32 => |c| blk: {
                        const r = self.reg(i64, cell.reg, len);
                        for (c.values[base..][0..len], r) |x, *o| {
                            o.* = if (ins.unsigned_32) @as(i64, @as(u32, @bitCast(x))) else @as(i64, x);
                        }
                        break :blk r;
                    },
                    .boolean => |c| blk: {
                        const r = self.reg(i64, cell.reg, len);
                        for (c.values[base..][0..len], r) |x, *o| o.* = @intFromBool(x);
                        break :blk r;
                    },
                    else => unreachable,
                };
                self.views[ins.dst] = vec.Vec.flatI64(v, valid, viewLife(life, valid));
            },
            else => {
                var life: vec.Life = .window;
                const v: []const f64 = switch (col) {
                    .f64 => |c| blk: {
                        life = .row_group;
                        break :blk c.values[base..][0..len];
                    },
                    .f32 => |c| blk: {
                        const r = self.reg(f64, cell.reg, len);
                        for (c.values[base..][0..len], r) |x, *o| o.* = x;
                        break :blk r;
                    },
                    // An integer column read as DOUBLE converts its i64 value, which an unsigned 32-bit one
                    // zero-extends.
                    .i32 => |c| blk: {
                        const r = self.reg(f64, cell.reg, len);
                        for (c.values[base..][0..len], r) |x, *o| {
                            o.* = @floatFromInt(if (ins.unsigned_32) @as(i64, @as(u32, @bitCast(x))) else @as(i64, x));
                        }
                        break :blk r;
                    },
                    .i64 => |c| blk: {
                        const r = self.reg(f64, cell.reg, len);
                        for (c.values[base..][0..len], r) |x, *o| o.* = @floatFromInt(x);
                        break :blk r;
                    },
                    .boolean => |c| blk: {
                        const r = self.reg(f64, cell.reg, len);
                        for (c.values[base..][0..len], r) |x, *o| o.* = @floatFromInt(@intFromBool(x));
                        break :blk r;
                    },
                    else => unreachable,
                };
                self.views[ins.dst] = vec.Vec.flatF64(v, valid, viewLife(life, valid));
            },
        }
    }

    /// An integer result read as DOUBLE, as the tree's `evalAs` converts it; its validity is copied, because the
    /// register the source's lives in is free once this is its last reader.
    fn conv(self: *Pass, ins: *const Instr, len: usize) void {
        const cell = self.plan.cells[ins.dst];
        const src = self.views[ins.a.cell];
        const r = self.reg(f64, cell.reg, len);
        for (src.data.i64[0..len], r) |x, *o| o.* = @floatFromInt(x);
        const valid: vec.Validity = switch (src.valid) {
            .bits => |b| blk: {
                const w = self.bitsReg(cell.bits, len);
                @memcpy(w, b[0..w.len]);
                break :blk .{ .bits = w };
            },
            else => src.valid,
        };
        self.views[ins.dst] = vec.Vec.flatF64(r, valid, .window);
    }

    fn operandVec(self: *Pass, comptime T: type, o: Operand, len: usize) vec.Vec {
        switch (o) {
            .cell => |c| return self.views[c],
            .konst => |k| {
                const bits = &self.plan.consts[k];
                return if (T == i64) vec.Vec.constI64(len, @ptrCast(bits)) else vec.Vec.constF64(len, @ptrCast(bits));
            },
        }
    }

    fn wordOf(v: vec.Validity, k: usize) u64 {
        return switch (v) {
            .all => ~@as(u64, 0),
            .none => 0,
            .bits => |b| b[k],
        };
    }

    fn bin(self: *Pass, comptime T: type, ins: *const Instr, base: usize, len: usize) Error!void {
        const av = self.operandVec(T, ins.a, len);
        const bv = self.operandVec(T, ins.b, len);
        const b = try vec.flatten(T, bv, self.scratch(T, 1, len));
        // `-x` ignores its left operand, a placeholder: the kernel reads `b` alone, so it is not written out.
        const a = if (ins.op == .neg) b else try vec.flatten(T, av, self.scratch(T, 0, len));
        const cell = self.plan.cells[ins.dst];
        const is_root = ins.dst == self.plan.root;
        const out: []T = if (is_root)
            (if (T == i64) self.out.i64s else self.out.f64s)[base..][0..len]
        else
            self.reg(T, cell.reg, len);

        // The rows this node consumes: wanted, and present in both operands. The kernels' own `consumed.has` then skips
        // a NULL row's placeholder exactly as the tree's per-row loop skips it.
        const wanted: ?[]const u64 = if (self.batch.sel) |s| s.mask[base / 64 ..][0..vec.wordCount(len)] else null;
        var view: selection.SelectionVector = .{ .allocator = undefined, .len = len, .mask = &.{}, .owned = false };
        var consumed: eval.Consumed = .{};
        var valid: vec.Validity = .all;
        if (av.valid == .all and bv.valid == .all) {
            if (wanted) |w| {
                view.mask = @constCast(w);
                consumed.sel = &view;
            }
        } else {
            const vw = self.bitsReg(cell.bits, len);
            const cw = self.consumedWords(len);
            for (vw, cw, 0..) |*v, *c, k| {
                v.* = wordOf(av.valid, k) & wordOf(bv.valid, k);
                c.* = (if (wanted) |w| w[k] else ~@as(u64, 0)) & v.*;
            }
            vec.clearTail(vw, len);
            vec.clearTail(cw, len);
            view.mask = cw;
            consumed.sel = &view;
            if (!vec.allSet(vw, len)) valid = .{ .bits = vw };
        }

        // The tree's order within a node: a narrow type's `//` overflow before the kernel, its range check after.
        if (T == i64 and ins.op == .intdiv) if (ins.int) |t| switch (t) {
            .i8, .i16, .i32 => {
                self.phase = .narrow_division;
                try eval.narrowMinOverflowRows(@intCast(t.minValue()), a, b, consumed, null, null);
            },
            else => {},
        };
        self.phase = .kernel;
        try eval.applyKernelInto(T, out, ins.op, a, b, consumed);
        if (T == i64) {
            self.phase = .narrow_range;
            try eval.narrowRangeValues(ins.op, ins.int, out, consumed, null, null);
        }

        if (is_root) {
            // The result's own NULL rows hold zero and one bit of level each, as the tree's null path leaves them.
            if (self.out.def) |def| {
                switch (valid) {
                    .bits => |w| {
                        for (out, def[base..][0..len], 0..) |*o, *d, i| {
                            const present = vec.bitAt(w, i);
                            d.* = @intFromBool(present);
                            if (!present) o.* = 0;
                        }
                        self.out.any_null = true;
                    },
                    else => @memset(def[base..][0..len], 1),
                }
            }
        }
        self.views[ins.dst] = if (T == i64)
            vec.Vec.flatI64(out, valid, .window)
        else
            vec.Vec.flatF64(out, valid, .window);
    }
};

/// How long a view of borrowed values lasts: as long as the shorter of the values and their validity, which is a
/// register's bits, good for this window alone.
fn viewLife(values: vec.Life, valid: vec.Validity) vec.Life {
    return if (valid == .bits) values.meet(.window) else values;
}

/// What a root compiles to, which sizes its registers and its windows.
pub const Shape = struct {
    instrs: usize,
    /// Value registers (a window of rows each) and validity registers (a window of bits each), at most as many as are
    /// live at once: not a function of the expression's length.
    regs: u32,
    bit_regs: u32,
    /// Rows per window the host's cache gives it, or the batch when it is one window.
    window: usize,
    /// The bytes one window's registers take: every register, the validity words, the two constant scratch registers.
    block_bytes: usize,
};

/// The shape of `root` over `batch`, or why it stays on the tree. Draws and gives back what compiling draws.
pub fn shape(
    arena: std.mem.Allocator,
    prog: *const Program,
    root: u32,
    batch: *const Batch,
    lookup: []const ?usize,
) Error!union(enum) { shape: Shape, declined: Reason } {
    const plan = switch (try compile(arena, prog, root, batch, lookup)) {
        .plan => |p| p,
        .declined => |why| return .{ .declined = why },
    };
    defer plan.release(arena);
    const window = windowRows(&plan, batch);
    const words = vec.wordCount(window);
    return .{ .shape = .{
        .instrs = plan.instrs.len,
        .regs = plan.regs,
        .bit_regs = plan.bit_regs,
        .window = window,
        .block_bytes = 8 * (@as(usize, plan.regs) * window + 2 * window + (@as(usize, plan.bit_regs) + 1) * words),
    } };
}

/// Rows per window: the cache's share for the plan's registers (`eval.floatBatchRows`), or the whole batch where that
/// is all of it, unsized or smaller than the batch.
fn windowRows(plan: *const Plan, batch: *const Batch) usize {
    const n = batch.num_rows;
    const rows = eval.floatBatchRows(plan.liveBytesPerRow(), 0, batch.expr_batch_rows);
    return if (rows == 0 or rows >= n) n else rows;
}

/// What a root came to: its column, the first fault, or why it was left to the tree.
pub const Candidate = struct {
    /// The program node whose kernel raised it.
    node: u32,
    err: Error,
    /// The global ordinal of the first row it faults at, when asked for (`Source.ordinal`).
    ordinal: ?u64 = null,
};

pub const Result = union(enum) {
    column: Batch.Column,
    fault: Candidate,
    declined: Reason,
};

/// What a root is evaluated over.
pub const Source = struct {
    batch: *const Batch,
    lookup: []const ?usize,
    /// The global ordinal of the batch's row 0 (`vec.Window.base`).
    base: u64 = 0,
    /// A compacted batch: row `k` came from source row `origin[k]` (`vec.Window.origin`).
    origin: ?[]const u32 = null,
    /// Find the first faulting row's ordinal, by searching prefixes of the batch for the shortest that faults. It costs
    /// about log2(rows) more passes, only when a root faults; a query that fails does not need it.
    ordinal: bool = false,
};

/// Run node `root` of `prog` over `src`. Allocates from `arena`, keeps the column it returns, and gives back every
/// register on every path.
pub fn run(arena: std.mem.Allocator, prog: *const Program, root: u32, src: Source) Error!Result {
    const batch = src.batch;
    var plan = switch (try compile(arena, prog, root, batch, src.lookup)) {
        .plan => |p| p,
        .declined => |why| return .{ .declined = why },
    };
    defer plan.release(arena);
    const n = batch.num_rows;
    // One window is the whole batch, and then the first pass is the reference pass.
    const cap = windowRows(&plan, batch);

    var out = try Output.init(arena, &plan, n);
    errdefer out.free(arena);

    var fault: Fault = undefined;
    var reference: Pass = undefined;
    {
        var pass = try Pass.init(arena, &plan, batch, &out, cap);
        if (pass.runWindows(n)) |f| {
            fault = f;
            reference = pass;
        } else {
            pass.deinit(arena);
            return .{ .column = out.column(arena) };
        }
    }
    if (cap < n) {
        // Which of two failing nodes the tree reports depends on running its nodes over the whole batch: give the
        // windows' registers back, discard what they wrote, and replay as one window.
        reference.deinit(arena);
        _ = counters.replays.fetchAdd(1, .monotonic);
        out.any_null = false;
        reference = try Pass.init(arena, &plan, batch, &out, n);
        if (reference.runWindows(n)) |f| {
            fault = f;
        } else {
            reference.deinit(arena);
            _ = counters.replay_clean.fetchAdd(1, .monotonic);
            return .{ .column = out.column(arena) };
        }
    }
    var cand: Candidate = .{ .node = plan.instrs[fault.instr].node, .err = fault.err };
    if (src.ordinal) {
        // The shortest prefix that still faults as this fault does: in the same instruction, in the same check, with
        // the same error. A prefix that faults in another check of the node (a zero divisor ahead of the narrow type's
        // overflow the tree found first) is not this fault's row. The checks before this one pass on every prefix,
        // since they passed on the batch, so a prefix's fault is this one's exactly when it has these three, which
        // holds from this fault's row on: the search is monotone.
        reference.stop = fault.instr + 1;
        var lo: usize = 1;
        var hi: usize = n;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            const same = if (reference.runWindow(0, mid)) |f|
                f.instr == fault.instr and f.phase == fault.phase and f.err == fault.err
            else
                false;
            if (same) hi = mid else lo = mid + 1;
        }
        const rows: u32 = @intCast(@min(n, std.math.maxInt(u32)));
        const window: vec.Window = .{ .n = rows, .base = src.base, .origin = src.origin };
        cand.ordinal = window.ordinal(lo - 1);
    }
    reference.deinit(arena);
    out.free(arena);
    return .{ .fault = cand };
}

/// `e` over `batch`: on registers when its program forces them and the root is one the register program takes, else the
/// tree's `eval.evalExpr`. The one call every aggregate-argument evaluation site makes, so a root that ran and a root
/// that did not are counted apart (`counters`) and the route is marked for `--summary=json` (`path_registry`).
pub fn evalArgument(
    arena: std.mem.Allocator,
    batch: *const Batch,
    lookup: []const ?usize,
    e: ast.Expr,
) Error!Batch.Column {
    if (forcedRoot(e)) |ref| switch (try run(arena, ref.program, ref.node, .{ .batch = batch, .lookup = lookup })) {
        .column => |c| {
            _ = counters.ran.fetchAdd(1, .monotonic);
            path_registry.note(.register_args);
            return c;
        },
        .fault => |f| return f.err,
        .declined => |why| _ = counters.declined[@backingInt(why)].fetchAdd(1, .monotonic),
    };
    return eval.evalExpr(arena, batch, lookup, e);
}

test "a view of borrowed values with validity in window scratch lasts as long as the scratch" {
    const testing = std.testing;
    var words = [_]u64{0b101};
    try testing.expectEqual(vec.Life.row_group, viewLife(.row_group, .all));
    try testing.expectEqual(vec.Life.window, viewLife(.row_group, .{ .bits = &words }));
    try testing.expectEqual(vec.Life.window, viewLife(.window, .all));
}
