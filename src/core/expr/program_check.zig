//! Holding a program to the tree it was built beside (`-Dexpr-parity` builds only).
//!
//! A program derives, from operands alone, every property the bound tree caches or walks for (`Expr.typeOf`,
//! `decSpec`, `mayBeNull`, `isBoolean`, `float32`, `involvesFloat`, `depth`, `parser.intTypeOf`, the columns it
//! reads, the plan-time walkers of `plan_facts.zig`). When the check is engaged, the program is held to the tree before
//! the tree is tied to it:
//!
//! - **The roots.** The roots the query should have, listed from the bound query by a walk of its own (`expected`), are
//!   compared with the roots the program has, in order, by kind, index and the tree each was built from. A root that
//!   was never added is a mismatch, not a smaller program.
//! - **Every tree node visited**, expression and predicate alike, against the node it was interned into: its tag,
//!   its operands (each must be a node some visit of the operand's tree produced), the attribute the binder chose, and
//!   every derived property, each compared as the optional value it is. The columns are compared as the ordered walk
//!   with its repeats, as the sets the plan-time questions ask, and per column index.
//!
//! A difference stops the query at bind with `error.ProgramMismatch` and names the property, the node and both
//! values; it is also written to the parity log, which is what a run's gate reads, so a CLI that reports the stop as an
//! expected refusal cannot hide it. The tree still answers on its own, so nothing here can make a correct tree wrong,
//! only make a wrong program loud.
//!
//! Engagement: `ZPQ_EXPR_PARITY=1` in the environment of any zpq process (the check runner sets it for every case it
//! runs, in-process or as a child). `ZPQ_EXPR_PARITY_LOG=path` appends what each process did, so a run's evidence can
//! be added up across processes. `ZPQ_EXPR_PARITY_TRACE=1` prints a stack trace at the first question each walker
//! answers from the tree. `ZPQ_EXPR_PARITY_INJECT=property|root|operand` corrupts every program built, and
//! `undeclared|unclosed` make a process answer a declared deferral as a gap, or not close its account, to show the
//! gate turns red (negative controls for the gate itself).
//!
//! Each process that runs with the check engaged opens an account in the log as it starts (`begin`) and closes it as
//! it ends (`flush`), on every exit path it has: the gate fails a log with an account left open, because what that
//! process answered is then unknown.
//!
//! Building the program where the trees are bound (`program.attach`) calls `run` when the check is engaged: a bind that
//! has no ledger builds none in production, and the tree answers; with the check engaged one is built and checked
//! under a ledger of its own, so every route is held to its trees.

const std = @import("std");
const builtin = @import("builtin");
const ast = @import("ast.zig");
const filter_ast = @import("../filter/ast.zig");
const schema = @import("../schema.zig");
const parser = @import("parser.zig");
const program = @import("program.zig");
const plan_facts = @import("plan_facts.zig");
const Atomic = @import("../wasm_atomic.zig").Value;

/// `-Dexpr-parity`: the check is compiled in. A release build has none of it: every hook the engine calls is an inline
/// stub that folds away, so nothing below it is analyzed and no symbol of this file reaches the binary.
pub const enabled = @import("build_options").expr_parity;

pub const Error = program.AttachError;

/// Process-wide totals, what a run adds up: how much was compared, and how often the tree had to answer.
pub const counters = struct {
    pub var programs: Atomic(u64) = .init(0);
    pub var roots: Atomic(u64) = .init(0);
    /// Tree nodes (expressions and predicates) visited, program nodes created, and visits that found their node.
    pub var visited: Atomic(u64) = .init(0);
    pub var nodes: Atomic(u64) = .init(0);
    pub var shared: Atomic(u64) = .init(0);
    /// Property comparisons made, and those that differed.
    pub var compared: Atomic(u64) = .init(0);
    pub var mismatched: Atomic(u64) = .init(0);
    /// Questions a node without a program had the tree answer, apart from the declared deferrals.
    pub var fallbacks: Atomic(u64) = .init(0);
};

pub const Walker = enum {
    mentions,
    mark_set,
    exact_tree,
    float_safe,
    range,
    collect_columns,
    append_columns,
    tiles_tree,
    cannot_fail,
    /// The plans `FloatPlan`, `ExactPlan` and the exact tiles make of an aggregate argument: from its program, or,
    /// where the argument has none, by flattening its tree.
    float_plan,
    exact_plan,
    exact_tiles,
};
const walkers = @typeInfo(Walker).@"enum".field_names.len;

/// Routes that answer from the tree on purpose, for now, with the reason each is deferred and who owns the change:
/// - `late_projection`: an INT96 column written back is wrapped in a new `store_timestamp_ns` call after bind
///   (`engine/projection.zig`), a node no program has. Owner: the row-output evaluator (EC3).
/// - `join_residual`: the join wrapper plans its residual conjuncts inside its own bind, before the program of the
///   final trees is built (`engine/join.zig`). Owner: the join wrapper's bind order, a decision for the campaign lead.
/// - `join_float_key`: the join wrapper refuses a FLOAT or DOUBLE group key before anything else of the query is bound,
///   and names the key's column in the refusal from its tree. A refused query has no program, and builds none for
///   a diagnostic. Owner: none; the question dies with the refusal.
pub const Deferral = enum { late_projection, join_residual, join_float_key };
const deferrals = @typeInfo(Deferral).@"enum".field_names.len;

var env_state: Atomic(u8) = .init(0);
/// Set while this thread runs the check: its reference walks are the tree's answers by design, not a node a program is
/// missing, and they are not counted as such.
threadlocal var checking = false;
threadlocal var deferral: ?Deferral = null;
/// For tests: force the check on or off whatever the environment says.
pub var forced: ?bool = null;
var logged: [walkers]Atomic(u8) = @splat(.init(0));
var tree_counts: [walkers]Atomic(u64) = @splat(.init(0));
var program_counts: [walkers]Atomic(u64) = @splat(.init(0));
var deferred_counts: [deferrals]Atomic(u64) = @splat(.init(0));

/// A question a program answered (counted only while the check is engaged).
pub inline fn answered(walker: Walker) void {
    if (comptime !enabled) return;
    if (checking or !engaged()) return;
    _ = program_counts[@backingInt(walker)].fetchAdd(1, .monotonic);
}

/// While the returned scope is open, a question this thread has the tree answer is a declared deferral (`Deferral`),
/// counted as that and not as a gap. Close it with `end`.
pub inline fn deferred(reason: Deferral) Scope {
    if (comptime !enabled) return .{ .prev = null };
    const prev = deferral;
    deferral = reason;
    return .{ .prev = prev };
}

pub const Scope = struct {
    prev: ?Deferral,
    pub inline fn end(self: Scope) void {
        if (comptime !enabled) return;
        deferral = self.prev;
    }
};

fn getenv(name: [*:0]const u8) ?[]const u8 {
    if (comptime builtin.os.tag == .windows or builtin.cpu.arch.isWasm() or !builtin.link_libc) return null;
    const v = std.c.getenv(name) orelse return null;
    return std.mem.span(v);
}

/// Whether programs are checked against their trees: `ZPQ_EXPR_PARITY` set to anything but `0`.
pub fn engaged() bool {
    if (forced) |f| return f;
    switch (env_state.load(.monotonic)) {
        1 => return false,
        2 => return true,
        else => {},
    }
    const on = if (getenv("ZPQ_EXPR_PARITY")) |v| !std.mem.eql(u8, v, "0") and v.len > 0 else false;
    env_state.store(if (on) 2 else 1, .monotonic);
    return on;
}

/// A question the tree answered because the node has no program. A declared deferral is counted as one; anything else
/// is a gap, counted, noted once per walker in the log, and what the gate fails on.
pub inline fn fallback(e: ast.Expr, walker: Walker) void {
    if (comptime enabled) fallbackChecked(e, walker);
}

fn fallbackChecked(e: ast.Expr, walker: Walker) void {
    // A leaf has no program and needs none: its answer is one step.
    if (checking or e == .literal or e == .col_ref or !engaged()) return;
    const reason: ?Deferral = if (injected("undeclared")) null else deferral orelse
        if (e == .call and e.call.func == .store_timestamp_ns) .late_projection else null;
    if (reason) |r| {
        _ = deferred_counts[@backingInt(r)].fetchAdd(1, .monotonic);
        return;
    }
    _ = counters.fallbacks.fetchAdd(1, .monotonic);
    _ = tree_counts[@backingInt(walker)].fetchAdd(1, .monotonic);
    if (getenv("ZPQ_EXPR_PARITY_TRACE") != null and logged[@backingInt(walker)].load(.monotonic) == 0) {
        std.debug.print("expr parity trace: {s} answered from the tree for a {s}\n", .{
            @tagName(walker), @tagName(e),
        });
        std.debug.dumpCurrentStackTrace(.{});
    }
    if (logged[@backingInt(walker)].cmpxchgWeak(0, 1, .monotonic, .monotonic) == null) {
        var buf: [96]u8 = undefined;
        appendLog(std.fmt.bufPrint(&buf, "fallback {s}\n", .{@tagName(walker)}) catch return);
    }
}

/// This process's account in the log: 0 not opened, 1 open, 2 closed.
var account: Atomic(u8) = .init(0);

/// Open this process's account in the log (`open`): the gate expects a `close` for it. A process calls it as it starts.
pub inline fn begin() void {
    if (comptime !enabled) return;
    if (!engaged()) return;
    if (account.fetchMax(1, .monotonic) == 0) appendLog("open\n");
}

/// Write this process's counts to the log, `questions walker=answered_by_program/answered_by_tree` and
/// `deferred reason=count`, and close its account (`close`). A process calls it as it ends, whichever way it ends: a
/// refusal that exits early is the path a query's answers are most easily lost on. Once only.
pub inline fn flush() void {
    if (comptime enabled) flushChecked();
}

fn flushChecked() void {
    if (!engaged()) return;
    if (injected("unclosed")) return;
    if (account.fetchMax(2, .monotonic) != 1) return;
    var buf: [512]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    w.writeAll("questions") catch return;
    var any = false;
    inline for (@typeInfo(Walker).@"enum".field_names, 0..) |name, i| {
        const by_program = program_counts[i].load(.monotonic);
        const by_tree = tree_counts[i].load(.monotonic);
        if (by_program != 0 or by_tree != 0) {
            any = true;
            w.print(" {s}={d}/{d}", .{ name, by_program, by_tree }) catch return;
        }
    }
    if (any) {
        w.writeAll("\n") catch return;
        appendLog(w.buffered());
    }
    var dbuf: [192]u8 = undefined;
    var d: std.Io.Writer = .fixed(&dbuf);
    d.writeAll("deferred") catch return;
    var any_deferred = false;
    inline for (@typeInfo(Deferral).@"enum".field_names, 0..) |name, i| {
        const n = deferred_counts[i].load(.monotonic);
        if (n != 0) {
            any_deferred = true;
            d.print(" {s}={d}", .{ name, n }) catch return;
        }
    }
    if (any_deferred) {
        d.writeAll("\n") catch return;
        appendLog(d.buffered());
    }
    appendLog("close\n");
}

/// Whether `ZPQ_EXPR_PARITY_INJECT` names `what`: a negative control for the gate.
fn injected(comptime what: []const u8) bool {
    const v = getenv("ZPQ_EXPR_PARITY_INJECT") orelse return false;
    return std.mem.eql(u8, v, what);
}

/// Append a line to the parity log (a no-op without `ZPQ_EXPR_PARITY_LOG`): the runner marks its own start with one,
/// which is how it knows the log is the one it reads.
pub fn note(line: []const u8) void {
    appendLog(line);
}

fn appendLog(line: []const u8) void {
    const path = getenv("ZPQ_EXPR_PARITY_LOG") orelse return;
    if (comptime builtin.os.tag == .windows or builtin.cpu.arch.isWasm() or !builtin.link_libc) return;
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    if (path.len >= path_buf.len) return;
    @memcpy(path_buf[0..path.len], path);
    path_buf[path.len] = 0;
    const flags: std.c.O = .{ .ACCMODE = .WRONLY, .CREAT = true, .APPEND = true, .CLOEXEC = true };
    const fd = std.c.open(@ptrCast(&path_buf), flags, @as(std.c.mode_t, 0o644));
    if (fd < 0) return;
    defer _ = std.c.close(fd);
    // One write of one short line: atomic under O_APPEND, so concurrent processes interleave whole lines.
    _ = std.c.write(fd, line.ptr, line.len);
}

// ---------------------------------------------------------------------------------------------------------------------
// The check

/// A root the query should have, found by walking the bound query: not by asking the builder.
pub const Expected = struct { kind: program.RootKind, index: u32, tree: program.RootTree };

const Checker = struct {
    gpa: std.mem.Allocator,
    prog: *const program.Program,
    file: ?*const schema.FileMetaData,
    /// (tree pointer, node) of every visit, to ask whether an operand is a node its tree produced.
    produced: std.AutoHashMapUnmanaged(u128, void) = .empty,
    compared: u64 = 0,
    failed: bool = false,

    fn differ(
        self: *Checker,
        comptime property: []const u8,
        node: u32,
        tree_value: anytype,
        array_value: anytype,
    ) void {
        self.failed = true;
        _ = counters.mismatched.fetchAdd(1, .monotonic);
        std.debug.print("expr program parity: {s} differs at node {d} (tree {any}, array {any})\n", .{
            property, node, tree_value, array_value,
        });
    }

    fn expectEqual(
        self: *Checker,
        comptime property: []const u8,
        node: u32,
        tree_value: anytype,
        array_value: anytype,
    ) void {
        self.compared += 1;
        if (!std.meta.eql(tree_value, array_value)) self.differ(property, node, tree_value, array_value);
    }

    fn expectRange(self: *Checker, node: u32, a: ?program.Range, b: ?program.Range) void {
        self.compared += 1;
        const same = if (a) |x|
            (if (b) |y| x.lo == y.lo and x.hi == y.hi and x.column == y.column else false)
        else
            b == null;
        if (!same) self.differ("range", node, a, b);
    }

    fn key(tree: anytype, node: u32) u128 {
        return (@as(u128, @intFromPtr(tree)) << 32) | node;
    }

    /// Whether the operand at `at` of `node` is a node the visits of `tree` produced (`none` when `tree` is null).
    fn operand(self: *Checker, comptime what: []const u8, node: u32, at: u32, tree: anytype) void {
        self.compared += 1;
        const ok = if (@typeInfo(@TypeOf(tree)) == .optional)
            (if (tree) |t| self.produced.contains(key(t, at)) else at == program.none)
        else
            self.produced.contains(key(tree, at));
        if (!ok) self.differ("operand " ++ what, node, at, @as(u32, 0));
    }

    fn visit(self: *Checker, e: *const ast.Expr, node: u32) Error!void {
        const prog = self.prog;
        const p = prog.props.get(node);
        const n = prog.nodes[node];
        self.expectEqual("lane", node, e.typeOf(), switch (p.kind) {
            .i64 => ast.Type.i64,
            .f64 => ast.Type.f64,
            .str => ast.Type.str,
            .dec => ast.Type.dec,
            .pred => ast.Type.str, // never: a predicate is no expression, and the tag check below says so
        });
        self.expectEqual("not a predicate", node, true, p.kind != .pred);
        self.expectEqual("dec", node, e.decSpec(), p.dec);
        self.expectEqual("temporal", node, e.temporal(), p.temporal);
        self.expectEqual("utc", node, e.isUtc(), p.utc);
        self.expectEqual("bytes", node, e.bytesKind(), p.bytes);
        self.expectEqual("fixed_len", node, e.fixedLen(), p.fixed_len);
        self.expectEqual("nullable", node, e.mayBeNull(), p.nullable);
        self.expectEqual("boolean", node, e.isBoolean(), p.boolean);
        self.expectEqual("float32", node, e.float32(), p.float32);
        self.expectEqual("involves_float", node, e.involvesFloat(), p.involves_float);
        self.expectEqual("height", node, e.depth(), p.height);
        if (self.file) |file| {
            self.expectEqual("int", node, parser.intTypeOf(file, e.*), p.int);
            // What the binder stored for `+ - *` is a fact the program must have derived too: not a null it hides.
            if (e.* == .binop) if (e.binop.int) |stored| {
                self.expectEqual("stored int", node, @as(?ast.IntType, stored), p.int);
            };
        }
        self.expectEqual("exact", node, plan_facts.tree.exactTree(e.*), p.exact);
        self.expectEqual("float_safe", node, plan_facts.tree.floatTreeSafe(e.*), p.float_safe);
        self.expectEqual("tiles", node, plan_facts.tree.tilesTree(e.*), p.tiles);
        self.expectEqual("cannot_fail", node, plan_facts.tree.cannotFail(e.*), p.cannot_fail);

        // The shape and the attribute the binder chose.
        const ops = prog.operands(node);
        switch (e.*) {
            .literal => |l| {
                self.expectEqual("tag", node, program.Tag.lit, n.tag);
                if (n.tag == .lit) self.expectEqual("literal", node, true, litSame(l, prog.attrs[n.aux].lit));
            },
            .col_ref => |c| {
                self.expectEqual("tag", node, program.Tag.col, n.tag);
                if (n.tag == .col) self.expectEqual("column", node, true, std.meta.eql(c, prog.attrs[n.aux].col));
            },
            .binop => |b| {
                self.expectEqual("tag", node, program.Tag.binop, n.tag);
                if (n.tag == .binop) {
                    self.operand("left", node, n.a, b.left);
                    self.operand("right", node, n.b, b.right);
                    self.expectEqual("op", node, b.op, prog.attrs[n.aux].bin.op);
                    self.expectEqual("binop dec", node, b.dec, prog.attrs[n.aux].bin.dec);
                    self.expectEqual("binop int", node, b.int, prog.attrs[n.aux].bin.int);
                }
            },
            .call => |c| {
                self.expectEqual("tag", node, program.Tag.call, n.tag);
                if (n.tag == .call) {
                    self.expectEqual("arity", node, c.args.len, ops.len);
                    if (c.args.len == ops.len) for (c.args, ops) |arg, at| self.operand("argument", node, at, arg);
                    self.expectEqual("func", node, c.func, prog.attrs[n.aux].call.func);
                    self.expectEqual("call result", node, c.result_type, prog.attrs[n.aux].call.result_type);
                    self.expectEqual("call dec", node, c.dec, prog.attrs[n.aux].call.dec);
                    self.expectEqual("call lenient", node, c.lenient, prog.attrs[n.aux].call.lenient);
                    const have = prog.attrs[n.aux].call;
                    self.expectEqual("call part", node, c.part, have.part);
                    self.expectEqual("call diff", node, c.diff, have.diff);
                    self.expectEqual("call math", node, c.math, have.math);
                    self.expectEqual("call str_test", node, c.str_test, have.str_test);
                    // Which compiled forms the bound call carries: replace, extract, format, match.
                    const compiled = @as(u4, @intFromBool(c.replace != null)) |
                        @as(u4, @intFromBool(c.extract != null)) << 1 |
                        @as(u4, @intFromBool(c.format != null)) << 2 | @as(u4, @intFromBool(c.match != null)) << 3;
                    self.expectEqual("call compiled", node, compiled, have.compiled);
                }
            },
            .case_ => |k| {
                self.expectEqual("tag", node, program.Tag.case, n.tag);
                if (n.tag == .case) {
                    self.expectEqual("case arity", node, 2 * k.whens.len + 1, ops.len);
                    if (ops.len == 2 * k.whens.len + 1) {
                        for (k.whens, 0..) |*w, i| {
                            self.operand("condition", node, ops[2 * i], &w.cond);
                            self.operand("value", node, ops[2 * i + 1], @as(?*const ast.Expr, w.then));
                        }
                        self.operand("else", node, ops[2 * k.whens.len], @as(?*const ast.Expr, k.else_));
                    }
                    self.expectEqual("case result", node, k.result_type, prog.attrs[n.aux].case.result_type);
                    self.expectEqual("case dec", node, k.dec, prog.attrs[n.aux].case.dec);
                }
            },
        }

        // The columns: the ordered walk with its repeats, then the set questions each consumer asks.
        try self.columns(node, p, exprColumns, e, exprSet, exprReads);

        // The integer interval and its first column, asked with every column of the tree a bare key.
        if (e.* == .binop) {
            var tree_cols: std.ArrayList(usize) = .empty;
            defer tree_cols.deinit(self.gpa);
            try filter_ast.appendExprColumns(e.*, &tree_cols, self.gpa);
            var keys: std.ArrayList(ast.Expr) = .empty;
            defer keys.deinit(self.gpa);
            for (tree_cols.items) |ci| {
                const seen = for (keys.items) |k| {
                    if (k.col_ref.col_idx == ci) break true;
                } else false;
                if (!seen) try keys.append(self.gpa, .{ .col_ref = .{
                    .col_idx = ci,
                    .physical_type = .INT64,
                    .expr_type = .i64,
                } });
            }
            self.expectRange(node, plan_facts.tree.range(e.*, keys.items), p.range);
            self.expectEqual("first key", node, plan_facts.tree.firstColumn(e.*, keys.items), blk: {
                if (p.first_col == program.none) break :blk @as(?usize, null);
                for (keys.items, 0..) |k, i| if (k.col_ref.col_idx == p.first_col) break :blk @as(?usize, i);
                break :blk @as(?usize, null);
            });
            // The same questions with a column left out of the keys: the program must refuse what the tree refuses.
            if (keys.items.len > 1) {
                const rest = keys.items[1..];
                const tree_range = plan_facts.tree.range(e.*, rest);
                var program_range: ?program.Range = p.range;
                for (prog.columns(node)) |ci| {
                    if (!for (rest) |k| {
                        if (k.col_ref.col_idx == ci) break true;
                    } else false) program_range = null;
                }
                self.expectRange(node, tree_range, program_range);
            }
        }
    }

    /// The columns of `node` against the tree's three walks: the ordered list with repeats, the column sets under
    /// `markSet` both ways, and `mentions` for every column up to the highest and two more.
    fn columns(
        self: *Checker,
        node: u32,
        p: program.Props,
        tree: anytype,
        subject: anytype,
        comptime set_of: anytype,
        reads_of: anytype,
    ) Error!void {
        _ = p;
        const prog = self.prog;
        var tree_cols: std.ArrayList(usize) = .empty;
        defer tree_cols.deinit(self.gpa);
        try tree(subject, &tree_cols, self.gpa);
        var prog_cols: std.ArrayList(usize) = .empty;
        defer prog_cols.deinit(self.gpa);
        try prog.appendColumns(self.gpa, node, &prog_cols);
        self.compared += 1;
        if (!std.mem.eql(usize, tree_cols.items, prog_cols.items)) {
            self.differ("columns (ordered)", node, tree_cols.items, prog_cols.items);
        }
        var top: usize = 0;
        for (tree_cols.items) |ci| top = @max(top, ci + 1);
        // A column far out is one element of a sparse set: the comparison below is over the columns named, and the one
        // past them, never a bitmap as wide as the schema.
        var named: std.ArrayList(usize) = .empty;
        defer named.deinit(self.gpa);
        try named.appendSlice(self.gpa, tree_cols.items);
        try named.append(self.gpa, top);
        try named.append(self.gpa, top + 1);
        try named.append(self.gpa, 0);
        for (named.items) |ci| {
            self.expectEqual("mentions", node, reads_of(subject, ci), prog.mentions(node, ci));
        }
        const limit = if (top <= 1 << 16) top + 2 else 0;
        if (limit != 0) {
            const set_tree = try self.gpa.alloc(bool, limit);
            defer self.gpa.free(set_tree);
            const set_prog = try self.gpa.alloc(bool, limit);
            defer self.gpa.free(set_prog);
            inline for ([_]bool{ true, false }) |v| {
                @memset(set_tree, !v);
                @memset(set_prog, !v);
                set_of(subject, set_tree, v);
                prog.markColumns(node, set_prog, v);
                self.compared += 1;
                if (!std.mem.eql(bool, set_tree, set_prog)) self.differ("mark_set", node, set_tree, set_prog);
            }
        }
    }

    /// A predicate tree node against the node it was interned into.
    fn visitFilter(self: *Checker, f: *const filter_ast.Filter, node: u32) Error!void {
        const prog = self.prog;
        const n = prog.nodes[node];
        const p = prog.props.get(node);
        self.expectEqual("predicate kind", node, program.Kind.pred, p.kind);
        self.expectEqual("predicate cannot_fail", node, plan_facts.tree.filterCannotFail(f.*), p.cannot_fail);
        const ops = prog.operands(node);
        switch (f.*) {
            .and_filter, .or_filter => |c| {
                const want: program.Tag = if (f.* == .and_filter) .pred_and else .pred_or;
                self.expectEqual("tag", node, want, n.tag);
                if (n.tag == want) {
                    self.expectEqual("arity", node, c.children.len, ops.len);
                    if (c.children.len == ops.len) {
                        for (c.children, ops) |*child, at| self.operand("conjunct", node, at, child);
                    }
                    const set = prog.attrs[n.aux].set;
                    self.expectEqual("null member", node, c.null_member, set.null_member);
                    self.expectEqual("in set", node, @intFromPtr(c.in_set), set.in_set);
                }
            },
            .expr => |x| {
                self.expectEqual("tag", node, program.Tag.pred_expr, n.tag);
                if (n.tag == .pred_expr) {
                    self.operand("left", node, n.a, x.left);
                    self.operand("right", node, n.b, x.right);
                    self.expectEqual("operator", node, x.op, prog.attrs[n.aux].cmp);
                }
            },
            .expr_like => |m| {
                self.expectEqual("tag", node, program.Tag.pred_expr_like, n.tag);
                if (n.tag == .pred_expr_like) {
                    self.operand("expr", node, n.a, m.expr);
                    const a = prog.attrs[n.aux].expr_like;
                    self.expectEqual("kind", node, m.kind, a.kind);
                    self.expectEqual("negate", node, m.negate, a.negate);
                    self.expectEqual("fold", node, m.fold, a.fold);
                    self.expectEqual("operand", node, true, std.mem.eql(u8, m.operand, a.operand));
                }
            },
            .expr_in => |e| {
                self.expectEqual("tag", node, program.Tag.pred_expr_in, n.tag);
                if (n.tag == .pred_expr_in) {
                    self.operand("expr", node, n.a, e.expr);
                    self.expectEqual("expr_in", node, @intFromPtr(e), prog.attrs[n.aux].expr_in.ptr);
                }
            },
            .expr_null_check => |m| {
                self.expectEqual("tag", node, program.Tag.pred_expr_null, n.tag);
                if (n.tag == .pred_expr_null) {
                    self.operand("expr", node, n.a, m.expr);
                    self.expectEqual("is_not", node, m.is_not, prog.attrs[n.aux].expr_null);
                }
            },
            else => {
                self.expectEqual("tag", node, program.Tag.pred_leaf, n.tag);
                if (n.tag == .pred_leaf) {
                    self.expectEqual("leaf", node, true, program.leafSame(f.*, prog.attrs[n.aux].leaf));
                }
            },
        }
        try self.columns(node, p, filterColumns, f, filterSet, filterReads);
    }

    /// The array's own invariants: operands precede their node, and a node's operands are all there.
    fn order(self: *Checker) void {
        const prog = self.prog;
        for (prog.nodes, 0..) |n, i| {
            self.compared += 1;
            const ok = switch (n.tag) {
                .lit, .col, .pred_leaf => true,
                .binop, .pred_expr => n.a < i and n.b < i,
                .pred_expr_like, .pred_expr_in, .pred_expr_null => n.a < i,
                .call, .case, .pred_and, .pred_or => for (prog.args[n.a..][0..n.b]) |a| {
                    if (a != program.none and a >= i) break false;
                } else true,
            };
            if (!ok) self.differ("operand order", @intCast(i), true, false);
        }
    }

    /// The roots the query should have against the roots the program has: count, then each one's kind, index and tree.
    fn roots(self: *Checker, expected: []const Expected, trees: []const program.RootTree) void {
        const have = self.prog.roots;
        self.compared += 1;
        if (expected.len != have.len or have.len != trees.len) {
            self.differ("root count", 0, expected.len, have.len);
            return;
        }
        for (expected, have, trees, 0..) |want, got, tree, i| {
            self.compared += 3;
            if (want.kind != got.kind) self.differ("root kind", @intCast(i), want.kind, got.kind);
            if (want.index != got.index) self.differ("root index", @intCast(i), want.index, got.index);
            const same = (want.tree.expr == tree.expr) and (want.tree.filter == tree.filter);
            if (!same) self.differ("root tree", @intCast(i), treeAddress(want.tree), treeAddress(tree));
            // The root node is the node the root tree's own visit produced.
            self.compared += 1;
            const produced = if (tree.expr) |x|
                self.produced.contains(key(x, got.node))
            else
                self.produced.contains(key(tree.filter.?, got.node));
            if (!produced) self.differ("root node", @intCast(i), got.node, @as(u32, 0));
        }
    }
};

fn exprColumns(x: *const ast.Expr, list: *std.ArrayList(usize), gpa: std.mem.Allocator) std.mem.Allocator.Error!void {
    try filter_ast.appendExprColumns(x.*, list, gpa);
}

fn exprSet(x: *const ast.Expr, cols: []bool, v: bool) void {
    plan_facts.tree.markSet(cols, x.*, v);
}

fn exprReads(x: *const ast.Expr, ci: usize) bool {
    return plan_facts.tree.mentions(x.*, ci);
}

fn filterColumns(
    x: *const filter_ast.Filter,
    list: *std.ArrayList(usize),
    gpa: std.mem.Allocator,
) std.mem.Allocator.Error!void {
    try x.collectColumns(list, gpa);
}

fn filterSet(x: *const filter_ast.Filter, cols: []bool, v: bool) void {
    filter_ast.markAllColumns(x.*, cols, v);
}

fn filterReads(x: *const filter_ast.Filter, ci: usize) bool {
    return filter_ast.reads(x.*, ci);
}

fn treeAddress(t: program.RootTree) usize {
    if (t.expr) |x| return @intFromPtr(x);
    if (t.filter) |f| return @intFromPtr(f);
    return 0;
}

fn litSame(a: ast.Literal, b: ast.Literal) bool {
    if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
    return switch (a) {
        .i64 => |v| v == b.i64,
        .i128 => |v| v == b.i128,
        .f64 => |v| @as(u64, @bitCast(v)) == @as(u64, @bitCast(b.f64)),
        .str => |v| std.mem.eql(u8, v, b.str),
        .dec => |v| v.unscaled == b.dec.unscaled and std.meta.eql(v.spec, b.dec.spec),
        .bool_ => |v| v == b.bool_,
        .null_ => true,
    };
}

/// Check `b`'s program against the tree nodes it visited and the roots the query should have (`expected`). The tree
/// must not have been tied to the program yet: the reference walks are the tree's own, and answering from the program
/// would compare it with itself.
pub fn run(
    gpa: std.mem.Allocator,
    b: *const program.Builder,
    prog: *const program.Program,
    file: ?*const schema.FileMetaData,
    expected: []const Expected,
) Error!void {
    var c: Checker = .{ .gpa = gpa, .prog = prog, .file = file };
    defer c.produced.deinit(gpa);
    checking = true;
    defer checking = false;
    c.order();
    const visits = b.visits.?.items;
    const fvisits = b.filter_visits.?.items;
    try c.produced.ensureTotalCapacity(gpa, @intCast(visits.len + fvisits.len));
    for (visits) |v| c.produced.putAssumeCapacity(Checker.key(v.expr, v.node), {});
    for (fvisits) |v| c.produced.putAssumeCapacity(Checker.key(v.filter, v.node), {});
    c.roots(expected, b.root_trees.items);
    for (visits) |v| {
        std.debug.assert(v.expr.ref() == null);
        try c.visit(v.expr, v.node);
    }
    for (fvisits) |v| try c.visitFilter(v.filter, v.node);
    _ = counters.programs.fetchAdd(1, .monotonic);
    _ = counters.roots.fetchAdd(prog.roots.len, .monotonic);
    _ = counters.visited.fetchAdd(b.stats.visited, .monotonic);
    _ = counters.nodes.fetchAdd(prog.nodes.len, .monotonic);
    _ = counters.shared.fetchAdd(b.stats.shared, .monotonic);
    _ = counters.compared.fetchAdd(c.compared, .monotonic);
    var buf: [224]u8 = undefined;
    const fmt = "program roots={d} expected={d} visited={d} nodes={d} shared={d} compared={d} mismatched={d}\n";
    appendLog(std.fmt.bufPrint(&buf, fmt, .{
        prog.roots.len,
        expected.len,
        b.stats.visited,
        prog.nodes.len,
        b.stats.shared,
        c.compared,
        @intFromBool(c.failed),
    }) catch return);
    if (c.failed) return error.ProgramMismatch;
}

/// A negative control for the gate: corrupt the program the way `ZPQ_EXPR_PARITY_INJECT` says, so a run shows the gate
/// red. `property` flips a derived fact of the first node, `root` drops the last root, `operand` swaps the first
/// binary node's operands. (`undeclared` and `unclosed` act on the log, in `fallback` and `flush`.)
pub fn inject(prog: *const program.Program) void {
    const what = getenv("ZPQ_EXPR_PARITY_INJECT") orelse return;
    if (prog.nodes.len == 0) return;
    if (std.mem.eql(u8, what, "property")) {
        prog.props.items(.nullable)[0] = !prog.props.items(.nullable)[0];
    } else if (std.mem.eql(u8, what, "root")) {
        if (prog.roots.len > 0) @constCast(prog).roots = prog.roots[0 .. prog.roots.len - 1];
    } else if (std.mem.eql(u8, what, "operand")) {
        const nodes = @constCast(prog.nodes);
        for (nodes) |*n| if (n.tag == .binop) {
            std.mem.swap(u32, &n.a, &n.b);
            break;
        };
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The roots a query should have, and what a bind that cannot be checked says

/// The residual filters of the lookups in `f`, then those of theirs: the order the builder makes them roots in.
fn appendResiduals(
    a: std.mem.Allocator,
    out: *std.ArrayList(Expected),
    f: *const filter_ast.Filter,
) std.mem.Allocator.Error!void {
    var queue: std.ArrayList(*const filter_ast.Filter) = .empty;
    try lookupResiduals(a, &queue, f);
    var at: usize = 0;
    while (at < queue.items.len) : (at += 1) {
        const r = queue.items[at];
        try out.append(a, .{ .kind = .residual, .index = 0, .tree = .{ .filter = r } });
        try lookupResiduals(a, &queue, r);
    }
}

fn lookupResiduals(
    a: std.mem.Allocator,
    queue: *std.ArrayList(*const filter_ast.Filter),
    f: *const filter_ast.Filter,
) std.mem.Allocator.Error!void {
    switch (f.*) {
        .and_filter, .or_filter => |c| for (c.children) |*child| try lookupResiduals(a, queue, child),
        .lookup => |l| if (l.residual) |r| try queue.append(a, &r.filter),
        else => {},
    }
}

/// An aggregate's roots as the query holds them (`AggregateRoots.expected`).
pub fn aggregateExpected(self: program.AggregateRoots, a: std.mem.Allocator) std.mem.Allocator.Error![]const Expected {
    var out: std.ArrayList(Expected) = .empty;
    for (self.calls, 0..) |*call, i| {
        if (call.where) |*w| {
            try out.append(a, .{ .kind = .agg_where, .index = @intCast(i), .tree = .{ .filter = w } });
            try appendResiduals(a, &out, w);
        }
        const at: u32 = @intCast(i);
        if (call.arg) |*arg| try out.append(a, .{ .kind = .agg_arg, .index = at, .tree = .{ .expr = arg } });
        if (call.arg2) |*arg| try out.append(a, .{ .kind = .agg_arg2, .index = at, .tree = .{ .expr = arg } });
    }
    for (self.keys, 0..) |*key, i| {
        try out.append(a, .{ .kind = .key, .index = @intCast(i), .tree = .{ .expr = key } });
    }
    if (self.filter) |f| {
        try out.append(a, .{ .kind = .filter, .index = 0, .tree = .{ .filter = f } });
        try appendResiduals(a, &out, f);
    }
    return out.items;
}

/// A row query's roots as the query holds them (`RowRoots.expected`).
pub fn rowExpected(self: program.RowRoots, a: std.mem.Allocator) std.mem.Allocator.Error![]const Expected {
    var out: std.ArrayList(Expected) = .empty;
    for (self.items, 0..) |*item, i| {
        try out.append(a, .{ .kind = .select, .index = @intCast(i), .tree = .{ .expr = &item.expr } });
    }
    if (self.filter) |f| {
        try out.append(a, .{ .kind = .filter, .index = 0, .tree = .{ .filter = f } });
        try appendResiduals(a, &out, f);
    }
    for (self.sort_keys, 0..) |key, i| {
        try out.append(a, .{ .kind = .row_key, .index = @intCast(i), .tree = .{ .expr = key } });
    }
    return out.items;
}

/// Why a bind did not end with its trees tied to a program.
pub const Skip = enum { refused, unsupported, tied, unbudgeted };

pub inline fn skipped(why: Skip) void {
    if (comptime !enabled) return;
    if (!engaged()) return;
    var buf: [48]u8 = undefined;
    appendLog(std.fmt.bufPrint(&buf, "skipped {s}\n", .{@tagName(why)}) catch return);
}

/// A builder that made no node holds no root, so a query that expects any is one whose roots were never added.
pub fn emptyProgram(expected: usize) Error!void {
    if (expected == 0) return;
    _ = counters.mismatched.fetchAdd(1, .monotonic);
    std.debug.print("expr program parity: root count differs at node 0 (tree {d}, array 0)\n", .{expected});
    var buf: [128]u8 = undefined;
    const fmt = "program roots=0 expected={d} visited=0 nodes=0 shared=0 compared=1 mismatched=1\n";
    appendLog(std.fmt.bufPrint(&buf, fmt, .{expected}) catch return error.ProgramMismatch);
    return error.ProgramMismatch;
}
