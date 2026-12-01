//! Holding a program to the tree it was built beside.
//!
//! A program derives, from operands alone, every property the bound tree caches or walks for (`Expr.typeOf`,
//! `decSpec`, `mayBeNull`, `isBoolean`, `float32`, `involvesFloat`, `depth`, `parser.intTypeOf`, the columns it
//! reads, the plan-time walkers of `plan_facts.zig`). When the check is engaged, every tree node the builder visited is
//! compared with the node it was interned into, property by property, before the tree is tied to the program; a
//! difference stops the query at bind with `error.ProgramMismatch` and names the property, the node and both values.
//! The tree still answers on its own, so nothing here can make a correct tree wrong, only make a wrong program loud.
//!
//! Engagement: `ZPQ_EXPR_PARITY=1` in the environment of any zpq process (the check runner sets it for every case it
//! runs, in-process or as a child). `ZPQ_EXPR_PARITY_LOG=path` appends one line per program checked, one per walker
//! that first answered from the tree, and a last line of counts, so a run's coverage can be added up across processes.
//! `ZPQ_EXPR_PARITY_TRACE=1` prints a stack trace at the first question each walker answers from the tree.

const std = @import("std");
const builtin = @import("builtin");
const ast = @import("ast.zig");
const filter_ast = @import("../filter/ast.zig");
const schema = @import("../schema.zig");
const metadata = @import("../parquet/metadata.zig");
const parser = @import("parser.zig");
const program = @import("program.zig");
const plan_facts = @import("plan_facts.zig");
const agg = @import("agg.zig");
const Atomic = @import("../wasm_atomic.zig").Value;

pub const Error = error{ OutOfMemory, ProgramMismatch };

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
    /// Questions a node without a program had the tree answer.
    pub var fallbacks: Atomic(u64) = .init(0);
};

pub const Walker = enum { mentions, mark_set, exact_tree, float_safe, range, collect_columns, append_columns };

var env_state: Atomic(u8) = .init(0);
/// Set while this thread runs the check: its reference walks are the tree's answers by design, not a node a program is
/// missing, and they are not counted as such.
threadlocal var checking = false;
/// For tests: force the check on or off whatever the environment says.
pub var forced: ?bool = null;
var logged: [@typeInfo(Walker).@"enum".field_names.len]Atomic(u8) = @splat(.init(0));
var fallback_counts: [@typeInfo(Walker).@"enum".field_names.len]Atomic(u64) = @splat(.init(0));
var program_counts: [@typeInfo(Walker).@"enum".field_names.len]Atomic(u64) = @splat(.init(0));

/// A question a program answered (counted only while the check is engaged).
pub fn answered(walker: Walker) void {
    if (checking or !engaged()) return;
    _ = program_counts[@backingInt(walker)].fetchAdd(1, .monotonic);
}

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

/// A question the tree answered because the node has no program. Counted, and noted once per walker in the log.
pub fn fallback(e: ast.Expr, walker: Walker) void {
    // A leaf has no program and needs none: its answer is one step.
    if (checking or e == .literal or e == .col_ref or !engaged()) return;
    _ = counters.fallbacks.fetchAdd(1, .monotonic);
    _ = fallback_counts[@backingInt(walker)].fetchAdd(1, .monotonic);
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

/// Write this process's counts of plan-time questions to the log, as `walker=answered_by_program/answered_by_tree`. A
/// process calls it as it ends.
pub fn flush() void {
    if (!engaged()) return;
    var buf: [256]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    w.writeAll("questions") catch return;
    var any = false;
    inline for (@typeInfo(Walker).@"enum".field_names, 0..) |name, i| {
        const by_program = program_counts[i].load(.monotonic);
        const by_tree = fallback_counts[i].load(.monotonic);
        if (by_program != 0 or by_tree != 0) {
            any = true;
            w.print(" {s}={d}/{d}", .{ name, by_program, by_tree }) catch return;
        }
    }
    if (!any) return;
    w.writeAll("\n") catch return;
    appendLog(w.buffered());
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

const Checker = struct {
    gpa: std.mem.Allocator,
    prog: *const program.Program,
    file: ?*const schema.FileMetaData,
    compared: u64 = 0,
    failed: bool = false,
    visit_index: usize = 0,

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

    fn visit(self: *Checker, e: *const ast.Expr, node: u32) Error!void {
        const prog = self.prog;
        const p = prog.props.get(node);
        self.expectEqual("lane", node, e.typeOf(), switch (p.kind) {
            .i64 => ast.Type.i64,
            .f64 => ast.Type.f64,
            .str => ast.Type.str,
            .dec => ast.Type.dec,
            .pred => unreachable,
        });
        self.expectEqual("dec", node, e.decSpec(), p.dec);
        self.expectEqual("temporal", node, e.temporal(), p.temporal);
        self.expectEqual("utc", node, e.isUtc(), p.utc);
        self.expectEqual("nullable", node, e.mayBeNull(), p.nullable);
        self.expectEqual("boolean", node, e.isBoolean(), p.boolean);
        self.expectEqual("float32", node, e.float32(), p.float32);
        self.expectEqual("involves_float", node, e.involvesFloat(), p.involves_float);
        self.expectEqual("height", node, e.depth(), p.height);
        if (self.file) |file| {
            self.expectEqual("int", node, parser.intTypeOf(file, e.*), p.int);
            // What the binder stored for `+ - *` must be what the program derived, where it proved anything.
            if (e.* == .binop) if (e.binop.int) |stored| {
                self.expectEqual("stored int", node, stored, p.int orelse stored);
            };
        }
        self.expectEqual("exact", node, plan_facts.tree.exactTree(e.*), p.exact);
        self.expectEqual("float_safe", node, plan_facts.tree.floatTreeSafe(e.*), p.float_safe);

        // The columns: the ordered walk with its repeats, then the set questions each consumer asks.
        var tree_cols: std.ArrayList(usize) = .empty;
        defer tree_cols.deinit(self.gpa);
        try filter_ast.appendExprColumns(e.*, &tree_cols, self.gpa);
        var prog_cols: std.ArrayList(usize) = .empty;
        defer prog_cols.deinit(self.gpa);
        try prog.appendColumns(self.gpa, node, &prog_cols);
        self.compared += 1;
        if (!std.mem.eql(usize, tree_cols.items, prog_cols.items)) {
            self.differ("columns (ordered)", node, tree_cols.items, prog_cols.items);
        }
        var top: usize = 0;
        for (tree_cols.items) |ci| top = @max(top, ci + 1);
        const limit = top + 2;
        const set_tree = try self.gpa.alloc(bool, limit);
        defer self.gpa.free(set_tree);
        const set_prog = try self.gpa.alloc(bool, limit);
        defer self.gpa.free(set_prog);
        inline for ([_]bool{ true, false }) |v| {
            @memset(set_tree, !v);
            @memset(set_prog, !v);
            plan_facts.tree.markSet(set_tree, e.*, v);
            prog.markColumns(node, set_prog, v);
            self.compared += 1;
            if (!std.mem.eql(bool, set_tree, set_prog)) self.differ("mark_set", node, set_tree, set_prog);
        }
        @memset(set_tree, false);
        e.collectColumnsTree(set_tree);
        @memset(set_prog, false);
        prog.markColumns(node, set_prog, true);
        self.compared += 1;
        if (!std.mem.eql(bool, set_tree, set_prog)) self.differ("collect_columns", node, set_tree, set_prog);
        for (0..limit) |ci| {
            self.expectEqual("mentions", node, plan_facts.tree.mentions(e.*, ci), prog.mentions(node, ci));
        }

        // The integer interval and its first column, asked with every column of the tree a bare key.
        if (e.* == .binop) {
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
            self.expectRange(node, plan_facts.tree.range(e.*, keys.items), blk: {
                const rg = p.range orelse break :blk null;
                break :blk rg;
            });
            self.expectEqual("first key", node, plan_facts.tree.firstColumn(e.*, keys.items), blk: {
                if (p.first_col == program.none) break :blk @as(?usize, null);
                for (keys.items, 0..) |k, i| if (k.col_ref.col_idx == p.first_col) break :blk @as(?usize, i);
                break :blk @as(?usize, null);
            });
        }
    }

    /// The array's own invariants: operands precede their node, and a node's operands are all there.
    fn order(self: *Checker) void {
        const prog = self.prog;
        for (prog.nodes, 0..) |n, i| {
            self.compared += 1;
            const ok = switch (n.tag) {
                .lit, .col, .pred_leaf => true,
                .binop, .pred_expr => n.a < i and n.b < i,
                .call, .case, .pred_and, .pred_or => for (prog.args[n.a..][0..n.b]) |a| {
                    if (a != program.none and a >= i) break false;
                } else true,
            };
            if (!ok) self.differ("operand order", @intCast(i), true, false);
        }
    }
};

/// Check `b`'s program against the tree nodes it visited. The tree must not have been tied to the program yet: the
/// reference walks are the tree's own, and answering from the program would compare it with itself.
pub fn run(
    gpa: std.mem.Allocator,
    b: *const program.Builder,
    prog: *const program.Program,
    file: ?*const schema.FileMetaData,
) Error!void {
    var c: Checker = .{ .gpa = gpa, .prog = prog, .file = file };
    checking = true;
    defer checking = false;
    c.order();
    for (b.visits.?.items) |v| {
        std.debug.assert(v.expr.ref() == null);
        try c.visit(v.expr, v.node);
        c.visit_index += 1;
    }
    _ = counters.programs.fetchAdd(1, .monotonic);
    _ = counters.roots.fetchAdd(prog.roots.len, .monotonic);
    _ = counters.visited.fetchAdd(b.stats.visited, .monotonic);
    _ = counters.nodes.fetchAdd(prog.nodes.len, .monotonic);
    _ = counters.shared.fetchAdd(b.stats.shared, .monotonic);
    _ = counters.compared.fetchAdd(c.compared, .monotonic);
    var buf: [192]u8 = undefined;
    const fmt = "program roots={d} visited={d} nodes={d} shared={d} compared={d} mismatched={d}\n";
    appendLog(std.fmt.bufPrint(&buf, fmt, .{
        prog.roots.len, b.stats.visited, prog.nodes.len, b.stats.shared, c.compared, @intFromBool(c.failed),
    }) catch return);
    if (c.failed) return error.ProgramMismatch;
}

// ---------------------------------------------------------------------------------------------------------------------
// Building a query's program where it is bound

/// Build the program of the roots `add` registers, check it against the trees when asked, and tie the trees to it. The
/// trees must be final: whatever is copied out of them before this keeps no program, and is answered the tree's way. A
/// tree the program has no node for, or one already tied to another program, leaves the query without one.
pub fn attach(
    arena: std.mem.Allocator,
    file: ?*const schema.FileMetaData,
    ctx: anytype,
    comptime add: anytype,
) Error!void {
    // What building needs and the program does not is freed here; the program itself stays in `arena`.
    var scratch = std.heap.ArenaAllocator.init(std.heap.page_allocator);
    defer scratch.deinit();
    var b = program.Builder.init(arena, scratch.allocator(), file, engaged());
    add(ctx, &b) catch |err| switch (err) {
        error.ProgramUnsupported => return,
        error.OutOfMemory => return error.OutOfMemory,
    };
    const prog = b.finish() catch return error.OutOfMemory;
    if (b.visits != null) try run(scratch.allocator(), &b, prog, file);
    b.attach(prog);
}

/// An aggregate's roots: each call's argument, second argument and FILTER, the group keys, then the WHERE.
pub const AggregateRoots = struct {
    calls: []const agg.AggCall,
    keys: []const ast.Expr = &.{},
    filter: ?*const filter_ast.Filter = null,

    pub fn add(self: AggregateRoots, b: *program.Builder) program.Error!void {
        for (self.calls, 0..) |*call, i| {
            if (call.arg) |*arg| try b.addExpr(arg, .agg_arg, @intCast(i));
            if (call.arg2) |*arg| try b.addExpr(arg, .agg_arg2, @intCast(i));
            if (call.where) |*w| try b.addFilter(w, .agg_where, @intCast(i));
        }
        for (self.keys, 0..) |*key, i| try b.addExpr(key, .key, @intCast(i));
        if (self.filter) |f| try b.addFilter(f, .filter, 0);
    }
};

/// A row query's roots: the select expressions, the WHERE, and the computed sort keys.
pub const RowRoots = struct {
    items: []const ast.SelectItem = &.{},
    filter: ?*const filter_ast.Filter = null,
    sort_keys: []const *const ast.Expr = &.{},

    pub fn add(self: RowRoots, b: *program.Builder) program.Error!void {
        for (self.items, 0..) |*item, i| try b.addExpr(&item.expr, .select, @intCast(i));
        if (self.filter) |f| try b.addFilter(f, .filter, 0);
        for (self.sort_keys, 0..) |key, i| try b.addExpr(key, .row_key, @intCast(i));
    }
};
