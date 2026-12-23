//! The flat expression program: one dependency-ordered array of nodes per query and input schema, built beside the
//! bound tree at bind (EXPR-CORE §3).
//!
//! - **No node points at another node.** Operands are indices below the node's own (`args` holds the lists of n-ary
//!   nodes), so a pass is a loop over the array and nothing recurses. `irHoldsNoPointers` asserts it at compile time.
//! - **Hash-consed.** A node that already exists is not added again; structural equality is index equality. The key
//!   holds everything that can change a result: the tag, ordered operands, the attributes the binder chose (a call's
//!   function, result type and DECIMAL spec, a column's physical type and nullability, a literal's exact value) and the
//!   *context* the node is evaluated in. A CASE arm's value is evaluated only over the rows that take the arm, so a
//!   node under an arm is never shared with the same expression elsewhere (a fault is the arm's, not the query's). A
//!   context is defined by its parent, its arm and the conditions up to that arm, so two identical CASEs still share.
//! - **Predicates and values are one array.** A CASE holds conditions (`pred_and`, `pred_or`, `pred_leaf`) and a
//!   comparison of two expressions (`pred_expr`) holds value nodes, so the crossing between the two trees is an
//!   operand index, not a restart of any counter.
//! - **Properties are columns beside the array,** filled when a node is created from its operands' entries: lane,
//!   DECIMAL spec, SQL integer type, nullability, boolean-ness, FLOAT typing, height, and the facts the plan-time
//!   passes ask (the columns read, exact and float-safe trees, an integer interval).
//! - **Operand order.** The builder emits left before right, in the order the evaluator visits a node's operands (a
//!   CASE's condition, then its value, arm by arm, then ELSE), and a shared node sits at its first use. The first
//!   evaluation order a later evaluator must reproduce to keep which error wins is therefore the array's order.
//!
//! A tree node is tied to its program node by `ast.Ref`, set only after the whole query is bound and, when asked,
//! checked against the tree (`program_check.zig`). The tree stays whole until the filter trees go (EC8).

const std = @import("std");
const ast = @import("ast.zig");
const filter_ast = @import("../filter/ast.zig");
const schema = @import("../schema.zig");
const metadata = @import("../parquet/metadata.zig");
const memory = @import("../memory.zig");
const agg = @import("agg.zig");
const program_check = @import("program_check.zig");

pub const none: u32 = std.math.maxInt(u32);

pub const Error = error{
    OutOfMemory,
    /// A tree the program has no node for: a shape the binders never build, or a join lookup inside a CASE condition,
    /// or a program too large for 32-bit indices. The caller leaves the tree without a program, which is always
    /// correct.
    ProgramUnsupported,
    /// The query's memory budget would not hold the program, or the work of building it. The caller leaves the tree
    /// without a program, so a budget that a query fits never fails it for want of one.
    ProgramRefused,
};

/// What a node evaluates to: one of the four expression lanes, or a predicate.
pub const Kind = enum(u8) { i64, f64, str, dec, pred };

pub const Tag = enum(u8) {
    lit,
    col,
    binop,
    call,
    /// `args` holds `cond0, then0, cond1, then1, ..., else`; a NULL branch or an absent ELSE is `none`.
    case,
    pred_and,
    pred_or,
    pred_leaf,
    /// A comparison of two expressions (`a`, `b`); `aux` names its operator.
    pred_expr,
    /// `expr LIKE pattern` (`a`); `aux` holds its pattern and flags.
    pred_expr_like,
    /// `expr IN (literals)` (`a`); `aux` names its prepared probe by identity.
    pred_expr_in,
    /// `expr IS [NOT] NULL` (`a`); `aux` holds `is_not`.
    pred_expr_null,
};

/// One node: no pointers, so nothing in it can be followed. `a` and `b` are the operands of a binary node, the
/// start and length of the operand list of an n-ary one. `aux` indexes `Program.attrs`.
pub const Node = struct {
    tag: Tag,
    kind: Kind,
    ctx: u32,
    a: u32,
    b: u32,
    aux: u32,
};

pub const CallAttr = struct {
    func: ast.Func,
    result_type: ast.Type,
    dec: ?ast.Dec,
    temporal: ?ast.Temporal,
    utc: bool,
    bytes: ast.BytesKind,
    fixed_len: ?i32,
    part: ?ast.DatePart,
    diff: ?ast.DiffPart,
    int: ?ast.IntType,
    lenient: bool,
    math: ?ast.MathFn,
    str_test: ?ast.StrTest,
    /// Which compiled forms the bound call carries (replace, extract, format, match). They are compiled from the
    /// call's literal operands, which are nodes, so only their presence is an attribute.
    compiled: u4,
};

pub const CaseAttr = struct { temporal: ?ast.Temporal, utc: bool, bytes: ast.BytesKind, fixed_len: ?i32, result_type: ast.Type, dec: ?ast.Dec };
pub const BinAttr = struct {
    op: ast.Op,
    /// The binder's DECIMAL spec. Not a function of the operands alone: `-x` is `0 - x` with x's own spec.
    dec: ?ast.Dec,
    /// The SQL integer type the binder stored on the tree node (`BinOp.int`), which the narrow-type overflow checks of
    /// `+ - *` and `//` read. Null where the binder stored none, even where a type could be derived from the operands:
    /// an evaluator that checks a range the tree does not would fail a query the tree answers.
    int: ?ast.IntType = null,
    bytes: ast.BytesKind = .text,
};
/// An AND or OR: the IN list's prepared set (compared by identity) and the NULL member flag.
pub const SetAttr = struct { null_member: bool, in_set: usize };
pub const ExprLikeAttr = struct { kind: filter_ast.LikeKind, operand: []const u8, negate: bool, fold: bool };
pub const ExprInAttr = struct { ptr: usize };

/// What a node carries besides its tag and operands. A pointer-valued field is a tree-side or file-side object the
/// node merely names (a column's `Fetch`), never another node.
pub const Attr = union(enum) {
    lit: ast.Literal,
    col: ast.ColRef,
    bin: BinAttr,
    call: CallAttr,
    case: CaseAttr,
    set: SetAttr,
    /// A predicate on one column and a literal (or a null check, a LIKE, a join lookup).
    leaf: filter_ast.Filter,
    cmp: filter_ast.Operator,
    expr_like: ExprLikeAttr,
    expr_in: ExprInAttr,
    expr_null: bool,
};

/// An integer interval of a tree of INT32/INT64/BOOLEAN columns and integer literals, `+ - *` only, that fits i64
/// at every node: the tree cannot fault, and with `column` it varies with some column (`group_dependencies`).
pub const Range = struct { lo: i128, hi: i128, column: bool = false };

/// The per-node properties. A node's entry is computed from its operands' entries alone.
pub const Props = struct {
    kind: Kind,
    /// `Expr.decSpec`: the DECIMAL type in exact arithmetic (an integer widens), null for DOUBLE, strings, predicates.
    dec: ?ast.Dec,
    /// `parser.intTypeOf`: the SQL integer type, where it can be proved.
    int: ?ast.IntType,
    temporal: ?ast.Temporal,
    utc: bool,
    bytes: ast.BytesKind,
    fixed_len: ?i32,
    /// `Expr.mayBeNull`.
    nullable: bool,
    /// `Expr.isBoolean`.
    boolean: bool,
    /// `Expr.float32` and `Expr.involvesFloat`.
    float32: ast.Expr.Float32,
    involves_float: bool,
    /// `Expr.depth`: the tree's height, a leaf being 1. A CASE counts its values, not its conditions.
    height: u32,
    /// `consumer.AggTarget.exactTree`: DECIMAL and integer leaves under DECIMAL arithmetic only.
    exact: bool,
    /// `consumer.scan.floatTreeSafe`: FLOAT and DOUBLE leaves under DOUBLE arithmetic only.
    float_safe: bool,
    /// `exact_tiles.treeAdmits`: DECIMAL columns of 32 or 64 bits and literals under `+ - *` whose types the tiles'
    /// proof can follow.
    tiles: bool,
    /// `plan_facts.cannotFail`: no flat row value can raise an evaluation error at this node or below it.
    cannot_fail: bool,
    range: ?Range,
    /// The first column leaf in left-to-right order of an arithmetic tree, or `none`.
    first_col: u32,
    /// The columns the node reads: an id into `Program.col_sets`. A set is interned, so the many nodes of a chain that
    /// read the same columns hold one, and its size is its columns', not the schema's.
    cols: u32,
};

pub const RootKind = enum { select, agg_arg, agg_arg2, agg_where, key, filter, row_key, residual };

/// What the query asks for: the node, and what asks for it.
pub const Root = struct { node: u32, kind: RootKind, index: u32 };

/// The program of one query bound against one input schema. Immutable once built, so any number of workers read it.
pub const Program = struct {
    nodes: []const Node,
    args: []const u32,
    attrs: []const Attr,
    roots: []const Root,
    props: std.MultiArrayList(Props).Slice,
    /// The interned column sets: set `i` is `col_pool[col_sets[i]..]` up to the next set's start, ascending, with no
    /// repeats.
    col_pool: []const u32,
    col_sets: []const u32,
    /// One `ast.Ref` per node, which the bound tree nodes point at.
    refs: []const ast.Ref,
    /// The bytes this program drew from the query's budget when it was made, held while the query is.
    charged: usize = 0,
    /// The reference: `FloatPlan`, `ExactPlan` and the exact tiles flatten the bound tree, as a tree with no program
    /// does, instead of planning from this program (`ZPQ_EXPR_PROGRAM_PLANS=0`, read once per query into `Context.tuning`).
    tree_plans: bool = false,

    pub fn operands(self: *const Program, node: u32) []const u32 {
        const n = self.nodes[node];
        return switch (n.tag) {
            .call, .case, .pred_and, .pred_or => self.args[n.a..][0..n.b],
            else => &.{},
        };
    }

    /// The columns the node reads, ascending and without repeats.
    pub fn columns(self: *const Program, node: u32) []const u32 {
        const set = self.props.items(.cols)[node];
        const start = self.col_sets[set];
        const end = if (set + 1 < self.col_sets.len) self.col_sets[set + 1] else self.col_pool.len;
        return self.col_pool[start..end];
    }

    /// Whether the node reads column `ci`.
    pub fn mentions(self: *const Program, node: u32, ci: usize) bool {
        const c = std.math.cast(u32, ci) orelse return false;
        return std.sort.binarySearch(u32, self.columns(node), c, orderU32) != null;
    }

    fn orderU32(key: u32, item: u32) std.math.Order {
        return std.math.order(key, item);
    }

    /// Set `set[c]` to `v` for every column `c` the node reads that `set` holds.
    pub fn markColumns(self: *const Program, node: u32, set: []bool, v: bool) void {
        for (self.columns(node)) |ci| {
            if (ci >= set.len) return;
            set[ci] = v;
        }
    }

    /// Append the columns the node reads, in the order and with the repeats a left-to-right walk of the tree it stands
    /// for gives (`Filter.collectColumns`): a shared node is read once per use. The walk is a loop over an explicit
    /// stack, so it has no depth.
    pub fn appendColumns(
        self: *const Program,
        gpa: std.mem.Allocator,
        node: u32,
        list: *std.ArrayList(usize),
    ) std.mem.Allocator.Error!void {
        var stack: std.ArrayList(u32) = .empty;
        defer stack.deinit(gpa);
        try stack.append(gpa, node);
        while (stack.pop()) |at| {
            const n = self.nodes[at];
            switch (n.tag) {
                .lit => {},
                .col => try list.append(gpa, self.attrs[n.aux].col.col_idx),
                .binop, .pred_expr => {
                    try stack.append(gpa, n.b);
                    try stack.append(gpa, n.a);
                },
                .pred_expr_like, .pred_expr_in, .pred_expr_null => try stack.append(gpa, n.a),
                .call, .case, .pred_and, .pred_or => {
                    var i = n.b;
                    while (i > 0) {
                        i -= 1;
                        const child = self.args[n.a + i];
                        if (child != none) try stack.append(gpa, child);
                    }
                },
                .pred_leaf => {
                    const Out = struct {
                        list: *std.ArrayList(usize),
                        gpa: std.mem.Allocator,
                        fn add(o: @This(), ci: usize) std.mem.Allocator.Error!void {
                            try o.list.append(o.gpa, ci);
                        }
                    };
                    try forEachLeafColumn(self.attrs[n.aux].leaf, Out{ .list = list, .gpa = gpa }, Out.add);
                },
            }
        }
    }

    pub fn prop(
        self: *const Program,
        comptime field: std.MultiArrayList(Props).Field,
        node: u32,
    ) @FieldType(Props, @tagName(field)) {
        return self.props.items(field)[node];
    }
};

/// A node on a walk's stack, and how many of its operands have been visited.
const WalkFrame = struct { node: u32, step: u8 };

/// The nodes under a root in the order the tree they stand for evaluates them: first visit, a node after its operands,
/// the left operand before the right, each node once. Only a binary node has operands to follow; a call, a CASE or a
/// predicate is reached as a leaf, for the caller to take or decline. The array's own order is only a topological one:
/// a node another root registered first sits below nodes this root evaluates before it, and which of two failing
/// nodes is reported follows the order they run in. An explicit stack walks it, so the depth of an expression costs a
/// frame and no call.
///
/// The caller owns what is done: `next` asks `done` before it steps onto a node and skips one that is, and the caller
/// records each node `next` returns before it asks for another. The stack holds the path from the root to the node
/// being visited, which is at most the root's height.
pub const Walk = struct {
    prog: *const Program,
    stack: []WalkFrame,
    top: usize,

    pub const Frame = WalkFrame;

    /// Frames a walk from `root` needs.
    pub fn frames(prog: *const Program, root: u32) usize {
        return prog.prop(.height, root);
    }

    pub fn init(prog: *const Program, stack: []Frame, root: u32) Walk {
        std.debug.assert(root < prog.nodes.len and stack.len >= frames(prog, root));
        stack[0] = .{ .node = root, .step = 0 };
        return .{ .prog = prog, .stack = stack, .top = 1 };
    }

    pub fn next(self: *Walk, ctx: anytype, comptime done: anytype) ?u32 {
        while (self.top > 0) {
            const f = &self.stack[self.top - 1];
            if (done(ctx, f.node)) {
                self.top -= 1;
                continue;
            }
            const n = self.prog.nodes[f.node];
            if (n.tag == .binop and f.step < 2) {
                const child = if (f.step == 0) n.a else n.b;
                f.step += 1;
                if (!done(ctx, child)) {
                    self.stack[self.top] = .{ .node = child, .step = 0 };
                    self.top += 1;
                }
                continue;
            }
            if (n.tag == .call and f.step < n.b) {
                const child = self.prog.args[n.a + f.step];
                f.step += 1;
                if (!done(ctx, child)) {
                    self.stack[self.top] = .{ .node = child, .step = 0 };
                    self.top += 1;
                }
                continue;
            }
            self.top -= 1;
            return f.node;
        }
        return null;
    }
};

/// Call `cb` with each column a predicate leaf reads, in the order `Filter.collectColumns` appends them.
pub fn forEachLeafColumn(
    leaf: filter_ast.Filter,
    ctx: anytype,
    comptime cb: anytype,
) @typeInfo(@TypeOf(cb)).@"fn".return_type.? {
    const R = @typeInfo(@TypeOf(cb)).@"fn".return_type.?;
    const failable = @typeInfo(R) == .error_union;
    switch (leaf) {
        .and_filter, .or_filter, .expr, .expr_like, .expr_in, .expr_null_check => unreachable,
        .lookup => |l| {
            if (failable) try cb(ctx, l.col_idx) else cb(ctx, l.col_idx);
            for (l.more) |ci| if (failable) try cb(ctx, ci) else cb(ctx, ci);
            if (l.residual) |r| for (r.reads) |ci| if (failable) try cb(ctx, ci) else cb(ctx, ci);
        },
        inline else => |l| if (failable) try cb(ctx, l.col_idx) else cb(ctx, l.col_idx),
    }
}

/// Whether `T` is, or holds as an optional, an array, a pointer or a slice, a pointer to `U`.
fn reaches(comptime T: type, comptime U: type) bool {
    return switch (@typeInfo(T)) {
        .pointer => |p| p.child == U or reaches(p.child, U),
        .optional => |o| reaches(o.child, U),
        .array => |arr| reaches(arr.child, U),
        else => false,
    };
}

/// The tripwire of §7: no IR type holds a pointer or slice of an IR type, directly or inside an optional or an array,
/// so a tree walk has nothing to follow. The attribute types may name a tree-side object (a column's `Fetch`), never an
/// IR one; the union `Attr` is held to the same rule through its payloads, which are all in the list.
fn irHoldsNoPointers() void {
    const ir = [_]type{ Node, CallAttr, CaseAttr, BinAttr, SetAttr, ExprLikeAttr, ExprInAttr, Range, Props, Root, Visit, FilterVisit, RootTree };
    inline for (ir) |T| {
        inline for (@typeInfo(T).@"struct".field_names, @typeInfo(T).@"struct".field_types) |name, FieldType| {
            inline for (.{ Node, Props, Root, Program }) |U| {
                if (reaches(FieldType, U)) @compileError(@typeName(T) ++ "." ++ name ++ " points at an IR type");
            }
        }
    }
}

comptime {
    irHoldsNoPointers();
}

// ---------------------------------------------------------------------------------------------------------------------
// Attribute equality and hashing

fn litEql(a: ast.Literal, b: ast.Literal) bool {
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

/// Whether a leaf's literal is exactly a value its column stores (`Leaf.stored`): what a Bloom filter or a dictionary
/// may be asked, so two leaves that differ only in it are not one predicate (`filter_ast.eql` leaves it out).
fn leafStored(f: filter_ast.Filter) bool {
    return switch (f) {
        inline .int32, .int64, .uint64, .float, .double, .decimal, .string, .boolean => |l| l.stored,
        else => false,
    };
}

/// Whether two leaves are one predicate: as `filter_ast.eql` has it, and the same stored form.
pub fn leafSame(a: filter_ast.Filter, b: filter_ast.Filter) bool {
    return filter_ast.eql(a, b) and leafStored(a) == leafStored(b);
}

fn attrEql(a: Attr, b: Attr) bool {
    if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
    return switch (a) {
        .lit => |l| litEql(l, b.lit),
        .col => |c| std.meta.eql(c, b.col),
        .bin => |x| std.meta.eql(x, b.bin),
        .call => |x| std.meta.eql(x, b.call),
        .case => |x| std.meta.eql(x, b.case),
        .set => |x| std.meta.eql(x, b.set),
        .leaf => |l| leafSame(l, b.leaf),
        .cmp => |o| o == b.cmp,
        .expr_like => |m| m.kind == b.expr_like.kind and m.negate == b.expr_like.negate and
            m.fold == b.expr_like.fold and std.mem.eql(u8, m.operand, b.expr_like.operand),
        .expr_in => |e| e.ptr == b.expr_in.ptr,
        .expr_null => |is_not| is_not == b.expr_null,
    };
}

fn hashLeaf(h: *std.hash.Wyhash, f: filter_ast.Filter) void {
    h.update(std.mem.asBytes(&@as(u8, @backingInt(std.meta.activeTag(f)))));
    switch (f) {
        .and_filter, .or_filter, .expr, .expr_like, .expr_in, .expr_null_check => unreachable,
        .lookup => |l| h.update(std.mem.asBytes(&l.col_idx)),
        .string => |l| {
            h.update(std.mem.asBytes(&l.col_idx));
            h.update(l.value);
        },
        .like => |l| {
            h.update(std.mem.asBytes(&l.col_idx));
            h.update(l.operand);
        },
        .float => |l| {
            h.update(std.mem.asBytes(&l.col_idx));
            h.update(std.mem.asBytes(&@as(u32, @bitCast(l.value))));
        },
        .double => |l| {
            h.update(std.mem.asBytes(&l.col_idx));
            h.update(std.mem.asBytes(&@as(u64, @bitCast(l.value))));
        },
        .null_check => |l| h.update(std.mem.asBytes(&l.col_idx)),
        .boolean => |l| {
            h.update(std.mem.asBytes(&l.col_idx));
            h.update(std.mem.asBytes(&@as(u8, @intFromBool(l.value))));
        },
        inline .int32, .int64, .uint64, .decimal => |l| {
            h.update(std.mem.asBytes(&l.col_idx));
            const v = l.value;
            h.update(std.mem.asBytes(&v));
        },
    }
}

/// A cheap hash that agrees on equal attributes: it hashes what tells attributes apart in practice, and `attrEql`
/// settles the rest.
fn hashAttr(h: *std.hash.Wyhash, a: Attr) void {
    h.update(std.mem.asBytes(&@as(u8, @backingInt(std.meta.activeTag(a)))));
    switch (a) {
        .lit => |l| switch (l) {
            .i64 => |v| h.update(std.mem.asBytes(&v)),
            .i128 => |v| h.update(std.mem.asBytes(&v)),
            .f64 => |v| h.update(std.mem.asBytes(&@as(u64, @bitCast(v)))),
            .str => |v| h.update(v),
            .dec => |v| h.update(std.mem.asBytes(&v.unscaled)),
            .bool_ => |v| h.update(std.mem.asBytes(&v)),
            .null_ => {},
        },
        .col => |c| {
            h.update(std.mem.asBytes(&c.col_idx));
            h.update(std.mem.asBytes(&@intFromPtr(c.fetch)));
        },
        .bin => |x| h.update(std.mem.asBytes(&@as(u8, @backingInt(x.op)))),
        .call => |x| {
            h.update(std.mem.asBytes(&@as(u16, @backingInt(x.func))));
            h.update(std.mem.asBytes(&@as(u8, @backingInt(x.result_type))));
        },
        .case => |x| h.update(std.mem.asBytes(&@as(u8, @backingInt(x.result_type)))),
        .set => |x| h.update(std.mem.asBytes(&x.in_set)),
        .leaf => |l| hashLeaf(h, l),
        .cmp => |o| h.update(std.mem.asBytes(&@as(u8, @backingInt(o)))),
        .expr_like => |m| {
            h.update(std.mem.asBytes(&@as(u8, @backingInt(m.kind))));
            h.update(m.operand);
        },
        .expr_in => |e| h.update(std.mem.asBytes(&e.ptr)),
        .expr_null => |is_not| h.update(std.mem.asBytes(&@as(u8, @intFromBool(is_not)))),
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// The builder

/// What the builder is asked to add.
const Cand = struct {
    tag: Tag,
    kind: Kind,
    ctx: u32,
    a: u32 = 0,
    b: u32 = 0,
    attr: Attr,
    /// The operand list of an n-ary node.
    args: []const u32 = &.{},
};

fn hasList(tag: Tag) bool {
    return switch (tag) {
        .call, .case, .pred_and, .pred_or => true,
        else => false,
    };
}

fn hashCand(c: *const Cand) u64 {
    var h = std.hash.Wyhash.init(0x5a5a);
    h.update(std.mem.asBytes(&c.ctx));
    h.update(std.mem.asBytes(&@as(u8, @backingInt(c.tag))));
    if (hasList(c.tag)) h.update(std.mem.sliceAsBytes(c.args)) else {
        h.update(std.mem.asBytes(&c.a));
        h.update(std.mem.asBytes(&c.b));
    }
    hashAttr(&h, c.attr);
    return h.final();
}

/// A tree node and the program node it was interned into, for the check that holds the two to each other.
pub const Visit = struct { expr: *const ast.Expr, node: u32 };
pub const FilterVisit = struct { filter: *const filter_ast.Filter, node: u32 };
/// The tree a root was built from: exactly one is set.
pub const RootTree = struct { expr: ?*const ast.Expr = null, filter: ?*const filter_ast.Filter = null };

/// What narrows the rows a context stands for, or where they start. The roots are the rows each clause is evaluated
/// over; the rest are the ways the evaluators narrow them: an AND's conjunct runs over the rows the ones before it
/// kept, a COALESCE argument over the rows every earlier one left NULL, a CASE condition over the rows no earlier arm
/// took, an arm's value over the rows its condition took, and an aggregate's argument over the rows its FILTER kept.
/// Those are the only places the evaluators restrict the rows of an operand, so a use under one is never one node with
/// a use outside it: its faults (`100 // b` where `b` is 0) count only on the rows it is evaluated over.
const CtxTag = enum(u32) {
    root_select = 1,
    root_key,
    root_arg,
    root_where,
    root_sort,
    root_residual,
    and_after,
    coalesce_after,
    case_after,
    case_taken,
    filtered,
};

/// A reference slot of a tree node, set once the program is final.
const Slot = struct { slot: *?*const ast.Ref, node: u32 };

pub const Stats = struct {
    /// Tree nodes visited (expressions and predicates), and how many found their node already there.
    visited: u64 = 0,
    shared: u64 = 0,
};

pub const Builder = struct {
    /// Owns the program `finish` makes, which lives as long as the query's bind arena does.
    gpa: std.mem.Allocator,
    /// Owns everything else: the arrays as they grow, the intern map, the frames, the check's visit lists. The caller
    /// frees it when the program is made, and a budget that charges it (`program_check.attach`) gets it back then.
    tmp: std.mem.Allocator,
    file: ?*const schema.FileMetaData,
    /// The query's ledger, which `finish` draws the live program from before it allocates one byte of it.
    budget: ?*memory.SharedBudget = null,
    nodes: std.ArrayList(Node) = .empty,
    attrs: std.ArrayList(Attr) = .empty,
    args: std.ArrayList(u32) = .empty,
    props: std.MultiArrayList(Props) = .empty,
    /// The interned column sets: `col_starts[i]` into `col_pool`, each ascending, with the hash `col_map` finds it by.
    col_pool: std.ArrayList(u32) = .empty,
    col_starts: std.ArrayList(u32) = .empty,
    col_hashes: std.ArrayList(u64) = .empty,
    col_map: std.HashMapUnmanaged(u32, void, SetContext, 80) = .empty,
    /// Columns being gathered into a set.
    merge: std.ArrayList(u32) = .empty,
    hashes: std.ArrayList(u64) = .empty,
    map: std.HashMapUnmanaged(u32, void, NodeContext, 80) = .empty,
    contexts: std.StringHashMapUnmanaged(u32) = .empty,
    roots: std.ArrayList(Root) = .empty,
    root_trees: std.ArrayList(RootTree) = .empty,
    slots: std.ArrayList(Slot) = .empty,
    /// Filters a join lookup carries (`Residual.filter`), built after the filter holding the lookup, in order.
    pending: std.ArrayList(*const filter_ast.Filter) = .empty,
    pending_next: usize = 0,
    /// Filled when the caller wants to check the program against the tree (`program_check.zig`).
    visits: ?std.ArrayList(Visit) = null,
    filter_visits: ?std.ArrayList(FilterVisit) = null,
    /// Where the visit lists grow: the check's own memory, apart from the scratch a query's budget pays for, so a
    /// checked build draws what an unchecked one does. Null: the builder's scratch.
    check_tmp: ?std.mem.Allocator = null,
    stats: Stats = .{},
    /// Set when the build stopped at a tree another program already owns.
    tied: bool = false,
    /// What the program made records as `Program.tree_plans`.
    tree_plans: bool = false,
    // Scratch of one lowering: the frames, and the node indices of finished operands.
    frames: std.ArrayList(Frame) = .empty,
    results: std.ArrayList(u32) = .empty,
    scratch: std.ArrayList(u32) = .empty,

    const NodeContext = struct {
        b: *const Builder,
        pub fn hash(self: NodeContext, k: u32) u64 {
            return self.b.hashes.items[k];
        }
        pub fn eql(_: NodeContext, a: u32, b: u32) bool {
            return a == b;
        }
    };

    const Adapter = struct {
        b: *const Builder,
        c: *const Cand,
        h: u64,
        pub fn hash(self: Adapter, _: void) u64 {
            return self.h;
        }
        pub fn eql(self: Adapter, _: void, existing: u32) bool {
            return self.b.matches(existing, self.c);
        }
    };

    const SetContext = struct {
        b: *const Builder,
        pub fn hash(self: SetContext, k: u32) u64 {
            return self.b.col_hashes.items[k];
        }
        pub fn eql(_: SetContext, a: u32, b: u32) bool {
            return a == b;
        }
    };

    const SetAdapter = struct {
        b: *const Builder,
        items: []const u32,
        h: u64,
        pub fn hash(self: SetAdapter, _: void) u64 {
            return self.h;
        }
        pub fn eql(self: SetAdapter, _: void, existing: u32) bool {
            return std.mem.eql(u32, self.b.setItems(existing), self.items);
        }
    };

    const Item = union(enum) { expr: *const ast.Expr, filter: *const filter_ast.Filter };
    /// `ctx` is the context the frame's node is evaluated in; `run` is the context its next operand is, which an AND
    /// and a CASE narrow as their operands finish. `in_case` holds under a CASE.
    const Frame = struct { item: Item, ctx: u32, run: u32, step: u32, in_case: bool };

    pub fn init(
        gpa: std.mem.Allocator,
        tmp: std.mem.Allocator,
        file: ?*const schema.FileMetaData,
        check: bool,
    ) Builder {
        return .{
            .gpa = gpa,
            .tmp = tmp,
            .file = file,
            .visits = if (check) .empty else null,
            .filter_visits = if (check) .empty else null,
        };
    }

    fn matches(self: *const Builder, idx: u32, c: *const Cand) bool {
        const n = self.nodes.items[idx];
        if (n.tag != c.tag or n.ctx != c.ctx) return false;
        if (hasList(c.tag)) {
            if (!std.mem.eql(u32, self.args.items[n.a..][0..n.b], c.args)) return false;
        } else if (n.a != c.a or n.b != c.b) return false;
        return attrEql(self.attrs.items[n.aux], c.attr);
    }

    /// The context a use runs in, given the context it narrows and what narrows it (`CtxTag`, with the nodes it narrows
    /// by). Equal definitions give one context, so two identical uses share; contexts are numbered from 1.
    fn contextOf(self: *Builder, parent: u32, tag: CtxTag, ids: []const u32) Error!u32 {
        const next = std.math.cast(u32, self.contexts.count() + 1) orelse return error.ProgramUnsupported;
        const key = try self.tmp.alloc(u32, 2 + ids.len);
        key[0] = parent;
        key[1] = @backingInt(tag);
        @memcpy(key[2..], ids);
        const gop = try self.contexts.getOrPut(self.tmp, std.mem.sliceAsBytes(key));
        if (!gop.found_existing) gop.value_ptr.* = next;
        return gop.value_ptr.*;
    }

    /// The rows a root's clause is evaluated over, as the evaluators have them.
    fn rootCtx(self: *Builder, kind: RootKind) Error!u32 {
        const tag: CtxTag = switch (kind) {
            .select => .root_select,
            .key => .root_key,
            .agg_arg, .agg_arg2, .agg_where => .root_arg,
            .filter => .root_where,
            .row_key => .root_sort,
            .residual => .root_residual,
        };
        return self.contextOf(0, tag, &.{});
    }

    fn setItems(self: *const Builder, id: u32) []const u32 {
        const start = self.col_starts.items[id];
        const end = if (id + 1 < self.col_starts.items.len) self.col_starts.items[id + 1] else self.col_pool.items.len;
        return self.col_pool.items[start..end];
    }

    /// The set holding exactly `items` (ascending, no repeats): the existing one, or a new one. Failure leaves the
    /// sets as they were.
    fn internSet(self: *Builder, items: []const u32) Error!u32 {
        var hasher = std.hash.Wyhash.init(0x5e75);
        hasher.update(std.mem.sliceAsBytes(items));
        const h = hasher.final();
        const adapter: SetAdapter = .{ .b = self, .items = items, .h = h };
        if (self.col_map.getKeyAdapted({}, adapter)) |id| return id;
        const id = std.math.cast(u32, self.col_starts.items.len) orelse return error.ProgramUnsupported;
        const start = std.math.cast(u32, self.col_pool.items.len) orelse return error.ProgramUnsupported;
        const count = std.math.cast(u32, items.len) orelse return error.ProgramUnsupported;
        _ = std.math.add(u32, start, count) catch return error.ProgramUnsupported;
        const ctx: SetContext = .{ .b = self };
        try self.col_pool.ensureUnusedCapacity(self.tmp, items.len);
        try self.col_starts.ensureUnusedCapacity(self.tmp, 1);
        try self.col_hashes.ensureUnusedCapacity(self.tmp, 1);
        try self.col_map.ensureUnusedCapacityContext(self.tmp, 1, ctx);
        self.col_pool.appendSliceAssumeCapacity(items);
        self.col_starts.appendAssumeCapacity(start);
        self.col_hashes.appendAssumeCapacity(h);
        self.col_map.putAssumeCapacityNoClobberContext(id, {}, ctx);
        return id;
    }

    /// The set of what `merge` holds: sorted, repeats dropped.
    fn mergedSet(self: *Builder) Error!u32 {
        const items = self.merge.items;
        std.mem.sort(u32, items, {}, std.sort.asc(u32));
        var n: usize = 0;
        for (items) |x| {
            if (n == 0 or items[n - 1] != x) {
                items[n] = x;
                n += 1;
            }
        }
        return self.internSet(items[0..n]);
    }

    /// The columns of the nodes `operands` read together. A node over operands that read the same columns reads those:
    /// the set is shared, not copied, however long the chain.
    fn unionOf(self: *Builder, operands: []const u32) Error!u32 {
        var only: ?u32 = null;
        var mixed = false;
        for (operands) |o| {
            if (o == none) continue;
            const set = self.P(o).cols;
            if (only) |x| {
                if (x != set) mixed = true;
            } else only = set;
        }
        const first = only orelse return self.internSet(&.{});
        if (!mixed) return first;
        self.merge.clearRetainingCapacity();
        for (operands) |o| {
            if (o == none) continue;
            try self.merge.appendSlice(self.tmp, self.setItems(self.P(o).cols));
        }
        return self.mergedSet();
    }

    /// Add the node `c` stands for, or find it. All that can fail happens before the first array changes, so a refused
    /// or failed build leaves nothing half made.
    fn intern(self: *Builder, c: Cand) Error!u32 {
        const h = hashCand(&c);
        const adapter: Adapter = .{ .b = self, .c = &c, .h = h };
        if (self.map.getKeyAdapted({}, adapter)) |existing| {
            self.stats.shared += 1;
            return existing;
        }
        const idx: u32 = std.math.cast(u32, self.nodes.items.len) orelse return error.ProgramUnsupported;
        if (idx == none) return error.ProgramUnsupported;
        var node: Node = .{ .tag = c.tag, .kind = c.kind, .ctx = c.ctx, .a = c.a, .b = c.b, .aux = idx };
        if (hasList(c.tag)) {
            node.a = std.math.cast(u32, self.args.items.len) orelse return error.ProgramUnsupported;
            node.b = std.math.cast(u32, c.args.len) orelse return error.ProgramUnsupported;
            _ = std.math.add(u32, node.a, node.b) catch return error.ProgramUnsupported;
        }
        const p = try self.derive(node, c);
        const ctx: NodeContext = .{ .b = self };
        try self.nodes.ensureUnusedCapacity(self.tmp, 1);
        try self.attrs.ensureUnusedCapacity(self.tmp, 1);
        try self.hashes.ensureUnusedCapacity(self.tmp, 1);
        try self.props.ensureUnusedCapacity(self.tmp, 1);
        try self.map.ensureUnusedCapacityContext(self.tmp, 1, ctx);
        if (hasList(c.tag)) try self.args.ensureUnusedCapacity(self.tmp, c.args.len);
        if (hasList(c.tag)) self.args.appendSliceAssumeCapacity(c.args);
        self.attrs.appendAssumeCapacity(c.attr);
        self.nodes.appendAssumeCapacity(node);
        self.hashes.appendAssumeCapacity(h);
        self.props.appendAssumeCapacity(p);
        self.map.putAssumeCapacityNoClobberContext(idx, {}, ctx);
        return idx;
    }

    // -----------------------------------------------------------------------------------------------------------------
    // The property pass: a node's entry from its operands' entries

    fn P(self: *const Builder, i: u32) Props {
        return self.props.get(i);
    }

    fn astType(k: Kind) ?ast.Type {
        return switch (k) {
            .i64 => .i64,
            .f64 => .f64,
            .str => .str,
            .dec => .dec,
            .pred => null,
        };
    }

    fn kindOf(t: ast.Type) Kind {
        return switch (t) {
            .i64 => .i64,
            .f64 => .f64,
            .str => .str,
            .dec => .dec,
        };
    }

    /// `ast.Expr.decSpec` of a node whose lane is `kind`: DECIMAL as its own, an integer widened, else null.
    fn widenedDec(kind: Kind, own: ?ast.Dec, narrow: ast.Dec) ?ast.Dec {
        return switch (kind) {
            .dec => own,
            .i64 => narrow,
            else => null,
        };
    }

    fn litI64(self: *const Builder, i: u32) ?i64 {
        if (self.nodes.items[i].tag != .lit) return null;
        const l = self.attrs.items[self.nodes.items[i].aux].lit;
        return if (l == .i64) l.i64 else null;
    }

    /// The integer type two operands' values meet in (`parser.arithInt`).
    fn arithInt(self: *const Builder, l: u32, r: u32) ?ast.IntType {
        const lp = self.P(l);
        const rp = self.P(r);
        if (lp.temporal == .date and rp.temporal == .date) return .i64;
        const lit_l = self.litI64(l);
        const lit_r = self.litI64(r);
        if (lit_l == null or lit_r == null) {
            if (lit_r) |v| {
                const t = lp.int orelse return null;
                return if (t.holds(v)) t else ast.IntType.combine(t, ast.IntType.ofValue(v));
            }
            if (lit_l) |v| {
                const t = rp.int orelse return null;
                return if (t.holds(v)) t else ast.IntType.combine(ast.IntType.ofValue(v), t);
            }
        }
        return ast.IntType.combine(lp.int orelse return null, rp.int orelse return null);
    }

    fn commonInt(a: ?ast.IntType, b: ?ast.IntType) ?ast.IntType {
        const x = a orelse return null;
        const y = b orelse return null;
        if (x == y) return x;
        const signed = @backingInt(ast.IntType.i128);
        if (@backingInt(x) > signed or @backingInt(y) > signed) return null;
        return if (@backingInt(x) > @backingInt(y)) x else y;
    }

    /// The integer type of the values one result draws from several nodes (`parser.IntBranches`).
    fn branchInt(self: *const Builder, items: []const u32) ?ast.IntType {
        var ty: ?ast.IntType = null;
        var typed = false;
        var failed = false;
        var lit_min: i128 = std.math.maxInt(i128);
        var lit_max: i128 = std.math.minInt(i128);
        for (items) |i| {
            if (i == none) continue;
            if (self.nodes.items[i].tag == .lit) {
                const l = self.attrs.items[self.nodes.items[i].aux].lit;
                if (l == .i64) {
                    lit_min = @min(lit_min, l.i64);
                    lit_max = @max(lit_max, l.i64);
                } else if (l != .null_) failed = true; // a NULL branch has no type of its own
            } else {
                const t = self.P(i).int;
                ty = if (typed) commonInt(ty, t) else t;
                typed = true;
                if (ty == null) failed = true;
            }
        }
        if (failed) return null;
        if (lit_min > lit_max) return ty;
        if (!typed) return commonInt(ast.IntType.ofValue(lit_min), ast.IntType.ofValue(lit_max));
        var t = ty.?;
        if (!t.holds(lit_min)) t = commonInt(t, ast.IntType.ofValue(lit_min)) orelse return null;
        if (!t.holds(lit_max)) t = commonInt(t, ast.IntType.ofValue(lit_max)) orelse return null;
        return t;
    }

    const Mix = struct {
        computed: bool = false,
        exact: bool = false,
        other: bool = false,
        double: bool = false,

        fn add(m: *Mix, p: Props) void {
            switch (p.float32) {
                .computed => m.computed = true,
                .exact => m.exact = true,
                .none => if (p.kind == .f64) {
                    m.double = true;
                } else {
                    m.other = true;
                },
            }
        }

        fn result(m: Mix) ast.Expr.Float32 {
            if (m.computed) return .computed;
            if (!m.exact or m.double) return .none;
            return if (m.other) .computed else .exact;
        }
    };

    fn picked(self: *const Builder, items: []const u32) ast.Expr.Float32 {
        var mix: Mix = .{};
        for (items) |i| mix.add(self.P(i));
        return mix.result();
    }

    fn derive(self: *Builder, node: Node, c: Cand) Error!Props {
        var p: Props = .{
            .kind = node.kind,
            .dec = null,
            .int = null,
            .temporal = null,
            .utc = false,
            .bytes = .text,
            .fixed_len = null,
            .nullable = false,
            .boolean = false,
            .float32 = .none,
            .involves_float = false,
            .height = 1,
            .exact = false,
            .float_safe = false,
            .tiles = false,
            .cannot_fail = false,
            .range = null,
            .first_col = none,
            .cols = 0,
        };
        switch (c.attr) {
            .lit => |l| {
                p.dec = switch (l) {
                    .dec => |d| d.spec,
                    .i128 => ast.Dec.ofInt(38),
                    .i64 => |v| ast.Dec.ofInt(if (std.math.cast(i32, v) != null) 10 else 19),
                    .bool_ => ast.Dec.ofInt(1),
                    .null_ => ast.Dec.ofInt(10),
                    else => null,
                };
                p.nullable = l == .null_;
                p.boolean = l == .bool_;
                if (l == .i64) {
                    p.int = ast.IntType.ofValue(l.i64);
                    p.range = .{ .lo = l.i64, .hi = l.i64 };
                } else if (l == .i128) {
                    p.int = .i128;
                }
                p.exact = l == .dec or l == .i64 or l == .i128;
                p.float_safe = l != .str;
                p.tiles = switch (l) {
                    .i64 => true,
                    .dec => |d| std.math.cast(i64, d.unscaled) != null,
                    else => false,
                };
                p.cannot_fail = true;
                p.cols = try self.internSet(&.{});
            },
            .col => |col| {
                p.dec = widenedDec(node.kind, col.dec, switch (col.physical_type) {
                    .INT32 => ast.Dec.ofInt(10),
                    .BOOLEAN => ast.Dec.ofInt(1),
                    else => ast.Dec.ofInt(if (col.unsigned_64) 20 else 19),
                });
                if (self.file) |f| if (metadata.leafSchemaElement(f, col.col_idx)) |elem| {
                    p.int = ast.IntType.ofElement(elem);
                };
                p.temporal = col.temporal;
                p.utc = col.utc;
                p.bytes = col.bytes;
                p.fixed_len = col.fixed_len;
                p.nullable = col.nullable;
                p.boolean = col.physical_type == .BOOLEAN;
                p.float32 = if (col.expr_type == .f64 and col.physical_type == .FLOAT) .exact else .none;
                p.involves_float = col.physical_type == .FLOAT;
                p.exact = col.expr_type == .dec or col.expr_type == .i64;
                p.float_safe = col.expr_type == .f64 and (col.physical_type == .FLOAT or col.physical_type == .DOUBLE);
                p.tiles = col.expr_type == .dec and (col.physical_type == .INT32 or col.physical_type == .INT64) and
                    !col.unsigned_32 and !col.unsigned_64;
                p.cannot_fail = col.physical_type != .INT96 and !col.unsigned_64;
                p.first_col = std.math.cast(u32, col.col_idx) orelse none;
                if (col.expr_type == .i64 and !col.unsigned_64) p.range = switch (col.physical_type) {
                    .BOOLEAN => .{ .lo = 0, .hi = 1, .column = true },
                    .INT32 => if (col.unsigned_32)
                        .{ .lo = 0, .hi = std.math.maxInt(u32), .column = true }
                    else
                        .{ .lo = std.math.minInt(i32), .hi = std.math.maxInt(i32), .column = true },
                    .INT64 => .{ .lo = std.math.minInt(i64), .hi = std.math.maxInt(i64), .column = true },
                    else => null,
                };
                self.merge.clearRetainingCapacity();
                try self.merge.append(self.tmp, std.math.cast(u32, col.col_idx) orelse return error.ProgramUnsupported);
                p.cols = try self.mergedSet();
            },
            .bin => |b| {
                const l = self.P(c.a);
                const r = self.P(c.b);
                p.dec = widenedDec(node.kind, b.dec, ast.Dec.ofInt(19));
                // A DATE or TIMESTAMP loses its unit under arithmetic, so `temporal` and `utc` stay empty.
                p.bytes = b.bytes;
                p.height = 1 + @max(l.height, r.height);
                p.nullable = l.nullable or r.nullable;
                p.involves_float = l.involves_float or r.involves_float;
                p.float32 = switch (self.picked(&.{ c.a, c.b })) {
                    .computed, .exact => .computed,
                    .none => .none,
                };
                p.exact = node.kind == .dec and l.exact and r.exact;
                p.float_safe = node.kind == .f64 and b.op != .concat and l.float_safe and r.float_safe;
                p.tiles = node.kind == .dec and l.tiles and r.tiles and tilesBin(b, l.dec, r.dec);
                p.int = if (b.op == .div or b.op == .concat) null else self.arithInt(c.a, c.b);
                p.first_col = if (l.first_col != none) l.first_col else r.first_col;
                p.range = binRange(b.op, node.kind, l.range, r.range);
                p.cannot_fail = l.cannot_fail and r.cannot_fail and switch (node.kind) {
                    .f64 => b.op != .intdiv and b.op != .concat,
                    .str => b.op == .concat,
                    .i64 => if (p.range) |rg| intRangeFits(b.int, rg) else false,
                    .dec => decBinSafe(b.op, b.dec, l.dec, r.dec),
                    .pred => false,
                };
                p.cols = try self.unionOf(&.{ c.a, c.b });
            },
            .call => |call| {
                p.dec = widenedDec(node.kind, call.dec, ast.Dec.ofInt(19));
                p.temporal = call.temporal;
                p.utc = call.utc;
                p.bytes = call.bytes;
                p.fixed_len = call.fixed_len;
                var deepest: u32 = 0;
                for (c.args) |a| deepest = @max(deepest, self.P(a).height);
                p.height = 1 + deepest;
                p.nullable = self.callNullable(call, c.args);
                p.boolean = switch (call.func) {
                    .str_test, .regexp_matches, .cast_bool => true,
                    .coalesce => for (c.args) |a| {
                        if (!self.P(a).boolean) break false;
                    } else true,
                    else => false,
                };
                p.float32 = switch (call.func) {
                    .abs, .coalesce, .least, .greatest, .floor, .ceil => self.picked(c.args),
                    .round => switch (self.picked(c.args)) {
                        .exact, .computed => .computed,
                        .none => .none,
                    },
                    else => for (c.args) |a| {
                        if (self.P(a).float32 == .computed) break .computed;
                    } else .none,
                };
                p.involves_float = switch (call.func) {
                    .cast_i8,
                    .cast_i16,
                    .cast_i32,
                    .cast_i64,
                    .cast_double,
                    .cast_dec,
                    .cast_text,
                    .cast_date,
                    .cast_timestamp,
                    .cast_bool,
                    => false,
                    else => for (c.args) |a| {
                        if (self.P(a).involves_float) break true;
                    } else false,
                };
                p.int = switch (call.func) {
                    .abs, .cast_i8, .cast_i16, .cast_i32, .cast_i64, .sign, .ascii => call.int,
                    .trunc, .round => self.P(c.args[0]).int,
                    .strlen, .length, .date_part, .date_diff, .to_epoch_ms, .to_epoch_us, .to_epoch_ns, .strpos => .i64,
                    .coalesce, .least, .greatest => self.branchInt(c.args),
                    else => null,
                };
                const a0 = if (c.args.len > 0) self.P(c.args[0]) else null;
                p.cannot_fail = self.allSafe(c.args) and callCannotFail(
                    call.func,
                    call.lenient,
                    node.kind == .dec,
                    if (a0) |x| astType(x.kind) else null,
                    if (a0) |x| x.temporal else null,
                );
                p.cols = try self.unionOf(c.args);
            },
            .case => |k| {
                p.dec = widenedDec(node.kind, k.dec, ast.Dec.ofInt(19));
                p.temporal = k.temporal;
                p.utc = k.utc;
                p.bytes = k.bytes;
                p.fixed_len = k.fixed_len;
                const whens = (c.args.len - 1) / 2;
                var deepest: u32 = 0;
                var mix: Mix = .{};
                var nullable = c.args[2 * whens] == none;
                var any_boolean = false;
                var all_boolean = true;
                var involves = false;
                for (0..whens + 1) |i| {
                    const v = c.args[if (i < whens) 2 * i + 1 else 2 * whens];
                    if (v == none) {
                        if (i < whens) nullable = true;
                        continue;
                    }
                    const vp = self.P(v);
                    deepest = @max(deepest, vp.height);
                    mix.add(vp);
                    nullable = nullable or vp.nullable;
                    if (vp.boolean) any_boolean = true else all_boolean = false;
                    involves = involves or vp.involves_float;
                }
                p.height = 1 + deepest;
                p.nullable = nullable;
                p.boolean = any_boolean and all_boolean;
                p.float32 = mix.result();
                p.involves_float = involves;
                p.int = self.branchInt(try branchItems(c.args, whens, &self.scratch, self.tmp));
                p.cannot_fail = node.kind != .dec and self.allSafe(c.args);
                p.cols = try self.unionOf(c.args);
            },
            .set => {
                p.cannot_fail = self.allSafe(c.args);
                p.cols = try self.unionOf(c.args);
            },
            .leaf => |leaf| {
                const Add = struct {
                    b: *Builder,
                    fn add(g: @This(), ci: usize) Error!void {
                        try g.b.merge.append(g.b.tmp, std.math.cast(u32, ci) orelse return error.ProgramUnsupported);
                    }
                };
                self.merge.clearRetainingCapacity();
                try forEachLeafColumn(leaf, Add{ .b = self }, Add.add);
                p.cannot_fail = leaf != .lookup;
                p.cols = try self.mergedSet();
            },
            .cmp => {
                const lk = self.P(c.a).kind;
                const rk = self.P(c.b).kind;
                p.cannot_fail = self.allSafe(&.{ c.a, c.b }) and
                    (lk == .f64 or rk == .f64 or (lk != .dec and rk != .dec));
                p.cols = try self.unionOf(&.{ c.a, c.b });
            },
            .expr_like, .expr_in, .expr_null => {
                p.cannot_fail = self.P(c.a).cannot_fail;
                p.cols = self.P(c.a).cols;
            },
        }
        return p;
    }

    fn allSafe(self: *const Builder, args: []const u32) bool {
        for (args) |a| if (a != none and !self.P(a).cannot_fail) return false;
        return true;
    }

    /// The branch values of a CASE (`then`s and ELSE), skipping the conditions.
    fn branchItems(
        args: []const u32,
        whens: usize,
        scratch: *std.ArrayList(u32),
        gpa: std.mem.Allocator,
    ) std.mem.Allocator.Error![]const u32 {
        scratch.clearRetainingCapacity();
        for (0..whens) |i| try scratch.append(gpa, args[2 * i + 1]);
        try scratch.append(gpa, args[2 * whens]);
        return scratch.items;
    }

    fn callNullable(self: *const Builder, call: CallAttr, args: []const u32) bool {
        const any = struct {
            fn f(b: *const Builder, xs: []const u32) bool {
                for (xs) |x| if (b.P(x).nullable) return true;
                return false;
            }
        }.f;
        const first = if (args.len > 0) self.P(args[0]).nullable else false;
        const first_int96 = args.len > 0 and self.P(args[0]).temporal == .ts_ns and self.P(args[0]).kind == .dec;
        return switch (call.func) {
            .strlen,
            .decode,
            .epoch_ms,
            .regexp_replace,
            .abs,
            .length,
            .substring,
            .left,
            .right,
            .upper,
            .lower,
            .trim,
            .ltrim,
            .rtrim,
            .replace,
            .lpad,
            .rpad,
            .split_part,
            .regexp_extract,
            .strftime,
            .floor,
            .ceil,
            .sqrt,
            .round,
            .sign,
            .trunc,
            .ascii,
            .chr,
            .repeat,
            => first,
            .math => any(self, args),
            .str_test, .regexp_matches, .strpos => first or self.P(args[1]).nullable,
            .date_name, .last_day => true,
            .concat_ws => false,
            .cast_text => (call.lenient and first_int96) or first,
            .cast_i8,
            .cast_i16,
            .cast_i32,
            .cast_i64,
            .cast_double,
            .cast_dec,
            .cast_date,
            .cast_timestamp,
            .cast_bool,
            => call.lenient or first,
            .make_date => call.lenient or any(self, args),
            .widen_timestamp_ns, .store_timestamp_ns, .make_timestamp => call.lenient or first,
            .date_trunc => self.P(args[1]).nullable,
            .date_part, .date_diff, .epoch, .to_epoch_ms, .to_epoch_us, .to_epoch_ns => true,
            .coalesce, .least, .greatest => for (args) |a| {
                if (!self.P(a).nullable) break false;
            } else true,
        };
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Lowering a bound tree: a loop over explicit frames

    fn pushIn(self: *Builder, item: Item, ctx: u32, in_case: bool) Error!void {
        try self.frames.append(self.tmp, .{ .item = item, .ctx = ctx, .run = ctx, .step = 0, .in_case = in_case });
    }

    /// An operand of `f`'s node, evaluated in `ctx`.
    fn pushChild(self: *Builder, f: Frame, item: Item, ctx: u32) Error!void {
        try self.pushIn(item, ctx, f.in_case);
    }

    /// The node `root` stands for, interned in `ctx`. Operands are built in evaluation order: left before right, a
    /// call's arguments in order, a CASE's condition and then its value, arm by arm.
    fn lower(self: *Builder, root: Item, ctx: u32) Error!u32 {
        self.frames.clearRetainingCapacity();
        self.results.clearRetainingCapacity();
        try self.pushIn(root, ctx, false);
        while (self.frames.items.len > 0) {
            const top = self.frames.items.len - 1;
            const f = self.frames.items[top];
            switch (f.item) {
                .expr => |e| try self.stepExpr(top, f, e),
                .filter => |fl| try self.stepFilter(top, f, fl),
            }
        }
        std.debug.assert(self.results.items.len == 1);
        return self.results.items[0];
    }

    fn finish1(self: *Builder, result: u32) Error!void {
        self.frames.items.len -= 1;
        try self.results.append(self.tmp, result);
    }

    /// Finish a frame that consumed its `n` newest results: replace them with `result`.
    fn finishN(self: *Builder, n: usize, result: u32) Error!void {
        self.frames.items.len -= 1;
        self.results.items.len -= n;
        try self.results.append(self.tmp, result);
    }

    fn visit(self: *Builder, e: *const ast.Expr, node: u32) Error!void {
        // A tree another program already owns keeps it: the references would be rewritten under its readers.
        if (e.ref() != null) {
            self.tied = true;
            return error.ProgramUnsupported;
        }
        self.stats.visited += 1;
        if (self.visits) |*v| try v.append(self.check_tmp orelse self.tmp, .{ .expr = e, .node = node });
    }

    fn stepExpr(self: *Builder, top: usize, f: Frame, e: *const ast.Expr) Error!void {
        switch (e.*) {
            .literal => |l| {
                const idx = try self.intern(.{
                    .tag = .lit,
                    .kind = kindOf(l.typeOf()),
                    .ctx = f.ctx,
                    .attr = .{ .lit = l },
                });
                try self.visit(e, idx);
                try self.finish1(idx);
            },
            .col_ref => |c| {
                const idx = try self.intern(.{
                    .tag = .col,
                    .kind = kindOf(c.expr_type),
                    .ctx = f.ctx,
                    .attr = .{ .col = c },
                });
                try self.visit(e, idx);
                try self.finish1(idx);
            },
            .binop => |b| switch (f.step) {
                0 => {
                    self.frames.items[top].step = 1;
                    try self.pushChild(f, .{ .expr = b.left }, f.ctx);
                },
                1 => {
                    self.frames.items[top].step = 2;
                    try self.pushChild(f, .{ .expr = b.right }, f.ctx);
                },
                else => {
                    const l = self.results.items[self.results.items.len - 2];
                    const r = self.results.items[self.results.items.len - 1];
                    const kind = try self.binKind(b.op, l, r);
                    const idx = try self.intern(.{
                        .tag = .binop,
                        .kind = kind,
                        .ctx = f.ctx,
                        .a = l,
                        .b = r,
                        .attr = .{ .bin = .{ .op = b.op, .dec = b.dec, .int = b.int, .bytes = b.bytes } },
                    });
                    try self.visit(e, idx);
                    try self.slots.append(self.tmp, .{ .slot = &@constCast(e).binop.ref, .node = idx });
                    try self.finishN(2, idx);
                },
            },
            .call => |c| if (f.step < c.args.len) {
                // `coalesce` evaluates each argument over the rows every earlier one left NULL (`evalCoalesceAny`), so
                // a later argument is a use over fewer rows than the same expression outside it, or after other
                // arguments. Every other function evaluates its arguments over the rows it is evaluated over.
                var at = f.ctx;
                if (c.func == .coalesce) {
                    if (f.step > 0) {
                        const prev = self.results.items[self.results.items.len - 1];
                        self.frames.items[top].run = try self.contextOf(f.run, .coalesce_after, &.{prev});
                    }
                    at = self.frames.items[top].run;
                }
                self.frames.items[top].step = f.step + 1;
                try self.pushChild(f, .{ .expr = c.args[f.step] }, at);
            } else {
                const n = c.args.len;
                const operands = self.results.items[self.results.items.len - n ..];
                const idx = try self.intern(.{
                    .tag = .call,
                    .kind = kindOf(c.result_type),
                    .ctx = f.ctx,
                    .args = operands,
                    .attr = .{ .call = callAttr(c) },
                });
                try self.visit(e, idx);
                try self.slots.append(self.tmp, .{ .slot = &@constCast(e).call.ref, .node = idx });
                try self.finishN(n, idx);
            },
            .case_ => |k| try self.stepCase(top, f, e, k),
        }
    }

    /// A CASE is built as a sequence of steps, each leaving one result: step `2k` the condition of arm `k`, step
    /// `2k + 1` its value (`none` for a NULL branch), step `2 * whens` the ELSE. One more step interns the node.
    fn stepCase(self: *Builder, top: usize, f: Frame, e: *const ast.Expr, k: ast.Case) Error!void {
        const whens = k.whens.len;
        const s = f.step;
        if (s > 2 * whens) {
            const n = 2 * whens + 1;
            const operands = self.results.items[self.results.items.len - n ..];
            const idx = try self.intern(.{
                .tag = .case,
                .kind = kindOf(k.result_type),
                .ctx = f.ctx,
                .args = operands,
                .attr = .{ .case = .{
                    .temporal = k.temporal,
                    .utc = k.utc,
                    .bytes = k.bytes,
                    .fixed_len = k.fixed_len,
                    .result_type = k.result_type,
                    .dec = k.dec,
                } },
            });
            try self.visit(e, idx);
            try self.slots.append(self.tmp, .{ .slot = &@constCast(e).case_.ref, .node = idx });
            try self.finishN(n, idx);
            return;
        }
        self.frames.items[top].step = s + 1;
        if (s == 2 * whens) {
            // ELSE is reached by the rows no condition took.
            if (k.else_) |x| try self.pushIn(.{ .expr = x }, f.run, true) else try self.results.append(self.tmp, none);
        } else if (s % 2 == 0) {
            // A condition is tested over the rows no earlier arm took: `run`, narrowed by each arm as it finishes.
            try self.pushIn(.{ .filter = &k.whens[s / 2].cond }, f.run, true);
        } else {
            // The arm's value is evaluated over the rows its condition took; the next condition over those it did not.
            const cond = self.results.items[self.results.items.len - 1];
            const taken = try self.contextOf(f.run, .case_taken, &.{cond});
            self.frames.items[top].run = try self.contextOf(f.run, .case_after, &.{cond});
            if (k.whens[s / 2].then) |t| {
                try self.pushIn(.{ .expr = t }, taken, true);
            } else try self.results.append(self.tmp, none);
        }
    }

    fn binKind(self: *const Builder, op: ast.Op, l: u32, r: u32) Error!Kind {
        const lp = self.P(l);
        const rp = self.P(r);
        const lt = astType(lp.kind) orelse return error.ProgramUnsupported;
        const rt = astType(rp.kind) orelse return error.ProgramUnsupported;
        var t = ast.Type.promote(lt, rt) orelse return error.ProgramUnsupported;
        switch (op) {
            .div => t = .f64,
            .intdiv => if (t != .i64) {
                t = .f64;
            },
            .mod => if (t == .dec) {
                if (lp.dec == null or rp.dec == null or ast.Dec.mod(lp.dec.?, rp.dec.?) == null) t = .f64;
            },
            .add, .sub, .mul, .concat, .neg => {},
        }
        return kindOf(t);
    }

    fn stepFilter(self: *Builder, top: usize, f: Frame, fl: *const filter_ast.Filter) Error!void {
        switch (fl.*) {
            .and_filter, .or_filter => |c| if (f.step < c.children.len) {
                // An AND runs each conjunct over the rows the ones before it kept; an OR every operand over the rows
                // it was entered with; an IN list's operands are one set, tested apart from their order.
                var at = f.ctx;
                if (fl.* == .and_filter and c.in_set == null) {
                    if (f.step > 0) {
                        const prev = self.results.items[self.results.items.len - 1];
                        self.frames.items[top].run = try self.contextOf(f.run, .and_after, &.{prev});
                    }
                    at = self.frames.items[top].run;
                }
                self.frames.items[top].step = f.step + 1;
                try self.pushChild(f, .{ .filter = &c.children[f.step] }, at);
            } else {
                const n = c.children.len;
                const operands = self.results.items[self.results.items.len - n ..];
                const idx = try self.intern(.{
                    .tag = if (fl.* == .and_filter) .pred_and else .pred_or,
                    .kind = .pred,
                    .ctx = f.ctx,
                    .args = operands,
                    .attr = .{ .set = .{ .null_member = c.null_member, .in_set = @intFromPtr(c.in_set) } },
                });
                try self.visitFilter(fl, idx);
                try self.finishN(n, idx);
            },
            .expr => |x| switch (f.step) {
                0 => {
                    self.frames.items[top].step = 1;
                    try self.pushChild(f, .{ .expr = x.left }, f.ctx);
                },
                1 => {
                    self.frames.items[top].step = 2;
                    try self.pushChild(f, .{ .expr = x.right }, f.ctx);
                },
                else => {
                    const l = self.results.items[self.results.items.len - 2];
                    const r = self.results.items[self.results.items.len - 1];
                    const idx = try self.intern(.{
                        .tag = .pred_expr,
                        .kind = .pred,
                        .ctx = f.ctx,
                        .a = l,
                        .b = r,
                        .attr = .{ .cmp = x.op },
                    });
                    try self.visitFilter(fl, idx);
                    try self.finishN(2, idx);
                },
            },
            .expr_like => |m| switch (f.step) {
                0 => {
                    self.frames.items[top].step = 1;
                    try self.pushChild(f, .{ .expr = m.expr }, f.ctx);
                },
                else => {
                    const a = self.results.items[self.results.items.len - 1];
                    const idx = try self.intern(.{
                        .tag = .pred_expr_like,
                        .kind = .pred,
                        .ctx = f.ctx,
                        .a = a,
                        .attr = .{ .expr_like = .{ .kind = m.kind, .operand = m.operand, .negate = m.negate, .fold = m.fold } },
                    });
                    try self.visitFilter(fl, idx);
                    try self.finishN(1, idx);
                },
            },
            .expr_in => |e| switch (f.step) {
                0 => {
                    self.frames.items[top].step = 1;
                    try self.pushChild(f, .{ .expr = e.expr }, f.ctx);
                },
                else => {
                    const a = self.results.items[self.results.items.len - 1];
                    const idx = try self.intern(.{
                        .tag = .pred_expr_in,
                        .kind = .pred,
                        .ctx = f.ctx,
                        .a = a,
                        .attr = .{ .expr_in = .{ .ptr = @intFromPtr(e) } },
                    });
                    try self.visitFilter(fl, idx);
                    try self.finishN(1, idx);
                },
            },
            .expr_null_check => |m| switch (f.step) {
                0 => {
                    self.frames.items[top].step = 1;
                    try self.pushChild(f, .{ .expr = m.expr }, f.ctx);
                },
                else => {
                    const a = self.results.items[self.results.items.len - 1];
                    const idx = try self.intern(.{
                        .tag = .pred_expr_null,
                        .kind = .pred,
                        .ctx = f.ctx,
                        .a = a,
                        .attr = .{ .expr_null = m.is_not },
                    });
                    try self.visitFilter(fl, idx);
                    try self.finishN(1, idx);
                },
            },
            .lookup => |l| {
                // A join's lookup is a conjunct of the WHERE; one under a CASE has no node.
                if (f.in_case) return error.ProgramUnsupported;
                // Its residual is a filter of the same query, over the probe's columns and the build's.
                if (l.residual) |r| try self.pending.append(self.tmp, &r.filter);
                try self.leafNode(fl, f.ctx);
            },
            else => try self.leafNode(fl, f.ctx),
        }
    }

    fn leafNode(self: *Builder, fl: *const filter_ast.Filter, ctx: u32) Error!void {
        const idx = try self.intern(.{ .tag = .pred_leaf, .kind = .pred, .ctx = ctx, .attr = .{ .leaf = fl.* } });
        try self.visitFilter(fl, idx);
        try self.finish1(idx);
    }

    fn visitFilter(self: *Builder, fl: *const filter_ast.Filter, node: u32) Error!void {
        self.stats.visited += 1;
        if (self.filter_visits) |*v| try v.append(self.check_tmp orelse self.tmp, .{ .filter = fl, .node = node });
    }

    // -----------------------------------------------------------------------------------------------------------------
    // Roots and the finished program

    /// A root expression, evaluated over the rows its clause is.
    pub fn addExpr(self: *Builder, e: *const ast.Expr, kind: RootKind, index: u32) Error!void {
        try self.addExprIn(e, kind, index, try self.rootCtx(kind));
    }

    /// An aggregate's argument under its FILTER (`filter_node`, the node `addFilter` returned for it): it is evaluated
    /// over the rows the FILTER kept, so it is not the same use as the unfiltered aggregate's, nor another FILTER's.
    pub fn addExprFiltered(
        self: *Builder,
        e: *const ast.Expr,
        kind: RootKind,
        index: u32,
        filter_node: u32,
    ) Error!void {
        const base = try self.rootCtx(kind);
        try self.addExprIn(e, kind, index, try self.contextOf(base, .filtered, &.{filter_node}));
    }

    fn addExprIn(self: *Builder, e: *const ast.Expr, kind: RootKind, index: u32, ctx: u32) Error!void {
        const node = try self.lower(.{ .expr = e }, ctx);
        try self.roots.ensureUnusedCapacity(self.tmp, 1);
        try self.root_trees.ensureUnusedCapacity(self.tmp, 1);
        self.roots.appendAssumeCapacity(.{ .node = node, .kind = kind, .index = index });
        self.root_trees.appendAssumeCapacity(.{ .expr = e });
        try self.drainPending();
    }

    /// A root predicate. Returns its node, which a FILTER's aggregate arguments are keyed by.
    pub fn addFilter(self: *Builder, f: *const filter_ast.Filter, kind: RootKind, index: u32) Error!u32 {
        const node = try self.lower(.{ .filter = f }, try self.rootCtx(kind));
        try self.roots.ensureUnusedCapacity(self.tmp, 1);
        try self.root_trees.ensureUnusedCapacity(self.tmp, 1);
        self.roots.appendAssumeCapacity(.{ .node = node, .kind = kind, .index = index });
        self.root_trees.appendAssumeCapacity(.{ .filter = f });
        try self.drainPending();
        return node;
    }

    /// The residual filters of the lookups built so far, each a root of its own, in the order the lookups came (and
    /// theirs after them).
    fn drainPending(self: *Builder) Error!void {
        while (self.pending_next < self.pending.items.len) {
            const f = self.pending.items[self.pending_next];
            self.pending_next += 1;
            const node = try self.lower(.{ .filter = f }, try self.rootCtx(.residual));
            try self.roots.ensureUnusedCapacity(self.tmp, 1);
            try self.root_trees.ensureUnusedCapacity(self.tmp, 1);
            self.roots.appendAssumeCapacity(.{ .node = node, .kind = .residual, .index = 0 });
            self.root_trees.appendAssumeCapacity(.{ .filter = f });
        }
    }

    /// What the live program holds, to the byte: every array `finish` copies, the references, the program itself.
    fn liveBytes(self: *const Builder) Error!usize {
        const n = self.nodes.items.len;
        const parts = [_][2]usize{
            .{ n, @sizeOf(ast.Ref) },
            .{ n, @sizeOf(Node) },
            .{ self.attrs.items.len, @sizeOf(Attr) },
            .{ self.args.items.len, @sizeOf(u32) },
            .{ self.roots.items.len, @sizeOf(Root) },
            .{ self.col_pool.items.len, @sizeOf(u32) },
            .{ self.col_starts.items.len, @sizeOf(u32) },
        };
        var total: usize = @sizeOf(Program) + std.MultiArrayList(Props).capacityInBytes(n);
        for (parts) |part| {
            const bytes = std.math.mul(usize, part[0], part[1]) catch return error.ProgramUnsupported;
            total = std.math.add(usize, total, bytes) catch return error.ProgramUnsupported;
        }
        return total;
    }

    /// The program, copied at its exact size into `gpa` with its references allocated: the growth the arrays went
    /// through while building stays in `tmp`, for the caller to free. The live bytes are drawn from `budget` first, and
    /// given back if the copy then fails; a refusal is `ProgramRefused`. The tree is not touched until `attach`.
    pub fn finish(self: *Builder) Error!*const Program {
        const n = self.nodes.items.len;
        const bytes = try self.liveBytes();
        if (self.budget) |b| _ = b.drawExact(bytes) orelse return error.ProgramRefused;
        errdefer if (self.budget) |b| b.release(bytes);
        const prog = try self.gpa.create(Program);
        const refs = try self.gpa.alloc(ast.Ref, n);
        for (refs, 0..) |*r, i| r.* = .{ .program = prog, .node = @intCast(i) };
        var props: std.MultiArrayList(Props) = .empty;
        try props.resize(self.gpa, n);
        inline for (@typeInfo(Props).@"struct".field_names) |name| {
            const field = @field(std.MultiArrayList(Props).Field, name);
            @memcpy(props.items(field), self.props.items(field));
        }
        prog.* = .{
            .nodes = try self.gpa.dupe(Node, self.nodes.items),
            .args = try self.gpa.dupe(u32, self.args.items),
            .attrs = try self.gpa.dupe(Attr, self.attrs.items),
            .roots = try self.gpa.dupe(Root, self.roots.items),
            .props = props.slice(),
            .col_pool = try self.gpa.dupe(u32, self.col_pool.items),
            .col_sets = try self.gpa.dupe(u32, self.col_starts.items),
            .refs = refs,
            .charged = if (self.budget != null) bytes else 0,
            .tree_plans = self.tree_plans,
        };
        return prog;
    }

    /// Tie every compound tree node visited to its program node. Allocates nothing, so it cannot fail; call it only
    /// once the program is final and, when asked, checked.
    pub fn attach(self: *Builder, prog: *const Program) void {
        for (self.slots.items) |s| s.slot.* = &prog.refs[s.node];
    }
};

fn callAttr(c: ast.Call) CallAttr {
    return .{
        .func = c.func,
        .result_type = c.result_type,
        .dec = c.dec,
        .temporal = c.temporal,
        .utc = c.utc,
        .bytes = c.bytes,
        .fixed_len = c.fixed_len,
        .part = c.part,
        .diff = c.diff,
        .int = c.int,
        .lenient = c.lenient,
        .math = c.math,
        .str_test = c.str_test,
        .compiled = @as(u4, @intFromBool(c.replace != null)) | @as(u4, @intFromBool(c.extract != null)) << 1 |
            @as(u4, @intFromBool(c.format != null)) << 2 | @as(u4, @intFromBool(c.match != null)) << 3,
    };
}

/// Whether a DECIMAL `+ - *` of operands typed `l` and `r` is one the exact tiles' proof follows: its operands' scales
/// reach the result's by factors that fit i64 (a sum past 38 digits caps its common type and checks each operand on
/// its own, which the tiles do not), and a product's scale is the sum of theirs.
fn tilesBin(b: BinAttr, l: ?ast.Dec, r: ?ast.Dec) bool {
    const spec = b.dec orelse return false;
    const ls = l orelse return false;
    const rs = r orelse return false;
    switch (b.op) {
        .add, .sub => {
            const digits = @as(u16, @max(ls.precision - ls.scale, rs.precision - rs.scale)) + @max(ls.scale, rs.scale);
            return digits <= ast.Dec.max_precision and spec.scale >= ls.scale and spec.scale >= rs.scale and
                spec.scale - @min(ls.scale, rs.scale) <= 18;
        },
        .mul => return @as(u16, ls.scale) + rs.scale == spec.scale,
        else => return false,
    }
}

/// The interval of `l op r` where both operands have one and the result stays in i64 (`group_dependencies.range`).
pub fn binRange(op: ast.Op, kind: Kind, lr: ?Range, rr: ?Range) ?Range {
    if (kind != .i64) return null;
    const l = lr orelse return null;
    const r = rr orelse return null;
    const bounds: Range = switch (op) {
        .add => .{ .lo = l.lo + r.lo, .hi = l.hi + r.hi },
        .sub => .{ .lo = l.lo - r.hi, .hi = l.hi - r.lo },
        .mul => .{
            .lo = @min(l.lo * r.lo, l.lo * r.hi, l.hi * r.lo, l.hi * r.hi),
            .hi = @max(l.lo * r.lo, l.lo * r.hi, l.hi * r.lo, l.hi * r.hi),
        },
        else => return null,
    };
    if (bounds.lo < std.math.minInt(i64) or bounds.hi > std.math.maxInt(i64)) return null;
    return .{ .lo = bounds.lo, .hi = bounds.hi, .column = l.column or r.column };
}

pub fn intRangeFits(int_opt: ?ast.IntType, rg: Range) bool {
    const t = int_opt orelse return true;
    return switch (t) {
        .i8, .i16, .i32, .u8, .u16, .u32 => rg.lo >= t.minValue() and rg.hi <= t.maxValue(),
        .i64, .i128, .u64 => true,
    };
}

/// Full checked integer interval arithmetic for `+`, `-`, `*`, `//` and `%` in i128.
/// Returns null whenever any value in `[lr] op [rr]` could overflow i64/int_opt or divide by zero.
pub fn intBinRange(op: ast.Op, int_opt: ?ast.IntType, lr: ?Range, rr: ?Range) ?Range {
    const l = lr orelse return null;
    const r = rr orelse return null;
    if (l.lo > l.hi or r.lo > r.hi) return null;
    if (l.lo < std.math.minInt(i64) or l.hi > std.math.maxInt(i64)) return null;
    if (r.lo < std.math.minInt(i64) or r.hi > std.math.maxInt(i64)) return null;
    const rg: Range = switch (op) {
        .add, .sub, .mul => binRange(op, .i64, l, r) orelse return null,
        .intdiv => blk: {
            if (r.lo <= 0 and r.hi >= 0) return null;
            if (r.lo <= -1 and r.hi >= -1) {
                if (l.lo <= std.math.minInt(i64)) return null;
                if (int_opt) |t| switch (t) {
                    .i8, .i16, .i32 => if (l.lo <= t.minValue()) return null,
                    else => {},
                };
            }
            const c0 = @divTrunc(l.lo, r.lo);
            const c1 = @divTrunc(l.lo, r.hi);
            const c2 = @divTrunc(l.hi, r.lo);
            const c3 = @divTrunc(l.hi, r.hi);
            const lo = @min(c0, c1, c2, c3);
            const hi = @max(c0, c1, c2, c3);
            if (lo < std.math.minInt(i64) or hi > std.math.maxInt(i64)) return null;
            break :blk .{ .lo = lo, .hi = hi, .column = l.column or r.column };
        },
        .mod => blk: {
            if (r.lo <= 0 and r.hi >= 0) return null;
            const abs_lo: i128 = @intCast(@abs(r.lo));
            const abs_hi: i128 = @intCast(@abs(r.hi));
            const max_abs_r = @max(abs_lo, abs_hi);
            const min_abs_r = @min(abs_lo, abs_hi);
            const bound = max_abs_r - 1;
            const lo: i128 = if (l.lo >= 0) (if (l.hi < min_abs_r) l.lo else 0) else @max(l.lo, -bound);
            const hi: i128 = if (l.hi <= 0) (if (l.lo > -min_abs_r) l.hi else 0) else @min(l.hi, bound);
            if (lo < std.math.minInt(i64) or hi > std.math.maxInt(i64)) return null;
            break :blk .{ .lo = lo, .hi = hi, .column = l.column or r.column };
        },
        else => return null,
    };
    if (!intRangeFits(int_opt, rg)) return null;
    return rg;
}

/// Fixed integer bounds of calendar `date_part`/`extract` fields that do not depend on column statistics.
pub fn datePartRange(part: ast.DatePart) ?Range {
    return switch (part) {
        .dow => .{ .lo = 0, .hi = 6, .column = true },
        .isodow => .{ .lo = 1, .hi = 7, .column = true },
        .month => .{ .lo = 1, .hi = 12, .column = true },
        .quarter => .{ .lo = 1, .hi = 4, .column = true },
        .day => .{ .lo = 1, .hi = 31, .column = true },
        .hour => .{ .lo = 0, .hi = 23, .column = true },
        .minute => .{ .lo = 0, .hi = 59, .column = true },
        .second => .{ .lo = 0, .hi = 59, .column = true },
        .week => .{ .lo = 1, .hi = 53, .column = true },
        .doy => .{ .lo = 1, .hi = 366, .column = true },
        .millisecond => .{ .lo = 0, .hi = 59_999, .column = true },
        .year, .microsecond, .nanosecond => null,
    };
}

/// Evaluate an integer expression's interval in i128 using caller-supplied column bounds (`colRange`), falling back
/// to static physical type bounds when footer stats are unavailable. Returns null if any value in the interval could
/// overflow i64 or a narrow SQL integer type, divide/mod by zero, or fail a non-lenient cast.
pub fn evalIntRange(
    e: ast.Expr,
    ctx: anytype,
    comptime colRange: fn (@TypeOf(ctx), ast.ColRef) ?Range,
) ?Range {
    if (e.typeOf() != .i64) return null;
    return switch (e) {
        .literal => |l| switch (l) {
            .i64 => |v| .{ .lo = v, .hi = v },
            .bool_ => |v| .{ .lo = @intFromBool(v), .hi = @intFromBool(v) },
            else => null,
        },
        .col_ref => |c| blk: {
            if (c.expr_type != .i64 or c.unsigned_64 or c.fetch != null) return null;
            if (colRange(ctx, c)) |rg| {
                if (rg.lo > rg.hi or rg.lo < std.math.minInt(i64) or rg.hi > std.math.maxInt(i64)) return null;
                break :blk .{ .lo = rg.lo, .hi = rg.hi, .column = true };
            }
            break :blk switch (c.physical_type) {
                .BOOLEAN => .{ .lo = 0, .hi = 1, .column = true },
                .INT32 => if (c.unsigned_32)
                    .{ .lo = 0, .hi = std.math.maxInt(u32), .column = true }
                else
                    .{ .lo = std.math.minInt(i32), .hi = std.math.maxInt(i32), .column = true },
                .INT64 => .{ .lo = std.math.minInt(i64), .hi = std.math.maxInt(i64), .column = true },
                else => null,
            };
        },
        .binop => |b| blk: {
            if (b.result_type != .i64) return null;
            const lr = evalIntRange(b.left.*, ctx, colRange);
            const rr = evalIntRange(b.right.*, ctx, colRange);
            break :blk intBinRange(b.op, b.int, lr, rr);
        },
        .call => |c| blk: {
            if (c.result_type != .i64) return null;
            switch (c.func) {
                .abs => {
                    if (c.args.len != 1 or c.args[0].typeOf() != .i64) return null;
                    const a = evalIntRange(c.args[0].*, ctx, colRange) orelse return null;
                    const t = c.int orelse .i64;
                    if (a.lo <= std.math.minInt(i64) or a.lo <= t.minValue()) return null;
                    const rg: Range = if (a.lo >= 0)
                        a
                    else if (a.hi <= 0)
                        .{ .lo = -a.hi, .hi = -a.lo, .column = a.column }
                    else
                        .{ .lo = 0, .hi = @max(-a.lo, a.hi), .column = a.column };
                    if (!intRangeFits(c.int, rg)) return null;
                    break :blk rg;
                },
                .cast_i8, .cast_i16, .cast_i32, .cast_i64 => {
                    if (c.args.len != 1 or c.args[0].typeOf() != .i64) return null;
                    if (c.args[0].* == .col_ref and c.args[0].col_ref.unsigned_64) return null;
                    const a = evalIntRange(c.args[0].*, ctx, colRange) orelse return null;
                    if (c.func == .cast_i64) break :blk a;
                    const t = c.int orelse return null;
                    const tlo: i128 = t.minValue();
                    const thi: i128 = t.maxValue();
                    if (c.lenient) {
                        const lo = @max(a.lo, tlo);
                        const hi = @min(a.hi, thi);
                        if (lo > hi) return null;
                        break :blk .{ .lo = lo, .hi = hi, .column = a.column };
                    }
                    if (a.lo < tlo or a.hi > thi) return null;
                    break :blk a;
                },
                .date_part => {
                    if (c.args.len != 2) return null;
                    const part = c.part orelse return null;
                    break :blk datePartRange(part);
                },
                else => return null,
            }
        },
        .case_ => |c| blk: {
            if (c.result_type != .i64) return null;
            var lo: i128 = std.math.maxInt(i128);
            var hi: i128 = std.math.minInt(i128);
            var any = false;
            var has_col = false;
            for (c.whens) |w| {
                const then_expr = w.then orelse continue;
                if (then_expr.* == .literal and then_expr.literal == .null_) continue;
                const br = evalIntRange(then_expr.*, ctx, colRange) orelse return null;
                lo = @min(lo, br.lo);
                hi = @max(hi, br.hi);
                has_col = has_col or br.column;
                any = true;
            }
            if (c.else_) |else_expr| {
                if (!(else_expr.* == .literal and else_expr.literal == .null_)) {
                    const br = evalIntRange(else_expr.*, ctx, colRange) orelse return null;
                    lo = @min(lo, br.lo);
                    hi = @max(hi, br.hi);
                    has_col = has_col or br.column;
                    any = true;
                }
            }
            if (!any) return null;
            break :blk .{ .lo = lo, .hi = hi, .column = has_col };
        },
    };
}

pub fn decBinSafe(op: ast.Op, spec_opt: ?ast.Dec, l: ?ast.Dec, r: ?ast.Dec) bool {
    const spec = spec_opt orelse return false;
    const ls = l orelse return false;
    const rs = r orelse return false;
    const s = @max(ls.scale, rs.scale);
    const digits = @as(u16, @max(ls.precision - ls.scale, rs.precision - rs.scale)) + s;
    return switch (op) {
        .add, .sub => spec.scale == s and digits + 1 <= spec.precision,
        .mul => @as(u16, ls.scale) + rs.scale == spec.scale and @as(u16, ls.precision) + rs.precision <= spec.precision,
        else => false,
    };
}

pub fn callCannotFail(func: ast.Func, lenient: bool, is_dec: bool, a0: ?ast.Type, t0: ?ast.Temporal) bool {
    return switch (func) {
        .strlen, .length, .ascii, .strpos, .concat_ws, .upper, .lower, .trim, .ltrim, .rtrim, .substring => true,
        .left, .right, .replace, .split_part, .regexp_replace, .regexp_extract, .regexp_matches, .str_test => true,
        .sign, .sqrt, .math => true,
        .coalesce, .least, .greatest => !is_dec,
        .floor, .ceil, .trunc, .round => a0 != .dec,
        .abs => a0 != .i64,
        .cast_text => if (t0) |t| t != .ts_ms and !t.isTimeOfDay() else true,
        .cast_double => a0 != .str or lenient,
        .cast_i64 => a0 == .i64 or lenient,
        .cast_i8, .cast_i16, .cast_i32, .cast_dec => lenient,
        else => false,
    };
}

// ---------------------------------------------------------------------------------------------------------------------
// Building a query's program where it is bound

/// What `attach` can stop a bind with: the budget's out-of-memory, and, in a build with `-Dexpr-parity`, the check's.
pub const AttachError = error{ OutOfMemory, ProgramMismatch };

pub const Options = struct {
    /// The query's ledger. Null: none reaches this bind, so nothing is built in production and the tree answers; with
    /// the check engaged a private ledger with no limit stands in, so every route is held to its trees.
    budget: ?*memory.SharedBudget = null,
    /// Where the scratch of building comes from, drawn through the budget first. Null: the caller's allocator, so a
    /// bind makes no system call of its own. Tests give one that fails.
    scratch: ?std.mem.Allocator = null,
    /// Where the check's own memory comes from (the visits, the roots it expects, its comparison maps): never drawn
    /// from the budget, so a checked bind refuses where an unchecked one does and leaves the ledger as it does.
    check_scratch: std.mem.Allocator = std.heap.page_allocator,
    /// Make the specialized plans flatten the trees, the reference, instead of planning from the program
    /// (`Program.tree_plans`; `Context.tuning`).
    tree_plans: bool = false,
};

/// Build the program of the roots `roots` registers (`add`), check it against the trees and the roots it `expected`
/// when asked, and tie the trees to it. The trees must be final: whatever is copied out of them before this keeps no
/// program, and is answered the tree's way. The program and the scratch of building it are drawn from `opts.budget`
/// before they are allocated, and given back when the build stops or fails; a refusal, a shape the program has no node
/// for and a tree already tied to another program all leave the query without one, which is always correct.
///
/// Returns the bytes of the live program that stay drawn from the budget, which the caller gives back when the query
/// ends (`SharedBudget.release`): zero when nothing was kept. A query with no compound expression has nothing a
/// program would answer (a column or a literal is one step) and builds none in production; the check builds it anyway.
pub fn attach(
    arena: std.mem.Allocator,
    file: ?*const schema.FileMetaData,
    opts: Options,
    roots: anytype,
) AttachError!usize {
    const check = program_check.enabled and program_check.engaged();
    if (!check and !roots.compound()) return 0;
    var private: memory.SharedBudget = .{ .limit = std.math.maxInt(usize) / 2 };
    const budget: *memory.SharedBudget = opts.budget orelse blk: {
        if (!check) {
            program_check.skipped(.unbudgeted);
            return 0;
        }
        break :blk &private;
    };
    var charged: memory.Charged = .{ .child = opts.scratch orelse arena, .budget = budget };
    var scratch = std.heap.ArenaAllocator.init(charged.allocator());
    defer scratch.deinit();
    var verify = std.heap.ArenaAllocator.init(opts.check_scratch);
    defer verify.deinit();
    var b = Builder.init(arena, scratch.allocator(), file, check);
    b.budget = budget;
    b.tree_plans = opts.tree_plans;
    if (check) b.check_tmp = verify.allocator();
    roots.add(&b) catch |err| return stop(err, &charged, &b);
    if (b.nodes.items.len == 0) {
        // No expression anywhere in the query: nothing to build, and no root a program should have held.
        if (check) try program_check.emptyProgram((try roots.expected(verify.allocator())).len);
        return 0;
    }
    const prog = b.finish() catch |err| return stop(err, &charged, &b);
    var kept = false;
    defer if (!kept) budget.release(prog.charged);
    if (check) {
        program_check.inject(prog);
        const expected = try roots.expected(verify.allocator());
        try program_check.run(verify.allocator(), &b, prog, file, expected);
    }
    b.attach(prog);
    kept = true;
    // What a private ledger drew is nobody's to give back.
    return if (opts.budget != null) prog.charged else 0;
}

fn stop(err: Error, charged: *const memory.Charged, b: *const Builder) AttachError!usize {
    switch (err) {
        error.ProgramUnsupported => program_check.skipped(if (b.tied) .tied else .unsupported),
        error.ProgramRefused => program_check.skipped(.refused),
        error.OutOfMemory => {
            if (!charged.refused.load(.monotonic)) return error.OutOfMemory;
            program_check.skipped(.refused);
        },
    }
    return 0;
}

/// Whether a filter holds an expression to compare, a CASE's conditions included: a filter of columns and literals
/// asks no plan-time question of any program.
fn filterHasExpression(f: *const filter_ast.Filter) bool {
    return switch (f.*) {
        .expr, .expr_like, .expr_in, .expr_null_check => true,
        .and_filter, .or_filter => |c| for (c.children) |*child| {
            if (filterHasExpression(child)) break true;
        } else false,
        .lookup => |l| l.residual != null,
        else => false,
    };
}

fn isCompound(e: *const ast.Expr) bool {
    return e.* != .literal and e.* != .col_ref;
}

fn rootIndex(i: usize) Error!u32 {
    return std.math.cast(u32, i) orelse error.ProgramUnsupported;
}

/// An aggregate's roots, in the order they are registered: each call's FILTER, argument and second argument (the
/// arguments evaluate over the rows the FILTER kept, so they are keyed by it); the group keys; the WHERE; and after any
/// filter, the residual filters of the join lookups it holds.
pub const AggregateRoots = struct {
    calls: []const agg.AggCall,
    keys: []const ast.Expr = &.{},
    filter: ?*const filter_ast.Filter = null,

    pub fn add(self: AggregateRoots, b: *Builder) Error!void {
        for (self.calls, 0..) |*call, i| {
            const at = try rootIndex(i);
            if (call.where) |*w| {
                const gate = try b.addFilter(w, .agg_where, at);
                if (call.arg) |*arg| try b.addExprFiltered(arg, .agg_arg, at, gate);
                if (call.arg2) |*arg| try b.addExprFiltered(arg, .agg_arg2, at, gate);
            } else {
                if (call.arg) |*arg| try b.addExpr(arg, .agg_arg, at);
                if (call.arg2) |*arg| try b.addExpr(arg, .agg_arg2, at);
            }
        }
        for (self.keys, 0..) |*key, i| try b.addExpr(key, .key, try rootIndex(i));
        if (self.filter) |f| _ = try b.addFilter(f, .filter, 0);
    }

    pub const expected = program_check.aggregateExpected;

    /// Whether anything here is a compound expression or holds one.
    pub fn compound(self: AggregateRoots) bool {
        for (self.calls) |*call| {
            if (call.arg) |*e| if (isCompound(e)) return true;
            if (call.arg2) |*e| if (isCompound(e)) return true;
            if (call.where) |*w| if (filterHasExpression(w)) return true;
        }
        for (self.keys) |*key| if (isCompound(key)) return true;
        return if (self.filter) |f| filterHasExpression(f) else false;
    }

    pub fn attach(
        self: AggregateRoots,
        arena: std.mem.Allocator,
        file: ?*const schema.FileMetaData,
        budget: ?*memory.SharedBudget,
    ) AttachError!usize {
        return program_attach(arena, file, .{ .budget = budget }, self);
    }

    /// `attach` with every option, which a test or a caller that forces a route sets.
    pub fn attachWith(
        self: AggregateRoots,
        arena: std.mem.Allocator,
        file: ?*const schema.FileMetaData,
        opts: Options,
    ) AttachError!usize {
        return program_attach(arena, file, opts, self);
    }
};

/// A row query's roots: the select expressions, the WHERE (and the residuals of its lookups), the computed sort keys.
pub const RowRoots = struct {
    items: []const ast.SelectItem = &.{},
    filter: ?*const filter_ast.Filter = null,
    sort_keys: []const *const ast.Expr = &.{},

    pub fn add(self: RowRoots, b: *Builder) Error!void {
        for (self.items, 0..) |*item, i| try b.addExpr(&item.expr, .select, try rootIndex(i));
        if (self.filter) |f| _ = try b.addFilter(f, .filter, 0);
        for (self.sort_keys, 0..) |key, i| try b.addExpr(key, .row_key, try rootIndex(i));
    }

    pub const expected = program_check.rowExpected;

    pub fn compound(self: RowRoots) bool {
        for (self.items) |*item| if (isCompound(&item.expr)) return true;
        for (self.sort_keys) |key| if (isCompound(key)) return true;
        return if (self.filter) |f| filterHasExpression(f) else false;
    }

    pub fn attach(
        self: RowRoots,
        arena: std.mem.Allocator,
        file: ?*const schema.FileMetaData,
        budget: ?*memory.SharedBudget,
    ) AttachError!usize {
        return program_attach(arena, file, .{ .budget = budget }, self);
    }

    /// `attach` with every option, which a bind that plans from the trees sets.
    pub fn attachWith(
        self: RowRoots,
        arena: std.mem.Allocator,
        file: ?*const schema.FileMetaData,
        opts: Options,
    ) AttachError!usize {
        return program_attach(arena, file, opts, self);
    }
};

const program_attach = attach;
