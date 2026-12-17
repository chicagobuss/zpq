//! Structured plan wire format, version 2: the unbound query's expressions and predicates as one flat list.
//!
//! Version 1 sends `syntax.Query` as the nested JSON std.json gives it, two to four JSON levels per expression level,
//! so what a plan may nest is a wire limit (`Limits.planJsonDepth`) and both ends recurse as deep as the plan.
//! Version 2 sends the same tree as a list of nodes in dependency order, so what it nests is a constant
//! (`flat_plan_json_depth`) and neither end recurses over it: the encoder walks with an explicit stack, and the
//! decoder is one forward pass.
//!
//! ```
//! {"aggregate":true, "nodes":[["col","x"],["num","1",false],["bin","add",0,1]],
//!  "calls":[{"func":"sum","arg":2,"where":null,"alias":"_a0"}], "keys":null, "filter":null}
//! ```
//!
//! - A node is an array: its tag, then its fields. An operand is the index of an earlier node, so the list is its own
//!   proof that nothing is cyclic or nested, and a decoder allocates one slot per node from a length it already holds.
//! - Expressions and predicates share the list (a CASE arm holds a condition, a comparison holds two expressions). An
//!   operand has a lane, expression or predicate, and a node of the other one is refused.
//! - Each node is used exactly once, by one operand or one root. A tree is all `syntax.Query` can hold, and the binder
//!   that reads it walks it as one, so a node used twice would make a request's work grow with its sharing, not its
//!   size. A node nothing uses is refused, as nothing of version 1 says it.
//! - The roots (`calls`, `keys`, `filter`) keep their order; `join` is version 1's JSON, carried as it is and bounded
//!   as version 1 bounds it.
const std = @import("std");
const syntax = @import("../core/expr/syntax.zig");
const ast = @import("../core/expr/ast.zig");
const filter_ast = @import("../core/filter/ast.zig");
const agg = @import("../core/expr/agg.zig");
const limits = @import("../core/limits.zig");

const V = std.json.Value;
const A = std.mem.Allocator;

/// No operand: an absent optional (a CASE without ELSE, an aggregate without a FILTER).
pub const none: u32 = std.math.maxInt(u32);

pub const Error = error{ InvalidBoundPlan, PlanTooDeep } || A.Error;

/// The nodes of the wire format. The names are the wire's.
const Tag = enum {
    num,
    str,
    col,
    neg,
    pos,
    bin,
    call,
    case,
    cast,
    @"and",
    @"or",
    not,
    cmp,
    null,
    like,
    in,
    between,
    bool,
    xcmp,
    xlike,
    xin,
    xnull,
    /// `TRUE` / `FALSE`, and the NULL literal, as expressions (`bool` and `null` are predicates).
    lbool,
    lnull,
};

// ---------------------------------------------------------------------------------------------------------------------
// Encoding

const Src = union(enum) { expr: *const syntax.Expr, pred: *const syntax.Predicate };

/// How many operand slots a node has, absent ones included.
fn slotCount(s: Src) usize {
    return switch (s) {
        .expr => |e| switch (e.*) {
            .number, .string, .column, .bool_, .null_ => 0,
            .negate, .plus, .cast_text => 1,
            .binary => 2,
            .call => |c| c.args.len,
            .case_ => |c| 2 * c.whens.len + 1,
        },
        .pred => |p| switch (p.*) {
            .and_, .or_ => |items| items.len,
            .not_ => 1,
            .comparison, .null_check, .like, .in_list, .between, .boolean => 0,
            .expr_compare => 2,
            .expr_like, .expr_null_check => 1,
            .expr_in => |x| 1 + x.values.len,
        },
    };
}

/// Operand slot `i` of a node: a CASE's are `cond0, then0, cond1, then1, ..., else`.
fn slotAt(s: Src, i: usize) ?Src {
    switch (s) {
        .expr => |e| switch (e.*) {
            .negate, .plus, .cast_text => |c| return .{ .expr = c },
            .binary => |b| return .{ .expr = if (i == 0) b.left else b.right },
            .call => |c| return .{ .expr = c.args[i] },
            .case_ => |c| {
                if (i == 2 * c.whens.len) return if (c.else_) |x| Src{ .expr = x } else null;
                const w = &c.whens[i / 2];
                if (i % 2 == 0) return .{ .pred = &w.cond };
                return if (w.then) |t| Src{ .expr = t } else null;
            },
            .number, .string, .column, .bool_, .null_ => unreachable,
        },
        .pred => |p| switch (p.*) {
            .and_, .or_ => |items| return .{ .pred = &items[i] },
            .not_ => |c| return .{ .pred = c },
            .expr_compare => |x| return .{ .expr = if (i == 0) x.left else x.right },
            .expr_like => |x| return .{ .expr = x.expr },
            .expr_null_check => |x| return .{ .expr = x.expr },
            .expr_in => |x| return .{ .expr = if (i == 0) x.expr else &x.values[i - 1] },
            .comparison, .null_check, .like, .in_list, .between, .boolean => unreachable,
        },
    }
}

// ---------------------------------------------------------------------------------------------------------------------
// How deep version 1 writes a plan, and whether a writer and a receiver can take it

/// `std.json.Stringify`'s checked depth in a safety build (`safety_checks_hint`): a deeper document asserts. The rule
/// below is the same in every build, so a plan is written or refused the same way wherever it runs.
pub const stringify_depth: u32 = 256;

/// The containers an envelope puts around a plan (`{"plan_version":..,"plan":..}`), and none for a digest's own input.
pub const envelope: u32 = 1;
pub const standalone: u32 = 0;

/// Containers a node's JSON puts between its own top one and its operand in slot `slot`: std.json writes a union as
/// `{"tag": payload}`, a struct as an object and a slice as an array, so each level costs what its shape does. The
/// numbers are checked against the real text by a test, not argued from here.
fn wrapOf(s: Src, slot: usize) u32 {
    return switch (s) {
        .expr => |e| switch (e.*) {
            .negate, .plus, .cast_text => 1,
            .binary => 2,
            .call => 3,
            // `{"case_":{"whens":[{"cond":..,"then":..}],"else_":..}}`: an arm's operands are four containers down, the
            // ELSE two.
            .case_ => |c| if (slot == 2 * c.whens.len) 2 else 4,
            .number, .string, .column, .bool_, .null_ => unreachable,
        },
        .pred => |p| switch (p.*) {
            .and_, .or_, .expr_compare, .expr_like, .expr_null_check => 2,
            .expr_in => if (slot == 0) 2 else 3,
            .not_ => 1,
            .comparison, .null_check, .like, .in_list, .between, .boolean => unreachable,
        },
    };
}

/// Containers a node's JSON nests with no operand under it.
fn floorOf(s: Src) u32 {
    return switch (s) {
        .expr => |e| switch (e.*) {
            .string, .column, .negate, .plus, .cast_text, .bool_ => 1,
            .number, .binary, .null_ => 2,
            .call, .case_ => 3,
        },
        .pred => |p| switch (p.*) {
            .not_, .boolean => 1,
            .and_, .or_, .expr_compare, .null_check, .expr_null_check => 2,
            .like => |l| if (l.pattern == .flag) @as(u32, 2) else 3,
            .expr_like => |l| if (l.pattern == .flag) @as(u32, 2) else 3,
            .expr_in => 3,
            .comparison, .between => 3,
            .in_list => |l| blk: {
                for (l.values) |v| if (v != .flag) break :blk 4;
                break :blk 3;
            },
        },
    };
}

const Walk = struct { src: Src, next: usize, levels: u32 };

/// The containers the version 1 JSON of the tree under `root` nests, its own top one included. An explicit stack holds
/// the path to the node being finished, so memory is the tree's depth, nothing is built beside it, and nothing recurses.
fn treeLevels(a: A, root: Src) A.Error!u32 {
    var stack: std.ArrayList(Walk) = .empty;
    defer stack.deinit(a);
    try stack.append(a, .{ .src = root, .next = 0, .levels = floorOf(root) });
    while (true) {
        const top = &stack.items[stack.items.len - 1];
        if (top.next < slotCount(top.src)) {
            const child = slotAt(top.src, top.next);
            top.next += 1;
            if (child) |c| try stack.append(a, .{ .src = c, .next = 0, .levels = floorOf(c) });
            continue;
        }
        const done = stack.pop().?;
        if (stack.items.len == 0) return done.levels;
        const parent = &stack.items[stack.items.len - 1];
        parent.levels = @max(parent.levels, wrapOf(parent.src, parent.next - 1) + done.levels);
    }
}

/// What a join that nests past anything a frontend or a request can write counts as: a number no document fits.
const unwritable: u32 = std.math.maxInt(u32) / 2;

/// How many builds deep a join is followed. A frontend joins at most 64 tables and a request's join passes version 1's
/// own depth check (a build costs it three containers), so this is past both; deeper is `unwritable`.
const max_builds: u32 = 128;

/// Containers the version 1 JSON of a build nests, its own top one included: its arrays are one deep and a build under
/// `semis` or `dims` sits an array and an object further in. It recurses over builds, never over expressions.
fn buildLevels(a: A, b: *const syntax.Build, remaining: u32) A.Error!u32 {
    if (remaining == 0) return unwritable;
    var deepest: u32 = 1;
    if (b.filter) |*p| deepest = @max(deepest, try treeLevels(a, .{ .pred = p }));
    for (b.semis) |*semi| deepest = @max(deepest, 2 + try buildLevels(a, &semi.build, remaining - 1));
    for (b.dims) |*dim| deepest = @max(deepest, 2 + try buildLevels(a, &dim.build, remaining - 1));
    return 1 + deepest;
}

/// Containers the version 1 JSON of a join nests, its own top one included.
pub fn joinLevels(a: A, join: *const syntax.Join) A.Error!u32 {
    var deepest = try buildLevels(a, &join.build, max_builds);
    for (join.semis) |*semi| deepest = @max(deepest, 2 + try buildLevels(a, &semi.build, max_builds));
    for (join.dims) |*dim| deepest = @max(deepest, 2 + try buildLevels(a, &dim.build, max_builds));
    return 1 + deepest;
}

/// The containers the version 1 JSON of the whole query nests at its deepest, `join` included, the query's own object
/// being one: what a writer must have room for. `std.json` writes the query as an object whose arrays are one deep.
pub fn v1Nesting(a: A, query: *const syntax.Query) A.Error!u32 {
    var deepest: u32 = 2;
    for (query.calls) |*call| {
        if (call.arg) |*e| deepest = @max(deepest, 3 + try treeLevels(a, .{ .expr = e }));
        if (call.where) |*p| deepest = @max(deepest, 3 + try treeLevels(a, .{ .pred = p }));
        if (call.arg2) |*e| deepest = @max(deepest, 3 + try treeLevels(a, .{ .expr = e }));
    }
    if (query.keys) |keys| for (keys) |*key| {
        deepest = @max(deepest, 3 + try treeLevels(a, .{ .expr = &key.expr }));
    };
    if (query.filter) |*p| deepest = @max(deepest, 1 + try treeLevels(a, .{ .pred = p }));
    if (query.join) |*join| deepest = @max(deepest, 1 + try joinLevels(a, join));
    return deepest;
}

/// The containers a version 2 plan nests: the constant outside `join`, and the join's own (version 1's JSON) in it.
pub fn v2Nesting(a: A, query: *const syntax.Query) A.Error!u32 {
    var deepest: u32 = limits.Limits.flat_plan_json_depth;
    if (query.join) |*join| deepest = @max(deepest, 1 + try joinLevels(a, join));
    return deepest;
}

/// Whether a document that nests `nesting` containers inside `enclosing` more can be written: a checked serializer
/// holds `stringify_depth` containers in all.
pub fn writable(nesting: u32, enclosing: u32) bool {
    return nesting +| enclosing <= stringify_depth;
}

/// Whether version 1 can carry a plan nesting `nesting` containers: it can be written, and a receiver reads it. A receiver
/// refuses a value deeper than `Limits.planJsonDepth`, counting from the plan at depth 0 and counting scalars, so a deepest
/// container that holds anything may nest `planJsonDepth` containers (an empty one at one more would be read; it is
/// never written, which is the conservative side).
pub fn fitsV1(nesting: u32, enclosing: u32) bool {
    return nesting <= limits.default.planJsonDepth() and writable(nesting, enclosing);
}

/// Whether version 2 can carry the query: its join, the one part that nests with the query, is written and read as a
/// version 1 join is.
pub fn fitsV2(a: A, query: *const syntax.Query, enclosing: u32) A.Error!bool {
    if (query.join) |*join| if ((try joinLevels(a, join)) > limits.default.planJsonDepth()) return false;
    return writable(try v2Nesting(a, query), enclosing);
}

/// How many containers a plan's version 1 digest is hashed over. A worker of the integration base hashed whatever join its
/// request carried, and the request's own depth check bounds that join at 304 levels (305 containers where the deepest
/// holds nothing), which with the query's object around it is 306. Every digest such a worker answered is in this range
/// (an expression tree that nests deeper is refused by its binder, so none exists there); past it there is no historical
/// digest to keep, and the plan is hashed as version 2.
pub const digest_v1_max: u32 = limits.default.planJsonDepth() + 2;

/// One leaf, by a fresh `std.json.Stringify`: its text is std's own, and it holds no nesting.
fn writeLeaf(w: *std.Io.Writer, v: anytype) std.Io.Writer.Error!void {
    var jw: std.json.Stringify = .{ .writer = w };
    try jw.write(v);
}

/// The text `std.json.Stringify.value(v, .{}, w)` writes, byte for byte, without its limit on nesting: a checked build
/// asserts at 256 containers, which is less than a join a request may carry. The containers (structs, tagged unions,
/// slices, optionals, pointers) are written here, each by recursion one level for one container, so the stack it needs is
/// the plan's nesting and no more; every leaf, field names and strings included, is std's. The caller bounds the nesting
/// (`digest_v1_max`).
pub fn writeDeep(w: *std.Io.Writer, v: anytype) std.Io.Writer.Error!void {
    const T = @TypeOf(v);
    switch (@typeInfo(T)) {
        .optional => if (v) |payload| try writeDeep(w, payload) else try w.writeAll("null"),
        .pointer => |p| switch (p.size) {
            .one => switch (@typeInfo(p.child)) {
                .array => try writeLeaf(w, v),
                else => try writeDeep(w, v.*),
            },
            .slice => if (p.child == u8) try writeLeaf(w, v) else {
                try w.writeByte('[');
                for (v, 0..) |item, i| {
                    if (i > 0) try w.writeByte(',');
                    try writeDeep(w, item);
                }
                try w.writeByte(']');
            },
            else => try writeLeaf(w, v),
        },
        .@"struct" => |S| {
            if (S.is_tuple or std.meta.hasFn(T, "jsonStringify")) return writeLeaf(w, v);
            try w.writeByte('{');
            var first = true;
            inline for (S.field_names, S.field_types) |name, field_type| {
                if (field_type != void) {
                    if (!first) try w.writeByte(',');
                    first = false;
                    try writeLeaf(w, @as([]const u8, name));
                    try w.writeByte(':');
                    try writeDeep(w, @field(v, name));
                }
            }
            try w.writeByte('}');
        },
        .@"union" => |U| {
            if (U.tag_type == null or std.meta.hasFn(T, "jsonStringify")) return writeLeaf(w, v);
            try w.writeByte('{');
            inline for (U.field_names, U.field_types) |name, field_type| {
                if (v == @field(U.tag_type.?, name)) {
                    try writeLeaf(w, @as([]const u8, name));
                    try w.writeByte(':');
                    if (field_type == void) try w.writeAll("{}") else try writeDeep(w, @field(v, name));
                }
            }
            try w.writeByte('}');
        },
        else => try writeLeaf(w, v),
    }
}

pub const Rec = struct { src: Src, kids: u32, n: u32 };

/// The query's expressions and predicates in dependency order (every operand before its node), and what the roots name.
pub const Flat = struct {
    query: *const syntax.Query,
    recs: []const Rec,
    /// Operand ids, `n` per record from `kids`, `none` for an absent one.
    kids: []const u32,
    /// Per aggregate: its argument, FILTER and second argument.
    call_roots: []const [3]u32,
    key_roots: []const u32,
    filter_root: u32,
    pub fn write(self: Flat, jw: anytype) !void {
        try jw.beginObject();
        try jw.objectField("aggregate");
        try jw.write(true);
        try jw.objectField("nodes");
        try jw.beginArray();
        for (self.recs) |r| try self.writeNode(r, jw);
        try jw.endArray();
        try jw.objectField("calls");
        try jw.beginArray();
        for (self.query.calls, self.call_roots) |call, roots| {
            try jw.beginObject();
            try jw.objectField("func");
            try jw.write(@tagName(call.func));
            try jw.objectField("arg");
            try writeId(jw, roots[0]);
            try jw.objectField("where");
            try writeId(jw, roots[1]);
            try jw.objectField("alias");
            try jw.write(call.alias);
            try jw.objectField("default_name");
            try jw.write(call.default_name);
            try jw.objectField("state");
            try jw.write(call.state);
            try jw.objectField("boolean_only");
            try jw.write(call.boolean_only);
            try jw.objectField("sql_temporals");
            try jw.write(call.sql_temporals);
            try jw.objectField("arg2");
            try writeId(jw, roots[2]);
            try jw.endObject();
        }
        try jw.endArray();
        try jw.objectField("keys");
        if (self.query.keys) |keys| {
            try jw.beginArray();
            for (keys, self.key_roots) |key, root| {
                try jw.beginObject();
                try jw.objectField("expr");
                try writeId(jw, root);
                try jw.objectField("alias");
                try jw.write(key.alias);
                try jw.objectField("display");
                try jw.write(key.display);
                try jw.endObject();
            }
            try jw.endArray();
        } else try jw.write(null);
        try jw.objectField("filter");
        try writeId(jw, self.filter_root);
        if (self.query.join) |join| {
            try jw.objectField("join");
            try jw.write(join);
        }
        try jw.endObject();
    }

    fn writeId(jw: anytype, id: u32) !void {
        if (id == none) try jw.write(null) else try jw.write(id);
    }

    fn writeNode(self: Flat, r: Rec, jw: anytype) !void {
        const kids = self.kids[r.kids..][0..r.n];
        try jw.beginArray();
        switch (r.src) {
            .expr => |e| switch (e.*) {
                .number => |x| {
                    try jw.write("num");
                    try jw.write(x.token);
                    try jw.write(x.floating);
                },
                .string => |s| {
                    try jw.write("str");
                    try jw.write(s);
                },
                .column => |s| {
                    try jw.write("col");
                    try jw.write(s);
                },
                .bool_ => |v| {
                    try jw.write("lbool");
                    try jw.write(v);
                },
                .null_ => try jw.write("lnull"),
                .negate => {
                    try jw.write("neg");
                    try writeId(jw, kids[0]);
                },
                .plus => {
                    try jw.write("pos");
                    try writeId(jw, kids[0]);
                },
                .binary => |b| {
                    try jw.write("bin");
                    try jw.write(@tagName(b.op));
                    try writeId(jw, kids[0]);
                    try writeId(jw, kids[1]);
                },
                .call => |c| {
                    try jw.write("call");
                    try jw.write(c.name);
                    try jw.beginArray();
                    for (kids) |k| try writeId(jw, k);
                    try jw.endArray();
                },
                .case_ => |c| {
                    try jw.write("case");
                    try jw.beginArray();
                    for (0..c.whens.len) |k| {
                        try jw.beginArray();
                        try writeId(jw, kids[2 * k]);
                        try writeId(jw, kids[2 * k + 1]);
                        try jw.endArray();
                    }
                    try jw.endArray();
                    try writeId(jw, kids[2 * c.whens.len]);
                },
                .cast_text => {
                    try jw.write("cast");
                    try writeId(jw, kids[0]);
                },
            },
            .pred => |p| switch (p.*) {
                .and_, .or_ => {
                    const name: []const u8 = if (p.* == .and_) "and" else "or";
                    try jw.write(name);
                    try jw.beginArray();
                    for (kids) |k| try writeId(jw, k);
                    try jw.endArray();
                },
                .not_ => {
                    try jw.write("not");
                    try writeId(jw, kids[0]);
                },
                .comparison => |x| {
                    try jw.write("cmp");
                    try jw.write(x.operand.column);
                    try jw.write(x.operand.make_date);
                    try jw.write(@tagName(x.op));
                    try jw.write(x.value);
                },
                .null_check => |x| {
                    try jw.write("null");
                    try jw.write(x.column);
                    try jw.write(x.is_not);
                },
                .like => |x| {
                    try jw.write("like");
                    try jw.write(x.column);
                    try jw.write(x.pattern);
                    try jw.write(x.negate);
                    try jw.write(x.fold);
                },
                .in_list => |x| {
                    try jw.write("in");
                    try jw.write(x.operand.column);
                    try jw.write(x.operand.make_date);
                    try jw.write(x.values);
                    try jw.write(x.negate);
                },
                .between => |x| {
                    try jw.write("between");
                    try jw.write(x.operand.column);
                    try jw.write(x.operand.make_date);
                    try jw.write(x.low);
                    try jw.write(x.high);
                    try jw.write(x.negate);
                },
                .boolean => |s| {
                    try jw.write("bool");
                    try jw.write(s);
                },
                .expr_compare => |x| {
                    try jw.write("xcmp");
                    try writeId(jw, kids[0]);
                    try jw.write(@tagName(x.op));
                    try writeId(jw, kids[1]);
                },
                .expr_like => |x| {
                    try jw.write("xlike");
                    try writeId(jw, kids[0]);
                    try jw.write(x.pattern);
                    try jw.write(x.negate);
                    try jw.write(x.fold);
                },
                .expr_in => |x| {
                    try jw.write("xin");
                    try writeId(jw, kids[0]);
                    try jw.beginArray();
                    for (kids[1..]) |k| try writeId(jw, k);
                    try jw.endArray();
                    try jw.write(x.negate);
                },
                .expr_null_check => |x| {
                    try jw.write("xnull");
                    try writeId(jw, kids[0]);
                    try jw.write(x.is_not);
                },
            },
        }
        try jw.endArray();
    }
};

const Builder = struct {
    a: A,
    recs: std.ArrayList(Rec) = .empty,
    kids: std.ArrayList(u32) = .empty,
    stack: std.ArrayList(Frame) = .empty,
    /// The finished operands of the nodes on the stack, innermost last: a frame owns `pending[base..]`.
    pending: std.ArrayList(u32) = .empty,

    const Frame = struct { src: Src, next: usize, base: usize };

    /// Add the tree under `src` in post order, with an explicit stack, and return its root's id.
    fn root(b: *Builder, src: Src) A.Error!u32 {
        try b.push(src);
        var result: u32 = none;
        while (b.stack.items.len > 0) {
            const top = &b.stack.items[b.stack.items.len - 1];
            if (top.next < slotCount(top.src)) {
                const child = slotAt(top.src, top.next);
                top.next += 1;
                if (child) |c| try b.push(c) else try b.pending.append(b.a, none);
                continue;
            }
            const frame = b.stack.pop().?;
            const id = try b.finish(frame);
            if (b.stack.items.len == 0) result = id else try b.pending.append(b.a, id);
        }
        return result;
    }

    fn push(b: *Builder, src: Src) A.Error!void {
        try b.stack.append(b.a, .{ .src = src, .next = 0, .base = b.pending.items.len });
    }

    fn finish(b: *Builder, f: Frame) A.Error!u32 {
        const operands = b.pending.items[f.base..];
        const id = std.math.cast(u32, b.recs.items.len) orelse return error.OutOfMemory;
        if (id == none - 1) return error.OutOfMemory;
        const at = std.math.cast(u32, b.kids.items.len) orelse return error.OutOfMemory;
        try b.kids.appendSlice(b.a, operands);
        try b.recs.append(b.a, .{ .src = f.src, .kids = at, .n = @intCast(operands.len) });
        b.pending.shrinkRetainingCapacity(f.base);
        return id;
    }
};

/// The plan's expressions and predicates as a flat list, roots in order: each aggregate's argument, FILTER and second
/// argument, then the keys, then the WHERE. A shared pointer is walked once per use, as version 1 writes it.
pub fn flatten(a: A, query: *const syntax.Query) A.Error!Flat {
    var b: Builder = .{ .a = a };
    const call_roots = try a.alloc([3]u32, query.calls.len);
    for (query.calls, call_roots) |*call, *roots| {
        roots[0] = if (call.arg) |*e| try b.root(.{ .expr = e }) else none;
        roots[1] = if (call.where) |*p| try b.root(.{ .pred = p }) else none;
        roots[2] = if (call.arg2) |*e| try b.root(.{ .expr = e }) else none;
    }
    const key_roots = try a.alloc(u32, if (query.keys) |k| k.len else 0);
    if (query.keys) |keys| for (keys, key_roots) |*key, *r| {
        r.* = try b.root(.{ .expr = &key.expr });
    };
    const filter_root = if (query.filter) |*p| try b.root(.{ .pred = p }) else none;
    return .{
        .query = query,
        .recs = b.recs.items,
        .kids = b.kids.items,
        .call_roots = call_roots,
        .key_roots = key_roots,
        .filter_root = filter_root,
    };
}

// ---------------------------------------------------------------------------------------------------------------------
// Decoding

const Slot = union(enum) { expr: syntax.Expr, pred: syntax.Predicate };

const plan_members = [_][]const u8{ "aggregate", "nodes", "calls", "keys", "filter", "join" };
const call_members = [_][]const u8{
    "func",
    "arg",
    "where",
    "alias",
    "default_name",
    "state",
    "boolean_only",
    "sql_temporals",
    "arg2",
};
const key_members = [_][]const u8{ "expr", "alias", "display" };

fn invalid() error{InvalidBoundPlan} {
    return error.InvalidBoundPlan;
}

/// The operators a binary node has: the seven a frontend writes. `ast.Op` also holds `neg`, the binder's own form of
/// unary negation (`bindNegate`), which the wire says with its `neg` tag and a binary node must not.
fn binaryOp(name: []const u8) ?ast.Op {
    const op = std.meta.stringToEnum(ast.Op, name) orelse return null;
    return if (op == .neg) null else op;
}

/// Whether `v`, a container at nesting `level` (the plan object is 1), keeps every container below within `max`.
/// Returns once past `max`, so it recurses at most `max` deep whatever `v` is.
fn fits(v: V, level: u32, max: u32) bool {
    switch (v) {
        .array => |array| {
            if (level > max) return false;
            for (array.items) |item| if (!fits(item, level + 1, max)) return false;
        },
        .object => |object| {
            if (level > max) return false;
            for (object.values()) |item| if (!fits(item, level + 1, max)) return false;
        },
        else => {},
    }
    return true;
}

fn str(v: V) Error![]const u8 {
    return if (v == .string) v.string else invalid();
}

fn flag(v: V) Error!bool {
    return if (v == .bool) v.bool else invalid();
}

fn listOf(v: V) Error![]const V {
    return if (v == .array) v.array.items else invalid();
}

/// A non-negative index. A coordinator reads numbers as text (`parse_numbers = false`), a worker as integers.
fn uint(v: V) Error!u32 {
    return switch (v) {
        .integer => |n| std.math.cast(u32, n) orelse invalid(),
        .number_string => |s| std.fmt.parseInt(u32, s, 10) catch invalid(),
        else => invalid(),
    };
}

fn onlyMembers(object: std.json.ObjectMap, comptime allowed: []const []const u8) Error!void {
    for (object.keys()) |key| {
        for (allowed) |name| {
            if (std.mem.eql(u8, key, name)) break;
        } else return invalid();
    }
}

const Decoder = struct {
    arena: A,
    slots: []Slot,
    used: []bool,

    /// Operand `v` of the node at `at`: an earlier node of lane `want` that nothing used yet.
    fn take(d: *Decoder, v: V, at: usize, comptime want: std.meta.Tag(Slot)) Error!usize {
        const i = try uint(v);
        if (i >= at) return invalid();
        if (std.meta.activeTag(d.slots[i]) != want) return invalid();
        if (d.used[i]) return invalid();
        d.used[i] = true;
        return i;
    }

    fn expr(d: *Decoder, v: V, at: usize) Error!*const syntax.Expr {
        return &d.slots[try d.take(v, at, .expr)].expr;
    }

    fn pred(d: *Decoder, v: V, at: usize) Error!*const syntax.Predicate {
        return &d.slots[try d.take(v, at, .pred)].pred;
    }

    fn optExpr(d: *Decoder, v: V, at: usize) Error!?*const syntax.Expr {
        return if (v == .null) null else try d.expr(v, at);
    }

    fn node(d: *Decoder, v: V, at: usize) Error!Slot {
        const fields = try listOf(v);
        if (fields.len == 0) return invalid();
        const tag = std.meta.stringToEnum(Tag, try str(fields[0])) orelse return invalid();
        var c: Cursor = .{ .fields = fields[1..] };
        const slot: Slot = switch (tag) {
            .num => blk: {
                const token = try str(try c.next());
                break :blk .{ .expr = .{ .number = .{ .token = token, .floating = try flag(try c.next()) } } };
            },
            .str => .{ .expr = .{ .string = try str(try c.next()) } },
            .col => .{ .expr = .{ .column = try str(try c.next()) } },
            .lbool => .{ .expr = .{ .bool_ = try flag(try c.next()) } },
            .lnull => .{ .expr = .null_ },
            .neg => .{ .expr = .{ .negate = try d.expr(try c.next(), at) } },
            .pos => .{ .expr = .{ .plus = try d.expr(try c.next(), at) } },
            .bin => blk: {
                const op = binaryOp(try str(try c.next())) orelse return invalid();
                const left = try d.expr(try c.next(), at);
                const right = try d.expr(try c.next(), at);
                break :blk .{ .expr = .{ .binary = .{ .op = op, .left = left, .right = right } } };
            },
            .call => blk: {
                const name = try str(try c.next());
                const operands = try listOf(try c.next());
                const args = try d.arena.alloc(*const syntax.Expr, operands.len);
                for (operands, args) |operand, *arg| arg.* = try d.expr(operand, at);
                break :blk .{ .expr = .{ .call = .{ .name = name, .args = args } } };
            },
            .case => blk: {
                const arms = try listOf(try c.next());
                const whens = try d.arena.alloc(syntax.Expr.When, arms.len);
                for (arms, whens) |arm, *when| {
                    const pair = try listOf(arm);
                    if (pair.len != 2) return invalid();
                    when.cond = (try d.pred(pair[0], at)).*;
                    when.then = try d.optExpr(pair[1], at);
                }
                break :blk .{ .expr = .{ .case_ = .{ .whens = whens, .else_ = try d.optExpr(try c.next(), at) } } };
            },
            .cast => .{ .expr = .{ .cast_text = try d.expr(try c.next(), at) } },
            .@"and", .@"or" => blk: {
                const operands = try listOf(try c.next());
                const list = try d.arena.alloc(syntax.Predicate, operands.len);
                for (operands, list) |operand, *p| p.* = (try d.pred(operand, at)).*;
                break :blk .{ .pred = if (tag == .@"and") .{ .and_ = list } else .{ .or_ = list } };
            },
            .not => .{ .pred = .{ .not_ = try d.pred(try c.next(), at) } },
            .cmp => blk: {
                const column = try str(try c.next());
                const make_date = try flag(try c.next());
                const op = std.meta.stringToEnum(filter_ast.Operator, try str(try c.next())) orelse return invalid();
                const value = syntax.Literal.decodeJson(try c.next()) orelse return invalid();
                break :blk .{ .pred = .{ .comparison = .{
                    .operand = .{ .column = column, .make_date = make_date },
                    .op = op,
                    .value = value,
                } } };
            },
            .null => blk: {
                const column = try str(try c.next());
                break :blk .{ .pred = .{ .null_check = .{ .column = column, .is_not = try flag(try c.next()) } } };
            },
            .like => blk: {
                const column = try str(try c.next());
                const pattern = syntax.Literal.decodeJson(try c.next()) orelse return invalid();
                const negate = try flag(try c.next());
                const fold = try flag(try c.next());
                break :blk .{ .pred = .{ .like = .{
                    .column = column,
                    .pattern = pattern,
                    .negate = negate,
                    .fold = fold,
                } } };
            },
            .in => blk: {
                const column = try str(try c.next());
                const make_date = try flag(try c.next());
                const listed = try listOf(try c.next());
                const values = try d.arena.alloc(syntax.Literal, listed.len);
                for (listed, values) |v1, *out| out.* = syntax.Literal.decodeJson(v1) orelse return invalid();
                break :blk .{ .pred = .{ .in_list = .{
                    .operand = .{ .column = column, .make_date = make_date },
                    .values = values,
                    .negate = try flag(try c.next()),
                } } };
            },
            .between => blk: {
                const column = try str(try c.next());
                const make_date = try flag(try c.next());
                const low = syntax.Literal.decodeJson(try c.next()) orelse return invalid();
                const high = syntax.Literal.decodeJson(try c.next()) orelse return invalid();
                break :blk .{ .pred = .{ .between = .{
                    .operand = .{ .column = column, .make_date = make_date },
                    .low = low,
                    .high = high,
                    .negate = try flag(try c.next()),
                } } };
            },
            .bool => .{ .pred = .{ .boolean = try str(try c.next()) } },
            .xcmp => blk: {
                const left = try d.expr(try c.next(), at);
                const op = std.meta.stringToEnum(filter_ast.Operator, try str(try c.next())) orelse return invalid();
                const right = try d.expr(try c.next(), at);
                break :blk .{ .pred = .{ .expr_compare = .{ .left = left, .op = op, .right = right } } };
            },
            .xlike => blk: {
                const expr_ = try d.expr(try c.next(), at);
                const pattern = syntax.Literal.decodeJson(try c.next()) orelse return invalid();
                const negate = try flag(try c.next());
                const fold = try flag(try c.next());
                break :blk .{ .pred = .{ .expr_like = .{ .expr = expr_, .pattern = pattern, .negate = negate, .fold = fold } } };
            },
            .xin => blk: {
                const expr_ = try d.expr(try c.next(), at);
                const listed = try listOf(try c.next());
                const values = try d.arena.alloc(syntax.Expr, listed.len);
                for (listed, values) |v1, *out| out.* = (try d.expr(v1, at)).*;
                const negate = try flag(try c.next());
                break :blk .{ .pred = .{ .expr_in = .{ .expr = expr_, .values = values, .negate = negate } } };
            },
            .xnull => blk: {
                const expr_ = try d.expr(try c.next(), at);
                break :blk .{ .pred = .{ .expr_null_check = .{ .expr = expr_, .is_not = try flag(try c.next()) } } };
            },
        };
        if (c.i != c.fields.len) return invalid();
        return slot;
    }
};

/// The fields of one node, read in order.
const Cursor = struct {
    fields: []const V,
    i: usize = 0,

    fn next(c: *Cursor) Error!V {
        if (c.i >= c.fields.len) return invalid();
        defer c.i += 1;
        return c.fields[c.i];
    }
};

fn optString(v: ?V) Error!?[]const u8 {
    const x = v orelse return null;
    return if (x == .null) null else try str(x);
}

fn optFlag(v: ?V) Error!bool {
    return if (v) |x| try flag(x) else false;
}

/// A plan of version 2 as the query it stands for, without its `join`, which the caller decodes as version 1 does.
/// Everything but `join` nests at most `Limits.flat_plan_json_depth` containers, or is refused as `PlanTooDeep`. Memory
/// is one slot per node plus one pointer per listed operand, all from lengths the decoded JSON already holds.
pub fn decode(arena: A, value: V) Error!syntax.Query {
    if (value != .object) return invalid();
    const plan = value.object;
    try onlyMembers(plan, &plan_members);
    for (plan.keys(), plan.values()) |key, member| {
        const nested = !std.mem.eql(u8, key, "join");
        if (nested and !fits(member, 2, limits.Limits.flat_plan_json_depth)) return error.PlanTooDeep;
    }
    if (!try flag(plan.get("aggregate") orelse return invalid())) return invalid();
    const nodes = try listOf(plan.get("nodes") orelse return invalid());
    const calls = try listOf(plan.get("calls") orelse return invalid());
    const n = std.math.cast(u32, nodes.len) orelse return invalid();
    if (n == none) return invalid();
    var d: Decoder = .{ .arena = arena, .slots = try arena.alloc(Slot, n), .used = try arena.alloc(bool, n) };
    @memset(d.used, false);
    for (nodes, 0..) |v, i| d.slots[i] = try d.node(v, i);

    const out_calls = try arena.alloc(syntax.Aggregate, calls.len);
    for (calls, out_calls) |v, *out| {
        if (v != .object) return invalid();
        try onlyMembers(v.object, &call_members);
        const o = v.object;
        const name = try str(o.get("func") orelse return invalid());
        const func = std.meta.stringToEnum(agg.AggFunc, name) orelse return invalid();
        const arg = try d.optExpr(o.get("arg") orelse .null, n);
        const where_at = o.get("where") orelse .null;
        const where = if (where_at == .null) null else try d.pred(where_at, n);
        out.* = .{
            .func = func,
            .arg = if (arg) |e| e.* else null,
            .where = if (where) |p| p.* else null,
            .alias = try str(o.get("alias") orelse return invalid()),
            .default_name = try optString(o.get("default_name")),
            .state = try optFlag(o.get("state")),
            .boolean_only = try optFlag(o.get("boolean_only")),
            .sql_temporals = try optFlag(o.get("sql_temporals")),
            .arg2 = if (try d.optExpr(o.get("arg2") orelse .null, n)) |e| e.* else null,
        };
    }

    var keys: ?[]syntax.SelectItem = null;
    if (plan.get("keys")) |v| if (v != .null) {
        const listed = try listOf(v);
        const out = try arena.alloc(syntax.SelectItem, listed.len);
        for (listed, out) |k, *item| {
            if (k != .object) return invalid();
            try onlyMembers(k.object, &key_members);
            item.* = .{
                .expr = (try d.expr(k.object.get("expr") orelse return invalid(), n)).*,
                .alias = try optString(k.object.get("alias")),
                .display = (try optString(k.object.get("display"))) orelse "",
            };
        }
        keys = out;
    };
    var filter: ?syntax.Predicate = null;
    if (plan.get("filter")) |v| if (v != .null) {
        filter = (try d.pred(v, n)).*;
    };
    // A node nothing uses is not one version 1 can say, and a plan has one reading.
    for (d.used) |u| if (!u) return invalid();
    return .{ .aggregate = true, .calls = out_calls, .keys = keys, .filter = filter };
}

// ---------------------------------------------------------------------------------------------------------------------
// Tests

const testing = std.testing;

fn col(name: []const u8) syntax.Expr {
    return .{ .column = name };
}

/// `x + 1 + 1 + ... + 1`, left deep: `links` additions, built iteratively.
fn chain(a: A, links: usize) !*const syntax.Expr {
    const one = try a.create(syntax.Expr);
    one.* = .{ .number = .{ .token = "1", .floating = false } };
    var at = try a.create(syntax.Expr);
    at.* = col("x");
    for (0..links) |_| {
        const next = try a.create(syntax.Expr);
        next.* = .{ .binary = .{ .op = .add, .left = at, .right = one } };
        at = next;
    }
    return at;
}

fn encodeText(a: A, query: *const syntax.Query) ![]u8 {
    const flat = try flatten(a, query);
    var out: std.Io.Writer.Allocating = .init(a);
    var jw: std.json.Stringify = .{ .writer = &out.writer };
    try flat.write(&jw);
    return out.toOwnedSlice();
}

fn roundTrip(a: A, query: *const syntax.Query) !syntax.Query {
    const text = try encodeText(a, query);
    const value = try std.json.parseFromSliceLeaky(V, a, text, .{});
    return decode(a, value);
}

/// Both queries' version 1 JSON is the same text: the structural comparison, with no `eql` of its own to get wrong.
fn expectSame(a: A, want: syntax.Query, got: syntax.Query) !void {
    try testing.expectEqualStrings(try std.json.Stringify.valueAlloc(a, want, .{}), try std.json.Stringify.valueAlloc(a, got, .{}));
}

test "plan_flat: every node kind survives a round trip, roots in order" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const x = col("x");
    const one: syntax.Expr = .{ .number = .{ .token = "1.5", .floating = true } };
    const s: syntax.Expr = .{ .string = "it's \"quoted\"\n" };
    const sum: syntax.Expr = .{ .binary = .{ .op = .mul, .left = &x, .right = &one } };
    const pos: syntax.Expr = .{ .plus = &sum };
    const neg: syntax.Expr = .{ .negate = &pos };
    const text: syntax.Expr = .{ .cast_text = &neg };
    const call: syntax.Expr = .{ .call = .{ .name = "coalesce", .args = &.{ &text, &s, &x } } };
    const nothing: syntax.Expr = .{ .call = .{ .name = "now", .args = &.{} } };
    const pnot: syntax.Predicate = .{ .null_check = .{ .column = "y", .is_not = true } };
    const case: syntax.Expr = .{ .case_ = .{
        .whens = &.{
            .{ .cond = .{ .comparison = .{ .operand = .{ .column = "d", .make_date = true }, .op = .GtEq, .value = .{ .sql_string = "'2020-01-01'" } } }, .then = &call },
            .{ .cond = .{ .not_ = &pnot }, .then = null },
            .{ .cond = .{ .boolean = "true" }, .then = &nothing },
        },
        .else_ = &sum,
    } };
    const filter: syntax.Predicate = .{ .and_ = &.{
        .{ .like = .{ .column = "s", .pattern = .{ .flag = "a%" }, .negate = true, .fold = true } },
        .{ .or_ = &.{
            .{ .in_list = .{ .operand = .{ .column = "k" }, .values = &.{ .{ .sql_int = "1" }, .{ .sql_string = "'two'" }, .sql_null }, .negate = false } },
            .{ .between = .{ .operand = .{ .column = "k", .make_date = true }, .low = .{ .flag = "1" }, .high = .{ .sql_number = "9.5" }, .negate = true } },
            .{ .expr_compare = .{ .left = &sum, .op = .Lt, .right = &case } },
            .{ .expr_like = .{ .expr = &text, .pattern = .{ .sql_string = "'%news%'" }, .negate = false, .fold = true } },
            .{ .expr_in = .{ .expr = &sum, .values = &.{ one, s, .null_ }, .negate = true } },
            .{ .expr_null_check = .{ .expr = &case, .is_not = true } },
        } },
        .{ .or_ = &.{} },
    } };
    const query: syntax.Query = .{
        .aggregate = true,
        .calls = &.{
            .{ .func = .sum, .arg = case, .where = filter, .alias = "_a0", .default_name = "sum(x)", .state = true, .boolean_only = true, .sql_temporals = true, .arg2 = x },
            .{ .func = .count, .arg = null, .where = null, .alias = "_a1", .default_name = null },
        },
        .keys = &.{ .{ .expr = call, .alias = "_g0", .display = "k" }, .{ .expr = x } },
        .filter = .{ .not_ = &filter },
    };
    const back = try roundTrip(a, &query);
    try expectSame(a, query, back);
    try testing.expectEqual(@as(usize, 2), back.calls.len);
    try testing.expectEqualStrings("_a1", back.calls[1].alias);
    try testing.expectEqualStrings("_g0", back.keys.?[0].alias.?);
    try testing.expectEqualStrings("", back.keys.?[1].display);
}

test "plan_flat: an empty query and a query with only a WHERE round trip" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const empty: syntax.Query = .{ .aggregate = true };
    try expectSame(a, empty, try roundTrip(a, &empty));
    const where: syntax.Query = .{ .aggregate = true, .filter = .{ .boolean = "false" } };
    try expectSame(a, where, try roundTrip(a, &where));
}

test "plan_flat: a chain longer than any stack encodes and decodes with no recursion over it" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // The tree is built, walked and written here only by loops. 100,000 links would overflow a recursive walker many
    // times over; the JSON the decoder reads nests five containers however long the chain is.
    const links = 100_000;
    const query: syntax.Query = .{ .aggregate = true, .calls = &.{.{ .func = .sum, .arg = (try chain(a, links)).*, .where = null, .alias = "_a0", .default_name = null }} };
    const text = try encodeText(a, &query);
    const value = try std.json.parseFromSliceLeaky(V, a, text, .{});
    const back = try decode(a, value);
    // Walk both chains by loop and compare their lengths and leaves.
    var at: *const syntax.Expr = &back.calls[0].arg.?;
    var n: usize = 0;
    while (at.* == .binary) : (at = at.binary.left) n += 1;
    try testing.expectEqual(links, n);
    try testing.expectEqualStrings("x", at.column);
    const flat = try flatten(a, &query);
    try testing.expect(!fitsV1(try v1Nesting(a, &query), envelope));
    try testing.expectEqual(@as(usize, 2 * links + 1), flat.recs.len);
}

/// The containers the text nests, by a scan that is not the model.
fn containerDepth(text: []const u8) u32 {
    var depth: u32 = 0;
    var deepest: u32 = 0;
    var quoted = false;
    var escaped = false;
    for (text) |ch| {
        if (quoted) {
            if (escaped) escaped = false else if (ch == '\\') escaped = true else if (ch == '"') quoted = false;
            continue;
        }
        switch (ch) {
            '"' => quoted = true,
            '{', '[' => {
                depth += 1;
                deepest = @max(deepest, depth);
            },
            '}', ']' => depth -= 1,
            else => {},
        }
    }
    return deepest;
}

/// How deep a version 1 receiver reads the value: the plan at depth 0, scalars counted (`fanout_plan.checkDepth`).
fn valueDepth(v: V, depth: u32) u32 {
    var deepest = depth;
    switch (v) {
        .array => |array| for (array.items) |item| {
            deepest = @max(deepest, valueDepth(item, depth + 1));
        },
        .object => |object| for (object.values()) |item| {
            deepest = @max(deepest, valueDepth(item, depth + 1));
        },
        else => {},
    }
    return deepest;
}

test "plan_flat: the version 1 depth is what std.json writes, the join included" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const x = col("x");
    const one: syntax.Expr = .{ .number = .{ .token = "1", .floating = false } };
    const p: syntax.Predicate = .{ .comparison = .{ .operand = .{ .column = "x" }, .op = .Eq, .value = .{ .flag = "1" } } };
    const neg: syntax.Expr = .{ .negate = &x };
    const bin: syntax.Expr = .{ .binary = .{ .op = .add, .left = &neg, .right = &one } };
    const call: syntax.Expr = .{ .call = .{ .name = "f", .args = &.{ &bin, &x } } };
    const cast: syntax.Expr = .{ .cast_text = &call };
    const case: syntax.Expr = .{ .case_ = .{ .whens = &.{.{ .cond = p, .then = &cast }}, .else_ = &bin } };
    const case_else: syntax.Expr = .{ .case_ = .{ .whens = &.{}, .else_ = &cast } };
    const inner: syntax.Predicate = .{ .expr_compare = .{ .left = &case, .op = .Lt, .right = &case_else } };
    const pn: syntax.Predicate = .{ .not_ = &inner };
    const list: syntax.Predicate = .{ .and_ = &.{ pn, p, .{ .or_ = &.{pn} } } };
    // A join whose builds nest through `semis` and `dims`, with predicates inside them.
    const customer: syntax.Build = .{ .path = "c.parquet", .key = "k", .filter = list };
    const leaf: syntax.Build = .{ .path = "d.parquet", .key = "k", .filter = p };
    const mid: syntax.Build = .{ .path = "m.parquet", .key = "k", .semis = &.{.{ .fk = "a", .build = customer }}, .dims = &.{.{ .fk = "b", .build = leaf }} };
    const join: syntax.Join = .{
        .kind = .inner,
        .fk = "fk",
        .build = .{ .path = "o.parquet", .key = "k", .semis = &.{.{ .fk = "c", .build = mid }}, .dims = &.{.{ .fk = "d", .build = leaf }} },
        .semis = &.{.{ .fk = "e", .build = customer }},
        .dims = &.{.{ .fk = "f", .build = mid }},
    };
    const bare_join: syntax.Join = .{ .kind = .semi, .fk = "fk", .build = .{ .path = "o.parquet", .key = "k" } };
    const shapes = [_]syntax.Query{
        .{ .aggregate = true },
        .{ .aggregate = true, .calls = &.{.{ .func = .sum, .arg = x, .where = null, .alias = "a", .default_name = null }} },
        .{ .aggregate = true, .calls = &.{.{ .func = .sum, .arg = one, .where = null, .alias = "a", .default_name = null }} },
        .{ .aggregate = true, .calls = &.{.{ .func = .sum, .arg = .{ .string = "s" }, .where = null, .alias = "a", .default_name = null }} },
        .{ .aggregate = true, .calls = &.{.{ .func = .sum, .arg = call, .where = list, .alias = "a", .default_name = null, .arg2 = case }} },
        .{ .aggregate = true, .keys = &.{.{ .expr = case_else }} },
        .{ .aggregate = true, .filter = list },
        .{ .aggregate = true, .filter = .{ .in_list = .{ .operand = .{ .column = "x" }, .values = &.{.{ .flag = "1" }}, .negate = false } } },
        .{ .aggregate = true, .join = bare_join },
        .{ .aggregate = true, .join = join },
        .{ .aggregate = true, .join = join, .filter = list, .calls = &.{.{ .func = .sum, .arg = call, .where = null, .alias = "a", .default_name = null }} },
    };
    for (&shapes) |*q| {
        const text = try std.json.Stringify.valueAlloc(a, q.*, .{});
        const n = try v1Nesting(a, q);
        try testing.expectEqual(containerDepth(text), n);
        // The writer that has no limit on nesting writes std's text, byte for byte.
        var deep: std.Io.Writer.Allocating = .init(a);
        try writeDeep(&deep.writer, q.*);
        try testing.expectEqualStrings(text, deep.written());
        // A receiver counts scalars: the deepest value is the container nesting, or one less where the deepest container is
        // empty (`[]`), which holds nothing a level below it.
        const depth = valueDepth(try std.json.parseFromSliceLeaky(V, a, text, .{}), 0);
        try testing.expect(depth == n or depth + 1 == n);
    }
    // The join is counted, not only the expressions: it is the deepest part of the last shape, and of the one before.
    try testing.expect((try v1Nesting(a, &shapes[9])) > (try v1Nesting(a, &shapes[0])) + 4);
    try testing.expectEqual(1 + try joinLevels(a, &join), try v1Nesting(a, &shapes[9]));
}

test "plan_flat: version 1 is carried where a receiver reads it and a writer holds it, a join counted, a digest not enveloped" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // A binary adds two containers a level, so a chain of `links` is `2 * links + 5` deep.
    for ([_]struct { links: usize, nesting: u32, enveloped: bool, standalone: bool }{
        .{ .links = 20, .nesting = 45, .enveloped = true, .standalone = true },
        .{ .links = 125, .nesting = 255, .enveloped = true, .standalone = true },
        .{ .links = 126, .nesting = 257, .enveloped = false, .standalone = false },
    }) |t| {
        const query: syntax.Query = .{ .aggregate = true, .calls = &.{.{ .func = .sum, .arg = (try chain(a, t.links)).*, .where = null, .alias = "a", .default_name = null }} };
        try testing.expectEqual(t.nesting, try v1Nesting(a, &query));
        try testing.expectEqual(t.enveloped, fitsV1(t.nesting, envelope));
        try testing.expectEqual(t.standalone, fitsV1(t.nesting, standalone));
    }
    // The immediate boundaries: a response holds the plan in an envelope, so 255; a digest hashes the plan alone, so 256.
    try testing.expect(fitsV1(255, envelope) and !fitsV1(256, envelope));
    try testing.expect(fitsV1(256, standalone) and !fitsV1(257, standalone));
    try testing.expect(fitsV1(1, envelope) and fitsV1(1, standalone));
    // The writer's room is the tighter bound, so the receiver's (304) never decides: were that to change, the receiver's
    // own bound is what `fitsV1` applies first, and it is the plan's containers, not one more.
    comptime std.debug.assert(stringify_depth <= limits.default.planJsonDepth());
    try testing.expect(!fitsV1(limits.default.planJsonDepth() + 1, standalone) and !fitsV1(limits.default.planJsonDepth(), standalone));
    // Version 2 is the constant outside its join, and a join is written and read as version 1 writes and reads one.
    const x = col("x");
    const plain: syntax.Query = .{ .aggregate = true, .calls = &.{.{ .func = .sum, .arg = x, .where = null, .alias = "a", .default_name = null }} };
    try testing.expectEqual(limits.Limits.flat_plan_json_depth, try v2Nesting(a, &plain));
    try testing.expect(try fitsV2(a, &plain, envelope));
    // A join nested past the writer, through filters that nest: neither version carries it, and a version 1 plan whose
    // expressions are shallow is counted by its join.
    // 300 NOTs nested in a build's filter: the join alone nests past what a writer holds.
    var chain_nots: [301]syntax.Predicate = undefined;
    chain_nots[0] = .{ .boolean = "true" };
    for (chain_nots[1..], 0..) |*n, i| n.* = .{ .not_ = &chain_nots[i] };
    const wide: syntax.Join = .{ .kind = .inner, .fk = "fk", .build = .{ .path = "o.parquet", .key = "k", .filter = chain_nots[300] } };
    const joined: syntax.Query = .{ .aggregate = true, .join = wide };
    try testing.expect((try v1Nesting(a, &joined)) > 300);
    try testing.expect(fitsV1(try v1Nesting(a, &joined), envelope) == false);
    try testing.expect(!(try fitsV2(a, &joined, envelope)));
    const narrow: syntax.Join = .{ .kind = .inner, .fk = "fk", .build = .{ .path = "o.parquet", .key = "k", .filter = chain_nots[20] } };
    const shallow: syntax.Query = .{ .aggregate = true, .join = narrow };
    try testing.expect(fitsV1(try v1Nesting(a, &shallow), envelope) and try fitsV2(a, &shallow, envelope));
}

fn parse(a: A, text: []const u8) !V {
    return std.json.parseFromSliceLeaky(V, a, text, .{});
}

fn expectRefused(want: anyerror, text: []const u8) !void {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    try testing.expectError(want, decode(a, try parse(a, text)));
}

const head = "{\"aggregate\":true,";

test "plan_flat: operands must be earlier nodes of the right lane, used once" {
    // The reference plan these are cut from: x + 1 as the argument of sum.
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    _ = try decode(a, try parse(a, head ++ "\"nodes\":[[\"col\",\"x\"],[\"num\",\"1\",false],[\"bin\",\"add\",0,1]],\"calls\":[{\"func\":\"sum\",\"arg\":2,\"alias\":\"a\"}]}"));
    const calls = ",\"calls\":[{\"func\":\"sum\",\"arg\":2,\"alias\":\"a\"}]}";
    const bad = [_][]const u8{
        // An operand that is its own node, a later one, a negative or a huge one, a float, or text.
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"num\",\"1\",false],[\"bin\",\"add\",0,2]]" ++ calls,
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"num\",\"1\",false],[\"bin\",\"add\",0,3]]" ++ calls,
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"num\",\"1\",false],[\"bin\",\"add\",-1,1]]" ++ calls,
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"num\",\"1\",false],[\"bin\",\"add\",0,4294967295]]" ++ calls,
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"num\",\"1\",false],[\"bin\",\"add\",0,18446744073709551616]]" ++ calls,
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"num\",\"1\",false],[\"bin\",\"add\",0,1.0]]" ++ calls,
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"num\",\"1\",false],[\"bin\",\"add\",0,\"1\"]]" ++ calls,
        // A predicate where an expression goes, and the reverse.
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"bool\",\"true\"],[\"bin\",\"add\",0,1]]" ++ calls,
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"num\",\"1\",false],[\"not\",1]]" ++ calls,
        // A node used twice, and a node nothing uses.
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"bin\",\"add\",0,0]]" ++ ",\"calls\":[{\"func\":\"sum\",\"arg\":1,\"alias\":\"a\"}]}",
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"num\",\"1\",false],[\"bin\",\"add\",0,1],[\"col\",\"dead\"]]" ++ calls,
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"num\",\"1\",false],[\"bin\",\"add\",0,1]],\"calls\":[{\"func\":\"sum\",\"arg\":2,\"where\":2,\"alias\":\"a\"}]}",
        // A root that names a node twice, or a missing one.
        head ++ "\"nodes\":[[\"col\",\"x\"]],\"calls\":[{\"func\":\"sum\",\"arg\":0,\"arg2\":0,\"alias\":\"a\"}]}",
        // A node an operand uses and a root names too, in each pairing of operand and root, and two roots of different kinds.
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"neg\",0]],\"calls\":[{\"func\":\"sum\",\"arg\":1,\"arg2\":0,\"alias\":\"a\"}]}",
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"neg\",0]],\"calls\":[{\"func\":\"sum\",\"arg\":1,\"alias\":\"a\"}],\"keys\":[{\"expr\":0}]}",
        head ++ "\"nodes\":[[\"bool\",\"t\"],[\"not\",0]],\"calls\":[{\"func\":\"sum\",\"arg\":null,\"where\":1,\"alias\":\"a\"}],\"filter\":0}",
        head ++ "\"nodes\":[[\"bool\",\"t\"]],\"calls\":[{\"func\":\"sum\",\"where\":0,\"alias\":\"a\"}],\"filter\":0}",
        head ++ "\"nodes\":[[\"col\",\"x\"]],\"calls\":[{\"func\":\"sum\",\"arg\":0,\"alias\":\"a\"}],\"keys\":[{\"expr\":0}]}",
        head ++ "\"nodes\":[[\"col\",\"x\"],[\"col\",\"y\"],[\"call\",\"f\",[0,1]]],\"calls\":[{\"func\":\"sum\",\"arg\":2,\"arg2\":1,\"alias\":\"a\"}]}",
        head ++ "\"nodes\":[[\"col\",\"x\"]],\"calls\":[{\"func\":\"sum\",\"arg\":1,\"alias\":\"a\"}]}",
        head ++ "\"nodes\":[],\"calls\":[],\"filter\":0}",
        head ++ "\"nodes\":[[\"col\",\"x\"]],\"calls\":[],\"keys\":[{\"expr\":0},{\"expr\":0}]}",
    };
    for (bad) |text| try expectRefused(error.InvalidBoundPlan, text);
}

/// A plan whose only defect is `nodes`: the node at `root` is an aggregate argument (`expr`) or the WHERE (`pred`).
fn expectDefect(lane: enum { expr, pred }, nodes: []const u8, root: u32, want: anyerror) !void {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const text = switch (lane) {
        .expr => try std.fmt.allocPrint(a, "{s}\"nodes\":{s},\"calls\":[{{\"func\":\"sum\",\"arg\":{d},\"alias\":\"a\"}}]}}", .{ head, nodes, root }),
        .pred => try std.fmt.allocPrint(a, "{s}\"nodes\":{s},\"calls\":[],\"filter\":{d}}}", .{ head, nodes, root }),
    };
    try testing.expectError(want, decode(a, try parse(a, text)));
}

test "plan_flat: each node kind is refused for each way its fields can be wrong" {
    const x = "[\"col\",\"x\"]";
    const expr_defects = [_]struct { []const u8, u32 }{
        .{ "[[\"col\"]]", 0 }, // a field missing
        .{ "[[\"col\",\"x\",\"y\"]]", 0 }, // a field too many
        .{ "[[\"col\",1]]", 0 }, // a field of the wrong type
        .{ "[[\"str\",null]]", 0 },
        .{ "[[\"num\",\"1\"]]", 0 },
        .{ "[[\"num\",\"1\",\"false\"]]", 0 },
        .{ "[[\"num\",1,false]]", 0 },
        .{ "[1]", 0 }, // a node that is no array, an empty one, an unknown tag, a tag that is no text
        .{ "[[]]", 0 },
        .{ "[[\"nonesuch\"]]", 0 },
        .{ "[[7]]", 0 },
        .{ "[" ++ x ++ ",[\"neg\"]]", 1 },
        .{ "[" ++ x ++ ",[\"neg\",0,0]]", 1 },
        .{ "[" ++ x ++ ",[\"cast\",null]]", 1 }, // an operand that is absent
        .{ "[" ++ x ++ ",[\"col\",\"y\"],[\"bin\",\"nonesuch\",0,1]]", 2 },
        .{ "[" ++ x ++ ",[\"col\",\"y\"],[\"bin\",7,0,1]]", 2 },
        .{ "[" ++ x ++ ",[\"col\",\"y\"],[\"bin\",\"add\",0]]", 2 },
        .{ "[" ++ x ++ ",[\"call\",\"f\",7]]", 1 },
        .{ "[" ++ x ++ ",[\"call\",\"f\",[null]]]", 1 },
        .{ "[" ++ x ++ ",[\"call\",\"f\",[0],1]]", 1 },
        .{ "[[\"bool\",\"t\"]," ++ x ++ ",[\"case\",[[0]],null]]", 2 },
        .{ "[[\"bool\",\"t\"]," ++ x ++ ",[\"case\",[[0,1,1]],null]]", 2 },
        .{ "[[\"bool\",\"t\"]," ++ x ++ ",[\"case\",[[1,1]],null]]", 2 },
        .{ "[[\"bool\",\"t\"]," ++ x ++ ",[\"case\",[[0,1]]]]", 2 },
        .{ "[[\"bool\",\"t\"]," ++ x ++ ",[\"case\",[[0,1]],null,null]]", 2 },
        .{ "[[\"bool\",\"t\"]," ++ x ++ ",[\"case\",{},null]]", 2 },
    };
    for (expr_defects) |d| try expectDefect(.expr, d[0], d[1], error.InvalidBoundPlan);
    const pred_defects = [_]struct { []const u8, u32 }{
        .{ "[[\"cmp\",\"x\",false,\"Nonesuch\",\"1\"]]", 0 },
        .{ "[[\"cmp\",\"x\",\"false\",\"Eq\",\"1\"]]", 0 },
        .{ "[[\"cmp\",\"x\",false,\"Eq\"]]", 0 },
        .{ "[[\"null\",\"x\",\"no\"]]", 0 },
        .{ "[[\"null\",\"x\"]]", 0 },
        .{ "[[\"like\",\"x\",\"a\",false]]", 0 },
        .{ "[[\"like\",\"x\",\"a\",false,true,true]]", 0 },
        .{ "[[\"in\",\"x\",false,[1],false]]", 0 },
        .{ "[[\"in\",\"x\",false,\"1\",false]]", 0 },
        .{ "[[\"between\",\"x\",false,\"1\",\"2\"]]", 0 },
        .{ "[[\"bool\",true]]", 0 },
        .{ "[[\"and\",7]]", 0 },
        .{ "[[\"and\",[null]]]", 0 },
        .{ "[[\"or\"]]", 0 },
        .{ "[[\"bool\",\"t\"],[\"not\",0,0]]", 1 },
        .{ "[" ++ x ++ ",[\"col\",\"y\"],[\"xcmp\",0,\"Nonesuch\",1]]", 2 },
        .{ "[" ++ x ++ ",[\"xcmp\",0,\"Eq\"]]", 1 },
    };
    for (pred_defects) |d| try expectDefect(.pred, d[0], d[1], error.InvalidBoundPlan);
}

test "plan_flat: a binary node has the seven operators a frontend writes, and not the binder's own `neg`" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    inline for (.{ "add", "sub", "mul", "div", "mod", "intdiv", "concat" }) |op| {
        const q = try decode(a, try parse(a, head ++ "\"nodes\":[[\"col\",\"x\"],[\"col\",\"y\"],[\"bin\",\"" ++ op ++ "\",0,1]],\"calls\":[{\"func\":\"sum\",\"arg\":2,\"alias\":\"a\"}]}"));
        try testing.expectEqualStrings(op, @tagName(q.calls[0].arg.?.binary.op));
    }
    // `neg` is a unary operator, and has its own tag; every spelling that is not one of the seven is refused.
    for ([_][]const u8{ "neg", "Neg", "ADD", "plus", "", "+", " add" }) |op| {
        const text = try std.fmt.allocPrint(a, "{s}\"nodes\":[[\"col\",\"x\"],[\"col\",\"y\"],[\"bin\",\"{s}\",0,1]],\"calls\":[{{\"func\":\"sum\",\"arg\":2,\"alias\":\"a\"}}]}}", .{ head, op });
        try testing.expectError(error.InvalidBoundPlan, decode(a, try parse(a, text)));
    }
    const unary = try decode(a, try parse(a, head ++ "\"nodes\":[[\"col\",\"x\"],[\"neg\",0]],\"calls\":[{\"func\":\"sum\",\"arg\":1,\"alias\":\"a\"}]}"));
    try testing.expect(unary.calls[0].arg.? == .negate);
}

test "plan_flat: frames missing members, with unknown ones or with members of the wrong type are refused" {
    const bad = [_][]const u8{
        "[]",
        "null",
        "\"plan\"",
        "{}",
        "{\"aggregate\":false,\"nodes\":[],\"calls\":[]}",
        "{\"aggregate\":\"true\",\"nodes\":[],\"calls\":[]}",
        head ++ "\"calls\":[]}",
        head ++ "\"nodes\":[]}",
        head ++ "\"nodes\":{},\"calls\":[]}",
        head ++ "\"nodes\":[],\"calls\":{}}",
        head ++ "\"nodes\":[],\"calls\":[],\"extra\":1}",
        head ++ "\"nodes\":[],\"calls\":[],\"keys\":{}}",
        head ++ "\"nodes\":[],\"calls\":[],\"keys\":[1]}",
        head ++ "\"nodes\":[],\"calls\":[],\"keys\":[{}]}",
        head ++ "\"nodes\":[[\"col\",\"x\"]],\"calls\":[],\"keys\":[{\"expr\":0,\"extra\":1}]}",
        head ++ "\"nodes\":[],\"calls\":[1]}",
        head ++ "\"nodes\":[],\"calls\":[{}]}",
        head ++ "\"nodes\":[],\"calls\":[{\"func\":\"nonesuch\",\"alias\":\"a\"}]}",
        head ++ "\"nodes\":[],\"calls\":[{\"func\":\"sum\"}]}",
        head ++ "\"nodes\":[],\"calls\":[{\"func\":\"sum\",\"alias\":\"a\",\"extra\":0}]}",
        head ++ "\"nodes\":[],\"calls\":[{\"func\":\"sum\",\"alias\":\"a\",\"state\":\"yes\"}]}",
        head ++ "\"nodes\":[],\"calls\":[{\"func\":\"sum\",\"alias\":7}]}",
        head ++ "\"nodes\":[],\"calls\":[{\"func\":\"sum\",\"alias\":\"a\",\"default_name\":7}]}",
        head ++ "\"nodes\":[],\"calls\":[],\"filter\":\"0\"}",
    };
    for (bad) |text| try expectRefused(error.InvalidBoundPlan, text);
}

test "plan_flat: container nesting past the constant is PlanTooDeep before anything decodes" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // The deepest a valid plan goes is five containers: the plan, its nodes, a node, a CASE's arms and one arm.
    const deepest = head ++ "\"nodes\":[[\"bool\",\"t\"],[\"col\",\"x\"],[\"case\",[[0,1]],null]],\"calls\":[{\"func\":\"sum\",\"arg\":2,\"alias\":\"a\"}]}";
    const back = try decode(a, try parse(a, deepest));
    try testing.expect(back.calls[0].arg.?.case_.whens[0].cond == .boolean);
    // One more container is refused, wherever it is, and so is a thousand; the check stops at the constant, so it
    // recurses no deeper however deep the frame is.
    try expectRefused(error.PlanTooDeep, head ++ "\"nodes\":[[\"call\",\"f\",[[[0]]]]],\"calls\":[]}");
    try expectRefused(error.PlanTooDeep, head ++ "\"nodes\":[],\"calls\":[{\"func\":\"sum\",\"alias\":\"a\",\"default_name\":[[[[]]]]}]}");
    try expectRefused(error.PlanTooDeep, head ++ "\"nodes\":[],\"calls\":[],\"keys\":[{\"expr\":[[[[]]]]}]}");
    var deep: std.Io.Writer.Allocating = .init(a);
    try deep.writer.writeAll(head ++ "\"nodes\":[");
    for (0..1000) |_| try deep.writer.writeByte('[');
    for (0..1000) |_| try deep.writer.writeByte(']');
    try deep.writer.writeAll("],\"calls\":[]}");
    try testing.expectError(error.PlanTooDeep, decode(a, try parse(a, deep.written())));
    // A version 1 plan sent as version 2 is nested JSON: the same refusal, not a decode of its tree.
    try expectRefused(error.PlanTooDeep, "{\"aggregate\":true,\"calls\":[{\"func\":\"sum\",\"arg\":{\"binary\":{\"left\":{\"column\":\"x\"}}},\"alias\":\"a\"}],\"nodes\":[]}");
    // The members that are not nested are refused as they are, and `join` is not this decoder's.
    try expectRefused(error.InvalidBoundPlan, head ++ "\"nodes\":[],\"calls\":[],\"join\":null,\"filter\":0}");
    const joined = try decode(a, try parse(a, head ++ "\"nodes\":[],\"calls\":[],\"join\":{\"a\":{\"b\":{\"c\":{\"d\":{\"e\":{\"f\":{}}}}}}}}"));
    try testing.expect(joined.join == null);
}

test "plan_flat: a failed allocation is OutOfMemory, never a partial plan" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const value = try parse(a, head ++ "\"nodes\":[[\"col\",\"x\"],[\"call\",\"f\",[0]]],\"calls\":[{\"func\":\"sum\",\"arg\":1,\"alias\":\"a\"}]}");
    var fail_at: usize = 0;
    while (fail_at < 8) : (fail_at += 1) {
        var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = fail_at });
        if (decode(failing.allocator(), value)) |_| {
            try testing.expect(failing.has_induced_failure == false);
        } else |err| try testing.expectEqual(error.OutOfMemory, err);
    }
}

test "plan_flat: numbers read as text, as a coordinator parses them, decode the same plan" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const text = head ++ "\"nodes\":[[\"col\",\"x\"],[\"num\",\"1\",false],[\"bin\",\"add\",0,1]],\"calls\":[{\"func\":\"sum\",\"arg\":2,\"alias\":\"a\"}]}";
    const as_text = try std.json.parseFromSliceLeaky(V, a, text, .{ .parse_numbers = false });
    const as_numbers = try std.json.parseFromSliceLeaky(V, a, text, .{});
    try expectSame(a, try decode(a, as_text), try decode(a, as_numbers));
}

/// A random tree under `depth` levels and at most `size` more nodes, from `rng`: every node kind, strings with escapes,
/// unicode and a byte sequence that is no UTF-8 (which std writes as an array of numbers).
fn randomExpr(a: A, rng: std.Random, depth: u32, size: *u32) A.Error!*const syntax.Expr {
    const e = try a.create(syntax.Expr);
    const texts = [_][]const u8{ "plain", "it's", "quo\"te", "back\\slash", "tab\tnew\nline", "caf\u{e9} \u{1f600}", "\xff\xfe", "" };
    const text = texts[rng.uintLessThan(usize, texts.len)];
    // 0..2 are leaves, 8 and 9 the boolean and NULL literals, also leaves.
    const pick = if (depth == 0 or size.* == 0) rng.uintLessThan(u32, 3) else rng.uintLessThan(u32, 10);
    size.* -|= 1;
    e.* = switch (pick) {
        8 => .{ .bool_ = rng.boolean() },
        9 => .null_,
        0 => .{ .column = text },
        1 => .{ .string = text },
        2 => .{ .number = .{ .token = "12.5e3", .floating = rng.boolean() } },
        3 => if (rng.boolean()) .{ .negate = try randomExpr(a, rng, depth - 1, size) } else .{ .plus = try randomExpr(a, rng, depth - 1, size) },
        4 => .{ .binary = .{ .op = rng.enumValue(ast.Op), .left = try randomExpr(a, rng, depth - 1, size), .right = try randomExpr(a, rng, depth - 1, size) } },
        5 => blk: {
            const args = try a.alloc(*const syntax.Expr, rng.uintLessThan(usize, 3));
            for (args) |*arg| arg.* = try randomExpr(a, rng, depth - 1, size);
            break :blk .{ .call = .{ .name = text, .args = args } };
        },
        6 => .{ .cast_text = try randomExpr(a, rng, depth - 1, size) },
        else => blk: {
            const whens = try a.alloc(syntax.Expr.When, rng.uintLessThan(usize, 3));
            for (whens) |*w| w.* = .{ .cond = (try randomPred(a, rng, depth - 1, size)).*, .then = if (rng.boolean()) try randomExpr(a, rng, depth - 1, size) else null };
            break :blk .{ .case_ = .{ .whens = whens, .else_ = if (rng.boolean()) try randomExpr(a, rng, depth - 1, size) else null } };
        },
    };
    return e;
}

fn randomPred(a: A, rng: std.Random, depth: u32, size: *u32) A.Error!*const syntax.Predicate {
    const p = try a.create(syntax.Predicate);
    const texts = [_][]const u8{ "x", "it's", "quo\"te", "caf\u{e9}", "\xff", "" };
    const t = texts[rng.uintLessThan(usize, texts.len)];
    const pick = if (depth == 0 or size.* == 0) rng.uintLessThan(u32, 5) else rng.uintLessThan(u32, 9);
    size.* -|= 1;
    p.* = switch (pick) {
        0 => .{ .boolean = t },
        1 => .{ .null_check = .{ .column = t, .is_not = rng.boolean() } },
        2 => .{ .like = .{ .column = t, .pattern = .{ .flag = "a%" }, .negate = rng.boolean(), .fold = rng.boolean() } },
        3 => .{ .comparison = .{ .operand = .{ .column = t, .make_date = rng.boolean() }, .op = rng.enumValue(filter_ast.Operator), .value = .{ .flag = t } } },
        4 => .{ .between = .{ .operand = .{ .column = t }, .low = .{ .flag = "1" }, .high = .{ .sql_int = "2" }, .negate = rng.boolean() } },
        5 => blk: {
            const items = try a.alloc(syntax.Predicate, rng.uintLessThan(usize, 3));
            for (items) |*item| item.* = (try randomPred(a, rng, depth - 1, size)).*;
            break :blk if (rng.boolean()) .{ .and_ = items } else .{ .or_ = items };
        },
        6 => .{ .not_ = try randomPred(a, rng, depth - 1, size) },
        7 => .{ .expr_compare = .{ .left = try randomExpr(a, rng, depth - 1, size), .op = .Lt, .right = try randomExpr(a, rng, depth - 1, size) } },
        else => blk: {
            const values = try a.alloc(syntax.Literal, 2);
            values[0] = .{ .flag = "1" };
            values[1] = if (rng.boolean()) .{ .sql_int = "2" } else .{ .flag = t };
            break :blk .{ .in_list = .{ .operand = .{ .column = t }, .values = values, .negate = rng.boolean() } };
        },
    };
    return p;
}

test "plan_flat: the writer with no limit on nesting writes std's text for random plans, escapes and bad UTF-8 included" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var prng = std.Random.DefaultPrng.init(0x6d0e5);
    const rng = prng.random();
    for (0..300) |_| {
        var size: u32 = 60;
        const calls = try a.alloc(syntax.Aggregate, rng.uintLessThan(usize, 3));
        for (calls, 0..) |*c, i| c.* = .{
            .func = .sum,
            .arg = if (rng.boolean()) (try randomExpr(a, rng, 12, &size)).* else null,
            .where = if (rng.boolean()) (try randomPred(a, rng, 8, &size)).* else null,
            .alias = "a\"b",
            .default_name = if (i == 0) null else "n\u{e9}",
            .arg2 = if (rng.boolean()) (try randomExpr(a, rng, 6, &size)).* else null,
        };
        const keys = try a.alloc(syntax.SelectItem, rng.uintLessThan(usize, 3));
        for (keys) |*k| k.* = .{ .expr = (try randomExpr(a, rng, 10, &size)).*, .alias = if (rng.boolean()) "g" else null, .display = "d\\" };
        const query: syntax.Query = .{ .aggregate = true, .calls = calls, .keys = if (keys.len == 0) null else keys, .filter = if (rng.boolean()) (try randomPred(a, rng, 12, &size)).* else null };
        const want = try std.json.Stringify.valueAlloc(a, query, .{});
        var got: std.Io.Writer.Allocating = .init(a);
        try writeDeep(&got.writer, query);
        try testing.expectEqualStrings(want, got.written());
    }
}

test "plan_flat: past the checked writer's room the text is still std's, where std can write it at all" {
    // Only an unchecked build (ReleaseFast) can write 257 containers with std; run there, this compares the two over the
    // range a digest is hashed in. In a checked build the same text is checked by splicing (`fanout plan` tests).
    if (std.debug.runtime_safety) return;
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_]usize{ 250, 252, 253, 280, 301 }) |nots| {
        var at = try a.create(syntax.Predicate);
        at.* = .{ .boolean = "true" };
        for (0..nots) |_| {
            const next = try a.create(syntax.Predicate);
            next.* = .{ .not_ = at };
            at = next;
        }
        const query: syntax.Query = .{ .aggregate = true, .join = .{ .kind = .inner, .fk = "fk", .build = .{ .path = "o.parquet", .key = "k", .filter = at.* } } };
        const want = try std.json.Stringify.valueAlloc(a, query, .{});
        var got: std.Io.Writer.Allocating = .init(a);
        try writeDeep(&got.writer, query);
        try testing.expectEqualStrings(want, got.written());
        try testing.expect(try v1Nesting(a, &query) <= digest_v1_max);
    }
}
