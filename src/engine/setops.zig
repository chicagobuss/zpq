//! `SELECT ... UNION [ALL] | INTERSECT | EXCEPT SELECT ...` for the CLI. Each branch runs as an ordinary query into a
//! Parquet file in a scratch directory, a pass over it names its columns `__zs_c0`, `__zs_c1`, ... and gives them the types the
//! two sides of the operator share, and the operator is an ordinary query over those files: UNION ALL reads them
//! together, UNION is a DISTINCT, INTERSECT and EXCEPT group the rows of both sides by every column and keep the groups
//! that have rows on the sides the operator asks for. The query's own ORDER BY / LIMIT / OFFSET, output format and
//! flags belong to the last query, which also gives the columns back the first branch's names.
//!
//! The branches' types are unified as DuckDB does for the combinations zpq knows (integers of any width are BIGINT,
//! integers with a DOUBLE are DOUBLE); any other difference between two branches' column types is refused by name.
const std = @import("std");
const zpq = @import("../zpq.zig");
const sql_setops = zpq.core.expr.sql_setops;
const stage_plan = zpq.core.expr.stage_plan;
const metadata = zpq.core.parquet.metadata;
const schema = zpq.core.schema;
const schema_tree = zpq.core.parquet.schema_tree;
const local_fs = zpq.local_fs;

/// A prepared column's name. The query's own ORDER BY runs over these columns, so it is one no query writes: a plain
/// `c0` would let `ORDER BY c0` sort by the first column instead of naming an unknown one.
const scratch_column = "__zs_c{d}";

/// Whose text a query is: what admits it (`sql_parser.Admit`) follows.
pub const Origin = enum {
    /// Written by the user, or the user's beside zpq's own (their outer query over scratch files).
    user,
    /// Written by zpq from text already admitted.
    generated,
};

/// How the combination runs one query. The CLI supplies both; this file knows nothing of its options.
pub const Stager = struct {
    ptr: *anyopaque,
    /// Run `sql` and write its rows to the Parquet file `out`. `leaf` is true for a branch of the user's query, whose
    /// inputs and CSV options are theirs, and false for a query over the scratch files.
    stage: *const fn (ptr: *anyopaque, sql: []const u8, out: []const u8, leaf: bool) anyerror!void,
    /// Run `sql` as the user's query: their output, format and flags. `origin` says whose expressions it holds: the
    /// user's (a CTE's outer query, a set operation's trailing ORDER BY and LIMIT), which the query's depth and memory
    /// limits still govern, or zpq's own from queries it already admitted (a window query's final stage).
    finish: *const fn (ptr: *anyopaque, sql: []const u8, origin: Origin) anyerror!void,
    /// A diagnostic for the user, as the SQL frontend prints its own.
    say: *const fn (message: []const u8) void,
    /// Optional query-owned in-memory stage store shared across CTE/window stages.
    mem_store: ?*zpq.engine.mem_stage.Store = null,
    /// Effective worker parallelism for in-memory stages and window passes.
    threads: usize = 1,
};

pub const Error = error{
    /// Two branches name a different number of columns.
    SetOperationColumns,
    /// Two branches' columns have types zpq has no common-type rule for.
    SetOperationTypes,
    /// Two branches' columns of a type zpq cannot rewrite are nullable in only one of them.
    SetOperationNullability,
    /// The scratch directory's path cannot be written into a query.
    BadArgs,
};

const Kind = union(enum) {
    int,
    double,
    varchar,
    date,
    /// TIMESTAMP in microseconds, not UTC-adjusted: the one timestamp zpq casts to itself.
    timestamp,
    boolean,
    decimal: struct { precision: i32, scale: i32 },
    /// A column zpq does not rewrite (FLOAT, other timestamps, ...): carried as it was written, so two
    /// branches must agree on its signature and on its nullability.
    plain: []const u8,

    fn label(self: Kind) []const u8 {
        return if (self == .plain) self.plain else @tagName(self);
    }

    fn eql(a: Kind, b: Kind) bool {
        if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
        return switch (a) {
            .decimal => |x| x.precision == b.decimal.precision and x.scale == b.decimal.scale,
            .plain => |x| std.mem.eql(u8, x, b.plain),
            else => true,
        };
    }
};

pub const RunOptions = struct {
    preserve_required_i64: bool = false,
};

const Col = struct {
    name: []const u8,
    kind: Kind,
    optional: bool,
    /// Flat top-level leaf schema from the staged Parquet file, when the file has no nested groups.
    elem: ?schema.SchemaElement = null,
    required_i64: bool = false,
    /// An integer column that is known to hold no value: a NULL literal item of the query (DuckDB's INTEGER NULL), or any
    /// integer column of a branch with no rows. Known from the query, never from a file's statistics. Empty typed integer
    /// branches may still widen to DOUBLE, VARCHAR, or DECIMAL, matching historical behavior.
    all_null: bool = false,
    /// A bare SQL `NULL` literal select item, known strictly from the query text (never inferred from an empty row count).
    /// May take the other branch's type for DATE, TIMESTAMP and BOOLEAN as well.
    null_literal: bool = false,
};

/// Rows in one or more Parquet files, all with the columns `cols`.
const Dataset = struct {
    files: []const []const u8,
    cols: []const Col,
    /// The files already hold `__zs_c0`, `__zs_c1`, ... in their final kinds, castable ones nullable.
    prepared: bool,
    /// The files already hold `Run.names` in their final kinds, physical types, and nullability.
    named: bool = false,
};

const Run = struct {
    arena: std.mem.Allocator,
    dir: []const u8,
    stager: Stager,
    leaves: []const []const u8,
    preserve_required_i64: bool = false,
    next_file: usize = 0,
    /// The first branch's own column names: what the combination's result is called.
    names: []const []const u8 = &.{},
    /// Whether `names` has no case-insensitive duplicate (required to read combined branches by original name).
    unique_names: bool = false,

    fn path(self: *Run, comptime stem: []const u8) ![]const u8 {
        self.next_file += 1;
        if (@import("builtin").os.tag == .windows) {
            const name = try std.fmt.allocPrint(self.arena, stem ++ "{d}.parquet", .{self.next_file});
            return windowsScratchJoin(self.arena, self.dir, name);
        }
        return std.fmt.allocPrint(self.arena, "{s}/" ++ stem ++ "{d}.parquet", .{ self.dir, self.next_file });
    }

    /// The combination `root` writes, branches left to right, each operator after its two sides. A post-order walk on an
    /// explicit stack, so a chain of any length runs every branch's query at one call depth.
    fn evalNode(self: *Run, root: *const sql_setops.Node) anyerror!Dataset {
        const Todo = struct { node: *const sql_setops.Node, combine: bool };
        var todo: std.ArrayList(Todo) = .empty;
        var done: std.ArrayList(Dataset) = .empty;
        try todo.append(self.arena, .{ .node = root, .combine = false });
        while (todo.pop()) |item| switch (item.node.*) {
            .leaf => |i| try done.append(self.arena, try self.evalLeaf(i)),
            .bin => |b| if (item.combine) {
                const right = done.pop().?;
                const left = done.pop().?;
                try done.append(self.arena, try self.evalBin(b.op, left, right));
            } else {
                try todo.append(self.arena, .{ .node = item.node, .combine = true });
                try todo.append(self.arena, .{ .node = b.right, .combine = false });
                try todo.append(self.arena, .{ .node = b.left, .combine = false });
            },
        };
        return done.items[0];
    }

    fn evalLeaf(self: *Run, i: usize) !Dataset {
        const out = try self.path("raw");
        try self.stager.stage(self.stager.ptr, self.leaves[i], out, true);
        const cols = try readColumns(self.arena, out);
        if (nullItems(self.arena, self.leaves[i], cols.len)) |is_null| {
            for (cols, is_null) |*c, null_item| {
                if (null_item and c.kind == .int) {
                    c.null_literal = true;
                    c.all_null = true;
                }
            }
        }
        if (i == 0) {
            const names = try self.arena.alloc([]const u8, cols.len);
            for (cols, names) |c, *n| n.* = c.name;
            self.names = names;
            self.unique_names = hasUniqueNames(names);
        }
        const files = try self.arena.alloc([]const u8, 1);
        files[0] = out;
        return .{ .files = files, .cols = cols, .prepared = false };
    }

    fn hasUniqueNames(names: []const []const u8) bool {
        for (names, 0..) |a, i| for (names[i + 1 ..]) |b| {
            if (std.ascii.eqlIgnoreCase(a, b)) return false;
        };
        return true;
    }

    /// True when both sides already have `self.names` with identical flat Parquet leaf declarations so `prepareWith`
    /// and final column renaming can be skipped without changing the Parquet schema.
    fn matchesNamed(self: *const Run, left: Dataset, right: Dataset, kinds: []const Kind) bool {
        if (!self.unique_names or left.cols.len != self.names.len or right.cols.len != self.names.len) return false;
        for (left.cols, right.cols, kinds, self.names) |l, r, k, n| {
            if (!std.mem.eql(u8, l.name, n) or !std.mem.eql(u8, r.name, n)) return false;
            if (!l.kind.eql(k) or !r.kind.eql(k)) return false;
            if (l.null_literal or r.null_literal) return false;
            const le = l.elem orelse return false;
            const re = r.elem orelse return false;
            if (!metadata.sameDeclaration(&le, &re)) return false;
        }
        return true;
    }

    fn namedList(self: *Run) ![]const u8 {
        var out: std.ArrayList(u8) = .empty;
        for (self.names, 0..) |n, i| {
            if (i > 0) try out.appendSlice(self.arena, ", ");
            try out.appendSlice(self.arena, try quoted(self.arena, n));
        }
        return out.items;
    }

    fn evalBin(self: *Run, op: sql_setops.Op, left: Dataset, right: Dataset) !Dataset {
        if (left.cols.len != right.cols.len) {
            self.say("sql: the two sides of a set operation have {d} and {d} columns\n", .{ left.cols.len, right.cols.len });
            return error.SetOperationColumns;
        }
        const kinds = try self.unify(left.cols, right.cols);
        const keep_req = try self.unifyKeepRequired(left.cols, right.cols);
        switch (op) {
            .union_all, .union_distinct => {
                const named = self.matchesNamed(left, right, kinds);
                const l = if (named) left else try self.prepareWith(left, kinds, keep_req, null);
                const r = if (named) right else try self.prepareWith(right, kinds, keep_req, null);
                const files = try std.mem.concat(self.arena, []const u8, &.{ l.files, r.files });
                const cols = try bothNull(self.arena, l.cols, r.cols);
                if (op == .union_all) return .{ .files = files, .cols = cols, .prepared = !named, .named = named };
                const source = try self.glob(files);
                const list = if (named) try self.namedList() else try self.columnList(kinds.len);
                const out = try self.path("u");
                const sql = try self.format("SELECT DISTINCT {s} FROM '{s}'", .{ list, source });
                try self.stager.stage(self.stager.ptr, sql, out, false);
                return self.single(out, cols, named);
            },
            .intersect, .except => {
                const l = try self.prepareWith(left, kinds, keep_req, 0);
                const r = try self.prepareWith(right, kinds, keep_req, 1);
                const source = try self.glob(try std.mem.concat(self.arena, []const u8, &.{ l.files, r.files }));
                const keep = if (op == .intersect) "min(zpq_side) = 0 AND max(zpq_side) = 1" else "max(zpq_side) = 0";
                const list = try self.columnList(kinds.len);
                const out = try self.path("s");
                try self.stager.stage(self.stager.ptr, try self.format("SELECT {s} FROM '{s}' GROUP BY {s} HAVING {s}", .{ list, source, list, keep }), out, false);
                const out_cols = try self.arena.dupe(Col, l.cols);
                for (out_cols, r.cols) |*c, y| c.null_literal = c.null_literal and y.null_literal;
                return self.single(out, out_cols, false);
            },
        }
    }

    /// The result of a combining query: one file named `c0`, `c1`, ... (or `self.names` when `named`), whose
    /// nullability is the data's.
    fn single(self: *Run, out: []const u8, cols: []const Col, named: bool) !Dataset {
        const files = try self.arena.alloc([]const u8, 1);
        files[0] = out;
        const written = try readColumns(self.arena, out);
        // The kinds are the operands' (a writer may say an INT64 where a cast said BIGINT, and the reverse).
        const merged = try self.arena.alloc(Col, cols.len);
        const kept = try self.arena.alloc(bool, cols.len);
        for (cols, written, kept) |c, w, *k| k.* = self.preserve_required_i64 and c.required_i64 and w.required_i64;
        for (merged, cols, written, kept) |*m, c, w, keep| {
            m.* = .{
                .name = w.name,
                .kind = c.kind,
                .optional = if (keep) false else w.optional,
                .elem = w.elem,
                .required_i64 = keep,
                .all_null = c.all_null,
                .null_literal = c.null_literal and c.kind == .int,
            };
        }
        return .{ .files = files, .cols = merged, .prepared = false, .named = named };
    }

    fn say(self: *Run, comptime fmt: []const u8, args: anytype) void {
        var buf: [512]u8 = undefined;
        const text = std.fmt.bufPrint(&buf, fmt, args) catch return;
        self.stager.say(text);
    }

    fn format(self: *Run, comptime fmt: []const u8, args: anytype) ![]const u8 {
        return std.fmt.allocPrint(self.arena, fmt, args);
    }

    /// `__zs_c0, __zs_c1, ...`
    fn columnList(self: *Run, n: usize) ![]const u8 {
        var out: std.ArrayList(u8) = .empty;
        for (0..n) |i| {
            if (i > 0) try out.appendSlice(self.arena, ", ");
            try out.print(self.arena, scratch_column, .{i});
        }
        return out.items;
    }

    /// The kinds the two sides share, or the refusal.
    fn unify(self: *Run, a: []const Col, b: []const Col) ![]const Kind {
        const out = try self.arena.alloc(Kind, a.len);
        for (a, b, out, 0..) |x, y, *k, i| {
            if (x.kind.eql(y.kind)) {
                k.* = x.kind;
                if (x.kind == .plain and x.optional != y.optional) {
                    self.say("sql: column {d} of the set operation is {s} on one side and {s} on the other; zpq cannot rewrite a {s} column to match\n", .{ i + 1, nullability(x.optional), nullability(y.optional), x.kind.plain });
                    return error.SetOperationNullability;
                }
            } else if ((x.kind == .int and y.kind == .double) or (x.kind == .double and y.kind == .int)) {
                k.* = .double;
            } else if ((x.null_literal and takesNullLiteral(y.kind)) or (x.all_null and takesEmptyInt(y.kind))) {
                k.* = y.kind;
            } else if ((y.null_literal and takesNullLiteral(x.kind)) or (y.all_null and takesEmptyInt(x.kind))) {
                k.* = x.kind;
            } else {
                const note = if (x.null_literal or y.null_literal)
                    "; a NULL takes the other side's type only for integers, DOUBLE, VARCHAR, DECIMAL, DATE, TIMESTAMP and BOOLEAN"
                else if (x.all_null or y.all_null)
                    "; an empty integer branch takes the other side's type only for integers, DOUBLE, VARCHAR and DECIMAL"
                else
                    "";
                self.say("sql: column {d} of the set operation has different types on its two sides ({s} and {s}; zpq combines equal types, integers of any width, and an integer with a DOUBLE{s})\n", .{ i + 1, x.kind.label(), y.kind.label(), note });
                return error.SetOperationTypes;
            }
        }
        return out;
    }

    fn unifyKeepRequired(self: *Run, a: []const Col, b: []const Col) ![]const bool {
        const kept = try self.arena.alloc(bool, a.len);
        for (a, b, kept) |x, y, *keep| {
            keep.* = self.preserve_required_i64 and x.required_i64 and y.required_i64;
        }
        return kept;
    }

    /// `ds` with every column `c{j}` of kind `kinds[j]`, castable ones nullable (the files of one scan must agree on
    /// it), and `zpq_side` after them when `tag` is given. A pass per file, unless the files already are that.
    fn prepareWith(self: *Run, ds: Dataset, kinds: []const Kind, keep_req: ?[]const bool, tag: ?i64) !Dataset {
        var same = ds.prepared and tag == null;
        if (same) for (ds.cols, kinds, 0..) |c, k, j| {
            const keep = if (keep_req) |kr| kr[j] else (self.preserve_required_i64 and c.required_i64 and k == .int);
            const want_optional = if (keep) false else switch (k) {
                .plain => c.optional,
                else => true,
            };
            if (!c.kind.eql(k) or c.optional != want_optional) same = false;
        };
        if (same) return ds;
        var select: std.ArrayList(u8) = .empty;
        for (ds.cols, kinds, 0..) |c, k, j| {
            if (j > 0) try select.appendSlice(self.arena, ", ");
            const source = if (ds.prepared) try self.format(scratch_column, .{j}) else try quoted(self.arena, c.name);
            const keep = if (keep_req) |kr| kr[j] else (self.preserve_required_i64 and c.required_i64 and k == .int);
            if (keep) {
                try select.appendSlice(self.arena, source);
            } else switch (k) {
                .int => try select.print(self.arena, "TRY_CAST({s} AS BIGINT)", .{source}),
                .double => try select.print(self.arena, "TRY_CAST({s} AS DOUBLE)", .{source}),
                // A cast to VARCHAR of a column that cannot be NULL is not lenient and stays as it was, REQUIRED: the files of one
                // scan must all be OPTIONAL, so the item says it may be NULL.
                .varchar => if (c.optional)
                    try select.print(self.arena, "TRY_CAST({s} AS VARCHAR)", .{source})
                else
                    try select.print(self.arena, "CASE WHEN {s} IS NULL THEN NULL ELSE TRY_CAST({s} AS VARCHAR) END", .{ source, source }),
                .date => if (c.null_literal)
                    try select.appendSlice(self.arena, "CAST(NULL AS DATE)")
                else
                    try select.print(self.arena, "TRY_CAST({s} AS DATE)", .{source}),
                .timestamp => if (c.null_literal)
                    try select.appendSlice(self.arena, "CAST(NULL AS TIMESTAMP)")
                else
                    try select.print(self.arena, "TRY_CAST({s} AS TIMESTAMP)", .{source}),
                .boolean => if (c.null_literal)
                    try select.appendSlice(self.arena, "CAST(NULL AS BOOLEAN)")
                else
                    try select.print(self.arena, "TRY_CAST({s} AS BOOLEAN)", .{source}),
                .decimal => |d| try select.print(self.arena, "TRY_CAST({s} AS DECIMAL({d},{d}))", .{ source, d.precision, d.scale }),
                .plain => try select.appendSlice(self.arena, source),
            }
            try select.print(self.arena, " AS " ++ scratch_column, .{j});
        }
        if (tag) |t| try select.print(self.arena, ", {d} AS zpq_side", .{t});
        const cols = try self.arena.alloc(Col, ds.cols.len);
        for (cols, ds.cols, kinds, 0..) |*c, was, k, j| {
            const keep = if (keep_req) |kr| kr[j] else (self.preserve_required_i64 and was.required_i64 and k == .int);
            c.* = .{
                .name = try self.format(scratch_column, .{j}),
                .kind = k,
                .optional = if (keep) false else switch (k) {
                    .plain => was.optional,
                    else => true,
                },
                .required_i64 = keep,
                .all_null = was.all_null,
                .null_literal = was.null_literal and k == .int,
            };
        }
        const files = try self.arena.alloc([]const u8, ds.files.len);
        for (ds.files, files) |f, *out| {
            out.* = try self.path("p");
            try self.stager.stage(self.stager.ptr, try self.format("SELECT {s} FROM '{s}'", .{ select.items, f }), out.*, false);
        }
        return .{ .files = files, .cols = cols, .prepared = true };
    }

    /// One path a query can name for `files`: the file itself, or a pattern over the files renamed to share a prefix.
    fn glob(self: *Run, files: []const []const u8) ![]const u8 {
        if (files.len == 1) return files[0];
        self.next_file += 1;
        const id = self.next_file;
        for (files, 0..) |f, i| {
            const to = if (@import("builtin").os.tag == .windows)
                try windowsScratchJoin(self.arena, self.dir, try self.format("g{d}_{d}.parquet", .{ id, i }))
            else
                try self.format("{s}/g{d}_{d}.parquet", .{ self.dir, id, i });
            try local_fs.rename(f, to);
            @constCast(files)[i] = to;
        }
        if (@import("builtin").os.tag == .windows)
            return windowsScratchJoin(self.arena, self.dir, try self.format("g{d}_*.parquet", .{id}));
        return self.format("{s}/g{d}_*.parquet", .{ self.dir, id });
    }
};

/// The kinds an empty integer branch may widen into without turning typed integers into temporal/boolean columns.
fn takesEmptyInt(kind: Kind) bool {
    return switch (kind) {
        .int, .double, .varchar, .decimal => true,
        .date, .timestamp, .boolean, .plain => false,
    };
}

/// The kinds a bare SQL NULL literal becomes, as DuckDB gives a NULL the type of the other branch.
fn takesNullLiteral(kind: Kind) bool {
    return switch (kind) {
        .int, .double, .varchar, .decimal, .date, .timestamp, .boolean => true,
        .plain => false,
    };
}

/// `a`'s columns, each known to hold no value or be a bare NULL literal only when both sides are.
fn bothNull(arena: std.mem.Allocator, a: []const Col, b: []const Col) ![]const Col {
    const out = try arena.dupe(Col, a);
    for (out, b) |*c, y| {
        c.all_null = c.all_null and y.all_null;
        c.null_literal = c.null_literal and y.null_literal;
    }
    return out;
}

fn nullability(optional: bool) []const u8 {
    return if (optional) "nullable" else "NOT NULL";
}

/// `name` as a double-quoted identifier.
pub fn quoted(arena: std.mem.Allocator, name: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    try out.append(arena, '"');
    for (name) |ch| {
        if (ch == '"') try out.append(arena, '"');
        try out.append(arena, ch);
    }
    try out.append(arena, '"');
    return out.items;
}

/// The columns of the Parquet file at `path`.
pub fn readColumns(arena: std.mem.Allocator, path: []const u8) ![]Col {
    const m = try local_fs.mapFile(path);
    defer m.unmap();
    const meta = try metadata.open(arena, m.bytes);
    const tree = try schema_tree.SchemaTree.build(arena, meta.schema.items);
    const cols = try arena.alloc(Col, tree.leaves.len);
    const flat = meta.schema.items.len == tree.leaves.len + 1;
    for (tree.leaves, cols, 0..) |leaf, *c, ci| {
        const raw_elem = if (leaf.path.len == 1 and leaf.max_rep == 0) metadata.leafSchemaElement(&meta, ci) else null;
        const kind: Kind = if (leaf.path.len != 1 or leaf.max_rep > 0)
            .{ .plain = "nested" }
        else if (raw_elem) |elem|
            try kindFromColType(arena, try stage_plan.ColType.fromElement(arena, elem))
        else
            .{ .plain = "unknown" };
        const name = try arena.dupe(u8, leaf.path[leaf.path.len - 1]);
        var owned_elem: ?schema.SchemaElement = null;
        if (flat) if (raw_elem) |e| {
            var copy = e;
            copy.name = name;
            copy.logical_type_raw = try arena.dupe(u8, e.logical_type_raw);
            owned_elem = copy;
        };
        c.* = .{
            .name = name,
            .kind = kind,
            .optional = leaf.repetition != .REQUIRED,
            .elem = owned_elem,
            .required_i64 = leaf.type == .INT64 and leaf.repetition == .REQUIRED and
                leaf.logical_type == null and leaf.converted_type == null,
        };
        c.all_null = c.kind == .int and meta.num_rows == 0;
    }
    return cols;
}

/// Which of the first `ncols` select items of the row query `sql` are the NULL literal, or null when that is not known
/// (an item list that is not one query's plain SELECT, or has a star in it).
fn nullItems(arena: std.mem.Allocator, sql: []const u8, ncols: usize) ?[]const bool {
    const sql_parser = zpq.core.expr.sql_parser;
    // A branch this cannot read may still run as a query of its own, which says what is refused.
    const saved = sql_parser.diagnostic_fn;
    sql_parser.diagnostic_fn = sql_parser.muteDiagnostics;
    defer sql_parser.diagnostic_fn = saved;
    // The text answers for a branch that runs only rewritten, which the parser plans otherwise or not at all.
    const written = zpq.core.expr.sql_items.bareNulls(arena, sql, ncols);
    const query = sql_parser.parseSqlPlan(arena, sql) catch return written;
    const items = (query.syntax orelse return written).select orelse return written;
    if (items.len != ncols) return written;
    const out = arena.alloc(bool, ncols) catch return null;
    for (items, out, 0..) |item, *is_null, i| is_null.* = item.expr == .null_ or (written != null and written.?[i]);
    return out;
}

fn kindFromColType(arena: std.mem.Allocator, ct: stage_plan.ColType) !Kind {
    return switch (ct) {
        .int => |w| switch (w) {
            .i8, .i16, .i32, .i64 => .int,
            .u8 => .{ .plain = "UINT8" },
            .u16 => .{ .plain = "UINT16" },
            .u32 => .{ .plain = "UINT32" },
            .u64 => .{ .plain = "UINT64" },
        },
        .decimal => |d| .{ .decimal = .{ .precision = d.precision, .scale = d.scale } },
        .float64 => .double,
        .float32 => .{ .plain = "FLOAT/" },
        .float16 => .{ .plain = "FIXED_LEN_BYTE_ARRAY(2)/FLOAT16" },
        .string => .varchar,
        .bool_ => .boolean,
        .date => .date,
        .timestamp => |t| if (!t.utc and t.unit == 1)
            .timestamp
        else
            .{ .plain = try std.fmt.allocPrint(arena, "TIMESTAMP({s},{})", .{ stage_plan.timeUnitName(t.unit), t.utc }) },
        .time => |t| .{ .plain = try std.fmt.allocPrint(arena, "TIME({s},{})", .{ stage_plan.timeUnitName(t.unit), t.utc }) },
        .other => |sig| .{ .plain = sig },
        .unknown => .{ .plain = "unknown" },
    };
}

/// Where the scratch directory goes: in `dir_hint` (the output's directory, whose filesystem has room for the result)
/// unless a branch reads from it, else in the system's temporary directory (`TMPDIR`, then `/tmp`) when it can be
/// written. The scratch files sit in a subdirectory of their own, so an input's being in the temporary directory does
/// not matter; a directory only an input's own (and unwritable) is skipped for what it cannot hold. Null when nowhere
/// can hold one: a query that never spills never needs one, so the caller names the failure where it makes the directory.
pub fn scratchParent(leaves: []const []const u8, dir_hint: ?[]const u8) ?[]const u8 {
    const env_tmp = if (std.c.getenv("TMPDIR")) |v| std.mem.span(v) else "";
    return scratchParentWith(leaves, dir_hint, env_tmp);
}

fn scratchParentWith(leaves: []const []const u8, dir_hint: ?[]const u8, env_tmp: []const u8) ?[]const u8 {
    if (dir_hint) |hint| if (!readsFrom(leaves, hint)) return hint;
    for ([_][]const u8{ env_tmp, "/tmp" }) |dir| {
        if (dir.len > 0 and writable(dir)) return dir;
    }
    return dir_hint;
}

fn writable(dir: []const u8) bool {
    var buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    if (dir.len >= buf.len) return false;
    @memcpy(buf[0..dir.len], dir);
    buf[dir.len] = 0;
    return std.c.access(@ptrCast(&buf), std.c.W_OK | std.c.X_OK) == 0;
}

const scratch_dir_permissions: std.Io.Dir.Permissions = if (@import("builtin").os.tag != .windows and std.posix.mode_t != u0)
    .fromMode(0o700)
else
    .default_dir;

fn isAsciiDigits(s: []const u8) bool {
    if (s.len == 0) return false;
    for (s) |c| if (c < '0' or c > '9') return false;
    return true;
}

fn isLowerHex(s: []const u8) bool {
    if (s.len == 0) return false;
    for (s) |c| {
        const digit = c >= '0' and c <= '9';
        const lower = c >= 'a' and c <= 'f';
        if (!digit and !lower) return false;
    }
    return true;
}

/// True only for zpq's generated scratch directory names:
/// `.zpq-(cte|setop|ntile|prefix|value|pipe|window-<idx>)-<pid>-<hex>-<seq>`.
/// Arbitrary user directories that happen to start with `.zpq-` (such as `.zpq-results`) return false.
pub fn isScratchName(path: []const u8) bool {
    const trimmed = std.mem.trimEnd(u8, path, "/\\");
    if (trimmed.len == 0) return false;
    const base = std.fs.path.basename(trimmed);
    const body = if (std.mem.startsWith(u8, base, ".zpq-")) base[".zpq-".len..] else return false;
    const after_kind = inline for (.{ "cte-", "setop-", "ntile-", "prefix-", "value-", "pipe-" }) |prefix| {
        if (std.mem.startsWith(u8, body, prefix)) break body[prefix.len..];
    } else if (std.mem.startsWith(u8, body, "window-")) blk: {
        const rest = body["window-".len..];
        const dash = std.mem.indexOfScalar(u8, rest, '-') orelse return false;
        if (!isAsciiDigits(rest[0..dash])) return false;
        break :blk rest[dash + 1 ..];
    } else return false;

    const dash1 = std.mem.indexOfScalar(u8, after_kind, '-') orelse return false;
    const pid_part = after_kind[0..dash1];
    const after_pid = after_kind[dash1 + 1 ..];
    const dash2 = std.mem.indexOfScalar(u8, after_pid, '-') orelse return false;
    const nonce_part = after_pid[0..dash2];
    const seq_part = after_pid[dash2 + 1 ..];
    return isAsciiDigits(pid_part) and isLowerHex(nonce_part) and isAsciiDigits(seq_part);
}

fn ensureParentDir(io: std.Io, dir: []const u8) anyerror!void {
    const trimmed = std.mem.trimEnd(u8, dir, "/\\");
    if (trimmed.len == 0) return;
    if (@import("builtin").os.tag == .windows and trimmed.len == 2 and trimmed[1] == ':') return;
    const is_scratch = isScratchName(trimmed);
    const perms: std.Io.Dir.Permissions = if (is_scratch) scratch_dir_permissions else .default_dir;
    if (is_scratch) {
        if (std.fs.path.dirname(trimmed)) |grand| {
            if (grand.len > 0 and !std.mem.eql(u8, grand, trimmed) and isScratchName(grand)) {
                try ensureParentDir(io, grand);
            }
        }
    }
    const cwd = std.Io.Dir.cwd();
    cwd.createDir(io, trimmed, perms) catch |err| {
        const e: anyerror = err;
        if (e == error.PathAlreadyExists) {
            if (is_scratch) try verifyPrivateScratchDir(trimmed);
            return;
        }
        if (e == error.FileNotFound) {
            const grand = std.fs.path.dirname(trimmed) orelse return error.NoScratchDir;
            if (grand.len == 0 or std.mem.eql(u8, grand, trimmed)) return error.NoScratchDir;
            try ensureParentDir(io, grand);
            cwd.createDir(io, trimmed, perms) catch |retry_err| {
                const re: anyerror = retry_err;
                if (re == error.PathAlreadyExists) {
                    if (is_scratch) try verifyPrivateScratchDir(trimmed);
                    return;
                }
                if (re == error.AccessDenied or re == error.PermissionDenied or re == error.ReadOnlyFileSystem or re == error.NotDir) {
                    return error.NoScratchDir;
                }
                return retry_err;
            };
            return;
        }
        if (e == error.AccessDenied or e == error.PermissionDenied or e == error.ReadOnlyFileSystem or e == error.NotDir) {
            return error.NoScratchDir;
        }
        return err;
    };
}

/// Make the scratch directory `dir` exclusively at its leaf. Every missing `.zpq-*` scratch
/// ancestor created along the way uses `0700` permissions on POSIX, while existing user parent
/// directories are left untouched and never tightened. Returns `error.PathAlreadyExists` if the
/// leaf already exists.
pub fn createScratch(io: std.Io, dir: []const u8) !void {
    const trimmed = std.mem.trimEnd(u8, dir, "/\\");
    const leaf = if (trimmed.len == 0) dir else trimmed;
    const cwd = std.Io.Dir.cwd();
    if (std.fs.path.dirname(leaf)) |parent| {
        if (parent.len > 0 and !std.mem.eql(u8, parent, leaf) and isScratchName(parent)) {
            try ensureParentDir(io, parent);
        }
    }
    cwd.createDir(io, leaf, scratch_dir_permissions) catch |err| {
        const e: anyerror = err;
        if (e == error.FileNotFound) {
            const parent = std.fs.path.dirname(leaf) orelse return error.NoScratchDir;
            if (parent.len == 0 or std.mem.eql(u8, parent, leaf)) return error.NoScratchDir;
            try ensureParentDir(io, parent);
            cwd.createDir(io, leaf, scratch_dir_permissions) catch |retry_err| {
                const re: anyerror = retry_err;
                if (re == error.AccessDenied or re == error.PermissionDenied or re == error.ReadOnlyFileSystem or re == error.NotDir) return error.NoScratchDir;
                return retry_err;
            };
            return;
        }
        if (e == error.AccessDenied or e == error.PermissionDenied or e == error.ReadOnlyFileSystem or e == error.NotDir) return error.NoScratchDir;
        return err;
    };
}

/// Ensure a lazy-created scratch directory exists with private `0700` leaf permissions on POSIX.
/// On `PathAlreadyExists`, verifies `dir` (without following a leaf symlink) is an owned `0700`
/// directory created by the current effective UID, returning `error.NoScratchDir` for anything else
/// (loose directory, symlink, file, or foreign owner). Windows keeps the existing check.
pub fn ensureScratchDir(io: std.Io, dir: []const u8) !void {
    createScratch(io, dir) catch |err| {
        if (err == error.PathAlreadyExists) return verifyPrivateScratchDir(dir);
        return err;
    };
}

fn verifyPrivateScratchDir(dir: []const u8) error{NoScratchDir}!void {
    const builtin = @import("builtin");
    if (comptime builtin.os.tag == .windows or std.posix.mode_t == u0) return;
    const trimmed = std.mem.trimEnd(u8, dir, "/\\");
    const leaf = if (trimmed.len == 0) dir else trimmed;
    if (leaf.len == 0 or leaf.len >= std.posix.PATH_MAX or std.mem.indexOfScalar(u8, leaf, 0) != null) {
        return error.NoScratchDir;
    }
    var path_buf: [std.posix.PATH_MAX]u8 = undefined;
    @memcpy(path_buf[0..leaf.len], leaf);
    path_buf[leaf.len] = 0;
    const leaf_z: [*:0]const u8 = path_buf[0..leaf.len :0];

    if (comptime builtin.os.tag == .linux) {
        const linux = std.os.linux;
        var stx = std.mem.zeroes(linux.Statx);
        const flags: u32 = linux.AT.NO_AUTOMOUNT | linux.AT.SYMLINK_NOFOLLOW;
        const mask: linux.STATX = .{ .TYPE = true, .MODE = true, .UID = true };
        while (true) {
            switch (linux.errno(linux.statx(linux.AT.FDCWD, leaf_z, flags, mask, &stx))) {
                .SUCCESS => break,
                .INTR => continue,
                else => return error.NoScratchDir,
            }
        }
        if (!stx.mask.TYPE or !stx.mask.MODE or !stx.mask.UID) return error.NoScratchDir;
        const is_dir = (stx.mode & std.posix.S.IFMT) == std.posix.S.IFDIR;
        const owned = stx.uid == linux.geteuid();
        const private = (stx.mode & 0o077) == 0;
        if (!is_dir or !owned or !private) return error.NoScratchDir;
        return;
    }

    var st = std.mem.zeroes(std.posix.Stat);
    while (true) {
        switch (std.posix.errno(std.posix.system.fstatat(std.posix.AT.FDCWD, leaf_z, &st, std.posix.AT.SYMLINK_NOFOLLOW))) {
            .SUCCESS => break,
            .INTR => continue,
            else => return error.NoScratchDir,
        }
    }

    const is_dir = (st.mode & std.posix.S.IFMT) == std.posix.S.IFDIR;
    const owned = st.uid == std.posix.system.geteuid();
    const private = (st.mode & 0o077) == 0;
    if (!is_dir or !owned or !private) return error.NoScratchDir;
}

/// Resolve Windows' configured temporary directory without borrowing a process environment value.
pub fn scratchParentWindows(arena: std.mem.Allocator, leaves: []const []const u8, dir_hint: ?[]const u8) ![]const u8 {
    const api = struct {
        extern "kernel32" fn GetTempPathW(u32, [*]u16) callconv(.winapi) u32;
    };
    const wide = try arena.alloc(u16, 32768);
    defer arena.free(wide);
    const len = api.GetTempPathW(@intCast(wide.len), wide.ptr);
    if (len == 0 or len >= wide.len) return error.TempPathUnavailable;
    const temp = try std.unicode.wtf16LeToWtf8Alloc(arena, wide[0..len]);
    const preferred = dir_hint orelse temp;
    if (!readsFrom(leaves, preferred)) return preferred;
    return if (!readsFrom(leaves, temp)) temp else preferred;
}

/// Join a Windows scratch path while retaining drive and separator roots.
pub fn windowsScratchJoin(arena: std.mem.Allocator, parent: []const u8, name: []const u8) ![]const u8 {
    if (parent.len == 2 and parent[1] == ':') return std.fmt.allocPrint(arena, "{s}{s}", .{ parent, name });
    const trimmed = std.mem.trimEnd(u8, parent, "/\\");
    const base = if (trimmed.len == 0 or (trimmed.len == 2 and trimmed[1] == ':')) parent else trimmed;
    return std.fs.path.join(arena, &.{ base, name });
}

/// Whether a quoted path in the branches (a table, a glob, a join's other table) is in the directory `dir`.
fn readsFrom(leaves: []const []const u8, dir: []const u8) bool {
    for (leaves) |sql| {
        var i: usize = 0;
        while (i < sql.len) {
            if (sql[i] != '\'') {
                i += 1;
                continue;
            }
            const end = sql_setops.quotedEnd(sql, i);
            const text = sql[i + 1 .. @max(i + 1, end -| 1)];
            i = end;
            if (std.mem.indexOfScalar(u8, text, '/') == null and
                (@import("builtin").os.tag != .windows or std.mem.indexOfScalar(u8, text, '\\') == null) and !std.mem.endsWith(u8, text, ".parquet") and
                !std.mem.endsWith(u8, text, ".csv") and std.mem.indexOfScalar(u8, text, '*') == null) continue;
            const in_dir = std.fs.path.dirname(text) orelse ".";
            if (local_fs.sameFile(dir, in_dir) catch false) return true;
        }
    }
    return false;
}

/// Distinguishes the scratch directories one process names, so concurrent queries never share (or delete) one.
var next_scratch_seq: std.atomic.Value(u32) = .init(0);
/// When this process named its first scratch directory. A process killed mid-query leaves its directories behind, and a
/// later process can get its PID: the start time keeps the newcomer's names off the dead one's.
var scratch_nonce: std.atomic.Value(u64) = .init(0);

fn processNonce() u64 {
    const seen = scratch_nonce.load(.monotonic);
    if (seen != 0) return seen;
    const fresh: u64 = @as(u64, @bitCast(zpq.clock.bootNs())) | 1;
    return scratch_nonce.cmpxchgStrong(0, fresh, .monotonic, .monotonic) orelse fresh;
}

/// Shared scratch-directory path builder for setops, windows, CTEs, and NTILE stage rewrites.
pub fn scratchDirPath(
    arena: std.mem.Allocator,
    leaves: []const []const u8,
    dir_hint: ?[]const u8,
    prefix: []const u8,
) ![]const u8 {
    const env_tmp = if (std.c.getenv("TMPDIR")) |v| std.mem.span(v) else "";
    return scratchDirPathWith(arena, leaves, dir_hint, prefix, env_tmp);
}

fn scratchDirPathWith(
    arena: std.mem.Allocator,
    leaves: []const []const u8,
    dir_hint: ?[]const u8,
    prefix: []const u8,
    env_tmp: []const u8,
) ![]const u8 {
    const is_win = @import("builtin").os.tag == .windows;
    const parent = if (is_win)
        try scratchParentWindows(arena, leaves, dir_hint)
    else
        scratchParentWith(leaves, dir_hint, env_tmp) orelse "/tmp";
    const pid: u32 = if (is_win) std.os.windows.GetCurrentProcessId() else @bitCast(std.posix.system.getpid());
    const seq = next_scratch_seq.fetchAdd(1, .monotonic);
    const name = try std.fmt.allocPrint(arena, "{s}{d}-{x}-{d}", .{ prefix, pid, processNonce(), seq });
    const dir = if (is_win)
        try windowsScratchJoin(arena, parent, name)
    else
        try std.fmt.allocPrint(arena, "{s}/{s}", .{ std.mem.trimEnd(u8, parent, "/"), name });
    std.debug.assert(isScratchName(dir));
    return dir;
}

/// Create a validated scratch directory for staged queries (no quotes or `*` that would break SQL paths).
pub fn makeScratchDir(
    arena: std.mem.Allocator,
    io: std.Io,
    leaves: []const []const u8,
    dir_hint: ?[]const u8,
    prefix: []const u8,
    quote_err_msg: []const u8,
    stager: Stager,
) ![]const u8 {
    const max_attempts: usize = 8;
    for (0..max_attempts) |attempt| {
        const dir = try scratchDirPath(arena, leaves, dir_hint, prefix);
        if (std.mem.indexOfAny(u8, dir, "'*\"") != null) {
            stager.say(quote_err_msg);
            return error.BadArgs;
        }
        if (stager.mem_store != null) return dir;
        createScratch(io, dir) catch |err| {
            if (err == error.PathAlreadyExists and attempt + 1 < max_attempts) continue;
            return err;
        };
        return dir;
    }
    unreachable;
}

/// Run the combination `compound` writes and give the result to `stager.finish`.
pub fn run(
    gpa: std.mem.Allocator,
    io: std.Io,
    compound: sql_setops.Compound,
    dir_hint: ?[]const u8,
    stager: Stager,
) !void {
    return runWith(gpa, io, compound, dir_hint, stager, .{});
}

/// Run the combination `compound` writes with explicit preservation options.
pub fn runWith(
    gpa: std.mem.Allocator,
    io: std.Io,
    compound: sql_setops.Compound,
    dir_hint: ?[]const u8,
    stager: Stager,
    opts: RunOptions,
) !void {
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const dir = try makeScratchDir(
        arena,
        io,
        compound.leaves,
        dir_hint,
        ".zpq-setop-",
        "sql: set operations keep their scratch files beside the output; " ++
            "its directory name may not contain a quote or a *\n",
        stager,
    );
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    if (stager.mem_store) |store| {
        for (compound.leaves) |leaf_sql| try store.materializeAllInSql(io, leaf_sql, stager.threads);
    }
    var state: Run = .{
        .arena = arena,
        .dir = dir,
        .stager = stager,
        .leaves = compound.leaves,
        .preserve_required_i64 = opts.preserve_required_i64,
    };
    var result = try state.evalNode(compound.root);
    // A single branch (one grouping set) has not been through the pass that names its columns `__zs_c0`, `__zs_c1`, ...
    if (!result.prepared and !result.named) {
        const kinds = try arena.alloc(Kind, result.cols.len);
        for (result.cols, kinds) |c, *k| k.* = c.kind;
        result = try state.prepareWith(result, kinds, null, null);
    }
    const source = try state.glob(result.files);

    const bare = std.mem.trim(u8, compound.tail, " \t\r\n;").len == 0;
    const sql = if (result.named and bare)
        // Only a bare `SELECT *` copies pages. A tail may hold `ORDER BY 1`, which counts named columns, not a star.
        try std.fmt.allocPrint(arena, "SELECT * FROM '{s}'", .{source})
    else if (result.named)
        try std.fmt.allocPrint(arena, "SELECT {s} FROM '{s}' {s}", .{ try state.namedList(), source, compound.tail })
    else blk: {
        var select: std.ArrayList(u8) = .empty;
        for (state.names, 0..) |n, i| {
            if (i > 0) try select.appendSlice(arena, ", ");
            try select.print(arena, scratch_column ++ " AS {s}", .{ i, try quoted(arena, n) });
        }
        break :blk try std.fmt.allocPrint(arena, "SELECT {s} FROM '{s}' {s}", .{ select.items, source, compound.tail });
    };
    // The tail is the user's own ORDER BY, LIMIT and OFFSET, which no earlier parse has read.
    try stager.finish(stager.ptr, sql, .user);
}

fn silent(_: []const u8) void {}

test "two branches' column types unify as DuckDB does, or are refused by name" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    var state: Run = .{
        .arena = arena_state.allocator(),
        .dir = "",
        .stager = .{ .ptr = undefined, .stage = undefined, .finish = undefined, .say = silent },
        .leaves = &.{},
    };
    const int_col = [_]Col{.{ .name = "a", .kind = .int, .optional = true }};
    const double_col = [_]Col{.{ .name = "b", .kind = .double, .optional = false }};
    const text_col = [_]Col{.{ .name = "c", .kind = .varchar, .optional = true }};
    try std.testing.expect((try state.unify(&int_col, &int_col))[0] == .int);
    try std.testing.expect((try state.unify(&int_col, &double_col))[0] == .double);
    try std.testing.expect((try state.unify(&double_col, &int_col))[0] == .double);
    try std.testing.expectError(error.SetOperationTypes, state.unify(&int_col, &text_col));
    const dec_a = [_]Col{.{ .name = "d", .kind = .{ .decimal = .{ .precision = 9, .scale = 2 } }, .optional = true }};
    const dec_b = [_]Col{.{ .name = "d", .kind = .{ .decimal = .{ .precision = 18, .scale = 6 } }, .optional = true }};
    try std.testing.expect((try state.unify(&dec_a, &dec_a))[0] == .decimal);
    try std.testing.expectError(error.SetOperationTypes, state.unify(&dec_a, &dec_b));
    // A column zpq cannot rewrite must be nullable on both sides or neither.
    const float_null = [_]Col{.{ .name = "f", .kind = .{ .plain = "FLOAT" }, .optional = true }};
    const float_req = [_]Col{.{ .name = "f", .kind = .{ .plain = "FLOAT" }, .optional = false }};
    try std.testing.expect((try state.unify(&float_null, &float_null))[0] == .plain);
    try std.testing.expectError(error.SetOperationNullability, state.unify(&float_null, &float_req));
    // A bare NULL literal branch takes the other side's type for every rewritable kind, including DATE, TIMESTAMP and BOOLEAN.
    const nulls = [_]Col{.{ .name = "n", .kind = .int, .optional = true, .all_null = true, .null_literal = true }};
    const empty_int = [_]Col{.{ .name = "e", .kind = .int, .optional = true, .all_null = true }};
    const flag = [_]Col{.{ .name = "b", .kind = .boolean, .optional = true }};
    const day = [_]Col{.{ .name = "d", .kind = .date, .optional = true }};
    const ts = [_]Col{.{ .name = "t", .kind = .timestamp, .optional = true }};
    try std.testing.expect((try state.unify(&nulls, &text_col))[0] == .varchar);
    try std.testing.expect((try state.unify(&double_col, &nulls))[0] == .double);
    try std.testing.expect((try state.unify(&dec_b, &nulls))[0] == .decimal);
    try std.testing.expect((try state.unify(&nulls, &nulls))[0] == .int);
    try std.testing.expect((try state.unify(&nulls, &flag))[0] == .boolean);
    try std.testing.expect((try state.unify(&nulls, &day))[0] == .date);
    try std.testing.expect((try state.unify(&ts, &nulls))[0] == .timestamp);
    try std.testing.expectError(error.SetOperationTypes, state.unify(&nulls, &float_null));
    // An empty typed integer branch keeps widening to VARCHAR/DOUBLE/DECIMAL but refuses DATE/TIMESTAMP/BOOLEAN.
    try std.testing.expect((try state.unify(&empty_int, &text_col))[0] == .varchar);
    try std.testing.expectError(error.SetOperationTypes, state.unify(&empty_int, &flag));
    try std.testing.expectError(error.SetOperationTypes, state.unify(&empty_int, &day));
    try std.testing.expectError(error.SetOperationTypes, state.unify(&ts, &empty_int));
    // An integer column that does hold values is not that.
    try std.testing.expectError(error.SetOperationTypes, state.unify(&int_col, &day));
    try std.testing.expectError(error.SetOperationTypes, state.unify(&int_col, &flag));
}

test "a NULL literal item is known from the query, and a column named NULL is not one" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const found = nullItems(a, "SELECT id, NULL AS x, null, \"NULL\" AS y FROM 't.parquet'", 4).?;
    try std.testing.expectEqualSlices(bool, &.{ false, true, true, false }, found);
    // Anything it cannot line up with the file's columns says nothing.
    try std.testing.expect(nullItems(a, "SELECT * FROM 't.parquet'", 2) == null);
    try std.testing.expect(nullItems(a, "SELECT id, NULL AS x FROM 't.parquet'", 3) == null);
}

test "a column name is quoted as an identifier" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    try std.testing.expectEqualStrings("\"count(*)\"", try quoted(a, "count(*)"));
    try std.testing.expectEqualStrings("\"say \"\"hi\"\"\"", try quoted(a, "say \"hi\""));
}

test "scratch files do not go in a directory a branch reads from" {
    var tmp = @import("../zpq.zig").test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const here = try std.fmt.bufPrint(&buf, "{s}", .{tmp.path});
    const env_tmp = if (std.c.getenv("TMPDIR")) |v| std.mem.span(v) else "";
    const system_tmp = if (env_tmp.len > 0 and writable(env_tmp)) env_tmp else "/tmp";
    var q1: [320]u8 = undefined;
    const reads_here = try std.fmt.bufPrint(&q1, "SELECT x FROM '{s}/in.parquet' WHERE y > 1", .{here});
    try std.testing.expectEqualStrings(system_tmp, scratchParent(&.{reads_here}, here).?);
    var q2: [320]u8 = undefined;
    const reads_glob = try std.fmt.bufPrint(&q2, "SELECT x FROM '{s}/*.parquet'", .{here});
    try std.testing.expectEqualStrings(system_tmp, scratchParent(&.{ "SELECT 1 FROM 'elsewhere/a.parquet'", reads_glob }, here).?);
    // Another directory, or a string that is no path, leaves it where the output is.
    try std.testing.expectEqualStrings(here, scratchParent(&.{"SELECT x FROM 'elsewhere/in.parquet' WHERE s = 'a'"}, here).?);
    try std.testing.expectEqualStrings(system_tmp, scratchParent(&.{"SELECT x FROM 'a.parquet'"}, null).?);
}

extern "c" fn chmod(path: [*:0]const u8, mode: c_uint) c_int;

test "scratch goes in TMPDIR, not beside a read-only input, when there is no output directory" {
    if (comptime @import("builtin").os.tag == .windows) return;
    var tmp = @import("../zpq.zig").test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const ro = try std.fmt.allocPrintSentinel(a, "{s}/ro", .{tmp.path}, 0);
    const work = try std.fmt.allocPrintSentinel(a, "{s}/work", .{tmp.path}, 0);
    const long_name: [120]u8 = @splat('d');
    const long_dir = try std.fmt.allocPrint(a, "{s}/{s}", .{ tmp.path, &long_name });
    const missing = try std.fmt.allocPrint(a, "{s}/missing", .{tmp.path});
    const too_long = try a.alloc(u8, std.Io.Dir.max_path_bytes + 8);
    @memset(too_long, 'a');
    too_long[0] = '/';
    try std.Io.Dir.cwd().createDirPath(std.testing.io, ro);
    try std.Io.Dir.cwd().createDirPath(std.testing.io, work);
    try std.Io.Dir.cwd().createDirPath(std.testing.io, long_dir);
    try std.testing.expectEqual(@as(c_int, 0), chmod(ro, 0o555));
    defer _ = chmod(ro, 0o755);

    // Pass TMPDIR values directly rather than mutating the process environment with libc setenv/unsetenv:
    // unsetenv shifts the startup envp array in place and writes NULL into the fixed-length slice that
    // std.testing.environ captured at process start, crashing later test_scratch.tmpDir() calls at 0x0.
    const reads_ro = try std.fmt.allocPrint(a, "SELECT x FROM '{s}/in.parquet'", .{ro});
    const dir = try scratchDirPathWith(a, &.{reads_ro}, null, ".zpq-cte-", work);
    try std.testing.expect(std.mem.startsWith(u8, dir, work));
    try std.Io.Dir.cwd().createDirPath(std.testing.io, dir);
    const from_long = try scratchDirPathWith(a, &.{reads_ro}, null, ".zpq-cte-", long_dir);
    try std.testing.expect(std.mem.startsWith(u8, from_long, long_dir));
    // A TMPDIR that cannot be written, does not exist, or exceeds PATH_MAX is skipped for the next candidate.
    const is_root = if (comptime @import("builtin").os.tag == .linux)
        std.os.linux.geteuid() == 0
    else
        std.posix.system.geteuid() == 0;
    if (!is_root) {
        const other = try scratchDirPathWith(a, &.{reads_ro}, null, ".zpq-cte-", ro);
        try std.testing.expect(!std.mem.startsWith(u8, other, ro));
    }
    const from_missing = try scratchDirPathWith(a, &.{reads_ro}, null, ".zpq-cte-", missing);
    try std.testing.expect(std.mem.startsWith(u8, from_missing, "/tmp/.zpq-cte-"));
    const from_too_long = try scratchDirPathWith(a, &.{reads_ro}, null, ".zpq-cte-", too_long);
    try std.testing.expect(std.mem.startsWith(u8, from_too_long, "/tmp/.zpq-cte-"));
    // A directory that cannot be made is named for what it is, and only where a query makes it.
    if (!is_root) {
        try std.testing.expectError(error.NoScratchDir, createScratch(std.testing.io, try std.fmt.allocPrint(a, "{s}/sub", .{ro})));
    }
}

test "an input in /tmp does not stop scratch going in /tmp, with TMPDIR unset" {
    if (comptime @import("builtin").os.tag == .windows) return;
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const reads_tmp = "SELECT count(*) FROM '/tmp/in.parquet'";
    try std.testing.expectEqualStrings("/tmp", scratchParentWith(&.{reads_tmp}, null, "").?);
    const dir = try scratchDirPathWith(a, &.{reads_tmp}, null, ".zpq-cte-", "");
    try std.testing.expect(std.mem.startsWith(u8, dir, "/tmp/.zpq-cte-"));
}

test "two scratch directories named in one process differ" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const one = try scratchDirPath(a, &.{"SELECT 1"}, null, ".zpq-cte-");
    const two = try scratchDirPath(a, &.{"SELECT 1"}, null, ".zpq-cte-");
    try std.testing.expect(!std.mem.eql(u8, one, two));
}

test "a scratch directory is never one a killed process with this PID left behind" {
    if (comptime @import("builtin").os.tag == .windows) return;
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = zpq.test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    // What a dead process with our PID named, if it died before removing them: the next few names by PID and sequence.
    const pid: u32 = @bitCast(std.posix.system.getpid());
    const next = next_scratch_seq.load(.monotonic);
    for (next..next + 8) |seq| {
        const stale = try std.fmt.allocPrint(a, "{s}/.zpq-cte-{d}-{d}", .{ tmp.path, pid, seq });
        try std.Io.Dir.cwd().createDirPath(std.testing.io, stale);
    }
    for (0..8) |_| {
        const dir = try scratchDirPath(a, &.{"SELECT 1"}, tmp.path, ".zpq-cte-");
        try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, dir, .{}));
    }
}

test "review_windows: scratch uses the Windows temporary directory" {
    if (comptime @import("builtin").os.tag != .windows) return;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const parent = try scratchParentWindows(arena.allocator(), &.{}, null);
    try std.testing.expect(!std.mem.eql(u8, parent, "/tmp"));
    const a = arena.allocator();
    var tmp = @import("../zpq.zig").test_scratch.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try std.fmt.allocPrint(a, "{s}", .{tmp.path});
    const sql = try std.fmt.allocPrint(a, "SELECT * FROM '{s}\\no_extension'", .{dir});
    try std.testing.expect(readsFrom(&.{sql}, dir));
    try std.testing.expectEqualStrings("\\\\?\\C:\\scratch\\file.parquet", try windowsScratchJoin(a, "\\\\?\\C:\\scratch\\", "file.parquet"));
    try std.testing.expectEqualStrings("C:\\file.parquet", try windowsScratchJoin(a, "C:\\", "file.parquet"));
    try std.testing.expectEqualStrings("C:file.parquet", try windowsScratchJoin(a, "C:", "file.parquet"));
    try std.testing.expectEqualStrings("\\\\server\\share\\file.parquet", try windowsScratchJoin(a, "\\\\server\\share\\", "file.parquet"));
}

test "preserve_required_i64 keeps non-nullable INT64 only when all unified sides require it" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var state: Run = .{
        .arena = a,
        .dir = "/tmp",
        .stager = .{ .ptr = undefined, .stage = undefined, .finish = undefined, .say = silent },
        .leaves = &.{},
        .preserve_required_i64 = true,
    };
    const req = [_]Col{.{ .name = "cnt", .kind = .int, .optional = false, .required_i64 = true }};
    const opt = [_]Col{.{ .name = "cnt", .kind = .int, .optional = true, .required_i64 = false }};
    const k_both_req = try state.unifyKeepRequired(&req, &req);
    try std.testing.expect(k_both_req[0]);
    const k_mixed = try state.unifyKeepRequired(&req, &opt);
    try std.testing.expect(!k_mixed[0]);

    // A prepared REQUIRED column must match when both keep_req=true, and re-prepare when keep_req=false.
    const ds_req: Dataset = .{ .files = &.{"/tmp/a.parquet"}, .cols = &.{.{
        .name = "__zs_c0",
        .kind = .int,
        .optional = false,
        .required_i64 = true,
    }}, .prepared = true };
    const kinds = [_]Kind{.int};
    const reused = try state.prepareWith(ds_req, &kinds, k_both_req, null);
    try std.testing.expectEqualStrings("/tmp/a.parquet", reused.files[0]);
}

test "setops: createScratch rejects an existing directory with PathAlreadyExists" {
    if (comptime @import("builtin").os.tag == .windows) return;
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = zpq.test_scratch.tmpDir(.{});
    defer tmp.cleanup();

    const existing = try std.fmt.allocPrint(a, "{s}/existing", .{tmp.path});
    try std.Io.Dir.cwd().createDirPath(std.testing.io, existing);
    try std.testing.expectError(error.PathAlreadyExists, createScratch(std.testing.io, existing));
}

test "setops: createScratch rejects existing directory and makeScratchDir retries past EEXIST" {
    if (comptime @import("builtin").os.tag == .windows) return;
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = zpq.test_scratch.tmpDir(.{});
    defer tmp.cleanup();

    const existing = try std.fmt.allocPrint(a, "{s}/existing", .{tmp.path});
    try std.Io.Dir.cwd().createDirPath(std.testing.io, existing);
    try std.testing.expectError(error.PathAlreadyExists, createScratch(std.testing.io, existing));

    const pid: u32 = @bitCast(std.posix.system.getpid());
    const nonce = processNonce();
    const base_seq = next_scratch_seq.load(.monotonic);
    for (0..3) |off| {
        const collide = try std.fmt.allocPrint(a, "{s}/.zpq-setop-{d}-{x}-{d}", .{ tmp.path, pid, nonce, base_seq + off });
        try std.Io.Dir.cwd().createDirPath(std.testing.io, collide);
    }
    const stager: Stager = .{ .ptr = undefined, .stage = undefined, .finish = undefined, .say = silent };
    const created = try makeScratchDir(a, std.testing.io, &.{"SELECT 1"}, tmp.path, ".zpq-setop-", "quote err", stager);
    const expected = try std.fmt.allocPrint(a, "{s}/.zpq-setop-{d}-{x}-{d}", .{ tmp.path, pid, nonce, base_seq + 3 });
    try std.testing.expectEqualStrings(expected, created);
    try std.Io.Dir.cwd().access(std.testing.io, created, .{});

    const exhaust_seq = next_scratch_seq.load(.monotonic);
    for (0..8) |off| {
        const collide = try std.fmt.allocPrint(a, "{s}/.zpq-setop-{d}-{x}-{d}", .{ tmp.path, pid, nonce, exhaust_seq + off });
        try std.Io.Dir.cwd().createDirPath(std.testing.io, collide);
    }
    try std.testing.expectError(error.PathAlreadyExists, makeScratchDir(a, std.testing.io, &.{"SELECT 1"}, tmp.path, ".zpq-setop-", "quote err", stager));
}

test "setops: scratchDirPath matches isScratchName for every registered scratch prefix" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    for ([_][]const u8{
        ".zpq-cte-",
        ".zpq-setop-",
        ".zpq-ntile-",
        ".zpq-prefix-",
        ".zpq-value-",
        ".zpq-pipe-",
        ".zpq-window-0-",
        ".zpq-window-7-",
    }) |prefix| {
        const dir = try scratchDirPath(a, &.{"SELECT 1"}, "/tmp", prefix);
        try std.testing.expect(isScratchName(dir));
    }
}

test "setops: createScratch and ensureScratchDir create 0700 directories on POSIX" {
    if (comptime @import("builtin").os.tag == .windows or std.posix.mode_t == u0) return;
    // Process-wide umask mutation: safe under the serial test runner, not thread-safe.
    const prev_umask = std.c.umask(0o022);
    defer _ = std.c.umask(prev_umask);
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = zpq.test_scratch.tmpDir(.{});
    defer tmp.cleanup();

    const d1 = try std.fmt.allocPrint(a, "{s}/scratch-create", .{tmp.path});
    try createScratch(std.testing.io, d1);
    const st1 = try std.Io.Dir.cwd().statFile(std.testing.io, d1, .{});
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o700), st1.permissions.toMode() & 0o777);

    const d2 = try std.fmt.allocPrint(a, "{s}/scratch-ensure", .{tmp.path});
    try ensureScratchDir(std.testing.io, d2);
    try ensureScratchDir(std.testing.io, d2);
    const st2 = try std.Io.Dir.cwd().statFile(std.testing.io, d2, .{});
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o700), st2.permissions.toMode() & 0o777);
}

test "setops: ensureScratchDir refuses loose dir, symlink, and file on POSIX" {
    if (comptime @import("builtin").os.tag == .windows or std.posix.mode_t == u0) return;
    // Process-wide umask mutation: safe under the serial test runner, not thread-safe.
    const prev_umask = std.c.umask(0o000);
    defer _ = std.c.umask(prev_umask);
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = zpq.test_scratch.tmpDir(.{});
    defer tmp.cleanup();

    const loose_dir = try std.fmt.allocPrint(a, "{s}/loose-0777", .{tmp.path});
    try std.Io.Dir.cwd().createDir(std.testing.io, loose_dir, .fromMode(0o777));
    const loose_st = try std.Io.Dir.cwd().statFile(std.testing.io, loose_dir, .{});
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o777), loose_st.permissions.toMode() & 0o777);
    try std.testing.expectError(error.NoScratchDir, ensureScratchDir(std.testing.io, loose_dir));

    const target_dir = try std.fmt.allocPrint(a, "{s}/target-0700", .{tmp.path});
    try createScratch(std.testing.io, target_dir);
    const link_path = try std.fmt.allocPrint(a, "{s}/symlink-dir", .{tmp.path});
    try std.Io.Dir.cwd().symLink(std.testing.io, target_dir, link_path, .{});
    try std.testing.expectError(error.NoScratchDir, ensureScratchDir(std.testing.io, link_path));
    const link_slash = try std.fmt.allocPrint(a, "{s}/", .{link_path});
    try std.testing.expectError(error.NoScratchDir, ensureScratchDir(std.testing.io, link_slash));

    const file_path = try std.fmt.allocPrint(a, "{s}/plain-file", .{tmp.path});
    const f = try std.Io.Dir.cwd().createFile(std.testing.io, file_path, .{});
    f.close(std.testing.io);
    try std.testing.expectError(error.NoScratchDir, ensureScratchDir(std.testing.io, file_path));

    _ = std.c.umask(0o022);
    const own_dir = try std.fmt.allocPrint(a, "{s}/own-0700", .{tmp.path});
    try ensureScratchDir(std.testing.io, own_dir);
    try ensureScratchDir(std.testing.io, own_dir);
}

test "setops: isScratchName matches only generated scratch directory names" {
    try std.testing.expect(isScratchName(".zpq-cte-123-a1b2-0"));
    try std.testing.expect(isScratchName("/tmp/.zpq-setop-999-deadbeef01-42"));
    try std.testing.expect(isScratchName("/tmp/.zpq-ntile-1-0-0/"));
    try std.testing.expect(isScratchName("/tmp/.zpq-prefix-42-f-7"));
    try std.testing.expect(isScratchName("/tmp/.zpq-window-0-42-ff01-3"));
    try std.testing.expect(isScratchName("/tmp/.zpq-window-12-42-ff01-3"));

    try std.testing.expect(!isScratchName(""));
    try std.testing.expect(!isScratchName(".zpq-results"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-proj"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-cte-nested"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-cte-123"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-cte-123-xyz-0"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-cte-123-AB-0"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-cte--ab-0"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-window--1-ab-0"));
    try std.testing.expect(!isScratchName("/tmp/.zpq-other-123-ab-0"));
    try std.testing.expect(!isScratchName("/tmp/results"));
}

test "setops: nested scratch creation creates 0700 parents under umask 0022 and preserves user .zpq-* output dirs" {
    if (comptime @import("builtin").os.tag == .windows or std.posix.mode_t == u0) return;
    // Process-wide umask mutation: safe under the serial test runner, not thread-safe.
    const prev_umask = std.c.umask(0o022);
    defer _ = std.c.umask(prev_umask);
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = zpq.test_scratch.tmpDir(.{});
    defer tmp.cleanup();

    // 1. Nested `.zpq-cte-*/.zpq-window-*`: missing generated scratch parent must be created 0700.
    const nested_parent = try std.fmt.allocPrint(a, "{s}/.zpq-cte-100-ab01-0", .{tmp.path});
    const nested_child = try std.fmt.allocPrint(a, "{s}/.zpq-window-0-100-ab01-1", .{nested_parent});
    try createScratch(std.testing.io, nested_child);
    const st_parent = try std.Io.Dir.cwd().statFile(std.testing.io, nested_parent, .{});
    const st_child = try std.Io.Dir.cwd().statFile(std.testing.io, nested_child, .{});
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o700), st_parent.permissions.toMode() & 0o777);
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o700), st_child.permissions.toMode() & 0o777);
    try ensureScratchDir(std.testing.io, nested_parent);

    // 2. Non-scratch missing parent (like a user `-o` dir, even starting with `.zpq-`) keeps standard umask perms.
    const user_out = try std.fmt.allocPrint(a, "{s}/user-out", .{tmp.path});
    const user_cte = try std.fmt.allocPrint(a, "{s}/.zpq-cte-101-ab01-0", .{user_out});
    const user_win = try std.fmt.allocPrint(a, "{s}/.zpq-window-0-101-ab01-1", .{user_cte});
    try createScratch(std.testing.io, user_win);
    const st_uout = try std.Io.Dir.cwd().statFile(std.testing.io, user_out, .{});
    const st_ucte = try std.Io.Dir.cwd().statFile(std.testing.io, user_cte, .{});
    const st_uwin = try std.Io.Dir.cwd().statFile(std.testing.io, user_win, .{});
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o755), st_uout.permissions.toMode() & 0o777);
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o700), st_ucte.permissions.toMode() & 0o777);
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o700), st_uwin.permissions.toMode() & 0o777);

    // 3. F1: existing 0755 `.zpq-results`, missing `.zpq-results-miss`, and missing `.zpq-proj/res`
    // behave identically to ordinary user directories under umask 0022 and 0002.
    const existing_res = try std.fmt.allocPrint(a, "{s}/.zpq-results", .{tmp.path});
    try std.Io.Dir.cwd().createDir(std.testing.io, existing_res, .default_dir);
    try createScratch(std.testing.io, try std.fmt.allocPrint(a, "{s}/.zpq-cte-102-ab01-0/.zpq-window-0-102-ab01-1", .{existing_res}));
    const st_existing_res = try std.Io.Dir.cwd().statFile(std.testing.io, existing_res, .{});
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o755), st_existing_res.permissions.toMode() & 0o777);

    const miss_res = try std.fmt.allocPrint(a, "{s}/.zpq-results-miss", .{tmp.path});
    try createScratch(std.testing.io, try std.fmt.allocPrint(a, "{s}/.zpq-cte-103-ab01-0/.zpq-window-0-103-ab01-1", .{miss_res}));
    const st_miss_res = try std.Io.Dir.cwd().statFile(std.testing.io, miss_res, .{});
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o755), st_miss_res.permissions.toMode() & 0o777);

    _ = std.c.umask(0o002);
    const proj_dir = try std.fmt.allocPrint(a, "{s}/.zpq-proj", .{tmp.path});
    const proj_sub = try std.fmt.allocPrint(a, "{s}/res", .{proj_dir});
    const proj_cte = try std.fmt.allocPrint(a, "{s}/.zpq-cte-104-ab01-0", .{proj_sub});
    try createScratch(std.testing.io, try std.fmt.allocPrint(a, "{s}/.zpq-window-0-104-ab01-1", .{proj_cte}));
    const st_proj = try std.Io.Dir.cwd().statFile(std.testing.io, proj_dir, .{});
    const st_proj_sub = try std.Io.Dir.cwd().statFile(std.testing.io, proj_sub, .{});
    const st_proj_cte = try std.Io.Dir.cwd().statFile(std.testing.io, proj_cte, .{});
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o775), st_proj.permissions.toMode() & 0o777);
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o775), st_proj_sub.permissions.toMode() & 0o777);
    try std.testing.expectEqual(@as(std.posix.mode_t, 0o700), st_proj_cte.permissions.toMode() & 0o777);
    _ = std.c.umask(0o022);

    // 4. Attacker-planted loose generated `.zpq-*` parent or symlink parent is refused BEFORE creating child.
    const loose_parent = try std.fmt.allocPrint(a, "{s}/.zpq-cte-105-ab01-0", .{tmp.path});
    try std.Io.Dir.cwd().createDir(std.testing.io, loose_parent, .default_dir);
    const loose_child = try std.fmt.allocPrint(a, "{s}/.zpq-window-0-105-ab01-1", .{loose_parent});
    try std.testing.expectError(error.NoScratchDir, createScratch(std.testing.io, loose_child));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, loose_child, .{}));

    const link_parent = try std.fmt.allocPrint(a, "{s}/.zpq-cte-106-ab01-0", .{tmp.path});
    try std.Io.Dir.cwd().symLink(std.testing.io, nested_parent, link_parent, .{});
    const link_child = try std.fmt.allocPrint(a, "{s}/.zpq-window-0-106-ab01-1", .{link_parent});
    try std.testing.expectError(error.NoScratchDir, createScratch(std.testing.io, link_child));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(std.testing.io, link_child, .{}));
}

test "setops: bare NULL literal unifies with boolean/date/timestamp but empty typed integer does not" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const noop = struct {
        fn stage(_: *anyopaque, _: []const u8, _: []const u8, _: bool) anyerror!void {}
        fn finish(_: *anyopaque, _: []const u8, _: Origin) anyerror!void {}
        fn say(_: []const u8) void {}
    };
    var dummy: u8 = 0;
    var r: Run = .{
        .arena = a,
        .dir = "",
        .stager = .{ .ptr = &dummy, .stage = noop.stage, .finish = noop.finish, .say = noop.say },
        .leaves = &.{},
    };
    const bare_null: Col = .{ .name = "v", .kind = .int, .optional = true, .all_null = true, .null_literal = true };
    const empty_int: Col = .{ .name = "v", .kind = .int, .optional = true, .all_null = true, .null_literal = false };
    const typed_bool: Col = .{ .name = "v", .kind = .boolean, .optional = true };
    const typed_date: Col = .{ .name = "v", .kind = .date, .optional = true };
    const typed_ts: Col = .{ .name = "v", .kind = .timestamp, .optional = true };
    const typed_varchar: Col = .{ .name = "v", .kind = .varchar, .optional = true };

    for ([_]Kind{ .boolean, .date, .timestamp }) |target| {
        const rhs: Col = .{ .name = "v", .kind = target, .optional = true };
        try std.testing.expectEqual(target, (try r.unify(&.{bare_null}, &.{rhs}))[0]);
        try std.testing.expectEqual(target, (try r.unify(&.{rhs}, &.{bare_null}))[0]);
        try std.testing.expectError(error.SetOperationTypes, r.unify(&.{empty_int}, &.{rhs}));
        try std.testing.expectError(error.SetOperationTypes, r.unify(&.{rhs}, &.{empty_int}));
    }
    // Empty typed integer keeps existing widening to VARCHAR/DOUBLE/DECIMAL.
    try std.testing.expectEqual(Kind.varchar, (try r.unify(&.{empty_int}, &.{typed_varchar}))[0]);
    // Combining bare NULL with an empty typed integer clears null_literal via bothNull.
    const mixed = try bothNull(a, &.{bare_null}, &.{empty_int});
    try std.testing.expect(mixed[0].all_null);
    try std.testing.expect(!mixed[0].null_literal);
    try std.testing.expectError(error.SetOperationTypes, r.unify(mixed, &.{typed_bool}));
    try std.testing.expectError(error.SetOperationTypes, r.unify(mixed, &.{typed_date}));
    try std.testing.expectError(error.SetOperationTypes, r.unify(mixed, &.{typed_ts}));
    // Combining two bare NULLs preserves null_literal.
    const two_nulls = try bothNull(a, &.{bare_null}, &.{bare_null});
    try std.testing.expect(two_nulls[0].null_literal);
    try std.testing.expectEqual(Kind.boolean, (try r.unify(two_nulls, &.{typed_bool}))[0]);
}

test "setops: readColumns and unify accept equivalent v1/v2 annotations and refuse UTC vs local" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const noop = struct {
        fn stage(_: *anyopaque, _: []const u8, _: []const u8, _: bool) anyerror!void {}
        fn finish(_: *anyopaque, _: []const u8, _: Origin) anyerror!void {}
        fn say(_: []const u8) void {}
    };
    var dummy: u8 = 0;
    var r: Run = .{
        .arena = a,
        .dir = "",
        .stager = .{ .ptr = &dummy, .stage = noop.stage, .finish = noop.finish, .say = noop.say },
        .leaves = &.{},
    };
    const v1 = try readColumns(a, "ci/fixtures/parquet/union_ann_v1.parquet");
    const v2 = try readColumns(a, "ci/fixtures/parquet/union_ann_v2.parquet");
    const v2_dual = try readColumns(a, "ci/fixtures/parquet/union_ann_v2_dual.parquet");

    // First 8 columns (id, ts_us, ts_ms, tm_us, tm_ms, u32, u8, js) match across v1, v2, and v2_dual.
    _ = try r.unify(v1[0..8], v2[0..8]);
    _ = try r.unify(v1[0..8], v2_dual[0..8]);
    _ = try r.unify(v2[0..8], v2_dual[0..8]);

    // UTC legacy ts_us (v1[1]) and modern UTC ts_us (v2[1]) must not unify with local ts_us_local (v2_dual[8]).
    const ts_loc = v2_dual[8];
    try std.testing.expectEqualStrings("ts_us_local", ts_loc.name);
    try std.testing.expectError(error.SetOperationTypes, r.unify(&.{v1[1]}, &.{ts_loc}));
    try std.testing.expectError(error.SetOperationTypes, r.unify(&.{v2[1]}, &.{ts_loc}));

    // UTC legacy tm_us (v1[3]) and modern UTC tm_us (v2[3]) must not unify with local tm_us_local (v2_dual[9]).
    const tm_loc = v2_dual[9];
    try std.testing.expectEqualStrings("tm_us_local", tm_loc.name);
    try std.testing.expectError(error.SetOperationTypes, r.unify(&.{v1[3]}, &.{tm_loc}));
    try std.testing.expectError(error.SetOperationTypes, r.unify(&.{v2[3]}, &.{tm_loc}));
}

test "setops: matchesNamed skips prepareWith only when declarations and names match" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const r: Run = .{
        .arena = arena_state.allocator(),
        .dir = "",
        .stager = .{ .ptr = undefined, .stage = undefined, .finish = undefined, .say = silent },
        .leaves = &.{},
        .names = &.{ "k", "p" },
        .unique_names = true,
    };
    const dec: Kind = .{ .decimal = .{ .precision = 7, .scale = 2 } };
    const ke: schema.SchemaElement = .{
        .type = .INT64,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "k",
        .num_children = 0,
        .scale = null,
        .precision = null,
        .field_id = null,
        .logical_type = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = true } },
    };
    const pe: schema.SchemaElement = .{
        .type = .INT32,
        .type_length = null,
        .repetition_type = .OPTIONAL,
        .name = "p",
        .num_children = 0,
        .scale = 2,
        .precision = 7,
        .field_id = null,
        .converted_type = .DECIMAL,
    };
    const ok = [_]Col{
        .{ .name = "k", .kind = .int, .optional = true, .elem = ke },
        .{ .name = "p", .kind = dec, .optional = true, .elem = pe },
    };
    const ds: Dataset = .{ .files = &.{"a.parquet"}, .cols = &ok, .prepared = false };
    const kinds = [_]Kind{ .int, dec };
    try std.testing.expect(r.matchesNamed(ds, ds, &kinds));
    // Mismatched width, nullability, physical type, name, bare NULL, nested (null elem), or duplicate names decline.
    var bad_cases = [_][2]Col{ ok, ok, ok, ok, ok, ok };
    bad_cases[0][0].elem.?.type = .INT32;
    bad_cases[1][0].elem.?.repetition_type = .REQUIRED;
    bad_cases[2][1].elem.?.type = .INT64;
    bad_cases[3][0].name = "other";
    bad_cases[4][0].null_literal = true;
    bad_cases[5][0].elem = null;
    for (&bad_cases) |*bc| {
        try std.testing.expect(!r.matchesNamed(ds, .{ .files = &.{"b"}, .cols = bc, .prepared = false }, &kinds));
    }
    try std.testing.expect(!Run.hasUniqueNames(&.{ "a", "A" }));
}
