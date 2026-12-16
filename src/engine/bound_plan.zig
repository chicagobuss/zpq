//! Query-local handoff from a frontend binder to I/O planning and execution.
const std = @import("std");
const schema = @import("../core/schema.zig");
const metadata = @import("../core/parquet/metadata.zig");
const expr_ast = @import("../core/expr/ast.zig");
const filter_ast = @import("../core/filter/ast.zig");
const consumer = @import("../core/consumer.zig");
const scan_types = @import("../core/scan/types.zig");
const Diag = @import("../core/diag.zig").Diag;
const syntax = @import("../core/expr/syntax.zig");
const program = @import("../core/expr/program.zig");
const memory = @import("../core/memory.zig");

pub const Kind = enum { rows, scalar, grouped };
pub const Aggregate = scan_types.BoundAggregate;

pub const RowSortKey = struct {
    spec: consumer.OutputCol,
    descending: bool,
    unsigned: bool,
    nulls_first: bool = false,
};

pub const Projection = struct {
    select_items: ?[]expr_ast.SelectItem = null,
    filter: ?filter_ast.Filter = null,
    row_keys: []const RowSortKey = &.{},
    /// Whole nested fields keep the original lossless column-copy path.
    kept_set: ?[]const bool = null,
};

pub const Query = union(enum) {
    aggregate: scan_types.BoundAggregate,
    projection: Projection,

    pub fn filter(self: *const Query) ?filter_ast.Filter {
        return switch (self.*) {
            .aggregate => |a| a.filter,
            .projection => |p| p.filter,
        };
    }
};

pub const Options = struct {
    trust_stats: bool,
    nested_output: bool,
};

/// Immutable syntax may be reused; the cache belongs to one invocation, never to this source.
pub const Source = struct {
    context: *const anyopaque,
    kind: Kind,
    // Frontend extensions have their own binding errors; this stored callback preserves them unchanged.
    bind_fn: *const fn (*const anyopaque, std.mem.Allocator, *const schema.FileMetaData, ?*Diag, Options) anyerror!Query,
    /// The query's join: the engine reads its builds and extends the probe's schema before anything binds
    /// (`engine/join.zig`).
    join: ?*const syntax.Join = null,
    /// The source's bind leaves its trees final and tied to their program (the join's, which copies the calls it binds
    /// into a group-join): the cache neither rewrites them nor builds a program again.
    settled: bool = false,
    /// The rows are a hash join's, which the aggregate folds as they come (`join_fold.zig`): the engine opens no input.
    hash_join: ?*const @import("sql_join_run.zig").HashJoin = null,
};

pub const Cache = struct {
    /// The query's ledger, once the query has one: the programs of what this cache binds draw from it
    /// (`attachProgram`). Null before, and where no ledger reaches the bind: no program is built, and the trees answer.
    ledger: ?*memory.SharedBudget = null,
    /// What the programs this cache built hold on `ledger`, given back by `releaseProgram` when the query ends.
    held: usize = 0,
    /// `Context.tuning.tree_plans`: the programs this cache builds plan from the trees.
    tree_plans: bool = false,
    query: ?Query = null,
    schema_items: []const schema.SchemaElement = &.{},
    extra: ?*Entry = null,

    const Entry = struct { query: Query, schema_items: []const schema.SchemaElement, next: ?*Entry };

    fn sameBinding(a: []const schema.SchemaElement, b: []const schema.SchemaElement) bool {
        if (a.ptr == b.ptr and a.len == b.len) return true;
        if (metadata.schemaMismatch(a, b, .exact) != null) return false;
        // Output labels retain the first input's spelling even when schemas compare case-insensitively.
        for (a[@min(a.len, 1)..], b[@min(b.len, 1)..]) |x, y| if (!std.mem.eql(u8, x.name, y.name)) return false;
        return true;
    }

    fn bind(
        self: *Cache,
        source: Source,
        arena: std.mem.Allocator,
        meta: *const schema.FileMetaData,
        diag: ?*Diag,
        options: Options,
    ) !Query {
        var query = try source.bind_fn(source.context, arena, meta, diag, options);
        switch (query) {
            .projection => if (source.kind != .rows) return error.InvalidBoundPlan,
            .aggregate => |a| {
                if (source.kind == .rows or (a.keys != null) != (source.kind == .grouped))
                    return error.InvalidBoundPlan;
                if ((a.keys == null) != (a.outputs == null)) return error.InvalidBoundPlan;
            },
        }
        if (source.settled) return query;
        if (options.trust_stats) switch (query) {
            .aggregate => |*a| if (a.filter) |f| {
                a.filter = try filter_ast.trustStats(arena, f);
            },
            .projection => |*p| if (p.filter) |f| {
                p.filter = try filter_ast.trustStats(arena, f);
            },
        };
        self.held += try attachProgram(arena, meta, &query, self.ledger, self.tree_plans);
        return query;
    }

    /// Build the program of this bound query beside its trees and tie them to it. The trees are final here (the
    /// filter's trust rewrite has run), so every root is a node of the program the plan-time passes read.
    fn attachProgram(
        arena: std.mem.Allocator,
        meta: *const schema.FileMetaData,
        query: *const Query,
        ledger: ?*memory.SharedBudget,
        tree_plans: bool,
    ) !usize {
        const opts: program.Options = .{ .budget = ledger, .tree_plans = tree_plans };
        switch (query.*) {
            .aggregate => |*a| {
                const roots: program.AggregateRoots = .{
                    .calls = a.calls,
                    .keys = a.keys orelse &.{},
                    .filter = if (a.filter) |*f| f else null,
                };
                return roots.attachWith(arena, meta, opts);
            },
            .projection => |*p| {
                const keys = try arena.alloc(*const expr_ast.Expr, p.row_keys.len);
                var n: usize = 0;
                for (p.row_keys) |*key| switch (key.spec) {
                    .computed => |*c| {
                        keys[n] = &c.expr;
                        n += 1;
                    },
                    .passthrough => {},
                };
                const roots: program.RowRoots = .{
                    .items = p.select_items orelse &.{},
                    .filter = if (p.filter) |*f| f else null,
                    .sort_keys = keys[0..n],
                };
                return roots.attachWith(arena, meta, opts);
            },
        }
    }

    /// Every bound aggregate with `extra` as its first AND conjunct: a condition the engine learned from the data that
    /// no row the answer comes from fails (`join_topk.zig`). First, so the rows it passes over are not looked up; a
    /// join's lookups keep their order, the main one last.
    pub fn narrow(self: *Cache, arena: std.mem.Allocator, extra: filter_ast.Filter) !void {
        if (self.query) |*q| try narrowQuery(arena, q, extra);
        var entry = self.extra;
        while (entry) |e| : (entry = e.next) try narrowQuery(arena, &e.query, extra);
    }

    fn narrowQuery(arena: std.mem.Allocator, query: *Query, extra: filter_ast.Filter) !void {
        const a = switch (query.*) {
            .aggregate => |*a| a,
            .projection => return,
        };
        const base = a.filter orelse {
            a.filter = extra;
            return;
        };
        const chain = base == .and_filter and base.and_filter.in_set == null and !base.and_filter.null_member;
        const kids = try arena.alloc(filter_ast.Filter, (if (chain) base.and_filter.children.len else 1) + 1);
        kids[0] = extra;
        if (chain) @memcpy(kids[1..], base.and_filter.children) else kids[1] = base;
        a.filter = .{ .and_filter = .{ .children = kids } };
    }

    /// Give back what this cache's programs hold on the query's ledger: the query is over with them.
    pub fn releaseProgram(self: *Cache) void {
        if (self.ledger) |l| l.release(self.held);
        self.held = 0;
    }

    pub fn get(
        self: *Cache,
        source: Source,
        arena: std.mem.Allocator,
        meta: *const schema.FileMetaData,
        diag: ?*Diag,
        options: Options,
    ) !*const Query {
        if (self.query == null) {
            self.query = try self.bind(source, arena, meta, diag, options);
            self.schema_items = meta.schema.items;
        }
        if (sameBinding(self.schema_items, meta.schema.items)) return &self.query.?;
        var entry = self.extra;
        while (entry) |e| : (entry = e.next) {
            if (sameBinding(e.schema_items, meta.schema.items)) return &e.query;
        }
        // Bind each distinct schema as the legacy per-input planner did; never reuse an INT32 proof for INT64.
        // Consumers retain their schema validation and diagnostics, including errors from binding a missing column.
        const query = try self.bind(source, arena, meta, diag, options);
        const e = try arena.create(Entry);
        e.* = .{ .query = query, .schema_items = meta.schema.items, .next = self.extra };
        self.extra = e;
        return &e.query;
    }
};
