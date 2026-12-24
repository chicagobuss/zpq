//! One semantic binder for single-table expressions, filters, and aggregates.
//!
//! Frontends (SQL, flags, CSV, WASM) parse once into `ParsedQuery` carrying
//! their `Rules` dialect and any deferred fragment parse failure (with its
//! diagnostic). `bindAggregate` binds through a slot-based `Resolver` in the
//! dialect's `bind_order`, attaches the expression program once, and produces a
//! complete `BoundAggregate` with its typed `ResultLayout` (including derived
//! `cut_order` and pre-compiled `PostPlan`).
const std = @import("std");
const schema = @import("schema.zig");
const metadata = @import("parquet/metadata.zig");
const diag_mod = @import("diag.zig");
const Diag = diag_mod.Diag;
const memory = @import("memory.zig");
const syntax = @import("expr/syntax.zig");
const expr_ast = @import("expr/ast.zig");
const expr_agg = @import("expr/agg.zig");
const expr_parser = @import("expr/parser.zig");
const program = @import("expr/program.zig");
const program_check = @import("expr/program_check.zig");
const filter_ast = @import("filter/ast.zig");
const filter_parser = @import("filter/parser.zig");
const scan_types = @import("scan/types.zig");
const scan_binding = @import("scan/binding.zig");
const result_program = @import("result_program.zig");

pub const rules_mod = @import("rules.zig");
pub const Rules = rules_mod.Rules;
pub const Dialect = rules_mod.Dialect;
pub const resolver_mod = @import("resolver.zig");
pub const Resolver = resolver_mod.Resolver;
pub const SingleTableResolver = resolver_mod.SingleTableResolver;
pub const ColumnRef = resolver_mod.ColumnRef;
pub const ResolvedColumn = resolver_mod.ResolvedColumn;

pub const ParseFailure = struct {
    err: anyerror,
    diag: Diag = .{},
};

pub const FilterFragment = struct {
    pred: ?syntax.Predicate = null,
    parse_err: ?*const ParseFailure = null,
};

pub const KeysFragment = struct {
    items: []const syntax.SelectItem = &.{},
    tail_err: ?*const ParseFailure = null,
};

pub const CallsFragment = struct {
    calls: []const syntax.Aggregate = &.{},
    tail_err: ?*const ParseFailure = null,
};

fn saveFailure(arena: std.mem.Allocator, err: anyerror, diag: Diag) error{OutOfMemory}!*const ParseFailure {
    const slot = try arena.create(ParseFailure);
    slot.* = .{ .err = err, .diag = diag };
    return slot;
}

pub const Kind = enum { rows, scalar, grouped };

pub const FlagInput = struct {
    aggregate: ?[]const u8 = null,
    group_by: ?[]const u8 = null,
    filter: ?[]const u8 = null,
    column_order: ?[]const u8 = null,
    result_order: expr_ast.ResultOrder = .{},
    rules: Rules = Rules.flags,
};

/// Parsed once at the door; immutable across multi-file and CSV re-binds.
pub const ParsedQuery = struct {
    rules: Rules,
    is_aggregate: bool,
    filter: FilterFragment = .{},
    keys: ?KeysFragment = null,
    calls: CallsFragment = .{},
    columns: []const syntax.Column = &.{},
    hidden: []const syntax.Column = &.{},
    column_order: ?[]const u8 = null,
    result_order: expr_ast.ResultOrder = .{},
    join: ?*const syntax.Join = null,

    pub fn kind(self: *const ParsedQuery) Kind {
        if (!self.is_aggregate) return .rows;
        return if (self.keys != null) .grouped else .scalar;
    }

    /// Parse raw CLI/service flag fragments once, retaining valid leading
    /// prefixes and pending parse diagnostics so `bindAggregate` reports errors
    /// in default-Linux `filter -> keys -> calls` order and lets file-open and
    /// CSV refusals fire before bind errors.
    pub fn parseFlags(arena: std.mem.Allocator, input: FlagInput) error{OutOfMemory}!ParsedQuery {
        const is_agg = input.group_by != null or input.aggregate != null;
        var filter: FilterFragment = .{};
        if (input.filter) |fs| if (fs.len > 0) {
            var fdiag: Diag = .{};
            if (filter_parser.parseSyntaxWithDiag(arena, fs, &fdiag)) |pred| {
                filter.pred = pred;
            } else |err| {
                if (err == error.OutOfMemory) return error.OutOfMemory;
                filter.parse_err = try saveFailure(arena, err, fdiag);
            }
        };
        var keys: ?KeysFragment = null;
        if (input.group_by) |gb| {
            const pref = try expr_parser.parseSelectSyntaxPrefix(arena, gb);
            keys = .{
                .items = pref.items,
                .tail_err = if (pref.tail_err) |te| try saveFailure(arena, te.err, te.diag) else null,
            };
        }
        var calls: CallsFragment = .{};
        if (input.aggregate) |agg_str| {
            const trimmed = std.mem.trim(u8, agg_str, " \t\r\n");
            if (input.group_by != null and trimmed.len == 0) {
                calls = .{};
            } else {
                const pref = try expr_parser.parseAggSyntaxPrefix(arena, agg_str);
                calls = .{
                    .calls = pref.calls,
                    .tail_err = if (pref.tail_err) |te| try saveFailure(arena, te.err, te.diag) else null,
                };
            }
        }
        return .{
            .rules = input.rules,
            .is_aggregate = is_agg,
            .filter = filter,
            .keys = keys,
            .calls = calls,
            .column_order = input.column_order,
            .result_order = input.result_order,
        };
    }

    pub fn fromSyntax(
        query: *const syntax.Query,
        rules: Rules,
        result_order: expr_ast.ResultOrder,
        column_order: ?[]const u8,
    ) ParsedQuery {
        return .{
            .rules = rules,
            .is_aggregate = query.aggregate,
            .filter = .{ .pred = query.filter },
            .keys = if (query.keys) |ks| .{ .items = ks } else null,
            .calls = .{ .calls = query.calls },
            .columns = query.columns,
            .hidden = query.hidden,
            .column_order = column_order,
            .result_order = result_order,
            .join = if (query.join) |*j| j else null,
        };
    }
};

/// Result layout bound once alongside the scan's calls, filter, and keys.
pub const ResultLayout = struct {
    visible_count: ?usize = null,
    scan_types: []const scan_types.GroupColType = &.{},
    agg_sources: []const ?schema.SchemaElement = &.{},
    select_cols: []const expr_ast.SelectColumn = &.{},
    semantic_order: expr_ast.ResultOrder = .{},
    cut_order: expr_ast.ResultOrder = .{},
    post_plan: ?result_program.PostPlan = null,
    /// Non-OOM refusal from pre-compiling `PostPlan` at bind time, surfaced in `ResultProgram.finishPost`
    /// (after execution starts) so post-aggregate refusals keep their pre-1A exit codes and `--explain`
    /// behavior.
    post_plan_err: ?result_program.Error = null,
    cut: scan_binding.CutShape = .none,
};

pub const BoundAggregate = scan_types.BoundAggregate;

pub const BindOptions = struct {
    trust_stats: bool = false,
    ledger: ?*memory.SharedBudget = null,
    tree_plans: bool = false,
    /// When false, the caller attaches the expression program after its own tree rewrites and calls
    /// `scan_binding.refuseRepeated` (as `engine/join.zig` does).
    attach_program: bool = true,
    diag: ?*Diag = null,
};

fn fail(diag: ?*Diag, failure: ParseFailure) anyerror {
    if (diag) |d| d.* = failure.diag;
    return failure.err;
}

fn bindFilterFragment(
    arena: std.mem.Allocator,
    frag: FilterFragment,
    resolver: Resolver,
    rules: Rules,
    opts: BindOptions,
) !?filter_ast.Filter {
    if (frag.parse_err) |pe| return fail(opts.diag, pe.*);
    const pred = frag.pred orelse return null;
    var bound = try filter_parser.bindSyntaxWith(arena, pred, resolver, rules, opts.diag);
    if (opts.trust_stats) bound = try filter_ast.trustStats(arena, bound);
    return bound;
}

fn bindKeysFragment(
    arena: std.mem.Allocator,
    frag_opt: ?KeysFragment,
    columns: []const syntax.Column,
    resolver: Resolver,
    rules: Rules,
    diag: ?*Diag,
) !?[]expr_ast.SelectItem {
    const frag = frag_opt orelse return null;
    const out = try arena.alloc(expr_ast.SelectItem, frag.items.len);
    for (frag.items, out) |key, *dst| {
        var node = key.expr;
        // SQL GROUP BY allows a SELECT alias when no real column matches.
        if (rules.group_by_select_alias and node == .column and std.mem.indexOfScalar(u8, node.column, '.') == null) {
            if (resolver.resolveName(node.column, null)) |_| {} else |err| if (err == error.UnknownColumn) {
                for (columns) |col| if (col.alias) |alias| {
                    if (!std.ascii.eqlIgnoreCase(alias, metadata.unquoteIdent(node.column))) continue;
                    if (col.role == .agg or col.role == .derived) return error.AggregateInGroupBy;
                    node = col.expr orelse return error.EmptyExpr;
                    break;
                };
            }
        }
        dst.* = .{
            .expr = try expr_parser.bindSyntaxWith(arena, node, resolver, rules, diag),
            .alias = key.alias,
        };
    }
    if (frag.tail_err) |te| return fail(diag, te.*);
    return out;
}

fn bindCallsFragment(
    arena: std.mem.Allocator,
    frag: CallsFragment,
    resolver: Resolver,
    rules: Rules,
    diag: ?*Diag,
) ![]expr_agg.AggCall {
    const out = try arena.alloc(expr_agg.AggCall, frag.calls.len);
    for (frag.calls, out) |call, *dst| {
        dst.* = try expr_parser.bindAggSyntaxWith(arena, call, resolver, rules, diag);
    }
    if (frag.tail_err) |te| return fail(diag, te.*);
    return out;
}

fn bindSyntaxColumns(
    arena: std.mem.Allocator,
    specs: []const syntax.Column,
    resolver: Resolver,
    rules: Rules,
    diag: ?*Diag,
) ![]expr_ast.SelectColumn {
    const out = try arena.alloc(expr_ast.SelectColumn, specs.len);
    for (specs, out) |spec, *col| col.* = .{
        .expr = spec.display,
        .alias = spec.alias,
        .role = spec.role,
        .post = spec.post,
        .bound_expr = if (spec.expr) |node| try expr_parser.bindSyntaxWith(arena, node, resolver, rules, diag) else null,
    };
    return out;
}

fn bindSqlOutputsResolved(
    arena: std.mem.Allocator,
    key_items: []const expr_ast.SelectItem,
    calls: []const expr_agg.AggCall,
    visible: []const expr_ast.SelectColumn,
    hidden: []const expr_ast.SelectColumn,
    resolver: Resolver,
    diag: ?*Diag,
) ![]const scan_types.BoundOutputColumn {
    var slots: usize = 0;
    var shown: usize = 0;
    for (visible) |spec| if (spec.role != .derived) {
        slots += 1;
        shown += 1;
    };
    for (hidden) |spec| slots += @intFromBool(spec.role != .derived);
    const bound = try arena.alloc(scan_types.BoundOutputColumn, slots);
    var next_agg: usize = 0;
    var at: usize = 0;
    for (0..visible.len + hidden.len) |i| {
        const spec = if (i < visible.len) visible[i] else hidden[i - visible.len];
        if (spec.role == .derived) continue;
        const source: scan_types.ColSource = switch (spec.role) {
            .agg => blk: {
                if (next_agg >= calls.len) return error.EmptyAggregate;
                next_agg += 1;
                break :blk .{ .agg = next_agg - 1 };
            },
            .key, .named => blk: {
                const e = spec.bound_expr orelse return error.ColumnMustBeGrouped;
                for (key_items, 0..) |item, k| if (item.expr.eql(e)) break :blk .{ .key = k };
                Diag.setColumn(diag, std.mem.trim(u8, spec.expr, " "));
                return error.ColumnMustBeGrouped;
            },
            .derived => unreachable,
        };
        const name: []const u8 = if (i >= visible.len) "" else if (spec.alias) |al| al else switch (source) {
            .key => |k| if (key_items[k].expr == .col_ref)
                try resolver.label(arena, key_items[k].expr.col_ref.col_idx)
            else
                scan_binding.exprName(spec),
            .agg => scan_binding.exprName(spec),
        };
        bound[at] = .{ .source = source, .name = name };
        at += 1;
    }
    try scan_binding.checkDistinctOutputNames(scan_types.BoundOutputColumn, bound[0..shown], boundOutputName, diag);
    return bound;
}

fn boundOutputName(col: scan_types.BoundOutputColumn) []const u8 {
    return col.name;
}

fn cutShapeFromBound(
    cut_order: expr_ast.ResultOrder,
    keys: ?[]const expr_ast.Expr,
    calls: []const expr_agg.AggCall,
    outputs: ?[]const scan_types.BoundOutputColumn,
) scan_binding.CutShape {
    const limit = cut_order.limit orelse return .none;
    if (keys == null) return .none;
    if (cut_order.keys.len == 0) return if (cut_order.offset +| limit > 0) .first_keys else .none;
    if (!cut_order.keys[0].descending) return .none;
    const outs = outputs orelse return .none;
    const first = cut_order.keys[0].column;
    if (first >= outs.len) return .none;
    return switch (outs[first].source) {
        .agg => |a| switch (calls[a].func) {
            .count => .count,
            .count_distinct => .count_distinct,
            else => .none,
        },
        .key => .none,
    };
}

/// Bind a parsed single-table aggregate query once through `resolver` and
/// `parsed.rules`, returning calls, filter, keys, outputs, and the full typed
/// `ResultLayout`.
pub fn bindAggregate(
    arena: std.mem.Allocator,
    parsed: *const ParsedQuery,
    resolver: Resolver,
    opts: BindOptions,
) !BoundAggregate {
    if (!parsed.is_aggregate) return error.EmptyAggregate;
    const rules = parsed.rules;

    var filter_opt: ?filter_ast.Filter = null;
    var key_items_opt: ?[]expr_ast.SelectItem = null;
    var calls: []expr_agg.AggCall = &.{};

    switch (rules.bind_order) {
        .filter_keys_calls => {
            filter_opt = try bindFilterFragment(arena, parsed.filter, resolver, rules, opts);
            key_items_opt = try bindKeysFragment(arena, parsed.keys, parsed.columns, resolver, rules, opts.diag);
            calls = try bindCallsFragment(arena, parsed.calls, resolver, rules, opts.diag);
        },
        .calls_filter_keys => {
            calls = try bindCallsFragment(arena, parsed.calls, resolver, rules, opts.diag);
            filter_opt = try bindFilterFragment(arena, parsed.filter, resolver, rules, opts);
            key_items_opt = try bindKeysFragment(arena, parsed.keys, parsed.columns, resolver, rules, opts.diag);
        },
    }

    if (calls.len == 0 and key_items_opt == null) return error.EmptyAggregate;

    const keys_exprs: ?[]const expr_ast.Expr = if (key_items_opt) |items| blk: {
        const exprs = try arena.alloc(expr_ast.Expr, items.len);
        for (items, exprs) |item, *e| e.* = item.expr;
        break :blk exprs;
    } else null;

    const program_charged: usize = if (opts.attach_program) blk: {
        const roots: program.AggregateRoots = .{
            .calls = calls,
            .keys = keys_exprs orelse &.{},
            .filter = if (filter_opt) |*f| f else null,
        };
        const file = resolver.meta.?;
        const charged = try roots.attachWith(arena, file, .{
            .budget = opts.ledger,
            .tree_plans = opts.tree_plans,
        });
        errdefer if (opts.ledger) |l| l.release(charged);
        try scan_binding.refuseRepeated(arena, file, calls, keys_exprs, opts.diag);
        break :blk charged;
    } else 0;
    errdefer if (opts.ledger) |l| l.release(program_charged);

    const select_cols = if (parsed.columns.len > 0)
        try bindSyntaxColumns(arena, parsed.columns, resolver, rules, opts.diag)
    else
        &.{};
    const hidden_cols = if (parsed.hidden.len > 0)
        try bindSyntaxColumns(arena, parsed.hidden, resolver, rules, opts.diag)
    else
        &.{};
    var semantic_order = parsed.result_order;
    if (hidden_cols.len > 0) semantic_order.hidden = hidden_cols;

    const file = resolver.meta.?;
    var key_names = try scan_binding.KeyNames.init(arena, file, key_items_opt orelse &.{});
    key_names.resolver = resolver;
    key_names.sql = scan_binding.sqlBound(select_cols);
    try scan_binding.nameUnaliasedAggs(arena, calls, &key_names);

    const outputs: ?[]const scan_types.BoundOutputColumn = if (key_items_opt) |items| blk: {
        if (key_names.sql) {
            try scan_binding.checkAggAliases(calls, opts.diag);
            for (items, 0..) |item, k| {
                if (item.expr.isInterval()) {
                    if (opts.diag) |d| {
                        const name = key_names.label(k) catch "";
                        var what = diag_mod.Text.of("GROUP BY / DISTINCT on INTERVAL");
                        if (name.len > 0) {
                            what.append(" (");
                            what.append(name);
                            what.append(")");
                        }
                        d.column.set(name);
                        d.detail = .{ .type_mismatch = .{
                            .what = what,
                            .hint = "INTERVAL values can only be selected, counted, or checked for NULL",
                        } };
                    }
                    return error.TypeMismatch;
                }
                if (item.alias == null and item.expr == .col_ref) {
                    _ = key_names.label(k) catch |err| {
                        if (err == error.DuplicateOutputColumn) {
                            if (try metadata.leafPathSegments(arena, file, item.expr.col_ref.col_idx)) |segments| {
                                Diag.setColumn(opts.diag, try metadata.quotePath(arena, segments));
                            }
                        }
                        return err;
                    };
                }
            }
            break :blk try bindSqlOutputsResolved(arena, items, calls, select_cols, hidden_cols, resolver, opts.diag);
        }
        break :blk try scan_binding.bindGroupOutputsWith(arena, &key_names, calls, file, .{
            .select_cols = if (select_cols.len == 0) null else select_cols,
            .hidden = hidden_cols,
            .column_order = if (rules.column_order_flag == .allow_non_csv) parsed.column_order else null,
            .diag = opts.diag,
        });
    } else blk: {
        try scan_binding.checkAggAliases(calls, opts.diag);
        break :blk null;
    };

    const agg_sources = try arena.alloc(?schema.SchemaElement, calls.len);
    for (calls, agg_sources) |call, *src| src.* = scan_binding.passThroughSource(call, file);

    const scan_col_types: []const scan_types.GroupColType = if (outputs) |outs|
        try scan_binding.groupColTypes(arena, outs, keys_exprs.?, calls, agg_sources, file)
    else blk: {
        const ts = try arena.alloc(scan_types.GroupColType, calls.len);
        for (calls, agg_sources, ts) |call, src, *ct| ct.* = scan_types.GroupColType.ofAgg(call, src);
        break :blk ts;
    };

    const visible_count: ?usize = if (hidden_cols.len > 0)
        if (select_cols.len > 0) scan_binding.scanColumns(select_cols) else calls.len
    else
        null;

    const cut_order = result_program.ResultProgram.cutOrder(semantic_order);
    const cut = cutShapeFromBound(cut_order, keys_exprs, calls, outputs);

    var post_plan: ?result_program.PostPlan = null;
    var post_plan_err: ?result_program.Error = null;
    if (semantic_order.post and select_cols.len > 0) {
        if (result_program.PostPlan.init(arena, select_cols, semantic_order, scan_col_types, calls, agg_sources)) |pp| {
            post_plan = pp;
        } else |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => post_plan_err = err,
        }
    } else if (semantic_order.having) |h| {
        try scan_binding.checkHavingLanes(arena, h.*, outputs, calls, keys_exprs);
    }

    const layout = try arena.create(ResultLayout);
    layout.* = .{
        .visible_count = visible_count,
        .scan_types = scan_col_types,
        .agg_sources = agg_sources,
        .select_cols = select_cols,
        .semantic_order = semantic_order,
        .cut_order = cut_order,
        .post_plan = post_plan,
        .post_plan_err = post_plan_err,
        .cut = cut,
    };

    return .{
        .calls = calls,
        .filter = filter_opt,
        .keys = keys_exprs,
        .outputs = outputs,
        .layout = layout,
        .program_charged = program_charged,
    };
}

/// Per-invocation cache of `BoundAggregate` keyed by schema layout, tracking
/// `program_charged` on the query ledger and caching deterministic failures so
/// sample/pass retries never re-bind unchanged schemas.
pub const BoundCache = struct {
    ledger: ?*memory.SharedBudget = null,
    held: usize = 0,
    tree_plans: bool = false,
    first: ?Entry = null,
    extra: ?*Entry = null,

    const Entry = struct {
        schema_items: []const schema.SchemaElement,
        bound: ?BoundAggregate = null,
        err: ?anyerror = null,
        diag: Diag = .{},
        next: ?*Entry = null,
    };

    fn sameBinding(a: []const schema.SchemaElement, b: []const schema.SchemaElement) bool {
        if (a.ptr == b.ptr and a.len == b.len) return true;
        if (metadata.schemaMismatch(a, b, .exact) != null) return false;
        for (a[@min(a.len, 1)..], b[@min(b.len, 1)..]) |x, y| {
            if (!std.mem.eql(u8, x.name, y.name)) return false;
        }
        return true;
    }

    pub fn releaseProgram(self: *BoundCache) void {
        if (self.ledger) |l| l.release(self.held);
        self.held = 0;
    }

    pub const CacheOptions = struct {
        trust_stats: bool = false,
        tree_plans: bool = false,
        diag: ?*Diag = null,
    };

    pub fn get(
        self: *BoundCache,
        arena: std.mem.Allocator,
        parsed: *const ParsedQuery,
        resolver: Resolver,
        opts: CacheOptions,
    ) !*const BoundAggregate {
        const items = resolver.meta.?.schema.items;
        if (self.first) |*e| if (sameBinding(e.schema_items, items)) {
            if (e.err) |err| {
                if (opts.diag) |d| d.* = e.diag;
                return err;
            }
            return &e.bound.?;
        };
        var cur = self.extra;
        while (cur) |e| : (cur = e.next) if (sameBinding(e.schema_items, items)) {
            if (e.err) |err| {
                if (opts.diag) |d| d.* = e.diag;
                return err;
            }
            return &e.bound.?;
        };
        var local_diag: Diag = if (opts.diag) |d| d.* else .{};
        const bound_opts: BindOptions = .{
            .trust_stats = opts.trust_stats,
            .ledger = self.ledger,
            .tree_plans = opts.tree_plans or self.tree_plans,
            .diag = &local_diag,
        };
        const res = bindAggregate(arena, parsed, resolver, bound_opts) catch |err| {
            if (opts.diag) |d| d.* = local_diag;
            if (err != error.OutOfMemory and err != error.ExceededMemoryBudget) {
                const slot = try self.insert(arena, items);
                slot.err = err;
                slot.diag = local_diag;
            }
            return err;
        };
        if (opts.diag) |d| d.* = local_diag;
        self.held += res.program_charged;
        const slot = try self.insert(arena, items);
        slot.bound = res;
        return &slot.bound.?;
    }

    fn insert(self: *BoundCache, arena: std.mem.Allocator, items: []const schema.SchemaElement) !*Entry {
        const copied = try arena.dupe(schema.SchemaElement, items);
        for (copied, items) |*d, s| d.name = try arena.dupe(u8, s.name);
        if (self.first == null) {
            self.first = .{ .schema_items = copied };
            return &self.first.?;
        }
        const e = try arena.create(Entry);
        e.* = .{ .schema_items = copied, .next = self.extra };
        self.extra = e;
        return e;
    }

    pub fn narrow(self: *BoundCache, arena: std.mem.Allocator, extra: filter_ast.Filter) !void {
        if (self.first) |*e| if (e.bound) |*b| try narrowBound(arena, b, extra);
        var cur = self.extra;
        while (cur) |e| : (cur = e.next) if (e.bound) |*b| try narrowBound(arena, b, extra);
    }

    fn narrowBound(arena: std.mem.Allocator, b: *BoundAggregate, extra: filter_ast.Filter) !void {
        const base = b.filter orelse {
            b.filter = extra;
            return;
        };
        const chain = base == .and_filter and base.and_filter.in_set == null and !base.and_filter.null_member;
        const kids = try arena.alloc(filter_ast.Filter, (if (chain) base.and_filter.children.len else 1) + 1);
        kids[0] = extra;
        if (chain) @memcpy(kids[1..], base.and_filter.children) else kids[1] = base;
        b.filter = .{ .and_filter = .{ .children = kids } };
    }
};

// ============================================================
// Tests
// ============================================================

fn testRootElem(num_children: i32) schema.SchemaElement {
    return .{
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .name = "schema",
        .num_children = num_children,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
}

fn testColElem(
    name: []const u8,
    phys: schema.Type,
    rep: schema.FieldRepetitionType,
    converted: ?schema.ConvertedType,
) schema.SchemaElement {
    return .{
        .type = phys,
        .type_length = null,
        .repetition_type = rep,
        .name = name,
        .num_children = null,
        .converted_type = converted,
        .scale = null,
        .precision = null,
        .field_id = null,
    };
}

fn makeTestMeta(elems: []schema.SchemaElement) schema.FileMetaData {
    var meta: schema.FileMetaData = .{
        .version = 1,
        .schema = .initBuffer(elems),
        .num_rows = 0,
        .created_by = null,
        .row_groups = .empty,
    };
    meta.schema.items = elems;
    return meta;
}

test "meaning: self-join fake resolver keeps occurrence identity and independent nullability" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var elems = [_]schema.SchemaElement{
        testRootElem(2),
        testColElem("k", .INT64, .REQUIRED, null),
        testColElem("k", .INT64, .OPTIONAL, null),
    };
    const meta = makeTestMeta(&elems);

    const SelfJoinResolver = struct {
        meta: *const schema.FileMetaData,

        fn resolver(self: *const @This()) Resolver {
            return .{
                .ctx = self,
                .resolve_fn = resolve,
                .label_fn = label,
                .slot_count = 2,
                .meta = self.meta,
            };
        }

        fn resolve(ctx: *const anyopaque, ref: ColumnRef, _: ?*Diag) anyerror!ResolvedColumn {
            const self: *const @This() = @ptrCast(@alignCast(ctx));
            // Parse qualified form only when caller supplied an unqualified dotted ref.
            var qual = ref.qualifier;
            var name = ref.name;
            if (qual == null) {
                if (std.mem.indexOfScalar(u8, ref.name, '.')) |dot| {
                    qual = ref.name[0..dot];
                    name = ref.name[dot + 1 ..];
                }
            }
            if (!std.mem.eql(u8, name, "k")) return error.UnknownColumn;
            const q = qual orelse return error.AmbiguousColumn;
            if (std.mem.eql(u8, q, "a")) {
                return .{ .scope = 0, .occurrence = 0, .slot = 0, .elem = self.meta.schema.items[1], .nullable = false };
            }
            if (std.mem.eql(u8, q, "b")) {
                return .{ .scope = 0, .occurrence = 1, .slot = 1, .elem = self.meta.schema.items[2], .nullable = true };
            }
            return error.UnknownColumn;
        }

        fn label(_: *const anyopaque, _: std.mem.Allocator, slot: resolver_mod.SlotId) resolver_mod.LabelError![]const u8 {
            return if (slot == 0) "a.k" else "b.k";
        }
    };

    const sj: SelfJoinResolver = .{ .meta = &meta };
    const r = sj.resolver();

    // Direct ColumnRef keeps `a."b.c"` and `"a.b".c` distinct without concatenation.
    const r1: ColumnRef = .{ .qualifier = "a", .name = "b.c" };
    const r2: ColumnRef = .{ .qualifier = "a.b", .name = "c" };
    try t.expect(!std.mem.eql(u8, r1.qualifier.?, r2.qualifier.?));
    try t.expect(!std.mem.eql(u8, r1.name, r2.name));

    const ak = try r.resolve(.{ .qualifier = "a", .name = "k" }, null);
    const bk = try r.resolve(.{ .qualifier = "b", .name = "k" }, null);
    try t.expectEqual(@as(resolver_mod.OccurrenceId, 0), ak.occurrence);
    try t.expectEqual(@as(resolver_mod.SlotId, 0), ak.slot);
    try t.expect(!ak.nullable);
    try t.expectEqual(@as(resolver_mod.OccurrenceId, 1), bk.occurrence);
    try t.expectEqual(@as(resolver_mod.SlotId, 1), bk.slot);
    try t.expect(bk.nullable);
    try t.expectError(error.AmbiguousColumn, r.resolve(.{ .name = "k" }, null));

    const q: syntax.Query = .{
        .aggregate = true,
        .keys = &.{.{ .expr = .{ .column = "a.k" }, .display = "a.k" }},
        .calls = &.{.{ .func = .count, .arg = .{ .column = "b.k" }, .where = null, .alias = "n", .default_name = null }},
        .columns = &.{
            .{ .display = "a.k", .role = .key, .expr = .{ .column = "a.k" } },
            .{ .display = "count(b.k)", .alias = "n", .role = .agg },
        },
    };
    const parsed = ParsedQuery.fromSyntax(&q, Rules.sql, .{}, null);
    const bound = try bindAggregate(a, &parsed, r, .{});
    try t.expectEqual(@as(usize, 0), bound.keys.?[0].col_ref.col_idx);
    try t.expect(!bound.keys.?[0].col_ref.nullable);
    try t.expectEqual(@as(usize, 1), bound.calls[0].arg.?.col_ref.col_idx);
    try t.expect(bound.calls[0].arg.?.col_ref.nullable);
    try t.expectEqualStrings("a.k", bound.outputs.?[0].name);
    try t.expectEqualStrings("n", bound.outputs.?[1].name);
}

test "meaning: prefix-retaining parse preserves default-Linux error order" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var elems = [_]schema.SchemaElement{
        testRootElem(2),
        testColElem("k", .INT64, .OPTIONAL, null),
        testColElem("v", .INT64, .OPTIONAL, null),
    };
    const meta = makeTestMeta(&elems);
    const str = SingleTableResolver.init(&meta);

    // `sum(missing), bogus(k)` binds `sum(missing)` -> UnknownColumn before trailing syntax error.
    const p1 = try ParsedQuery.parseFlags(a, .{ .aggregate = "sum(missing), bogus(k)" });
    try t.expectEqual(@as(usize, 1), p1.calls.calls.len);
    try t.expect(p1.calls.tail_err != null);
    try t.expectError(error.UnknownColumn, bindAggregate(a, &p1, str.resolver(), .{}));

    // Flags binds filter -> keys -> calls: `-g missing -a 'bogus(k)'` -> UnknownColumn.
    const p2 = try ParsedQuery.parseFlags(a, .{ .group_by = "missing", .aggregate = "bogus(k)" });
    try t.expectError(error.UnknownColumn, bindAggregate(a, &p2, str.resolver(), .{}));

    // Filter error beats unknown group key and unknown aggregate function in flags.
    const p3 = try ParsedQuery.parseFlags(a, .{ .group_by = "nope", .filter = "k ILIKE 'a'", .aggregate = "bogus(v)" });
    try t.expectError(error.BadOperator, bindAggregate(a, &p3, str.resolver(), .{}));

    // SQL binds calls -> filter -> keys: unknown agg beats unknown key.
    const q4: syntax.Query = .{
        .aggregate = true,
        .calls = &.{.{ .func = .sum, .arg = .{ .column = "bad_a" }, .where = null, .alias = "s", .default_name = null }},
        .filter = .{ .comparison = .{ .operand = .{ .column = "bad_f" }, .op = .Eq, .value = .{ .sql_int = "1" } } },
        .keys = &.{.{ .expr = .{ .column = "bad_g" }, .display = "bad_g" }},
    };
    const p4 = ParsedQuery.fromSyntax(&q4, Rules.sql, .{}, null);
    try t.expectError(error.UnknownColumn, bindAggregate(a, &p4, str.resolver(), .{}));
    // Verify call column wins in diagnostic for SQL (bad_a) vs filter column for Flags (bad_f).
    var diag_sql: Diag = .{};
    _ = bindAggregate(a, &p4, str.resolver(), .{ .diag = &diag_sql }) catch {};
    try t.expectEqualStrings("bad_a", diag_sql.unknown.get());

    const p5 = try ParsedQuery.parseFlags(a, .{ .group_by = "bad_g", .filter = "bad_f = 1", .aggregate = "sum(bad_a)" });
    var diag_flags: Diag = .{};
    _ = bindAggregate(a, &p5, str.resolver(), .{ .diag = &diag_flags }) catch {};
    try t.expectEqualStrings("bad_f", diag_flags.unknown.get());
}

test "meaning: ResultLayout derives cut_order and pre-compiles PostPlan once" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var elems = [_]schema.SchemaElement{
        testRootElem(2),
        testColElem("k", .INT64, .OPTIONAL, null),
        testColElem("v", .INT64, .OPTIONAL, null),
    };
    const meta = makeTestMeta(&elems);
    const str = SingleTableResolver.init(&meta);

    // HAVING count(*) = 1 ORDER BY count(*) DESC LIMIT 1 must mask cut_order.limit and yield cut = .none.
    const having_node: expr_ast.Having = .{ .cmp = .{ .column = 1, .op = .eq, .literal = .{ .number = "1" }, .in = null } };
    const q_having: syntax.Query = .{
        .aggregate = true,
        .keys = &.{.{ .expr = .{ .column = "k" }, .display = "k" }},
        .calls = &.{.{ .func = .count, .arg = null, .where = null, .alias = "c", .default_name = null }},
        .columns = &.{
            .{ .display = "k", .role = .key, .expr = .{ .column = "k" } },
            .{ .display = "count(*)", .alias = "c", .role = .agg },
        },
    };
    const p_having = ParsedQuery.fromSyntax(&q_having, Rules.sql, .{
        .having = &having_node,
        .keys = &.{.{ .column = 1, .descending = true }},
        .limit = 1,
    }, null);
    const b_having = try bindAggregate(a, &p_having, str.resolver(), .{});
    try t.expectEqual(@as(?u64, 1), b_having.layout.?.semantic_order.limit);
    try t.expectEqual(@as(?u64, null), b_having.layout.?.cut_order.limit);
    try t.expectEqual(scan_binding.CutShape.none, b_having.layout.?.cut);

    // Derived column `sum(v) * 2 AS x ORDER BY x DESC LIMIT 1` pre-compiles PostPlan once and masks cut_order.
    const post_col: expr_ast.PostExpr = .{ .col = .{ .column = 1 } };
    const post_two: expr_ast.PostExpr = .{ .number = "2" };
    const post_mul: expr_ast.PostExpr = .{ .binary = .{ .op = .mul, .left = &post_col, .right = &post_two } };
    const q_post: syntax.Query = .{
        .aggregate = true,
        .keys = &.{.{ .expr = .{ .column = "k" }, .display = "k" }},
        .calls = &.{.{ .func = .sum, .arg = .{ .column = "v" }, .where = null, .alias = "s", .default_name = null }},
        .columns = &.{
            .{ .display = "k", .role = .key, .expr = .{ .column = "k" } },
            .{ .display = "sum(v)", .alias = "s", .role = .agg },
            .{ .display = "sum(v) * 2", .alias = "x", .role = .derived, .post = &post_mul },
        },
    };
    const p_post = ParsedQuery.fromSyntax(&q_post, Rules.sql, .{
        .post = true,
        .keys = &.{.{ .column = 2, .descending = true }},
        .limit = 1,
    }, null);
    const b_post = try bindAggregate(a, &p_post, str.resolver(), .{});
    try t.expect(b_post.layout.?.post_plan != null);
    try t.expectEqual(@as(usize, 3), b_post.layout.?.post_plan.?.width);
    try t.expect(b_post.layout.?.post_plan.?.programs[2] != null);
    try t.expectEqual(@as(?u64, null), b_post.layout.?.cut_order.limit);
}

test "meaning: Dialect.wasm pins current browser ABI behavior" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var elems = [_]schema.SchemaElement{
        testRootElem(5),
        testColElem("k", .INT64, .OPTIONAL, null),
        testColElem("a", .INT64, .OPTIONAL, null),
        testColElem("s", .BYTE_ARRAY, .OPTIONAL, .UTF8),
        testColElem("d", .INT32, .OPTIONAL, .DATE),
        testColElem("f", .FLOAT, .OPTIONAL, null),
    };
    const meta = makeTestMeta(&elems);
    const str = SingleTableResolver.init(&meta);

    // `WHERE a = k` gets BadValue under WASM.
    const left: syntax.Expr = .{ .column = "a" };
    const right: syntax.Expr = .{ .column = "k" };
    const q_colcmp: syntax.Query = .{
        .aggregate = true,
        .calls = &.{.{ .func = .count, .arg = null, .where = null, .alias = "n", .default_name = null }},
        .filter = .{ .expr_compare = .{ .left = &left, .op = .Eq, .right = &right } },
    };
    const p_colcmp = ParsedQuery.fromSyntax(&q_colcmp, Rules.wasm, .{}, null);
    try t.expectError(error.BadValue, bindAggregate(a, &p_colcmp, str.resolver(), .{}));

    // `s = 2` compares as text (not CAST), `d > 19724` reads ticks, and `sum(d)` / `avg(d)` read raw ticks.
    const q_wasm_ok: syntax.Query = .{
        .aggregate = true,
        .calls = &.{
            .{ .func = .sum, .arg = .{ .column = "d" }, .where = null, .alias = "sd", .default_name = null },
            .{ .func = .avg, .arg = .{ .column = "d" }, .where = null, .alias = "ad", .default_name = null },
        },
        .filter = .{ .and_ = &.{
            .{ .comparison = .{ .operand = .{ .column = "s" }, .op = .Eq, .value = .{ .sql_int = "2" } } },
            .{ .comparison = .{ .operand = .{ .column = "d" }, .op = .Gt, .value = .{ .sql_int = "19724" } } },
        } },
    };
    const p_ok = ParsedQuery.fromSyntax(&q_wasm_ok, Rules.wasm, .{}, null);
    const b_ok = try bindAggregate(a, &p_ok, str.resolver(), .{});
    try t.expectEqual(@as(usize, 2), b_ok.calls.len);
    try t.expect(b_ok.filter.? == .and_filter);
    // `filter_ast.join` ranks fixed-width predicates (`d > 19724`) before string predicates (`s = '2'`).
    try t.expect(b_ok.filter.?.and_filter.children[0] == .int32);
    try t.expectEqual(@as(i32, 19724), b_ok.filter.?.and_filter.children[0].int32.value);
    try t.expect(b_ok.filter.?.and_filter.children[1] == .string);
    try t.expectEqualStrings("2", b_ok.filter.?.and_filter.children[1].string.value);

    // Same `avg(d)` (without the WASM-only filter) is refused under SQL, pinning WASM's temporal divergence.
    const q_avg_d: syntax.Query = .{
        .aggregate = true,
        .calls = &.{.{ .func = .avg, .arg = .{ .column = "d" }, .where = null, .alias = "ad", .default_name = null }},
    };
    _ = try bindAggregate(a, &ParsedQuery.fromSyntax(&q_avg_d, Rules.wasm, .{}, null), str.resolver(), .{});
    var sql_diag: Diag = .{};
    try t.expectError(error.TypeMismatch, bindAggregate(a, &ParsedQuery.fromSyntax(&q_avg_d, Rules.sql, .{}, null), str.resolver(), .{ .diag = &sql_diag }));
    try t.expectEqualStrings("avg(DATE)", sql_diag.detail.type_mismatch.what.get());

    // `f = 0.1`, `f IN (0.1, 0.2)`, and `f BETWEEN 0.1 AND 0.5` round to f32 under WASM.
    const q_feq: syntax.Query = .{
        .aggregate = true,
        .calls = &.{.{ .func = .count, .arg = null, .where = null, .alias = "n", .default_name = null }},
        .filter = .{ .comparison = .{ .operand = .{ .column = "f" }, .op = .Eq, .value = .{ .sql_number = "0.1" } } },
    };
    const b_feq = try bindAggregate(a, &ParsedQuery.fromSyntax(&q_feq, Rules.wasm, .{}, null), str.resolver(), .{});
    try t.expect(b_feq.filter.? == .float);
    try t.expectEqual(@as(f32, 0.1), b_feq.filter.?.float.value);

    const q_fin: syntax.Query = .{
        .aggregate = true,
        .calls = &.{.{ .func = .count, .arg = null, .where = null, .alias = "n", .default_name = null }},
        .filter = .{ .in_list = .{
            .operand = .{ .column = "f" },
            .values = &.{ .{ .sql_number = "0.1" }, .{ .sql_number = "0.2" } },
            .negate = false,
        } },
    };
    const b_fin = try bindAggregate(a, &ParsedQuery.fromSyntax(&q_fin, Rules.wasm, .{}, null), str.resolver(), .{});
    try t.expect(b_fin.filter.? == .or_filter);
    try t.expectEqual(@as(usize, 2), b_fin.filter.?.or_filter.children.len);
    try t.expect(b_fin.filter.?.or_filter.children[0] == .float);
    try t.expectEqual(@as(f32, 0.1), b_fin.filter.?.or_filter.children[0].float.value);
    try t.expect(b_fin.filter.?.or_filter.children[1] == .float);
    try t.expectEqual(@as(f32, 0.2), b_fin.filter.?.or_filter.children[1].float.value);

    const q_fbt: syntax.Query = .{
        .aggregate = true,
        .calls = &.{.{ .func = .count, .arg = null, .where = null, .alias = "n", .default_name = null }},
        .filter = .{ .between = .{
            .operand = .{ .column = "f" },
            .low = .{ .sql_number = "0.1" },
            .high = .{ .sql_number = "0.5" },
            .negate = false,
        } },
    };
    const b_fbt = try bindAggregate(a, &ParsedQuery.fromSyntax(&q_fbt, Rules.wasm, .{}, null), str.resolver(), .{});
    try t.expect(b_fbt.filter.? == .and_filter);
    try t.expectEqual(@as(usize, 2), b_fbt.filter.?.and_filter.children.len);
    try t.expect(b_fbt.filter.?.and_filter.children[0] == .float);
    try t.expectEqual(@as(f32, 0.1), b_fbt.filter.?.and_filter.children[0].float.value);
    try t.expect(b_fbt.filter.?.and_filter.children[1] == .float);
    try t.expectEqual(@as(f32, 0.5), b_fbt.filter.?.and_filter.children[1].float.value);
}

test "BoundCache: charges and releases program bytes on self.ledger" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const parsed = try ParsedQuery.parseFlags(a, .{
        .aggregate = "sum(v * v + 1)",
        .filter = "v > 0",
    });
    var budget: memory.SharedBudget = .{ .limit = 16 << 20 };
    var cache: BoundCache = .{ .ledger = &budget };

    var elems1 = [_]schema.SchemaElement{
        testRootElem(1),
        testColElem("v", .INT32, .OPTIONAL, null),
    };
    const meta1 = makeTestMeta(&elems1);
    const str1 = SingleTableResolver.init(&meta1);
    const b1 = try cache.get(a, &parsed, str1.resolver(), .{});
    try t.expect(b1.program_charged > 0);
    try t.expectEqual(b1.program_charged, cache.held);
    try t.expectEqual(cache.held, budget.used.load(.monotonic));

    // Same schema hits the cache without charging again.
    const b1_again = try cache.get(a, &parsed, str1.resolver(), .{});
    try t.expectEqual(b1, b1_again);
    try t.expectEqual(b1.program_charged, cache.held);
    try t.expectEqual(cache.held, budget.used.load(.monotonic));

    // Widened schema binds a second entry and accumulates its program charge on self.ledger.
    var elems2 = [_]schema.SchemaElement{
        testRootElem(1),
        testColElem("v", .INT64, .OPTIONAL, null),
    };
    const meta2 = makeTestMeta(&elems2);
    const str2 = SingleTableResolver.init(&meta2);
    const b2 = try cache.get(a, &parsed, str2.resolver(), .{});
    try t.expect(b2.program_charged > 0);
    try t.expectEqual(b1.program_charged + b2.program_charged, cache.held);
    try t.expectEqual(cache.held, budget.used.load(.monotonic));

    cache.releaseProgram();
    try t.expectEqual(@as(usize, 0), cache.held);
    try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
}

test "meaning: unary plus folds without consuming recursion depth" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var elems = [_]schema.SchemaElement{
        testRootElem(2),
        testColElem("v", .INT64, .OPTIONAL, null),
        testColElem("s", .BYTE_ARRAY, .OPTIONAL, .UTF8),
    };
    const meta = makeTestMeta(&elems);
    const str = SingleTableResolver.init(&meta);

    // `MAX_EXPR_DEPTH - 1` binary additions on `++v` fit within `MAX_EXPR_DEPTH` once unary plus folds away.
    var ok_buf: std.ArrayList(u8) = .empty;
    try ok_buf.appendSlice(a, "sum(++v");
    for (0..expr_parser.MAX_EXPR_DEPTH - 1) |_| try ok_buf.appendSlice(a, "+1");
    try ok_buf.append(a, ')');
    const p_ok = try ParsedQuery.parseFlags(a, .{ .aggregate = ok_buf.items });
    _ = try bindAggregate(a, &p_ok, str.resolver(), .{});

    // `MAX_EXPR_DEPTH + 1` binary additions still exceed `MAX_EXPR_DEPTH`.
    var deep_buf: std.ArrayList(u8) = .empty;
    try deep_buf.appendSlice(a, "sum(++v");
    for (0..expr_parser.MAX_EXPR_DEPTH + 1) |_| try deep_buf.appendSlice(a, "+1");
    try deep_buf.append(a, ')');
    const p_deep = try ParsedQuery.parseFlags(a, .{ .aggregate = deep_buf.items });
    try t.expectError(error.ExpressionTooDeep, bindAggregate(a, &p_deep, str.resolver(), .{}));

    // Unary plus still rejects non-numeric operands.
    const p_str = try ParsedQuery.parseFlags(a, .{ .aggregate = "sum(+'a')" });
    try t.expectError(error.TypeMismatch, bindAggregate(a, &p_str, str.resolver(), .{}));
}

test "meaning: refuseRepeated runs only with an attached program and has zero fallbacks" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    const saved = program_check.forced;
    program_check.forced = true;
    defer program_check.forced = saved;
    const before = program_check.counters.fallbacks.load(.monotonic);

    var flat = [_]schema.SchemaElement{
        testRootElem(2),
        testColElem("k", .INT64, .OPTIONAL, null),
        testColElem("v", .INT64, .OPTIONAL, null),
    };
    const flat_meta = makeTestMeta(&flat);
    const flat_str = SingleTableResolver.init(&flat_meta);
    const p_flat = try ParsedQuery.parseFlags(a, .{
        .aggregate = "sum(v * v + 1) AS s",
        .group_by = "(k * k + 1) AS gk",
    });
    _ = try bindAggregate(a, &p_flat, flat_str.resolver(), .{ .attach_program = false });
    try t.expectEqual(before, program_check.counters.fallbacks.load(.monotonic));

    var nested = [_]schema.SchemaElement{
        testRootElem(1),
        .{ .type = null, .type_length = null, .repetition_type = .OPTIONAL, .name = "l", .num_children = 1, .scale = null, .precision = null, .field_id = null },
        .{ .type = null, .type_length = null, .repetition_type = .REPEATED, .name = "list", .num_children = 1, .scale = null, .precision = null, .field_id = null },
        testColElem("element", .INT64, .OPTIONAL, null),
    };
    const nested_meta = makeTestMeta(&nested);
    const nested_str = SingleTableResolver.init(&nested_meta);
    const p_agg = try ParsedQuery.parseFlags(a, .{ .aggregate = "sum(l.list.element * l.list.element + 1) AS s" });
    try t.expectError(error.NestedAggregateNotSupported, bindAggregate(a, &p_agg, nested_str.resolver(), .{ .attach_program = true }));
    const p_key = try ParsedQuery.parseFlags(a, .{ .aggregate = "count(*) AS c", .group_by = "(l.list.element * l.list.element + 1) AS g" });
    try t.expectError(error.NestedGroupKeyNotSupported, bindAggregate(a, &p_key, nested_str.resolver(), .{ .attach_program = true }));
    try t.expectEqual(before, program_check.counters.fallbacks.load(.monotonic));
}

test "meaning: PostPlan bind errors defer to ResultProgram.finishPost" {
    const t = std.testing;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    var elems = [_]schema.SchemaElement{
        testRootElem(1),
        .{
            .type = .FIXED_LEN_BYTE_ARRAY,
            .type_length = 16,
            .repetition_type = .OPTIONAL,
            .name = "h",
            .num_children = null,
            .converted_type = .DECIMAL,
            .scale = 37,
            .precision = 38,
            .field_id = null,
        },
    };
    const meta = makeTestMeta(&elems);
    const str = SingleTableResolver.init(&meta);

    const post_col: expr_ast.PostExpr = .{ .col = .{ .column = 0, .mean = true } };
    const post_lit: expr_ast.PostExpr = .{ .number = "0.05" };
    const post_mul: expr_ast.PostExpr = .{ .binary = .{ .op = .mul, .left = &post_col, .right = &post_lit } };
    const q: syntax.Query = .{
        .aggregate = true,
        .calls = &.{.{ .func = .avg, .arg = .{ .column = "h" }, .where = null, .alias = "a", .default_name = null, .state = true }},
        .columns = &.{
            .{ .display = "avg(h)", .alias = "a", .role = .named },
            .{ .display = "avg(h) * 0.05", .alias = "m", .role = .derived, .post = &post_mul },
        },
    };
    const parsed = ParsedQuery.fromSyntax(&q, Rules.sql, .{ .post = true }, null);
    const bound = try bindAggregate(a, &parsed, str.resolver(), .{});
    try t.expect(bound.layout.?.post_plan == null);
    try t.expectEqual(@as(?result_program.Error, error.AvgDecimalScaleTooLarge), bound.layout.?.post_plan_err);
}
