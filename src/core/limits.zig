//! Every structural limit on a query's path, in one place, each with the reason it exists. A limit is a number a user
//! can hit, so it is defined once, read by name wherever it is checked, and quoted by the diagnostic that reports it.
//!
//! The reasons come in classes:
//! - **recursion**: a walk over a tree recurses once per level, so the tree's height is bounded;
//! - **storage**: a fixed array or a bit set is sized by the limit;
//! - **wire**: a plan crosses to another process as nested JSON;
//! - **product**: a deliberate rule (each grouping set is a scan);
//! - **hostile input**: a stream that is not zpq's own may nest without end.
const std = @import("std");

pub const Limits = struct {
    /// How deep a computed expression nests. Class: recursion, and memory: the evaluator materializes a full column per
    /// node, and `max_memory` is not enforced on that path, so this is the only bound on it. One budget covers the
    /// expression and predicate trees together (a CASE condition is a predicate whose comparisons hold expressions), so a
    /// crossing continues the count where it was and never restarts it: a condition starts at the level of the CASE that
    /// holds it, and the expressions a comparison holds start one level below the group the comparison is in. Lowering
    /// counts the same way, and what it admits binding must too. The expression core lifts the cap (EC5).
    expression_depth: u32 = 33,

    /// How deep grouping parentheses nest in a filter. Class: recursion; evaluation also keeps one selection copy per OR
    /// level. Shares the budget of `expression_depth`.
    filter_group_depth: u32 = 33,

    /// How deep arithmetic over aggregates nests (`sum(x) + 1 + ...`). Class: recursion in the result stage's
    /// evaluator, which walks the expression once per result row.
    post_aggregate_depth: u32 = 33,

    /// How deep a HAVING clause nests. Class: recursion.
    having_depth: u32 = 33,

    /// How deep an expression is printed for its default column name; a deeper one must be given an alias. Class:
    /// recursion.
    name_print_depth: u32 = 64,

    /// How deep a query's expressions may nest, as DuckDB's `max_expression_depth` counts it (its default, 1000). A
    /// query deeper than this is refused as `QueryTooDeep`, whatever shape makes it deep; a run of one AND or of one OR
    /// counts once (`expression_depth_offset`). Class: product, and memory: a chain this long holds a tree this big. It
    /// raises what loops (chains) and nothing that recurses: the parser's own stack, the CTE and subquery counters and
    /// the expression caps above do not move with it, so raising it cannot move a crash point.
    max_expression_depth: u32 = 1000,

    /// Tables one join reads. Class: storage: table sets are a `u64` bit set. DuckDB's own limit is 998.
    join_tables: u32 = 64,

    /// Grouping sets one query makes (ROLLUP, CUBE, GROUPING SETS). Class: product: each set is a scan.
    grouping_sets: u32 = 64,

    /// Group nesting a Parquet schema may have. Class: storage and file format: `LeafIterator` keeps the open groups in
    /// fixed arrays and counts levels in a `u8`.
    schema_depth: u32 = 200,

    /// Nesting a Thrift footer may have before the reader stops skipping it. Class: hostile input.
    thrift_skip_depth: u32 = 100,

    /// How deep a regular expression's groups nest. Class: recursion in the compiler.
    regex_nesting: u32 = 256,

    /// The largest repeat count in a regular expression (`a{1000}`), RE2's own. Class: DuckDB.
    regex_repeat: u32 = 1000,

    /// Instructions a compiled regular expression may have; counted repetitions multiply their body. Class: size.
    regex_insts: u32 = 1 << 16,

    /// What `lp_expr_depth` leaves out of DuckDB's number: the levels its binder adds around an expression. Measured on
    /// DuckDB 2.0.1: a chain of 993 operators (994 levels of nodes) is its deepest at the default 1000, and 994 is
    /// refused, in a select list, WHERE, GROUP BY, ORDER BY, ON and QUALIFY alike.
    pub const expression_depth_offset: u32 = 6;

    /// How deep the rest of a version 2 plan's JSON nests: the plan, its node list, a node, a CASE's arms and one arm.
    /// Class: wire, and a constant: the expressions are a list of nodes whose operands are indices, so how long or how
    /// deep a plan is changes how many nodes it has, never how they nest.
    pub const flat_plan_json_depth: u32 = 5;

    /// A predicate tree binds to up to this many nodes (an AND, an OR and a NOT) per grouping level: the unit its depth
    /// is counted in, against the expression's one level per node.
    pub const bind_levels_per_group: u32 = 3;

    /// How deep a bound predicate tree may be: every grouping level binds to up to `bind_levels_per_group` nodes.
    pub fn predicateBindDepth(self: Limits) u32 {
        return self.filter_group_depth * bind_levels_per_group;
    }

    /// How deep a version 1 plan's JSON may nest on the wire, and a version 2 plan's `join`. Class: wire, and a constant:
    /// fixed to the version 1 wire protocol's depth (`3 * (32 * 3) + 16 = 304`) so older workers and newer coordinators
    /// agree even when local expression limits change.
    pub const v1_plan_json_depth: u32 = 3 * (32 * bind_levels_per_group) + 16;

    pub fn planJsonDepth(_: Limits) u32 {
        return v1_plan_json_depth;
    }

    /// The grouping level a predicate bound `bind_depth` levels deep is at, rounded down: a flat AND, OR or NOT is not a
    /// grouping parenthesis and stays on the level it started on, as it does in lowering.
    pub fn groupLevel(bind_depth: u32) u32 {
        return bind_depth / bind_levels_per_group;
    }
};

/// A configured `max_expression_depth` as text: a whole number of levels, 1 or more. Null for anything else, so every
/// entry point (the CLI flag, libzpq's option, the service's environment) refuses the same values.
pub fn parseDepth(text: []const u8) ?u32 {
    const n = std.fmt.parseInt(u32, std.mem.trim(u8, text, " \t"), 10) catch return null;
    return if (n == 0) null else n;
}

/// The limits every entry point runs with today. A value passed from each entry point replaces this when a limit
/// becomes configurable.
pub const default: Limits = .{};

test "the depth limit's default admits a chain of 993 operators and refuses 994" {
    // A chain of k operators is k + 1 levels of nodes (the operators and the leaf).
    try std.testing.expect(993 + 1 + Limits.expression_depth_offset <= default.max_expression_depth);
    try std.testing.expect(994 + 1 + Limits.expression_depth_offset > default.max_expression_depth);
}

test "a configured depth is a whole number of levels from 1" {
    try std.testing.expectEqual(@as(?u32, 1000), parseDepth("1000"));
    try std.testing.expectEqual(@as(?u32, 1), parseDepth(" 1 "));
    try std.testing.expectEqual(@as(?u32, 4_294_967_295), parseDepth("4294967295"));
    for ([_][]const u8{ "", "0", "-1", "1.5", "1e3", "ten", "4294967296", "1000 levels" }) |text|
        try std.testing.expectEqual(@as(?u32, null), parseDepth(text));
}

test "derived limits keep the values they replaced" {
    try std.testing.expectEqual(@as(u32, 99), default.predicateBindDepth());
    try std.testing.expectEqual(@as(u32, 304), default.planJsonDepth());
    try std.testing.expectEqual(@as(u32, 0), Limits.groupLevel(0));
    try std.testing.expectEqual(@as(u32, 0), Limits.groupLevel(2));
    try std.testing.expectEqual(@as(u32, 1), Limits.groupLevel(3));
    try std.testing.expectEqual(@as(u32, 1), Limits.groupLevel(5));
    try std.testing.expectEqual(@as(u32, 2), Limits.groupLevel(6));
}
