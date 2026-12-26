//! Dialect rules for literal comparisons, `sum`/`avg` over temporal columns,
//! filter surface, and expression depth limits (`sql` vs `flags`).
//!
//! Each decision here returns an action, refusal, or boolean from an exhaustive
//! switch over dialect (and, for comparisons, column class and literal kind), so
//! adding a dialect or type fails to compile until every cell is filled.
const std = @import("std");
const limits = @import("limits.zig");

/// Query dialects supported by the binder. Future dialects (e.g. `postgres`)
/// add one variant here and fill every switch in this file.
pub const Dialect = enum {
    sql,
    flags,
};

pub const CompareOp = enum { eq, ne, ord };

pub const LiteralKind = enum {
    flag_token,
    sql_string,
    sql_int,
    sql_number,
    sql_bool,
    sql_null,
    sql_typed,
};

pub const ColumnClass = enum {
    integer,
    float32,
    float16,
    float64,
    decimal,
    boolean,
    varchar,
    uuid,
    temporal,
    interval,
};

pub const Refusal = enum {
    interval_compare,
    varchar_vs_number,
    varchar_vs_bool,
    temporal_vs_number,
    typed_literal_column,
};

pub const CompareAction = union(enum) {
    compare_as_column,
    cast_varchar_to_i64,
    float_keep_double,
    float_round_f32,
    temporal_raw_ticks,
    temporal_string_strict,
    always_unknown,
    refuse: Refusal,
};

pub const FilterSurface = struct {
    col_vs_col: bool,
    ilike: bool,
    expr_in: bool,
    expr_null_check: bool,
    expr_like: bool,
};

/// Structural depth caps kept separate by reason (see `limits.zig`).
pub const DepthLimits = struct {
    recursion: u32,
    filter_group: u32,

    pub fn fromLimits(l: limits.Limits) DepthLimits {
        return .{
            .recursion = l.expression_depth,
            .filter_group = l.filter_group_depth,
        };
    }
};

pub const Rules = struct {
    dialect: Dialect,
    limits: DepthLimits,

    pub const sql: Rules = forDialect(.sql);
    pub const flags: Rules = forDialect(.flags);

    pub fn forDialect(dialect: Dialect) Rules {
        return .{
            .dialect = dialect,
            .limits = DepthLimits.fromLimits(limits.default),
        };
    }

    pub fn compare(self: Rules, op: CompareOp, lit_kind: LiteralKind, col_class: ColumnClass) CompareAction {
        // NULL compares UNKNOWN even on INTERVAL (`filter/parser.zig:1691`).
        if (lit_kind == .sql_null) return .always_unknown;
        return switch (self.dialect) {
            .sql => switch (col_class) {
                .interval => switch (lit_kind) {
                    .flag_token, .sql_string, .sql_int, .sql_number, .sql_bool, .sql_typed => .{ .refuse = .interval_compare },
                    .sql_null => unreachable,
                },
                .varchar => switch (lit_kind) {
                    .sql_int => switch (op) {
                        .eq, .ne => .cast_varchar_to_i64,
                        .ord => .{ .refuse = .varchar_vs_number },
                    },
                    .sql_number => .{ .refuse = .varchar_vs_number },
                    .sql_bool => .{ .refuse = .varchar_vs_bool },
                    .flag_token, .sql_string, .sql_typed => .compare_as_column,
                    .sql_null => unreachable,
                },
                .temporal => switch (lit_kind) {
                    .sql_int, .sql_number => .{ .refuse = .temporal_vs_number },
                    .sql_string => .temporal_string_strict,
                    .flag_token => .temporal_raw_ticks,
                    .sql_bool, .sql_typed => .compare_as_column,
                    .sql_null => unreachable,
                },
                .float32 => switch (lit_kind) {
                    .sql_int, .sql_number => .float_keep_double,
                    .flag_token => .float_round_f32,
                    .sql_string, .sql_bool, .sql_typed => .compare_as_column,
                    .sql_null => unreachable,
                },
                .float16 => switch (lit_kind) {
                    .sql_int, .sql_number => .float_keep_double,
                    .flag_token, .sql_string, .sql_bool, .sql_typed => .compare_as_column,
                    .sql_null => unreachable,
                },
                .integer, .float64, .decimal, .boolean => switch (lit_kind) {
                    .sql_int, .sql_number => .float_keep_double,
                    .flag_token, .sql_string, .sql_bool, .sql_typed => .compare_as_column,
                    .sql_null => unreachable,
                },
                .uuid => switch (lit_kind) {
                    .flag_token, .sql_string, .sql_int, .sql_number, .sql_bool, .sql_typed => .compare_as_column,
                    .sql_null => unreachable,
                },
            },
            .flags => switch (col_class) {
                .interval => switch (lit_kind) {
                    .flag_token, .sql_string, .sql_int, .sql_number, .sql_bool, .sql_typed => .{ .refuse = .interval_compare },
                    .sql_null => unreachable,
                },
                .varchar => switch (lit_kind) {
                    .flag_token, .sql_string, .sql_int, .sql_number, .sql_bool, .sql_typed => .compare_as_column,
                    .sql_null => unreachable,
                },
                .temporal => switch (lit_kind) {
                    .flag_token, .sql_int, .sql_string => .temporal_raw_ticks,
                    .sql_number, .sql_bool, .sql_typed => .compare_as_column,
                    .sql_null => unreachable,
                },
                .float32 => switch (lit_kind) {
                    .flag_token, .sql_int, .sql_number => .float_round_f32,
                    .sql_string, .sql_bool, .sql_typed => .compare_as_column,
                    .sql_null => unreachable,
                },
                .float16 => switch (lit_kind) {
                    .flag_token, .sql_string, .sql_int, .sql_number, .sql_bool, .sql_typed => .compare_as_column,
                    .sql_null => unreachable,
                },
                .integer, .float64, .decimal, .boolean, .uuid => switch (lit_kind) {
                    .flag_token, .sql_string, .sql_int, .sql_number, .sql_bool, .sql_typed => .compare_as_column,
                    .sql_null => unreachable,
                },
            },
        };
    }

    /// Action for an IN-list member on a VARCHAR column when at least one
    /// member in the list is an integer literal (`sql_int`).
    pub fn inMemberOnVarchar(self: Rules, lit_kind: LiteralKind) CompareAction {
        if (lit_kind == .sql_null) return .always_unknown;
        return switch (self.dialect) {
            .sql => switch (lit_kind) {
                .sql_int, .sql_string, .flag_token => .cast_varchar_to_i64,
                .sql_number => .{ .refuse = .varchar_vs_number },
                .sql_bool => .{ .refuse = .varchar_vs_bool },
                .sql_typed => .{ .refuse = .typed_literal_column },
                .sql_null => unreachable,
            },
            .flags => switch (lit_kind) {
                .flag_token, .sql_string, .sql_int, .sql_number, .sql_bool, .sql_typed => .compare_as_column,
                .sql_null => unreachable,
            },
        };
    }

    /// Whether `sum` and `avg` over temporal columns take raw ticks (`.flags`)
    /// or refuse (`.sql`). Other aggregates decide temporal types in the binder.
    pub fn temporalSumAvgRaw(self: Rules) bool {
        return switch (self.dialect) {
            .sql => false,
            .flags => true,
        };
    }

    pub fn filterSurface(self: Rules) FilterSurface {
        return switch (self.dialect) {
            .sql => .{
                .col_vs_col = true,
                .ilike = true,
                .expr_in = true,
                .expr_null_check = true,
                .expr_like = true,
            },
            .flags => .{
                .col_vs_col = false,
                .ilike = false,
                .expr_in = false,
                .expr_null_check = false,
                .expr_like = false,
            },
        };
    }
};

test "rules: exhaustive compare, sum and avg of dates, surface, and limits" {
    const t = std.testing;
    const sql = Rules.forDialect(.sql);
    const flags = Rules.forDialect(.flags);

    // Every (Dialect, CompareOp, LiteralKind, ColumnClass) cell is total and satisfies core invariants.
    for (std.enums.values(Dialect)) |d| {
        const r = Rules.forDialect(d);
        for (std.enums.values(CompareOp)) |op| {
            for (std.enums.values(LiteralKind)) |lk| {
                for (std.enums.values(ColumnClass)) |cc| {
                    const act = r.compare(op, lk, cc);
                    if (lk == .sql_null) {
                        try t.expectEqual(CompareAction.always_unknown, act);
                    } else if (cc == .interval) {
                        try t.expectEqual(CompareAction{ .refuse = .interval_compare }, act);
                    }
                }
            }
        }
    }

    // Key SQL vs flags cells.
    try t.expectEqual(CompareAction.cast_varchar_to_i64, sql.compare(.eq, .sql_int, .varchar));
    try t.expectEqual(CompareAction.cast_varchar_to_i64, sql.compare(.ne, .sql_int, .varchar));
    try t.expectEqual(CompareAction{ .refuse = .varchar_vs_number }, sql.compare(.ord, .sql_int, .varchar));
    try t.expectEqual(CompareAction{ .refuse = .varchar_vs_number }, sql.compare(.eq, .sql_number, .varchar));
    try t.expectEqual(CompareAction{ .refuse = .varchar_vs_bool }, sql.compare(.eq, .sql_bool, .varchar));
    try t.expectEqual(CompareAction.compare_as_column, flags.compare(.eq, .sql_int, .varchar));

    try t.expectEqual(CompareAction{ .refuse = .temporal_vs_number }, sql.compare(.ord, .sql_int, .temporal));
    try t.expectEqual(CompareAction.temporal_string_strict, sql.compare(.ord, .sql_string, .temporal));
    try t.expectEqual(CompareAction.temporal_raw_ticks, flags.compare(.ord, .sql_int, .temporal));

    try t.expectEqual(CompareAction.float_keep_double, sql.compare(.eq, .sql_number, .float32));
    try t.expectEqual(CompareAction.float_round_f32, flags.compare(.eq, .sql_number, .float32));
    // FLOAT16 flag tokens compare in DOUBLE (compare_as_column), never rounded to f32; SQL numbers stay float_keep_double.
    try t.expectEqual(CompareAction.compare_as_column, flags.compare(.eq, .flag_token, .float16));
    try t.expectEqual(CompareAction.compare_as_column, sql.compare(.eq, .flag_token, .float16));
    try t.expectEqual(CompareAction.float_keep_double, sql.compare(.eq, .sql_number, .float16));
    try t.expectEqual(CompareAction.compare_as_column, flags.compare(.eq, .sql_number, .float16));

    try t.expectEqual(CompareAction.cast_varchar_to_i64, sql.inMemberOnVarchar(.sql_int));
    try t.expectEqual(CompareAction{ .refuse = .typed_literal_column }, sql.inMemberOnVarchar(.sql_typed));
    try t.expectEqual(CompareAction.compare_as_column, flags.inMemberOnVarchar(.sql_int));

    try t.expect(!sql.temporalSumAvgRaw());
    try t.expect(flags.temporalSumAvgRaw());

    try t.expect(sql.filterSurface().col_vs_col and sql.filterSurface().ilike and sql.filterSurface().expr_in and sql.filterSurface().expr_null_check and sql.filterSurface().expr_like);
    try t.expect(!flags.filterSurface().col_vs_col and !flags.filterSurface().ilike and !flags.filterSurface().expr_in and !flags.filterSurface().expr_null_check and !flags.filterSurface().expr_like);

    try t.expectEqual(limits.default.expression_depth, sql.limits.recursion);
    try t.expectEqual(limits.default.filter_group_depth, sql.limits.filter_group);
}
