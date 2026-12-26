//! Exhaustive dialect rules for expression, filter, and aggregate meaning.
//!
//! Callers never branch on a dialect flag: every semantic decision returns an
//! action or an exact refusal from an exhaustive switch over dialect, column
//! class, and literal kind, so adding a dialect or type fails to compile until
//! every cell is filled.
const std = @import("std");
const limits = @import("limits.zig");
const expr_agg = @import("expr/aggregate/types.zig");

/// Query dialects supported by the binder. Future dialects (e.g. `postgres`)
/// add one variant here and fill every switch in this file.
pub const Dialect = enum {
    sql,
    flags,
    /// Temporary compatibility column holding the browser ABI's exact current
    /// behavior (SQL parsing with flags-style filter and temporal aggregate
    /// semantics). Removable once aligned with `sql`.
    wasm,
    /// Decoded v1/v2 wire plans: each filter comparison takes its meaning from
    /// its own literal's kind (`.flag_token` follows flags rules, `.sql_*`
    /// follows SQL rules), and `sum`/`avg` on temporal columns consults only
    /// the `sql_temporals` flag of the call that carries it.
    wire,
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

pub const TemporalAggAction = enum { refuse, raw_ticks, from_call };

pub const FilterSurface = struct {
    col_vs_col: bool,
    ilike: bool,
    expr_in: bool,
    expr_null_check: bool,
    expr_like: bool,
};

pub const ColumnOrderFlag = enum { ignore, allow_non_csv };
pub const BindOrder = enum { calls_filter_keys, filter_keys_calls };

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
    group_by_select_alias: bool,
    column_order_flag: ColumnOrderFlag,
    bind_order: BindOrder,
    limits: DepthLimits,

    pub const sql: Rules = forDialect(.sql);
    pub const flags: Rules = forDialect(.flags);
    pub const wasm: Rules = forDialect(.wasm);
    pub const wire: Rules = forDialect(.wire);

    pub fn forDialect(dialect: Dialect) Rules {
        const d = DepthLimits.fromLimits(limits.default);
        return switch (dialect) {
            .sql => .{
                .dialect = .sql,
                .group_by_select_alias = true,
                .column_order_flag = .ignore,
                .bind_order = .calls_filter_keys,
                .limits = d,
            },
            .flags => .{
                .dialect = .flags,
                .group_by_select_alias = false,
                .column_order_flag = .allow_non_csv,
                .bind_order = .filter_keys_calls,
                .limits = d,
            },
            .wasm => .{
                .dialect = .wasm,
                .group_by_select_alias = true,
                .column_order_flag = .ignore,
                .bind_order = .calls_filter_keys,
                .limits = d,
            },
            .wire => .{
                .dialect = .wire,
                .group_by_select_alias = false,
                .column_order_flag = .ignore,
                .bind_order = .calls_filter_keys,
                .limits = d,
            },
        };
    }

    pub fn compare(self: Rules, op: CompareOp, lit_kind: LiteralKind, col_class: ColumnClass) CompareAction {
        // NULL compares UNKNOWN even on INTERVAL (`filter/parser.zig:1691`).
        if (lit_kind == .sql_null) return .always_unknown;
        return switch (self.dialect) {
            .sql, .wire => switch (col_class) {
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
            .flags, .wasm => switch (col_class) {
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
            .sql, .wire => switch (lit_kind) {
                .sql_int, .sql_string, .flag_token => .cast_varchar_to_i64,
                .sql_number => .{ .refuse = .varchar_vs_number },
                .sql_bool => .{ .refuse = .varchar_vs_bool },
                .sql_typed => .{ .refuse = .typed_literal_column },
                .sql_null => unreachable,
            },
            .flags, .wasm => switch (lit_kind) {
                .flag_token, .sql_string, .sql_int, .sql_number, .sql_bool, .sql_typed => .compare_as_column,
                .sql_null => unreachable,
            },
        };
    }

    pub fn temporalAgg(self: Rules, func: expr_agg.AggFunc) TemporalAggAction {
        return switch (self.dialect) {
            .sql => switch (func) {
                .sum, .avg => .refuse,
                .count,
                .count_distinct,
                .min,
                .max,
                .var_samp,
                .var_pop,
                .stddev_samp,
                .stddev_pop,
                .approx_count_distinct,
                .quantile_cont,
                .string_agg,
                .arg_max,
                .arg_min,
                => .raw_ticks,
            },
            .wire => switch (func) {
                .sum, .avg => .from_call,
                .count,
                .count_distinct,
                .min,
                .max,
                .var_samp,
                .var_pop,
                .stddev_samp,
                .stddev_pop,
                .approx_count_distinct,
                .quantile_cont,
                .string_agg,
                .arg_max,
                .arg_min,
                => .raw_ticks,
            },
            .flags, .wasm => switch (func) {
                .count,
                .count_distinct,
                .sum,
                .min,
                .max,
                .avg,
                .var_samp,
                .var_pop,
                .stddev_samp,
                .stddev_pop,
                .approx_count_distinct,
                .quantile_cont,
                .string_agg,
                .arg_max,
                .arg_min,
                => .raw_ticks,
            },
        };
    }

    pub fn filterSurface(self: Rules) FilterSurface {
        return switch (self.dialect) {
            .sql, .wire => .{
                .col_vs_col = true,
                .ilike = true,
                .expr_in = true,
                .expr_null_check = true,
                .expr_like = true,
            },
            .flags, .wasm => .{
                .col_vs_col = false,
                .ilike = false,
                .expr_in = false,
                .expr_null_check = false,
                .expr_like = false,
            },
        };
    }
};

test "rules: exhaustive compare, temporalAgg, surface, and limits" {
    const t = std.testing;
    const sql = Rules.forDialect(.sql);
    const flags = Rules.forDialect(.flags);
    const wasm = Rules.forDialect(.wasm);
    const wire = Rules.forDialect(.wire);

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

    // Key SQL vs flags vs WASM cells.
    try t.expectEqual(CompareAction.cast_varchar_to_i64, sql.compare(.eq, .sql_int, .varchar));
    try t.expectEqual(CompareAction.cast_varchar_to_i64, sql.compare(.ne, .sql_int, .varchar));
    try t.expectEqual(CompareAction{ .refuse = .varchar_vs_number }, sql.compare(.ord, .sql_int, .varchar));
    try t.expectEqual(CompareAction{ .refuse = .varchar_vs_number }, sql.compare(.eq, .sql_number, .varchar));
    try t.expectEqual(CompareAction{ .refuse = .varchar_vs_bool }, sql.compare(.eq, .sql_bool, .varchar));
    try t.expectEqual(CompareAction.compare_as_column, flags.compare(.eq, .sql_int, .varchar));
    try t.expectEqual(CompareAction.compare_as_column, wasm.compare(.eq, .sql_int, .varchar));

    try t.expectEqual(CompareAction{ .refuse = .temporal_vs_number }, sql.compare(.ord, .sql_int, .temporal));
    try t.expectEqual(CompareAction.temporal_string_strict, sql.compare(.ord, .sql_string, .temporal));
    try t.expectEqual(CompareAction.temporal_raw_ticks, flags.compare(.ord, .sql_int, .temporal));
    try t.expectEqual(CompareAction.temporal_raw_ticks, wasm.compare(.ord, .sql_int, .temporal));

    try t.expectEqual(CompareAction.float_keep_double, sql.compare(.eq, .sql_number, .float32));
    try t.expectEqual(CompareAction.float_round_f32, flags.compare(.eq, .sql_number, .float32));
    try t.expectEqual(CompareAction.float_round_f32, wasm.compare(.eq, .sql_number, .float32));
    // FLOAT16 flag tokens compare in DOUBLE (compare_as_column), never rounded to f32; SQL numbers stay float_keep_double.
    try t.expectEqual(CompareAction.compare_as_column, flags.compare(.eq, .flag_token, .float16));
    try t.expectEqual(CompareAction.compare_as_column, wasm.compare(.eq, .flag_token, .float16));
    try t.expectEqual(CompareAction.compare_as_column, sql.compare(.eq, .flag_token, .float16));
    try t.expectEqual(CompareAction.compare_as_column, wire.compare(.eq, .flag_token, .float16));
    try t.expectEqual(CompareAction.float_keep_double, sql.compare(.eq, .sql_number, .float16));
    try t.expectEqual(CompareAction.float_keep_double, wire.compare(.eq, .sql_number, .float16));
    try t.expectEqual(CompareAction.compare_as_column, flags.compare(.eq, .sql_number, .float16));
    try t.expectEqual(CompareAction.compare_as_column, wasm.compare(.eq, .sql_number, .float16));

    // Decoded wire plans match flags on every flag_token cell and SQL on every cell.
    for (std.enums.values(CompareOp)) |op| {
        for (std.enums.values(ColumnClass)) |cc| {
            try t.expectEqual(flags.compare(op, .flag_token, cc), wire.compare(op, .flag_token, cc));
            for (std.enums.values(LiteralKind)) |lk| {
                try t.expectEqual(sql.compare(op, lk, cc), wire.compare(op, lk, cc));
            }
        }
    }
    try t.expectEqual(TemporalAggAction.from_call, wire.temporalAgg(.sum));
    try t.expectEqual(TemporalAggAction.from_call, wire.temporalAgg(.avg));
    try t.expectEqual(TemporalAggAction.raw_ticks, wire.temporalAgg(.min));
    try t.expect(wire.filterSurface().col_vs_col and wire.filterSurface().ilike and wire.filterSurface().expr_in and wire.filterSurface().expr_null_check and wire.filterSurface().expr_like);
    try t.expect(sql.group_by_select_alias);
    try t.expect(wasm.group_by_select_alias);
    try t.expect(!flags.group_by_select_alias);
    try t.expect(!wire.group_by_select_alias);
    try t.expectEqual(ColumnOrderFlag.ignore, sql.column_order_flag);
    try t.expectEqual(ColumnOrderFlag.allow_non_csv, flags.column_order_flag);
    try t.expectEqual(ColumnOrderFlag.ignore, wasm.column_order_flag);
    try t.expectEqual(ColumnOrderFlag.ignore, wire.column_order_flag);

    try t.expectEqual(CompareAction.cast_varchar_to_i64, sql.inMemberOnVarchar(.sql_int));
    try t.expectEqual(CompareAction{ .refuse = .typed_literal_column }, sql.inMemberOnVarchar(.sql_typed));
    try t.expectEqual(CompareAction.compare_as_column, flags.inMemberOnVarchar(.sql_int));
    try t.expectEqual(CompareAction.compare_as_column, wasm.inMemberOnVarchar(.sql_int));

    try t.expectEqual(TemporalAggAction.refuse, sql.temporalAgg(.sum));
    try t.expectEqual(TemporalAggAction.refuse, sql.temporalAgg(.avg));
    try t.expectEqual(TemporalAggAction.raw_ticks, sql.temporalAgg(.min));
    try t.expectEqual(TemporalAggAction.raw_ticks, flags.temporalAgg(.sum));
    try t.expectEqual(TemporalAggAction.raw_ticks, flags.temporalAgg(.avg));
    try t.expectEqual(TemporalAggAction.raw_ticks, wasm.temporalAgg(.sum));

    try t.expect(sql.filterSurface().col_vs_col and sql.filterSurface().ilike and sql.filterSurface().expr_in and sql.filterSurface().expr_null_check and sql.filterSurface().expr_like);
    try t.expect(!flags.filterSurface().col_vs_col and !flags.filterSurface().ilike and !flags.filterSurface().expr_in and !flags.filterSurface().expr_null_check and !flags.filterSurface().expr_like);
    try t.expect(!wasm.filterSurface().col_vs_col and !wasm.filterSurface().ilike and !wasm.filterSurface().expr_in and !wasm.filterSurface().expr_null_check and !wasm.filterSurface().expr_like);

    try t.expectEqual(BindOrder.calls_filter_keys, sql.bind_order);
    try t.expectEqual(BindOrder.filter_keys_calls, flags.bind_order);
    try t.expectEqual(BindOrder.calls_filter_keys, wasm.bind_order);
    try t.expectEqual(BindOrder.calls_filter_keys, wire.bind_order);

    try t.expectEqual(limits.default.expression_depth, sql.limits.recursion);
    try t.expectEqual(limits.default.filter_group_depth, sql.limits.filter_group);
}
