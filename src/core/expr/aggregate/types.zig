const std = @import("std");
const schema = @import("../../schema.zig");
const testing = std.testing;
const expr_ast = @import("../ast.zig");
const expr_eval = @import("../eval.zig");
const filter_ast = @import("../../filter/ast.zig");
const filter_eval = @import("../../filter/eval.zig");

pub const AggFunc = enum {
    count,
    count_distinct,
    sum,
    min,
    max,
    avg,
    /// `var_samp`, `var_pop`, `stddev_samp`, `stddev_pop` (`variance` and `stddev` are the sample forms): a DOUBLE
    /// from the running mean and sum of squared deviations (`Moments`), NULL where the form has too few values.
    var_samp,
    var_pop,
    stddev_samp,
    stddev_pop,
    /// `approx_count_distinct(col)`: DuckDB's HyperLogLog (`hll.zig`), a BIGINT, 0 over no values.
    approx_count_distinct,
    /// `median(x)` and `quantile_cont(x, q)`: the interpolated quantile of a number's values, a DOUBLE (`AggCall.q`).
    quantile_cont,
    /// `string_agg(x, sep)` (also `group_concat`, `listagg`): the non-NULL texts of the group in scan order, joined by
    /// the constant `AggCall.sep`; NULL over none.
    string_agg,
    /// `arg_max(arg, val)` and `arg_min(arg, val)` (also `max_by`, `min_by`): the `arg` of the first row with the
    /// greatest or least `val` (`AggCall.arg2`), rows with either NULL ignored; `argminmax.zig`.
    arg_max,
    arg_min,

    /// A function only the generic fold and merge (`foldGroupedOne`, `scalar.zig`) run: the specialized strategies
    /// (dense, coded, owner records, partitioned, sketch) know the original six and decline a query that has one of
    /// these, so none can reach an arm it was not written for.
    pub fn extended(f: AggFunc) bool {
        return switch (f) {
            .count, .count_distinct, .sum, .min, .max, .avg => false,
            .var_samp, .var_pop, .stddev_samp, .stddev_pop, .approx_count_distinct, .quantile_cont, .string_agg, .arg_max, .arg_min => true,
        };
    }
};

/// The running state of the variance family: Welford's streaming mean and sum of squared deviations (DOI
/// 10.2307/1266577) as DuckDB 2.0 folds them, so a row group folds in row order and the row groups combine in input
/// order (the ordered-block mode every `f64` result is already in) to the same bits at every `-j`.
pub const Moments = struct {
    count: u64 = 0,
    mean: f64 = 0,
    dsquared: f64 = 0,

    pub fn add(self: *Moments, x: f64) void {
        self.count += 1;
        const mean_differential = (x - self.mean) / @as(f64, @floatFromInt(self.count));
        const new_mean = self.mean + mean_differential;
        const dsquared_increment = (x - new_mean) * (x - self.mean);
        self.dsquared += dsquared_increment;
        self.mean = new_mean;
    }

    /// Chan et al.'s pairwise combine, with DuckDB's fused multiply-add for the mean.
    pub fn combine(target: *Moments, source: Moments) error{Overflow}!void {
        if (target.count == 0) {
            target.* = source;
        } else if (source.count > 0) {
            const count = std.math.add(u64, target.count, source.count) catch return error.Overflow;
            const target_count: f64 = @floatFromInt(target.count);
            const source_count: f64 = @floatFromInt(source.count);
            const total_count: f64 = @floatFromInt(count);
            const delta = source.mean - target.mean;
            const mean = @mulAdd(f64, source_count / total_count, delta, target.mean);
            target.dsquared = source.dsquared + target.dsquared + delta * delta * source_count * target_count / total_count;
            target.mean = mean;
            target.count = count;
        }
    }

    /// The answer of `func`, null where the form has too few values: the sample forms need two, the population forms one
    /// (and give 0 for one).
    pub fn result(self: Moments, func: AggFunc) ?f64 {
        const n: f64 = @floatFromInt(self.count);
        return switch (func) {
            .var_samp => if (self.count <= 1) null else self.dsquared / (n - 1),
            .var_pop => if (self.count == 0) null else if (self.count > 1) self.dsquared / n else 0,
            .stddev_samp => if (self.count <= 1) null else @sqrt(self.dsquared / (n - 1)),
            .stddev_pop => if (self.count == 0) null else if (self.count > 1) @sqrt(self.dsquared / n) else 0,
            else => unreachable,
        };
    }
};

test "Moments: DuckDB 2.0.0's Welford fold, its NULLs, and a combine of two halves" {
    const T = std.testing;
    var m: Moments = .{};
    // Values from DuckDB: `var_samp`, `var_pop`, `stddev_pop` over (2, 4, 4, 4, 5, 5, 7, 9).
    for ([_]f64{ 2, 4, 4, 4, 5, 5, 7, 9 }) |x| m.add(x);
    try T.expectEqual(@as(?f64, 4.571428571428571), m.result(.var_samp));
    try T.expectEqual(@as(?f64, 4.0), m.result(.var_pop));
    try T.expectEqual(@as(?f64, 2.0), m.result(.stddev_pop));
    // Ill-conditioned: three values about 10^9 apart by tenths, bit for bit what DuckDB answers.
    var near: Moments = .{};
    for ([_]f64{ 1e9 + 0.1, 1e9 + 0.2, 1e9 + 0.4 }) |x| near.add(x);
    try T.expectEqual(@as(?f64, 0.023333316644034596), near.result(.var_samp));
    try T.expectEqual(@as(?f64, 0.015555544429356397), near.result(.var_pop));
    try T.expectEqual(@as(?f64, 0.1527524685366315), near.result(.stddev_samp));
    try T.expectEqual(@as(?f64, 0.12472186828842967), near.result(.stddev_pop));
    // One value: the sample forms are NULL, the population forms 0. None: all NULL.
    var one: Moments = .{};
    one.add(42.5);
    try T.expectEqual(@as(?f64, null), one.result(.var_samp));
    try T.expectEqual(@as(?f64, null), one.result(.stddev_samp));
    try T.expectEqual(@as(?f64, 0.0), one.result(.var_pop));
    try T.expectEqual(@as(?f64, 0.0), one.result(.stddev_pop));
    const none: Moments = .{};
    inline for (.{ .var_samp, .var_pop, .stddev_samp, .stddev_pop }) |f| try T.expectEqual(@as(?f64, null), none.result(f));
    // Infinity and NaN poison the result, as in DuckDB.
    var bad: Moments = .{};
    for ([_]f64{ 1, std.math.inf(f64), 3 }) |x| bad.add(x);
    try T.expect(std.math.isNan(bad.result(.var_pop).?));
    // Two halves combine to the whole within rounding, and an empty side is the identity.
    var lo: Moments = .{};
    var hi: Moments = .{};
    for ([_]f64{ 2, 4, 4, 4 }) |x| lo.add(x);
    for ([_]f64{ 5, 5, 7, 9 }) |x| hi.add(x);
    try lo.combine(hi);
    try T.expectApproxEqRel(@as(f64, 4.571428571428571), lo.result(.var_samp).?, 1e-15);
    var empty: Moments = .{};
    try empty.combine(hi);
    try T.expectEqual(hi, empty);
    try lo.combine(.{});
    try T.expectEqual(@as(u64, 8), lo.count);
    var full: Moments = .{ .count = std.math.maxInt(u64), .mean = 1, .dsquared = 1 };
    try T.expectError(error.Overflow, full.combine(hi));
}

/// One aggregate call. `arg` is null only for `count(*)`. `where` is
/// null when there's no FILTER clause (apply to all surviving rows).
pub const AggCall = struct {
    func: AggFunc,
    /// Value expression. Null iff `func == .count` and the source
    /// was `count(*)`. For other funcs, must be present and resolve
    /// to a numeric type (i64 / f64).
    arg: ?expr_ast.Expr,
    /// Optional FILTER (WHERE ...) predicate. Null = no per-agg gate.
    where: ?filter_ast.Filter,
    /// User-supplied alias (or auto-generated if AS was omitted).
    alias: []const u8,
    /// Set when AS was omitted: the call's source text (`sum(x)`, `count(*)`), the output name to fall back on when
    /// the bare function name `alias` defaults to would clash with another output column.
    default_name: ?[]const u8 = null,
    /// Result lane resolved at parse time.
    result: ResultShape,
    /// Added to every value `sum` folds: `sum(x + c)` folds `x` and adds `c` per value, as many times as there are
    /// values, so the constant is never materialized per row (see the parser's `sumOffset`).
    offset: i64 = 0,
    /// `avg_state(x)`: an avg that answers its mergeable sum and count instead of the mean. It folds exactly as
    /// `avg(x)` does (same `func` and `result`); only what it answers differs.
    state: bool = false,
    /// An avg over a DECIMAL that HAVING or ORDER BY compares (`SelectColumn.compared`): its cell keeps the exact sum
    /// and count, as avg_state's does, so they read the DOUBLE an expression reads; the result program then answers
    /// the rounded DECIMAL mean every bare avg does.
    compared: bool = false,
    /// `min`/`max` of `make_date(col)`, folded over `col` itself (`arg`): the answer is the DATE those days are.
    as_date: bool = false,
    /// The quantile `quantile_cont` takes (`median` is 0.5), a constant in [0, 1].
    q: f64 = 0.5,
    /// The text `string_agg` puts between values.
    sep: []const u8 = ",",
    /// The values `arg_max` and `arg_min` order by; `arg` is what they return.
    arg2: ?expr_ast.Expr = null,

    // INT96 chunks can decode to either exact width. DISTINCT keys must agree across chunks.
    pub fn narrowInt96Values(self: AggCall, col: filter_eval.Batch.Column) ?[]const i64 {
        const arg = self.arg orelse return null;
        if (col == .i64 and arg == .col_ref and arg.col_ref.physical_type == .INT96) return col.i64.values;
        return null;
    }
};

/// How an aggregate folds, and what it emits in the final 1-row parquet:
///   - single i64: count, sum/min/max of integer columns
///   - single f64: sum/min/max of float columns, avg's mean of a non-DECIMAL argument
///   - exact DECIMAL sum/min/max, and avg's mean of a DECIMAL argument (`avgDec`)
///   - avg_state's pair: `<alias>__sum` (f64, or DECIMAL(38, s)) + `<alias>__count: i64`
pub const ResultShape = enum {
    i64,
    f64,
    /// avg over a non-DECIMAL argument: a DOUBLE mean, or avg_state's f64 sum and count.
    avg_f64,
    /// String (BYTE_ARRAY/UTF8) min/max — bytewise/unsigned order.
    bytes,
    /// DECIMAL sum (DECIMAL(38, s)), min or max (the argument's type): exact. See `resultDec`.
    dec,
    /// avg over a DECIMAL: the exact sum and count, folded to the mean (`avgDec`) or answered as avg_state's pair.
    avg_dec,
};

/// The DECIMAL type a `.dec`/`.avg_dec` call's result has: sum widens to 38 digits at the argument's scale, as
/// DuckDB and Trino type it; min, max and avg_state (whose pair re-aggregates at it) keep the argument's type; avg's
/// mean is `avgDec` of it.
pub fn resultDec(call: AggCall) expr_ast.Dec {
    const arg = call.arg.?.decSpec().?;
    if (call.func == .avg and !call.state) return avgDec(arg);
    return if (call.func == .sum) arg.sum() else arg;
}

/// avg over DECIMAL(p, s) answers DECIMAL(p', s + p' - p), p' = min(38, p + 4): up to 4 more fractional digits, as
/// DataFusion's (p + 4, s + 4) whenever p <= 34, but never fewer integer digits, so at p = 38 the argument's own type,
/// as Trino types it. Never overflows: |mean| <= max |v|, which lies on the s grid and so on the finer s' one, and
/// rounding half away from zero to that grid cannot pass it.
pub fn avgDec(arg: expr_ast.Dec) expr_ast.Dec {
    const p = @min(expr_ast.Dec.max_precision, arg.precision + 4);
    return .{ .precision = p, .scale = arg.scale + (p - arg.precision) };
}

/// The rounded DECIMAL mean `call` ranks and answers by: at `avgDec` scale for avg, at the argument's for avg_state.
pub fn avgDecMean(call: AggCall, st: DecSum) expr_eval.Error!?i128 {
    const arg = call.arg.?.decSpec().?;
    return st.meanAt(resultDec(call).scale - arg.scale);
}

/// An exact DECIMAL sum. Wide enough that no run of i128 values can overflow it before 2^64 of them, so only the
/// final sum has to fit 38 digits — as in Trino, a sum may pass through larger values and come back.
pub const DecSum = struct {
    /// A 192-bit two's-complement sum split in two, so the state is 32 bytes like the other accumulators': no run of
    /// fewer than 2^64 values under 2^127 reaches 2^191.
    lo: u128 = 0,
    hi: i64 = 0,
    n: u64 = 0,

    pub fn get(self: DecSum) i192 {
        return (@as(i192, self.hi) << 128) | self.lo;
    }

    pub fn add(self: *DecSum, v: i192, n: u64) void {
        const sum = self.get() + v;
        self.lo = @truncate(@as(u192, @bitCast(sum)));
        self.hi = @intCast(sum >> 128);
        self.n += n;
    }

    /// The exact sum at any width (up to 192 bits), null over no values: what an avg reports beside its mean.
    pub fn wide(self: DecSum) ?i192 {
        return if (self.n == 0) null else self.get();
    }

    /// The sum as a 38-digit DECIMAL: null over no values, an error past 38 digits rather than a wrapped value.
    pub fn result(self: DecSum) expr_eval.Error!?i128 {
        if (self.n == 0) return null;
        return try fit38(self.get());
    }

    /// The mean rounded half away from zero to the argument's scale (Trino's rule for avg over a DECIMAL).
    pub fn mean(self: DecSum) expr_eval.Error!?i128 {
        return self.meanAt(0);
    }

    /// The mean at `shift` more digits of scale (at most 4), rounded half away from zero. |sum| * 10^shift can pass
    /// 192 bits, so it divides the whole quotient first: the remainder is under 2^64, its shifted double under 2^79.
    pub fn meanAt(self: DecSum, shift: u8) expr_eval.Error!?i128 {
        std.debug.assert(shift <= 4);
        if (self.n == 0) return null;
        const v = self.get();
        const n: u192 = self.n;
        const q = @abs(v) / n;
        const r: u128 = @intCast(@abs(v) % n);
        const scale: u128 = @intCast(expr_ast.pow10(shift));
        const frac = (2 * r * scale + self.n) / (2 * @as(u128, self.n));
        const whole = std.math.mul(u192, q, scale) catch return error.DecimalOverflow;
        const m = std.math.add(u192, whole, frac) catch return error.DecimalOverflow;
        const x = std.math.cast(i192, m) orelse return error.DecimalOverflow;
        return try fit38(if (v < 0) -x else x);
    }
};

fn fit38(v: i192) expr_eval.Error!i128 {
    const bound: i192 = expr_ast.pow10(expr_ast.Dec.max_precision);
    if (v >= bound or v <= -bound) return error.DecimalOverflow;
    return @intCast(v);
}

test "avg over DECIMAL(p, s) types as DECIMAL(min(38, p + 4), s + that widening)" {
    const Case = struct { p: u8, s: u8, want_p: u8, want_s: u8 };
    for ([_]Case{
        .{ .p = 9, .s = 2, .want_p = 13, .want_s = 6 },
        .{ .p = 34, .s = 0, .want_p = 38, .want_s = 4 },
        .{ .p = 34, .s = 33, .want_p = 38, .want_s = 37 },
        .{ .p = 35, .s = 0, .want_p = 38, .want_s = 3 },
        .{ .p = 35, .s = 34, .want_p = 38, .want_s = 37 },
        .{ .p = 36, .s = 35, .want_p = 38, .want_s = 37 },
        .{ .p = 38, .s = 0, .want_p = 38, .want_s = 0 },
        .{ .p = 38, .s = 37, .want_p = 38, .want_s = 37 },
        .{ .p = 38, .s = 38, .want_p = 38, .want_s = 38 },
    }) |c| {
        const got = avgDec(.{ .precision = c.p, .scale = c.s });
        try testing.expectEqual(c.want_p, got.precision);
        try testing.expectEqual(c.want_s, got.scale);
        // Never fewer integer digits than the argument's, so no mean of its values overflows.
        try testing.expectEqual(c.p - c.s, got.precision - got.scale);
    }
}

test "DecSum.meanAt rounds half away from zero at up to 4 more digits, past 192-bit products" {
    const Case = struct { sum: i192, n: u64, shift: u8, want: ?i128 };
    const big: i192 = expr_ast.pow10(37);
    for ([_]Case{
        .{ .sum = 0, .n = 0, .shift = 4, .want = null },
        .{ .sum = 10, .n = 4, .shift = 0, .want = 3 }, // 2.5 -> 3
        .{ .sum = -10, .n = 4, .shift = 0, .want = -3 },
        .{ .sum = 10, .n = 4, .shift = 4, .want = 25_000 },
        .{ .sum = 2, .n = 3, .shift = 4, .want = 6_667 }, // 0.66666.. -> 0.6667
        .{ .sum = -2, .n = 3, .shift = 4, .want = -6_667 },
        .{ .sum = 1, .n = 80_000, .shift = 4, .want = 0 }, // 0.0000125 -> 0.0000
        .{ .sum = 1, .n = 20_000, .shift = 4, .want = 1 }, // 0.00005 -> 0.0001
        .{ .sum = -1, .n = 20_000, .shift = 4, .want = -1 },
        // DECIMAL(38, 0) values near 10^37: the sum passes 38 digits, the mean is the input's exact value.
        .{ .sum = 3 * big, .n = 3, .shift = 0, .want = @intCast(big) },
        // DECIMAL(36, 35) mean of 5: at scale 37 it is 5 * 10^37 unscaled, which fits 38 digits.
        .{ .sum = 2 * 5 * expr_ast.pow10(35), .n = 2, .shift = 2, .want = 5 * expr_ast.pow10(37) },
        // 2^64 - 1 values of nearly 10^38 - 1, as the widest sum DecSum holds: |sum| * 10^4 needs 205 bits.
        .{
            .sum = (expr_ast.pow10(38) - 1) * @as(i192, std.math.maxInt(u64)),
            .n = std.math.maxInt(u64),
            .shift = 0,
            .want = expr_ast.pow10(38) - 1,
        },
        .{
            .sum = -(expr_ast.pow10(34) - 1) * @as(i192, std.math.maxInt(u64)),
            .n = std.math.maxInt(u64),
            .shift = 4,
            .want = -(expr_ast.pow10(34) - 1) * 10_000,
        },
    }) |c| {
        var d: DecSum = .{};
        if (c.n > 0) d.add(c.sum, c.n);
        try testing.expectEqual(c.want, try d.meanAt(c.shift));
    }
    // Against the 256-bit definition, round(|sum| * 10^shift / n) with its sign.
    var rng = std.Random.DefaultPrng.init(0xa5_9d_ec);
    const r = rng.random();
    for (0..20_000) |_| {
        const n = r.intRangeAtMost(u64, 1, if (r.boolean()) 1000 else std.math.maxInt(u64));
        const shift = r.intRangeAtMost(u8, 0, 4);
        const bound: i192 = expr_ast.pow10(r.intRangeAtMost(u8, shift + 1, 38));
        // A mean under 10^(38 - shift) - 1, so the shifted, rounded one fits.
        const per: i192 = @divTrunc(bound, @as(i192, expr_ast.pow10(shift))) - 1;
        const sum = r.intRangeLessThan(i192, -per, per) * @as(i192, n) + r.intRangeLessThan(i192, 0, @as(i192, n));
        var d: DecSum = .{};
        d.add(sum, n);
        const num = @as(u256, @abs(sum)) * @as(u256, @intCast(expr_ast.pow10(shift)));
        const q: i256 = @intCast((2 * num + n) / (2 * @as(u256, n)));
        const want: i128 = @intCast(if (sum < 0) -q else q);
        try testing.expectEqual(@as(?i128, want), try d.meanAt(shift));
        if (shift == 0) try testing.expectEqual(@as(?i128, want), try d.mean());
    }
}


pub const Error = error{
    BadAggArg,
    UnsupportedAggType,
    EmptyAggregate,
    DivideByZero,
    ExceededMemoryBudget,
    /// An integer aggregate result (i128 internally) exceeds the i64 range of
    /// the 1-row result *parquet* column. The JSON output path has no such
    /// limit; this only affects `--aggregate -o out.parquet`.
    AggIntTooWide,
} || std.mem.Allocator.Error || expr_eval.Error || filter_eval.Error;


/// avg over a non-DECIMAL argument: integer values summed exactly in `isum`, float values in `sum`. An integer avg
/// therefore never rounds before its one division, whatever order its partials merge in, so it needs no fixed merge
/// order (`orderSensitive`). Read the sum through `avgSum`.
pub const AvgState = struct {
    sum: f64,
    count: u64,
    isum: i128 = 0,
};

pub const ResolveError = error{ BadAggArg, UnsupportedAggType };

/// Determine the result shape of an agg call from its function and
/// arg type. Called at parse time so the AST carries the result
/// shape forward to accumulator init + finalization.
pub fn resolveResult(func: AggFunc, arg: ?expr_ast.Expr) ResolveError!ResultShape {
    return switch (func) {
        .count => .i64,
        .count_distinct => blk: {
            _ = arg orelse return error.BadAggArg;
            break :blk .i64;
        },
        .avg => if (arg != null and arg.?.typeOf() == .dec) .avg_dec else .avg_f64,
        // A DOUBLE whatever the numeric argument (a DECIMAL or an integer is read as one); dates, booleans and text
        // are DuckDB's binder errors.
        .var_samp, .var_pop, .stddev_samp, .stddev_pop => blk: {
            const e = arg orelse return error.BadAggArg;
            if (e.temporal() != null or e.isBoolean() or e.typeOf() == .str) return error.UnsupportedAggType;
            break :blk .f64;
        },
        // A column only: DuckDB hashes a value at the width its type has there, which an expression's SQL type may not
        // tell (the parser checks the column's own type against the file).
        // A DOUBLE whatever the integer or DOUBLE argument; a DECIMAL, a FLOAT (whose answer DuckDB types FLOAT), a date,
        // a BOOLEAN and text are other types' quantiles.
        .quantile_cont => blk: {
            const e = arg orelse return error.BadAggArg;
            if (e.temporal() != null or e.isBoolean() or e.typeOf() == .str or e.typeOf() == .dec) return error.UnsupportedAggType;
            if (e.involvesFloat()) return error.UnsupportedAggType;
            break :blk .f64;
        },
        // The argument's own type, as min and max have it: an integer or date or time, a DOUBLE, text. A DECIMAL, a
        // BOOLEAN and an unsigned 64-bit column are other shapes.
        .arg_max, .arg_min => blk: {
            const e = arg orelse return error.BadAggArg;
            if (e.isBoolean() or e.typeOf() == .dec) return error.UnsupportedAggType;
            if (e == .col_ref and e.col_ref.unsigned_64) return error.UnsupportedAggType;
            // A FLOAT computed from a column would come back typed DOUBLE; a bare column keeps its type.
            if (e != .col_ref and e.involvesFloat()) return error.UnsupportedAggType;
            break :blk switch (e.typeOf()) {
                .i64 => .i64,
                .f64 => .f64,
                .str => .bytes,
                .dec => unreachable,
            };
        },
        // Text only: DuckDB casts anything else to text, which zpq has no spelling of that it can match.
        .string_agg => blk: {
            const e = arg orelse return error.BadAggArg;
            if (e.typeOf() != .str) return error.UnsupportedAggType;
            break :blk .bytes;
        },
        .approx_count_distinct => blk: {
            const e = arg orelse return error.BadAggArg;
            if (e != .col_ref) return error.UnsupportedAggType;
            break :blk .i64;
        },
        .sum => blk: {
            const e = arg orelse return error.BadAggArg;
            break :blk switch (e.typeOf()) {
                .i64 => .i64,
                .f64 => .f64,
                .dec => .dec,
                .str => error.UnsupportedAggType, // sum of strings is meaningless
            };
        },
        .min, .max => blk: {
            const e = arg orelse return error.BadAggArg;
            break :blk switch (e.typeOf()) {
                .i64 => .i64,
                .f64 => .f64,
                .dec => .dec,
                .str => .bytes, // bytewise/unsigned min/max over BYTE_ARRAY
            };
        },
    };
}

/// avg's answer over a non-DECIMAL argument: the avg_state sum over its count, so a reader dividing the pair gets
/// every bit of it; NULL over no values.
pub fn avgMean(st: AvgState) ?f64 {
    const sum = avgSum(st) orelse return null;
    return sum / @as(f64, @floatFromInt(st.count));
}

/// The avg_state pair's sum, NULL when no value was averaged.
pub fn avgSum(st: AvgState) ?f64 {
    return if (st.count == 0) null else st.sum + @as(f64, @floatFromInt(st.isum));
}


/// Materialize one agg's accumulator into one or two `Batch.Column`s
/// for the final 1-row output. Allocates from `arena`. Returns a
/// slice of `OutputCol` (length 1 for every agg but avg_state, length 2
/// for its split-output shape).
pub const OutputCol = struct {
    name: []const u8,
    col: filter_eval.Batch.Column,
    /// Parquet physical type — used by the caller to synthesize a
    /// SchemaElement for the output leaf.
    parquet_type: schema.Type,
    type_length: ?i32 = null,
    /// OPTIONAL in the output schema. Set by the aggregate kind, not by whether this result happens to be NULL, so
    /// per-file outputs of one query share a schema and re-aggregate together.
    nullable: bool,
    distinct: bool = false,
    /// Annotations carried from a source column whose values pass through unchanged (see `engine.retypeOutputCol`).
    logical_type: ?schema.LogicalType = null,
    logical_type_raw: []const u8 = &.{},
    converted_type: ?schema.ConvertedType = null,
    /// An exact DECIMAL output: `col` is `.i128` (unscaled) and the leaf is DECIMAL(precision, scale).
    dec: ?expr_ast.Dec = null,
};

