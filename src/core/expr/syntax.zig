//! Expressions, conditions, aggregates and joins as they were written, before anybody knows the schema. SQL, the CLI's
//! flags and JSON requests are all parsed into this.
const std = @import("std");
const ast = @import("ast.zig");
const digitsEnd = @import("number_text.zig").digitsEnd;
const filter = @import("../filter/ast.zig");
const agg = @import("aggregate/types.zig");

pub const Expr = union(enum) {
    number: struct { token: []const u8, floating: bool },
    string: []const u8,
    /// `TRUE` / `FALSE`.
    bool_: bool,
    /// The NULL literal.
    null_,
    column: []const u8,
    negate: *const Expr,
    /// A unary plus: its operand, which it only checks is a number.
    plus: *const Expr,
    binary: struct { op: ast.Op, left: *const Expr, right: *const Expr },
    call: struct { name: []const u8, args: []const *const Expr },
    case_: struct { whens: []const When, else_: ?*const Expr },
    /// `CAST(x AS VARCHAR)`, `TEXT` or `STRING`; a cast to any other type is no function zpq has.
    cast_text: *const Expr,
    pub const When = struct { cond: Predicate, then: ?*const Expr };
};

pub const Operand = struct { column: []const u8, make_date: bool = false };

/// A predicate literal's value and origin so binding decides from the literal's type instead of re-reading spelling:
/// - `flag`: raw `--filter` / expression-flag token; wire-encoded as a plain JSON string so historical v1/v2 plans and
///   digests stay byte-for-byte identical.
/// - `sql_*`: typed SQL literal emitted by `sql_lower.zig`; wire-encoded as a single-key JSON object.
pub const Literal = union(enum) {
    flag: []const u8,
    sql_string: []const u8,
    sql_int: []const u8,
    sql_number: []const u8,
    sql_bool: bool,
    sql_null,
    sql_typed: []const u8,

    pub fn text(self: Literal) []const u8 {
        return switch (self) {
            .flag, .sql_string, .sql_int, .sql_number, .sql_typed => |s| s,
            .sql_bool => |b| if (b) "true" else "false",
            .sql_null => "NULL",
        };
    }

    pub fn jsonStringify(self: Literal, jws: anytype) !void {
        switch (self) {
            .flag => |s| try jws.write(s),
            inline else => |v, tag| {
                try jws.beginObject();
                try jws.objectField(@tagName(tag));
                if (@TypeOf(v) == void) try jws.write(null) else try jws.write(v);
                try jws.endObject();
            },
        }
    }

    pub fn jsonParseFromValue(
        allocator: std.mem.Allocator,
        source: std.json.Value,
        options: std.json.ParseOptions,
    ) std.json.ParseFromValueError!Literal {
        _ = allocator;
        _ = options;
        return decodeJson(source) orelse error.UnexpectedToken;
    }

    /// A literal as either wire version carries it. A tag's text must be what `sql_lower` writes for that tag: the
    /// binder decides by tag, so `{"sql_typed":"02"}` or `{"sql_int":"true"}` would otherwise bind as other kinds.
    pub fn decodeJson(source: std.json.Value) ?Literal {
        const o = switch (source) {
            .string => |s| return .{ .flag = s },
            .object => |o| o,
            else => return null,
        };
        if (o.count() != 1) return null;
        const tag = std.meta.stringToEnum(std.meta.Tag(Literal), o.keys()[0]) orelse return null;
        const v = o.values()[0];
        const lit: Literal = switch (tag) {
            .flag => return null,
            .sql_null => if (v == .null) .sql_null else return null,
            .sql_bool => if (v == .bool) .{ .sql_bool = v.bool } else return null,
            inline .sql_string, .sql_int, .sql_number, .sql_typed => |t| if (v == .string)
                @unionInit(Literal, @tagName(t), v.string)
            else
                return null,
        };
        return if (lit.wellFormed()) lit else null;
    }

    fn wellFormed(self: Literal) bool {
        return switch (self) {
            .flag, .sql_bool, .sql_null => true,
            .sql_string => |s| s.len >= 2 and s[0] == '\'' and s[s.len - 1] == '\'',
            .sql_int => |s| if (std.fmt.parseInt(i64, s, 10)) |_| true else |_| false,
            // A float, a decimal or an integer past INT64, behind any signs the unparser writes (`- -1.5`).
            .sql_number => |s| blk: {
                const digits = std.mem.trimStart(u8, s, "+- ");
                for (digits) |ch| if (!std.ascii.isDigit(ch) and std.mem.indexOfScalar(u8, ".eE+-", ch) == null)
                    break :blk false;
                break :blk if (std.fmt.parseFloat(f64, digits)) |_| true else |_| false;
            },
            .sql_typed => |s| @import("../filter/constants.zig").typedLiteral(s) != null,
        };
    }
};

pub const Predicate = union(enum) {
    and_: []const Predicate,
    or_: []const Predicate,
    not_: *const Predicate,
    comparison: struct { operand: Operand, op: filter.Operator, value: Literal },
    null_check: struct { column: []const u8, is_not: bool },
    like: struct { column: []const u8, pattern: Literal, negate: bool, fold: bool = false },
    in_list: struct { operand: Operand, values: []const Literal, negate: bool },
    between: struct { operand: Operand, low: Literal, high: Literal, negate: bool },
    boolean: []const u8,
    /// A comparison of two expressions (`l_commitdate < l_receiptdate`, `price * (1 - discount) > 500`).
    expr_compare: struct { left: *const Expr, op: filter.Operator, right: *const Expr },
    /// `expr LIKE pattern` / `expr ILIKE pattern` where the left side is an expression, not a bare column.
    expr_like: struct { expr: *const Expr, pattern: Literal, negate: bool, fold: bool = false },
    /// `expr IN (v1, v2, ...)` / `expr NOT IN (...)` where operand or members need expression evaluation.
    expr_in: struct { expr: *const Expr, values: []const Expr, negate: bool },
    /// `expr BETWEEN low AND high` / `expr NOT BETWEEN ...` where operand or bounds need expression evaluation.
    expr_between: struct { expr: *const Expr, low: *const Expr, high: *const Expr, negate: bool },
    /// `expr IS [NOT] NULL` where the operand is an expression, not a bare column.
    expr_null_check: struct { expr: *const Expr, is_not: bool },
};

pub const Aggregate = struct {
    func: agg.AggFunc,
    arg: ?Expr,
    where: ?Predicate,
    alias: []const u8,
    default_name: ?[]const u8,
    state: bool = false,
    /// `bool_or` and `bool_and`, which are `max` and `min` of a BOOLEAN and take nothing else.
    boolean_only: bool = false,
    /// SQL aggregates interpret temporal operands as dates and timestamps. The raw aggregate API also sums stored ticks.
    sql_temporals: bool = false,
    /// The second argument of a function that has one (`quantile_cont(x, q)`).
    arg2: ?Expr = null,
};

pub const SelectItem = struct { expr: Expr, alias: ?[]const u8 = null, display: []const u8 = "" };

pub const Column = struct {
    display: []const u8,
    alias: ?[]const u8 = null,
    role: Role,
    expr: ?Expr = null,
    /// A `derived` column's expression over other result columns.
    post: ?*const PostExpr = null,

    /// `key`: the next GROUP BY key. `agg`: the next aggregate call. `derived`: computed from the group's other result
    /// columns (`sum(a) / sum(b)`). `named`: whichever of them has this name, as `--column-order` says it.
    pub const Role = enum { named, key, agg, derived };
};

/// An expression over the result columns of one group, evaluated once per group after aggregation, never per input
/// row: arithmetic and `round` over aggregates and literals. Typed as DuckDB types it.
pub const PostExpr = union(enum) {
    /// A result row column, by position in the SELECT list. `mean`: it is an AVG,
    /// which SQL types DOUBLE, whatever zpq's decimal mean keeps.
    col: struct { column: usize, mean: bool = false },
    /// A number literal's text, typed by it (an integer, an exact decimal or a double).
    number: []const u8,
    /// `CAST(5 AS BIGINT)`: a number of a type of its own, or NULL. `v` is an integer, or a DECIMAL's unscaled digits.
    typed: Typed,
    neg: *const PostExpr,
    binary: struct { op: PostOp, left: *const PostExpr, right: *const PostExpr },
    /// `round(value)` or `round(value, digits)`; `digits` is an integer literal.
    round: struct { value: *const PostExpr, digits: i32 = 0 },
    abs: *const PostExpr,
    /// `nullif(value, other)`: `value`, or NULL where it equals `other` (NULL `other` leaves it).
    nullif: struct { value: *const PostExpr, other: *const PostExpr },

    pub const Typed = struct { type: union(enum) { int: ast.IntType, dec: ast.Dec, float }, v: ?i128 };
};

pub const PostOp = enum { add, sub, mul, div };

pub const RowKey = struct { expr: Expr, display: []const u8, descending: bool, nulls_first: bool = false };

/// A two-table N:1 equi-join by name, as a worker's request has it: the query's own inputs are the probe side.
/// Schema-independent, so it travels with the rest of the query to a worker.
pub const Join = struct {
    kind: JoinKind,
    /// The query as written. A name made up for a build column is one it does not spell (`spells`).
    sql: []const u8 = "",
    /// The probe's foreign key.
    fk: []const u8,
    fk_more: []const []const u8 = &.{},
    key_more: []const []const u8 = &.{},
    build: Build,
    /// An ANTI join a NOT EXISTS wrote (`Semi.not_exists`).
    not_exists: bool = false,
    /// More SEMI joins of the probe itself: a third table the frontend reduced onto it.
    semis: []const Semi = &.{},
    /// A star's other dimensions: INNER, N:1, each publishing its own columns as the main build does.
    dims: []const Dim = &.{},
};

/// One more dimension of a star: the probe's FK into it, and its build. `left`: a LEFT JOIN's, every probe row kept.
pub const Dim = struct {
    fk: []const u8,
    fk_more: []const []const u8 = &.{},
    key_more: []const []const u8 = &.{},
    build: Build,
    left: bool = false,
};

pub const JoinKind = enum { inner, semi, anti, left };

pub const Build = struct {
    path: []const u8,
    key: []const u8,
    fk_more: []const []const u8 = &.{},
    key_more: []const []const u8 = &.{},
    /// The build columns the query reads, which bind as virtual leaves of the probe.
    columns: []const []const u8 = &.{},
    /// The names `columns` bind under when not their own, one each, else empty: a column whose name the probe has
    /// too, or another build publishes, goes by one the frontend chose.
    columns_as: []const []const u8 = &.{},
    /// The build's own conjuncts.
    filter: ?Predicate = null,
    /// SEMI joins of the build: a third table the frontend reduced onto it (q3's customer inside orders).
    semis: []const Semi = &.{},
    /// A snowflake's tables joined to this build by an FK of its own, INNER: each keeps the build rows it matches and
    /// publishes its columns through this build's (q10's customer and nation through orders).
    dims: []const Dim = &.{},
};

/// `unique`: an INNER edge the frontend reduced to a SEMI join because no column of its table is read. Its keys must
/// be unique, as any INNER join's are: a duplicate would multiply rows the SEMI join keeps once. `anti`: the query's
/// `NOT IN (SELECT ...)`, an ANTI join. `not_exists`: an ANTI join a NOT EXISTS wrote, where a NULL on either side
/// matches nothing: a NULL FK stays, and a NULL build key drops no row.
pub const Semi = struct {
    fk: []const u8,
    fk_more: []const []const u8 = &.{},
    key_more: []const []const u8 = &.{},
    build: Build,
    unique: bool = false,
    anti: bool = false,
    not_exists: bool = false,
};

pub const Query = struct {
    /// Null for a single-table query.
    join: ?Join = null,
    aggregate: bool,
    calls: []const Aggregate = &.{},
    keys: ?[]const SelectItem = null,
    filter: ?Predicate = null,
    select: ?[]const SelectItem = null,
    columns: []const Column = &.{},
    hidden: []const Column = &.{},
    row_keys: []const RowKey = &.{},
};

/// What a number in a query is: without a point or an exponent a whole one, with a point an exact DECIMAL while its digits
/// fit in one, else a DOUBLE.
pub const Number = union(enum) {
    whole: i128,
    decimal: struct { unscaled: i128, type: ast.Dec },
    double: f64,

    pub fn of(text: []const u8, floating: bool) error{BadNumber}!Number {
        if (!floating) return .{ .whole = std.fmt.parseInt(i128, text, 10) catch return error.BadNumber };
        if (!isFloatToken(text)) return error.BadNumber;
        const value = std.fmt.parseFloat(f64, text) catch return error.BadNumber;
        if (std.mem.indexOfAny(u8, text, "eE") == null) if (try exactly(text)) |number| return number;
        return .{ .double = value };
    }
};

pub fn isFloatToken(t: []const u8) bool {
    var i = digitsEnd(t, 0);
    var mantissa = i;
    var float = false;
    if (i < t.len and t[i] == '.') {
        float = true;
        const after = digitsEnd(t, i + 1);
        mantissa += after - (i + 1);
        i = after;
    }
    if (mantissa == 0) return false;
    if (i < t.len and (t[i] == 'e' or t[i] == 'E')) {
        float = true;
        i += 1;
        if (i < t.len and (t[i] == '+' or t[i] == '-')) i += 1;
        const first = i;
        i = digitsEnd(t, i);
        if (i == first) return false;
    }
    return float and i == t.len;
}

/// The DECIMAL that `text` writes; null if it has more digits than one holds.
fn exactly(text: []const u8) error{BadNumber}!?Number {
    var unscaled: i128 = 0;
    var digits: u8 = 0;
    var scale: u8 = 0;
    var after_point = false;
    for (text) |c| {
        if (c == '.') {
            after_point = true;
            continue;
        }
        if (c == '_') continue;
        if (c < '0' or c > '9') return error.BadNumber;
        if (digits == ast.Dec.max_precision) return null;
        unscaled = unscaled * 10 + (c - '0');
        digits += 1;
        if (after_point) scale += 1;
    }
    return .{ .decimal = .{ .unscaled = unscaled, .type = .{ .precision = @max(digits, 1), .scale = scale } } };
}

pub fn isTryCast(name: []const u8) bool {
    return name.len > 9 and std.ascii.eqlIgnoreCase(name[0..9], "try_cast$");
}

pub fn resolveFunc(name: []const u8) ?ast.Func {
    if (std.ascii.eqlIgnoreCase(name, "coalesce")) return .coalesce;
    if (std.ascii.eqlIgnoreCase(name, "strlen")) return .strlen;
    if (std.ascii.eqlIgnoreCase(name, "decode")) return .decode;
    if (std.ascii.eqlIgnoreCase(name, "make_date")) return .make_date;
    if (std.ascii.eqlIgnoreCase(name, "epoch_ms")) return .epoch_ms;
    if (std.ascii.eqlIgnoreCase(name, "epoch")) return .epoch;
    if (std.ascii.eqlIgnoreCase(name, "epoch_us")) return .to_epoch_us;
    if (std.ascii.eqlIgnoreCase(name, "epoch_ns")) return .to_epoch_ns;
    if (std.ascii.eqlIgnoreCase(name, "date_trunc")) return .date_trunc;
    if (std.ascii.eqlIgnoreCase(name, "date_part") or std.ascii.eqlIgnoreCase(name, "datepart")) return .date_part;
    if (std.ascii.eqlIgnoreCase(name, "regexp_replace")) return .regexp_replace;
    if (std.ascii.eqlIgnoreCase(name, "abs")) return .abs;
    if (std.ascii.eqlIgnoreCase(name, "length") or std.ascii.eqlIgnoreCase(name, "len")) return .length;
    if (std.ascii.eqlIgnoreCase(name, "array_length")) return .array_length;
    if (std.ascii.eqlIgnoreCase(name, "substring") or std.ascii.eqlIgnoreCase(name, "substr")) return .substring;
    if (std.ascii.eqlIgnoreCase(name, "left")) return .left;
    if (std.ascii.eqlIgnoreCase(name, "right")) return .right;
    if (std.ascii.eqlIgnoreCase(name, "upper") or std.ascii.eqlIgnoreCase(name, "ucase")) return .upper;
    if (std.ascii.eqlIgnoreCase(name, "lower") or std.ascii.eqlIgnoreCase(name, "lcase")) return .lower;
    if (std.ascii.eqlIgnoreCase(name, "trim")) return .trim;
    if (std.ascii.eqlIgnoreCase(name, "ltrim")) return .ltrim;
    if (std.ascii.eqlIgnoreCase(name, "rtrim")) return .rtrim;
    if (std.ascii.eqlIgnoreCase(name, "replace")) return .replace;
    if (std.ascii.eqlIgnoreCase(name, "lpad")) return .lpad;
    if (std.ascii.eqlIgnoreCase(name, "rpad")) return .rpad;
    if (std.ascii.eqlIgnoreCase(name, "split_part")) return .split_part;
    if (std.ascii.eqlIgnoreCase(name, "strftime")) return .strftime;
    if (std.ascii.eqlIgnoreCase(name, "date_diff") or std.ascii.eqlIgnoreCase(name, "datediff")) return .date_diff;
    if (std.ascii.eqlIgnoreCase(name, "regexp_extract")) return .regexp_extract;
    if (std.ascii.eqlIgnoreCase(name, "floor")) return .floor;
    if (std.ascii.eqlIgnoreCase(name, "ceil") or std.ascii.eqlIgnoreCase(name, "ceiling")) return .ceil;
    if (std.ascii.eqlIgnoreCase(name, "sqrt")) return .sqrt;
    if (ast.StrTest.parse(name) != null) return .str_test;
    if (std.ascii.eqlIgnoreCase(name, "regexp_matches")) return .regexp_matches;
    if (std.ascii.eqlIgnoreCase(name, "dayname") or std.ascii.eqlIgnoreCase(name, "monthname")) return .date_name;
    if (std.ascii.eqlIgnoreCase(name, "last_day")) return .last_day;
    if (std.ascii.eqlIgnoreCase(name, "strpos") or std.ascii.eqlIgnoreCase(name, "instr")) return .strpos;
    if (ast.Distance.parse(name) != null) return .vector_distance;
    if (std.ascii.eqlIgnoreCase(name, "concat_ws")) return .concat_ws;
    if (std.ascii.eqlIgnoreCase(name, "ascii")) return .ascii;
    if (std.ascii.eqlIgnoreCase(name, "chr")) return .chr;
    if (std.ascii.eqlIgnoreCase(name, "repeat")) return .repeat;
    if (std.ascii.eqlIgnoreCase(name, "sign")) return .sign;
    if (std.ascii.eqlIgnoreCase(name, "isnan")) return .isnan;
    if (std.ascii.eqlIgnoreCase(name, "trunc")) return .trunc;
    if (ast.MathFn.parse(name) != null) return .math;
    if (std.ascii.eqlIgnoreCase(name, "round")) return .round;
    if (std.ascii.eqlIgnoreCase(name, "least")) return .least;
    if (std.ascii.eqlIgnoreCase(name, "greatest")) return .greatest;
    // The names `CAST` and `TRY_CAST` lower to; `$` is no part of a name a query can write unquoted.
    const cast_name = if (isTryCast(name)) name[4..] else name;
    if (std.ascii.eqlIgnoreCase(cast_name, "cast$tinyint")) return .cast_i8;
    if (std.ascii.eqlIgnoreCase(cast_name, "cast$smallint")) return .cast_i16;
    if (std.ascii.eqlIgnoreCase(cast_name, "cast$integer")) return .cast_i32;
    if (std.ascii.eqlIgnoreCase(cast_name, "cast$bigint")) return .cast_i64;
    if (std.ascii.eqlIgnoreCase(cast_name, "cast$double")) return .cast_double;
    if (std.ascii.eqlIgnoreCase(cast_name, "cast$decimal")) return .cast_dec;
    if (std.ascii.eqlIgnoreCase(cast_name, "cast$varchar")) return .cast_text;
    if (std.ascii.eqlIgnoreCase(cast_name, "cast$date")) return .cast_date;
    if (std.ascii.eqlIgnoreCase(cast_name, "cast$timestamp")) return .cast_timestamp;
    if (std.ascii.eqlIgnoreCase(cast_name, "cast$boolean")) return .cast_bool;
    return null;
}

test "a wire literal's text must be what its tag says" {
    const T = struct {
        fn decode(json: []const u8) !?Literal {
            const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json, .{});
            defer parsed.deinit();
            return Literal.decodeJson(parsed.value);
        }
    };
    for ([_][]const u8{
        "\"02\"",                                "{\"sql_string\":\"'02'\"}",     "{\"sql_int\":\"-2\"}",
        "{\"sql_number\":\"1.5\"}",              "{\"sql_number\":\"- -1e400\"}", "{\"sql_number\":\"9223372036854775808\"}",
        "{\"sql_typed\":\"DATE '2020-01-02'\"}", "{\"sql_bool\":true}",           "{\"sql_null\":null}",
    }) |ok| try std.testing.expect(try T.decode(ok) != null);
    for ([_][]const u8{
        "{\"sql_typed\":\"02\"}",                "{\"sql_int\":\"true\"}",   "{\"sql_int\":\"1.5\"}",
        "{\"sql_int\":\"9223372036854775808\"}", "{\"sql_number\":\"abc\"}", "{\"sql_number\":\"2020-01-01\"}",
        "{\"sql_string\":\"02\"}",               "{\"sql_bool\":\"true\"}",  "{\"flag\":\"02\"}",
        "{\"sql_int\":\"1\",\"sql_null\":null}", "{\"sql_null\":false}",     "2",
    }) |bad| try std.testing.expect(try T.decode(bad) == null);
}
