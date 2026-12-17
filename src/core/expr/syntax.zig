//! Owned, schema-independent syntax shared by native frontends and versioned worker requests.
const std = @import("std");
const ast = @import("ast.zig");
const filter = @import("../filter/ast.zig");
const agg = @import("agg.zig");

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
            .sql_typed => |s| @import("../filter/parser.zig").typedLiteral(s) != null,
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
    /// `expr IN (v1, v2, ...)` / `expr NOT IN (...)` where the left side is an expression and members read no column.
    expr_in: struct { expr: *const Expr, values: []const Expr, negate: bool },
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
    role: ast.SelectColumn.Role,
    expr: ?Expr = null,
    /// A `derived` column's expression over other result columns.
    post: ?*const ast.PostExpr = null,
};

pub const RowKey = struct { expr: Expr, display: []const u8, descending: bool, nulls_first: bool = false };

/// A two-table N:1 equi-join as the SQL frontend resolved it (`sql_join.zig`), by name: the query's own inputs are the
/// probe side, and the engine reads each build (`engine/join.zig`). Schema-independent, so it travels with the rest of
/// the query to a worker.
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

/// Whether a query's text spells `name` anywhere, in any case, be it inside a longer word. A build column that goes by
/// a made-up name in the probe query (`Build.columns_as`, a key column the engine demotes) takes one the query does
/// not spell, so nothing the query wrote can mean it: a name no table has still refuses.
pub fn spells(sql: []const u8, name: []const u8) bool {
    return std.ascii.findIgnoreCase(sql, name) != null;
}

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
    /// too, or another build publishes, goes by one the frontend chose (`sql_join.publishedName`).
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
