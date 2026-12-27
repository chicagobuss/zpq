//! What each condition of a query is bound to: the rules of `conditions.zig`, a line for each.

const std = @import("std");
const c = @import("../contract.zig");
const constants = @import("../../core/filter/constants.zig");
const bound_expr = @import("bound_expr.zig");
const eval_table = @import("eval_table.zig");
const eval_tile = @import("eval_tile.zig");
const Programs = @import("programs.zig").Programs;
const Sql = @import("bound_sql_tests.zig").Sql;
const Diag = @import("../../core/diag.zig").Diag;
const t = std.testing;

const BoundFilter = bound_expr.BoundFilter;
const BoundExpr = bound_expr.BoundExpr;

/// `f` in a line: `never` and `always` are for every row but the NULLs.
pub fn show(w: *std.Io.Writer, f: BoundFilter) std.Io.Writer.Error!void {
    switch (f) {
        inline .int32, .int64, .uint64, .float, .double, .decimal, .string, .boolean => |leaf, tag| {
            const T = @TypeOf(leaf.value);
            if (T != bool and T != []const u8) if (constants.constantLeaf(T, leaf)) |all|
                return w.writeAll(if (all) "always" else "never");
            try w.print("{s} {s} ", .{ @tagName(tag), leaf.op.text() });
            switch (T) {
                []const u8 => try w.print("'{f}'", .{std.ascii.hexEscape(leaf.value, .lower)}),
                else => try w.print("{}", .{leaf.value}),
            }
            // A DECIMAL's digits are never looked for as the file stores them.
            if (!leaf.stored and tag != .decimal) try w.writeAll(" computed");
        },
        .null_check => |x| try w.print("IS {s}NULL", .{if (x.is_not) "NOT " else ""}),
        .like => |x| try showLike(w, x),
        .expr => |x| {
            try showExpr(w, x.left.*);
            try w.print(" {s} ", .{x.op.text()});
            try showExpr(w, x.right.*);
            switch (x.float_cmp) {
                .f32 => try w.writeAll(" as FLOAT"),
                .f64 => if (x.left.meaning() != .float and x.right.meaning() != .float) try w.writeAll(" as DOUBLE"),
                .none => {},
            }
        },
        .expr_null_check => |x| {
            try showExpr(w, x.expr.*);
            try w.print(" IS {s}NULL", .{if (x.is_not) "NOT " else ""});
        },
        .expr_like => |x| {
            try showExpr(w, x.expr.*);
            try w.writeAll(" ");
            try showLike(w, x);
        },
        .expr_in => |x| {
            try showExpr(w, x.expr.*);
            try w.print(" {s}IN {s}{s}", .{ if (x.negated) "NOT " else "", @tagName(x.probe), if (x.null_member) " or NULL" else "" });
        },
        .and_filter, .or_filter => |x| {
            if (x.in_set) |set| try w.print("{s} ", .{@tagName(set.probe)});
            try w.writeAll("(");
            for (x.children, 0..) |child, i| {
                if (i > 0) try w.writeAll(if (f == .and_filter) " AND " else " OR ");
                try show(w, child);
            }
            if (x.null_member) try w.writeAll(if (x.children.len == 0) "NULL" else if (f == .and_filter) " AND NULL" else " OR NULL");
            try w.writeAll(")");
        },
    }
}

fn showLike(w: *std.Io.Writer, x: anytype) !void {
    try w.print("{s}{s} {s} '{s}'", .{ if (x.negate) "NOT " else "", if (x.fold) "ILIKE" else "LIKE", @tagName(x.kind), x.operand });
}

fn showExpr(w: *std.Io.Writer, x: BoundExpr) std.Io.Writer.Error!void {
    switch (x) {
        .col => |col| try w.print("slot{d}", .{col.local}),
        .literal => |l| if (l.interval_lit != null) try w.writeAll("INTERVAL") else switch (l.val) {
            .null_const => try w.writeAll("NULL"),
            .bytes_const => |text| try w.print("'{f}'", .{std.ascii.hexEscape(text, .lower)}),
            .column => unreachable,
            inline else => |v| {
                try w.print("{}", .{v});
                if (l.meaning == .decimal) try w.print("e-{d}", .{l.meaning.decimal.scale});
            },
        },
        .call => |call| {
            switch (eval_table.opOf(call.bound)) {
                .bin => |op| try w.writeAll(op.text()),
                inline .unary, .func => |op| try w.writeAll(@tagName(op)),
                else => |op| try w.writeAll(@tagName(op)),
            }
            try showAll(w, call.args);
        },
        inline .coalesce, .least_greatest, .concat_ws => |many, tag| {
            try w.writeAll(@tagName(tag));
            try showAll(w, many.args);
        },
        .case_ => |case| {
            for (case.whens) |when| {
                try w.writeAll("WHEN ");
                try show(w, when.cond);
                try w.writeAll(" ");
            }
        },
        .eval_and_null => |x_| try showAll(w, x_.children),
    }
}

fn showAll(w: *std.Io.Writer, args: []const *const BoundExpr) !void {
    try w.writeAll("(");
    for (args, 0..) |arg, i| {
        if (i > 0) try w.writeAll(", ");
        try showExpr(w, arg.*);
    }
    try w.writeAll(")");
}

pub const columns = [_]struct { []const u8, c.Meaning }{
    .{ "INTEGER", c.Meaning.int32 },
    .{ "BIGINT", c.Meaning.int64 },
    .{ "USMALLINT", c.Meaning.uint16 },
    .{ "UBIGINT", c.Meaning.uint64 },
    .{ "HUGEINT", c.Meaning.int128 },
    .{ "DECIMAL(9,2)", .{ .decimal = .{ .precision = 9, .scale = 2 } } },
    .{ "DECIMAL(38,2)", .{ .decimal = .{ .precision = 38, .scale = 2 } } },
    .{ "FLOAT16", c.Meaning.float16 },
    .{ "FLOAT", c.Meaning.float32 },
    .{ "DOUBLE", c.Meaning.float64 },
    .{ "BOOLEAN", .boolean },
    .{ "VARCHAR", .text },
    .{ "JSON", .json },
    .{ "BLOB", c.Meaning.bytes },
    .{ "BLOB(4)", .{ .binary = .{ .fixed_len = 4 } } },
    .{ "UUID", .uuid },
    .{ "INTERVAL", .interval },
    .{ "DATE", .date },
    .{ "TIME_MS", .{ .time = .{ .unit = .millis, .utc = false } } },
    .{ "TIME", .{ .time = .{ .unit = .micros, .utc = false } } },
    .{ "TIMESTAMP_MS", .{ .timestamp = .{ .unit = .millis, .utc = false } } },
    .{ "TIMESTAMP", .{ .timestamp = .{ .unit = .micros, .utc = false } } },
    .{ "TIMESTAMP_NS", .{ .timestamp = .{ .unit = .nanos, .utc = false } } },
    .{ "TIMESTAMPTZ", .{ .timestamp = .{ .unit = .micros, .utc = true } } },
    .{ "INT96", .int96 },
    .{ "NULL", .null_only },
};

/// Below the type of the column `?` a condition of it, and what it's bound to or why it's refused.
const in_sql =
    \\INTEGER
    \\  ? = 5 => int32 = 5
    \\  ? = '5' => BadValue
    \\  ? = 5.0 => int32 = 5
    \\  ? <> 5.5 => always
    \\  ? < 5.5 => int32 <= 5
    \\  ? >= -5.5 => int32 > -6
    \\  ? > 2147483647 => never
    \\  ? = 2147483648 => never
    \\  ? < 2147483648 => always
    \\  ? = 5e0 => int32 = 5
    \\  ? < 5.5e0 => int32 <= 5
    \\  ? < 1e400 => always
    \\  ? = 'x' => BadValue
    \\  ? = '' => BadValue
    \\  ? = NULL => (NULL)
    \\  ? <> TRUE => BadValue
    \\  ? = DATE '2024-01-02' => TypedLiteralColumn
    \\  ? BETWEEN 1 AND 2.5 => (int32 >= 1 AND int32 <= 2)
    \\  ? BETWEEN 1 AND 2 => (int32 >= 1 AND int32 <= 2)
    \\  ? NOT BETWEEN 1 AND NULL => (int32 < 1 OR (NULL))
    \\  ? IN (1, 2.5, 3) => i32 (int32 = 1 OR never OR int32 = 3)
    \\  ? NOT IN (1, 2) => i32 (int32 <> 1 AND int32 <> 2)
    \\  ? IN (1, NULL) => (int32 = 1 OR NULL)
    \\  ? IN (1.5, 2.5) => (never OR never)
    \\  ? IN (7) => int32 = 7
    \\  ? LIKE '5' => UnsupportedType
    \\  ? => BadOperator
    \\  ? IS NULL => IS NULL
    \\  NOT (? = 5 OR ? IS NULL) => (int32 <> 5 AND IS NOT NULL)
    \\BIGINT
    \\  ? = 9007199254740993 => int64 = 9007199254740993
    \\  ? = 9007199254740993e0 => slot0 = 9007199254740992
    \\  ? = 9223372036854775808 => never
    \\  ? = -9223372036854775808 => int64 = -9223372036854775808
    \\USMALLINT
    \\  ? = 65535 => uint64 = 65535
    \\  ? = 65536 => uint64 = 65536
    \\  ? > -1 => always
    \\  ? <> -1 => always
    \\  ? <= 5.5 => uint64 <= 5
    \\UBIGINT
    \\  ? = 18446744073709551615 => uint64 = 18446744073709551615
    \\  ? < 18446744073709551616 => always
    \\  ? IN (1, -1, 2) => u64 (uint64 = 1 OR never OR uint64 = 2)
    \\  ? + 1 > 3 => Unsigned64Operand
    \\HUGEINT
    \\  ? = 170141183460469231731687303715884105727 => decimal = 170141183460469231731687303715884105727
    \\  ? < 0.5 => decimal <= 0
    \\DECIMAL(9,2)
    \\  ? = 1.5 => decimal = 150
    \\  ? = 1.005 => never
    \\  ? < 1.005 => decimal <= 100
    \\  ? = '1.25' => BadValue
    \\  ? = 0.1e0 => decimal = 10
    \\  ? = 1 => decimal = 100
    \\  ? = 99999999999 => decimal = 9999999999900
    \\DECIMAL(38,2)
    \\  ? = 1.5e0 => decimal = 150
    \\  ? = 12345678901234567e0 => slot0 = 12345678901234568
    \\FLOAT16
    \\  ? = 0.1 => double = 0.10000000149011612 computed
    \\  ? = 0.1e0 => double = 0.1 computed
    \\  ? LIKE '0%' => UnsupportedType
    \\  coalesce(?, ?) LIKE '0%' => UnsupportedType
    \\  nullif(?, NULL) LIKE '0%' => UnsupportedType
    \\FLOAT
    \\  ? = 0.1 => float = 0.1
    \\  ? = 0.1e0 => never
    \\  ? < 0.1e0 => float <= 0.099999994
    \\  ? <> 0.1e0 => always
    \\  ? = 16777217 => float = 16777216
    \\  ? < 1e39 => float <= 340282350000000000000000000000000000000
    \\  ? = 'nan' => BadValue
    \\  ? IN (0.1, 0.5) => f32 (float = 0.1 OR float = 0.5)
    \\  ? IN (0.1e0, 0.5) => f32 (never OR float = 0.5)
    \\  ? + 1 > 2 => FloatArithmeticComparison
    \\  -? < 2 => FloatArithmeticComparison
    \\  abs(?) > 0.1 => abs(slot0) > 1e-1 as FLOAT
    \\  round(?, 1) = 0.1 => FloatArithmeticComparison
    \\  CAST(? AS DOUBLE) = 0.1 => cast_double(slot0) = 1e-1
    \\  ? + CAST(1 AS DOUBLE) > 0.1 => +(slot0, cast_double(1)) > 1e-1
    \\  ? * 2.5 > 1 => FloatArithmeticComparison
    \\DOUBLE
    \\  ? = 0.1 => double = 0.1
    \\  ? = 5 => double = 5
    \\  ? < 1e400 => double < inf
    \\  ? = '0.5' => BadValue
    \\BOOLEAN
    \\  ? => boolean = true
    \\  NOT ? => boolean <> true
    \\  ? = TRUE => boolean = true
    \\  ? <> 'false' => BadValue
    \\  ? = 1 => boolean = true
    \\  ? = 2 => BadValue
    \\  ? < TRUE => boolean < true
    \\  ? + 1 > 1 => TypeMismatch
    \\VARCHAR
    \\  ? = 'abc' => string = 'abc'
    \\  ? = 'it''s' => string = 'it's'
    \\  ? < '' => string < ''
    \\  ? = 5 => cast_int(slot0) = 5
    \\  ? = 5.5 => TypeMismatch
    \\  ? = TRUE => TypeMismatch
    \\  ? = DATE '2024-01-02' => TypedLiteralColumn
    \\  ? IN ('a', 'b') => string (string = 'a' OR string = 'b')
    \\  ? IN ('a', NULL) => (string = 'a' OR NULL)
    \\  ? IN (5, '6') => (cast_int(slot0) = 5 OR cast_int(slot0) = 6)
    \\  ? IN (5, 'x') => (cast_int(slot0) = 5 OR cast_int(slot0) = cast_int('x'))
    \\  ? NOT IN (5, 1.5) => TypeMismatch
    \\  ? LIKE 'abc' => LIKE exact 'abc'
    \\  ? LIKE 'abc%' => LIKE prefix 'abc'
    \\  ? LIKE '%abc' => LIKE suffix 'abc'
    \\  ? NOT LIKE '%abc%' => NOT LIKE contains 'abc'
    \\  ? LIKE 'a_c' => LIKE general 'a_c'
    \\  ? ILIKE 'ABC%' => ILIKE general 'abc%'
    \\  ? ILIKE 'Ä%' => IlikePatternNotAscii
    \\  ? LIKE NULL => (NULL)
    \\  ? LIKE 5 => TypeMismatch
    \\  upper(?) LIKE 'A%' => text_fn(slot0) LIKE prefix 'A'
    \\  coalesce(?, ?) LIKE 'a%' => coalesce(slot0, slot0) LIKE prefix 'a'
    \\  nullif(?, NULL) LIKE 'a%' => slot0 LIKE prefix 'a'
    \\  upper(?) = 5 => TypeMismatch
    \\  upper(?) IN ('A', 'B') => text_fn(slot0) IN string
    \\  ? IS NOT NULL AND ? LIKE '%a%' AND ? = 'b' AND ? < 'c' => (IS NOT NULL AND string = 'b' AND string < 'c' AND LIKE contains 'a')
    \\JSON
    \\  ? = '{"a":1}' => string = '{"a":1}'
    \\  ? LIKE 'a%' => LIKE prefix 'a'
    \\  ? ILIKE 'A%' => ILIKE general 'a%'
    \\  coalesce(?, ?) LIKE 'a%' => coalesce(slot0, slot0) LIKE prefix 'a'
    \\  nullif(?, NULL) LIKE 'a%' => slot0 LIKE prefix 'a'
    \\BLOB
    \\  ? = 'abc' => string = 'abc'
    \\  ? = 5 => TypeMismatch
    \\  ? LIKE 'a%' => LIKE prefix 'a'
    \\  coalesce(?, ?) LIKE 'a%' => coalesce(slot0, slot0) LIKE prefix 'a'
    \\  nullif(?, NULL) LIKE 'a%' => slot0 LIKE prefix 'a'
    \\BLOB(4)
    \\  ? = 'abcd' => string = 'abcd'
    \\  ? LIKE 'a%' => UnsupportedType
    \\  coalesce(?, ?) LIKE 'a%' => UnsupportedType
    \\  nullif(?, NULL) LIKE 'a%' => UnsupportedType
    \\UUID
    \\  ? = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11' => string = '\xa0\xee\xbc\x99\x9c\x0bN\xf8\xbbmk\xb9\xbd8\x0a\x11'
    \\  ? = 'A0EEBC999C0B4EF8BB6D6BB9BD380A11' => string = '\xa0\xee\xbc\x99\x9c\x0bN\xf8\xbbmk\xb9\xbd8\x0a\x11'
    \\  ? = 'abc' => BadValue
    \\  ? = 5 => BadValue
    \\  ? LIKE 'a%' => UnsupportedType
    \\  coalesce(?, ?) LIKE 'a%' => UnsupportedType
    \\  coalesce(?, ?) NOT LIKE 'a%' => UnsupportedType
    \\  coalesce(?, ?) ILIKE 'a%' => UnsupportedType
    \\  nullif(?, NULL) LIKE 'a%' => UnsupportedType
    \\  coalesce(?, ?) = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11' => coalesce(slot0, slot0) = '\xa0\xee\xbc\x99\x9c\x0bN\xf8\xbbmk\xb9\xbd8\x0a\x11'
    \\  coalesce(?, ?) = 'abc' => BadValue
    \\INTERVAL
    \\  ? = '1 day' => TypeMismatch
    \\  ? IS NULL => IS NULL
    \\  ? LIKE 'a%' => UnsupportedType
    \\  nullif(?, NULL) LIKE 'a%' => UnsupportedType
    \\DATE
    \\  ? = '2024-01-02' => int32 = 19724
    \\  ? = '2024-01-02 03:04:05' => int32 = 19724
    \\  ? = DATE '2024-01-02' => int32 = 19724
    \\  ? = TIMESTAMP '2024-01-02 03:04:05' => never
    \\  ? < TIMESTAMP '2024-01-02 03:04:05' => int32 <= 19724
    \\  ? = 5 => TypeMismatch
    \\  ? = '5' => BadValue
    \\  ? = '2024-13-02' => BadValue
    \\  ? IN ('2024-01-02', DATE '2024-01-03') => i32 (int32 = 19724 OR int32 = 19725)
    \\  ? + INTERVAL 1 DAY > DATE '2024-01-02' => +(slot0, INTERVAL) > cast_temporal(19724)
    \\  coalesce(?, ?) = '2024-01-02' => TypeMismatch
    \\TIME_MS
    \\  ? = '03:04:05.123' => int32 = 11045123
    \\  ? = '03:04:05.1234' => never
    \\  ? < '03:04:05.1234' => int32 <= 11045123
    \\  ? = 5 => TypeMismatch
    \\  ? = '25:00:00' => BadValue
    \\  coalesce(?, ?) = '03:04:05' => coalesce(slot0, slot0) = 11045000
    \\  coalesce(?, ?) = '03:04:05.1234' => widen_time(coalesce(slot0, slot0)) = 11045123400000
    \\  '03:04:05.1234567891' < coalesce(?, ?) => widen_time(coalesce(slot0, slot0)) > 11045123456789
    \\  coalesce(?, ?) < '03:04:05.1234567891' => widen_time(coalesce(slot0, slot0)) <= 11045123456789
    \\  coalesce(?, ?) = '03:04:05.1234567891' => widen_time(coalesce(slot0, slot0)) < widen_time(coalesce(slot0, slot0))
    \\TIME
    \\  ? = '03:04:05.123456' => int64 = 11045123456
    \\  ? = TIMESTAMP '2024-01-02 03:04:05' => TypedLiteralColumn
    \\TIMESTAMP_MS
    \\  ? = '2024-01-02 03:04:05.1234' => never
    \\  ? >= '2024-01-02 03:04:05.1234' => int64 > 1704164645123
    \\  ? IN ('2024-01-02', '2024-01-02 03:04:05.1234') => i64 (int64 = 1704153600000 OR never)
    \\  ? NOT IN ('2024-01-02', '2024-01-02 03:04:05.1234') => i64 (int64 <> 1704153600000 AND always)
    \\TIMESTAMP
    \\  ? = '2024-01-02 03:04:05' => int64 = 1704164645000000
    \\  ? = '2024-01-02' => int64 = 1704153600000000
    \\  ? = DATE '2024-01-02' => int64 = 1704153600000000
    \\  ? = '2024-01-02 03:04:05.1234567' => never
    \\  ? > '2024-01-02 03:04:05.1234567' => int64 > 1704164645123456
    \\  ? = 5 => TypeMismatch
    \\  date_trunc('day', ?) = DATE '2024-01-02' => date_trunc(slot0) = cast_temporal(19724)
    \\  date_trunc('day', ?) IN (DATE '2024-01-02', NULL) => date_trunc(slot0) IN i64 or NULL
    \\  ? = ? + INTERVAL 1 MONTH => slot0 = +(slot0, INTERVAL)
    \\TIMESTAMP_NS
    \\  ? = '2024-01-02 03:04:05.123456789' => int64 = 1704164645123456789
    \\  ? = DATE '2500-01-01' => TemporalOutOfRange
    \\  ? < '2500-01-01' => always
    \\TIMESTAMPTZ
    \\  ? = '2024-01-02 03:04:05' => int64 = 1704164645000000
    \\  date_trunc('day', ?) = DATE '2024-01-02' => TypeMismatch
    \\INT96
    \\  ? = '2024-01-02 03:04:05.123456789' => decimal = 1704164645123456789
    \\  ? = DATE '2024-01-02' => decimal = 1704153600000000000
    \\  ? = 5 => TypeMismatch
    \\NULL
    \\  ? = 5 => int32 = 5
    \\  ? = 'x' => BadValue
    \\  coalesce(?, ?) = 'x' => TypeMismatch
    \\  +? IN ('a', 'b') => slot0 IN empty
;

/// The same of `--filter`, where quotes can be left out and a number is what the file stores.
const in_flags =
    \\INTEGER
    \\  ? = 5 => int32 = 5
    \\  ? < 5.5 => int32 <= 5
    \\  ? = make => BadValue
    \\  ? = 5e0 => int32 = 5
    \\  (? + 1) = 2 => BadOperator
    \\  nope = 1 => UnknownColumn
    \\  ? BETWEEN 5 AND NULL => (int32 >= 5 AND (NULL))
    \\  NOT ? BETWEEN 5 AND NULL => (int32 < 5 OR (NULL))
    \\  NOT ? IN (1, NULL) => (int32 <> 1 AND NULL)
    \\UBIGINT
    \\  ? < 0 => never
    \\FLOAT
    \\  ? = 0.1 => float = 0.1
    \\  ? = 0.1e0 => float = 0.1
    \\  ? = nan => float = nan
    \\  ? < 1e39 => float <= 340282350000000000000000000000000000000
    \\BOOLEAN
    \\  ? => boolean = true
    \\  ? = true => boolean = true
    \\  ? = 1 => boolean = true
    \\VARCHAR
    \\  ? = abc => string = 'abc'
    \\  ? = 5 => string = '5'
    \\  ? = "abc" => string = 'abc'
    \\  ? = 'a b' => string = 'a b'
    \\  ? = "a b" => string = 'a b'
    \\  ? = NULL => (NULL)
    \\  ? = 'NULL' => string = 'NULL'
    \\  ? = col0 => BadValue
    \\  ? = 'col0' => string = 'col0'
    \\  ? IN (a, 5, 'b') => string (string = 'a' OR string = '5' OR string = 'b')
    \\  ? LIKE a% => LIKE prefix 'a'
    \\  ? LIKE 'a%' AND ? != '100%' => (string <> '100%' AND LIKE prefix 'a')
    \\  NOT ? LIKE NULL => (NULL)
    \\  ? = 'it''s' => string = 'it's'
    \\  ? = 'a || b' => string = 'a || b'
    \\  ? = 'ab' || 'c' => BadValue
    \\  ? = 'a' 'b' => BadValue
    \\  ? = upper('abc') => BadValue
    \\  ? LIKE 'a%' ESCAPE '!' => BadValue
    \\  ? LIKE col0 => BadValue
    \\  ? IN ('a', col0) => BadValue
    \\  ? BETWEEN 'a' AND col0 => BadValue
    \\JSON
    \\  ? LIKE a% => LIKE prefix 'a'
    \\UUID
    \\  ? = a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11 => string = '\xa0\xee\xbc\x99\x9c\x0bN\xf8\xbbmk\xb9\xbd8\x0a\x11'
    \\DATE
    \\  ? = 2024-01-02 => int32 = 19724
    \\  ? = 19724 => int32 = 19724
    \\  ? = DATE '2024-01-02' => int32 = 19724
    \\TIMESTAMP
    \\  ? < 1704164645000000 => int64 < 1704164645000000
    \\  ? = '2024-01-02 03:04:05' => int64 = 1704164645000000
    \\TIMESTAMP_NS
    \\  ? = DATE '2500-01-01' => TemporalOutOfRange
    \\INTEGER
    \\  make_date(?) = 2024-01-02 => int32 = 19724
    \\  make_date(?) < '2024-01-02 03:04:05' => int32 < 19724
    \\USMALLINT
    \\  make_date(?) = 19724 => BadValue
    \\BIGINT
    \\  make_date(?) = 19724 => UnsupportedType
;

test "conditions: what each is bound to" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    try expectTable(arena.allocator(), in_sql, false);
    try expectTable(arena.allocator(), in_flags, true);
}

fn expectTable(a: std.mem.Allocator, table: []const u8, flags: bool) !void {
    var lines = std.mem.splitScalar(u8, table, '\n');
    var sql: Sql = undefined;
    while (lines.next()) |line| {
        if (line[0] != ' ') {
            const meaning = for (columns) |column| {
                if (std.mem.eql(u8, column[0], line)) break column[1];
            } else return error.NoSuchType;
            sql = try .init(a, try a.dupe(c.Meaning, &.{meaning}));
            continue;
        }
        const at = std.mem.lastIndexOf(u8, line, " => ").?;
        const text = try std.mem.replaceOwned(u8, a, line[2..at], "?", "slot0");
        var diag: Diag = .{};
        sql.diag = &diag;
        var out: std.Io.Writer.Allocating = .init(a);
        if (if (flags) sql.flag(text) else sql.condition(text)) |f|
            try show(&out.writer, f)
        else |err|
            try out.writer.writeAll(@errorName(err));
        errdefer std.debug.print("{s}\n", .{line});
        try t.expectEqualStrings(line[at + 4 ..], out.written());
        // A message calls the column by its name, not by its slot.
        const named = diag.column.get();
        for ([_][]const u8{ "", "col0", "LIKE" }) |name| {
            if (std.mem.eql(u8, name, named)) break;
        } else try t.expectEqualStrings("col0", named);
        // And its type as SQL writes it.
        const said = switch (diag.detail) {
            inline .like_non_string, .bare_non_boolean => |x| x.type_name,
            else => continue,
        };
        if (std.mem.eql(u8, named, "col0"))
            try t.expectEqualStrings(sql.slots[0].name(), said)
        else
            try t.expect(std.ascii.isUpper(said[0]));
    }
}

/// Values around those of `numbers` and `texts`, as far as `meaning` has them. Some are NULL.
fn samples(a: std.mem.Allocator, meaning: c.Meaning) !c.Column {
    const whole = [_]i128{
        0,                    1,                    2,     5,     6,        10,       100,         125,            150,           151,           255,              256,              65535,               2147483647,          2147483648, 9007199254740992, 9007199254740993,
        std.math.maxInt(i64), std.math.maxInt(u64), 19724, 19725, 11045000, 11045123, 11045123456, 11045123456789, 1704153600000, 1704164645123, 1704153600000000, 1704164645123456, 1704153600000000000, 1704164645123456789,
    };
    const doubles = [_]f64{ 0, 0.1, @as(f32, 0.1), 0.5, 1.5, 5, 16777216, 16777217, 9007199254740992, 1e39, std.math.inf(f64), std.math.nan(f64) };
    const texts_ = [_][]const u8{ "", "5", "6", "abc", "ABC", "aXc", "it's", "xabcx", "\xa0\xee\xbc\x99\x9c\x0bN\xf8\xbbmk\xb9\xbd8\x0a\x11" };
    var ints: std.ArrayList(i64) = .empty;
    var wides: std.ArrayList(i128) = .empty;
    const least, const most = limits(meaning);
    for (whole) |n| for ([_]i128{ n, -n, n - 1 }) |v| {
        if (v < least or v > most) continue;
        try wides.append(a, v);
        if (meaning.lane() == .int) try ints.append(a, @intCast(v));
    };
    const data: @FieldType(c.Column, "data") = switch (meaning.lane()) {
        .int => .{ .int = ints.items },
        .wide => .{ .wide = wides.items },
        .boolean => .{ .boolean = &.{ true, false, true } },
        .double => .{ .double = numbers: {
            const out = try a.alloc(f64, 2 * doubles.len);
            for (out, 0..) |*x, i| {
                const v = if (i % 2 == 0) doubles[i / 2] else -doubles[i / 2];
                x.* = switch (meaning.float) {
                    .f16 => @as(f16, @floatCast(v)),
                    .f32 => @as(f32, @floatCast(v)),
                    .f64 => v,
                };
            }
            break :numbers out;
        } },
        .bytes => .{ .bytes = if (meaning == .uuid) texts_[texts_.len - 1 ..] else &texts_ },
    };
    return .{ .data = data, .valid = if (meaning == .null_only) &.{0} else &.{ ~@as(u64, 4), ~@as(u64, 0) } };
}

fn limits(meaning: c.Meaning) struct { i128, i128 } {
    return switch (meaning) {
        .int => |int| if (int.signed) switch (int.bits) {
            32 => .{ std.math.minInt(i32), std.math.maxInt(i32) },
            64 => .{ std.math.minInt(i64), std.math.maxInt(i64) },
            else => .{ std.math.minInt(i128), std.math.maxInt(i128) },
        } else .{ 0, if (int.bits == 16) std.math.maxInt(u16) else std.math.maxInt(u64) },
        .decimal => |d| if (d.precision == 9) .{ -999_999_999, 999_999_999 } else .{ std.math.minInt(i64), std.math.maxInt(i64) },
        .date => .{ std.math.minInt(i32), std.math.maxInt(i32) },
        .time => |clock| .{ 0, if (clock.unit == .millis) 86_400_000 else 86_400_000_000 },
        // What a widening to nanoseconds has room for.
        .timestamp => |clock| if (clock.unit == .nanos) .{ std.math.minInt(i64), std.math.maxInt(i64) } else .{ -1704164645123456, 1704164645123456 },
        else => .{ std.math.minInt(i64), std.math.maxInt(i64) },
    };
}

test "conditions: a column answers as an expression of the same value, IN as its ORs, and NOT the opposite" {
    const operands = [_][]const u8{
        "NULL",                                   "0",          "1",                 "5",                     "-1",                "5.0",                                    "5.5",                             "1.25",  "65536", "2147483648", "9007199254740993", "9223372036854775808",
        "0.1",                                    "0.1e0",      "1e39",              "1e400",                 "16777217",          "9007199254740993e0",                     "TRUE",                            "FALSE", "'abc'", "'5'",        "''",               "'it''s'",
        "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "'03:04:05'", "'03:04:05.123456'", "'03:04:05.1234567891'", "DATE '2024-01-02'", "TIMESTAMP '2024-01-02 03:04:05.123456'", "TIMESTAMP '2024-01-02 00:00:00'",
    };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var both: usize = 0;
    for (columns) |column| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const sql: Sql = try .init(a, try a.dupe(c.Meaning, &.{column[1]}));
        defer sql.deinit();
        const values = try samples(a, column[1]);
        const tile: c.Tile = .{ .len = switch (values.data) {
            .dictionary, .omitted => unreachable,
            inline else => |xs| xs.len,
        }, .columns = &.{values} };
        var seen: std.ArrayList(struct { []const u8, []const bool }) = .empty;
        for (operands) |operand| {
            for ([_][]const u8{ "=", "<>", "<", "<=", ">", ">=" }) |op| {
                const alone = try print(a, "slot0 {s} {s}", .{ op, operand });
                errdefer std.debug.print("{s}: {s}\n", .{ column[0], alone });
                const rows = try passing(a, sql, tile, alone) orelse continue;
                if (std.mem.eql(u8, op, "=")) try seen.append(a, .{ operand, rows });
                // Of what is NULL neither is true.
                const not = (try passing(a, sql, tile, try print(a, "NOT (slot0 {s} {s})", .{ op, operand }))).?;
                for (rows, not, 0..) |yes, no, row| {
                    const there = c.isSet(values.valid, row) and !std.mem.eql(u8, operand, "NULL");
                    try t.expectEqual(there, yes != no);
                    if (!there) try t.expect(!yes);
                }
                const computed = try passing(a, sql, tile, try print(a, "coalesce(slot0, slot0) {s} {s}", .{ op, operand })) orelse continue;
                both += 1;
                try t.expectEqualSlices(bool, computed, rows);
            }
        }
        // LIKE / ILIKE: bare and computed columns follow the same `allowsLike` rule for every type.
        for ([_][]const u8{ "LIKE", "NOT LIKE", "ILIKE", "NOT ILIKE" }) |op| {
            const bare_text = try print(a, "slot0 {s} '%a%'", .{op});
            errdefer std.debug.print("{s}: {s}\n", .{ column[0], bare_text });
            const wrappers = [_][]const u8{
                "coalesce(slot0, slot0)",
                "nullif(slot0, NULL)",
                "(CASE WHEN true THEN slot0 END)",
            };
            if (column[1].allowsLike()) {
                const want = try passes(a, try sql.condition(bare_text), sql, tile);
                for (wrappers) |w| {
                    const expr_text = try print(a, "{s} {s} '%a%'", .{ w, op });
                    const got = try passes(a, try sql.condition(expr_text), sql, tile);
                    try t.expectEqualSlices(bool, want, got);
                }
            } else {
                try t.expectError(error.UnsupportedType, sql.condition(bare_text));
                const nullif_text = try print(a, "nullif(slot0, NULL) {s} '%a%'", .{op});
                try t.expectError(error.UnsupportedType, sql.condition(nullif_text));
                for ([_][]const u8{ "coalesce(slot0, slot0)", "(CASE WHEN true THEN slot0 END)" }) |w| {
                    if (sql.condition(try print(a, "{s} {s} '%a%'", .{ w, op }))) |_|
                        return error.TestExpectedError
                    else |_| {}
                }
            }
        }
        // Every three neighbours as a list.
        for (0..seen.items.len -| 2) |i| for ([_][]const u8{ "slot0", "coalesce(slot0, slot0)" }) |x| {
            const three = seen.items[i..][0..3];
            // A DOUBLE among them makes DOUBLEs of all.
            if (isDouble(three[0][0]) or isDouble(three[1][0]) or isDouble(three[2][0])) continue;
            const in = try print(a, "{s} IN ({s}, {s}, {s})", .{ x, three[0][0], three[1][0], three[2][0] });
            errdefer std.debug.print("{s}: {s}\n", .{ column[0], in });
            const rows = try passing(a, sql, tile, in) orelse continue;
            for (rows, three[0][1], three[1][1], three[2][1]) |any, p, q, r| try t.expectEqual(p or q or r, any);
        };
    }
    // Not all are bound both ways, but most.
    try t.expect(both > 1000);
}

fn isDouble(operand: []const u8) bool {
    return operand[0] != '\'' and std.mem.indexOfScalar(u8, operand, 'e') != null;
}

fn print(a: std.mem.Allocator, comptime format: []const u8, args: anytype) ![]const u8 {
    return std.fmt.allocPrint(a, format, args);
}

/// Which rows of `tile` pass; null if the condition is refused, or one of the values.
fn passing(a: std.mem.Allocator, sql: Sql, tile: c.Tile, text: []const u8) !?[]const bool {
    const f = sql.condition(text) catch |err| return if (err == error.OutOfMemory) err else null;
    return passes(a, f, sql, tile) catch |err| return if (err == error.OutOfMemory) err else null;
}

fn passes(a: std.mem.Allocator, f: BoundFilter, sql: Sql, tile: c.Tile) ![]const bool {
    const reads = [_]usize{ 0, 1, 2, 3, 4, 5, 6, 7 };
    const out = try eval_tile.evaluateFilter(a, f, reads[0..sql.slots.len], sql.slots, tile);
    const rows = try a.dupe(bool, out.data.boolean[0..tile.len]);
    if (out.valid.len > 0) for (rows, 0..) |*row, i| {
        row.* = row.* and c.isSet(out.valid, i);
    };
    return rows;
}

/// Writes a condition of ORs, ANDs, NOTs and groups, and says of each row whether it is true, false or neither.
const Written = struct {
    r: std.Random,
    out: *std.Io.Writer,
    ints: []const ?i64,
    doubles: []const ?f64,
    texts: []const ?[]const u8,

    const len = 64;
    const Truth = [len]?bool;
    const signs = [_]struct { []const u8, []const std.math.Order }{
        .{ "=", &.{.eq} }, .{ "<>", &.{ .lt, .gt } }, .{ "<", &.{.lt} },
        .{ ">", &.{.gt} }, .{ "<=", &.{ .lt, .eq } }, .{ ">=", &.{ .gt, .eq } },
    };

    fn anyOf(w: Written, depth: usize) std.Io.Writer.Error!Truth {
        var truth = try w.allOf(depth);
        while (w.r.uintLessThan(u8, 3) == 0) {
            try w.out.writeAll(" OR ");
            for (&truth, try w.allOf(depth)) |*x, y| x.* = if (x.* == true or y == true) true else if (x.* == null or y == null) null else false;
        }
        return truth;
    }

    fn allOf(w: Written, depth: usize) std.Io.Writer.Error!Truth {
        var truth = try w.one(depth);
        while (w.r.uintLessThan(u8, 3) == 0) {
            try w.out.writeAll(" AND ");
            for (&truth, try w.one(depth)) |*x, y| x.* = if (x.* == false or y == false) false else if (x.* == null or y == null) null else true;
        }
        return truth;
    }

    fn one(w: Written, depth: usize) std.Io.Writer.Error!Truth {
        if (w.r.uintLessThan(u8, 4) == 0) {
            try w.out.writeAll("NOT ");
            return not(try w.one(depth));
        }
        if (depth == 0 or w.r.boolean()) return w.leaf();
        try w.out.writeAll("(");
        const truth = try w.anyOf(depth - 1);
        try w.out.writeAll(")");
        return truth;
    }

    fn not(truth: Truth) Truth {
        var out: Truth = undefined;
        for (&out, truth) |*x, y| x.* = if (y) |yes| !yes else null;
        return out;
    }

    fn leaf(w: Written) std.Io.Writer.Error!Truth {
        var out: Truth = undefined;
        const sign, const passing_ = signs[w.r.uintLessThan(usize, signs.len)];
        const negated = w.r.boolean();
        const maybe_not = if (negated) "NOT " else "";
        switch (w.r.uintLessThan(u8, 6)) {
            0 => {
                const n = w.number();
                try w.out.print("slot0 {s} {f}", .{ sign, Null(i64){ .value = n } });
                for (&out, w.ints) |*x, v| x.* = compared(i64, v, n, passing_);
                return out;
            },
            1 => {
                const n = ([_]?f64{ -1, 0, 0.5, 2, null })[w.r.uintLessThan(usize, 5)];
                try w.out.print("slot1 {s} {f}", .{ sign, Null(f64){ .value = n } });
                for (&out, w.doubles) |*x, v| x.* = compared(f64, v, n, passing_);
                return out;
            },
            2 => {
                const literal, const value = ([_][2][]const u8{ .{ "'it''s'", "it's" }, .{ "'x OR y'", "x OR y" }, .{ "''", "" }, .{ "'ab'", "ab" } })[w.r.uintLessThan(usize, 4)];
                try w.out.print("slot2 {s} {s}", .{ sign, literal });
                for (&out, w.texts) |*x, v| x.* = if (v) |text| std.mem.indexOfScalar(std.math.Order, passing_, std.mem.order(u8, text, value)) != null else null;
                return out;
            },
            3 => {
                try w.out.print("slot0 IS {s}NULL", .{maybe_not});
                for (&out, w.ints) |*x, v| x.* = (v == null) != negated;
                return out;
            },
            4 => {
                const members = [_]?i64{ w.number(), w.number(), w.number() };
                try w.out.print("slot0 {s}IN ({f}, {f}, {f})", .{ maybe_not, Null(i64){ .value = members[0] }, Null(i64){ .value = members[1] }, Null(i64){ .value = members[2] } });
                for (&out, w.ints) |*x, v| {
                    x.* = false;
                    for (members) |member| if (x.* != true) {
                        x.* = compared(i64, v, member, &.{.eq}) orelse null;
                        if (x.* == false and std.mem.indexOfScalar(?i64, &members, null) != null) x.* = null;
                    };
                }
            },
            else => {
                const lower, const upper = .{ w.number(), w.number() };
                try w.out.print("slot0 {s}BETWEEN {f} AND {f}", .{ maybe_not, Null(i64){ .value = lower }, Null(i64){ .value = upper } });
                for (&out, w.ints) |*x, v| {
                    const above = compared(i64, v, lower, &.{ .gt, .eq });
                    const below = compared(i64, v, upper, &.{ .lt, .eq });
                    x.* = if (above == false or below == false) false else if (above == null or below == null) null else true;
                }
            },
        }
        return if (negated) not(out) else out;
    }

    fn number(w: Written) ?i64 {
        return if (w.r.uintLessThan(u8, 8) == 0) null else w.r.uintLessThan(u8, 6);
    }

    /// NaN is above every number, and -0.0 is 0.
    fn compared(comptime T: type, left: ?T, right: ?T, orders: []const std.math.Order) ?bool {
        const x, const y = .{ left orelse return null, right orelse return null };
        const order: std.math.Order = if (T == f64 and std.math.isNan(x)) .gt else std.math.order(x, y);
        return std.mem.indexOfScalar(std.math.Order, orders, order) != null;
    }

    fn Null(comptime T: type) type {
        return struct {
            value: ?T,
            pub fn format(n: @This(), out: *std.Io.Writer) std.Io.Writer.Error!void {
                if (n.value) |v| try out.print("{d}", .{v}) else try out.writeAll("NULL");
            }
        };
    }
};

test "fuzz: conditions within conditions pass the rows that three-valued logic passes, in SQL and in --filter" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var prng: std.Random.DefaultPrng = .init(0x9a7e);
    const r = prng.random();
    var ints: [Written.len]?i64 = undefined;
    var doubles: [Written.len]?f64 = undefined;
    var texts_: [Written.len]?[]const u8 = undefined;
    var int_values: [Written.len]i64 = undefined;
    var double_values: [Written.len]f64 = undefined;
    var text_values: [Written.len][]const u8 = undefined;
    var valid: [3]u64 = @splat(0);
    for (0..Written.len) |i| {
        ints[i] = if (r.uintLessThan(u8, 5) == 0) null else r.uintLessThan(u8, 6);
        doubles[i] = ([_]?f64{ -1, -0.0, 0, 0.5, 2, 7, std.math.nan(f64), null })[r.uintLessThan(usize, 8)];
        texts_[i] = ([_]?[]const u8{ "a", "it's", "x OR y", "ab", "", null })[r.uintLessThan(usize, 6)];
        int_values[i] = ints[i] orelse 3;
        double_values[i] = doubles[i] orelse 0.5;
        text_values[i] = texts_[i] orelse "ab";
        for (&valid, [_]bool{ ints[i] != null, doubles[i] != null, texts_[i] != null }) |*word, there| word.* |= @as(u64, @intFromBool(there)) << @intCast(i);
    }
    const tile: c.Tile = .{ .len = Written.len, .columns = &.{
        .{ .data = .{ .int = &int_values }, .valid = valid[0..1] },
        .{ .data = .{ .double = &double_values }, .valid = valid[1..2] },
        .{ .data = .{ .bytes = &text_values }, .valid = valid[2..3] },
    } };
    for (0..400) |_| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        const sql: Sql = try .init(a, &.{ .int64, .float64, .text });
        defer sql.deinit();
        var text: std.Io.Writer.Allocating = .init(a);
        const truth = try (Written{ .r = r, .out = &text.writer, .ints = &ints, .doubles = &doubles, .texts = &texts_ }).anyOf(3);
        errdefer std.debug.print("{s}\n", .{text.written()});
        for ([_]BoundFilter{ try sql.condition(text.written()), try sql.flag(text.written()) }) |f| {
            for (truth, try passes(a, f, sql, tile)) |want, got| try t.expectEqual(want == true, got);
        }
    }
}

test "conditions: a hundred thousand of them in a row are one AND or one OR, and as many NOTs are one or none" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const many = 100_000;
    const sql: Sql = try .init(a, &.{.int64});
    defer sql.deinit();
    const tile: c.Tile = .{ .len = 6, .columns = &.{.{ .data = .{ .int = &.{ -3, 0, 7, many - 1, many, 5 } } }} };
    for ([_]struct { []const u8, []const u8, []const bool }{
        .{ " AND ", ">=", &.{ false, false, false, true, true, false } },
        .{ " OR ", "=", &.{ false, true, true, true, false, true } },
    }) |case| {
        const join, const sign, const want = case;
        var text: std.Io.Writer.Allocating = .init(a);
        for (0..many) |i| try text.writer.print("{s}slot0 {s} {d}", .{ if (i == 0) "" else join, sign, i });
        const f = try sql.flag(text.written());
        const children = switch (f) {
            .and_filter, .or_filter => |x| x.children,
            else => return error.TestUnexpectedResult,
        };
        try t.expectEqual(many, children.len);
        try t.expectEqualSlices(bool, want, try passes(a, f, sql, tile));
    }
    for ([_]struct { usize, []const u8 }{ .{ many, "int64 > 5" }, .{ many + 1, "int64 <= 5" } }) |case| {
        const text = try std.mem.concat(a, u8, &.{ try repeated(a, "NOT ", case[0]), "slot0 > 5" });
        // How deep a query is may be limited before this.
        const short = try std.mem.concat(a, u8, &.{ try repeated(a, "NOT (", case[0] - many + 100), "slot0 > 5", try repeated(a, ")", case[0] - many + 100) });
        for ([_]BoundFilter{ try sql.flag(text), try sql.condition(short) }) |f| {
            var out: std.Io.Writer.Allocating = .init(a);
            try show(&out.writer, f);
            try t.expectEqualStrings(case[1], out.written());
        }
    }
}

fn repeated(a: std.mem.Allocator, text: []const u8, times: usize) ![]const u8 {
    const out = try a.alloc(u8, text.len * times);
    for (out, 0..) |*byte, i| byte.* = text[i % text.len];
    return out;
}

test "conditions: a time and an INTERVAL compare as in DuckDB" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sql: Sql = try .init(a, &.{ .date, c.Meaning{ .timestamp = .{ .unit = .micros, .utc = false } }, c.Meaning{ .timestamp = .{ .unit = .micros } } });
    defer sql.deinit();
    // From 2024-01-29 on: 60 days, and 60 times of 7 hours each from 22:00 on.
    var days: [60]i64 = undefined;
    var times: [60]i64 = undefined;
    var valid: [3]u64 = @splat(0);
    for (&days, &times, 0..) |*day, *time, i| {
        day.* = 19751 + @as(i64, @intCast(i));
        time.* = 19751 * std.time.us_per_day + (22 + 7 * @as(i64, @intCast(i))) * std.time.us_per_hour;
        for (&valid, [_]bool{ i % 5 != 0, i % 6 != 0, i % 6 != 1 }) |*word, there| word.* |= @as(u64, @intFromBool(there)) << @intCast(i);
    }
    const tile: c.Tile = .{ .len = days.len, .columns = &.{
        .{ .data = .{ .int = &days }, .valid = valid[0..1] },
        .{ .data = .{ .int = &times }, .valid = valid[1..2] },
        .{ .data = .{ .int = &times }, .valid = valid[2..3] },
    } };
    // How many rows pass, and the sum of their numbers.
    for ([_]struct { []const u8, usize, usize }{
        .{ "slot0 + INTERVAL 1 DAY > DATE '2024-02-10'", 39, 1389 },
        .{ "slot0 + INTERVAL 1 DAY > TIMESTAMP '2024-02-10 12:00:00'", 39, 1389 },
        .{ "slot0 - INTERVAL 1 MONTH < DATE '2024-01-15'", 13, 106 },
        // Both the 29th and the 31st of January.
        .{ "slot0 + INTERVAL 1 MONTH = DATE '2024-02-29'", 2, 3 },
        .{ "slot0 > DATE '2024-02-10' - INTERVAL 1 DAY", 39, 1389 },
        .{ "slot1 + INTERVAL 1 DAY > DATE '2024-02-10'", 21, 995 },
        .{ "slot1 + INTERVAL 1 MONTH < TIMESTAMP '2024-03-05 01:00:00'", 17, 174 },
        .{ "slot1 - INTERVAL 2 MONTH BETWEEN DATE '2023-12-01' AND DATE '2023-12-05'", 11, 152 },
        .{ "slot2 + INTERVAL 1 MONTH > slot2", 50, 1490 },
        .{ "slot2 + INTERVAL 1 DAY > slot1", 40, 1220 },
        .{ "slot0 + INTERVAL 1 DAY IS NULL", 12, 330 },
        .{ "NOT (slot0 + INTERVAL 1 DAY > DATE '2024-02-10')", 9, 51 },
        .{ "slot0 + INTERVAL 1 DAY IN (DATE '2024-02-10', DATE '2024-02-12')", 2, 24 },
        .{ "slot0 + INTERVAL 1 DAY NOT IN (DATE '2024-02-10', NULL)", 0, 0 },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[0]});
        const f = try sql.condition(case[0]);
        const out = try eval_tile.evaluateFilter(a, f, &.{ 0, 1, 2 }, sql.slots, tile);
        var count: usize = 0;
        var sum: usize = 0;
        for (out.data.boolean[0..tile.len], 0..) |yes, i| if (yes) {
            count += 1;
            sum += i;
        };
        try t.expectEqual(case[1], count);
        try t.expectEqual(case[2], sum);
    }
    try t.expectError(error.IntervalNotSupported, sql.condition("INTERVAL 1 DAY = INTERVAL 1 DAY"));
}

test "conditions: nothing is read for one that no row can pass" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const sql: Sql = try .init(a, &.{ c.Meaning.int64, c.Meaning.int64 });
    defer sql.deinit();
    for ([_]struct { bool, []const u8 }{
        .{ true, "slot0 = NULL" },
        .{ true, "NOT (slot0 = NULL)" },
        .{ true, "slot0 NOT IN (2, 4, NULL)" },
        .{ true, "slot0 > 1 AND slot1 = NULL" },
        .{ true, "slot0 = NULL OR slot1 <> NULL" },
        .{ true, "coalesce(slot0, slot1) = NULL" },
        .{ false, "slot0 IN (2, 4, NULL)" },
        .{ false, "slot0 = NULL OR slot1 > 1" },
        .{ false, "NOT (slot0 > 1 AND slot1 = NULL)" },
        .{ false, "slot0 IS NULL" },
    }) |case| {
        errdefer std.debug.print("{s}\n", .{case[1]});
        const never, const text = case;
        const f = try sql.condition(text);
        try t.expectEqual(never, f.neverTrue());
        var programs: Programs = .{ .arena = a, .parse = sql.memory };
        const fields: c.Schema = &.{ .{ .name = "x", .meaning = sql.slots[0] }, .{ .name = "y", .meaning = sql.slots[1] } };
        const id = try programs.condition(fields, try sql.where(text), &.{ 0, 1 });
        const asked = try programs.demands(a, id);
        // No value of a column, nor a NULL.
        const nothing = asked.list.items.len == 1 and asked.list.items[0].set == .none and !asked.list.items[0].keep_null;
        try t.expectEqual(never, nothing);
    }
}

test "conditions: FLOAT compares with integers and DECIMALs using one rounding" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const dec25: c.Meaning = .{ .decimal = .{ .precision = 38, .scale = 25 } };
    const sql: Sql = try .init(a, &.{ .float32, .int64, .uint64, .int128, dec25 });
    defer sql.deinit();
    // Each witness sits just below a FLOAT midpoint where rounding through DOUBLE rounds up twice.
    const i64_w: i64 = (1 << 62) + (1 << 39) + (1 << 38) - 1; // 4611686843061108735
    const u64_w: i128 = (1 << 63) + (1 << 40) + (1 << 39) - 1; // 9223373686122217471
    const i128_w: i128 = (@as(i128, 1) << 100) + (@as(i128, 1) << 77) + (@as(i128, 1) << 76) - 1;
    const dec_up: i128 = 10_000_000_596_046_447_753_906_251; // 1 + 2^-24 + 1e-25 -> rounds up to 1 + 2^-23
    const f_i64_lo: f64 = @as(f32, @floatFromInt(i64_w));
    const f_i64_hi: f64 = @as(f32, @floatFromInt(i64_w + 1));
    const f_u64_lo: f64 = @as(f32, @floatFromInt(@as(u64, @intCast(u64_w))));
    const f_u64_hi: f64 = @as(f32, @floatFromInt(@as(u64, @intCast(u64_w + 1))));
    const f_128_lo: f64 = @as(f32, @floatFromInt(i128_w));
    const f_128_hi: f64 = @as(f32, @floatFromInt(i128_w + 1));
    // Rows: 0=i64 single, 1=i64 double, 2=-i64 single, 3=-i64 double,
    //       4=u64 single, 5=u64 double, 6=i128 single, 7=i128 double,
    //       8=-i128 single, 9=-i128 double, 10=dec 1.0, 11=dec 1+2^-23, 12=dec -1.0, 13=NULL f32
    var f_vals = [_]f64{
        f_i64_lo,  f_i64_hi, -f_i64_lo, -f_i64_hi,
        f_u64_lo,  f_u64_hi, f_128_lo,  f_128_hi,
        -f_128_lo, -f_128_hi, 1.0,      @as(f32, 1.0) + @as(f32, 0x1p-23),
        -1.0,      0.0,
    };
    var i_vals = [_]i64{
        i64_w,  i64_w,  -i64_w, -i64_w,
        0,      0,      0,      0,
        0,      0,      0,      0,
        0,      i64_w,
    };
    var u_vals = [_]i128{
        0,     0,     0,     0,
        u64_w, u64_w, 0,     0,
        0,     0,     0,     0,
        0,     u64_w,
    };
    var h_vals = [_]i128{
        0,       0,       0,       0,
        0,       0,       i128_w,  i128_w,
        -i128_w, -i128_w, 0,       0,
        0,       i128_w,
    };
    var d_vals = [_]i128{
        0,       0,       0,       0,
        0,       0,       0,       0,
        0,       0,       dec_up,  dec_up,
        -dec_up, dec_up,
    };
    const f_valid = [_]u64{(@as(u64, 1) << 13) - 1}; // row 13 is NULL
    const tile: c.Tile = .{ .len = f_vals.len, .columns = &.{
        .{ .data = .{ .double = &f_vals }, .valid = &f_valid },
        .{ .data = .{ .int = &i_vals } },
        .{ .data = .{ .wide = &u_vals } },
        .{ .data = .{ .wide = &h_vals } },
        .{ .data = .{ .wide = &d_vals } },
    } };
    const expect = struct {
        fn rows(alloc: std.mem.Allocator, q: Sql, ti: c.Tile, expr: []const u8, want: []const usize) !void {
            errdefer std.debug.print("failed case: {s}\n", .{expr});
            const f = try q.condition(expr);
            const got = try passes(alloc, f, q, ti);
            for (got, 0..) |yes, idx| {
                const expected = std.mem.indexOfScalar(usize, want, idx) != null;
                try t.expectEqual(expected, yes);
            }
        }
    }.rows;
    // Column vs column (both signs, both operand orders, nullif).
    try expect(a, sql, tile, "slot0 = slot1", &.{ 0, 2 });
    try expect(a, sql, tile, "slot1 = slot0", &.{ 0, 2 });
    try expect(a, sql, tile, "nullif(slot0, slot1) IS NULL", &.{ 0, 2, 13 });
    try expect(a, sql, tile, "slot0 = slot2", &.{4});
    try expect(a, sql, tile, "slot2 = slot0", &.{4});
    try expect(a, sql, tile, "slot0 = slot3", &.{ 6, 8 });
    try expect(a, sql, tile, "slot3 = slot0", &.{ 6, 8 });
    try expect(a, sql, tile, "slot0 = slot4", &.{11});
    try expect(a, sql, tile, "slot4 = slot0", &.{11});
    try expect(a, sql, tile, "nullif(slot0, slot4) IS NULL", &.{ 11, 13 });
    // Expression vs literal (IN probe, BETWEEN, nullif, coalesce converting column & literal to FLOAT).
    try expect(a, sql, tile, "abs(slot0) IN (4611686843061108735, -1)", &.{ 0, 2 });
    try expect(a, sql, tile, "coalesce(slot0, slot0) BETWEEN 0.1 AND 4611686843061108735", &.{ 0, 10, 11 });
    try expect(a, sql, tile, "nullif(slot0, 4611686843061108735) IS NULL", &.{ 0, 13 });
    try expect(a, sql, tile, "nullif(slot0, -4611686843061108735) IS NULL", &.{ 2, 13 });
    try expect(a, sql, tile, "nullif(slot0, 1.0000000596046447753906251) IS NULL", &.{ 11, 13 });
    try expect(a, sql, tile, "coalesce(slot0, slot0) IN (0.1, 1.0000000596046447753906251)", &.{11});
    try expect(a, sql, tile, "abs(slot0) = 4611686843061108735", &.{ 0, 2 });
    try expect(a, sql, tile, "coalesce(slot0, slot0) = 4611686843061108735", &.{0});
    try expect(a, sql, tile, "coalesce(slot0, slot0) = slot1", &.{ 0, 2 });
    try expect(a, sql, tile, "coalesce(slot0, slot0) = slot4", &.{11});
    try expect(a, sql, tile, "CASE WHEN slot0 = slot1 THEN 1 ELSE 0 END = 1", &.{ 0, 2 });
    try expect(a, sql, tile, "CASE WHEN slot0 = slot4 THEN 1 ELSE 0 END = 1", &.{11});
}

test "conditions: IN and BETWEEN choose one floating-point type from all operands" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const dec18: c.Meaning = .{ .decimal = .{ .precision = 38, .scale = 18 } };
    // slot0=f32, slot1=f64, slot2=i64, slot3=i32, slot4=i8, slot5=dec(38,18), slot6=i64_b
    const sql: Sql = try .init(a, &.{ .float32, .float64, .int64, .int32, .int8, dec18, .int64 });
    defer sql.deinit();
    var f_vals = [_]f64{ @as(f32, 0.1), 16777216.0, 2.5, @as(f32, 0.3) };
    var d_vals = [_]f64{ 0.1, 16777217.0, 2.5, 9.0 };
    var i_vals = [_]i64{ 5, 16777217, 9007199254740992, 9007199254740993 };
    var j_vals = [_]i64{ 7, 16777217, 2, 3 };
    var i8_vals = [_]i64{ 1, 2, 1, 3 };
    var dec_vals = [_]i128{
        1_000_000_059_604_644_775, // 1.000000059604644775 -> rounds to 1.0 in f32, != 1 in decimal
        9_000_000_000_000_000_000,
        1_000_000_059_604_644_775,
        3_000_000_000_000_000_000,
    };
    var ib_vals = [_]i64{ 5, 16777217, 9007199254740993, 9007199254740992 };
    const tile: c.Tile = .{ .len = 4, .columns = &.{
        .{ .data = .{ .double = &f_vals } },
        .{ .data = .{ .double = &d_vals } },
        .{ .data = .{ .int = &i_vals } },
        .{ .data = .{ .int = &j_vals } },
        .{ .data = .{ .int = &i8_vals } },
        .{ .data = .{ .wide = &dec_vals } },
        .{ .data = .{ .int = &ib_vals } },
    } };
    const expect = struct {
        fn rows(alloc: std.mem.Allocator, q: Sql, ti: c.Tile, expr: []const u8, want: []const usize) !void {
            errdefer std.debug.print("failed case: {s}\n", .{expr});
            const f = try q.condition(expr);
            const got = try passes(alloc, f, q, ti);
            for (got, 0..) |yes, idx| {
                const expected = std.mem.indexOfScalar(usize, want, idx) != null;
                try t.expectEqual(expected, yes);
            }
        }
    }.rows;
    // DOUBLE in list promotes FLOAT and integer comparisons to DOUBLE.
    try expect(a, sql, tile, "slot0 IN (slot1, 0.1)", &.{2});
    try expect(a, sql, tile, "slot0 IN (0.1, slot1)", &.{2});
    try expect(a, sql, tile, "slot0 NOT IN (slot1, 0.1)", &.{ 0, 1, 3 });
    try expect(a, sql, tile, "slot0 IN (slot1 + 0, 0.1)", &.{2});
    try expect(a, sql, tile, "slot0 IN (slot1, slot3)", &.{2});
    try expect(a, sql, tile, "slot0 IN (slot1, 16777217)", &.{2});
    try expect(a, sql, tile, "slot2 IN (slot1, 9007199254740993)", &.{ 1, 2, 3 });
    try expect(a, sql, tile, "slot2 IN (slot6, slot1)", &.{ 0, 1, 2, 3 });
    try expect(a, sql, tile, "slot2 BETWEEN slot1 AND 9007199254740992", &.{ 0, 1, 2, 3 });
    try expect(a, sql, tile, "slot2 NOT BETWEEN slot1 AND 9007199254740992", &.{});
    try expect(a, sql, tile, "slot3 IN (slot0, slot1 + 1)", &.{});
    try expect(a, sql, tile, "slot3 IN (slot1 + 1, slot0)", &.{});
    try expect(a, sql, tile, "coalesce(slot0, slot0) IN (slot1, 0.1)", &.{2});
    // FLOAT without DOUBLE promotes exact members to FLOAT (no DOUBLE present).
    try expect(a, sql, tile, "slot4 IN (slot0, slot5)", &.{ 0, 2, 3 });
    try expect(a, sql, tile, "slot4 IN (slot5, slot0)", &.{ 0, 2, 3 });
    try expect(a, sql, tile, "slot4 BETWEEN slot5 AND slot0", &.{2});
    try expect(a, sql, tile, "slot4 NOT BETWEEN slot5 AND slot0", &.{ 0, 1, 3 });
    // Unchanged cases that must keep agreeing with DuckDB.
    try expect(a, sql, tile, "slot0 IN (slot3, 0.1)", &.{ 0, 1 });
    try expect(a, sql, tile, "slot0 IN (0.1, 0.3)", &.{ 0, 3 });
    try expect(a, sql, tile, "slot0 IN (1e0, 0.1)", &.{});
    try expect(a, sql, tile, "slot0 BETWEEN 0.1 AND 5e0", &.{ 0, 2, 3 });
}
