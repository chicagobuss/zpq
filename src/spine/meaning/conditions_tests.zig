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
            if (x.float32) try w.writeAll(" as FLOAT");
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
    \\  upper(?) = 5 => TypeMismatch
    \\  upper(?) IN ('A', 'B') => text_fn(slot0) IN string
    \\  ? IS NOT NULL AND ? LIKE '%a%' AND ? = 'b' AND ? < 'c' => (IS NOT NULL AND string = 'b' AND string < 'c' AND LIKE contains 'a')
    \\BLOB
    \\  ? = 'abc' => string = 'abc'
    \\  ? = 5 => TypeMismatch
    \\  ? LIKE 'a%' => LIKE prefix 'a'
    \\BLOB(4)
    \\  ? = 'abcd' => string = 'abcd'
    \\  ? LIKE 'a%' => UnsupportedType
    \\UUID
    \\  ? = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11' => string = '\xa0\xee\xbc\x99\x9c\x0bN\xf8\xbbmk\xb9\xbd8\x0a\x11'
    \\  ? = 'A0EEBC999C0B4EF8BB6D6BB9BD380A11' => string = '\xa0\xee\xbc\x99\x9c\x0bN\xf8\xbbmk\xb9\xbd8\x0a\x11'
    \\  ? = 'abc' => BadValue
    \\  ? = 5 => BadValue
    \\  ? LIKE 'a%' => UnsupportedType
    \\  coalesce(?, ?) = 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11' => coalesce(slot0, slot0) = '\xa0\xee\xbc\x99\x9c\x0bN\xf8\xbbmk\xb9\xbd8\x0a\x11'
    \\  coalesce(?, ?) = 'abc' => BadValue
    \\INTERVAL
    \\  ? = '1 day' => TypeMismatch
    \\  ? IS NULL => IS NULL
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
    const out = eval_tile.evaluateFilter(a, f, &.{0}, sql.slots, tile) catch |err| return if (err == error.OutOfMemory) err else null;
    const rows = try a.dupe(bool, out.data.boolean[0..tile.len]);
    if (out.valid.len > 0) for (rows, 0..) |*row, i| {
        row.* = row.* and c.isSet(out.valid, i);
    };
    return rows;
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
