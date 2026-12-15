//! Scalar subqueries, `x > (SELECT avg(y) FROM ...)`, as text: where they stand, and the constant that takes the place of
//! each. The engine runs the subquery first, as a query of its own, and the query around it then runs with its value
//! written as `CAST(<literal> AS <type>)`. Such a constant compares and computes as a column of that type, so nothing
//! that plans or runs a query knows that a subquery was there.
const std = @import("std");
const setops = @import("sql_setops.zig");
const sql_cte = @import("sql_cte.zig");
const sql_columns = @import("sql_columns.zig");
const lits = @import("sql_literals.zig");
const ColType = @import("stage_plan.zig").ColType;

/// A scalar subquery: `text[start..end]` is the query, between the parentheses that stay around its value.
pub const Site = struct {
    start: usize,
    end: usize,
    /// Its select item has no alias, and DuckDB would name the column from the subquery's text.
    unnamed: bool = false,
};

/// The words a value may follow. After any other (FROM, AS, a function's name) a parenthesis holds something else, and
/// what reads the query next refuses it by name.
const before_value = [_][]const u8{
    "select",  "distinct", "where", "having", "qualify", "on",   "and",  "or",
    "not",     "between",  "when",  "then",   "else",    "case", "like", "ilike",
};

/// The words before a set of rows, not a value: `IN ((SELECT ...))`.
const before_set = [_][]const u8{ "in", "exists", "any", "all", "some" };

fn among(words: []const []const u8, word: []const u8) bool {
    for (words) |w| if (std.ascii.eqlIgnoreCase(w, word)) return true;
    return false;
}

/// The scalar subqueries of `text`, one SELECT that names no CTE and no derived table; not those inside another.
pub fn find(arena: std.mem.Allocator, text: []const u8) ![]const Site {
    var out: std.ArrayList(Site) = .empty;
    if (!setops.eql(setops.nextWord(text, 0).word, "select")) return out.items;
    var value = false;
    var set = false;
    var depth: usize = 0;
    var item: ?struct { start: usize, sites: usize } = .{ .start = 0, .sites = 0 };
    var i: usize = 0;
    while (i < text.len) {
        const ch = text[i];
        const word = if (setops.startsWord(text, i)) setops.wordAt(text, i) else "";
        if (depth == 0) if (item) |at| if (ch == ',' or setops.eql(word, "from")) {
            for (out.items[at.sites..]) |*s| s.unnamed = !named(text[at.start..i], s.end + 1 - at.start);
            item = if (ch == ',') .{ .start = i + 1, .sites = out.items.len } else null;
        };
        if (word.len > 0) {
            value = among(&before_value, word);
            set = among(&before_set, word);
            i += word.len;
        } else if (ch == '\'' or ch == '"') {
            i = setops.quotedEnd(text, i);
            value = false;
        } else if (ch == '(') {
            const close = sql_cte.closing(text, i) orelse break;
            const inner = text[i + 1 .. close - 1];
            const first = sql_cte.skipSpace(inner, 0);
            const nested = first < inner.len and inner[first] == '(';
            // In `IN ((SELECT ...), 5)` the parentheses hold a list, and the subquery is a value of it.
            const whole = !nested or sql_cte.skipSpace(inner, sql_cte.closing(inner, first) orelse break) == inner.len;
            if (sql_cte.isQuery(inner) and (if (set) whole else !nested)) {
                if (value) try out.append(arena, .{ .start = i + 1, .end = close - 1 });
                i = close;
                value = false;
                continue;
            }
            depth += 1;
            value = true;
            set = false;
            i += 1;
        } else {
            if (ch == ')') depth -|= 1;
            if (!std.ascii.isWhitespace(ch)) value = ch != ')' and ch != '.' and ch != ']';
            i += 1;
        }
    }
    return out.items;
}

/// Whether a select item names its column: `AS name` at its end, or a name right after the subquery.
fn named(item: []const u8, after: usize) bool {
    if (sql_columns.hasAlias(item)) return true;
    const name = sql_cte.nameAt(item, after) orelse return false;
    return sql_cte.skipSpace(item, name.end) == item.len and !setops.eql(name.text, "end");
}

/// A table of a query's own FROM: what it reads, and the name that qualifies its columns.
pub const Table = struct { path: []const u8, name: []const u8 };

/// The tables `text` joins, for saying that a subquery's unknown column is one of theirs.
pub fn tables(arena: std.mem.Allocator, text: []const u8) ![]const Table {
    var out: std.ArrayList(Table) = .empty;
    var in_from = false;
    var expected = false;
    var i: usize = 0;
    while (i < text.len) {
        const ch = text[i];
        const word = if (setops.startsWord(text, i)) setops.wordAt(text, i) else "";
        if (expected and (ch == '\'' or ch == '"' or word.len > 0)) {
            const end = if (word.len > 0) i + word.len else setops.quotedEnd(text, i);
            const path = std.mem.trim(u8, text[i..end], "'\"");
            try out.append(arena, .{ .path = path, .name = sql_cte.aliasAt(text, end) orelse std.fs.path.stem(path) });
            expected = false;
            i = end;
            continue;
        }
        if (setops.eql(word, "from")) in_from = true;
        if (sql_cte.endsFrom(word)) in_from = false;
        if (in_from and (ch == ',' or setops.eql(word, "from") or setops.eql(word, "join"))) expected = true;
        i = if (ch == '(') sql_cte.closing(text, i) orelse return out.items //
        else if (ch == '\'' or ch == '"') setops.quotedEnd(text, i) else i + @max(1, word.len);
    }
    return out.items;
}

/// The first `name.column` that `text` itself reads, outside the queries inside it.
pub fn qualified(text: []const u8, name: []const u8) ?[]const u8 {
    var i: usize = 0;
    while (i < text.len) {
        if (text[i] == '(') if (sql_cte.closing(text, i)) |end| if (sql_cte.isQuery(text[i + 1 .. end - 1])) {
            i = end;
            continue;
        };
        const end = if (setops.startsWord(text, i)) i + @max(1, setops.wordAt(text, i).len) //
            else if (text[i] == '\'' or text[i] == '"') setops.quotedEnd(text, i) else i + 1;
        const word = std.mem.trim(u8, text[i..end], "\"");
        if (end < text.len and text[end] == '.' and std.ascii.eqlIgnoreCase(word, std.mem.trim(u8, name, "\"")))
            return text[i .. end + 1 + setops.wordAt(text, end + 1).len];
        i = end;
    }
    return null;
}

/// One value as the engine read it: an integer, the days of a DATE, a TIMESTAMP's ticks or a DECIMAL's unscaled digits.
pub const Cell = union(enum) { null, int: i128, double: f64, text: []const u8, boolean: bool };

/// `cell` of type `ty` as SQL that stands alone and means exactly that value, or null where zpq has no such SQL: a type
/// without literals (FLOAT, TIME, a time zone, nanoseconds), NaN or an infinity, text with a NUL.
pub fn spell(arena: std.mem.Allocator, ty: ColType, cell: Cell) !?[]const u8 {
    const name: []const u8 = switch (ty) {
        .int => |w| switch (w) {
            .i8 => "TINYINT",
            .i16 => "SMALLINT",
            .i32 => "INTEGER",
            .i64 => "BIGINT",
            .u8 => "UTINYINT",
            .u16 => "USMALLINT",
            .u32 => "UINTEGER",
            .u64 => "UBIGINT",
        },
        .decimal => |d| try std.fmt.allocPrint(arena, "DECIMAL({d},{d})", .{ d.precision, d.scale }),
        .float64 => "DOUBLE",
        .string => "VARCHAR",
        .bool_ => "BOOLEAN",
        .date => "DATE",
        .timestamp => |t| if (t.utc or t.unit > 1) return null else if (t.unit == 0) "TIMESTAMP_MS" else "TIMESTAMP",
        else => return null,
    };
    const literal = switch (cell) {
        .null => "NULL",
        .double => |f| if (!std.math.isFinite(f)) return null else try std.fmt.allocPrint(arena, "{e}", .{f}),
        .boolean => |b| if (b) "TRUE" else "FALSE",
        .text => |s| if (std.mem.indexOfScalar(u8, s, 0) != null) return null else try std.fmt.allocPrint(
            arena,
            "'{s}'",
            .{try std.mem.replaceOwned(u8, arena, s, "'", "''")},
        ),
        .int => |v| switch (ty) {
            // Without a point, 38 digits are no number of an expression.
            .decimal => |d| try std.fmt.allocPrint(arena, "{s}{s}", .{
                try (lits.Dec{ .mant = v, .scale = @intCast(d.scale) }).format(arena),
                if (d.scale == 0) "." else "",
            }),
            .date, .timestamp => blk: {
                const per_day: i128 = if (ty == .date) 1 else if (ty.timestamp.unit == 0) std.time.ms_per_day else std.time.us_per_day;
                const tick: i128 = if (ty == .timestamp and ty.timestamp.unit == 0) 1000 else 1;
                const at: lits.Moment = .{ .days = @intCast(@divFloor(v, per_day)), .micros = @intCast(@mod(v, per_day) * tick) };
                if (at.days < -719_162) return null; // before 0001-01-01
                const text = try if (ty == .date) lits.formatDate(arena, at.days) else lits.formatTimestamp(arena, at);
                // A moment that no literal gives reads back as another, or none.
                const back = lits.parseMoment(text, ty == .date) catch return null;
                if (back.days != at.days or back.micros != at.micros) return null;
                break :blk try std.fmt.allocPrint(arena, "'{s}'", .{text});
            },
            // Its digits alone are past BIGINT.
            else => if (v == std.math.minInt(i64)) "-9223372036854775807 - 1" else try std.fmt.allocPrint(arena, "{d}", .{v}),
        },
    };
    return try std.fmt.allocPrint(arena, "CAST({s} AS {s})", .{ literal, name });
}

/// The constants that stand for subqueries in the query this thread reads: a message shows a subquery, not its value.
pub threadlocal var written: []const []const u8 = &.{};

/// `message` with each constant the query's author did not write as `(SELECT ...)`, in `buf`.
pub fn asWritten(buf: []u8, message: []const u8) []const u8 {
    var len: usize = 0;
    var i: usize = 0;
    outer: while (i < message.len and len < buf.len) {
        for (written) |w| if (std.mem.startsWith(u8, message[i..], w)) {
            const shown = "(SELECT ...)";
            const n = @min(shown.len, buf.len - len);
            @memcpy(buf[len..][0..n], shown[0..n]);
            len += n;
            i += w.len;
            continue :outer;
        };
        buf[len] = message[i];
        len += 1;
        i += 1;
    }
    return buf[0..len];
}

const testing = std.testing;

test "scalar subqueries are found where a value stands, and nothing else is" {
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const cases = [_]struct { sql: []const u8, want: []const []const u8 }{
        .{ .sql = "SELECT x FROM 't' WHERE x > (SELECT avg(x) FROM 't')", .want = &.{"SELECT avg(x) FROM 't'"} },
        .{ .sql = "SELECT (SELECT 1 FROM 'u') + 2 AS v FROM 't' HAVING max(x) < 2 * (WITH q AS (SELECT 1) SELECT * FROM q)", .want = &.{ "SELECT 1 FROM 'u'", "WITH q AS (SELECT 1) SELECT * FROM q" } },
        .{ .sql = "SELECT x FROM 't' WHERE x -(SELECT -1 FROM 'u') BETWEEN (SELECT 1) AND (SELECT 2)", .want = &.{ "SELECT -1 FROM 'u'", "SELECT 1", "SELECT 2" } },
        // One inside another is the inner query's own.
        .{ .sql = "SELECT x FROM 't' WHERE x > (SELECT max(y) FROM 'u' WHERE y < (SELECT 3))", .want = &.{"SELECT max(y) FROM 'u' WHERE y < (SELECT 3)"} },
        // A list holds values; a subquery alone in IN is a set of rows, as EXISTS's is.
        .{ .sql = "SELECT x FROM 't' WHERE x IN ((SELECT 1), 2, (SELECT 3))", .want = &.{ "SELECT 1", "SELECT 3" } },
        .{ .sql = "SELECT x FROM 't' WHERE x IN (SELECT 1) AND x IN ((SELECT 2)) AND EXISTS (SELECT 3)", .want = &.{} },
        .{ .sql = "SELECT '(SELECT 1)' AS s, \"(SELECT 2)\" AS q FROM 't'", .want = &.{} },
    };
    for (cases) |c| {
        const sites = try find(a, c.sql);
        try testing.expectEqual(c.want.len, sites.len);
        for (sites, c.want) |s, want| try testing.expectEqualStrings(want, c.sql[s.start..s.end]);
    }
    const items = try find(a, "SELECT (SELECT 1), (SELECT 2) AS b, 1 + (SELECT 3) c, CASE WHEN x THEN (SELECT 4) END FROM 't' WHERE x = (SELECT 5)");
    for (items, [_]bool{ true, false, false, true, false }) |s, unnamed| try testing.expectEqual(unnamed, s.unnamed);
    const from = try tables(a, "SELECT x FROM 'dir/t.parquet' o JOIN \"u.parquet\" ON o.x = 1, 'v.parquet' AS w WHERE x IN (SELECT y FROM 'z')");
    try testing.expectEqual(@as(usize, 3), from.len);
    for (from, [_][]const u8{ "o", "u", "w" }) |t, name| try testing.expectEqualStrings(name, t.name);
    const reads = "SELECT max(x.i) FROM 't' x WHERE x.s = 'o.no' AND x.i IN (SELECT o.k FROM 'u' o) AND x.b = \"O\".b";
    try testing.expectEqualStrings("\"O\".b", qualified(reads, "o").?);
    try testing.expect(qualified(reads, "i") == null);
}

test "a value is spelled so that it stands alone, parses, unparses as written and reads back to the bit" {
    const sql_parser = @import("sql_parser.zig");
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const long = try a.alloc(u8, 1 << 20);
    for (long, 0..) |*ch, i| ch.* = "a'b\\\n$1"[i % 7];
    const wide: ColType = .{ .decimal = .{ .precision = 38, .scale = 6 } };
    const whole: ColType = .{ .decimal = .{ .precision = 38, .scale = 0 } };
    const us: ColType = .{ .timestamp = .{ .unit = 1, .utc = false } };
    const digits: i128 = std.math.pow(i128, 10, 38) - 1;
    const cases = [_]struct { ty: ColType, cell: Cell, want: ?[]const u8 = null }{
        .{ .ty = .{ .int = .i64 }, .cell = .{ .int = std.math.minInt(i64) }, .want = "CAST(-9223372036854775807 - 1 AS BIGINT)" },
        .{ .ty = .{ .int = .i8 }, .cell = .{ .int = -128 }, .want = "CAST(-128 AS TINYINT)" },
        .{ .ty = .{ .int = .u64 }, .cell = .{ .int = std.math.maxInt(u64) }, .want = "CAST(18446744073709551615 AS UBIGINT)" },
        .{ .ty = whole, .cell = .{ .int = -digits } },
        .{ .ty = wide, .cell = .{ .int = digits } },
        .{ .ty = wide, .cell = .{ .int = -1 }, .want = "CAST(-0.000001 AS DECIMAL(38,6))" },
        .{ .ty = .float64, .cell = .{ .double = -0.0 } },
        .{ .ty = .float64, .cell = .{ .double = std.math.floatTrueMin(f64) } },
        .{ .ty = .float64, .cell = .{ .double = -std.math.floatMax(f64) } },
        .{ .ty = .float64, .cell = .{ .double = 0.1 } },
        .{ .ty = .string, .cell = .{ .text = "" }, .want = "CAST('' AS VARCHAR)" },
        .{ .ty = .string, .cell = .{ .text = "it's -- $1\\" } },
        .{ .ty = .string, .cell = .{ .text = long } },
        .{ .ty = .bool_, .cell = .{ .boolean = false }, .want = "CAST(FALSE AS BOOLEAN)" },
        .{ .ty = .date, .cell = .{ .int = -719_162 }, .want = "CAST('0001-01-01' AS DATE)" },
        .{ .ty = us, .cell = .{ .int = -1 }, .want = "CAST('1969-12-31 23:59:59.999999' AS TIMESTAMP)" },
        .{ .ty = .{ .timestamp = .{ .unit = 0, .utc = false } }, .cell = .{ .int = -1 }, .want = "CAST('1969-12-31 23:59:59.999000' AS TIMESTAMP_MS)" },
        .{ .ty = .{ .int = .i16 }, .cell = .null, .want = "CAST(NULL AS SMALLINT)" },
        .{ .ty = wide, .cell = .null, .want = "CAST(NULL AS DECIMAL(38,6))" },
    };
    for (cases) |case| {
        const text = (try spell(a, case.ty, case.cell)).?;
        if (case.want) |want| try testing.expectEqualStrings(want, text);
        if (case.cell == .double) {
            const back = try std.fmt.parseFloat(f64, text["CAST(".len..std.mem.indexOf(u8, text, " AS ").?]);
            try testing.expectEqual(@as(u64, @bitCast(case.cell.double)), @as(u64, @bitCast(back)));
        }
        if (case.cell == .text) {
            const quoted = text["CAST(".len .. text.len - " AS VARCHAR)".len];
            try testing.expectEqualStrings(case.cell.text, try std.mem.replaceOwned(u8, a, quoted[1 .. quoted.len - 1], "''", "'"));
        }
        // `5 -(SELECT -1.5)` must not become the comment `5 --1.5`. A message finds the text the parser prints.
        const sql = try std.fmt.allocPrint(a, "SELECT x AS y, 5 -({s}) AS v, ({s}) AS w FROM 't'", .{ text, text });
        var q = try sql_parser.parseSqlQuery(a, sql);
        defer q.deinit(a);
        try testing.expect(std.mem.indexOf(u8, q.select_str.?, text) != null);
    }
    const refused = [_]struct { ty: ColType, cell: Cell }{
        .{ .ty = .float64, .cell = .{ .double = std.math.nan(f64) } },
        .{ .ty = .float64, .cell = .{ .double = -std.math.inf(f64) } },
        .{ .ty = .float32, .cell = .null },
        .{ .ty = .string, .cell = .{ .text = "a\x00b" } },
        .{ .ty = .date, .cell = .{ .int = -719_163 } },
        .{ .ty = .{ .timestamp = .{ .unit = 1, .utc = true } }, .cell = .null },
        .{ .ty = .{ .timestamp = .{ .unit = 2, .utc = false } }, .cell = .null },
        .{ .ty = .{ .time = .{ .unit = 1, .utc = false } }, .cell = .null },
    };
    for (refused) |case| try testing.expect(try spell(a, case.ty, case.cell) == null);
}

test "a message shows each subquery, not the value that stands for it" {
    const before = written;
    defer written = before;
    written = &.{ "CAST(5 AS BIGINT)", "CAST('it''s' AS VARCHAR)" };
    var buf: [64]u8 = undefined;
    try testing.expectEqualStrings("x > (SELECT ...) AND s = (SELECT ...)", asWritten(&buf, "x > CAST(5 AS BIGINT) AND s = CAST('it''s' AS VARCHAR)"));
    try testing.expectEqualStrings("x > (SE", asWritten(buf[0..7], "x > CAST(5 AS BIGINT)"));
}
