//! Type-contract consistency check: a case outside the type contracts (tools/check/contracts) that asserts a verdict
//! over a contracted type must agree with the contract's row, so a branch that changes a verdict another branch's
//! cases rely on fails where they meet, whichever lands first.
//!
//! A case asserts a verdict when its SQL calls an aggregate or function the contract has a row for on a bare column of
//! that type (not as a window function). An answering case asserts "answers" for every such call. A refusing case
//! asserts its refusal only for its one such aggregate, and only with an error some row refuses with: a scalar
//! function's refusal can turn on its other arguments (a format string, a column of digits) or on the expression
//! around it, which no row pins. A case may also cite its row (`contract`) for a call the scan cannot see.

const std = @import("std");
const zpq = @import("zpq");

const metadata = zpq.core.parquet.metadata;
const schema = zpq.core.schema;

pub const Verdict = union(enum) {
    answers,
    refuses: []const u8,

    pub fn eql(a: Verdict, b: Verdict) bool {
        return switch (a) {
            .answers => b == .answers,
            .refuses => |k| b == .refuses and std.mem.eql(u8, k, b.refuses),
        };
    }
};

/// A call a case makes on a contracted column: its contract row, and whether the row is an aggregate's.
pub const Call = struct {
    id: []const u8,
    aggregate: bool,
    /// Whether it is in HAVING, which compares it with something. A refusal there may be about the comparison.
    compared: bool = false,
};

/// The rows of every contract file loaded, by row id (`contract:<type>:<name>`), and the error kinds they refuse with.
pub const Table = struct {
    rows: std.StringHashMap(Verdict),
    kinds: std.StringHashMap(void),
    /// A fixture's contracted columns by name, read once per path for the run.
    types: std.StringHashMap(std.StringHashMap([]const u8)),

    pub fn init(a: std.mem.Allocator) Table {
        return .{ .rows = .init(a), .kinds = .init(a), .types = .init(a) };
    }

    pub fn add(t: *Table, id: []const u8, v: Verdict) !void {
        try t.rows.put(id, v);
        if (v == .refuses) try t.kinds.put(v.refuses, {});
    }
};

/// The contract type of a leaf, with the suffix its rows carry (DECIMAL stored as FIXED_LEN_BYTE_ARRAY is `:flba`).
/// The TIMESTAMP_NS contract is of a UTC-adjusted column, as its fixture is: an unadjusted one answers calendar
/// functions the adjusted one refuses, and has no contract.
fn contractType(e: schema.SchemaElement) ?[2][]const u8 {
    const physical = e.type orelse return null;
    if (physical == .INT96) return .{ "int96", "" };
    if (e.effectiveLogicalType()) |lt| return switch (lt) {
        .DECIMAL => .{ "decimal", if (physical == .FIXED_LEN_BYTE_ARRAY) ":flba" else "" },
        .DATE => .{ "date", "" },
        .TIMESTAMP => |ts| if (ts.unit == .NANOS and ts.isAdjustedToUTC) .{ "timestamp_ns", "" } else null,
        else => null,
    };
    return if (physical == .DOUBLE) .{ "double", "" } else null;
}

fn footerTypes(a: std.mem.Allocator, io: std.Io, path: []const u8, out: *std.StringHashMap([]const u8)) !void {
    var file = std.Io.Dir.cwd().openFile(io, path, .{}) catch return;
    defer file.close(io);
    const size = file.length(io) catch return;
    if (size < 12) return;
    var tail: [8]u8 = undefined;
    if ((file.readPositionalAll(io, &tail, size - 8) catch return) != 8) return;
    if (!std.mem.eql(u8, tail[4..], "PAR1")) return;
    const len = std.mem.readInt(u32, tail[0..4], .little);
    if (len > size - 12) return;
    const footer = try a.alloc(u8, len);
    if ((file.readPositionalAll(io, footer, size - 8 - len) catch return) != len) return;
    var meta = metadata.openFooter(a, footer) catch return;
    var walk: schema.LeafIterator = undefined;
    var i: usize = 0;
    while (meta.leafAt(i, &walk)) |leaf| : (i += 1) {
        const ct = contractType(leaf.element.*) orelse continue;
        const name = leaf.element.name;
        if (out.contains(name)) continue;
        try out.put(try a.dupe(u8, name), try std.fmt.allocPrint(a, "{s}\x00{s}", .{ ct[0], ct[1] }));
    }
}

/// `<type>\x00<suffix>` of each contracted column of the Parquet file at `path`, or of every file a `*` in its name
/// matches, read from their footers alone; empty for files that are not Parquet or cannot be read.
pub fn columnTypes(t: *Table, a: std.mem.Allocator, io: std.Io, path: []const u8) !std.StringHashMap([]const u8) {
    if (t.types.get(path)) |m| return m;
    var out = std.StringHashMap([]const u8).init(a);
    if (std.mem.indexOfScalar(u8, path, '*')) |star| glob: {
        const dir_end = std.mem.lastIndexOfScalar(u8, path[0..star], '/') orelse break :glob;
        const prefix = path[dir_end + 1 .. star];
        const suffix = path[star + 1 ..];
        var dir = std.Io.Dir.cwd().openDir(io, path[0..dir_end], .{ .iterate = true }) catch break :glob;
        defer dir.close(io);
        var names: std.ArrayList([]const u8) = .empty;
        var it = dir.iterate();
        while (it.next(io) catch null) |e| {
            if (e.name.len >= prefix.len + suffix.len and std.mem.startsWith(u8, e.name, prefix) and
                std.mem.endsWith(u8, e.name, suffix)) try names.append(a, try a.dupe(u8, e.name));
        }
        std.mem.sort([]const u8, names.items, {}, struct {
            fn lt(_: void, x: []const u8, y: []const u8) bool {
                return std.mem.order(u8, x, y) == .lt;
            }
        }.lt);
        for (names.items) |n| try footerTypes(a, io, try std.fmt.allocPrint(a, "{s}/{s}", .{ path[0..dir_end], n }), &out);
    } else try footerTypes(a, io, path, &out);
    try t.types.put(try a.dupe(u8, path), out);
    return out;
}

fn indexOfIgnoreCase(haystack: []const u8, needle: []const u8) ?usize {
    if (needle.len > haystack.len) return null;
    for (0..haystack.len - needle.len + 1) |i| if (std.ascii.eqlIgnoreCase(haystack[i..][0..needle.len], needle)) return i;
    return null;
}

const Candidate = struct { name: []const u8, col: []const u8, aggregate: bool };

/// The contract rows a call to `func` with argument list `args` (the text inside its parentheses) could name, each with
/// the argument the row reads.
fn candidates(func: []const u8, args: []const u8, out: *[2]Candidate) []const Candidate {
    const aggregates = [_][2][]const u8{
        .{ "count", "count" },                 .{ "approx_count_distinct", "approx_count_distinct" },
        .{ "min", "min" },                     .{ "max", "max" },
        .{ "sum", "sum" },                     .{ "avg", "avg" },
        .{ "avg_state", "avg_state" },         .{ "var_samp", "var_samp" },
        .{ "var_pop", "var_pop" },             .{ "stddev_samp", "stddev" },
        .{ "stddev_pop", "stddev_pop" },       .{ "median", "median" },
        .{ "quantile_cont", "quantile_cont" }, .{ "string_agg", "string_agg" },
    };
    const scalars = [_][]const u8{ "strftime", "abs", "round", "sqrt" };
    const trim = " \t\n";
    var parts = std.mem.splitScalar(u8, args, ',');
    const first = std.mem.trim(u8, parts.next() orelse return out[0..0], trim);
    const second = if (parts.next()) |s| std.mem.trim(u8, s, trim) else "";
    if (std.ascii.eqlIgnoreCase(func, "count") and std.ascii.startsWithIgnoreCase(first, "distinct ")) {
        out[0] = .{ .name = "count_distinct", .col = std.mem.trim(u8, first["distinct ".len..], trim), .aggregate = true };
        return out[0..1];
    }
    if (std.ascii.eqlIgnoreCase(func, "arg_min") or std.ascii.eqlIgnoreCase(func, "arg_max")) {
        // `arg_min(x, by)` returns the column; `arg_min(v, x)` orders by it.
        const min = std.ascii.eqlIgnoreCase(func, "arg_min");
        out[0] = .{ .name = if (min) "arg_min_of" else "arg_max_of", .col = first, .aggregate = true };
        out[1] = .{ .name = if (min) "arg_min" else "arg_max", .col = second, .aggregate = true };
        return out[0..2];
    }
    for (aggregates) |s| if (std.ascii.eqlIgnoreCase(func, s[0])) {
        out[0] = .{ .name = s[1], .col = first, .aggregate = true };
        return out[0..1];
    };
    out[0] = if (std.ascii.eqlIgnoreCase(func, "date_trunc"))
        .{ .name = "date_trunc", .col = second, .aggregate = false }
    else if (std.ascii.eqlIgnoreCase(func, "cast")) cast: {
        const at = indexOfIgnoreCase(first, " as ") orelse return out[0..0];
        if (!std.ascii.eqlIgnoreCase(std.mem.trim(u8, first[at + 4 ..], trim), "date")) return out[0..0];
        break :cast .{ .name = "cast_date", .col = std.mem.trim(u8, first[0..at], trim), .aggregate = false };
    } else if (std.ascii.eqlIgnoreCase(func, "extract")) extract: {
        if (!std.ascii.startsWithIgnoreCase(first, "year ")) return out[0..0];
        const at = indexOfIgnoreCase(first, " from ") orelse return out[0..0];
        break :extract .{ .name = "extract_year", .col = std.mem.trim(u8, first[at + 6 ..], trim), .aggregate = false };
    } else for (scalars) |s| {
        if (std.ascii.eqlIgnoreCase(func, s)) break .{ .name = s, .col = first, .aggregate = false };
    } else return out[0..0];
    return out[0..1];
}

/// The calls `sql` makes on the contracted columns `types` names, each row once.
pub fn calls(a: std.mem.Allocator, sql: []const u8, types: std.StringHashMap([]const u8)) ![]const Call {
    var out: std.ArrayList(Call) = .empty;
    if (types.count() == 0) return out.items;
    const having = indexOfIgnoreCase(sql, " having ") orelse sql.len;
    var i: usize = 0;
    while (std.mem.indexOfScalarPos(u8, sql, i, '(')) |open| : (i = open + 1) {
        var start = open;
        while (start > 0 and (std.ascii.isAlphanumeric(sql[start - 1]) or sql[start - 1] == '_')) start -= 1;
        if (start == open) continue;
        // The argument list up to its own closing parenthesis; one with a nested call is not of a bare column.
        const close = std.mem.indexOfScalarPos(u8, sql, open + 1, ')') orelse break;
        const args = sql[open + 1 .. close];
        if (std.mem.indexOfScalar(u8, args, '(') != null) continue;
        // A window function's verdict is the window's, not the aggregate's.
        const after = std.mem.trimStart(u8, sql[close + 1 ..], " \t\n");
        if (std.ascii.startsWithIgnoreCase(after, "over")) continue;
        var buf: [2]Candidate = undefined;
        for (candidates(sql[start..open], args, &buf)) |c| {
            const tagged = types.get(std.mem.trim(u8, c.col, "\"")) orelse continue;
            const nul = std.mem.indexOfScalar(u8, tagged, 0).?;
            const id = try std.fmt.allocPrint(a, "contract:{s}:{s}{s}", .{ tagged[0..nul], c.name, tagged[nul + 1 ..] });
            for (out.items) |seen| {
                if (std.mem.eql(u8, seen.id, id)) break;
            } else try out.append(a, .{ .id = id, .aggregate = c.aggregate, .compared = open > having });
        }
    }
    return out.items;
}

/// Null when the verdict a case asserts (`asserted`, or none) agrees with every contract row its calls and its
/// citation name, else why not.
pub fn clash(a: std.mem.Allocator, t: *const Table, found: []const Call, cited: ?[]const u8, asserted: ?Verdict) !?[]const u8 {
    const v = asserted orelse return null;
    var check: std.ArrayList([]const u8) = .empty;
    if (cited) |row| {
        if (!t.rows.contains(row)) return try std.fmt.allocPrint(a, "cites {s}, which no contract holds", .{row});
        try check.append(a, row);
    }
    switch (v) {
        .answers => for (found) |c| try check.append(a, c.id),
        // A refusal with an error no row refuses with (a budget) is not a verdict.
        .refuses => |kind| if (t.kinds.contains(kind)) {
            var lone: ?Call = null;
            var n: usize = 0;
            for (found) |c| if (c.aggregate and t.rows.contains(c.id)) {
                n += 1;
                lone = c;
            };
            if (n == 1 and !lone.?.compared) try check.append(a, lone.?.id);
        },
    }
    for (check.items) |row| {
        const want = t.rows.get(row) orelse continue;
        if (want.eql(v)) continue;
        return try std.fmt.allocPrint(a, "asserts {s} for {s}, which the contract says {s}", .{
            describe(a, v), row, describe(a, want),
        });
    }
    return null;
}

fn describe(a: std.mem.Allocator, v: Verdict) []const u8 {
    return switch (v) {
        .answers => "answers",
        .refuses => |k| std.fmt.allocPrint(a, "refuses {s}", .{k}) catch "refuses",
    };
}

test "a case's bare calls over contracted columns name their rows, and a contradicted verdict is reported" {
    var state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    var types = std.StringHashMap([]const u8).init(a);
    try types.put("t", "int96\x00");
    try types.put("d", "decimal\x00:flba");
    const found = try calls(a, "SELECT count(DISTINCT t), sum(t + 1), date_trunc('day', t) AS k, avg(\"d\"), " ++
        "CAST(t AS DATE), min(s), sum(t) OVER (ORDER BY s), arg_min(t, s) FROM x GROUP BY k", types);
    const want = [_][]const u8{
        "contract:int96:count_distinct", "contract:int96:date_trunc", "contract:decimal:avg:flba",
        "contract:int96:cast_date",      "contract:int96:arg_min_of",
    };
    try std.testing.expectEqual(want.len, found.len);
    for (found, want) |c, w| try std.testing.expectEqualStrings(w, c.id);
    var t = Table.init(a);
    try t.add("contract:int96:var_samp", .{ .refuses = "TypeMismatch" });
    try t.add("contract:int96:sum", .{ .refuses = "TypeMismatch" });
    try t.add("contract:int96:median", .{ .refuses = "UnsupportedAggType" });
    try t.add("contract:int96:min", .answers);
    try t.add("contract:int96:strftime", .answers);
    const var_samp = &[_]Call{.{ .id = "contract:int96:var_samp", .aggregate = true }};
    try std.testing.expect(try clash(a, &t, var_samp, null, .{ .refuses = "TypeMismatch" }) == null);
    try std.testing.expectEqualStrings(
        "asserts refuses UnsupportedAggType for contract:int96:var_samp, which the contract says refuses TypeMismatch",
        (try clash(a, &t, var_samp, null, .{ .refuses = "UnsupportedAggType" })).?,
    );
    // A comparison in HAVING is refused for its own types, so that says nothing about the aggregate that it compares.
    const compared = try calls(a, "SELECT s FROM x GROUP BY s HAVING min(t) < max(s)", types);
    try std.testing.expectEqual(1, compared.len);
    try std.testing.expect(try clash(a, &t, compared, null, .{ .refuses = "TypeMismatch" }) == null);
    const shown = try calls(a, "SELECT s, min(t) FROM x GROUP BY s HAVING max(s) > 1", types);
    try std.testing.expect(try clash(a, &t, shown, null, .{ .refuses = "TypeMismatch" }) != null);
    // A budget refusal is no verdict; a scalar's refusal can turn on its other arguments; an answer covers every call.
    const min = &[_]Call{.{ .id = "contract:int96:min", .aggregate = true }};
    try std.testing.expect(try clash(a, &t, min, null, .{ .refuses = "ExceededMemoryBudget" }) == null);
    const fmt = &[_]Call{.{ .id = "contract:int96:strftime", .aggregate = false }};
    try std.testing.expect(try clash(a, &t, fmt, null, .{ .refuses = "TypeMismatch" }) == null);
    const two = &[_]Call{ min[0], .{ .id = "contract:int96:sum", .aggregate = true } };
    try std.testing.expect(try clash(a, &t, two, null, .answers) != null);
    try std.testing.expect(try clash(a, &t, &.{}, "contract:int96:sum", .answers) != null);
}
