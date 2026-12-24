//! Oracle verdicts: each compare mode checks one zpq output against DuckDB, or against PyArrow's strict read of a
//! file (tools/check/readback.py). Every mode returns null on a match and a one-line reason otherwise.

const std = @import("std");
const builtin = @import("builtin");
const compare = @import("compare.zig");
const oracle_mod = @import("oracle.zig");

const Val = compare.Val;
const Lane = compare.Lane;
const Allocator = std.mem.Allocator;

pub const Spec = struct {
    compare: []const u8,
    sql: ?[]const u8 = null,
    where: ?[]const u8 = null,
    mean: ?Mean = null,
    epoch: bool = false,
    pred: ?Pred = null,
    py_agg: ?[]const u8 = null,
    names: ?[]const []const u8 = null,
    types: ?[]const []const u8 = null,
    orders: ?[]const u8 = null,
    row_count: ?usize = null,
    schema: ?[]const []const u8 = null,
    duck_select: ?[]const u8 = null,
    /// `golden`, `golden_rows`: the file under tools/check/goldens holding the reviewed output.
    golden: ?[]const u8 = null,
    /// `summary`: the Parquet codec the summary must report (null for text answers).
    codec: ?[]const u8 = null,
    /// `summary`: membership filters (Bloom or dictionary) must have pruned a row group.
    pruned: bool = false,
    /// `summary`: bytes of the input were copied as they are, and `byte_copy` says how.
    byte_copy: bool = false,
    /// `summary`: the types found in the columns of a CSV file, in order (`csv.types`).
    csv_types: ?[]const []const u8 = null,
    /// `summary`: exactly this many row groups ruled out by statistics (`row_groups_pruned`).
    rg_pruned: ?usize = null,
    /// `summary`: exactly this many rows in the row groups that were read, over all inputs (`rows_scanned`).
    rows_scanned: ?usize = null,
    /// `bloom`: which chunks carry a filter. "dictionary": exactly the chunks with a dictionary page, plus `names`;
    /// "names": exactly `names`. Null: at least `names`, and some filter.
    bloom_on: ?[]const u8 = null,
    /// `plan`, `footer`: what the `--explain` JSON, or readback.py's view of the written file, must hold.
    holds: ?std.json.Value = null,
    /// DOUBLE sums with an explicit ordering contract (see README.md).
    double_sums: ?struct { key: []const u8, columns: []const []const u8, max_ulps: u32 } = null,
    /// In unordered goldens, check a DOUBLE average against the printed state's sum/count.
    state_means: []const struct { mean: []const u8, state: []const u8 } = &.{},
    /// Fragments a CLI point's stderr must contain (traces), whatever the mode.
    stderr_has: ?[]const []const u8 = null,
    /// Fast paths the query must have taken, by their `path_registry` names: each must be in the `paths` of the
    /// `--summary=json` line the CLI point printed, whatever the mode.
    took: ?[]const []const u8 = null,
    /// Fast paths the query must not have taken: none of these may be in the same `paths`. A case that forces a route
    /// and gives a shape the route declines asserts the decline with it, so a fallback is a result, not a missing mark.
    avoided: ?[]const []const u8 = null,
    /// The `--profile` trace the case writes (its `{out...}` file) records from 1 to this many scans (plan events).
    max_scans: ?usize = null,
    /// Statements DuckDB runs first (a view over the input), as part of the question.
    setup: ?[]const u8 = null,
    /// `pinned`: the expected rows, and why no rival reader is the oracle for them. With `sql`, the oracle's own
    /// answer where it is the reference (`pinnedByOracle`).
    rows: ?[]const std.json.Value = null,
    why: ?[]const u8 = null,
    /// `pinned` exact-reference policy for floating-point SUM/AVG aggregates (ruling 15781940):
    /// ordered declared column schema, optional float-aggregate tolerance policy, and optional off-clock
    /// observed engine schema (DuckDB logical DESCRIBE, Polars schema, or zpq Parquet/Arrow schema).
    column_types: ?[]const ColumnType = null,
    float_agg: ?FloatAggPolicy = null,
    observed_schema: ?[]const ColumnType = null,
    require_observed_schema: bool = false,
    /// `tied_rows`: the positions of the ORDER BY columns in the answer. A tie at the cut may pick other rows, never
    /// other ranks: when rows differ by position these columns must still match row by row.
    ranks: ?[]const usize = null,
    /// `answer`: the same query with its outer LIMIT removed, taken from DuckDB's parse tree. The mode never cuts
    /// `sql` to find a LIMIT.
    whole: ?[]const u8 = null,
    /// `answer`: the ORDER BY columns, in order. Absent means the query has no ORDER BY. An empty list is an error.
    /// A column that is not in the output fails as "order not checked".
    order: ?[]const SortCol = null,
    /// `answer`: two accepted pairs, and no others. DuckDB's column is DOUBLE and zpq wrote DECIMAL, or DuckDB's
    /// column is HUGEINT and zpq wrote BIGINT. The query column is cast to the written type, in `sql` and in
    /// `whole`, and then compared exactly. A value that does not fit the cast fails the check.
    accept: []const AcceptedDifference = &.{},
    /// `answer`: these columns are DOUBLE and may differ by `max_ulps`. A sort column stays in order without that slack.
    bound: ?DoubleBound = null,
    /// The answer comes from an engine that prints wide numbers as JSON strings (DuckDB's HUGEINT): a string in a
    /// numeric oracle column is read as that number. Never set for zpq, whose number output is pinned.
    text_numbers: bool = false,
    /// `conform`: the one decode status (`UnsupportedCodec`, ...) the file's failing columns report.
    decode_status: ?[]const u8 = null,
    /// `conform`: PyArrow cannot read the file (its error holds this), so only zpq's side is checked.
    py_refuses: ?[]const u8 = null,
};

pub const ColumnType = struct {
    name: []const u8,
    type: []const u8,
};

pub const SortCol = struct { column: []const u8, desc: bool = false };

pub const AcceptedDifference = struct {
    column: []const u8,
    duck: []const u8,
    written: []const u8,
    why: []const u8,
};

pub const DoubleBound = struct { columns: []const []const u8, max_ulps: u32 };

pub const FloatAggPolicy = struct {
    max_ulps: u32 = 4,
    /// Explicitly named FLOAT/DOUBLE SUM/AVG aggregate columns eligible for the ULP bound.
    columns: []const []const u8,
    /// Exact rational strings per row for each column in `columns` (parallel to `spec.rows`).
    exact_rows: []const std.json.Value,
    /// Optional top-N cutoff policy permitting near-tie substitution only at the top-N boundary.
    top_n: ?TopNCutoff = null,
};

pub const TopNCutoff = struct {
    key_column: []const u8,
    value_column: []const u8,
    descending: bool = true,
    secondary_key_asc: bool = false,
    peers: []const TopNPeer,
};

pub const TopNPeer = struct {
    row: std.json.Value,
    exact: std.json.Value,
};

pub const Mean = struct { scale: u16, sum: ?[]const u8 = null, count: ?[]const u8 = null, alias: ?[]const u8 = null };
pub const Pred = struct { col: []const u8, op: []const u8, value: []const u8 };

pub const Inputs = struct {
    arena: Allocator,
    io: std.Io,
    gpa: Allocator,
    oracle: *oracle_mod.Oracle,
    python: []const u8,
    work: []const u8 = "zig-out",
    fixture: []const u8,
    /// zpq's output: JSON or JSONL text, or a written Parquet file.
    text: []const u8 = "",
    path: []const u8 = "",
    /// Columns the case projects (copy cases).
    columns: ?[]const []const u8 = null,
    select: bool = false,
    setup: []const u8 = "",
    /// A CLI point's stderr (summaries, profiles).
    stderr: []const u8 = "",
    /// Rewrite goldens instead of comparing with them (`--bless`); `blessed` counts them.
    bless: bool = false,
    blessed: ?*usize = null,
};

const Reason = ?[]const u8;

fn fail(in: Inputs, comptime fmt: []const u8, args: anytype) Reason {
    const text = std.fmt.allocPrint(in.arena, fmt, args) catch "out of memory";
    return text[0..@min(text.len, 400)];
}

pub fn run(in_raw: Inputs, spec: Spec) !Reason {
    var in = in_raw;
    if (spec.double_sums != null and
        !std.mem.eql(u8, spec.compare, "golden_rows") and
        !std.mem.eql(u8, spec.compare, "tied_rows")) return error.UnexpectedSumBound;
    if (spec.setup) |setup| in.setup = setup;
    if (spec.stderr_has) |fragments| for (fragments) |f| {
        if (std.mem.indexOf(u8, in.stderr, f) == null) return fail(in, "stderr lacks {s}", .{f});
    };
    if (spec.took) |want| if (try missingPath(in, want)) |why| return why;
    if (spec.avoided) |avoid| if (try takenPath(in, avoid)) |why| return why;
    if (spec.max_scans) |most| {
        const trace = std.Io.Dir.cwd().readFileAlloc(in.io, in.path, in.arena, .limited(64 << 20)) catch
            return fail(in, "no profile trace", .{});
        const events = (try compare.parse(in.arena, trace)).object.get("traceEvents").?.array.items;
        var scans: usize = 0;
        for (events) |e| if (e.object.get("name")) |n| {
            scans += @intFromBool(n == .string and std.mem.eql(u8, n.string, "plan"));
        };
        if (scans == 0 or scans > most) return fail(in, "{d} scans, want 1 to {d}", .{ scans, most });
    }
    const m = spec.compare;
    const modes = .{
        .{ "agg", modeAgg },
        .{ "group", modeGroup },
        .{ "ordered", modeOrdered },
        .{ "usame", modeUsame },
        .{ "dense", modeDense },
        .{ "except", modeExcept },
        .{ "parquet", modeParquet },
        .{ "product", modeProduct },
        .{ "stats_rows", modeStatsRows },
        .{ "stats_agg", modeStatsAgg },
        .{ "stats_select", modeStatsSelect },
        .{ "orders", modeOrders },
        .{ "wire", modeWire },
        .{ "names", modeNames },
        .{ "order", modeOrder },
        .{ "select_order", modeSelectOrder },
        .{ "avg_exact", modeAvgExact },
        .{ "levels", modeLevels },
        .{ "typed", modeTyped },
        .{ "decimal", modeTyped },
        .{ "sliced_write", modeSlicedWrite },
        .{ "sliced_print", modeSlicedPrint },
        .{ "row_count", modeRowCount },
        .{ "corpus", modeCorpus },
        .{ "corpus_arrow", modeCorpusArrow },
        .{ "pinned", modePinned },
        .{ "tied_rows", modeTiedRows },
        .{ "golden", modeGolden },
        .{ "golden_rows", modeGoldenRows },
        .{ "readers_agree", modeReadersAgree },
        .{ "written_as", modeWrittenAs },
        .{ "written_hash", modeWrittenHash },
        .{ "json_parses", modeJsonParses },
        .{ "summary", modeSummary },
        .{ "stderr_types", modeStderrTypes },
        .{ "explain_only", modeExplainOnly },
        .{ "bloom", modeBloom },
        .{ "exact_ordered", modeDense },
        .{ "plan", modePlan },
        .{ "written_sql", modeWrittenSql },
        .{ "answer", modeAnswer },
        .{ "conform", modeConform },
        .{ "footer", modeFooter },
        .{ "page_index", modePageIndex },
    };
    inline for (modes) |entry| {
        if (std.mem.eql(u8, m, entry[0])) return entry[1](in, spec);
    }
    if (std.mem.startsWith(u8, m, "wire:")) return modeWire(in, spec);
    return error.BadCompareMode;
}

// ---- inputs

pub const Table = struct {
    names: []const []const u8,
    types: []const []const u8,
    lanes: []Lane,
    rows: [][]Val,
};

fn fill(in: Inputs, sql: []const u8) ![]const u8 {
    var out: std.ArrayList(u8) = .empty;
    var rest = sql;
    while (std.mem.indexOf(u8, rest, "{path}")) |at| {
        try out.appendSlice(in.arena, rest[0..at]);
        try out.appendSlice(in.arena, in.fixture);
        rest = rest[at + "{path}".len ..];
    }
    try out.appendSlice(in.arena, rest);
    return out.items;
}

/// The oracle's rows for `sql`, coerced by the declared types. A refusal is an error the caller reports.
fn duck(in: Inputs, sql: []const u8) !Table {
    const ans = try in.oracle.askAfter(in.arena, in.setup, sql);
    if (ans.refused) |why| {
        last_refusal = why;
        return error.OracleRefused;
    }
    const lanes = try in.arena.alloc(Lane, ans.types.len);
    for (ans.types, 0..) |t, i| lanes[i] = compare.laneOf(t);
    const rows = try in.arena.alloc([]Val, ans.rows.len);
    for (ans.rows, 0..) |row, r| {
        rows[r] = try in.arena.alloc(Val, ans.names.len);
        for (ans.names, ans.types, 0..) |name, t, c| rows[r][c] = try compare.fromOracle(row.get(name) orelse .null, t);
    }
    return .{ .names = ans.names, .types = ans.types, .lanes = lanes, .rows = rows };
}

pub threadlocal var last_refusal: []const u8 = "";

fn oracleSql(in: Inputs, spec: Spec) ![]const u8 {
    return fill(in, spec.sql orelse return error.MissingOracleSql);
}

/// zpq's JSON as a list of objects (a lone object is one row), or JSONL lines.
fn zpqRows(in: Inputs) ![]std.json.ObjectMap {
    const text = std.mem.trim(u8, in.text, " \t\r\n");
    var out: std.ArrayList(std.json.ObjectMap) = .empty;
    if (text.len == 0) return out.items;
    if (text[0] == '[' or (text[0] == '{' and std.mem.indexOfScalar(u8, text, '\n') == null)) {
        const v = try compare.parse(in.arena, text);
        switch (v) {
            .array => |xs| for (xs.items) |x| {
                if (x != .object) return error.BadZpqJson;
                try out.append(in.arena, x.object);
            },
            .object => |o| try out.append(in.arena, o),
            else => return error.BadZpqJson,
        }
        return out.items;
    }
    var it = std.mem.splitScalar(u8, text, '\n');
    while (it.next()) |line| {
        if (std.mem.trim(u8, line, " \t\r").len == 0) continue;
        const parsed = try compare.parse(in.arena, line);
        if (parsed != .object) return error.BadZpqJson;
        try out.append(in.arena, parsed.object);
    }
    return out.items;
}

/// A row with each avg_state {"sum","count"} pair split into name__sum and name__count, in order.
fn splitState(arena: Allocator, row: std.json.ObjectMap) !std.json.ObjectMap {
    var out: std.json.ObjectMap = .empty;
    var it = row.iterator();
    while (it.next()) |e| {
        const v = e.value_ptr.*;
        if (v == .object and v.object.count() == 2 and v.object.contains("sum") and v.object.contains("count")) {
            try out.put(arena, try std.fmt.allocPrint(arena, "{s}__sum", .{e.key_ptr.*}), v.object.get("sum").?);
            try out.put(arena, try std.fmt.allocPrint(arena, "{s}__count", .{e.key_ptr.*}), v.object.get("count").?);
        } else try out.put(arena, e.key_ptr.*, v);
    }
    return out;
}

fn laneAt(lanes: []const Lane, i: usize) Lane {
    return if (i < lanes.len) lanes[i] else .plain;
}

fn zpqValues(in: Inputs, row: std.json.ObjectMap, lanes: []const Lane) ![]Val {
    const out = try in.arena.alloc(Val, row.count());
    for (row.values(), 0..) |v, i| out[i] = try compare.fromZpq(v, laneAt(lanes, i));
    return out;
}

/// zpq's row values under the oracle's columns. zpq prints a non-finite float as the string "NaN", "Infinity" or
/// "-Infinity" (docs/output-format.md): in a float column (`types`) that string is the value, elsewhere it is text.
fn zpqByName(
    in: Inputs,
    row: std.json.ObjectMap,
    names: []const []const u8,
    lanes: []const Lane,
    types: ?[]const []const u8,
) !?[]Val {
    const out = try in.arena.alloc(Val, names.len);
    for (names, 0..) |n, i| {
        const v = row.get(n) orelse return null;
        const float_column = if (types) |ts| compare.isFloatType(ts[i]) else false;
        out[i] = if (float_column and v == .string) try compare.fromOracle(v, types.?[i]) else try compare.fromZpq(
            v,
            laneAt(lanes, i),
        );
    }
    return out;
}

/// PyArrow's strict read of a file, with `filters` pushed down for counts.
pub const Readback = struct {
    names: []const []const u8,
    types: []const []const u8,
    rows: []const std.json.Value,
    row_groups: []const std.json.Value,
    column_orders: std.json.Value,
    pushed: []const std.json.Value,
};

pub fn readback(in: Inputs, path: []const u8, filters: []const []const u8) !Readback {
    var argv: std.ArrayList([]const u8) = .empty;
    try argv.appendSlice(in.arena, &.{ in.python, "tools/check/readback.py", path });
    for (filters) |f| try argv.append(in.arena, f);
    const out = try oracle_mod.capture(in.gpa, in.io, argv.items);
    defer in.gpa.free(out.stderr);
    if (out.code != 0) {
        in.gpa.free(out.stdout);
        last_refusal = try in.arena.dupe(u8, std.mem.trim(u8, out.stderr, " \t\r\n"));
        return error.PyarrowRejected;
    }
    const text = try in.arena.dupe(u8, out.stdout);
    in.gpa.free(out.stdout);
    const v = (try compare.parse(in.arena, text)).object;
    return .{
        .names = try strings(in.arena, v.get("names").?),
        .types = try strings(in.arena, v.get("types").?),
        .rows = v.get("rows").?.array.items,
        .row_groups = v.get("row_groups").?.array.items,
        .column_orders = v.get("column_orders").?,
        .pushed = v.get("pushed").?.array.items,
    };
}

fn strings(arena: Allocator, v: std.json.Value) ![]const []const u8 {
    const out = try arena.alloc([]const u8, v.array.items.len);
    for (v.array.items, 0..) |x, i| out[i] = x.string;
    return out;
}

/// A PyArrow cell as the policy sees it. Tagged types stay distinct from the oracle's text unless `plain` says how
/// a mode prints them (hex bytes, ISO temporals).
fn fromArrow(arena: Allocator, v: std.json.Value, plain: bool) !Val {
    switch (v) {
        .object => |o| if (o.count() == 1) {
            var it = o.iterator();
            const e = it.next().?;
            const k = e.key_ptr.*;
            if (k.len > 0 and k[0] == '$') {
                const s = e.value_ptr.string;
                if (std.mem.eql(u8, k, "$dec")) return compare.exactNumber(s);
                if (std.mem.eql(u8, k, "$float")) return compare.fromFloat(try nonFinite(s));
                if (plain) return .{ .text = s };
                return .{ .text = try std.fmt.allocPrint(arena, "\x00{s}:{s}", .{ k, s }) };
            }
        },
        else => {},
    }
    return switch (v) {
        .null => .null,
        .bool => |b| .{ .boolean = b },
        .number_string => |s| if (std.mem.indexOfAny(u8, s, ".eE") != null)
            compare.fromFloat(try std.fmt.parseFloat(f64, s))
        else
            .{ .int = try std.fmt.parseInt(compare.Big, s, 10) },
        .string => |s| .{ .text = s },
        else => .{ .nested = v },
    };
}

/// Binary cells as the text their bytes spell, other cells as `fromArrow` reads them.
fn utf8Arrow(arena: Allocator, v: std.json.Value) !Val {
    if (v == .object and v.object.count() == 1) if (v.object.get("$bytes")) |hex| {
        const bytes = try arena.alloc(u8, hex.string.len / 2);
        _ = try std.fmt.hexToBytes(bytes, hex.string);
        return .{ .text = bytes };
    };
    return fromArrow(arena, v, false);
}

fn arrowRows(in: Inputs, rb: Readback, names: []const []const u8, plain: bool) !?[][]Val {
    var index = try in.arena.alloc(usize, names.len);
    for (names, 0..) |n, i| index[i] = indexOf(rb.names, n) orelse return null;
    const rows = try in.arena.alloc([]Val, rb.rows.len);
    for (rb.rows, 0..) |row, r| {
        rows[r] = try in.arena.alloc(Val, names.len);
        for (index, 0..) |c, i| rows[r][i] = try fromArrow(in.arena, row.array.items[c], plain);
    }
    return rows;
}

fn indexOf(names: []const []const u8, name: []const u8) ?usize {
    for (names, 0..) |n, i| if (std.mem.eql(u8, n, name)) return i;
    return null;
}

// ---- answer modes

fn applyMean(in: Inputs, t: *Table, mean: ?Mean) !void {
    const m = mean orelse return;
    if (m.alias) |alias| {
        const si = indexOf(t.names, m.sum.?) orelse return error.MissingMeanColumn;
        const ci = indexOf(t.names, m.count.?) orelse return error.MissingMeanColumn;
        const mi = indexOf(t.names, alias) orelse return error.MissingMeanColumn;
        t.lanes[mi] = .exact;
        for (t.rows) |row| row[mi] = try compare.decimalMean(row[si], row[ci], m.scale);
        return;
    }
    // Scalar form: the select starts with the sum and the count the mean is taken from.
    for (t.rows, 0..) |row, r| {
        const out = try in.arena.alloc(Val, row.len - 1);
        out[0] = try compare.decimalMean(row[0], row[1], m.scale);
        @memcpy(out[1..], row[2..]);
        t.rows[r] = out;
    }
    t.names = t.names[1..];
    const lanes = try in.arena.alloc(Lane, t.lanes.len - 1);
    lanes[0] = .exact;
    @memcpy(lanes[1..], t.lanes[2..]);
    t.lanes = lanes;
}

fn oracleTable(in: Inputs, spec: Spec) !Table {
    var t = try duck(in, try oracleSql(in, spec));
    try applyMean(in, &t, spec.mean);
    return t;
}

fn modeAgg(in: Inputs, spec: Spec) !Reason {
    const z = try zpqRows(in);
    if (z.len != 1) return fail(in, "zpq rows {d}", .{z.len});
    const t = try oracleTable(in, spec);
    if (t.rows.len != 1) return fail(in, "duck rows {d}", .{t.rows.len});
    const got = try zpqValues(in, try splitState(in.arena, z[0]), t.lanes);
    const want = t.rows[0];
    if (got.len != want.len) return fail(in, "zpq {d} values, duck {d}", .{ got.len, want.len });
    for (got, want) |g, w| if (!compare.same(g, w)) return fail(in, "zpq={s} duck={s}", .{
        compare.show(in.arena, g),
        compare.show(in.arena, w),
    });
    return null;
}

fn modeGroup(in: Inputs, spec: Spec) !Reason {
    const z = try zpqRows(in);
    const t = try oracleTable(in, spec);
    const got = try in.arena.alloc([]const Val, z.len);
    for (z, 0..) |row, i| got[i] = (try zpqByName(in, try splitState(in.arena, row), t.names, t.lanes, t.types)) orelse
        return fail(in, "zpq row lacks a column of {s}", .{t.names[0]});
    return compare.sameMultiset(in.arena, got, t.rows);
}

fn modeOrdered(in: Inputs, spec: Spec) !Reason {
    const t = try oracleTable(in, spec);
    var got: []const []const Val = undefined;
    if (in.path.len != 0) {
        var written = try duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM '{s}'", .{in.path}));
        got = written.rows;
        _ = &written;
    } else {
        const z = try zpqRows(in);
        const rows = try in.arena.alloc([]const Val, z.len);
        for (z, 0..) |row, i| rows[i] = try zpqValues(in, row, t.lanes);
        got = rows;
    }
    if (spec.epoch) for (t.rows) |row| for (row, 0..) |*v, i| {
        v.* = try toEpoch(v.*, t.types[i]);
    };
    return compare.sameOrdered(in.arena, got, t.rows);
}

/// JSONL prints a DATE as days and a TIMESTAMP as milliseconds, both since 1970-01-01.
fn toEpoch(v: Val, type_name: []const u8) !Val {
    if (v != .text) return v;
    const s = v.text;
    if (std.ascii.startsWithIgnoreCase(type_name, "TIMESTAMP")) {
        const days = try epochDays(s[0..10]);
        const h = try std.fmt.parseInt(i64, s[11..13], 10);
        const mi = try std.fmt.parseInt(i64, s[14..16], 10);
        const sec = try std.fmt.parseInt(i64, s[17..19], 10);
        var micros: i64 = 0;
        if (s.len > 20 and s[19] == '.') {
            var frac: [6]u8 = @splat('0');
            const digits = s[20..@min(s.len, 26)];
            @memcpy(frac[0..digits.len], digits);
            micros = try std.fmt.parseInt(i64, &frac, 10);
        }
        const total_us = ((days * 86400 + h * 3600 + mi * 60 + sec) * 1_000_000) + micros;
        return .{ .int = @divFloor(total_us, 1000) };
    }
    if (std.ascii.startsWithIgnoreCase(type_name, "DATE")) return .{ .int = try epochDays(s[0..10]) };
    return v;
}

fn epochDays(s: []const u8) !i64 {
    const y = try std.fmt.parseInt(i64, s[0..4], 10);
    const m = try std.fmt.parseInt(i64, s[5..7], 10);
    const d = try std.fmt.parseInt(i64, s[8..10], 10);
    // days_from_civil (Howard Hinnant)
    const yy = if (m <= 2) y - 1 else y;
    const era = @divFloor(yy, 400);
    const yoe = yy - era * 400;
    const mp = @mod(m + 9, 12);
    const doy = @divFloor(153 * mp + 2, 5) + d - 1;
    const doe = yoe * 365 + @divFloor(yoe, 4) - @divFloor(yoe, 100) + doy;
    return era * 146097 + doe - 719468;
}

fn modeUsame(in: Inputs, spec: Spec) !Reason {
    const z = try zpqRows(in);
    const t = try oracleTable(in, spec);
    const got = try in.arena.alloc([]const Val, z.len);
    for (z, 0..) |row, i| got[i] = (try zpqByName(in, row, t.names, t.lanes, t.types)) orelse
        return fail(in, "zpq row lacks an oracle column", .{});
    return compare.sameMultiset(in.arena, got, t.rows);
}

fn exactMultiset(in: Inputs, got: []const []const Val, want: []const []const Val, ordered: bool) !Reason {
    return compare.exactRows(in.arena, got, want, ordered);
}

fn rawZpq(_: Inputs, v: std.json.Value) !Val {
    return compare.fromZpq(v, .exact);
}

fn modeDense(in: Inputs, spec: Spec) !Reason {
    const z = try zpqRows(in);
    const t = try duck(in, try oracleSql(in, spec));
    const got = try in.arena.alloc([]const Val, z.len);
    for (z, 0..) |row, i| {
        const vals = try in.arena.alloc(Val, t.names.len);
        // zpq's JSON read by the oracle's column types: a DOUBLE is its binary value, a DECIMAL its digits.
        for (t.names, t.types, 0..) |n, ty, c| {
            const v = row.get(n) orelse return fail(in, "zpq lacks {s}", .{n});
            vals[c] = compare.fromOracle(v, ty) catch return fail(in, "zpq {s} is not a {s}", .{ n, ty });
        }
        got[i] = vals;
    }
    return exactMultiset(in, got, t.rows, std.mem.eql(u8, spec.compare, "exact_ordered"));
}

fn modeExcept(in: Inputs, spec: Spec) !Reason {
    const rb = readback(in, in.path, &.{}) catch |err| return refusedReason(in, err);
    var want_names: std.ArrayList(u8) = .empty;
    if (in.select) try want_names.appendSlice(in.arena, "x") else for (spec.schema orelse &.{}) |name| {
        if (in.columns) |cols| if (indexOf(cols, name) == null) continue;
        if (want_names.items.len != 0) try want_names.append(in.arena, ',');
        try want_names.appendSlice(in.arena, name);
    }
    const got_names = try std.mem.join(in.arena, ",", rb.names);
    if (!std.mem.eql(u8, got_names, want_names.items)) return fail(in, "column order got {s} want {s}", .{
        got_names,
        want_names.items,
    });
    var cols: std.ArrayList(u8) = .empty;
    if (in.select) try cols.appendSlice(in.arena, "x") else if (in.columns) |wanted| {
        for (wanted, 0..) |name, i| {
            if (i != 0) try cols.appendSlice(in.arena, ", ");
            try cols.print(in.arena, "\"{s}\"", .{name});
        }
    } else try cols.appendSlice(in.arena, "*");
    const where = if (spec.where) |w| try std.fmt.allocPrint(in.arena, " WHERE {s}", .{w}) else "";
    const oracle = try std.fmt.allocPrint(in.arena, "SELECT {s} FROM '{s}'{s}", .{ spec.duck_select orelse
        cols.items, in.fixture, where });
    const written = try std.fmt.allocPrint(in.arena, "SELECT {s} FROM '{s}'", .{ cols.items, in.path });
    const diff =
        try std.fmt.allocPrint(
            in.arena,
            "SELECT count(*) AS n FROM (({s} EXCEPT ALL {s}) UNION ALL ({s} EXCEPT ALL {s}))",
            .{ written, oracle, oracle, written },
        );
    const t = duck(in, diff) catch |err| return refusedReason(in, err);
    if (t.rows.len != 1 or t.rows[0][0] != .int or
        t.rows[0][0].int != 0) return fail(in, "row mismatch count {s}", .{compare.show(in.arena, t.rows[0][0])});
    return null;
}

fn refusedReason(in: Inputs, err: anyerror) !Reason {
    if (err == error.OracleRefused or err == error.PyarrowRejected) return fail(in, "{s}", .{last_refusal});
    return err;
}

fn modeParquet(in: Inputs, _: Spec) !Reason {
    const z = try zpqRows(in);
    const rb = readback(in, in.path, &.{}) catch |err| return refusedReason(in, err);
    var exact = try in.arena.alloc(Lane, rb.types.len);
    for (rb.types, 0..) |t, i| exact[i] = compare.laneOf(t);
    if (z.len != 0) {
        const want_cols = (try splitState(in.arena, z[0])).keys();
        if (!std.mem.eql(u8, try std.mem.join(in.arena, ",", rb.names), try std.mem.join(in.arena, ",", want_cols)))
            return fail(in, "columns {s} want {s}", .{ try std.mem.join(in.arena, ",", rb.names), try std.mem.join(
                in.arena,
                ",",
                want_cols,
            ) });
    }
    const want = try in.arena.alloc([]const Val, z.len);
    for (z, 0..) |row, i| want[i] = try zpqValues(in, try splitState(in.arena, row), exact);
    const got = try in.arena.alloc([]const Val, rb.rows.len);
    for (rb.rows, 0..) |row, r| {
        const vals = try in.arena.alloc(Val, row.array.items.len);
        for (row.array.items, 0..) |v, c| vals[c] = try utf8Arrow(in.arena, v);
        got[r] = vals;
    }
    return compare.sameOrdered(in.arena, got, want);
}

fn modeProduct(in: Inputs, _: Spec) !Reason {
    const truth = try zpqRows(in);
    const rb = readback(in, in.path, &.{}) catch |err| return refusedReason(in, err);
    const names: []const []const u8 = if (truth.len != 0) truth[0].keys() else rb.names;
    const got_names = try std.mem.join(in.arena, ",", rb.names);
    if (!std.mem.eql(u8, got_names, try std.mem.join(in.arena, ",", names))) return fail(
        in,
        "product parquet columns={s}",
        .{got_names},
    );
    const want = try in.arena.alloc([]const Val, truth.len);
    for (truth, 0..) |row, i| {
        const vals = try in.arena.alloc(Val, names.len);
        for (names, 0..) |n, c| vals[c] = try rawZpq(in, row.get(n).?);
        want[i] = vals;
    }
    const got = (try arrowRows(in, rb, names, false)).?;
    if (try exactMultiset(in, got, want, true)) |why| return fail(in, "product parquet: {s}", .{why});
    const back = duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM '{s}'", .{in.path})) catch |err|
        return refusedReason(in, err);
    if (try exactMultiset(in, back.rows, want, true)) |why| return fail(in, "product readback: {s}", .{why});
    return null;
}

// ---- statistics modes (synthetic files whose statistics lie; decoded rows are the truth there)

fn predHolds(in: Inputs, v: Val, p: Pred) !bool {
    if (std.mem.eql(u8, p.op, "lt_bytes")) {
        if (v != .text) return false;
        return std.mem.order(u8, v.text, p.value) == .lt;
    }
    const eq = switch (v) {
        .null => false,
        .dec => |d| blk: {
            const want = try compare.exactNumber(p.value);
            break :blk want == .dec and want.dec.unscaled == d.unscaled and want.dec.scale == d.scale;
        },
        .boolean => |b| b == std.mem.eql(u8, p.value, "true"),
        .int => |n| blk: {
            const want = compare.exactNumber(p.value) catch break :blk false;
            break :blk want == .int and want.int == n;
        },
        .float => |f| f == try std.fmt.parseFloat(f64, p.value),
        .text => |s| std.mem.eql(u8, s, p.value),
        .nested, .special => false,
    };
    _ = in;
    if (std.mem.eql(u8, p.op, "eq")) return eq;
    if (std.mem.eql(u8, p.op, "ne")) return !eq;
    return error.BadPredicate;
}

/// The fixture's rows PyArrow decodes, without statistics, kept by the case's predicate.
const Truth = struct { names: []const []const u8, rows: []const []const Val, lanes: []const Lane };

fn truthRows(in: Inputs, spec: Spec) !Truth {
    if (spec.pred) |p| {
        const rb = try readback(in, in.fixture, &.{});
        const all = (try arrowRows(in, rb, rb.names, false)).?;
        const col = indexOf(rb.names, p.col) orelse return error.MissingPredColumn;
        var kept: std.ArrayList([]const Val) = .empty;
        for (all) |r| if (try predHolds(in, r[col], p)) try kept.append(in.arena, r);
        const t = try duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM '{s}'", .{in.fixture}));
        return .{ .names = rb.names, .rows = kept.items, .lanes = t.lanes };
    }
    const where = if (spec.where) |w| try std.fmt.allocPrint(in.arena, " WHERE {s}", .{w}) else "";
    const t = try duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM '{s}'{s}", .{ in.fixture, where }));
    return .{ .names = t.names, .rows = t.rows, .lanes = t.lanes };
}

fn modeStatsRows(in: Inputs, spec: Spec) !Reason {
    const truth = truthRows(in, spec) catch |err| return refusedReason(in, err);
    var got: []const []const Val = undefined;
    if (in.path.len != 0) {
        const rb = readback(in, in.path, &.{}) catch |err| return refusedReason(in, err);
        got = (try arrowRows(in, rb, truth.names, false)) orelse return fail(in, "written file lacks a column", .{});
    } else {
        const z = try zpqRows(in);
        const rows = try in.arena.alloc([]const Val, z.len);
        for (z, 0..) |row, i| rows[i] = (try zpqByName(in, row, truth.names, truth.lanes, null)) orelse
            return fail(in, "zpq row lacks a column", .{});
        got = rows;
    }
    return compare.sameMultiset(in.arena, got, truth.rows);
}

fn modeStatsAgg(in: Inputs, spec: Spec) !Reason {
    const select = spec.sql orelse return error.MissingOracleSql;
    const described =
        duck(in, try std.fmt.allocPrint(in.arena, "SELECT {s} FROM '{s}' LIMIT 0", .{ select, in.fixture })) catch |err|
            return refusedReason(in, err);
    var lanes = described.lanes;
    var want: []const Val = undefined;
    if (spec.py_agg) |name| {
        const truth = try truthRows(in, spec);
        want = try pyAggregate(in, name, truth.names, truth.rows);
    } else {
        const where = if (spec.where) |w| try std.fmt.allocPrint(in.arena, " WHERE {s}", .{w}) else "";
        const t =
            duck(
                in,
                try std.fmt.allocPrint(in.arena, "SELECT {s} FROM '{s}'{s}", .{ select, in.fixture, where }),
            ) catch |err|
                return refusedReason(in, err);
        if (t.rows.len != 1) return fail(in, "duck rows {d}", .{t.rows.len});
        want = t.rows[0];
        lanes = t.lanes;
    }
    const z = try zpqRows(in);
    if (z.len != 1) return fail(in, "zpq rows {d}", .{z.len});
    const got = try zpqValues(in, try splitState(in.arena, z[0]), lanes);
    if (got.len != want.len) return fail(in, "zpq {d} values, truth {d}", .{ got.len, want.len });
    for (got, want) |g, w| if (!compare.same(g, w)) return fail(in, "zpq={s} truth={s}", .{
        compare.show(in.arena, g),
        compare.show(in.arena, w),
    });
    return null;
}

fn pyAggregate(in: Inputs, name: []const u8, names: []const []const u8, rows: []const []const Val) ![]const Val {
    const col = struct {
        fn of(ns: []const []const u8, n: []const u8) !usize {
            return indexOf(ns, n) orelse error.MissingColumn;
        }
    }.of;
    const count: Val = .{ .int = @intCast(rows.len) };
    var sum_i: Val = .null;
    if (rows.len != 0) {
        const i = try col(names, "i");
        var s: compare.Big = 0;
        for (rows) |r| s += r[i].int;
        sum_i = .{ .int = s };
    }
    if (std.mem.eql(u8, name, "nan")) return try in.arena.dupe(Val, &.{ count, sum_i });
    if (std.mem.eql(u8, name, "deprecated")) {
        const dec = try col(names, "dec");
        const u = try col(names, "u");
        return try in.arena.dupe(Val, &.{
            count,
            sum_i,
            try extreme(rows, dec, .lt),
            try extreme(rows, dec, .gt),
            try extreme(rows, u, .gt),
        });
    }
    if (std.mem.eql(u8, name, "column_order")) {
        return try in.arena.dupe(Val, &.{ count, sum_i, try extreme(rows, try col(names, "s"), .lt) });
    }
    return error.BadPyAgg;
}

fn extreme(rows: []const []const Val, c: usize, want: std.math.Order) !Val {
    var best: Val = .null;
    for (rows) |r| {
        const v = r[c];
        if (v == .null) return error.NullInExtreme;
        if (best == .null or order(v, best) == want) best = v;
    }
    return best;
}

fn order(a: Val, b: Val) std.math.Order {
    if (a == .text and b == .text) return std.mem.order(u8, a.text, b.text);
    const x = toExact(a);
    const y = toExact(b);
    const s = @max(x.scale, y.scale);
    return std.math.order(x.unscaled * pow10(s - x.scale), y.unscaled * pow10(s - y.scale));
}

fn toExact(v: Val) compare.Dec {
    return switch (v) {
        .int => |n| .{ .unscaled = n, .scale = 0 },
        .dec => |d| d,
        else => .{ .unscaled = 0, .scale = 0 },
    };
}

fn pow10(n: u16) compare.Big {
    var x: compare.Big = 1;
    for (0..n) |_| x *= 10;
    return x;
}

fn modeStatsSelect(in: Inputs, spec: Spec) !Reason {
    const where = if (spec.where) |w| try std.fmt.allocPrint(in.arena, " WHERE {s}", .{w}) else "";
    const t =
        duck(
            in,
            try std.fmt.allocPrint(in.arena, "SELECT {s} FROM '{s}'{s}", .{ spec.sql.?, in.fixture, where }),
        ) catch |err|
            return refusedReason(in, err);
    var got: []const []const Val = undefined;
    if (in.path.len != 0) {
        const rb = readback(in, in.path, &.{}) catch |err| return refusedReason(in, err);
        got = (try arrowRows(in, rb, t.names, false)) orelse return fail(in, "written file lacks a column", .{});
    } else {
        const z = try zpqRows(in);
        const rows = try in.arena.alloc([]const Val, z.len);
        for (z, 0..) |row, i| {
            const vals = try in.arena.alloc(Val, t.names.len);
            // zpq's JSON read by the oracle's column types: a DOUBLE is its binary value, a DECIMAL its digits.
            for (t.names, t.types, 0..) |n, ty, c| {
                const v = row.get(n) orelse return fail(in, "zpq lacks {s}", .{n});
                vals[c] = compare.fromOracle(v, ty) catch return fail(in, "zpq {s} is not a {s}", .{ n, ty });
            }
            rows[i] = vals;
        }
        got = rows;
    }
    return exactMultiset(in, got, t.rows, false);
}

fn modeOrders(in: Inputs, spec: Spec) !Reason {
    const how = spec.orders orelse "";
    if (std.mem.eql(u8, how, "mixed")) {
        const rb = readback(in, in.path, &.{ "--filter", "s", "==", "B" }) catch |err| return refusedReason(in, err);
        const s = indexOf(rb.names, "s").?;
        var truth: usize = 0;
        for (rb.rows) |r| if (r.array.items[s] == .string and std.mem.eql(u8, r.array.items[s].string, "B")) {
            truth += 1;
        };
        const pushed: usize = @intCast(try num(rb.pushed[0]));
        var has_zero = false;
        if (rb.column_orders == .array) for (rb.column_orders.array.items) |o| {
            has_zero = has_zero or try num(o) == 0;
        };
        if (has_zero or pushed != 2 or
            truth != 2) return fail(in, "column_orders zero={} s='B' -> {d} truth={d}", .{ has_zero, pushed, truth });
        return null;
    }
    if (std.mem.eql(u8, how, "string")) {
        const rb = readback(in, in.path, &.{ "--filter", "s", "==", "a" }) catch |err| return refusedReason(in, err);
        var usable = true;
        for (rb.row_groups) |g| usable = usable and
            g.object.get("columns").?.array.items[0].object.get("has_min_max").?.bool;
        const pushed = try num(rb.pushed[0]);
        if (!usable or pushed != 1) return fail(in, "has_min_max={} s='a' -> {d}", .{ usable, pushed });
        return null;
    }
    const rb =
        readback(in, in.path, &.{ "--filter", "u64", ">=", "$pow2:63", "--filter", "u32", "<", "$pow2:31" }) catch |err|
            return refusedReason(in, err);
    var usable = true;
    for (rb.row_groups) |g| for (g.object.get("columns").?.array.items) |c| {
        const p = c.object.get("path").?.string;
        if (std.mem.eql(u8, p, "u32") or std.mem.eql(u8, p, "u64")) usable = usable and
            c.object.get("has_min_max").?.bool;
    };
    const u64c = indexOf(rb.names, "u64").?;
    const u32c = indexOf(rb.names, "u32").?;
    var truth = [2]i64{ 0, 0 };
    for (rb.rows) |r| {
        if (try num(r.array.items[u64c]) >= (1 << 63)) truth[0] += 1;
        if (try num(r.array.items[u32c]) < (1 << 31)) truth[1] += 1;
    }
    const pushed = [2]i128{ try num(rb.pushed[0]), try num(rb.pushed[1]) };
    if (!usable or pushed[0] != truth[0] or pushed[1] != truth[1])
        return fail(in, "has_min_max={} pushdown={d},{d} truth={d},{d}", .{
            usable,
            pushed[0],
            pushed[1],
            truth[0],
            truth[1],
        });
    return null;
}

fn num(v: std.json.Value) !i128 {
    return switch (v) {
        .number_string => |s| std.fmt.parseInt(i128, s, 10),
        .integer => |n| n,
        else => error.NotANumber,
    };
}

// ---- wire modes (written files: values via both readers, sizes, encodings, float bounds)

const WireCell = union(enum) { val: Val, float: f64, nan };

fn wireKey(arena: Allocator, c: WireCell) ![]const u8 {
    return switch (c) {
        .nan => "nan",
        .float => |f| std.fmt.allocPrint(arena, "w{x}", .{@as(u64, @bitCast(f))}),
        .val => |v| blk: {
            var nan: usize = 0;
            break :blk compare.exactKey(arena, v, &nan);
        },
    };
}

fn wireFloat(f: f64) WireCell {
    return if (std.math.isNan(f)) .nan else .{ .float = f };
}

/// A JSON float: a number, a bare non-finite token (as `compare.parse` keeps it), or a PyArrow {"$float"} tag.
fn floatOfJson(v: std.json.Value) !f64 {
    return switch (v) {
        .number_string => |s| std.fmt.parseFloat(f64, s),
        .string => |s| nonFinite(if (s.len > 0 and s[0] == 0) s[1..] else s),
        .object => |o| nonFinite((o.get("$float") orelse return error.NotAFloat).string),
        else => error.NotAFloat,
    };
}

fn nonFinite(token: []const u8) !f64 {
    if (std.mem.eql(u8, token, "NaN")) return std.math.nan(f64);
    if (std.mem.eql(u8, token, "Infinity")) return std.math.inf(f64);
    if (std.mem.eql(u8, token, "-Infinity")) return -std.math.inf(f64);
    return error.NotAFloat;
}

fn modeWire(in: Inputs, spec: Spec) !Reason {
    const check = if (std.mem.startsWith(u8, spec.compare, "wire:")) spec.compare[5..] else "pyarrow";
    if (std.mem.eql(u8, check, "bytes") or std.mem.eql(u8, check, "encodings") or std.mem.eql(u8, check, "bounds")) {
        const rb = readback(in, in.path, &.{}) catch |err| return refusedReason(in, err);
        if (std.mem.eql(u8, check, "bytes")) {
            for (rb.row_groups) |g| {
                var total: i128 = 0;
                for (g.object.get("columns").?.array.items) |c| total += try num(c.object.get("uncompressed").?);
                if (total != try num(g.object.get("total_byte_size").?)) return fail(in, "total_byte_size", .{});
            }
            return null;
        }
        if (std.mem.eql(u8, check, "encodings")) {
            for (rb.row_groups, 0..) |g, gi| for (g.object.get("columns").?.array.items) |c| {
                if (!std.mem.eql(u8, c.object.get("physical").?.string, "FIXED_LEN_BYTE_ARRAY")) continue;
                for (c.object.get("encodings").?.array.items) |e| if (std.mem.eql(
                    u8,
                    e.string,
                    "DELTA_LENGTH_BYTE_ARRAY",
                ))
                    return fail(in, "FLBA rg{d}.{s}", .{ gi, c.object.get("path").?.string });
            };
            return null;
        }
        for (rb.row_groups[0].object.get("columns").?.array.items) |c| {
            const phys = c.object.get("physical").?.string;
            if (!std.mem.eql(u8, phys, "FLOAT") and !std.mem.eql(u8, phys, "DOUBLE")) continue;
            const path = c.object.get("path").?.string;
            const ci = indexOf(rb.names, path).?;
            var lo: ?f64 = null;
            var hi: ?f64 = null;
            for (rb.rows) |r| {
                const v = r.array.items[ci];
                if (v == .null) continue;
                const f = try floatOfJson(v);
                if (std.math.isNan(f)) continue;
                lo = if (lo) |x| @min(x, f) else f;
                hi = if (hi) |x| @max(x, f) else f;
            }
            const bounded = c.object.get("has_min_max").?.bool;
            if (lo == null) {
                if (bounded) return fail(in, "{s}: bounds on an all-NaN chunk", .{path});
                continue;
            }
            const want_lo: f64 = if (lo.? == 0) -0.0 else lo.?;
            const want_hi: f64 = if (hi.? == 0) 0.0 else hi.?;
            if (!bounded) return fail(in, "{s}: no bounds", .{path});
            const smin = try floatOfJson(c.object.get("min").?);
            const smax = try floatOfJson(c.object.get("max").?);
            if (@as(u64, @bitCast(smin)) != @as(u64, @bitCast(want_lo)) or
                @as(u64, @bitCast(smax)) != @as(u64, @bitCast(want_hi)))
                return fail(in, "{s}: [{d}, {d}] want [{d}, {d}]", .{ path, smin, smax, want_lo, want_hi });
        }
        return null;
    }
    const rb = readback(in, in.path, &.{}) catch |err| return refusedReason(in, err);
    const described = duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM '{s}' LIMIT 0", .{in.path})) catch |err|
        return refusedReason(in, err);
    var select: std.ArrayList(u8) = .empty;
    const types = try in.arena.alloc([]const u8, rb.names.len);
    for (rb.names, 0..) |name, i| {
        types[i] = described.types[indexOf(described.names, name).?];
        if (i != 0) try select.appendSlice(in.arena, ", ");
        const quoted = try std.fmt.allocPrint(in.arena, "\"{s}\"", .{name});
        if (std.ascii.startsWithIgnoreCase(types[i], "BLOB")) {
            try select.print(in.arena, "lower(hex({s})) AS {s}", .{ quoted, quoted });
        } else if (std.ascii.startsWithIgnoreCase(types[i], "UUID")) {
            try select.print(in.arena, "lower({s}::VARCHAR) AS {s}", .{ quoted, quoted });
        } else try select.appendSlice(in.arena, quoted);
    }
    const where = if (spec.where) |w| try std.fmt.allocPrint(in.arena, " WHERE {s}", .{w}) else "";
    const want =
        try wireDuck(in, try std.fmt.allocPrint(in.arena, "SELECT {s} FROM '{s}'{s}", .{
            select.items,
            in.fixture,
            where,
        }), rb.names, types);
    var got: [][]const u8 = undefined;
    if (std.mem.eql(u8, check, "duck")) {
        got = try wireDuck(
            in,
            try std.fmt.allocPrint(in.arena, "SELECT {s} FROM '{s}'", .{ select.items, in.path }),
            rb.names,
            types,
        );
    } else {
        got = try in.arena.alloc([]const u8, rb.rows.len);
        for (rb.rows, 0..) |r, i| {
            var key: std.ArrayList(u8) = .empty;
            for (r.array.items) |v| {
                const cell: WireCell = switch (v) {
                    .number_string => |s| if (std.mem.indexOfAny(u8, s, ".eE") != null)
                        wireFloat(try std.fmt.parseFloat(f64, s))
                    else
                        .{ .val = try fromArrow(in.arena, v, true) },
                    .string => |s| .{ .val = .{ .text = s } },
                    .object => |o| if (o.contains("$float")) wireFloat(try floatOfJson(v)) else .{ .val = try fromArrow(
                        in.arena,
                        v,
                        true,
                    ) },
                    else => .{ .val = try fromArrow(in.arena, v, true) },
                };
                const k = try wireKey(in.arena, cell);
                try key.print(in.arena, "{d}:{s}|", .{ k.len, k });
            }
            got[i] = key.items;
        }
    }
    if (got.len != want.len) return fail(in, "zpq={d} rows truth={d}", .{ got.len, want.len });
    std.mem.sort([]const u8, got, {}, compare.lessText);
    std.mem.sort([]const u8, want, {}, compare.lessText);
    for (got, want) |a, b| if (!std.mem.eql(u8, a, b)) return fail(in, "row zpq={s} truth={s}", .{ a, b });
    return null;
}

fn wireDuck(in: Inputs, sql: []const u8, names: []const []const u8, types: []const []const u8) ![][]const u8 {
    const ans = try in.oracle.askAfter(in.arena, in.setup, sql);
    if (ans.refused) |why| {
        last_refusal = why;
        return error.OracleRefused;
    }
    const out = try in.arena.alloc([]const u8, ans.rows.len);
    for (ans.rows, 0..) |row, r| {
        var key: std.ArrayList(u8) = .empty;
        for (names, types) |n, t| {
            const v = row.get(n) orelse .null;
            const cell: WireCell = if (v == .null)
                .{ .val = .null }
            else if (std.ascii.startsWithIgnoreCase(t, "DOUBLE") or std.ascii.startsWithIgnoreCase(t, "FLOAT") or
                std.ascii.startsWithIgnoreCase(t, "REAL"))
                wireFloat(try floatOfJson(v))
            else if (std.ascii.startsWithIgnoreCase(t, "BLOB") or std.ascii.startsWithIgnoreCase(t, "UUID"))
                .{ .val = .{ .text = try std.ascii.allocLowerString(in.arena, v.string) } }
            else switch (v) {
                .number_string => |s| .{ .val = if (std.mem.indexOfAny(u8, s, ".eE") != null)
                    try compare.exactNumber(s)
                else
                    .{ .int = try std.fmt.parseInt(compare.Big, s, 10) } },
                .string => |s| .{ .val = .{ .text = s } },
                .bool => |b| .{ .val = .{ .boolean = b } },
                else => .{ .val = .{ .nested = v } },
            };
            const k = try wireKey(in.arena, cell);
            try key.print(in.arena, "{d}:{s}|", .{ k.len, k });
        }
        out[r] = key.items;
    }
    return out;
}

// ---- tail modes

fn modeNames(in: Inputs, spec: Spec) !Reason {
    const want = spec.names orelse return error.MissingNames;
    for (try zpqRows(in)) |row| {
        const got = row.keys();
        if (got.len != want.len) return fail(in, "names {s} want {s}", .{
            try std.mem.join(in.arena, ",", got),
            try std.mem.join(in.arena, ",", want),
        });
        for (got, want) |g, w| if (!std.mem.eql(u8, g, w)) return fail(in, "names {s} want {s}", .{ try std.mem.join(
            in.arena,
            ",",
            got,
        ), try std.mem.join(in.arena, ",", want) });
    }
    return null;
}

fn modeOrder(in: Inputs, _: Spec) !Reason {
    const out = readback(in, in.path, &.{}) catch |err| return refusedReason(in, err);
    const src = readback(in, in.fixture, &.{}) catch |err| return refusedReason(in, err);
    const oi = indexOf(out.names, "id") orelse return fail(in, "no id column", .{});
    const si = indexOf(src.names, "id").?;
    var want: std.ArrayList(i128) = .empty;
    for (src.rows) |r| {
        const v = r.array.items[si];
        if (v != .null and try num(v) > 0) try want.append(in.arena, try num(v));
    }
    if (out.rows.len != want.items.len) return fail(in, "order zpq={d} input={d}", .{ out.rows.len, want.items.len });
    for (out.rows, want.items) |r, w| {
        const v = r.array.items[oi];
        if (v == .null or
            try num(v) != w) return fail(in, "order zpq={d} input={d}", .{ out.rows.len, want.items.len });
    }
    return null;
}

fn modeSelectOrder(in: Inputs, _: Spec) !Reason {
    const out = readback(in, in.path, &.{}) catch |err| return refusedReason(in, err);
    const got = try std.mem.join(in.arena, ",", out.names);
    if (!std.mem.eql(u8, got, "name,id")) return fail(in, "columns {s}", .{got});
    return null;
}

fn modeAvgExact(in: Inputs, spec: Spec) !Reason {
    const z = try zpqRows(in);
    const ans = try in.oracle.askAfter(in.arena, in.setup, try oracleSql(in, spec));
    if (ans.refused) |why| return fail(in, "{s}", .{why});
    if (z.len != ans.rows.len) return fail(in, "avg group count", .{});
    for (ans.rows) |d| {
        const g = d.get("g").?;
        const row = for (z) |row| {
            if (compare.jsonEqual(row.get("g").?, g)) break row;
        } else return fail(in, "avg g missing", .{});
        // The exact sum is wider than f64. The check is the float of that sum, which is what zpq prints.
        const sv = compare.bigToFloat(try std.fmt.parseInt(compare.Big, try jsonText(d.get("sv").?), 10));
        const nv = try std.fmt.parseInt(i64, try jsonText(d.get("nv").?), 10);
        const sw = compare.bigToFloat(try std.fmt.parseInt(compare.Big, try jsonText(d.get("sw").?), 10));
        const nw = try std.fmt.parseInt(i64, try jsonText(d.get("nw").?), 10);
        const a = try floatOfJson(row.get("a").?);
        const b = try floatOfJson(row.get("b").?);
        if (a != sv / @as(f64, @floatFromInt(nv)) or
            b != sw / @as(f64, @floatFromInt(nw))) return fail(in, "avg zpq={d},{d}", .{ a, b });
        const st = row.get("st").?.object;
        if (try floatOfJson(st.get("sum").?) != sv or
            try num(st.get("count").?) != nv) return fail(in, "avg_state", .{});
    }
    return null;
}

fn jsonText(v: std.json.Value) ![]const u8 {
    return switch (v) {
        .number_string => |s| s,
        .string => |s| s,
        else => error.NotText,
    };
}

fn modeLevels(in: Inputs, spec: Spec) !Reason {
    const z = try zpqRows(in);
    const ans = try in.oracle.askAfter(in.arena, in.setup, try oracleSql(in, spec));
    if (ans.refused) |why| return fail(in, "{s}", .{why});
    const got = try num(z[0].get("n").?);
    const want = try std.fmt.parseInt(i128, try jsonText(ans.rows[0].get("n").?), 10);
    if (got != want) return fail(in, "count {d} want {d}", .{ got, want });
    return null;
}

fn modeTyped(in: Inputs, spec: Spec) !Reason {
    const rb = readback(in, in.path, &.{}) catch |err| return refusedReason(in, err);
    const want_types = spec.types orelse return error.MissingTypes;
    const got_types = try std.mem.join(in.arena, "|", rb.types);
    if (!std.mem.eql(u8, got_types, try std.mem.join(in.arena, "|", want_types))) return fail(
        in,
        "types {s}",
        .{got_types},
    );
    const zrows = (try arrowRows(in, rb, rb.names, true)).?;
    const t = try duck(in, try oracleSql(in, spec));
    if (spec.orders) |scales| {
        var parts = std.mem.splitScalar(u8, scales, '|');
        while (parts.next()) |part| {
            const colon = std.mem.indexOfScalar(u8, part, ':').?;
            const name = part[0..colon];
            const scale = try std.fmt.parseInt(u16, part[colon + 1 ..], 10);
            const si = indexOf(t.names, try std.fmt.allocPrint(in.arena, "{s}__sum", .{name})).?;
            const ci = indexOf(t.names, try std.fmt.allocPrint(in.arena, "{s}__count", .{name})).?;
            const mi = indexOf(t.names, name).?;
            for (t.rows) |row| row[mi] = try compare.decimalMean(row[si], row[ci], scale);
        }
        for (t.rows) |*row| row.* = row.*[0..want_types.len];
    }
    if (try compare.sameMultiset(in.arena, zrows, t.rows)) |why| return why;
    if (std.mem.eql(u8, spec.compare, "decimal")) {
        const back = try duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM '{s}'", .{in.path}));
        if (try compare.sameMultiset(in.arena, back.rows, zrows)) |_| return fail(
            in,
            "DuckDB reads other values back",
            .{},
        );
    }
    return null;
}

fn modeSlicedWrite(in: Inputs, spec: Spec) !Reason {
    const rb = readback(in, in.path, &.{}) catch |err| return refusedReason(in, err);
    if (rb.row_groups.len < 2) return fail(in, "one row group out: the write was not sliced", .{});
    const t = try duck(in, try oracleSql(in, spec));
    const z = (try arrowRows(in, rb, t.names, false)) orelse return fail(in, "written file lacks a column", .{});
    if (try compare.sameMultiset(in.arena, z, t.rows)) |_| return fail(in, "sliced write zpq={d} duck={d}", .{
        z.len,
        t.rows.len,
    });
    return null;
}

fn modeSlicedPrint(in: Inputs, spec: Spec) !Reason {
    var t = try duck(in, try oracleSql(in, spec));
    if (spec.row_count) |n| t.rows = t.rows[0..@min(n, t.rows.len)];
    const z = try zpqRows(in);
    const got = try in.arena.alloc([]const Val, z.len);
    for (z, 0..) |row, i| got[i] = (try zpqByName(in, row, t.names, t.lanes, t.types)) orelse
        return fail(in, "zpq row lacks a column", .{});
    if (try compare.sameMultiset(in.arena, got, t.rows)) |_| return fail(in, "sliced print zpq={d} duck={d}", .{
        got.len,
        t.rows.len,
    });
    return null;
}

fn modeRowCount(in: Inputs, spec: Spec) !Reason {
    var lines: usize = 0;
    var it = std.mem.splitScalar(u8, in.text, '\n');
    while (it.next()) |line| if (line.len != 0) {
        lines += 1;
    };
    if (spec.row_count) |n| if (lines != n) return fail(in, "rows {d} want {d}", .{ lines, n });
    return null;
}

// ---- corpus: every row of a file, as zpq's NDJSON prints it (docs/output-format.md)

/// The stored unit of a temporal column, from its Parquet schema: INT96 is nanoseconds.
fn temporalUnit(physical: []const u8, converted: []const u8, logical: []const u8, duck_type: []const u8) []const u8 {
    if (std.mem.eql(u8, physical, "INT96")) return "ns";
    if (std.mem.indexOf(u8, converted, "MILLIS") != null or std.mem.indexOf(u8, logical, "MILLIS") != null) return "ms";
    if (std.mem.indexOf(u8, converted, "MICROS") != null or std.mem.indexOf(u8, logical, "MICROS") != null) return "us";
    if (std.mem.indexOf(u8, logical, "NANOS") != null) return "ns";
    if (std.ascii.startsWithIgnoreCase(duck_type, "TIMESTAMP_MS")) return "ms";
    if (std.ascii.startsWithIgnoreCase(duck_type, "TIMESTAMP_NS")) return "ns";
    return "us";
}

fn modeCorpus(in: Inputs, _: Spec) !Reason {
    const file = in.fixture;
    const shape = duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM '{s}' LIMIT 0", .{file})) catch |err|
        return refusedReason(in, err);
    const schema =
        try in.oracle.ask(in.arena, try std.fmt.allocPrint(in.arena, "SELECT name, coalesce(type, '') AS " ++
            "physical, coalesce(converted_type, '') AS converted, " ++
            "coalesce(logical_type, '') AS logical FROM parquet_schema('{s}')", .{file}));
    if (schema.refused) |why| return fail(in, "oracle cannot read the schema: {s}", .{why});
    var select: std.ArrayList(u8) = .empty;
    const widths = try in.arena.alloc(u8, shape.names.len);
    for (shape.names, shape.types, 0..) |name, t, i| {
        if (i != 0) try select.appendSlice(in.arena, ", ");
        const q =
            try std.fmt.allocPrint(in.arena, "\"{s}\"", .{try std.mem.replaceOwned(u8, in.arena, name, "\"", "\"\"")});
        var physical: []const u8 = "";
        var converted: []const u8 = "";
        var logical: []const u8 = "";
        for (schema.rows) |row| if (std.mem.eql(u8, row.get("name").?.string, name)) {
            physical = row.get("physical").?.string;
            converted = row.get("converted").?.string;
            logical = row.get("logical").?.string;
        };
        widths[i] = widthOf(t, logical);
        if (std.ascii.eqlIgnoreCase(t, "DATE")) {
            try select.print(in.arena, "({s} - DATE '1970-01-01') AS {s}", .{ q, q });
        } else if (std.ascii.startsWithIgnoreCase(t, "TIMESTAMP") or std.ascii.startsWithIgnoreCase(t, "TIME")) {
            const unit = temporalUnit(physical, converted, logical, t);
            // INT96 reads at microseconds and can pass epoch_ns's range: scale the microseconds instead.
            if (std.mem.eql(u8, physical, "INT96")) {
                try select.print(in.arena, "epoch_us({s})::HUGEINT * 1000 AS {s}", .{ q, q });
            } else try select.print(in.arena, "epoch_{s}({s}) AS {s}", .{ unit, q, q });
        } else if (std.ascii.eqlIgnoreCase(t, "BLOB") or std.ascii.startsWithIgnoreCase(t, "GEOMETRY")) {
            const wkb = std.ascii.startsWithIgnoreCase(t, "GEOMETRY") or
                std.mem.indexOf(u8, converted, "BSON") != null or
                std.mem.indexOf(u8, logical, "Bson") != null or std.mem.indexOf(u8, logical, "Geo") != null;
            if (wkb) {
                try select.print(
                    in.arena,
                    "CASE WHEN {s} IS NULL THEN NULL ELSE {{'base64': to_base64({s}::BLOB)}} END AS {s}",
                    .{ q, q, q },
                );
            } else try select.print(in.arena, "CASE WHEN {s} IS NULL THEN NULL WHEN TRY(decode({s})) IS NOT NULL " ++
                "THEN to_json(decode({s})) " ++
                "ELSE to_json({{'base64': to_base64({s})}}) END AS {s}", .{ q, q, q, q, q });
        } else if (std.ascii.eqlIgnoreCase(t, "UUID") or std.ascii.eqlIgnoreCase(t, "JSON")) {
            try select.print(in.arena, "{s}::VARCHAR AS {s}", .{ q, q });
        } else try select.appendSlice(in.arena, q);
    }
    const t = duck(in, try std.fmt.allocPrint(in.arena, "SELECT {s} FROM '{s}'", .{ select.items, file })) catch |err|
        return refusedReason(in, err);
    const z = try zpqRows(in);
    const got = try in.arena.alloc([]const Val, z.len);
    for (z, 0..) |row, i| got[i] = (try zpqByName(in, row, t.names, t.lanes, t.types)) orelse
        return fail(in, "zpq row lacks an oracle column", .{});
    return corpusRows(in, got, t.rows, widths);
}

/// A PyArrow cell as zpq prints it: unannotated bytes as text when they are UTF-8, else {"base64": ...}.
fn printedArrow(arena: Allocator, v: std.json.Value, always_base64: bool) !Val {
    if (v == .object and v.object.count() == 1) if (v.object.get("$bytes")) |hex| {
        const bytes = try arena.alloc(u8, hex.string.len / 2);
        _ = try std.fmt.hexToBytes(bytes, hex.string);
        if (!always_base64 and std.unicode.utf8ValidateSlice(bytes)) return .{ .text = bytes };
        const enc = std.base64.standard.Encoder;
        const b64 = try arena.alloc(u8, enc.calcSize(bytes.len));
        _ = enc.encode(b64, bytes);
        var obj: std.json.ObjectMap = .empty;
        try obj.put(arena, "base64", .{ .string = b64 });
        return .{ .nested = .{ .object = obj } };
    };
    return fromArrow(arena, v, true);
}

/// Every row against PyArrow's stored-value read, where DuckDB reads a column as a type zpq does not (VARIANT).
fn modeCorpusArrow(in: Inputs, _: Spec) !Reason {
    var argv: std.ArrayList([]const u8) = .empty;
    try argv.appendSlice(in.arena, &.{ in.python, "tools/check/readback.py", in.fixture, "--stored" });
    const out = try oracle_mod.capture(in.gpa, in.io, argv.items);
    defer in.gpa.free(out.stderr);
    defer in.gpa.free(out.stdout);
    if (out.code != 0) return fail(in, "{s}", .{std.mem.trim(u8, out.stderr, " \t\r\n")});
    const v = (try compare.parse(in.arena, try in.arena.dupe(u8, out.stdout))).object;
    const names = try strings(in.arena, v.get("names").?);
    const types = try strings(in.arena, v.get("types").?);
    const lanes = try in.arena.alloc(Lane, types.len);
    for (types, 0..) |t, i| lanes[i] = if (std.mem.startsWith(u8, t, "decimal")) .exact else .plain;
    // BSON and the WKB types print as base64 whatever their bytes hold (docs/binary-output.md).
    const notes = try strings(in.arena, v.get("annotations").?);
    const wkb = try in.arena.alloc(bool, names.len);
    for (notes, 0..) |n, c| wkb[c] = std.mem.indexOf(u8, n, "BSON") != null or
        std.mem.indexOf(u8, n, "Geometry") != null or
        std.mem.indexOf(u8, n, "Geography") != null;
    const rows = v.get("rows").?.array.items;
    const want = try in.arena.alloc([]const Val, rows.len);
    for (rows, 0..) |row, r| {
        const vals = try in.arena.alloc(Val, names.len);
        for (row.array.items, 0..) |cell, c| vals[c] = try printedArrow(in.arena, cell, wkb[c]);
        want[r] = vals;
    }
    const z = try zpqRows(in);
    const got = try in.arena.alloc([]const Val, z.len);
    for (z, 0..) |row, i| got[i] = (try zpqByName(in, row, names, lanes, null)) orelse
        return fail(in, "zpq row lacks a PyArrow column", .{});
    const widths = try in.arena.alloc(u8, names.len);
    for (types, notes, 0..) |t, n, c| widths[c] = widthOf(t, n);
    return corpusRows(in, got, want, widths);
}

/// Where a pinned case's `sql` is the oracle too: x86_64 Linux, the reference platform. Elsewhere DuckDB's answer
/// carries its platform: it finalizes a wide AVG in C `long double` (x87's 80 bits on x86_64, 64 bits on macOS arm64),
/// and takes a DOUBLE `%` from the C library's fmod, whose NaN for `inf % x` is positive in Apple's libm, Intel included.
pub const pinned_by_oracle = builtin.cpu.arch == .x86_64 and builtin.os.tag == .linux;

/// Rows pinned in the case, where the rival readers are known to be wrong (`why` says how). A case with `sql` as well
/// is also checked as `ordered` against the oracle where that is the reference (`pinned_by_oracle`), so a pin that
/// stops equalling the reference engine fails there. When `float_agg` is set (ruling 15781940), explicitly named
/// FLOAT/DOUBLE SUM/AVG aggregate columns are checked against exact rational references within `max_ulps` of exact at
/// their declared precision, while every other column, key, schema, row count, and ordering remain strictly exact.
fn modePinned(in: Inputs, spec: Spec) !Reason {
    if (spec.why == null) return error.PinnedRowsNeedAReason;
    const want_rows = spec.rows orelse return error.MissingRows;
    if (spec.float_agg) |policy| return modePinnedFloatAgg(in, spec, want_rows, policy);
    const z = try zpqRows(in);
    if (z.len != want_rows.len) return fail(in, "zpq={d} rows pinned={d}", .{ z.len, want_rows.len });
    for (z, want_rows, 0..) |row, w, i| {
        if (w != .object) return fail(in, "malformed pin: row {d} is not an object", .{i});
        const names = w.object.keys();
        if (row.count() != names.len) return fail(
            in,
            "row {d}: {d} columns, pinned {d}",
            .{ i, row.count(), names.len },
        );
        if (spec.column_types) |cts| {
            if (cts.len != row.count()) return fail(in, "row {d}: {d} columns, schema {d}", .{ i, row.count(), cts.len });
            for (row.keys(), cts) |got_name, ct| {
                if (!std.mem.eql(u8, got_name, ct.name)) return fail(
                    in,
                    "row {d}: column {s}, want {s}",
                    .{ i, got_name, ct.name },
                );
            }
        }
        for (names) |n| {
            const g = try compare.fromZpq(row.get(n) orelse return fail(in, "row {d} lacks {s}", .{ i, n }), .exact);
            const e = try compare.fromZpq(w.object.get(n).?, .exact);
            if (!compare.same(g, e)) return fail(in, "row {d} {s}: zpq={s} pinned={s}", .{ i, n, compare.show(
                in.arena,
                g,
            ), compare.show(in.arena, e) });
        }
    }
    if (spec.sql != null and pinned_by_oracle) if (try modeOrdered(in, spec)) |why| return fail(in, "oracle: {s}", .{why});
    return null;
}

const fixed_float_agg_ulps: u32 = 4;

fn isStrictIntText(s: []const u8) bool {
    if (s.len == 0) return false;
    var i: usize = 0;
    if (s[0] == '-') {
        if (s.len == 1) return false;
        i = 1;
    }
    while (i < s.len) : (i += 1) {
        if (s[i] < '0' or s[i] > '9') return false;
    }
    return true;
}

fn isNonFiniteToken(s: []const u8) bool {
    return std.mem.eql(u8, s, "NaN") or std.mem.eql(u8, s, "Infinity") or std.mem.eql(u8, s, "-Infinity");
}

fn isVarcharType(ty: []const u8) bool {
    return std.ascii.eqlIgnoreCase(ty, "VARCHAR") or std.ascii.eqlIgnoreCase(ty, "TEXT") or
        std.ascii.eqlIgnoreCase(ty, "STRING");
}

fn isBoolType(ty: []const u8) bool {
    return std.ascii.eqlIgnoreCase(ty, "BOOLEAN") or std.ascii.eqlIgnoreCase(ty, "BOOL");
}

/// Strictly parse an exact (non-float-aggregate) cell under its declared SQL type.
/// Rejects cross-type JSON literals (e.g. `1.0` for `BIGINT`, number for `VARCHAR`) and preserves
/// non-aggregate `FLOAT`/`DOUBLE` values without binary32/binary64 rounding loss.
fn parsePinnedExactCell(raw: std.json.Value, ty: []const u8, text_numbers: bool) !Val {
    if (raw == .null) return .null;
    if (isIntegerType(ty)) {
        return switch (raw) {
            .integer => |n| .{ .int = n },
            .number_string => |s| {
                if (!isStrictIntText(s)) return error.CrossTypeInteger;
                return .{ .int = try std.fmt.parseInt(compare.Big, s, 10) };
            },
            .string => |s| {
                if (!text_numbers or !isStrictIntText(s)) return error.CrossTypeInteger;
                return .{ .int = try std.fmt.parseInt(compare.Big, s, 10) };
            },
            else => error.CrossTypeInteger,
        };
    }
    if (isVarcharType(ty)) {
        return switch (raw) {
            .string => |s| .{ .text = s },
            else => error.CrossTypeString,
        };
    }
    if (isBoolType(ty)) {
        return switch (raw) {
            .bool => |b| .{ .boolean = b },
            else => error.CrossTypeBool,
        };
    }
    if (std.ascii.eqlIgnoreCase(ty, "DATE")) {
        return switch (raw) {
            .integer => |n| .{ .int = n },
            .number_string => |s| {
                if (!isStrictIntText(s)) return error.CrossTypeDate;
                return .{ .int = try std.fmt.parseInt(compare.Big, s, 10) };
            },
            .string => |s| {
                if (s.len < 10) return error.CrossTypeDate;
                return .{ .int = try epochDays(s[0..10]) };
            },
            else => error.CrossTypeDate,
        };
    }
    if (timestampUnit(ty)) |per_second| {
        return switch (raw) {
            .integer => |n| .{ .int = n },
            .number_string => |s| {
                if (!isStrictIntText(s)) return error.CrossTypeTimestamp;
                return .{ .int = try std.fmt.parseInt(compare.Big, s, 10) };
            },
            .string => |s| {
                if (s.len < 19) return error.CrossTypeTimestamp;
                return try timestampIn(.{ .text = s }, per_second);
            },
            else => error.CrossTypeTimestamp,
        };
    }
    if (std.ascii.startsWithIgnoreCase(ty, "DECIMAL")) {
        return switch (raw) {
            .integer => |n| .{ .int = n },
            .number_string => |s| try compare.exactNumber(s),
            .string => |s| {
                if (!text_numbers) return error.CrossTypeDecimal;
                return try compare.exactNumber(s);
            },
            else => error.CrossTypeDecimal,
        };
    }
    if (compare.isFloatType(ty)) {
        // Non-aggregate FLOAT/DOUBLE columns stay exact (no binary32/binary64 rounding loss).
        return switch (raw) {
            .integer => |n| .{ .int = n },
            .number_string => |s| try compare.exactNumber(s),
            .float => |f| compare.fromFloat(f),
            .string => |s| {
                if (isNonFiniteToken(s)) return try compare.fromOracle(raw, ty);
                if (text_numbers) return try compare.exactNumber(s);
                return error.CrossTypeFloat;
            },
            else => error.CrossTypeFloat,
        };
    }
    return try compare.fromZpq(raw, .exact);
}

fn showJsonScalar(arena: Allocator, v: std.json.Value) []const u8 {
    return switch (v) {
        .null => "null",
        .bool => |b| if (b) "true" else "false",
        .integer => |n| std.fmt.allocPrint(arena, "{d}", .{n}) catch "?",
        .float => |f| std.fmt.allocPrint(arena, "{e}", .{f}) catch "?",
        .number_string => |s| s,
        .string => |s| s,
        .array => "[...]",
        .object => "{...}",
    };
}

fn exactFloatTextOf(arena: Allocator, raw: std.json.Value, text_numbers: bool) !?[]const u8 {
    return switch (raw) {
        .null => null,
        .integer => |n| try std.fmt.allocPrint(arena, "{d}", .{n}),
        .number_string => |s| s,
        .float => |f| try std.fmt.allocPrint(arena, "{e}", .{f}),
        .string => |s| if (isNonFiniteToken(s) or text_numbers) s else error.CrossTypeFloat,
        else => error.CrossTypeFloat,
    };
}

fn exactNonAggFloatEqual(
    arena: Allocator,
    got_raw: std.json.Value,
    want_raw: std.json.Value,
    text_numbers: bool,
) !bool {
    const g_opt = try exactFloatTextOf(arena, got_raw, text_numbers);
    const w_opt = try exactFloatTextOf(arena, want_raw, false);
    if (g_opt == null or w_opt == null) return g_opt == null and w_opt == null;
    const g = g_opt.?;
    const w = w_opt.?;
    if (isNonFiniteToken(g) or isNonFiniteToken(w)) return std.mem.eql(u8, g, w);
    return try compare.exactDecimalEqual(arena, g, w);
}

const CanonicalType = union(enum) {
    f64,
    f32,
    i128,
    i64,
    i32,
    i16,
    i8,
    u64,
    u32,
    u16,
    u8,
    varchar,
    boolean,
    date,
    ts_s,
    ts_ms,
    ts_us,
    ts_ns,
    decimal: struct { precision: u16, scale: u16 },
};

fn parseDecimalParams(s: []const u8) ?CanonicalType {
    const lparen = std.mem.indexOfScalar(u8, s, '(') orelse return null;
    if (s.len == 0 or s[s.len - 1] != ')') return null;
    const head = std.mem.trim(u8, s[0..lparen], " \t");
    const is_sql_dec = std.ascii.eqlIgnoreCase(head, "DECIMAL") or std.ascii.eqlIgnoreCase(head, "NUMERIC");
    const is_arrow_dec = std.mem.eql(u8, head, "decimal128") or std.mem.eql(u8, head, "decimal256");
    const is_polars_dec = std.mem.eql(u8, head, "Decimal");
    if (!is_sql_dec and !is_arrow_dec and !is_polars_dec) return null;

    const inner = s[lparen + 1 .. s.len - 1];
    const comma = std.mem.indexOfScalar(u8, inner, ',') orelse return null;
    var p_part = std.mem.trim(u8, inner[0..comma], " \t");
    var s_part = std.mem.trim(u8, inner[comma + 1 ..], " \t");
    if (std.mem.indexOfScalar(u8, s_part, ',') != null) return null;
    if (is_polars_dec) {
        if (std.mem.startsWith(u8, p_part, "precision=")) p_part = std.mem.trim(u8, p_part["precision=".len..], " \t");
        if (std.mem.startsWith(u8, s_part, "scale=")) s_part = std.mem.trim(u8, s_part["scale=".len..], " \t");
    }
    const p = std.fmt.parseInt(u16, p_part, 10) catch return null;
    const sc = std.fmt.parseInt(u16, s_part, 10) catch return null;
    return .{ .decimal = .{ .precision = p, .scale = sc } };
}

/// Canonicalize only genuinely identical cross-engine SQL/Arrow/Polars type aliases.
/// Preserves signedness, bit width, timestamp unit, and decimal precision/scale strictly.
fn parseCanonicalType(raw: []const u8) ?CanonicalType {
    const t = std.mem.trim(u8, raw, " \t\r\n");
    if (t.len == 0) return null;

    // Floating point (strict binary32 vs binary64).
    if (std.ascii.eqlIgnoreCase(t, "DOUBLE") or std.ascii.eqlIgnoreCase(t, "DOUBLE PRECISION") or
        std.ascii.eqlIgnoreCase(t, "FLOAT8") or std.mem.eql(u8, t, "Float64"))
    {
        return .f64;
    }
    if (std.ascii.eqlIgnoreCase(t, "FLOAT") or std.ascii.eqlIgnoreCase(t, "REAL") or
        std.ascii.eqlIgnoreCase(t, "FLOAT4") or std.mem.eql(u8, t, "Float32"))
    {
        return .f32;
    }

    // Signed integers (exact width; no cross-width or signed/unsigned collapsing).
    if (std.ascii.eqlIgnoreCase(t, "HUGEINT") or std.mem.eql(u8, t, "int128") or std.mem.eql(u8, t, "Int128")) {
        return .i128;
    }
    if (std.ascii.eqlIgnoreCase(t, "BIGINT") or std.mem.eql(u8, t, "int64") or std.mem.eql(u8, t, "Int64")) {
        return .i64;
    }
    if (std.ascii.eqlIgnoreCase(t, "INTEGER") or std.ascii.eqlIgnoreCase(t, "INT") or
        std.ascii.eqlIgnoreCase(t, "INT4") or std.mem.eql(u8, t, "int32") or std.mem.eql(u8, t, "Int32"))
    {
        return .i32;
    }
    if (std.ascii.eqlIgnoreCase(t, "SMALLINT") or std.ascii.eqlIgnoreCase(t, "INT2") or
        std.mem.eql(u8, t, "int16") or std.mem.eql(u8, t, "Int16"))
    {
        return .i16;
    }
    if (std.ascii.eqlIgnoreCase(t, "TINYINT") or std.ascii.eqlIgnoreCase(t, "INT1") or
        std.mem.eql(u8, t, "int8") or std.mem.eql(u8, t, "Int8"))
    {
        return .i8;
    }

    // Unsigned integers (exact width and signedness).
    if (std.ascii.eqlIgnoreCase(t, "UBIGINT") or std.mem.eql(u8, t, "uint64") or std.mem.eql(u8, t, "UInt64")) {
        return .u64;
    }
    if (std.ascii.eqlIgnoreCase(t, "UINTEGER") or std.mem.eql(u8, t, "uint32") or std.mem.eql(u8, t, "UInt32")) {
        return .u32;
    }
    if (std.ascii.eqlIgnoreCase(t, "USMALLINT") or std.mem.eql(u8, t, "uint16") or std.mem.eql(u8, t, "UInt16")) {
        return .u16;
    }
    if (std.ascii.eqlIgnoreCase(t, "UTINYINT") or std.mem.eql(u8, t, "uint8") or std.mem.eql(u8, t, "UInt8")) {
        return .u8;
    }

    // Strings, booleans, dates.
    if (isVarcharType(t) or std.mem.eql(u8, t, "large_string") or std.mem.eql(u8, t, "utf8") or
        std.mem.eql(u8, t, "large_utf8") or std.mem.eql(u8, t, "Utf8"))
    {
        return .varchar;
    }
    if (isBoolType(t)) return .boolean;
    if (std.ascii.eqlIgnoreCase(t, "DATE") or std.mem.eql(u8, t, "date32") or std.mem.eql(u8, t, "date32[day]")) {
        return .date;
    }

    // Timestamps (unit-exact).
    if (std.ascii.eqlIgnoreCase(t, "TIMESTAMP") or std.ascii.eqlIgnoreCase(t, "TIMESTAMP_US") or
        std.mem.eql(u8, t, "timestamp[us]") or std.mem.eql(u8, t, "Datetime(time_unit='us', time_zone=None)"))
    {
        return .ts_us;
    }
    if (std.ascii.eqlIgnoreCase(t, "TIMESTAMP_MS") or std.mem.eql(u8, t, "timestamp[ms]") or
        std.mem.eql(u8, t, "Datetime(time_unit='ms', time_zone=None)"))
    {
        return .ts_ms;
    }
    if (std.ascii.eqlIgnoreCase(t, "TIMESTAMP_NS") or std.mem.eql(u8, t, "timestamp[ns]") or
        std.mem.eql(u8, t, "Datetime(time_unit='ns', time_zone=None)"))
    {
        return .ts_ns;
    }
    if (std.ascii.eqlIgnoreCase(t, "TIMESTAMP_S") or std.mem.eql(u8, t, "timestamp[s]") or
        std.mem.eql(u8, t, "Datetime(time_unit='s', time_zone=None)"))
    {
        return .ts_s;
    }

    // Decimals (exact precision and scale).
    return parseDecimalParams(t);
}

fn engineTypeMatchesSql(got_ty: []const u8, sql_ty: []const u8) bool {
    const got = parseCanonicalType(got_ty) orelse return false;
    const want = parseCanonicalType(sql_ty) orelse return false;
    return std.meta.eql(got, want);
}

fn unwrapReadbackCell(v: std.json.Value) std.json.Value {
    if (v == .object and v.object.count() == 1) {
        if (v.object.get("$dec")) |s| if (s == .string) return .{ .number_string = s.string };
        if (v.object.get("$float")) |s| if (s == .string) return .{ .string = s.string };
        if (v.object.get("$ts")) |s| if (s == .string) return .{ .string = s.string };
        if (v.object.get("$date")) |s| if (s == .string) return .{ .string = s.string };
    }
    return v;
}

fn validatePinRowAndExact(
    in: Inputs,
    row_v: std.json.Value,
    exact_v: std.json.Value,
    col_types: []const ColumnType,
    is_float_agg: []const bool,
    float_prec: []const ?compare.FloatPrecision,
    label: []const u8,
    idx: usize,
) !Reason {
    if (row_v != .object) return fail(in, "malformed pin: {s} {d} row is not an object", .{ label, idx });
    if (exact_v != .object) return fail(in, "malformed pin: {s} {d} exact_row is not an object", .{ label, idx });
    const row_obj = row_v.object;
    const exact_obj = exact_v.object;
    if (row_obj.count() != col_types.len) return fail(in, "malformed pin: {s} {d} has {d} columns, schema {d}", .{
        label, idx, row_obj.count(), col_types.len,
    });
    for (row_obj.keys(), col_types) |k, ct| {
        if (!std.mem.eql(u8, k, ct.name)) return fail(in, "malformed pin: {s} {d} column {s}, schema {s}", .{
            label, idx, k, ct.name,
        });
    }
    // Reject unexpected keys in exact_row.
    for (exact_obj.keys()) |ek| {
        const known = for (col_types, 0..) |ct, c| {
            if (is_float_agg[c] and std.mem.eql(u8, ct.name, ek)) break true;
        } else false;
        if (!known) return fail(in, "malformed pin: {s} {d} exact_row has non-aggregate column {s}", .{ label, idx, ek });
    }
    for (col_types, 0..) |ct, c| {
        const cell_raw = row_obj.get(ct.name).?;
        if (is_float_agg[c]) {
            const ex_cell = exact_obj.get(ct.name) orelse return fail(in, "malformed pin: {s} {d} lacks exact {s}", .{
                label, idx, ct.name,
            });
            if (ex_cell == .null) {
                if (cell_raw != .null) return fail(in, "malformed pin: {s} {d} {s} row non-null vs exact null", .{
                    label, idx, ct.name,
                });
                continue;
            }
            if (ex_cell != .string) return fail(in, "malformed pin: {s} {d} {s} exact ref must be string or null", .{
                label, idx, ct.name,
            });
            const ex_text = ex_cell.string;
            if (isNonFiniteToken(ex_text)) {
                const g = parsePinnedExactCell(cell_raw, ct.type, false) catch
                    return fail(in, "malformed pin: {s} {d} {s} bad non-finite pin value", .{ label, idx, ct.name });
                const e = try compare.fromOracle(.{ .string = ex_text }, ct.type);
                if (!compare.same(g, e)) return fail(in, "malformed pin: {s} {d} {s} contradicts exact {s}", .{
                    label, idx, ct.name, ex_text,
                });
                continue;
            }
            const consistent = compare.observedMatchesExactRounded(in.arena, cell_raw, ex_text, float_prec[c].?) catch
                return fail(in, "malformed pin: {s} {d} {s} invalid exact rational {s}", .{ label, idx, ct.name, ex_text });
            if (!consistent) return fail(in, "malformed pin: {s} {d} {s} pinned display contradicts exact {s}", .{
                label, idx, ct.name, ex_text,
            });
        } else if (compare.isFloatType(ct.type)) {
            const txt_opt = exactFloatTextOf(in.arena, cell_raw, false) catch
                return fail(in, "malformed pin: {s} {d} {s} invalid float value", .{ label, idx, ct.name });
            if (txt_opt) |txt| if (!isNonFiniteToken(txt)) {
                _ = compare.parseRational(in.arena, txt) catch
                    return fail(in, "malformed pin: {s} {d} {s} invalid float value {s}", .{ label, idx, ct.name, txt });
            };
        } else {
            _ = parsePinnedExactCell(cell_raw, ct.type, false) catch
                return fail(in, "malformed pin: {s} {d} {s} invalid value for {s}", .{ label, idx, ct.name, ct.type });
        }
    }
    return null;
}

fn checkPinnedFloatAggRow(
    in: Inputs,
    row: std.json.ObjectMap,
    want_row: std.json.Value,
    exact_row: std.json.Value,
    col_types: []const ColumnType,
    is_float_agg: []const bool,
    float_prec: []const ?compare.FloatPrecision,
    max_ulps: u32,
    text_numbers: bool,
    row_idx: usize,
) !Reason {
    for (col_types, 0..) |ct, c| {
        const got_raw = row.get(ct.name) orelse return fail(in, "row {d} lacks {s}", .{ row_idx, ct.name });
        if (is_float_agg[c]) {
            const exact_v = exact_row.object.get(ct.name) orelse return error.MissingExactRef;
            if (exact_v == .null) {
                if (got_raw != .null) {
                    const g = compare.fromZpq(got_raw, compare.laneOf(ct.type)) catch Val{ .text = "<bad>" };
                    return fail(in, "row {d} {s}: got={s} exact=null", .{ row_idx, ct.name, compare.show(in.arena, g) });
                }
                continue;
            }
            if (exact_v != .string) return error.BadExactRef;
            const exact_text = exact_v.string;
            if (isNonFiniteToken(exact_text)) {
                const g = parsePinnedExactCell(got_raw, ct.type, text_numbers) catch
                    return fail(in, "row {d} {s}: bad non-finite value", .{ row_idx, ct.name });
                const e = try compare.fromOracle(.{ .string = exact_text }, ct.type);
                if (!compare.same(g, e)) return fail(in, "row {d} {s}: got={s} exact={s}", .{
                    row_idx, ct.name, compare.show(in.arena, g), exact_text,
                });
                continue;
            }
            const ok = try compare.observedWithinUlps(
                in.arena,
                got_raw,
                exact_text,
                float_prec[c].?,
                max_ulps,
                text_numbers,
            );
            if (!ok) {
                return fail(in, "row {d} {s}: got={s} outside {d} ULP of exact={s}", .{
                    row_idx, ct.name, showJsonScalar(in.arena, got_raw), max_ulps, exact_text,
                });
            }
        } else if (compare.isFloatType(ct.type)) {
            const want_raw = want_row.object.get(ct.name) orelse return error.MissingPinnedColumn;
            const eq = exactNonAggFloatEqual(in.arena, got_raw, want_raw, text_numbers) catch
                return fail(in, "row {d} {s}: bad or cross-type value for {s}", .{ row_idx, ct.name, ct.type });
            if (!eq) return fail(in, "row {d} {s}: got={s} pinned={s}", .{
                row_idx, ct.name, showJsonScalar(in.arena, got_raw), showJsonScalar(in.arena, want_raw),
            });
        } else {
            const want_raw = want_row.object.get(ct.name) orelse return error.MissingPinnedColumn;
            const g = parsePinnedExactCell(got_raw, ct.type, text_numbers) catch
                return fail(in, "row {d} {s}: bad or cross-type value for {s}", .{ row_idx, ct.name, ct.type });
            const e = try parsePinnedExactCell(want_raw, ct.type, false);
            if (!compare.same(g, e)) return fail(in, "row {d} {s}: got={s} pinned={s}", .{
                row_idx, ct.name, compare.show(in.arena, g), compare.show(in.arena, e),
            });
        }
    }
    return null;
}

fn compareKeyOrder(a: Val, b: Val) !std.math.Order {
    if (a == .null and b == .null) return .eq;
    if (a == .null) return .gt; // NULLS LAST
    if (b == .null) return .lt;
    if (a == .int and b == .int) return std.math.order(a.int, b.int);
    if (a == .text and b == .text) return std.mem.order(u8, a.text, b.text);
    if (a == .boolean and b == .boolean) return std.math.order(@intFromBool(a.boolean), @intFromBool(b.boolean));
    return error.UnsupportedSecondaryKeyType;
}

const TopNCandidate = struct {
    key_canon: []const u8,
    key_val: Val,
    row: std.json.Value,
    exact: std.json.Value,
    exact_val: ?compare.Rational,
    in_want: bool,
    is_boundary_peer: bool = false,
};

fn sortCandidatesByExactAsc(arena: Allocator, items: []*const TopNCandidate) !void {
    // Insertion sort (small boundary peer sets); avoids hiding allocator errors in std.mem.sort comparator.
    var i: usize = 1;
    while (i < items.len) : (i += 1) {
        const cur = items[i];
        var j = i;
        while (j > 0) : (j -= 1) {
            const ord = try compare.rationalCmp(arena, items[j - 1].exact_val.?, cur.exact_val.?);
            if (ord != .gt) break;
            items[j] = items[j - 1];
        }
        items[j] = cur;
    }
}

fn modePinnedFloatAgg(in: Inputs, spec: Spec, want_rows: []const std.json.Value, policy: FloatAggPolicy) !Reason {
    if (policy.max_ulps != fixed_float_agg_ulps) return fail(
        in,
        "invalid pin: max_ulps={d}, ruling fixes {d}",
        .{ policy.max_ulps, fixed_float_agg_ulps },
    );
    const col_types = spec.column_types orelse return fail(in, "malformed pin: missing column_types", .{});
    if (col_types.len == 0) return fail(in, "malformed pin: empty column_types", .{});
    if (policy.columns.len == 0) return fail(in, "malformed pin: empty float_agg.columns", .{});
    if (policy.exact_rows.len != want_rows.len) return fail(
        in,
        "malformed pin: exact_rows={d}, rows={d}",
        .{ policy.exact_rows.len, want_rows.len },
    );

    // Reject duplicate column_types names.
    var seen_cols = std.StringHashMap(void).init(in.arena);
    for (col_types) |ct| {
        if (seen_cols.contains(ct.name)) return fail(in, "malformed pin: duplicate column_types {s}", .{ct.name});
        try seen_cols.put(ct.name, {});
    }

    const is_float_agg = try in.arena.alloc(bool, col_types.len);
    const float_prec = try in.arena.alloc(?compare.FloatPrecision, col_types.len);
    @memset(is_float_agg, false);
    for (col_types, 0..) |ct, c| float_prec[c] = compare.floatPrecisionOf(ct.type);

    for (policy.columns) |col_name| {
        const idx = for (col_types, 0..) |ct, c| {
            if (std.mem.eql(u8, ct.name, col_name)) break c;
        } else return fail(in, "malformed pin: unknown float_agg column {s}", .{col_name});
        if (float_prec[idx] == null) return fail(in, "malformed pin: non-float column {s} in float_agg", .{col_name});
        if (is_float_agg[idx]) return fail(in, "malformed pin: duplicate float_agg column {s}", .{col_name});
        is_float_agg[idx] = true;
    }

    // Validate every pinned row and exact_row up front (rejects malformed or contradictory pins safely).
    for (want_rows, policy.exact_rows, 0..) |w, ex, i| {
        if (try validatePinRowAndExact(in, w, ex, col_types, is_float_agg, float_prec, "row", i)) |why| return why;
    }

    // Read observed rows from Parquet (with physical Arrow schema verification) or JSONL.
    var z: []std.json.ObjectMap = undefined;
    if (in.path.len != 0) {
        const rb = readback(in, in.path, &.{}) catch return fail(in, "parquet readback failed: {s}", .{last_refusal});
        if (rb.names.len != col_types.len) return fail(in, "parquet schema: {d} columns, want {d}", .{
            rb.names.len, col_types.len,
        });
        for (rb.names, rb.types, col_types) |got_name, got_ty, ct| {
            if (!std.mem.eql(u8, got_name, ct.name)) return fail(in, "parquet schema: column {s}, want {s}", .{
                got_name, ct.name,
            });
            if (!engineTypeMatchesSql(got_ty, ct.type)) return fail(
                in,
                "parquet schema: column {s} has physical type {s}, want {s}",
                .{ ct.name, got_ty, ct.type },
            );
        }
        z = try in.arena.alloc(std.json.ObjectMap, rb.rows.len);
        for (rb.rows, 0..) |rb_row, r| {
            if (rb_row != .array or rb_row.array.items.len != rb.names.len) return fail(in, "bad readback row {d}", .{r});
            var obj: std.json.ObjectMap = .empty;
            for (rb.names, rb_row.array.items) |name, cell| {
                try obj.put(in.arena, name, unwrapReadbackCell(cell));
            }
            z[r] = obj;
        }
    } else {
        if (spec.observed_schema) |obs_schema| {
            if (obs_schema.len != col_types.len) return fail(in, "observed schema: {d} columns, want {d}", .{
                obs_schema.len, col_types.len,
            });
            for (obs_schema, col_types) |got_ct, want_ct| {
                if (!std.mem.eql(u8, got_ct.name, want_ct.name)) return fail(
                    in,
                    "observed schema: column {s}, want {s}",
                    .{ got_ct.name, want_ct.name },
                );
                if (!engineTypeMatchesSql(got_ct.type, want_ct.type)) return fail(
                    in,
                    "observed schema: column {s} has type {s}, want {s}",
                    .{ want_ct.name, got_ct.type, want_ct.type },
                );
            }
        } else if (spec.require_observed_schema) {
            return fail(in, "missing observed schema evidence for float_agg JSON answer", .{});
        }
        z = zpqRows(in) catch return fail(in, "observed output is not valid JSON objects", .{});
    }

    if (z.len != want_rows.len) return fail(in, "zpq={d} rows pinned={d}", .{ z.len, want_rows.len });

    // Strict schema check: exact column count, names, and column order on every row.
    for (z, 0..) |row, i| {
        const keys = row.keys();
        if (keys.len != col_types.len) return fail(in, "row {d}: {d} columns, want {d}", .{ i, keys.len, col_types.len });
        for (keys, col_types) |got_name, ct| {
            if (!std.mem.eql(u8, got_name, ct.name)) return fail(
                in,
                "row {d}: column {s}, want {s}",
                .{ i, got_name, ct.name },
            );
        }
    }

    if (policy.top_n == null) {
        for (z, want_rows, policy.exact_rows, 0..) |row, w, ex, i| {
            if (try checkPinnedFloatAggRow(
                in,
                row,
                w,
                ex,
                col_types,
                is_float_agg,
                float_prec,
                fixed_float_agg_ulps,
                spec.text_numbers,
                i,
            )) |why| return why;
        }
        return null;
    }

    const top_n = policy.top_n.?;
    if (want_rows.len == 0) return null;

    const key_idx = for (col_types, 0..) |ct, c| {
        if (std.mem.eql(u8, ct.name, top_n.key_column)) break c;
    } else return fail(in, "malformed pin: unknown top_n key_column {s}", .{top_n.key_column});
    const val_idx = for (col_types, 0..) |ct, c| {
        if (std.mem.eql(u8, ct.name, top_n.value_column)) break c;
    } else return fail(in, "malformed pin: unknown top_n value_column {s}", .{top_n.value_column});
    if (!is_float_agg[val_idx]) return fail(in, "malformed pin: top_n value_column {s} must be float_agg", .{top_n.value_column});
    const val_prec = float_prec[val_idx].?;
    const key_ty = col_types[key_idx].type;

    for (top_n.peers, 0..) |peer, pi| {
        if (try validatePinRowAndExact(in, peer.row, peer.exact, col_types, is_float_agg, float_prec, "peer", pi)) |why|
            return why;
    }

    var cand_map = std.StringHashMap(*TopNCandidate).init(in.arena);
    const want_cands = try in.arena.alloc(*TopNCandidate, want_rows.len);

    for (want_rows, policy.exact_rows, 0..) |w, ex, i| {
        const key_val = try parsePinnedExactCell(w.object.get(top_n.key_column).?, key_ty, false);
        const key_canon = try compare.canon(in.arena, key_val);
        if (cand_map.contains(key_canon)) return fail(in, "malformed pin: duplicate top_n key {s}", .{key_canon});
        const ex_val_raw = ex.object.get(top_n.value_column).?;
        const exact_val: ?compare.Rational = switch (ex_val_raw) {
            .null => null,
            .string => |s| try compare.parseRational(in.arena, s),
            else => return fail(in, "malformed pin: bad exact value at row {d}", .{i}),
        };
        const cand = try in.arena.create(TopNCandidate);
        cand.* = .{
            .key_canon = key_canon,
            .key_val = key_val,
            .row = w,
            .exact = ex,
            .exact_val = exact_val,
            .in_want = true,
        };
        want_cands[i] = cand;
        try cand_map.put(key_canon, cand);

        if (i > 0) {
            const prev_ev = want_cands[i - 1].exact_val orelse return fail(in, "malformed pin: null exact rank", .{});
            const cur_ev = cand.exact_val orelse return fail(in, "malformed pin: null exact rank", .{});
            const ord = try compare.rationalCmp(in.arena, prev_ev, cur_ev);
            const bad_order = if (top_n.descending) ord == .lt else ord == .gt;
            if (bad_order) return fail(in, "malformed pin: want_rows not sorted at row {d}", .{i});
            if (top_n.secondary_key_asc and ord == .eq) {
                if ((try compareKeyOrder(want_cands[i - 1].key_val, cand.key_val)) != .lt) {
                    return fail(in, "malformed pin: want_rows tie key order violated at row {d}", .{i});
                }
            }
        }
    }

    const cutoff_exact = want_cands[want_cands.len - 1].exact_val orelse
        return fail(in, "malformed pin: null cutoff exact value", .{});

    // Register authorized independent outside peer candidates.
    for (top_n.peers, 0..) |peer, pi| {
        const key_val = try parsePinnedExactCell(peer.row.object.get(top_n.key_column).?, key_ty, false);
        const key_canon = try compare.canon(in.arena, key_val);
        if (cand_map.contains(key_canon)) {
            const existing = cand_map.get(key_canon).?;
            if (!compare.jsonEqual(existing.row, peer.row) or !compare.jsonEqual(existing.exact, peer.exact)) {
                return fail(in, "malformed pin: peer {d} conflicts with existing candidate {s}", .{ pi, key_canon });
            }
            continue;
        }
        const ex_val_raw = peer.exact.object.get(top_n.value_column).?;
        const exact_val: ?compare.Rational = switch (ex_val_raw) {
            .null => null,
            .string => |s| try compare.parseRational(in.arena, s),
            else => return fail(in, "malformed pin: bad exact value at peer {d}", .{pi}),
        };
        const cand = try in.arena.create(TopNCandidate);
        cand.* = .{
            .key_canon = key_canon,
            .key_val = key_val,
            .row = peer.row,
            .exact = peer.exact,
            .exact_val = exact_val,
            .in_want = false,
        };
        try cand_map.put(key_canon, cand);
    }

    // Mark boundary peers: exact value within fixed 4 ULP of the exact cutoff.
    var cand_it = cand_map.valueIterator();
    while (cand_it.next()) |cand_ptr| {
        const cand = cand_ptr.*;
        if (cand.exact_val) |ev| {
            cand.is_boundary_peer = try compare.rationalsWithinUlps(
                in.arena,
                ev,
                cutoff_exact,
                val_prec,
                fixed_float_agg_ulps,
            );
        }
    }

    // Mandatory interior prefix: all exact top-N rows strictly outside the cutoff peer band.
    var mandatory: std.ArrayList(*const TopNCandidate) = .empty;
    var seen_peer = false;
    for (want_cands) |cand| {
        if (cand.is_boundary_peer) {
            seen_peer = true;
        } else {
            if (seen_peer) return fail(in, "malformed pin: non-contiguous boundary band", .{});
            try mandatory.append(in.arena, cand);
        }
    }
    const m_len = mandatory.items.len;

    // Validate observed rows: membership, uniqueness, per-cell values, and displayed SQL order.
    var seen_keys = std.StringHashMap(void).init(in.arena);
    const obs_cands = try in.arena.alloc(*const TopNCandidate, z.len);
    const obs_disp_vals = try in.arena.alloc(?f64, z.len);

    for (z, 0..) |row, i| {
        const key_raw = row.get(top_n.key_column).?;
        const key_val = parsePinnedExactCell(key_raw, key_ty, spec.text_numbers) catch
            return fail(in, "row {d} {s}: bad or cross-type key value", .{ i, top_n.key_column });
        const key_canon = try compare.canon(in.arena, key_val);
        if (seen_keys.contains(key_canon)) return fail(in, "row {d}: duplicate key {s}", .{ i, key_canon });
        try seen_keys.put(key_canon, {});

        const cand = cand_map.get(key_canon) orelse return fail(
            in,
            "row {d}: unauthorized group {s}",
            .{ i, compare.show(in.arena, key_val) },
        );
        if (!cand.in_want and !cand.is_boundary_peer) return fail(
            in,
            "row {d}: non-boundary peer {s} outside {d} ULP of cutoff",
            .{ i, compare.show(in.arena, key_val), fixed_float_agg_ulps },
        );
        if (try checkPinnedFloatAggRow(
            in,
            row,
            cand.row,
            cand.exact,
            col_types,
            is_float_agg,
            float_prec,
            fixed_float_agg_ulps,
            spec.text_numbers,
            i,
        )) |why| return why;

        obs_cands[i] = cand;
        obs_disp_vals[i] = compare.parseObservedFloat(row.get(top_n.value_column).?, val_prec, spec.text_numbers) catch
            return fail(in, "row {d} {s}: non-finite displayed rank value", .{ i, top_n.value_column });

        if (i > 0) {
            const prev_v = obs_disp_vals[i - 1];
            const cur_v = obs_disp_vals[i];
            if (prev_v == null and cur_v != null) return fail(in, "row {d}: NULL ranked before finite value", .{i});
            if (prev_v != null and cur_v != null) {
                const a_f = prev_v.?;
                const b_f = cur_v.?;
                const bad_val_order = if (top_n.descending) a_f < b_f else a_f > b_f;
                if (bad_val_order) return fail(in, "row {d}: displayed order violated on {s}", .{ i, top_n.value_column });
                if (top_n.secondary_key_asc and a_f == b_f) {
                    const kord = try compareKeyOrder(obs_cands[i - 1].key_val, obs_cands[i].key_val);
                    if (kord != .lt) return fail(in, "row {d}: displayed secondary key order violated on {s}", .{
                        i, top_n.key_column,
                    });
                }
            }
        }
    }

    // Check mandatory interior prefix placement and strict interior order.
    for (0..m_len) |i| {
        if (obs_cands[i].is_boundary_peer) return fail(in, "row {d}: boundary peer placed ahead of mandatory interior", .{i});
        if (top_n.secondary_key_asc) {
            if (!std.mem.eql(u8, obs_cands[i].key_canon, mandatory.items[i].key_canon)) {
                return fail(in, "row {d}: interior key {s}, want {s}", .{
                    i, compare.show(in.arena, obs_cands[i].key_val), compare.show(in.arena, mandatory.items[i].key_val),
                });
            }
        } else {
            const got_ev = obs_cands[i].exact_val orelse return fail(in, "row {d}: missing exact rank value", .{i});
            const want_ev = mandatory.items[i].exact_val orelse return fail(in, "row {d}: missing exact rank value", .{i});
            if ((try compare.rationalCmp(in.arena, got_ev, want_ev)) != .eq) {
                return fail(in, "row {d}: interior rank mismatch for key {s}", .{
                    i, compare.show(in.arena, obs_cands[i].key_val),
                });
            }
        }
    }

    for (mandatory.items) |mc| {
        if (!seen_keys.contains(mc.key_canon)) return fail(in, "missing mandatory group {s}", .{
            compare.show(in.arena, mc.key_val),
        });
    }

    // Check boundary peer swaps (direct pairwise <= 4 ULP, preventing transitive widening).
    var entered: std.ArrayList(*const TopNCandidate) = .empty;
    var displaced: std.ArrayList(*const TopNCandidate) = .empty;
    for (obs_cands[m_len..]) |cand| {
        if (!cand.is_boundary_peer) return fail(in, "boundary suffix contains non-peer {s}", .{
            compare.show(in.arena, cand.key_val),
        });
        if (!cand.in_want) try entered.append(in.arena, cand);
    }
    for (want_cands[m_len..]) |cand| {
        if (!seen_keys.contains(cand.key_canon)) try displaced.append(in.arena, cand);
    }
    if (entered.items.len != displaced.items.len) return fail(in, "boundary swap count mismatch", .{});
    try sortCandidatesByExactAsc(in.arena, entered.items);
    try sortCandidatesByExactAsc(in.arena, displaced.items);
    for (entered.items, displaced.items) |inc, out| {
        const ok = try compare.rationalsWithinUlps(
            in.arena,
            inc.exact_val.?,
            out.exact_val.?,
            val_prec,
            fixed_float_agg_ulps,
        );
        if (!ok) return fail(in, "boundary swap {s} <-> {s} exceeds {d} ULP", .{
            compare.show(in.arena, inc.key_val), compare.show(in.arena, out.key_val), fixed_float_agg_ulps,
        });
    }

    // Pairwise order within the boundary suffix:
    // - Two retained top-N members (both `in_want`) NEVER invert their exact reference order, even within 4 ULP of
    //   cutoff (the ruling permits near-tie swaps only for an actual cutoff membership exchange).
    // - Pairs involving an incoming cutoff substitution (`!in_want`) may invert only if directly <= 4 ULP apart.
    // - Exact ties always obey `secondary_key_asc` when declared.
    for (m_len..z.len) |i| {
        for (i + 1..z.len) |j| {
            const x = obs_cands[i].exact_val.?;
            const y = obs_cands[j].exact_val.?;
            const ord = try compare.rationalCmp(in.arena, x, y);
            const inverted = if (top_n.descending) ord == .lt else ord == .gt;
            if (inverted) {
                if (obs_cands[i].in_want and obs_cands[j].in_want) {
                    return fail(in, "retained top-N order inverted: {s} before {s}", .{
                        compare.show(in.arena, obs_cands[i].key_val),
                        compare.show(in.arena, obs_cands[j].key_val),
                    });
                }
                if (!try compare.rationalsWithinUlps(in.arena, x, y, val_prec, fixed_float_agg_ulps)) {
                    return fail(in, "boundary order inversion {s} before {s} exceeds {d} ULP", .{
                        compare.show(in.arena, obs_cands[i].key_val),
                        compare.show(in.arena, obs_cands[j].key_val),
                        fixed_float_agg_ulps,
                    });
                }
            }
            if (top_n.secondary_key_asc and ord == .eq) {
                if ((try compareKeyOrder(obs_cands[i].key_val, obs_cands[j].key_val)) != .lt) {
                    return fail(in, "boundary exact tie violates secondary key order: {s} before {s}", .{
                        compare.show(in.arena, obs_cands[i].key_val),
                        compare.show(in.arena, obs_cands[j].key_val),
                    });
                }
            }
        }
    }

    return null;
}

/// Corpus rows compare exactly: a float column's values at its own width (f16, f32, f64), so the shortest decimal
/// zpq prints and the wider double the oracle prints of the same stored value agree, and nothing else does.
fn corpusRows(in: Inputs, got: []const []const Val, want: []const []const Val, widths: []const u8) !Reason {
    if (got.len != want.len) return fail(in, "zpq={d} rows oracle={d}", .{ got.len, want.len });
    var nan: usize = 0;
    for (got, want, 0..) |g, w, r| for (g, w, widths, 0..) |a, b, width, c| {
        const equal = if (a == .special or b == .special)
            a == .special and b == .special and a.special == b.special
        else if (width != 64 and isNumber(a) and isNumber(b))
            atWidth(a, width) == atWidth(b, width)
        else
            std.mem.eql(u8, try compare.exactKey(in.arena, a, &nan), try compare.exactKey(in.arena, b, &nan));
        if (!equal) return fail(in, "row {d} column {d}: zpq={s} oracle={s}", .{
            r,
            c,
            compare.show(in.arena, a),
            compare.show(in.arena, b),
        });
    };
    return null;
}

fn isNumber(v: Val) bool {
    return v == .int or v == .dec or v == .float;
}

fn atWidth(v: Val, width: u8) u64 {
    const f: f64 = switch (v) {
        .int => |n| compare.bigToFloat(n),
        .dec => |d| compare.decToFloat(d),
        .float => |x| x,
        else => unreachable,
    };
    if (width == 16) return @as(u16, @bitCast(@as(f16, @floatCast(f))));
    return @as(u32, @bitCast(@as(f32, @floatCast(f))));
}

fn widthOf(type_name: []const u8, annotation: []const u8) u8 {
    if (std.mem.indexOf(u8, annotation, "Float16") != null or std.mem.eql(u8, type_name, "halffloat")) return 16;
    if (std.ascii.eqlIgnoreCase(type_name, "FLOAT") or std.mem.eql(u8, type_name, "float")) return 32;
    return 64;
}

/// ClickBench's rule: rows equal position by position (exact values); without LIMIT, the same
/// multiset; with LIMIT, a cut through tied sort keys may pick any tied rows, so every zpq row must be a row of the
/// oracle's whole answer (exactly). A DATE the oracle's view makes of stored days is compared as those days.
fn modeTiedRows(in: Inputs, spec: Spec) !Reason {
    if (spec.ranks) |ranks| if (ranks.len == 0) return fail(in, "ranks is empty", .{});
    const t = oracleTable(in, spec) catch |err| return refusedReason(in, err);
    if (spec.double_sums) |bounds| for (bounds.columns) |col| {
        const i = indexOf(t.names, col) orelse return fail(in, "bound names {s}, which is not a column", .{col});
        if (!std.ascii.eqlIgnoreCase(t.types[i], "DOUBLE")) return fail(in, "bound on {s}, which is {s}", .{ col, t.types[i] });
    };
    const z = try zpqRows(in);
    const got = try in.arena.alloc([]Val, z.len);
    for (z, 0..) |row, i| {
        got[i] = try zpqValues(in, row, t.lanes);
        if (spec.text_numbers) for (row.values(), 0..) |v, c| if (v == .string and c < t.types.len and
            (isIntegerType(t.types[c]) or compare.isFloatType(t.types[c]) or std.ascii.startsWithIgnoreCase(t.types[c], "DECIMAL")))
        {
            got[i][c] = compare.fromOracle(v, t.types[c]) catch got[i][c];
        };
    }
    if (got.len != t.rows.len) return fail(in, "zpq={d} rows duck={d}", .{ got.len, t.rows.len });
    for (got, t.rows) |g, w| if (g.len != w.len) return fail(in, "shape differs", .{});
    // zpq prints a DATE as its day number and a TIMESTAMP as its stored integer (docs/output-format.md), other
    // engines as ISO text: both compare as days, or as the integer in the unit the oracle's type names.
    for (t.types, 0..) |ty, c| if (std.ascii.eqlIgnoreCase(ty, "DATE")) {
        for (t.rows) |row| row[c] = try toEpoch(row[c], ty);
        for (got) |row| row[c] = try toEpoch(row[c], ty);
    } else if (timestampUnit(ty)) |per_second| {
        for (t.rows) |row| row[c] = try timestampIn(row[c], per_second);
        for (got) |row| row[c] = try timestampIn(row[c], per_second);
    };
    const positional = for (got, t.rows) |g, w| {
        const equal = for (g, w, 0..) |a, b, c| {
            if (compare.same(a, b)) continue;
            const rank = for (spec.ranks orelse &.{}) |rc| {
                if (rc == c) break true;
            } else false;
            // A bound never relaxes a sort column, so a reversed order cannot pass on ulps.
            if (!rank) if (spec.double_sums) |bounds| if (c < t.names.len and a == .float and b == .float) {
                const is_dbl_col = for (bounds.columns) |col| {
                    if (std.mem.eql(u8, col, t.names[c])) break true;
                } else false;
                if (is_dbl_col and compare.withinUlps(a.float, b.float, bounds.max_ulps)) continue;
            };
            break false;
        } else true;
        if (!equal) break false;
    } else true;
    if (positional) return null;
    for (spec.ranks orelse &.{}) |c| {
        if (c >= t.names.len) return fail(in, "rank column {d} not in the answer", .{c});
        for (got, t.rows, 0..) |g, w, r| if (!compare.same(g[c], w[c])) return fail(in, "rank {s} differs at row " ++
            "{d}: {s} want {s}", .{ t.names[c], r, compare.show(in.arena, g[c]), compare.show(in.arena, w[c]) });
    }
    const sql = try oracleSql(in, spec);
    const upper = try std.ascii.allocUpperString(in.arena, sql);
    const cut = std.mem.lastIndexOf(u8, upper, " LIMIT ") orelse
        return compare.sameMultiset(in.arena, got, t.rows);
    // Membership in DuckDB, as the old check did: an unlimited answer can be every row of the input (Q32's 16M
    // groups), which zpq-check must never hold. Each distinct zpq row needs at least as many exact matches in the
    // whole answer as zpq printed copies of it.
    var q: std.ArrayList(u8) = .empty;
    try q.print(in.arena, "WITH whole AS ({s}), g AS (SELECT * FROM (VALUES ", .{sql[0..cut]});
    for (got, 0..) |row, r| {
        try q.appendSlice(in.arena, if (r == 0) "(" else ", (");
        for (row, t.types, 0..) |v, ty, c| {
            if (c != 0) try q.appendSlice(in.arena, ", ");
            if (!valueFits(v, ty)) return fail(in, "{s} does not fit {s}", .{ compare.show(in.arena, v), ty });
            try sqlLiteral(in.arena, &q, v, ty);
        }
        try q.append(in.arena, ')');
    }
    try q.appendSlice(in.arena, ") AS v(");
    for (t.names, 0..) |_, c| try q.print(in.arena, "{s}g{d}", .{ if (c == 0) "" else ", ", c });
    try q.appendSlice(in.arena, ")) SELECT count(*) AS missing FROM (SELECT *, count(*) AS n FROM g GROUP BY ALL) " ++
        "AS d WHERE d.n > (SELECT count(*) FROM whole w WHERE ");
    for (t.names, 0..) |name, c| {
        try q.print(in.arena, "{s}w.\"{s}\" IS NOT DISTINCT FROM d.g{d}", .{ if (c == 0) "" else " AND ", name, c });
    }
    try q.append(in.arena, ')');
    const m = duck(in, q.items) catch |err| return refusedReason(in, err);
    const missing = m.rows[0][0];
    if (missing != .int or missing.int != 0)
        return fail(in, "{s} zpq rows not in DuckDB's whole answer", .{compare.show(in.arena, missing)});
    return null;
}

fn bareSql(sql: []const u8) []const u8 {
    var s = std.mem.trim(u8, sql, " \t\r\n");
    while (s.len > 0 and s[s.len - 1] == ';') s = std.mem.trim(u8, s[0 .. s.len - 1], " \t\r\n");
    return s;
}

fn quoteIdent(arena: std.mem.Allocator, name: []const u8) ![]const u8 {
    var q: std.ArrayList(u8) = .empty;
    try q.append(arena, '"');
    for (name) |ch| {
        if (ch == '"') try q.append(arena, '"');
        try q.append(arena, ch);
    }
    try q.append(arena, '"');
    return q.items;
}

fn sqlString(arena: std.mem.Allocator, text: []const u8) ![]const u8 {
    var q: std.ArrayList(u8) = .empty;
    try q.append(arena, '\'');
    for (text) |ch| {
        if (ch == '\'') try q.append(arena, '\'');
        try q.append(arena, ch);
    }
    try q.append(arena, '\'');
    return q.items;
}

fn selectList(arena: std.mem.Allocator, cols: []const []const u8) ![]const u8 {
    var q: std.ArrayList(u8) = .empty;
    for (cols, 0..) |c, i| {
        if (i != 0) try q.appendSlice(arena, ", ");
        try q.appendSlice(arena, try quoteIdent(arena, c));
    }
    return q.items;
}

fn scalarCount(in: Inputs, sql: []const u8) !i64 {
    const t = try duck(in, sql);
    if (t.rows.len != 1 or t.rows[0].len < 1 or t.rows[0][0] != .int) return error.BadOracleValue;
    const n = t.rows[0][0].int;
    if (n > std.math.maxInt(i64) or n < std.math.minInt(i64)) return error.BadOracleValue;
    return @intCast(n);
}

/// Rows in `left` but not `right`, plus the reverse. Both arguments are complete SELECT statements.
fn diffCount(in: Inputs, left: []const u8, right: []const u8) !i64 {
    return scalarCount(in, try std.fmt.allocPrint(
        in.arena,
        "SELECT count(*) AS n FROM ((({s}) EXCEPT ALL ({s})) UNION ALL (({s}) EXCEPT ALL ({s})))",
        .{ left, right, right, left },
    ));
}

fn countOf(in: Inputs, source: []const u8) !i64 {
    return scalarCount(in, try std.fmt.allocPrint(in.arena, "SELECT count(*) AS n FROM ({s})", .{source}));
}

const Schema = struct { names: []const []const u8, types: []const []const u8 };

/// Names as the query wrote them. Wrapping it in a subquery renames a second `x` to `x_1`.
fn describeQuery(in: Inputs, sql: []const u8) !Schema {
    const t = try duck(in, try std.fmt.allocPrint(in.arena, "DESCRIBE {s}", .{sql}));
    return schemaColumns(in, t, "column_name", "column_type");
}

/// Top-level columns of the file's own Parquet schema, in file order. A nested field stays inside its parent.
fn describeFile(in: Inputs) !Schema {
    const t = try duck(in, try std.fmt.allocPrint(
        in.arena,
        "SELECT name, duckdb_type, num_children FROM parquet_schema({s}) ORDER BY column_id",
        .{try sqlString(in.arena, in.path)},
    ));
    if (t.rows.len == 0) return error.BadDescribe;
    const ni = indexOf(t.names, "name") orelse return error.BadDescribe;
    const ti = indexOf(t.names, "duckdb_type") orelse return error.BadDescribe;
    const ci = indexOf(t.names, "num_children") orelse return error.BadDescribe;
    const root = t.rows[0][ci];
    if (root != .int or root.int < 0) return error.BadDescribe;
    const n: usize = @intCast(root.int);
    const names = try in.arena.alloc([]const u8, n);
    const types_ = try in.arena.alloc([]const u8, n);
    var i: usize = 1;
    for (0..n) |k| {
        if (i >= t.rows.len or t.rows[i][ni] != .text or t.rows[i][ti] != .text) return error.BadDescribe;
        names[k] = t.rows[i][ni].text;
        types_[k] = t.rows[i][ti].text;
        i = try subtreeEnd(t.rows, ci, i);
    }
    return .{ .names = names, .types = types_ };
}

fn schemaColumns(in: Inputs, t: Table, name_col: []const u8, type_col: []const u8) !Schema {
    const ni = indexOf(t.names, name_col) orelse return error.BadDescribe;
    const ti = indexOf(t.names, type_col) orelse return error.BadDescribe;
    const names = try in.arena.alloc([]const u8, t.rows.len);
    const types_ = try in.arena.alloc([]const u8, t.rows.len);
    for (t.rows, 0..) |row, i| {
        if (row[ni] != .text or row[ti] != .text) return error.BadDescribe;
        names[i] = row[ni].text;
        types_[i] = row[ti].text;
    }
    return .{ .names = names, .types = types_ };
}

fn subtreeEnd(rows: []const []Val, children: usize, at: usize) error{BadDescribe}!usize {
    if (at >= rows.len) return error.BadDescribe;
    const n: usize = switch (rows[at][children]) {
        .int => |v| if (v < 0) return error.BadDescribe else @intCast(v),
        else => 0,
    };
    var i = at + 1;
    for (0..n) |_| i = try subtreeEnd(rows, children, i);
    return i;
}

fn isDecimalType(ty: []const u8) bool {
    const prefix = "DECIMAL";
    if (!std.mem.startsWith(u8, ty, prefix)) return false;
    if (ty.len == prefix.len) return true;
    if (ty[prefix.len] != '(' or ty[ty.len - 1] != ')') return false;
    var comma = false;
    var digits = false;
    for (ty[prefix.len + 1 .. ty.len - 1]) |ch| switch (ch) {
        '0'...'9' => digits = true,
        ' ' => if (!comma or digits) return false,
        ',' => {
            if (comma or !digits) return false;
            comma = true;
            digits = false;
        },
        else => return false,
    };
    return comma and digits;
}

fn parquetSource(in: Inputs) ![]const u8 {
    return std.fmt.allocPrint(in.arena, "SELECT * FROM read_parquet({s})", .{try sqlString(in.arena, in.path)});
}

fn isSortKey(spec: Spec, name: []const u8) bool {
    const keys = spec.order orelse return false;
    for (keys) |k| if (std.mem.eql(u8, k.column, name)) return true;
    return false;
}

fn isBoundCol(spec: Spec, name: []const u8) bool {
    const b = spec.bound orelse return false;
    for (b.columns) |c| if (std.mem.eql(u8, c, name)) return true;
    return false;
}

fn listedDifference(spec: Spec, column: []const u8, duck_ty: []const u8, written: []const u8) ?AcceptedDifference {
    for (spec.accept) |a| {
        if (a.why.len == 0) continue;
        if (std.mem.eql(u8, a.column, column) and std.mem.eql(u8, a.duck, duck_ty) and
            std.mem.eql(u8, a.written, written)) return a;
    }
    return null;
}

/// The type to cast this query column to, when the pair is one of the two accepted differences.
fn acceptedCast(spec: Spec, column: []const u8) ?[]const u8 {
    for (spec.accept) |a| {
        if (a.why.len == 0 or !std.mem.eql(u8, a.column, column)) continue;
        if (std.mem.eql(u8, a.duck, "DOUBLE") and isDecimalType(a.written)) return a.written;
        if (std.mem.eql(u8, a.duck, "HUGEINT") and std.mem.eql(u8, a.written, "BIGINT")) return "BIGINT";
    }
    return null;
}

fn pairAllowed(a: AcceptedDifference) bool {
    return (std.mem.eql(u8, a.duck, "DOUBLE") and isDecimalType(a.written)) or
        ((std.mem.eql(u8, a.duck, "HUGEINT") or std.mem.eql(u8, a.duck, "INTEGER")) and std.mem.eql(u8, a.written, "BIGINT"));
}

fn asF(v: Val) ?f64 {
    return switch (v) {
        .float => |f| f,
        .int => |n| blk: {
            const limit: i512 = 1 << 53;
            if (n > limit or n < -limit) return null;
            // LLVM on ARM cannot lower i512 directly. The guard makes i64 exact.
            break :blk @floatFromInt(@as(i64, @intCast(n)));
        },
        else => null,
    };
}

/// A bound sort column is still ordered in the file. Equal values are a tie. Nulls come last, as DuckDB sorts them.
fn follows(prev: Val, next: Val, desc: bool) bool {
    if (compare.same(prev, next)) return true;
    if (prev == .null) return false;
    if (next == .null) return true;
    const x = asF(prev) orelse return false;
    const y = asF(next) orelse return false;
    if (!std.math.isFinite(x) or !std.math.isFinite(y)) return false;
    return if (desc) x >= y else x <= y;
}

fn rowAgrees(spec: Spec, names: []const []const u8, a: []Val, b: []Val) bool {
    for (names, 0..) |name, i| {
        if (isBoundCol(spec, name) and !isSortKey(spec, name)) {
            if (a[i] == .null or b[i] == .null) return a[i] == .null and b[i] == .null;
            const x = asF(a[i]) orelse return false;
            const y = asF(b[i]) orelse return false;
            if (!compare.withinUlps(x, y, spec.bound.?.max_ulps)) return false;
            continue;
        }
        if (!compare.same(a[i], b[i])) return false;
    }
    return true;
}

fn queryField(v: std.json.Value, key: []const u8) ?[]const u8 {
    if (v != .object) return null;
    const field = v.object.get(key) orelse return null;
    return if (field == .string) field.string else null;
}

/// True when the query itself names that output column: an explicit alias, or a bare column reference.
/// A `SELECT *` expands to the columns it projects, and each of those is named. Read from DuckDB's parse tree.
fn columnNamed(in: Inputs, sql: []const u8, n: usize) ![]bool {
    const q = try std.fmt.allocPrint(
        in.arena,
        "SELECT json_serialize_sql({s})::VARCHAR AS tree",
        .{try sqlString(in.arena, sql)},
    );
    const t = try duck(in, q);
    if (t.rows.len != 1 or t.rows[0].len < 1 or t.rows[0][0] != .text) return error.BadDescribe;
    const tree = try compare.parse(in.arena, t.rows[0][0].text);
    const stmts = if (tree == .object) tree.object.get("statements") else null;
    if (stmts == null or stmts.? != .array or stmts.?.array.items.len == 0) return error.BadDescribe;
    var node = if (stmts.?.array.items[0] == .object) stmts.?.array.items[0].object.get("node") else null;
    if (node == null) return error.BadDescribe;
    var guard: u8 = 0;
    while (guard < 8) : (guard += 1) {
        const ty = queryField(node.?, "type") orelse return error.BadDescribe;
        if (std.mem.eql(u8, ty, "SELECT_NODE")) break;
        if (!std.mem.eql(u8, ty, "SET_OPERATION_NODE")) return error.BadDescribe;
        node = if (node.? == .object) node.?.object.get("left") else null;
        if (node == null) return error.BadDescribe;
    } else return error.BadDescribe;
    const list = if (node.? == .object) node.?.object.get("select_list") else null;
    if (list == null or list.? != .array) return error.BadDescribe;
    const items = list.?.array.items;
    var stars: usize = 0;
    var others: usize = 0;
    for (items) |item| {
        const ty = queryField(item, "type") orelse return error.BadDescribe;
        if (std.mem.eql(u8, ty, "STAR")) stars += 1 else others += 1;
    }
    if (stars > 1) return error.BadDescribe;
    if (stars == 0 and items.len != n) return error.BadDescribe;
    if (stars == 1 and others > n) return error.BadDescribe;
    const flags = try in.arena.alloc(bool, n);
    var k: usize = 0;
    for (items) |item| {
        const ty = queryField(item, "type") orelse return error.BadDescribe;
        if (std.mem.eql(u8, ty, "STAR")) {
            const width = n - others;
            @memset(flags[k..][0..width], true);
            k += width;
            continue;
        }
        if (k >= n) return error.BadDescribe;
        const alias = queryField(item, "alias") orelse "";
        flags[k] = alias.len != 0 or std.mem.eql(u8, ty, "COLUMN_REF");
        k += 1;
    }
    if (k != n) return error.BadDescribe;
    return flags;
}

fn schemasMatch(in: Inputs, spec: Spec, got: Schema, want: Schema, named: []const bool) !Reason {
    if (got.names.len != want.names.len or got.types.len != want.types.len or named.len != want.names.len) return fail(
        in,
        "columns {s} ({s}), the query has {s} ({s})",
        .{
            try std.mem.join(in.arena, ", ", got.names),
            try std.mem.join(in.arena, ", ", got.types),
            try std.mem.join(in.arena, ", ", want.names),
            try std.mem.join(in.arena, ", ", want.types),
        },
    );
    for (got.names, want.names, got.types, want.types, named) |gn, wn, gt, wt, by_query| {
        if (by_query and !std.mem.eql(u8, gn, wn)) return fail(in, "column {s}, the query has {s}", .{ gn, wn });
        if (std.mem.eql(u8, gt, wt)) continue;
        if (listedDifference(spec, wn, wt, gt)) |a| {
            if (pairAllowed(a)) continue;
            return fail(in, "accepted difference for {s} is {s} against {s}", .{ wn, a.duck, a.written });
        }
        return fail(in, "column {s} is {s}, the query is {s}", .{ wn, gt, wt });
    }
    return null;
}

/// zpq's rows against the query, loaded, so a tie can swap and a DOUBLE bound can move. Sort columns match exactly,
/// and a bounded sort column is ordered in the file with no slack.
fn checkLoaded(in: Inputs, file: []const u8, query: []const u8, spec: Spec) !Reason {
    const z = duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM ({s})", .{file})) catch |err|
        return refusedReason(in, err);
    const d = duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM ({s})", .{query})) catch |err|
        return refusedReason(in, err);
    if (z.rows.len != d.rows.len) return fail(in, "{d} rows, the query has {d}", .{ z.rows.len, d.rows.len });
    if (spec.order) |keys| {
        for (keys) |k| {
            const zi = indexOf(z.names, k.column) orelse return fail(in, "order not checked: {s}", .{k.column});
            const di = indexOf(d.names, k.column) orelse return fail(in, "order not checked: {s}", .{k.column});
            if (isBoundCol(spec, k.column)) {
                for (0..z.rows.len -| 1) |r| if (!follows(z.rows[r][zi], z.rows[r + 1][zi], k.desc))
                    return fail(in, "sort column {s} is out of order in the written file", .{k.column});
            }
            for (z.rows, d.rows, 0..) |zr, dr, r| if (!compare.same(zr[zi], dr[di])) return fail(
                in,
                "sort column {s} differs at row {d}",
                .{ k.column, r },
            );
        }
    }
    const keys = spec.order orelse &.{};
    var start: usize = 0;
    while (start < z.rows.len) {
        var end = start + 1;
        if (keys.len != 0) {
            while (end < z.rows.len) {
                var tied = true;
                for (keys) |k| {
                    const zi = indexOf(z.names, k.column).?;
                    if (!compare.same(z.rows[start][zi], z.rows[end][zi])) tied = false;
                }
                if (!tied) break;
                end += 1;
            }
        } else end = z.rows.len;
        var used = try in.arena.alloc(bool, end - start);
        @memset(used, false);
        for (z.rows[start..end]) |zr| {
            var found = false;
            for (d.rows[start..end], 0..) |dr, k| {
                if (used[k]) continue;
                if (!rowAgrees(spec, z.names, zr, dr)) continue;
                used[k] = true;
                found = true;
                break;
            }
            if (!found) return fail(in, "a row inside a tie differs", .{});
        }
        start = end;
    }
    return null;
}

fn coverRows(in: Inputs, file: []const u8, whole: []const u8, names: []const []const u8, spec: Spec) !Reason {
    const list = try selectList(in.arena, names);
    const z = duck(in, try std.fmt.allocPrint(in.arena, "SELECT {s} FROM ({s})", .{ list, file })) catch |err|
        return refusedReason(in, err);
    const w = duck(in, try std.fmt.allocPrint(in.arena, "SELECT {s} FROM ({s})", .{ list, whole })) catch |err|
        return refusedReason(in, err);
    var used = try in.arena.alloc(bool, w.rows.len);
    @memset(used, false);
    for (z.rows) |zr| {
        var found = false;
        for (w.rows, 0..) |wr, k| {
            if (used[k]) continue;
            if (!rowAgrees(spec, z.names, zr, wr)) continue;
            used[k] = true;
            found = true;
            break;
        }
        if (!found) return fail(in, "a written row is not in the whole answer", .{});
    }
    return null;
}

fn membershipGap(in: Inputs, file: []const u8, whole: []const u8, cols: []const []const u8) !i64 {
    var pred: std.ArrayList(u8) = .empty;
    for (cols, 0..) |c, i| {
        if (i != 0) try pred.appendSlice(in.arena, " AND ");
        const q = try quoteIdent(in.arena, c);
        try pred.print(in.arena, "w.{s} IS NOT DISTINCT FROM z.{s}", .{ q, q });
    }
    return scalarCount(in, try std.fmt.allocPrint(
        in.arena,
        "SELECT count(*) AS n FROM (SELECT {s}, count(*) AS __zpq_n FROM ({s}) GROUP BY ALL) z " ++
            "WHERE __zpq_n > (SELECT count(*) FROM ({s}) w WHERE {s})",
        .{ try selectList(in.arena, cols), file, whole, pred.items },
    ));
}

/// Give the query the file's column names, by position. Later checks select those names.
fn renameSource(in: Inputs, source: []const u8, names: []const []const u8) ![]const u8 {
    if (names.len == 0) return source;
    var q: std.ArrayList(u8) = .empty;
    try q.appendSlice(in.arena, "SELECT * FROM (");
    try q.appendSlice(in.arena, source);
    try q.appendSlice(in.arena, ") AS q(");
    for (names, 0..) |name, i| {
        if (i != 0) try q.appendSlice(in.arena, ", ");
        try q.appendSlice(in.arena, try quoteIdent(in.arena, name));
    }
    try q.append(in.arena, ')');
    return q.items;
}

/// Cast each accepted column to the type zpq wrote. `file_names` are the names on `source` (the file's names);
/// `query_names` are the names the accept list uses, in the same positions.
fn castSource(
    in: Inputs,
    spec: Spec,
    source: []const u8,
    file_names: []const []const u8,
    query_names: []const []const u8,
) ![]const u8 {
    var any = false;
    for (query_names) |name| if (acceptedCast(spec, name) != null) {
        any = true;
        break;
    };
    if (!any) return source;
    var q: std.ArrayList(u8) = .empty;
    try q.appendSlice(in.arena, "SELECT ");
    for (file_names, query_names, 0..) |file_name, query_name, i| {
        if (i != 0) try q.appendSlice(in.arena, ", ");
        const quoted = try quoteIdent(in.arena, file_name);
        if (acceptedCast(spec, query_name)) |ty|
            try q.print(in.arena, "CAST({s} AS {s}) AS {s}", .{ quoted, ty, quoted })
        else
            try q.appendSlice(in.arena, quoted);
    }
    try q.print(in.arena, " FROM ({s})", .{source});
    return q.items;
}

/// Sort columns in file order. `file_row_number` is the row's place in the Parquet file (from 0); the query side
/// is `row_number`, from 1.
fn orderGap(in: Inputs, query: []const u8, keys: []const SortCol) !i64 {
    var names: std.ArrayList([]const u8) = .empty;
    var pred: std.ArrayList(u8) = .empty;
    for (keys, 0..) |k, i| {
        try names.append(in.arena, k.column);
        if (i != 0) try pred.appendSlice(in.arena, " OR ");
        const q = try quoteIdent(in.arena, k.column);
        try pred.print(in.arena, "z.{s} IS DISTINCT FROM d.{s}", .{ q, q });
    }
    const list = try selectList(in.arena, names.items);
    return scalarCount(in, try std.fmt.allocPrint(
        in.arena,
        "WITH z AS (SELECT file_row_number + 1 AS __rn, {s} FROM read_parquet({s}, file_row_number=true)), " ++
            "d AS (SELECT row_number() OVER () AS __rn, {s} FROM ({s})) " ++
            "SELECT count(*) AS n FROM z JOIN d USING (__rn) WHERE {s}",
        .{ list, try sqlString(in.arena, in.path), list, query, pred.items },
    ));
}

/// One written Parquet file against the query, in DuckDB. A column's name is compared only when the query gives
/// it one. An accepted column is cast to the type zpq wrote, then rows, order, ties and LIMIT compare exactly.
/// With no bound, a multiset match plus the sort columns in order is the whole check.
fn modeAnswer(in: Inputs, spec: Spec) !Reason {
    if (in.path.len == 0) return fail(in, "answer checks a parquet file", .{});
    const sql = bareSql(try oracleSql(in, spec));
    const file = try parquetSource(in);
    const want = describeQuery(in, sql) catch |err| return refusedReason(in, err);
    const got = describeFile(in) catch |err| return refusedReason(in, err);
    const named = columnNamed(in, sql, want.names.len) catch
        return fail(in, "the query's names could not be read", .{});
    if (try schemasMatch(in, spec, got, want, named)) |why| return why;
    if (spec.order) |keys| {
        if (keys.len == 0) return fail(in, "order is empty", .{});
        for (keys) |k| if (indexOf(got.names, k.column) == null) return fail(in, "order not checked: {s}", .{k.column});
    }
    if (spec.bound) |b| {
        if (b.columns.len == 0) return fail(in, "bound names no column", .{});
        for (b.columns) |c| {
            const i = indexOf(want.names, c) orelse return fail(in, "bound names {s}, which is not a column", .{c});
            if (!std.mem.eql(u8, want.types[i], "DOUBLE")) return fail(in, "bound on {s}, which is {s}", .{ c, want.types[i] });
        }
    }
    // The file's names from here down. An unaliased count(*) is still count_star() on the query side until this.
    const aligned = try renameSource(in, sql, got.names);
    const query = try castSource(in, spec, aligned, got.names, want.names);
    const zc = countOf(in, file) catch |err| return refusedReason(in, err);
    const dc = countOf(in, query) catch |err| return refusedReason(in, err);
    if (zc != dc) return fail(in, "{d} rows, the query has {d}", .{ zc, dc });
    if (spec.whole) |raw| {
        const whole_sql = bareSql(try fill(in, raw));
        const wide = describeQuery(in, whole_sql) catch |err| return refusedReason(in, err);
        const named_whole = columnNamed(in, whole_sql, wide.names.len) catch
            return fail(in, "the query's names could not be read", .{});
        if (try schemasMatch(in, spec, got, wide, named_whole)) |why| return why;
        const aligned_whole = try renameSource(in, whole_sql, got.names);
        const whole = try castSource(in, spec, aligned_whole, got.names, wide.names);
        if (spec.bound != null) {
            if (try coverRows(in, file, whole, got.names, spec)) |why| return why;
        } else if (got.names.len != 0) {
            const gap = membershipGap(in, file, whole, got.names) catch |err| return refusedReason(in, err);
            if (gap != 0) return fail(in, "{d} written rows are not in the whole answer", .{gap});
        }
        if (spec.order) |keys| {
            const gap = orderGap(in, query, keys) catch |err| return refusedReason(in, err);
            if (gap != 0) return fail(in, "sort columns differ", .{});
        }
        return null;
    }
    if (spec.bound != null) return checkLoaded(in, file, query, spec);
    if (got.names.len != 0) {
        const gap = diffCount(in, file, query) catch |err| return refusedReason(in, err);
        if (gap != 0) return fail(in, "{d} rows differ", .{gap});
    }
    if (spec.order) |keys| {
        const gap = orderGap(in, query, keys) catch |err| return refusedReason(in, err);
        if (gap != 0) return fail(in, "sort columns differ", .{});
    }
    return null;
}

/// A written Parquet file holds exactly the rows of `sql`: the same column names in order, and the same multiset
/// of rows under each column's oracle type. An integer column may be written at another integer width (a sum
/// kept in INT64, where the oracle widens to HUGEINT): its values compare exactly after the cast, and a wrapped
/// value would differ. A DOUBLE where the oracle has an integer (a writer that widened) passes only if every value
/// is integral and in range, so no rounding hides behind the cast; an exact DECIMAL never degrades to floating
/// point.
fn modeWrittenSql(in: Inputs, spec: Spec) !Reason {
    const sql = try oracleSql(in, spec);
    const want = duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM ({s}) LIMIT 0", .{sql})) catch |err|
        return refusedReason(in, err);
    const file = try std.fmt.allocPrint(in.arena, "read_parquet('{s}')", .{in.path});
    const got = duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM {s} LIMIT 0", .{file})) catch |err|
        return refusedReason(in, err);
    const got_names = try std.mem.join(in.arena, ",", got.names);
    const want_names = try std.mem.join(in.arena, ",", want.names);
    if (!std.mem.eql(u8, got_names, want_names)) return fail(in, "columns {s} want {s}", .{ got_names, want_names });
    var cols: std.ArrayList(u8) = .empty;
    var integral: std.ArrayList(u8) = .empty;
    for (want.names, want.types, got.types, 0..) |name, wt, gt, i| {
        if (i != 0) try cols.appendSlice(in.arena, ", ");
        if (std.mem.eql(u8, wt, gt)) {
            try cols.print(in.arena, "\"{s}\"", .{name});
            continue;
        }
        const float_for_int = compare.isFloatType(gt) and isIntegerType(wt);
        if (!float_for_int and !(isIntegerType(gt) and isIntegerType(wt)))
            return fail(in, "column {s} is {s}, want {s}", .{ name, gt, wt });
        try cols.print(in.arena, "CAST(\"{s}\" AS {s}) AS \"{s}\"", .{ name, wt, name });
        if (!float_for_int) continue;
        try integral.print(in.arena, "{s}(\"{s}\" IS NOT NULL AND (NOT isfinite(\"{s}\") OR \"{s}\" != " ++
            "trunc(\"{s}\") OR TRY_CAST(\"{s}\" AS {s}) IS NULL))", .{
            if (integral.items.len == 0) "" else " OR ", name, name, name, name, name, wt,
        });
    }
    if (integral.items.len != 0) {
        const bad = duck(in, try std.fmt.allocPrint(in.arena, "SELECT count(*) AS n FROM {s} WHERE {s}", .{
            file,
            integral.items,
        })) catch |err| return refusedReason(in, err);
        if (bad.rows[0][0] != .int or bad.rows[0][0].int != 0) return fail(in, "{s} widened values are not exact " ++
            "integers", .{compare.show(in.arena, bad.rows[0][0])});
    }
    const written = try std.fmt.allocPrint(in.arena, "SELECT {s} FROM {s}", .{ cols.items, file });
    const n = diffCount(in, written, sql) catch |err| return refusedReason(in, err);
    if (n != 0) return fail(in, "{d} rows differ from the oracle's", .{n});
    return null;
}

/// `zpq conform`'s structural view of a file against PyArrow's footer read (readback.py --footer): the same row count
/// (the footer's, which a file may misstate) and leaf columns in order,
/// and every leaf decoding cleanly, or failing with exactly `decode_status` (a declared unsupported codec or
/// encoding, a corrupt page) at least once.
fn modeConform(in: Inputs, spec: Spec) !Reason {
    const z = (try compare.parse(in.arena, in.text)).object;
    if (z.get("tree_build_failed")) |why| return fail(in, "tree build failed: {s}", .{why.string});
    var failed: usize = 0;
    for (z.get("decode").?.array.items) |d| {
        const status = d.object.get("status").?.string;
        if (std.mem.eql(u8, status, "ok") or std.mem.eql(u8, status, "skip_int96")) continue;
        if (spec.decode_status == null or !std.mem.eql(u8, status, spec.decode_status.?))
            return fail(in, "column {s}: {s}", .{ d.object.get("name").?.string, status });
        failed += 1;
    }
    if (spec.decode_status != null and failed == 0) return fail(in, "no column failed {s}", .{spec.decode_status.?});
    var argv: std.ArrayList([]const u8) = .empty;
    try argv.appendSlice(in.arena, &.{ in.python, "tools/check/readback.py", in.fixture, "--footer" });
    const out = try oracle_mod.capture(in.gpa, in.io, argv.items);
    defer in.gpa.free(out.stdout);
    defer in.gpa.free(out.stderr);
    if (spec.py_refuses) |why| {
        if (out.code != 0 and std.mem.indexOf(u8, out.stderr, why) != null) return null;
        return fail(in, "PyArrow did not refuse with {s}: {s}", .{ why, std.mem.trim(u8, out.stderr, " \n") });
    }
    if (out.code != 0) return fail(in, "{s}", .{std.mem.trim(u8, out.stderr, " \t\r\n")});
    const py = (try compare.parse(in.arena, try in.arena.dupe(u8, out.stdout))).object;
    const rows = try jsonInt(py.get("num_rows").?);
    const want_rows = try jsonInt(z.get("num_rows").?);
    if (rows != want_rows) return fail(in, "zpq rows {d}, PyArrow {d}", .{ want_rows, rows });
    const cols = py.get("leaves").?.array.items;
    const leaves = z.get("leaves").?.array.items;
    if (cols.len != leaves.len) return fail(in, "zpq {d} leaves, PyArrow {d}", .{ leaves.len, cols.len });
    for (cols, leaves) |c, l| {
        const got = l.object.get("path").?.string;
        if (!std.mem.eql(u8, got, c.string)) return fail(in, "leaf {s}, PyArrow {s}", .{ got, c.string });
    }
    return null;
}

fn jsonInt(v: std.json.Value) !i64 {
    return switch (v) {
        .integer => |n| n,
        .number_string => |t| std.fmt.parseInt(i64, t, 10),
        else => error.NotAnInteger,
    };
}

fn isIntegerType(t: []const u8) bool {
    const names = [_][]const u8{
        "TINYINT",  "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT",
        "UHUGEINT",
    };
    for (names) |n| if (std.ascii.eqlIgnoreCase(t, n)) return true;
    return false;
}

/// Ticks per second of a DuckDB timestamp type without a zone (TIMESTAMP counts microseconds), or null.
fn timestampUnit(ty: []const u8) ?i64 {
    const units = [_]struct { []const u8, i64 }{
        .{ "TIMESTAMP", 1_000_000 },        .{ "TIMESTAMP_US", 1_000_000 }, .{ "TIMESTAMP_MS", 1_000 },
        .{ "TIMESTAMP_NS", 1_000_000_000 }, .{ "TIMESTAMP_S", 1 },
    };
    for (units) |u| if (std.ascii.eqlIgnoreCase(ty, u[0])) return u[1];
    return null;
}

/// `YYYY-MM-DD HH:MM:SS[.fraction]` as an integer count of 1/per_second since 1970-01-01; other values unchanged.
fn timestampIn(v: Val, per_second: i64) !Val {
    if (v != .text or v.text.len < 19) return v;
    const s = v.text;
    const days = try epochDays(s[0..10]);
    const secs = days * 86400 + try std.fmt.parseInt(i64, s[11..13], 10) * 3600 +
        try std.fmt.parseInt(i64, s[14..16], 10) * 60 + try std.fmt.parseInt(i64, s[17..19], 10);
    var frac: [9]u8 = @splat('0');
    if (s.len > 20 and s[19] == '.') {
        const digits = s[20..@min(s.len, 29)];
        @memcpy(frac[0..digits.len], digits);
    }
    const nanos = try std.fmt.parseInt(i64, &frac, 10);
    return .{ .int = secs * per_second + @divFloor(nanos * per_second, 1_000_000_000) };
}

/// A zpq value as a DuckDB literal of the oracle's column type. DATEs arrive as days since 1970-01-01, timestamps
/// as integers in their type's unit.
fn decimalScale(ty: []const u8) ?u16 {
    if (!std.ascii.startsWithIgnoreCase(ty, "DECIMAL")) return null;
    const open = std.mem.indexOfScalar(u8, ty, '(') orelse return null;
    const close = std.mem.indexOfScalarPos(u8, ty, open, ')') orelse return null;
    var parts = std.mem.splitScalar(u8, ty[open + 1 .. close], ',');
    _ = parts.next() orelse return null;
    const scale = std.mem.trim(u8, parts.next() orelse return null, " \t");
    if (parts.next() != null) return null;
    return std.fmt.parseInt(u16, scale, 10) catch null;
}

fn isTextType(ty: []const u8) bool {
    return std.ascii.startsWithIgnoreCase(ty, "VARCHAR") or std.ascii.eqlIgnoreCase(ty, "TEXT") or
        std.ascii.eqlIgnoreCase(ty, "STRING") or std.ascii.eqlIgnoreCase(ty, "BLOB");
}

/// The printed value already has `ty`, so a later CAST cannot round it into that type. A DECIMAL fits when its
/// scale is within the type's. An integer fits an integer. A DOUBLE may also be the integer an exact double prints.
fn valueFits(v: Val, ty: []const u8) bool {
    if (v == .null) return true;
    if (decimalScale(ty)) |scale| return switch (v) {
        .int => true,
        .dec => |d| d.scale <= scale,
        else => false,
    };
    if (isIntegerType(ty) or std.ascii.eqlIgnoreCase(ty, "DATE") or timestampUnit(ty) != null) return switch (v) {
        .int => true,
        .dec => |d| d.scale == 0,
        else => false,
    };
    if (std.ascii.eqlIgnoreCase(ty, "BOOLEAN") or std.ascii.eqlIgnoreCase(ty, "BOOL")) return v == .boolean;
    if (isTextType(ty)) return v == .text;
    if (std.ascii.eqlIgnoreCase(ty, "DOUBLE") or std.ascii.eqlIgnoreCase(ty, "FLOAT") or std.ascii.eqlIgnoreCase(ty, "REAL"))
        return v == .float or v == .int or v == .special or v == .dec;
    return true;
}

fn sqlLiteral(arena: Allocator, q: *std.ArrayList(u8), v: Val, ty: []const u8) !void {
    switch (v) {
        .null => return q.print(arena, "CAST(NULL AS {s})", .{ty}),
        .int => |n| if (std.ascii.eqlIgnoreCase(ty, "DATE"))
            return q.print(arena, "(DATE '1970-01-01' + {d})", .{n})
        else if (timestampUnit(ty)) |per_second| return switch (per_second) {
            1 => q.print(arena, "CAST(make_timestamp(CAST({d} AS BIGINT) * 1000000) AS {s})", .{ n, ty }),
            1_000 => q.print(arena, "CAST(epoch_ms(CAST({d} AS BIGINT)) AS {s})", .{ n, ty }),
            1_000_000 => q.print(arena, "CAST(make_timestamp(CAST({d} AS BIGINT)) AS {s})", .{ n, ty }),
            else => q.print(arena, "CAST(make_timestamp_ns(CAST({d} AS BIGINT)) AS {s})", .{ n, ty }),
        } else return q.print(arena, "CAST({d} AS {s})", .{ n, ty }),
        .dec => |d| return q.print(arena, "CAST('{s}' AS {s})", .{ try compare.decTextAlloc(arena, d), ty }),
        .float => |f| return q.print(arena, "CAST('{e}' AS {s})", .{ f, ty }),
        .special => |sp| return q.print(arena, "CAST('{s}' AS {s})", .{ sp.token(), ty }),
        .boolean => |b| return q.print(arena, "CAST({} AS {s})", .{ b, ty }),
        .text => |text| {
            try q.appendSlice(arena, "CAST('");
            for (text) |ch| switch (ch) {
                '\'' => try q.appendSlice(arena, "''"),
                0 => try q.appendSlice(arena, "' || chr(0) || '"), // a query's text ends at the first NUL
                else => try q.append(arena, ch),
            };
            return q.print(arena, "' AS {s})", .{ty});
        },
        .nested => return error.NestedInTiedCut,
    }
}

test "a string of a query's text keeps its quotes and NUL bytes" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var q: std.ArrayList(u8) = .empty;
    try sqlLiteral(arena.allocator(), &q, .{ .text = "it's a\x00b" }, "VARCHAR");
    try std.testing.expectEqualStrings("CAST('it''s a' || chr(0) || 'b' AS VARCHAR)", q.items);
}

// ---- goldens: reviewed output, pinned byte for byte (stable text, written files as PyArrow reads them)

fn goldenPath(in: Inputs, spec: Spec) ![]const u8 {
    const name = spec.golden orelse return error.MissingGolden;
    return std.fmt.allocPrint(in.arena, "tools/check/goldens/{s}", .{name});
}

/// What a golden pins: text as printed, or PyArrow's read of Parquet (on stdout or written): its bytes carry the
/// writer's version.
/// Text with the run's own paths (the fixture's, the output's) as `{path}` and `{out}`: a golden holds what zpq
/// said, not where this run's work directory is.
pub fn unpathed(arena: Allocator, text: []const u8, fixture: []const u8, out: []const u8) ![]const u8 {
    var t = text;
    if (out.len != 0) t = try std.mem.replaceOwned(u8, arena, t, out, "{out}");
    if (fixture.len != 0) t = try std.mem.replaceOwned(u8, arena, t, fixture, "{path}");
    return t;
}

fn produced(in: Inputs) ![]const u8 {
    last_refusal = "PyArrow cannot read the output";
    var file = in.path;
    if (file.len != 0) {
        const head = std.Io.Dir.cwd().readFileAlloc(in.io, file, in.arena, .limited(64 << 20)) catch
            return error.PyarrowRejected;
        if (!std.mem.startsWith(u8, head, "PAR1")) return head;
    } else {
        if (!std.mem.startsWith(u8, in.text, "PAR1")) return in.text;
        file = try std.fmt.allocPrint(in.arena, "{s}/check-stdout-{d}.parquet", .{ in.work, std.c.getpid() });
        try std.Io.Dir.cwd().writeFile(in.io, .{ .sub_path = file, .data = in.text });
    }
    var argv: std.ArrayList([]const u8) = .empty;
    try argv.appendSlice(in.arena, &.{ in.python, "tools/check/readback.py", file });
    const out = try oracle_mod.capture(in.gpa, in.io, argv.items);
    defer in.gpa.free(out.stderr);
    defer in.gpa.free(out.stdout);
    if (out.code != 0) {
        last_refusal = try in.arena.dupe(u8, std.mem.trim(u8, out.stderr, " \t\r\n"));
        return error.PyarrowRejected;
    }
    return in.arena.dupe(u8, out.stdout);
}

fn modeGolden(in: Inputs, spec: Spec) !Reason {
    const path = try goldenPath(in, spec);
    const got = try unpathed(in.arena, produced(in) catch |err| return refusedReason(in, err), in.fixture, in.path);
    if (in.bless) {
        try std.Io.Dir.cwd().createDirPath(in.io, std.fs.path.dirname(path).?);
        try std.Io.Dir.cwd().writeFile(in.io, .{ .sub_path = path, .data = got });
        in.blessed.?.* += 1;
        return null;
    }
    const want = std.Io.Dir.cwd().readFileAlloc(in.io, path, in.arena, .limited(64 << 20)) catch
        return fail(in, "no golden {s}: review the output and run --bless", .{path});
    if (!std.mem.eql(u8, got, want)) {
        const at = std.mem.indexOfDiff(u8, got, want) orelse 0;
        return fail(in, "differs from {s} at byte {d}: {s}", .{ path, at, got[at..@min(got.len, at + 80)] });
    }
    return null;
}

/// An unordered answer: the golden's rows as a multiset, under the row policy.
fn modeGoldenRows(in: Inputs, spec: Spec) !Reason {
    const path = try goldenPath(in, spec);
    // It reads a golden another case blesses; the run after blessing checks it.
    if (in.bless) return null;
    const want_text = std.Io.Dir.cwd().readFileAlloc(in.io, path, in.arena, .limited(64 << 20)) catch
        return fail(in, "no golden {s}", .{path});
    const head = std.mem.trimStart(u8, want_text, " \n");
    if (spec.double_sums != null) return boundedGolden(in, spec, want_text, std.mem.endsWith(u8, path, ".csv"));
    if (head.len != 0 and head[0] != '[' and head[0] != '{') return sameLines(in, in.text, want_text);
    var golden = in;
    golden.text = want_text;
    const want = try zpqRows(golden);
    const got = try zpqRows(in);
    // Both sides are zpq's own text: read every number exactly, so a DECIMAL mean is never rounded through f64.
    const a = try in.arena.alloc([]const Val, got.len);
    for (got, 0..) |row, i| a[i] = try goldenRow(in, row);
    const b = try in.arena.alloc([]const Val, want.len);
    for (want, 0..) |row, i| b[i] = try goldenRow(in, row);
    return compare.sameMultiset(in.arena, a, b);
}

fn goldenRow(in: Inputs, raw: std.json.ObjectMap) ![]const Val {
    const row = try splitState(in.arena, raw);
    const out = try in.arena.alloc(Val, row.count());
    for (row.values(), out) |v, *cell| cell.* = try compare.fromZpq(v, .exact);
    return out;
}

/// The unordered group key identifies one row. Consume each reference once so a duplicate cannot pass.
fn boundedGolden(in: Inputs, spec: Spec, want_text: []const u8, csv: bool) !Reason {
    const bounds = spec.double_sums.?;
    if (csv and !std.mem.eql(u8, firstLine(in.text), firstLine(want_text))) return fail(in, "header differs", .{});
    var expected: std.StringHashMapUnmanaged(std.json.ObjectMap) = .empty;
    for ([_][]const u8{ want_text, in.text }, 0..) |body, side| {
        var input = in;
        input.text = body;
        const rows = if (csv) try csvGoldenRows(in.arena, body) else try zpqRows(input);
        for (rows) |raw| {
            var row = try splitState(in.arena, raw);
            try checkStateMeans(in.arena, spec, &row);
            const key = try compare.canon(in.arena, try compare.fromZpq(row.get(bounds.key) orelse return error.MissingGroupKey, .exact));
            if (side == 0) {
                const entry = try expected.getOrPut(in.arena, key);
                if (entry.found_existing) return error.DuplicateGoldenKey;
                entry.value_ptr.* = row;
                continue;
            }
            const other = (expected.fetchRemove(key) orelse return fail(in, "unexpected group {s}", .{key})).value;
            for (bounds.columns) |name| {
                const value = row.getPtr(name) orelse return error.MissingDoubleSum;
                const want = other.get(name) orelse return error.MissingDoubleSum;
                if (value.* == .null or want == .null) continue;
                if (csv) {
                    if (value.* != .string or want != .string) return error.ExpectedDoubleSum;
                } else if (value.* != .number_string or want != .number_string) return error.ExpectedDoubleSum;
                const x = try std.fmt.parseFloat(f64, try jsonText(value.*));
                const y = try std.fmt.parseFloat(f64, try jsonText(want));
                if (!compare.withinUlps(x, y, bounds.max_ulps)) return fail(in, "{s} group {s}: {d} vs {d} (limit {d} ulps)", .{ name, key, x, y, bounds.max_ulps });
                value.* = want;
            }
            if (!compare.jsonEqual(.{ .object = row }, .{ .object = other })) return fail(in, "group {s} differs", .{key});
        }
    }
    return if (expected.count() == 0) null else fail(in, "{d} missing groups", .{expected.count()});
}

fn firstLine(body: []const u8) []const u8 {
    return body[0 .. std.mem.indexOfScalar(u8, body, '\n') orelse body.len];
}

/// Scalar AVG fixture fields contain no embedded commas. Keep all text fields byte-exact.
fn csvGoldenRows(arena: Allocator, body: []const u8) ![]std.json.ObjectMap {
    const lines = try splitLines(arena, body);
    if (lines.len == 0) return error.BadCsvRow;
    const rows = try arena.alloc(std.json.ObjectMap, lines.len - 1);
    for (lines[1..], rows) |line, *row| {
        row.* = .empty;
        var fields = std.mem.splitScalar(u8, line, ',');
        var header = std.mem.splitScalar(u8, lines[0], ',');
        while (header.next()) |name| {
            const field = fields.next() orelse return error.BadCsvRow;
            try row.put(arena, name, if (field.len == 0) .null else .{ .string = field });
        }
        if (fields.next() != null) return error.BadCsvRow;
    }
    return rows;
}

fn checkStateMeans(arena: Allocator, spec: Spec, row: *std.json.ObjectMap) !void {
    for (spec.state_means) |m| {
        const mean = row.getPtr(m.mean) orelse return error.MissingMeanColumn;
        const sum = row.get(try std.mem.concat(arena, u8, &.{ m.state, "__sum" })) orelse return error.MissingMeanColumn;
        const count = row.get(try std.mem.concat(arena, u8, &.{ m.state, "__count" })) orelse return error.MissingMeanColumn;
        const n = try std.fmt.parseInt(u64, try jsonText(count), 10);
        if (n == 0) {
            if (sum != .null or mean.* != .null) return error.ExpectedNullMean;
        } else {
            const expected = try std.fmt.parseFloat(f64, try jsonText(sum)) / @as(f64, @floatFromInt(n));
            if (try std.fmt.parseFloat(f64, try jsonText(mean.*)) != expected) return error.WrongStateMean;
        }
        // The sum and count remain in the multiset after checking their mean exactly.
        mean.* = .null;
    }
}

/// Exact multiset of lines, with the header checked separately.
fn sameLines(in: Inputs, got: []const u8, want: []const u8) !Reason {
    const got_lines = try splitLines(in.arena, got);
    const want_lines = try splitLines(in.arena, want);
    if (got_lines.len == 0 or want_lines.len == 0 or !std.mem.eql(u8, got_lines[0], want_lines[0])) return fail(in, "header differs", .{});
    if (got_lines.len != want_lines.len) return fail(in, "zpq={d} lines golden={d}", .{ got_lines.len, want_lines.len });
    const a = got_lines[1..];
    const b = want_lines[1..];
    std.mem.sort([]const u8, a, {}, compare.lessText);
    std.mem.sort([]const u8, b, {}, compare.lessText);
    for (a, b) |x, y| if (!std.mem.eql(u8, x, y)) return fail(in, "line {s} vs golden {s}", .{ x, y });
    return null;
}

fn splitLines(arena: Allocator, text: []const u8) ![][]const u8 {
    var out: std.ArrayList([]const u8) = .empty;
    var it = std.mem.splitScalar(u8, std.mem.trimEnd(u8, text, "\n"), '\n');
    while (it.next()) |line| try out.append(arena, line);
    return out.items;
}

/// A written file reads the same through PyArrow and DuckDB, value for value.
fn modeReadersAgree(in: Inputs, _: Spec) !Reason {
    const rb = readback(in, in.path, &.{}) catch |err| return refusedReason(in, err);
    const t = duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM '{s}'", .{in.path})) catch |err|
        return refusedReason(in, err);
    const arrow = (try arrowRows(in, rb, t.names, false)) orelse return fail(in, "readers name different columns", .{});
    // PyArrow tags what JSON lacks; DuckDB prints the same values as text (bytes in its BLOB escape form).
    for (arrow) |row| for (row, t.types) |*v, ty| {
        if (v.* != .text or !std.mem.startsWith(u8, v.text, "\x00$")) continue;
        const colon = std.mem.indexOfScalar(u8, v.text, ':') orelse continue;
        const value = v.text[colon + 1 ..];
        v.* = .{ .text = if (std.mem.eql(u8, v.text[0..colon], "\x00$bytes")) blk: {
            if (!std.mem.eql(u8, ty, "BLOB")) continue;
            break :blk try duckBlob(in.arena, value);
        } else value };
    };
    const widths = try in.arena.alloc(u8, t.names.len);
    @memset(widths, 64);
    return corpusRows(in, arrow, t.rows, widths);
}

/// Bytes (as hex) the way DuckDB prints a BLOB: printable ASCII as is, other bytes and \\ ' " as \\xHH.
fn duckBlob(arena: Allocator, hex: []const u8) ![]const u8 {
    const bytes = try arena.alloc(u8, hex.len / 2);
    _ = try std.fmt.hexToBytes(bytes, hex);
    var out: std.ArrayList(u8) = .empty;
    for (bytes) |b| if (b >= 0x20 and b <= 0x7E and b != '\\' and b != '\'' and b != '"')
        try out.append(arena, b)
    else
        try out.print(arena, "\\x{X:0>2}", .{b});
    return out.items;
}

test "BLOB bytes print as DuckDB prints them" {
    var state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer state.deinit();
    try std.testing.expectEqualStrings("\\x5C ~\\x7F\\x1F\\x22\\x27A", try duckBlob(
        state.allocator(),
        "5c207e7f1f222741",
    ));
}

/// DuckDB reads the written file exactly as it reads `sql` over the inputs (value for value, in order), and
/// PyArrow reads it with `types` when they are given.
fn modeWrittenAs(in: Inputs, spec: Spec) !Reason {
    if (spec.types) |want| {
        const rb = readback(in, in.path, &.{}) catch |err| return refusedReason(in, err);
        const got = try std.mem.join(in.arena, "|", rb.types);
        if (!std.mem.eql(u8, got, try std.mem.join(in.arena, "|", want))) return fail(in, "PyArrow types {s}", .{got});
    }
    const written = duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM '{s}'", .{in.path})) catch |err|
        return refusedReason(in, err);
    const want = duck(in, try oracleSql(in, spec)) catch |err| return refusedReason(in, err);
    const widths = try in.arena.alloc(u8, written.names.len);
    @memset(widths, 64);
    return corpusRows(in, written.rows, want.rows, widths);
}

/// A written file's rows against a query's as multisets, holding neither: for files too big to load (a CSV suite's
/// gigabytes). The names must match in order; DuckDB casts each written column to the query's type and folds each
/// side to its row count and two independent sums of row hashes, so only a word comes back. Equal values compare
/// equal whatever type an engine wrote them in, but only through a cast that loses nothing: DuckDB's casts round
/// (DOUBLE 1.4 is BIGINT 1), cut scale (1.004 is DECIMAL(4,2) 1.00) and truncate (a noon TIMESTAMP is its DATE), so
/// every written value must come back from the query's type as itself, and one that does not, or does not cast at
/// all, fails by its column before any hash is compared.
fn modeWrittenHash(in: Inputs, spec: Spec) !Reason {
    const sql = try oracleSql(in, spec);
    const want = duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM ({s}) LIMIT 0", .{sql})) catch |err|
        return refusedReason(in, err);
    const file = try std.fmt.allocPrint(in.arena, "read_parquet('{s}')", .{in.path});
    const got = duck(in, try std.fmt.allocPrint(in.arena, "SELECT * FROM {s} LIMIT 0", .{file})) catch |err|
        return refusedReason(in, err);
    const got_names = try std.mem.join(in.arena, ",", got.names);
    const want_names = try std.mem.join(in.arena, ",", want.names);
    if (!std.mem.eql(u8, got_names, want_names)) return fail(in, "columns {s} want {s}", .{ got_names, want_names });
    var cast: std.ArrayList(u8) = .empty;
    var plain: std.ArrayList(u8) = .empty;
    // Per converted column, whether a row's value failed the round trip; and the names of the columns where any did.
    var flags: std.ArrayList(u8) = .empty;
    var lossy: std.ArrayList(u8) = .empty;
    for (want.names, want.types, got.types, 0..) |name, ty, written, i| {
        if (i != 0) {
            try cast.appendSlice(in.arena, ", ");
            try plain.appendSlice(in.arena, ", ");
        }
        try cast.print(in.arena, "TRY_CAST(\"{s}\" AS {s})", .{ name, ty });
        try plain.print(in.arena, "\"{s}\"", .{name});
        // A column already of the query's type needs no check.
        if (std.mem.eql(u8, ty, written)) continue;
        try flags.print(in.arena, ", TRY_CAST(TRY_CAST(\"{s}\" AS {s}) AS {s}) IS DISTINCT FROM \"{s}\" AS l{d}", .{
            name, ty, written, name, i,
        });
        const label = try std.mem.replaceOwned(u8, in.arena, name, "'", "''");
        try lossy.print(in.arena, ", CASE WHEN bool_or(l{d}) THEN '{s} ({s} as {s})' END", .{ i, label, written, ty });
    }
    const fold = "count(*) AS n, sum(hash(r)::HUGEINT) AS a, sum(hash(r::VARCHAR)::HUGEINT) AS b";
    const verdict = try std.fmt.allocPrint(in.arena,
        \\WITH w AS (SELECT {s}, concat_ws(', ', NULL::VARCHAR{s}) AS lossy FROM (SELECT ROW({s}) AS r{s} FROM {s})),
        \\t AS (SELECT {s} FROM (SELECT ROW({s}) AS r FROM ({s})))
        \\SELECT CASE WHEN w.lossy <> '' THEN 'values change type with loss: ' || w.lossy
        \\WHEN w.n <> t.n THEN 'rows ' || w.n || ', want ' || t.n
        \\WHEN w.a <> t.a OR w.b <> t.b THEN 'rows differ' ELSE 'same' END AS v FROM w, t
    , .{ fold, lossy.items, cast.items, flags.items, file, fold, plain.items, sql });
    const ans = try in.oracle.askAfter(in.arena, in.setup, verdict);
    if (ans.refused) |why| return fail(in, "{s}", .{std.mem.trim(u8, why, " \t\r\n")});
    if (ans.rows.len != 1) return fail(in, "no verdict", .{});
    const v = ans.rows[0].get("v") orelse return fail(in, "no verdict", .{});
    if (v != .string) return fail(in, "no verdict", .{});
    if (!std.mem.eql(u8, v.string, "same")) return fail(in, "{s}", .{v.string});
    return null;
}

/// `--explain` JSON holding `plan`: a planner choice the case's answers depend on, pinned so they test that path.
fn modePlan(in: Inputs, spec: Spec) !Reason {
    if (std.mem.indexOfScalar(u8, std.mem.trim(u8, in.text, "\n"), '\n') != null) return fail(
        in,
        "explain printed several lines",
        .{},
    );
    if (in.path.len != 0) if (std.Io.Dir.cwd().access(in.io, in.path, .{})) |_| return fail(
        in,
        "explain wrote {s}",
        .{in.path},
    ) else |_| {};
    const got = compare.parse(in.arena, in.text) catch return fail(in, "explain is not JSON", .{});
    if (try holds(in.arena, got, spec.holds orelse
        return error.MissingHolds)) |why| return fail(in, "plan {s}", .{why});
    return null;
}

/// Every chunk's pages, OffsetIndex and ColumnIndex agree with the values PyArrow decodes (tools/check/page_index.py).
fn modePageIndex(in: Inputs, _: Spec) !Reason {
    var argv: std.ArrayList([]const u8) = .empty;
    try argv.appendSlice(in.arena, &.{ in.python, "tools/check/page_index.py", in.path, "--require-index", "--quiet" });
    const out = try oracle_mod.capture(in.gpa, in.io, argv.items);
    defer in.gpa.free(out.stderr);
    defer in.gpa.free(out.stdout);
    if (out.code != 0) return fail(in, "{s}", .{std.mem.trim(u8, try std.mem.concat(in.arena, u8, &.{
        out.stdout,
        out.stderr,
    }), " \t\r\n")});
    return null;
}

/// The written file's footer as PyArrow and a raw walk read it (readback.py's `row_groups`) holds `holds`.
fn modeFooter(in: Inputs, spec: Spec) !Reason {
    var argv: std.ArrayList([]const u8) = .empty;
    try argv.appendSlice(in.arena, &.{ in.python, "tools/check/readback.py", in.path, "--versioned" });
    const out = try oracle_mod.capture(in.gpa, in.io, argv.items);
    defer in.gpa.free(out.stderr);
    defer in.gpa.free(out.stdout);
    if (out.code != 0) return fail(in, "{s}", .{std.mem.trim(u8, out.stderr, " \t\r\n")});
    const got = try compare.parse(in.arena, try in.arena.dupe(u8, out.stdout));
    if (try holds(in.arena, got, spec.holds orelse
        return error.MissingHolds)) |why| return fail(in, "footer {s}", .{why});
    return null;
}

/// An object holds each key's value; a list holds each listed element somewhere; {"$len": N} is a list's length;
/// {"$list": [...]} is a list element by element; {"$all": X} is a list whose every element holds X; scalars are
/// equal. Returns where `got` falls short.
fn holds(arena: Allocator, got: std.json.Value, want: std.json.Value) !?[]const u8 {
    switch (want) {
        .object => |o| {
            if (o.get("$len")) |n| return if (got == .array and got.array.items.len == try num(n)) null else "length";
            if (o.get("$all")) |each| {
                if (got != .array) return "not a list";
                for (got.array.items, 0..) |g, i| if (try holds(arena, g, each)) |why|
                    return try std.fmt.allocPrint(arena, "[{d}]: {s}", .{ i, why });
                return null;
            }
            if (o.get("$list")) |xs| {
                if (got != .array or got.array.items.len != xs.array.items.len) return "length";
                for (got.array.items, xs.array.items, 0..) |g, x, i| if (try holds(arena, g, x)) |why|
                    return try std.fmt.allocPrint(arena, "[{d}]: {s}", .{ i, why });
                return null;
            }
            if (got != .object) return "not an object";
            var it = o.iterator();
            while (it.next()) |e| {
                const g = got.object.get(e.key_ptr.*) orelse
                    return try std.fmt.allocPrint(arena, "{s} missing", .{e.key_ptr.*});
                if (try holds(arena, g, e.value_ptr.*)) |why| return try std.fmt.allocPrint(arena, "{s}: {s}", .{
                    e.key_ptr.*,
                    why,
                });
            }
            return null;
        },
        .array => |xs| {
            if (got != .array) return "not a list";
            for (xs.items) |x| {
                const found = for (got.array.items) |g| {
                    if (try holds(arena, g, x) == null) break true;
                } else false;
                if (!found) return try std.fmt.allocPrint(arena, "lacks {f}", .{std.json.fmt(x, .{})});
            }
            return null;
        },
        else => return if (compare.jsonEqual(got, want)) null else try std.fmt.allocPrint(
            arena,
            "is {f}",
            .{std.json.fmt(got, .{})},
        ),
    }
}

test "a plan holds only what it names, with the values it names" {
    var state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer state.deinit();
    const a = state.allocator();
    const got =
        try compare.parse(a, try a.dupe(
            u8,
            "{\"strategy\": \"dense\", \"reasons\": [\"small_ndv\", \"x\"], \"ndv\": {\"hi\": 100}, \"passes\": " ++
                "[1], \"count_agg\": null}",
        ));
    const ok =
        [_][]const u8{
            "{\"strategy\": \"dense\", \"reasons\": [\"small_ndv\"], \"ndv\": {\"hi\": 100}, " ++
                "\"passes\": {\"$len\": 1}, \"count_agg\": null}",
            "{}",
            "{\"reasons\": {\"$list\": [\"small_ndv\", \"x\"]}}",
            "{\"passes\": {\"$all\": 1}}",
        };
    for (ok) |w| try std.testing.expect(try holds(a, got, try compare.parse(a, try a.dupe(u8, w))) == null);
    const bad = [_][]const u8{
        "{\"strategy\": \"sketch\"}",
        "{\"reasons\": [\"few\"]}",
        "{\"ndv\": {\"hi\": 99}}",
        "{\"passes\": {\"$len\": 2}}",
        "{\"count_agg\": 0}",
        "{\"winner\": null}",
        "{\"reasons\": {\"$list\": [\"x\", \"small_ndv\"]}}",
        "{\"reasons\": {\"$list\": [\"small_ndv\"]}}",
        "{\"reasons\": {\"$all\": \"x\"}}",
    };
    for (bad) |w| try std.testing.expect(try holds(a, got, try compare.parse(a, try a.dupe(u8, w))) != null);
}

/// The output is JSON (an explanation, whose contents may change with the plan).
fn modeJsonParses(in: Inputs, _: Spec) !Reason {
    _ = compare.parse(in.arena, in.text) catch |err| return fail(in, "not JSON: {s}", .{@errorName(err)});
    return null;
}

/// A `--summary=json` record: of type summary, `rows` as declared, `output_us` within `total_us`, `bytes_out` the
/// bytes printed when the answer went to stdout, and the declared Parquet codec (or none for text).
fn modeSummary(in: Inputs, spec: Spec) !Reason {
    const line = std.mem.trim(u8, in.stderr, " \n");
    const said = compare.parse(in.arena, line) catch
        return fail(in, "summary is not JSON: {s}", .{line[0..@min(line.len, 120)]});
    const v = if (said == .object) said.object else return fail(in, "not a summary", .{});
    const kind = v.get("type") orelse return fail(in, "not a summary", .{});
    if (kind != .string or !std.mem.eql(u8, kind.string, "summary")) return fail(in, "not a summary", .{});
    for ([_]struct { []const u8, bool }{
        .{ "output_us", true },
        .{ "total_us", true },
        .{ "rows", spec.row_count != null },
        .{ "bytes_out", in.path.len == 0 },
        .{ "row_groups_pruned", spec.rg_pruned != null },
        .{ "byte_copy", spec.byte_copy },
    }) |field| if (field[1] and !v.contains(field[0])) return fail(in, "summary has no {s}", .{field[0]});
    // An UPDATE has fields of its own.
    if (!v.contains("statement")) if (try missingField(in, v)) |why| return why;
    if (spec.row_count) |n| if (try num(v.get("rows").?) != n) return fail(in, "summary rows {d}, want {d}", .{
        try num(v.get("rows").?),
        n,
    });
    const out = try num(v.get("output_us").?);
    if (out < 0 or out > try num(v.get("total_us").?)) return fail(in, "output_us outside total_us", .{});
    if (in.path.len == 0 and
        try num(v.get("bytes_out").?) != in.text.len) return fail(in, "bytes_out differs from stdout", .{});
    if (spec.rg_pruned) |n| if (try num(v.get("row_groups_pruned").?) != n) return fail(in, "summary row_groups_pruned {d}, want {d}", .{
        try num(v.get("row_groups_pruned").?),
        n,
    });
    if (spec.csv_types) |want| {
        const csv = v.get("csv") orelse return fail(in, "summary has no csv", .{});
        const got = csv.object.get("types") orelse return fail(in, "summary has no csv.types", .{});
        const types = got.object.values();
        const same = types.len == want.len and for (types, want) |a, b| {
            if (!std.mem.eql(u8, a.string, b)) break false;
        } else true;
        if (!same) return fail(in, "summary csv.types aren't {s}", .{try std.mem.join(in.arena, ", ", want)});
    }
    if (spec.rows_scanned) |n| if (try num(v.get("rows_scanned").?) != n) return fail(in, "summary rows_scanned {d}, want {d}", .{
        try num(v.get("rows_scanned").?),
        n,
    });
    if (spec.pruned) {
        const m = (v.get("membership") orelse return fail(in, "summary has no membership", .{})).object;
        if (try num(m.get("bloom_pruned").?) + try num(m.get("dict_pruned").?) == 0) return fail(
            in,
            "no row group pruned by membership",
            .{},
        );
    }
    if (v.get("codec")) |codec| {
        const got: ?[]const u8 = if (codec == .string) codec.string else null;
        const want = spec.codec;
        if ((got == null) != (want == null) or (got != null and
            !std.mem.eql(u8, got.?, want.?))) return fail(in, "summary codec", .{});
    }
    return null;
}

/// What docs/output-format.md promises of every query's summary, whatever it did: programs read these fields.
fn missingField(in: Inputs, v: std.json.ObjectMap) !Reason {
    for ([_][]const u8{
        "output",            "rows_in",               "rows_scanned",     "rows_matched",
        "bytes_in",          "bytes_out",             "files_in",         "row_groups_in",
        "row_groups_pruned", "row_groups_full_match", "cols_stat_pruned", "codec",
        "membership",        "max_memory",            "total_ms",         "wall_ms",
        "worker_ms",
    }) |name| if (!v.contains(name)) return fail(in, "summary has no {s}", .{name});
    var wall: i128 = 0;
    for ([_]struct { []const u8, []const []const u8 }{
        .{ "membership", &.{ "bloom_pruned", "dict_pruned" } },
        .{ "wall_ms", &.{ "open", "parse", "scan", "footer" } },
        .{ "worker_ms", &.{ "decode", "filter", "fold", "encode", "sink" } },
    }) |group| {
        const inner = v.get(group[0]).?;
        if (inner != .object) return fail(in, "summary {s} is not an object", .{group[0]});
        for (group[1]) |name| {
            const value = inner.object.get(name) orelse return fail(in, "summary has no {s}.{s}", .{ group[0], name });
            if (std.mem.eql(u8, group[0], "wall_ms")) wall += try num(value);
        }
    }
    if (wall > try num(v.get("total_ms").?)) return fail(in, "wall_ms adds up to more than total_ms", .{});
    if (try num(v.get("rows_matched").?) > try num(v.get("rows_scanned").?) or
        try num(v.get("rows_scanned").?) > try num(v.get("rows_in").?))
        return fail(in, "summary rows_matched <= rows_scanned <= rows_in does not hold", .{});
    return null;
}

/// Null when the `--summary=json` line on stderr names every path in `want` (`path_registry`), else the first one it
/// lacks and the paths it took.
pub fn missingPath(in: Inputs, want: []const []const u8) !Reason {
    const paths = switch (try summaryPaths(in)) {
        .paths => |p| p,
        .why => |why| return why,
    };
    for (want) |w| {
        const took = for (paths) |p| {
            if (std.mem.eql(u8, p.string, w)) break true;
        } else false;
        if (took) continue;
        const names = try std.mem.join(in.arena, ",", try pathNames(in, paths));
        return fail(in, "did not take {s} (took {s})", .{ w, names });
    }
    return null;
}

/// The first of `avoid` the query took, or null when it took none of them.
pub fn takenPath(in: Inputs, avoid: []const []const u8) !Reason {
    const paths = switch (try summaryPaths(in)) {
        .paths => |p| p,
        .why => |why| return why,
    };
    for (avoid) |w| for (paths) |p| {
        if (std.mem.eql(u8, p.string, w)) {
            const names = try std.mem.join(in.arena, ",", try pathNames(in, paths));
            return fail(in, "took {s}, which this case declines (took {s})", .{ w, names });
        }
    };
    return null;
}

fn pathNames(in: Inputs, paths: []const std.json.Value) ![]const []const u8 {
    var names: std.ArrayList([]const u8) = .empty;
    for (paths) |p| try names.append(in.arena, p.string);
    return names.items;
}

/// The `paths` of the last `summary` line of a CLI point's stderr, or the reason there are none.
fn summaryPaths(in: Inputs) !union(enum) { paths: []const std.json.Value, why: Reason } {
    var lines = std.mem.splitBackwardsScalar(u8, std.mem.trim(u8, in.stderr, " \n"), '\n');
    while (lines.next()) |line| {
        const v = compare.parse(in.arena, line) catch continue;
        if (v != .object) continue;
        const t = v.object.get("type") orelse continue;
        if (t != .string or !std.mem.eql(u8, t.string, "summary")) continue;
        const p = v.object.get("paths") orelse return .{ .why = fail(in, "summary has no paths", .{}) };
        return .{ .paths = p.array.items };
    }
    return .{ .why = fail(in, "no summary line: run the case with --summary=json", .{}) };
}

test "took finds each path in the summary's paths, and names what it took when one is missing" {
    var state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer state.deinit();
    var in: Inputs = undefined;
    in.arena = state.allocator();
    in.stderr = "{\"type\":\"note\"}\n{\"type\":\"summary\",\"ok\":true,\"paths\":[\"coded_group_by\",\"entry_keys\"]}\n";
    try std.testing.expect(try missingPath(in, &.{ "entry_keys", "coded_group_by" }) == null);
    const why = (try missingPath(in, &.{ "entry_keys", "owner_groups" })).?;
    try std.testing.expectEqualStrings("did not take owner_groups (took coded_group_by,entry_keys)", why);
    in.stderr = "{\"type\":\"error\",\"ok\":false}\n";
    try std.testing.expect(try missingPath(in, &.{"entry_keys"}) != null);
}

test "avoided paths fail a case that took one, and name what it took" {
    var state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer state.deinit();
    var in: Inputs = undefined;
    in.arena = state.allocator();
    in.stderr = "{\"type\":\"summary\",\"ok\":true,\"paths\":[\"hash_group_by\",\"float_plan_program\"]}\n";
    const why = (try takenPath(in, &.{ "dense_fold", "float_plan_program" })).?;
    try std.testing.expectEqualStrings(
        "took float_plan_program, which this case declines (took hash_group_by,float_plan_program)",
        why,
    );
    try std.testing.expect(try takenPath(in, &.{ "dense_fold", "entry_keys" }) == null);
    in.stderr = "{\"type\":\"summary\",\"ok\":true,\"paths\":[]}\n";
    try std.testing.expect(try takenPath(in, &.{"float_plan_program"}) == null);
    // No summary is no evidence either way: the case is not run with `--summary=json`.
    in.stderr = "{\"type\":\"error\",\"ok\":false}\n";
    try std.testing.expect(try takenPath(in, &.{"float_plan_program"}) != null);
}

/// stderr is NDJSON records whose types are exactly `names`.
fn modeStderrTypes(in: Inputs, spec: Spec) !Reason {
    const want = spec.names orelse return error.MissingNames;
    var it = std.mem.splitScalar(u8, std.mem.trim(u8, in.stderr, " \n"), '\n');
    var seen: std.ArrayList([]const u8) = .empty;
    while (it.next()) |line| {
        const v = compare.parse(in.arena, line) catch return fail(in, "stderr line is not JSON", .{});
        const t = v.object.get("type").?.string;
        if (indexOf(seen.items, t) == null) try seen.append(in.arena, t);
    }
    if (seen.items.len != want.len) return fail(in, "record types {s}", .{try std.mem.join(in.arena, ",", seen.items)});
    for (want) |w| if (indexOf(seen.items, w) == null) return fail(in, "no {s} record", .{w});
    return null;
}

/// `--explain` prints its JSON and writes no answer, even when `-o` names a file.
fn modeExplainOnly(in: Inputs, _: Spec) !Reason {
    const v = compare.parse(in.arena, in.text) catch return fail(in, "explanation is not JSON", .{});
    if (v != .object or v.object.get("explain") == null) return fail(in, "no explain object", .{});
    if (in.path.len != 0) if (std.Io.Dir.cwd().access(in.io, in.path, .{})) |_| return fail(
        in,
        "an explanation wrote {s}",
        .{in.path},
    ) else |_| {};
    return null;
}

// ---- Bloom filters, checked from parquet-format's BloomFilter.md alone (never through zpq's own reader)

const salt = [8]u32{ 0x47B6137B, 0x44974D91, 0x8824AD5B, 0xA2B7289D, 0x705495C7, 0x2DF1424B, 0x9EFC4947, 0x5C6BFB31 };

/// The spec's block_check.
fn blockCheck(bits: []const u8, h: u64) bool {
    const blocks: u64 = bits.len / 32;
    const i: usize = @intCast(((h >> 32) * blocks) >> 32);
    const x: u32 = @truncate(h);
    for (salt, 0..) |s, k| {
        const w = std.mem.readInt(u32, bits[i * 32 + 4 * k ..][0..4], .little);
        if ((w >> @intCast((x *% s) >> 27)) & 1 == 0) return false;
    }
    return true;
}

/// The PLAIN bytes a writer hashes for a stored value (a BYTE_ARRAY without its length prefix).
fn plainBytes(arena: Allocator, physical: []const u8, v: std.json.Value) ![]const u8 {
    if (v == .object) {
        const hex = v.object.get("$bytes").?.string;
        const out = try arena.alloc(u8, hex.len / 2);
        _ = try std.fmt.hexToBytes(out, hex);
        return out;
    }
    const out = try arena.alloc(u8, 8);
    if (std.mem.eql(u8, physical, "INT32")) {
        std.mem.writeInt(u32, out[0..4], @truncate(@as(u128, @bitCast(@as(i128, try num(v))))), .little);
        return out[0..4];
    }
    if (std.mem.eql(u8, physical, "INT64")) {
        std.mem.writeInt(u64, out[0..8], @truncate(@as(u128, @bitCast(@as(i128, try num(v))))), .little);
        return out[0..8];
    }
    const f = try floatOfJson(v);
    if (std.mem.eql(u8, physical, "FLOAT")) {
        std.mem.writeInt(u32, out[0..4], @bitCast(@as(f32, @floatCast(f))), .little);
        return out[0..4];
    }
    if (std.mem.eql(u8, physical, "DOUBLE")) {
        std.mem.writeInt(u64, out[0..8], @bitCast(f), .little);
        return out[0..8];
    }
    return error.BadPhysicalType;
}

/// Every stored value of every chunk with a filter tests present in it; no filter admits everything; and the
/// chunks `names` and `bloom_on` select carry a filter in every row group. `types` are the chunks' physical types.
fn modeBloom(in: Inputs, spec: Spec) !Reason {
    const file = if (in.path.len != 0) in.path else in.fixture;
    var argv: std.ArrayList([]const u8) = .empty;
    try argv.appendSlice(in.arena, &.{ in.python, "tools/check/readback.py", file, "--bloom" });
    const out = try oracle_mod.capture(in.gpa, in.io, argv.items);
    defer in.gpa.free(out.stderr);
    defer in.gpa.free(out.stdout);
    if (out.code != 0) return fail(in, "{s}", .{std.mem.trim(u8, out.stderr, " \t\r\n")});
    const groups = try compare.parse(in.arena, try in.arena.dupe(u8, out.stdout));
    var filters: usize = 0;
    var prng = std.Random.DefaultPrng.init(1);
    for (groups.array.items, 0..) |g, ri| for (g.array.items, 0..) |chunk, ci| {
        const o = chunk.object;
        const path = o.get("path").?.string;
        if (spec.types) |want| if (!std.mem.eql(u8, o.get("physical").?.string, want[ci]))
            return fail(in, "rg {d} {s}: physical type {s}", .{ ri, path, o.get("physical").?.string });
        const named = if (spec.names) |names| indexOf(names, path) != null else false;
        const by_rule = if (spec.bloom_on) |rule| std.mem.eql(u8, rule, "dictionary") and
            o.get("dictionary").?.bool else false;
        if (o.get("bits").? == .null) {
            if (named or by_rule) return fail(in, "rg {d} {s}: no filter", .{ ri, path });
            continue;
        }
        if (spec.bloom_on != null and !named and
            !by_rule) return fail(in, "rg {d} {s}: an unwanted filter", .{ ri, path });
        filters += 1;
        const hex = o.get("bits").?.string;
        const bits = try in.arena.alloc(u8, hex.len / 2);
        _ = try std.fmt.hexToBytes(bits, hex);
        if (bits.len == 0 or
            bits.len % 32 != 0) return fail(in, "rg {d} {s}: {d}-byte bitset", .{ ri, path, bits.len });
        const physical = o.get("physical").?.string;
        for (o.get("values").?.array.items) |v| {
            const h = std.hash.XxHash64.hash(0, try plainBytes(in.arena, physical, v));
            if (!blockCheck(bits, h)) return fail(in, "rg {d} {s}: a stored value tests absent", .{ ri, path });
        }
        // A filter that says "maybe" to everything would pass the loop above.
        var hits: usize = 0;
        for (0..200) |_| hits += @intFromBool(blockCheck(bits, prng.random().int(u64)));
        if (hits == 200) return fail(in, "rg {d} {s}: the filter admits everything", .{ ri, path });
    };
    if (filters == 0 and spec.bloom_on == null) return fail(in, "no Bloom filters written", .{});
    return null;
}

test "the Bloom block check finds what the spec's insert put there" {
    var bits: [64]u8 = @splat(0);
    const h = std.hash.XxHash64.hash(0, "parquet");
    // block_insert, from the spec
    const i: usize = @intCast(((h >> 32) * 2) >> 32);
    const x: u32 = @truncate(h);
    for (salt, 0..) |s, k| {
        const at = bits[i * 32 + 4 * k ..][0..4];
        std.mem.writeInt(
            u32,
            at,
            std.mem.readInt(u32, at, .little) | (@as(u32, 1) << @intCast((x *% s) >> 27)),
            .little,
        );
    }
    try std.testing.expect(blockCheck(&bits, h));
    try std.testing.expect(!blockCheck(&bits, std.hash.XxHash64.hash(0, "absent")));
    try std.testing.expectEqual(@as(u64, 0x3C9D29275C52E429), std.hash.XxHash64.hash(0, "parquet"));
}

test "zpq's \"NaN\" is the float in a float column and text in a text column" {
    var state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer state.deinit();
    var in: Inputs = undefined;
    in.arena = state.allocator();
    const row = (try compare.parse(in.arena, try in.arena.dupe(u8, "{\"x\": \"NaN\", \"s\": \"NaN\"}"))).object;
    const got = (try zpqByName(in, row, &.{ "x", "s" }, &.{ .plain, .plain }, &.{ "DOUBLE", "VARCHAR" })).?;
    try std.testing.expect(got[0] == .special and got[0].special == .nan);
    try std.testing.expect(got[1] == .text);
}
