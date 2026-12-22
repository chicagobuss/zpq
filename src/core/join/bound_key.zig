//! Bound key reader: the one place a join or selective key expression is evaluated.
//!
//! The plan binds a key once (`Binding`: producer, column, SQL integer type, operation). An operator opens a `Reader`
//! for the column's physical layout and hands it each batch of that producer. What comes back (`Keys`) is an
//! ordinary `Batch.Column` holding the evaluated key, NULLs intact, with the one selection it was checked under and
//! the row count. `Keys` holds no source batch: a kernel that takes `Keys` cannot reach the raw column or the
//! `Binding`, so a key filter, the lookup and the hash join cannot disagree about the offset, the overflow rule or
//! the type, and none of them can run before the check. The caller keeps the batch for payloads and ordinals.
//!
//! Which rows are checked: every row of `Keys.selected` (all rows when null) whose key is not NULL, whether or not
//! any build row would match it. A row WHERE dropped, or a NULL key, raises nothing: SQL filters before it computes.
//! Dictionary entries no such row references raise nothing either. A consumer must read no row outside
//! `Keys.selected`: its key was never checked. A batch that names two different selections (`SelectedBatch.selected`
//! and `Batch.sel`) is refused, since checking under one and consuming under the other would hide an overflow.
//!
//! Borrowing: a plain column key is returned as it came. A computed key borrows the levels (and, for a small
//! dictionary, the codes) and writes only values into the caller's scratch. `Keys` expires when the scratch is reused
//! or the source batch goes away.

const std = @import("std");
const eval = @import("../filter/eval.zig");
const ast = @import("../expr/ast.zig");
const selection = @import("../filter/selection.zig");
const SelectedBatch = @import("../selected_batch.zig").SelectedBatch;
const Batch = eval.Batch;

/// A producer's number within one plan: a table, a CTE reader or a UNION ALL arm. Two aliases of one file differ.
pub const BindingId = enum(u32) { _ };

/// `column`, `column + k` or `column - k`. Kept apart so the error names the operator the query wrote.
pub const Op = union(enum) { column, add: i64, sub: i64 };

pub const Binding = struct {
    producer: BindingId,
    col_idx: u32,
    /// The SQL type the operation is checked in (`ast.IntType`), not the machine integer that stores it.
    /// Null for a bare string or bytes column (`.column` only).
    sql: ?ast.IntType,
    op: Op = .column,
};

/// One batch, and whose it is.
pub const Source = struct { producer: BindingId, rows: SelectedBatch };

/// The evaluated key, the only rows whose keys were checked (null: all of them), and the batch's row count.
pub const Keys = struct { key: Batch.Column, selected: ?*const selection.SelectionVector, rows: usize };

pub const OpenError = error{JoinKeyType};
pub const Error = error{ WrongProducer, BadColumn, OutOfMemory, IntegerOverflowAdd, IntegerOverflowSub };

/// The decoded integer width a key of SQL type `sql` is stored in, or null where no reader evaluates it exactly
/// (unsigned and HUGEINT arithmetic). The one rule for which `Reader(T)` a binding opens.
pub fn storedBits(sql: ast.IntType) ?u16 {
    return switch (sql) {
        .i8, .i16, .i32 => 32,
        .i64 => 64,
        .i128, .u8, .u16, .u32, .u64 => null,
    };
}

/// Specialized by physical layout only: `T` is the decoded key type (`i32`, `i64` or `[]const u8`).
pub fn Reader(comptime T: type) type {
    if (T != i32 and T != i64 and T != []const u8) @compileError("bound key reader: i32, i64 or string columns");
    const is_str = T == []const u8;
    return struct {
        const Self = @This();
        pub const Col = eval.ColumnT(T);
        const name = if (is_str) "string" else @typeName(T);
        const Step = if (is_str) enum { column } else union(enum) { column, add: T, sub: T };

        producer: BindingId,
        col_idx: u32,
        step: Step,
        /// The SQL type's range, which may be narrower than `T` (SMALLINT in an INT32 column).
        lo: if (is_str) void else T,
        hi: if (is_str) void else T,

        /// Value storage for computed keys. `gpa` must draw from the query's ledger (`core/memory.zig:Charged`).
        pub const Scratch = struct {
            gpa: std.mem.Allocator,
            values: if (is_str) void else []T = if (is_str) {} else &.{},

            pub fn deinit(s: *Scratch) void {
                if (comptime !is_str) s.gpa.free(s.values);
                s.* = undefined;
            }

            fn take(s: *Scratch, n: usize) error{OutOfMemory}![]T {
                if (comptime is_str) unreachable;
                if (s.values.len < n) {
                    s.gpa.free(s.values);
                    s.values = &.{};
                    s.values = try s.gpa.alloc(T, n);
                }
                return s.values[0..n];
            }
        };

        /// Refuses what this reader cannot evaluate exactly: a SQL type stored in another width, unsigned and
        /// HUGEINT arithmetic, and a constant outside `binding.sql`'s range. SQL types `TINYINT + 200` or
        /// `SMALLINT + 40000` wider than the column (`typeof(x::TINYINT + 200)` is `INTEGER` in DuckDB);
        /// computing in `binding.sql` would turn valid sums like `100::TINYINT + 200` into a false overflow.
        pub fn open(binding: Binding) OpenError!Self {
            if (comptime is_str) {
                if (binding.sql != null or binding.op != .column) return error.JoinKeyType;
                return .{ .producer = binding.producer, .col_idx = binding.col_idx, .step = .column, .lo = {}, .hi = {} };
            }
            const int_sql = binding.sql orelse return error.JoinKeyType;
            const stored_bits = storedBits(int_sql) orelse return error.JoinKeyType;
            if (stored_bits != @bitSizeOf(T)) return error.JoinKeyType;
            const lo: T = @intCast(int_sql.minValue());
            const hi: T = @intCast(int_sql.maxValue());
            const step: Step = switch (binding.op) {
                .column => .column,
                .add => |k| .{ .add = std.math.cast(T, k) orelse return error.JoinKeyType },
                .sub => |k| .{ .sub = std.math.cast(T, k) orelse return error.JoinKeyType },
            };
            switch (step) {
                .column => {},
                .add, .sub => |k| if (k < lo or k > hi) return error.JoinKeyType,
            }
            return .{
                .producer = binding.producer,
                .col_idx = binding.col_idx,
                .step = step,
                .lo = lo,
                .hi = hi,
            };
        }

        pub fn next(r: *const Self, scratch: *Scratch, src: Source) Error!Keys {
            if (src.producer != r.producer) return error.WrongProducer;
            const batch = src.rows.batch;
            const n = batch.num_rows;
            const selected = try effective(src.rows);
            if (r.col_idx >= batch.cols.len) return error.BadColumn;
            const col = batch.cols[r.col_idx];
            if (!std.mem.eql(u8, @tagName(col), name)) return error.BadColumn;
            const c: Col = @field(col, name);
            // Flat integer rows only: a nested column, a folded histogram or a DECIMAL is not this key.
            if (c.max_rep != 0 or c.levels_only_rows != null or c.hist != null) return error.BadColumn;
            if (c.unscaled != null or c.dict_unscaled != null) return error.BadColumn;
            if (c.def_levels) |dl| if (dl.len < n) return error.BadColumn;
            const coded = c.codesOnly();
            if (coded) {
                if (c.codes.?.len < n) return error.BadColumn;
            } else if (c.values.len < n) return error.BadColumn;
            if (coded) {
                // Every code is checked here, NULL rows' fillers too: the codes pass through to kernels that index
                // the dictionary without looking (`hash_join.zig:fillScaled`).
                var top: u32 = 0;
                for (c.codes.?[0..n]) |code| top = @max(top, code);
                if (n != 0 and top >= c.dict.len) return error.BadColumn;
            }
            if (is_str or r.step == .column or n == 0) return .{ .key = col, .selected = selected, .rows = n };
            if (comptime is_str) unreachable;

            var out: Col = .{ .values = &.{}, .def_levels = c.def_levels, .max_def = c.max_def };
            out.has_nulls = c.has_nulls;
            if (!coded) {
                const vals = try scratch.take(n);
                if (r.apply(c.values[0..n], vals)) try r.blame(selected, c, n);
                out.values = vals;
            } else if (c.dict.len <= n) {
                // The codes pass through untouched; one evaluation per dictionary entry. An entry that fails is an
                // error only if a kept row holds it.
                const dict = try scratch.take(c.dict.len);
                if (r.apply(c.dict, dict)) try r.blame(selected, c, n);
                out.codes = c.codes;
                out.dict = dict;
            } else {
                // More entries than rows: evaluating the dictionary would cost more than the rows do.
                const vals = try scratch.take(n);
                for (vals, c.codes.?[0..n]) |*v, code| v.* = c.dict[code];
                if (r.apply(vals, vals)) try r.blame(selected, c, n);
                out.values = vals;
            }
            return .{ .key = @unionInit(Batch.Column, name, out), .selected = selected, .rows = n };
        }

        /// The one selection of a batch, its length and word count checked. Two different ones are refused.
        fn effective(rows: SelectedBatch) error{BadColumn}!?*const selection.SelectionVector {
            try rows.validate();
            const n = rows.batch.num_rows;
            const inner = rows.batch.sel orelse return rows.selected;
            if (inner.len != n or inner.mask.len != n / 64 + @intFromBool(n % 64 != 0)) return error.BadColumn;
            if (rows.selected) |outer| if (outer != inner) return error.BadColumn;
            return inner;
        }

        const One = struct { value: T, failed: bool };

        inline fn one(r: *const Self, comptime op: std.meta.Tag(Step), v: T, k: T) One {
            const res = if (op == .add) @addWithOverflow(v, k) else @subWithOverflow(v, k);
            return .{ .value = res[0], .failed = res[1] != 0 or res[0] < r.lo or res[0] > r.hi };
        }

        /// Evaluates every slot with no branch on NULL or selection, and says whether any slot failed. `in` and `out`
        /// may be the same slice.
        fn apply(r: *const Self, in: []const T, out: []T) bool {
            var failed: u1 = 0;
            switch (r.step) {
                .column => unreachable,
                inline .add, .sub => |k, op| for (in, out) |v, *o| {
                    const res = r.one(op, v, k);
                    o.* = res.value;
                    failed |= @intFromBool(res.failed);
                },
            }
            return failed != 0;
        }

        /// Some slot failed. Raise only if a kept, non-NULL row holds a failing value: the slot may be a NULL row's
        /// filler, a row WHERE dropped, or a dictionary entry nothing kept refers to.
        fn blame(r: *const Self, selected: ?*const selection.SelectionVector, c: Col, n: usize) Error!void {
            const coded = c.codesOnly();
            for (0..n) |i| {
                if (c.def_levels) |dl| if (dl[i] < c.max_def) continue;
                if (selected) |s| if ((s.mask[i / 64] >> @intCast(i % 64)) & 1 == 0) continue;
                const v = if (coded) c.dict[c.codes.?[i]] else c.values[i];
                switch (r.step) {
                    .column => unreachable,
                    .add => |k| if (r.one(.add, v, k).failed) return error.IntegerOverflowAdd,
                    .sub => |k| if (r.one(.sub, v, k).failed) return error.IntegerOverflowSub,
                }
            }
        }
    };
}

const testing = std.testing;
const hash_join = @import("hash_join.zig");
const core_memory = @import("../memory.zig");

const fact: BindingId = @fromBackingInt(@intCast(0));
const other: BindingId = @fromBackingInt(@intCast(1));
const max32 = std.math.maxInt(i32);

fn source(batch: *const Batch) Source {
    return .{ .producer = fact, .rows = .{ .batch = batch } };
}

test "bound key: a plain column is borrowed as it came, and another producer's batch is refused" {
    const R = Reader(i32);
    const vals = [_]i32{ 3, max32 };
    const cols = [_]Batch.Column{.{ .i32 = .{ .values = &vals } }};
    const batch: Batch = .{ .cols = &cols, .num_rows = 2 };
    var scratch: R.Scratch = .{ .gpa = testing.failing_allocator };
    const r = try R.open(.{ .producer = fact, .col_idx = 0, .sql = .i32 });
    const keys = try r.next(&scratch, source(&batch));
    try testing.expectEqual(@as([*]const i32, &vals), keys.key.i32.values.ptr);
    const stranger: Source = .{ .producer = other, .rows = .{ .batch = &batch } };
    try testing.expectError(error.WrongProducer, r.next(&scratch, stranger));
}

test "bound key: checked in the SQL type on every kept non-NULL row, and on no other" {
    const R = Reader(i32);
    var scratch: R.Scratch = .{ .gpa = testing.allocator };
    defer scratch.deinit();
    const r = try R.open(.{ .producer = fact, .col_idx = 0, .sql = .i32, .op = .{ .add = 1 } });

    // Row 1 is NULL and its slot holds a filler that would overflow.
    const vals = [_]i32{ 6, max32, -1 };
    const defs = [_]u32{ 1, 0, 1 };
    const nullable = [_]Batch.Column{.{ .i32 = .{ .values = &vals, .def_levels = &defs, .max_def = 1 } }};
    var batch: Batch = .{ .cols = &nullable, .num_rows = 3 };
    const keys = try r.next(&scratch, source(&batch));
    try testing.expectEqual(@as(i32, 7), keys.key.i32.values[0]);
    try testing.expectEqual(@as(i32, 0), keys.key.i32.values[2]);
    try testing.expectEqual(@as([*]const u32, &defs), keys.key.i32.def_levels.?.ptr);

    // The same slot, not NULL: an error although no build exists to match or miss it.
    const required = [_]Batch.Column{.{ .i32 = .{ .values = &vals } }};
    batch.cols = &required;
    try testing.expectError(error.IntegerOverflowAdd, r.next(&scratch, source(&batch)));

    // WHERE dropped that row: no error, and the selection the key was checked under comes back, from either field.
    var mask = [_]u64{0b101};
    var where: selection.SelectionVector = .{ .allocator = testing.allocator, .len = 3, .mask = &mask, .owned = false };
    const outer = try r.next(&scratch, .{ .producer = fact, .rows = .{ .batch = &batch, .selected = &where } });
    try testing.expect(outer.selected == &where and outer.rows == 3);
    var restricted = batch.restrictedTo(&where);
    try testing.expect((try r.next(&scratch, source(&restricted))).selected == &where);
    _ = try r.next(&scratch, .{ .producer = fact, .rows = .{ .batch = &restricted, .selected = &where } });

    // Two different selections, or one of the wrong shape: refused, never guessed at.
    var all = [_]u64{0b111};
    const every: selection.SelectionVector = .borrowed(&all, 3);
    const two: Source = .{ .producer = fact, .rows = .{ .batch = &restricted, .selected = &every } };
    try testing.expectError(error.BadColumn, r.next(&scratch, two));
    where.len = 2;
    try testing.expectError(error.BadColumn, r.next(&scratch, source(&restricted)));
    where.len = 3;
    where.mask = &.{};
    try testing.expectError(error.BadColumn, r.next(&scratch, source(&restricted)));
    restricted.sel = &every;
    try testing.expectError(error.IntegerOverflowAdd, r.next(&scratch, source(&restricted)));
}

test "bound key: subtraction, a SQL type narrower than its storage, and BIGINT" {
    const R = Reader(i32);
    var scratch: R.Scratch = .{ .gpa = testing.allocator };
    defer scratch.deinit();
    const small = try R.open(.{ .producer = fact, .col_idx = 0, .sql = .i16, .op = .{ .sub = 1 } });
    const cols = [_]Batch.Column{.{ .i32 = .{ .values = &.{ 5, std.math.minInt(i16) } } }};
    var batch: Batch = .{ .cols = &cols, .num_rows = 1 };
    try testing.expectEqual(@as(i32, 4), (try small.next(&scratch, source(&batch))).key.i32.values[0]);
    batch.num_rows = 2;
    try testing.expectError(error.IntegerOverflowSub, small.next(&scratch, source(&batch)));

    const W = Reader(i64);
    var wide_scratch: W.Scratch = .{ .gpa = testing.allocator };
    defer wide_scratch.deinit();
    const wide = try W.open(.{ .producer = fact, .col_idx = 0, .sql = .i64, .op = .{ .add = 1 } });
    const wide_cols = [_]Batch.Column{.{ .i64 = .{ .values = &.{ max32, std.math.maxInt(i64) } } }};
    var wide_batch: Batch = .{ .cols = &wide_cols, .num_rows = 1 };
    try testing.expectEqual(@as(i64, max32) + 1, (try wide.next(&wide_scratch, source(&wide_batch))).key.i64.values[0]);
    wide_batch.num_rows = 2;
    try testing.expectError(error.IntegerOverflowAdd, wide.next(&wide_scratch, source(&wide_batch)));
}

test "bound key: open refuses what it cannot evaluate exactly; next refuses another layout" {
    const b: Binding = .{ .producer = fact, .col_idx = 0, .sql = .i32, .op = .{ .add = 1 } };
    try testing.expectError(error.JoinKeyType, Reader(i64).open(b));
    var wide = b;
    wide.sql = .i64;
    try testing.expectError(error.JoinKeyType, Reader(i32).open(wide));
    var unsigned = b;
    unsigned.sql = .u32;
    try testing.expectError(error.JoinKeyType, Reader(i32).open(unsigned));
    var big = b;
    big.op = .{ .add = @as(i64, max32) + 1 };
    try testing.expectError(error.JoinKeyType, Reader(i32).open(big));
    // Constants outside a narrower SQL type widen the expression in SQL (`TINYINT + 200` -> `INTEGER`), so this
    // reader refuses them rather than computing in the narrower width and raising a false overflow on `100 + 200`.
    try testing.expectError(
        error.JoinKeyType,
        Reader(i32).open(.{ .producer = fact, .col_idx = 0, .sql = .i8, .op = .{ .add = 200 } }),
    );
    try testing.expectError(
        error.JoinKeyType,
        Reader(i32).open(.{ .producer = fact, .col_idx = 0, .sql = .i8, .op = .{ .sub = 200 } }),
    );
    try testing.expectError(
        error.JoinKeyType,
        Reader(i32).open(.{ .producer = fact, .col_idx = 0, .sql = .i16, .op = .{ .add = 40_000 } }),
    );
    try testing.expectError(
        error.JoinKeyType,
        Reader(i32).open(.{ .producer = fact, .col_idx = 0, .sql = .i16, .op = .{ .sub = 40_000 } }),
    );

    const R = Reader(i32);
    var scratch: R.Scratch = .{ .gpa = testing.failing_allocator };
    const r = try R.open(b);
    const cols = [_]Batch.Column{ .{ .i64 = .{ .values = &.{1} } }, .{ .i32 = .{ .values = &.{} } } };
    var batch: Batch = .{ .cols = &cols, .num_rows = 1 };
    try testing.expectError(error.BadColumn, r.next(&scratch, source(&batch)));
    var short = b;
    short.col_idx = 1;
    try testing.expectError(error.BadColumn, (try R.open(short)).next(&scratch, source(&batch)));
    short.col_idx = 2;
    try testing.expectError(error.BadColumn, (try R.open(short)).next(&scratch, source(&batch)));
    // A scratch that cannot allocate fails the batch and holds nothing.
    batch.cols = &.{.{ .i32 = .{ .values = &.{1} } }};
    try testing.expectError(error.OutOfMemory, r.next(&scratch, source(&batch)));
}

test "bound key: dictionary codes pass through; an entry fails only when a kept row holds it" {
    const R = Reader(i32);
    var scratch: R.Scratch = .{ .gpa = testing.allocator };
    defer scratch.deinit();
    const r = try R.open(.{ .producer = fact, .col_idx = 0, .sql = .i32, .op = .{ .add = 1 } });
    const dict = [_]i32{ 10, max32, 30 };
    var codes = [_]u32{ 2, 0, 0, 2 };
    const defs = [_]u32{ 1, 1, 0, 1 };
    var coded: eval.ColumnT(i32) = .{ .values = &.{}, .codes = &codes, .dict = &dict };
    coded.def_levels = &defs;
    coded.max_def = 1;
    const cols = [_]Batch.Column{.{ .i32 = coded }};
    const batch: Batch = .{ .cols = &cols, .num_rows = 4 };
    const keys = try r.next(&scratch, source(&batch));
    try testing.expectEqual(@as([*]const u32, &codes), keys.key.i32.codes.?.ptr);
    try testing.expectEqualSlices(i32, &.{ 11, 31 }, &.{ keys.key.i32.dict[0], keys.key.i32.dict[2] });
    try testing.expect(keys.key.i32.codesOnly());
    codes[3] = 1;
    try testing.expectError(error.IntegerOverflowAdd, r.next(&scratch, source(&batch)));
    // A code past the dictionary is refused on every path that hands codes on: computed, plain, and at a NULL row.
    codes[3] = 3;
    try testing.expectError(error.BadColumn, r.next(&scratch, source(&batch)));
    const plain_key = try R.open(.{ .producer = fact, .col_idx = 0, .sql = .i32 });
    try testing.expectError(error.BadColumn, plain_key.next(&scratch, source(&batch)));
    codes[3] = 2;
    codes[2] = 3;
    try testing.expectError(error.BadColumn, r.next(&scratch, source(&batch)));
    codes[2] = 0;

    // More entries than rows: only the rows are evaluated, into plain values.
    const two_rows = [_]Batch.Column{.{ .i32 = .{ .values = &.{}, .codes = codes[0..2], .dict = &dict } }};
    const few: Batch = .{ .cols = &two_rows, .num_rows = 2 };
    const plain = try r.next(&scratch, source(&few));
    try testing.expectEqualSlices(i32, &.{ 31, 11 }, plain.key.i32.values);
    try testing.expect(plain.key.i32.codes == null);
    codes[1] = 3;
    try testing.expectError(error.BadColumn, r.next(&scratch, source(&few)));
}

test "bound key: evaluated keys drive the hash join for plain and coded probes alike" {
    const R = Reader(i32);
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    {
        var charged: core_memory.Charged = .{ .child = testing.allocator, .budget = &ledger };
        var scratch: R.Scratch = .{ .gpa = charged.allocator() };
        defer scratch.deinit();
        // dim.key = 5, 7, 5, NULL; probe (key + 1) = 5, 8, NULL, 7 matches build rows {0, 2}, none, none, {1}.
        const dim_key: Reader(i32).Col = .{ .values = &.{ 5, 7, 5, 0 }, .def_levels = &.{ 1, 1, 1, 0 }, .max_def = 1 };
        const dim = [_]Batch.Column{.{ .i32 = dim_key }};
        var table = try hash_join.Table.build(testing.allocator, &ledger, &.{.{ .domain = .i32 }}, &dim, 4, 1);
        defer table.deinit();
        var probe_scratch = hash_join.ProbeScratch.init(testing.allocator, &ledger);
        defer probe_scratch.deinit();
        const r = try R.open(.{ .producer = fact, .col_idx = 0, .sql = .i32, .op = .{ .add = 1 } });
        const defs = [_]u32{ 1, 1, 0, 1 };
        var coded_probe: eval.ColumnT(i32) = .{ .values = &.{}, .codes = &.{ 0, 1, 0, 2 } };
        coded_probe.dict = &.{ 4, 7, 6 };
        coded_probe.def_levels = &defs;
        coded_probe.max_def = 1;
        const layouts = [_]Batch.Column{
            .{ .i32 = .{ .values = &.{ 4, 7, 0, 6 }, .def_levels = &defs, .max_def = 1 } },
            .{ .i32 = coded_probe },
        };
        for (layouts) |layout| {
            const batch: Batch = .{ .cols = &.{layout}, .num_rows = 4 };
            const keys = try r.next(&scratch, source(&batch));
            const chunk = try table.prepareProbe(&probe_scratch, &.{keys.key}, 4);
            var probe_rows: [8]u32 = undefined;
            var build_rows: [8]u32 = undefined;
            var pairs: hash_join.Pairs = .{ .probe = &probe_rows, .build = &build_rows };
            var cursor: hash_join.Cursor = .{};
            try testing.expect(try table.probe(&chunk, null, &cursor, &pairs));
            try testing.expectEqual(@as(usize, 3), pairs.len);
            var matched: [4]u8 = @splat(0);
            for (pairs.probe[0..3], pairs.build[0..3]) |p, b| {
                matched[p] += 1;
                try testing.expect(if (p == 0) b == 0 or b == 2 else p == 3 and b == 1);
            }
            try testing.expectEqualSlices(u8, &.{ 2, 0, 0, 1 }, &matched);
        }
    }
    // Everything the join and the reader drew is back.
    try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
}

test "bound key: string reader borrows plain and coded keys, checks codes, and rejects sql or arithmetic" {
    const R = Reader([]const u8);
    var scratch: R.Scratch = .{ .gpa = testing.failing_allocator };
    defer scratch.deinit();
    const r = try R.open(.{ .producer = fact, .col_idx = 0, .sql = null });
    try testing.expectError(error.JoinKeyType, R.open(.{ .producer = fact, .col_idx = 0, .sql = .i32 }));
    try testing.expectError(error.JoinKeyType, R.open(.{ .producer = fact, .col_idx = 0, .sql = null, .op = .{ .add = 1 } }));

    const vals = [_][]const u8{ "alpha", "", "beta" };
    const defs = [_]u32{ 1, 1, 0 };
    const plain_cols = [_]Batch.Column{.{ .string = .{ .values = &vals, .def_levels = &defs, .max_def = 1 } }};
    const plain: Batch = .{ .cols = &plain_cols, .num_rows = 3 };
    const got_plain = try r.next(&scratch, source(&plain));
    try testing.expectEqual(@as([*]const []const u8, &vals), got_plain.key.string.values.ptr);
    try testing.expectEqual(@as([*]const u32, &defs), got_plain.key.string.def_levels.?.ptr);

    var codes = [_]u32{ 0, 1, 0 };
    var coded_col: eval.ColumnT([]const u8) = .{ .values = &.{}, .codes = &codes, .dict = &.{ "alpha", "beta" } };
    coded_col.def_levels = &defs;
    coded_col.max_def = 1;
    const coded_cols = [_]Batch.Column{.{ .string = coded_col }};
    const coded: Batch = .{ .cols = &coded_cols, .num_rows = 3 };
    const got_coded = try r.next(&scratch, source(&coded));
    try testing.expectEqual(@as(?[]const u32, &codes), got_coded.key.string.codes);

    const stranger: Source = .{ .producer = other, .rows = .{ .batch = &plain } };
    try testing.expectError(error.WrongProducer, r.next(&scratch, stranger));
    codes[2] = 2;
    try testing.expectError(error.BadColumn, r.next(&scratch, source(&coded)));
}
