//! Window functions over a Parquet file that is already in window order. The file's rows are sorted by the window's
//! PARTITION BY columns and then its ORDER BY columns (the SQL layer has the engine's own ORDER BY do that), so a
//! partition is a run of rows equal on the first and a peer group a run equal on the second. One pass finds the runs,
//! each call is computed over them, and the file's columns plus one column per call are written to a new file.
//!
//! The whole file is held in memory (decoded, then the answer beside it): the same bound as an ORDER BY with no LIMIT,
//! refused as `ExceededMemoryBudget` past `--max-memory`. Columns are carried in the lane they were decoded in, so a
//! value passes through to the output exactly as it was read; only the new columns are computed.
const std = @import("std");
const builtin = @import("builtin");
const nowMonoNs = @import("../clock.zig").monoNs;
const schema = @import("../core/schema.zig");
const metadata = @import("../core/parquet/metadata.zig");
const column_mod = @import("../core/parquet/column.zig");
const decimal_mod = @import("../core/parquet/decimal.zig");
const consumer = @import("../core/consumer.zig");
const consumer_column = @import("../core/consumer/column.zig");
const filter_eval = @import("../core/filter/eval.zig");
const expr_agg = @import("../core/expr/agg.zig");
const expr_ast = @import("../core/expr/ast.zig");
const streaming = @import("../core/writer/streaming.zig");
const local_fs = @import("../local_fs.zig");
const write = @import("write.zig");
const core_memory = @import("../core/memory.zig");
const spawn = @import("../core/spawn.zig");
const system = @import("../core/system.zig");
const worker_stack = @import("../core/scan/types.zig").WORKER_STACK_SIZE;
const sql_literals = @import("../core/expr/sql_literals.zig");
const row_radix_sort = @import("row_radix_sort.zig");
const row_sample_sort = @import("row_sample_sort.zig");
const rank = @import("rank.zig");
const mem_stage = @import("mem_stage.zig");
const lane_load = @import("lane_load.zig");
const LaneTag = lane_load.LaneTag;
const chunkOf = lane_load.chunkOf;
/// Every task once, by whichever threads start: a chunk of a pass is never bound to a thread that may not.
fn spawnTasks(comptime T: type, tasks: []T, comptime func: fn (*T) void) void {
    spawn.eachTask(T, tasks, .{ .stack_size = worker_stack }, func);
}

const Column = filter_eval.Batch.Column;
const OutputCol = expr_agg.OutputCol;

const plan_types = @import("../core/expr/window_plan.zig");
pub const Func = plan_types.Func;
pub const Bound = plan_types.Bound;
pub const Frame = plan_types.Frame;
pub const Default = plan_types.Default;

/// A call with its argument resolved to a column of the table.
pub const Call = struct {
    func: Func,
    arg: ?usize = null,
    offset: u32 = 1,
    default: Default = .null,
    frame: Frame = .{},
};

pub const Spec = struct {
    partition: []const usize,
    order: []const usize,
    /// The ORDER BY key sorts descending (it is then the only one, where a call reaches by an offset).
    descending: bool = false,
    calls: []const Call,
};

pub const Error = error{
    /// A column of a type the pass does not carry (nested, INT96, INTERVAL).
    WindowColumnType,
    /// More rows than the pass indexes.
    WindowTooManyRows,
    /// `lag` / `lead` default of a type the column's lane does not take.
    WindowDefaultType,
    /// A SUM past what its result type holds.
    WindowSumOverflow,
    /// A window function over a type it has no meaning for (SUM of text).
    WindowArgumentType,
    /// A RANGE offset on a key that is no integer, DECIMAL, DOUBLE, DATE or TIMESTAMP (without a time zone), or of a kind the
    /// key does not take (an INTERVAL on a number, a number on a TIMESTAMP).
    WindowRangeKey,
    /// A RANGE offset that reaches the wrong way: DuckDB's "Invalid RANGE PRECEDING value".
    WindowRangeOffset,
    /// A key and its RANGE offset that add up past the key's type (a DECIMAL's 38 digits, a DATE's range).
    WindowRangeOverflow,
    /// A key or a RANGE offset that does not fit the type DuckDB brings both to before the sum: 38 digits, once a
    /// DECIMAL key and a fractional offset are at one scale, which DuckDB reports as a Conversion Error.
    WindowRangeCast,
    ExceededMemoryBudget,
};

/// The columns of a file in memory, each in the lane it decoded to; a DECIMAL is its unscaled integers.
pub const Table = struct {
    rows: usize,
    cols: []const Column,
    elems: []const schema.SchemaElement,
    /// Column `i`'s DECIMAL type, when it has one.
    decs: []const ?expr_ast.Dec,
};

// ---- cells

fn nullAt(c: Column, i: usize) bool {
    return switch (c) {
        inline else => |x| if (x.def_levels) |dl| dl[i] < x.max_def else false,
    };
}

/// Whether rows `i` and `j` hold the same value: NULL equals NULL, -0.0 equals +0.0, and NaN equals NaN,
/// sharing canonical scalar normalization with `row_radix_sort`.
fn sameAt(c: Column, i: usize, j: usize) bool {
    const ni = nullAt(c, i);
    const nj = nullAt(c, j);
    if (ni or nj) return ni and nj;
    return switch (c) {
        .f32 => |x| row_radix_sort.normF32(x.values[i]) == row_radix_sort.normF32(x.values[j]),
        .f64 => |x| row_radix_sort.normF64(x.values[i]) == row_radix_sort.normF64(x.values[j]),
        .string => |x| std.mem.eql(u8, x.values[i], x.values[j]),
        inline else => |x| x.values[i] == x.values[j],
    };
}

/// Rows `i` and `j`, neither NULL, in canonical total value order (sharing `row_radix_sort` float normalization
/// so -0.0 == +0.0 and NaN sorts above every number). Residual callers: `min`/`max` sliding deque, `RangeKey`
/// offset comparisons, and the general `SortOrder` fallback when radix/sample sorting is ineligible or unfunded.
fn orderAt(c: Column, i: usize, j: usize, unsigned: bool) std.math.Order {
    if (unsigned) switch (c) {
        .i32 => |x| return std.math.order(@as(u32, @bitCast(x.values[i])), @as(u32, @bitCast(x.values[j]))),
        .i64 => |x| return std.math.order(@as(u64, @bitCast(x.values[i])), @as(u64, @bitCast(x.values[j]))),
        else => {},
    };
    return switch (c) {
        .f32 => |x| std.math.order(row_radix_sort.normF32(x.values[i]), row_radix_sort.normF32(x.values[j])),
        .f64 => |x| std.math.order(row_radix_sort.normF64(x.values[i]), row_radix_sort.normF64(x.values[j])),
        .string => |x| std.mem.order(u8, x.values[i], x.values[j]),
        .boolean => |x| std.math.order(@intFromBool(x.values[i]), @intFromBool(x.values[j])),
        inline else => |x| std.math.order(x.values[i], x.values[j]),
    };
}

// ---- partitions and peers

const Runs = struct {
    /// Per row: the first row of its partition, the row after its partition's last, the first row of its peer group
    /// and the row after the group's last; and the number of peer groups the partition has had up to the row.
    pstart: []u32,
    pend: []u32,
    gstart: []u32,
    gend: []u32,
    dense: []u32,
};

fn runs(a: std.mem.Allocator, t: Table, spec: Spec) !Runs {
    const n = t.rows;
    const r: Runs = .{
        .pstart = try a.alloc(u32, n),
        .pend = try a.alloc(u32, n),
        .gstart = try a.alloc(u32, n),
        .gend = try a.alloc(u32, n),
        .dense = try a.alloc(u32, n),
    };
    for (0..n) |i| {
        var new_part = i == 0;
        var new_peer = i == 0;
        if (i > 0) {
            for (spec.partition) |c| if (!sameAt(t.cols[c], i - 1, i)) {
                new_part = true;
            };
            new_peer = new_part;
            if (!new_peer) for (spec.order) |c| if (!sameAt(t.cols[c], i - 1, i)) {
                new_peer = true;
            };
        }
        const me: u32 = @intCast(i);
        r.pstart[i] = if (new_part) me else r.pstart[i - 1];
        r.gstart[i] = if (new_peer) me else r.gstart[i - 1];
        r.dense[i] = if (new_part) 1 else r.dense[i - 1] + @intFromBool(new_peer);
    }
    var i = n;
    while (i > 0) {
        i -= 1;
        const next: u32 = @intCast(i + 1);
        r.pend[i] = if (i + 1 == n or r.pstart[i + 1] == next) next else r.pend[i + 1];
        r.gend[i] = if (i + 1 == n or r.gstart[i + 1] == next) next else r.gend[i + 1];
    }
    return r;
}

// ---- frames

const Span = struct { lo: u32, hi: u32 };

/// The rows `[lo, hi)` the call's frame covers for row `i`; `lo >= hi` is an empty frame. A RANGE frame is read off the
/// peers (with no ORDER BY every row of the partition is one), and has no offsets: those are `rangeFrames`'.
fn frameOf(f: Frame, r: Runs, i: usize) Span {
    const ps: i64 = r.pstart[i];
    const pe: i64 = r.pend[i];
    const row: i64 = @intCast(i);
    var lo: i64 = undefined;
    var hi: i64 = undefined;
    if (!f.rows) {
        lo = switch (f.start) {
            .unbounded_preceding => ps,
            .current_row => r.gstart[i],
            else => unreachable,
        };
        hi = switch (f.end) {
            .current_row => r.gend[i],
            .unbounded_following => pe,
            else => unreachable,
        };
    } else {
        lo = switch (f.start) {
            .unbounded_preceding => ps,
            .preceding => |k| row - k,
            .current_row => row,
            .following => |k| row + k,
            .unbounded_following => pe,
            else => unreachable,
        };
        hi = switch (f.end) {
            .unbounded_preceding => ps,
            .preceding => |k| row - k + 1,
            .current_row => row + 1,
            .following => |k| row + k + 1,
            .unbounded_following => pe,
            else => unreachable,
        };
    }
    // Both ends inside the partition, a frame that ends before it starts empty.
    lo = std.math.clamp(lo, ps, pe);
    hi = std.math.clamp(hi, lo, pe);
    return .{ .lo = @intCast(lo), .hi = @intCast(hi) };
}

fn reaches(b: Bound) bool {
    return b == .reach_preceding or b == .reach_following;
}

/// A value a RANGE offset moves a key to: an exact integer in the units the key and its offset share, or a double.
const Reached = union(enum) { exact: i256, float: f64 };

const us_per_day: i256 = 86_400_000_000;

/// The widest a DECIMAL holds either way: 38 digits, unscaled.
const decimal_limit: i256 = expr_ast.pow10(38) - 1;

/// The most days from the epoch a DATE holds either way (5881580-07-10 and -5877641-06-25, `calendar.max_date_days`);
/// one more is DuckDB's infinity, and its error to reach.
const max_date_days: i256 = std.math.maxInt(i32) - 1;

/// The ORDER BY key of a RANGE frame with offsets.
const RangeKey = struct {
    col: Column,
    unsigned: bool,
    descending: bool,
    kind: Kind,

    const Kind = union(enum) {
        /// An integer type, with the range it holds.
        integer: struct { lo: i256, hi: i256 },
        /// A DECIMAL's precision and scale, as the file declares them.
        decimal: struct { precision: u8, scale: u8 },
        double,
        /// Days since the epoch.
        date,
        /// Microseconds since the epoch, without a time zone.
        timestamp,
    };

    /// An offset against this key: the units both are brought to, and how the key moves by it.
    const Offset = struct {
        /// The key's value in the common units is `value * mult`.
        mult: i256 = 1,
        off: i256 = 0,
        off_f: f64 = 0,
        interval: ?plan_types.Interval = null,
        /// The range of the type the sum is computed in, when it can leave it.
        limit: ?struct { lo: i256, hi: i256 } = null,
        /// The most a key may be, in the key's own units, when the offset's scale is the wider one and so casts the
        /// key column up: DuckDB casts it before the pass, so one key past this is an error for the query.
        key_max: ?i256 = null,
        /// Digits to drop from the bound, when DuckDB's common type for the key and key + offset keeps the key's
        /// digits left of the point and so rounds the sum.
        round: ?u8 = null,
    };

    fn of(t: Table, ci: usize, descending: bool) !RangeKey {
        const e = t.elems[ci];
        const unsigned = schema.isUnsignedInt(e);
        const kind: Kind = blk: {
            if (t.decs[ci]) |d| break :blk .{ .decimal = .{ .precision = d.precision, .scale = d.scale } };
            if (e.logical_type) |lt| switch (lt) {
                .DATE => break :blk .date,
                .TIMESTAMP => |ts| {
                    if (ts.isAdjustedToUTC or ts.unit != .MICROS) return error.WindowRangeKey;
                    break :blk .timestamp;
                },
                .INTEGER => |it| break :blk .{ .integer = integerLimits(@intCast(it.bitWidth), it.isSigned) },
                else => return error.WindowRangeKey,
            };
            if (e.converted_type) |ct| switch (ct) {
                .DATE => break :blk .date,
                .INT_8 => break :blk .{ .integer = integerLimits(8, true) },
                .INT_16 => break :blk .{ .integer = integerLimits(16, true) },
                .INT_32 => break :blk .{ .integer = integerLimits(32, true) },
                .INT_64 => break :blk .{ .integer = integerLimits(64, true) },
                .UINT_8 => break :blk .{ .integer = integerLimits(8, false) },
                .UINT_16 => break :blk .{ .integer = integerLimits(16, false) },
                .UINT_32 => break :blk .{ .integer = integerLimits(32, false) },
                .UINT_64 => break :blk .{ .integer = integerLimits(64, false) },
                else => return error.WindowRangeKey,
            };
            break :blk switch (e.type orelse return error.WindowRangeKey) {
                .INT32 => .{ .integer = integerLimits(32, true) },
                .INT64 => .{ .integer = integerLimits(64, true) },
                .DOUBLE => .double,
                else => return error.WindowRangeKey,
            };
        };
        return .{ .col = t.cols[ci], .unsigned = unsigned, .descending = descending, .kind = kind };
    }

    fn integerLimits(bits: u8, signed: bool) @FieldType(Kind, "integer") {
        const one: i256 = 1;
        return if (signed)
            .{ .lo = -(one << (bits - 1)), .hi = (one << (bits - 1)) - 1 }
        else
            .{ .lo = 0, .hi = (one << bits) - 1 };
    }

    /// Row `j`'s key as an integer (not a DOUBLE's).
    fn lane(self: RangeKey, j: usize) i256 {
        return switch (self.col) {
            .i32 => |x| if (self.unsigned) @as(u32, @bitCast(x.values[j])) else x.values[j],
            .i64 => |x| if (self.unsigned) @as(u64, @bitCast(x.values[j])) else x.values[j],
            .i128 => |x| x.values[j],
            else => unreachable,
        };
    }

    /// `reach` against this key, or the error for an offset of a kind the key does not take.
    fn resolve(self: RangeKey, reach: plan_types.Reach) !Offset {
        switch (reach) {
            .number => |n| switch (self.kind) {
                .double => return .{ .off_f = expr_ast.decimalToDouble(n.mant, n.scale) },
                // DuckDB adds a DECIMAL key and its offset at the wider of the two scales in 38 digits: the side that
                // does not fit the cast there is a Conversion Error, and a sum that leaves it an Out of Range one.
                .decimal => |k| {
                    const s = @max(k.scale, n.scale);
                    if (!fits38(n.mant, s - n.scale)) return error.WindowRangeCast;
                    var o = try numberOffset(k.scale, n);
                    o.limit = .{ .lo = -decimal_limit, .hi = decimal_limit };
                    if (s > k.scale) o.key_max = expr_ast.pow10(38 - (s - k.scale));
                    // DuckDB's common type keeps the key's digits left of the point: an offset with more decimals
                    // than 38 - (precision - scale) is rounded to that scale, as its bound is cast to the key's.
                    const max_scale = 38 - (k.precision - k.scale);
                    if (s > max_scale) o.round = s - max_scale;
                    return o;
                },
                .integer => |k| {
                    var o = try numberOffset(0, n);
                    if (n.scale == 0) {
                        // DuckDB adds in the key's type, or in the narrowest of INTEGER, BIGINT and HUGEINT that holds
                        // the key's and the offset's both; what leaves it is an error.
                        var range = k;
                        if (n.mant > k.hi) range = widest(k, n.mant);
                        o.limit = .{ .lo = range.lo, .hi = range.hi };
                    } else {
                        // A fractional offset casts the key to DECIMAL(38, its scale) and adds there: a key too big for
                        // that cast is a Conversion Error, and the sum is a DECIMAL's of 38 digits.
                        o.limit = .{ .lo = -decimal_limit, .hi = decimal_limit };
                        o.key_max = expr_ast.pow10(38 - n.scale);
                    }
                    return o;
                },
                .date => {
                    // DuckDB's -(DATE, INTEGER): whole days that fit an INTEGER, summed into the days a DATE holds.
                    if (n.scale != 0 or n.bits > 32) return error.WindowRangeKey;
                    return .{ .off = n.mant, .limit = .{ .lo = -max_date_days, .hi = max_date_days } };
                },
                .timestamp => return error.WindowRangeKey,
            },
            .interval => |iv| switch (self.kind) {
                .date => return .{ .mult = us_per_day, .interval = iv },
                .timestamp => return .{ .interval = iv },
                else => return error.WindowRangeKey,
            },
        }
    }

    fn numberOffset(key_scale: u8, n: plan_types.Number) !Offset {
        const scale = @max(key_scale, n.scale);
        return .{
            .mult = expr_ast.pow10(scale - key_scale),
            .off = @as(i256, n.mant) * expr_ast.pow10(scale - n.scale),
        };
    }

    /// Whether `v` with `shift` more digits still has 38 of them, `|v| * 10^shift <= 10^38 - 1`, without the multiply.
    fn fits38(v: i128, shift: u8) bool {
        return @abs(@as(i256, v)) < expr_ast.pow10(38 - shift);
    }

    /// DuckDB casts the key column to the type it adds the offset in before the pass: a key that does not fit is an
    /// error for the query, whatever row it is on or partition it is in.
    fn admits(self: RangeKey, o: Offset, rows: usize) !void {
        const max = o.key_max orelse return;
        for (0..rows) |j| {
            if (nullAt(self.col, j)) continue;
            if (@abs(self.lane(j)) >= max) return error.WindowRangeCast;
        }
    }

    fn widest(k: @FieldType(Kind, "integer"), mant: i128) @FieldType(Kind, "integer") {
        for ([_]u8{ 32, 64, 128 }) |bits| {
            const r = integerLimits(bits, true);
            if (r.lo <= k.lo and r.hi >= k.hi and mant <= r.hi) return r;
        }
        return integerLimits(128, true);
    }

    /// Row `j`'s key moved by the offset, up (`plus`) or down.
    fn moved(self: RangeKey, o: Offset, j: usize, plus: bool) !Reached {
        if (self.kind == .double) {
            const v = self.col.f64.values[j];
            return .{ .float = if (plus) v + o.off_f else v - o.off_f };
        }
        if (o.interval) |iv| {
            const v = self.lane(j);
            const at: sql_literals.Moment = if (self.kind == .date)
                .{ .days = @intCast(v), .micros = 0 }
            else
                .{ .days = @intCast(@divFloor(v, us_per_day)), .micros = @intCast(@mod(v, us_per_day)) };
            const to = sql_literals.addInterval(at, .{ .months = iv.months, .days = iv.days, .micros = iv.micros }, if (plus) 1 else -1) orelse
                return error.WindowRangeOverflow;
            return .{ .exact = @as(i256, to.days) * us_per_day + to.micros };
        }
        const v = self.lane(j) * o.mult;
        var b = if (plus) v + o.off else v - o.off;
        if (o.limit) |l| if (b < l.lo or b > l.hi) return error.WindowRangeOverflow;
        // DuckDB casts the sum to the common type, rounding half away from zero when it drops digits.
        if (o.round) |drop| {
            const d = expr_ast.pow10(drop);
            const q = @divTrunc(b, d);
            const r = b - q * d;
            b = q * d + if (@abs(r) * 2 >= d) (if (b < 0) -d else d) else 0;
        }
        return .{ .exact = b };
    }

    /// Row `j`'s key against `b`, in the units of the offset that made `b`.
    fn against(self: RangeKey, o: Offset, j: usize, b: Reached) std.math.Order {
        return switch (b) {
            .float => |f| std.math.order(row_radix_sort.normF64(self.col.f64.values[j]), row_radix_sort.normF64(f)),
            .exact => |e| std.math.order(self.lane(j) * o.mult, e),
        };
    }

    /// Whether row `j` comes before `b` in the order of the sort.
    fn before(self: RangeKey, o: Offset, j: usize, b: Reached) bool {
        const ord = self.against(o, j, b);
        return if (self.descending) ord == .gt else ord == .lt;
    }

    fn after(self: RangeKey, o: Offset, j: usize, b: Reached) bool {
        const ord = self.against(o, j, b);
        return if (self.descending) ord == .lt else ord == .gt;
    }

    /// The first row of `[lo, hi)` that does not come before `b`.
    fn lowerBound(self: RangeKey, o: Offset, lo: usize, hi: usize, b: Reached) usize {
        var l = lo;
        var h = hi;
        while (l < h) {
            const mid = l + (h - l) / 2;
            if (self.before(o, mid, b)) l = mid + 1 else h = mid;
        }
        return l;
    }

    /// The first row of `[lo, hi)` that comes after `b`.
    fn upperBound(self: RangeKey, o: Offset, lo: usize, hi: usize, b: Reached) usize {
        var l = lo;
        var h = hi;
        while (l < h) {
            const mid = l + (h - l) / 2;
            if (self.after(o, mid, b)) h = mid else l = mid + 1;
        }
        return l;
    }
};

/// The frames of a RANGE frame with an offset, as DuckDB finds them: the key is the only ORDER BY expression, a row whose key
/// is NULL has its peers for the frame of an offset, and any other row's is searched among the rows with a key. An offset
/// that puts the bound past the row's own key the wrong way is an error.
fn rangeFrames(t: Table, r: Runs, spec: Spec, f: Frame, out: []Span) !void {
    const key = try RangeKey.of(t, spec.order[0], spec.descending);
    const start: ?RangeKey.Offset = switch (f.start) {
        .reach_preceding, .reach_following => |reach| try key.resolve(reach),
        else => null,
    };
    const end: ?RangeKey.Offset = switch (f.end) {
        .reach_preceding, .reach_following => |reach| try key.resolve(reach),
        else => null,
    };
    if (start) |o| try key.admits(o, t.rows);
    if (end) |o| try key.admits(o, t.rows);
    var at: usize = 0;
    while (at < t.rows) {
        const ps: usize = r.pstart[at];
        const pe: usize = r.pend[at];
        // The NULLs of a partition are the rows at one end of it.
        var valid_lo = ps;
        while (valid_lo < pe and nullAt(key.col, valid_lo)) valid_lo += 1;
        var valid_hi = pe;
        while (valid_hi > valid_lo and nullAt(key.col, valid_hi - 1)) valid_hi -= 1;
        for (ps..pe) |row| {
            const peer_lo: usize = r.gstart[row];
            const peer_hi: usize = r.gend[row];
            const keyless = nullAt(key.col, row);
            var lo: usize = switch (f.start) {
                .unbounded_preceding => ps,
                .current_row => peer_lo,
                .reach_preceding => if (keyless) peer_lo else blk: {
                    const o = start.?;
                    const b = try key.moved(o, row, key.descending);
                    if (key.before(o, row, b)) return error.WindowRangeOffset;
                    break :blk key.lowerBound(o, valid_lo, row + 1, b);
                },
                .reach_following => if (keyless) peer_lo else blk: {
                    const o = start.?;
                    const b = try key.moved(o, row, !key.descending);
                    if (key.after(o, row, b)) return error.WindowRangeOffset;
                    break :blk key.lowerBound(o, peer_lo, valid_hi, b);
                },
                else => unreachable,
            };
            var hi: usize = switch (f.end) {
                .current_row => peer_hi,
                .unbounded_following => pe,
                .reach_preceding => if (keyless) peer_hi else blk: {
                    const o = end.?;
                    const b = try key.moved(o, row, key.descending);
                    if (key.before(o, row, b)) return error.WindowRangeOffset;
                    break :blk key.upperBound(o, valid_lo, peer_hi, b);
                },
                .reach_following => if (keyless) peer_hi else blk: {
                    const o = end.?;
                    const b = try key.moved(o, row, !key.descending);
                    if (key.after(o, row, b)) return error.WindowRangeOffset;
                    break :blk key.upperBound(o, row, valid_hi, b);
                },
                else => unreachable,
            };
            // A frame that ends before it starts is empty.
            lo = @min(lo, pe);
            hi = std.math.clamp(hi, lo, pe);
            out[row] = .{ .lo = @intCast(lo), .hi = @intCast(hi) };
        }
        at = pe;
    }
}

/// Every row's frame for `call`, in window order.
fn frames(a: std.mem.Allocator, t: Table, r: Runs, spec: Spec, call: Call) ![]const Span {
    const out = try a.alloc(Span, t.rows);
    if (!call.frame.rows and (reaches(call.frame.start) or reaches(call.frame.end))) {
        try rangeFrames(t, r, spec, call.frame, out);
    } else for (out, 0..) |*s, i| {
        s.* = frameOf(call.frame, r, i);
    }
    return out;
}

// ---- results

/// A computed column and the type to write it as.
const Out = struct {
    col: Column,
    physical: schema.Type,
    /// The column whose annotations the result keeps (a value passed through: lag, lead, min, max).
    from: ?usize = null,
    dec: ?expr_ast.Dec = null,
    nullable: bool,
};

fn i64Out(values: []const i64, def: ?[]const u32, nullable: bool) Out {
    return .{
        .col = .{ .i64 = .{ .values = values, .def_levels = def, .max_def = if (def != null) 1 else 0, .has_nulls = def != null } },
        .physical = .INT64,
        .nullable = nullable,
    };
}

/// A `lag` / `lead` default in a lane of type `T`: an integer in an i32 (when it fits), i64, f32 or f64 lane, a float in
/// an f32 or f64 lane, a string in a string lane. Raised only when a row takes the default.
fn defaultIn(comptime T: type, default: Default) error{WindowDefaultType}!T {
    return switch (default) {
        .null => unreachable,
        .int => |v| switch (T) {
            i32 => std.math.cast(i32, v) orelse error.WindowDefaultType,
            i64 => v,
            f32, f64 => @floatFromInt(v),
            else => error.WindowDefaultType,
        },
        .float => |v| switch (T) {
            f32, f64 => @floatCast(v),
            else => error.WindowDefaultType,
        },
        .string => |v| if (T == []const u8) v else error.WindowDefaultType,
    };
}

/// A `lag` / `lead` default the column's annotation refuses, before any row is read. The default is held in the
/// column's INT32 or INT64 lane, which an 8- or 16-bit annotation does not fill (a default past its range would be
/// written to the pass's file and fail to read back) and an unsigned one reads as the type's maximum when it is negative.
fn checkDefault(t: Table, call: Call) !void {
    const ci = try argOf(call);
    if (call.default != .null) {
        if (t.elems[ci].type == .FIXED_LEN_BYTE_ARRAY and t.decs[ci] == null) return error.WindowDefaultType;
        if (t.elems[ci].effectiveLogicalType()) |lt| {
            if (lt == .DATE or lt == .TIME or lt == .UUID) return error.WindowDefaultType;
            if (lt == .TIMESTAMP) return error.WindowTimestampDefault;
        }
    }
    if (call.default == .int) {
        if (column_mod.IntRange.of(t.elems[ci])) |range| {
            if (call.default.int < range.min or call.default.int > range.max) return error.WindowDefaultType;
        }
        if (call.default.int < 0 and schema.isUnsignedInt(t.elems[ci])) return error.WindowDefaultType;
    }
}

/// The rows `pick` names, in `c`'s lane: a negative pick is NULL, or `default` where one is given.
fn gather(a: std.mem.Allocator, c: Column, pick: []const i64, default: Default) !Column {
    const n = pick.len;
    const def = try a.alloc(u32, n);
    var any_null = false;
    switch (c) {
        inline else => |x, tag| {
            const T = @typeInfo(@TypeOf(x.values)).pointer.child;
            const out = try a.alloc(T, n);
            for (pick, out, def) |p, *o, *d| {
                if (p >= 0) {
                    const j: usize = @intCast(p);
                    o.* = x.values[j];
                    d.* = if (nullAt(c, j)) 0 else 1;
                    if (d.* == 0) any_null = true;
                    continue;
                }
                o.* = if (T == []const u8) "" else std.mem.zeroes(T);
                if (default == .null) {
                    d.* = 0;
                    any_null = true;
                } else {
                    d.* = 1;
                    o.* = try defaultIn(T, default);
                }
            }
            return @unionInit(Column, @tagName(tag), .{ .values = out, .def_levels = def, .max_def = 1, .has_nulls = any_null });
        },
    }
}

fn argOf(call: Call) !usize {
    return call.arg orelse error.WindowArgumentType;
}

fn compute(a: std.mem.Allocator, t: Table, r: Runs, spec: Spec, call: Call) !Out {
    const n = t.rows;
    switch (call.func) {
        .row_number, .rank, .dense_rank => {
            const out = try a.alloc(i64, n);
            for (out, 0..) |*o, i| o.* = switch (call.func) {
                .row_number => @as(i64, @intCast(i - r.pstart[i])) + 1,
                .rank => @as(i64, @intCast(r.gstart[i] - r.pstart[i])) + 1,
                else => r.dense[i],
            };
            return i64Out(out, null, false);
        },
        .percent_rank, .cume_dist => {
            // DuckDB's: the rows before the row's peers over the partition's other rows; the rows up to its peers' last over all.
            const out = try a.alloc(f64, n);
            for (out, 0..) |*o, i| {
                const size: f64 = @floatFromInt(r.pend[i] - r.pstart[i]);
                o.* = if (call.func == .percent_rank)
                    (if (size > 1) @as(f64, @floatFromInt(r.gstart[i] - r.pstart[i])) / (size - 1) else 0)
                else
                    @as(f64, @floatFromInt(r.gend[i] - r.pstart[i])) / size;
            }
            return .{ .col = .{ .f64 = .{ .values = out } }, .physical = .DOUBLE, .nullable = false };
        },
        .lag, .lead => {
            const ci = try argOf(call);
            try checkDefault(t, call);
            const pick = try a.alloc(i64, n);
            for (pick, 0..) |*p, i| {
                const row: i64 = @intCast(i);
                const j = if (call.func == .lag) row - call.offset else row + call.offset;
                p.* = if (j >= r.pstart[i] and j < r.pend[i]) j else -1;
            }
            return .{ .col = try gather(a, t.cols[ci], pick, call.default), .physical = elemType(t, ci), .from = ci, .dec = t.decs[ci], .nullable = true };
        },
        .min, .max => {
            const ci = try argOf(call);
            const c = t.cols[ci];
            const unsigned = ci < t.elems.len and schema.isUnsignedInt(t.elems[ci]);
            const pick = try a.alloc(i64, n);
            const queue = try a.alloc(u32, n);
            const spans = try frames(a, t, r, spec, call);
            const want: std.math.Order = if (call.func == .min) .lt else .gt;
            var i: usize = 0;
            while (i < n) {
                const ps = r.pstart[i];
                const pe = r.pend[i];
                var head: usize = 0;
                var tail: usize = 0;
                var added: usize = ps;
                for (ps..pe) |row| {
                    const span = spans[row];
                    while (added < span.hi) : (added += 1) {
                        if (nullAt(c, added)) continue;
                        // A later value at least as good as the ones queued behind it replaces them.
                        while (tail > head) {
                            const back = queue[tail - 1];
                            const o = orderAt(c, added, back, unsigned);
                            if (o == want or o == .eq) tail -= 1 else break;
                        }
                        queue[tail] = @intCast(added);
                        tail += 1;
                    }
                    while (head < tail and queue[head] < span.lo) head += 1;
                    pick[row] = if (head < tail) @as(i64, queue[head]) else -1;
                }
                i = pe;
            }
            return .{ .col = try gather(a, c, pick, .null), .physical = elemType(t, ci), .from = ci, .dec = t.decs[ci], .nullable = true };
        },
        .first_value, .last_value, .nth_value => {
            const ci = try argOf(call);
            const pick = try a.alloc(i64, n);
            const spans = try frames(a, t, r, spec, call);
            for (pick, 0..) |*p, i| {
                const s = spans[i];
                if (s.lo >= s.hi) {
                    p.* = -1;
                    continue;
                }
                p.* = switch (call.func) {
                    .first_value => @intCast(s.lo),
                    .last_value => @intCast(s.hi - 1),
                    else => if (call.offset - 1 < s.hi - s.lo) @as(i64, @intCast(s.lo + call.offset - 1)) else -1,
                };
            }
            return .{ .col = try gather(a, t.cols[ci], pick, .null), .physical = elemType(t, ci), .from = ci, .dec = t.decs[ci], .nullable = true };
        },
        .ntile => {
            // DuckDB's (SQLite's): the first `rows % buckets` buckets hold one row more than the rest; more buckets than
            // rows is a bucket a row.
            const out = try a.alloc(i64, n);
            for (out, 0..) |*o, i| {
                const total: i64 = @as(i64, r.pend[i]) - r.pstart[i];
                const buckets: i64 = @min(@as(i64, call.offset), total);
                const size = @divTrunc(total, buckets);
                const large = total - buckets * size;
                const small_from = large * (size + 1);
                const idx: i64 = @as(i64, @intCast(i)) - r.pstart[i];
                o.* = if (idx < small_from) 1 + @divTrunc(idx, size + 1) else 1 + large + @divTrunc(idx - small_from, size);
            }
            return i64Out(out, null, false);
        },
        .count_star, .count => {
            const out = try a.alloc(i64, n);
            const spans = try frames(a, t, r, spec, call);
            if (call.func == .count_star) {
                for (out, spans) |*o, s| o.* = s.hi - s.lo;
                return i64Out(out, null, false);
            }
            const c = t.cols[try argOf(call)];
            const pre = try a.alloc(u32, n + 1);
            pre[0] = 0;
            for (0..n) |i| pre[i + 1] = pre[i] + @intFromBool(!nullAt(c, i));
            for (out, spans) |*o, s| o.* = pre[s.hi] - pre[s.lo];
            return i64Out(out, null, false);
        },
        .sum, .avg => return sumOrAvg(a, t, r, spec, call),
    }
}

fn elemType(t: Table, ci: usize) schema.Type {
    if (t.decs[ci]) |d| return d.physical();
    return t.elems[ci].type.?;
}

/// SUM and AVG over the frame. Integers and DECIMALs sum exactly (a sliding i256 total); DOUBLE and FLOAT widen to
/// f64 and accumulate with Neumaier-compensated `F64Sum` without subtraction so sliding frames preserve cancelled bits
/// and recover cleanly when NaN or Infinity leave the frame.
/// The bits of the integer type DuckDB reads column `ci` as, or an error for a column it does not sum as an integer or DECIMAL.
fn integerWidth(t: Table, ci: usize) !u8 {
    if (t.decs[ci] != null) return 128;
    const e = t.elems[ci];
    if (e.logical_type) |lt| switch (lt) {
        .INTEGER => |i| return if (i.isSigned) @intCast(i.bitWidth) else error.WindowArgumentType,
        else => return error.WindowArgumentType,
    };
    if (e.converted_type) |ct| switch (ct) {
        .INT_8 => return 8,
        .INT_16 => return 16,
        .INT_32 => return 32,
        .INT_64 => return 64,
        else => return error.WindowArgumentType,
    };
    return switch (e.type orelse return error.WindowArgumentType) {
        .INT32 => 32,
        .INT64 => 64,
        else => error.WindowArgumentType,
    };
}

/// AVG of `k` integers that sum to `total`, as DuckDB finalizes it: up to 16 bits the sum over the count in doubles,
/// wider in long doubles and rounded once to a double. (A DECIMAL's AVG is a DECIMAL: `Dec.avg`, `expr_agg.meanOf`.)
fn averageOf(total: i128, k: u32, width: u8) f64 {
    if (width <= 16) return @as(f64, @floatFromInt(total)) / @as(f64, @floatFromInt(k));
    return expr_ast.longDoubleMean(total, k);
}

/// Row `i` of a FLOAT or DOUBLE column widened to f64. Caller must ensure `!nullAt(c, i)`.
fn floatAt(c: Column, i: usize) f64 {
    return switch (c) {
        .f32 => |x| @floatCast(x.values[i]),
        .f64 => |x| x.values[i],
        else => unreachable,
    };
}

const FloatFrameMode = enum { whole, prefix, suffix, sliding };

fn classifyPartitionFrames(spans: []const Span, ps: usize, pe: usize) FloatFrameMode {
    var all_whole = true;
    var all_prefix = true;
    var all_suffix = true;
    for (ps..pe) |row| {
        const s = spans[row];
        if (s.lo != ps) {
            all_whole = false;
            all_prefix = false;
        }
        if (s.hi != pe) {
            all_whole = false;
            all_suffix = false;
        }
        if (!all_prefix and !all_suffix) return .sliding;
    }
    if (all_whole) return .whole;
    if (all_prefix) return .prefix;
    return .suffix;
}

/// Compensated binary64 SUM/AVG for FLOAT and DOUBLE columns across all supported window frames.
/// Uses `expr_agg.F64Sum` with zero subtraction:
///   - whole-partition frames: single forward pass + broadcast (O(N) time, O(1) scratch)
///   - prefix frames (`lo == ps`): single forward pass advancing `hi` (O(N) time, O(1) scratch)
///   - suffix frames (`hi == pe`): single backward pass retreating `lo` (O(N) time, O(1) scratch)
///   - general sliding frames: two-stack monoid queue (SWAG) over `F64Sum` with a single global
///     `front_suf` buffer sized to `max(span.hi - span.lo)` across sliding partitions, charged to `a`
///     (O(N) total work, deterministic across worker counts, exact peer identity, clean NaN/Inf exit,
///     and `-0.0`-only frames returning `-0.0`).
fn sumOrAvgFloat(
    a: std.mem.Allocator,
    n: usize,
    r: Runs,
    spans: []const Span,
    cnt: []const u32,
    c: Column,
    def: []u32,
    any_null: *bool,
    is_avg: bool,
) !Out {
    const out = try a.alloc(f64, n);

    // Pre-scan sliding partitions once to bound the shared two-stack suffix buffer.
    var max_w: usize = 0;
    {
        var at: usize = 0;
        while (at < n) {
            const ps: usize = r.pstart[at];
            const pe: usize = r.pend[at];
            if (classifyPartitionFrames(spans, ps, pe) == .sliding) {
                for (ps..pe) |row| {
                    const s = spans[row];
                    const w: usize = @intCast(s.hi - s.lo);
                    if (w > max_w) max_w = w;
                }
            }
            at = pe;
        }
    }

    const front_suf: []expr_agg.F64Sum = if (max_w > 0) try a.alloc(expr_agg.F64Sum, max_w) else &.{};
    defer if (front_suf.len > 0) a.free(front_suf);

    var at: usize = 0;
    while (at < n) {
        const ps: usize = r.pstart[at];
        const pe: usize = r.pend[at];
        switch (classifyPartitionFrames(spans, ps, pe)) {
            .whole => {
                const k = cnt[pe] - cnt[ps];
                if (k == 0) {
                    @memset(def[ps..pe], 0);
                    @memset(out[ps..pe], 0.0);
                    any_null.* = true;
                } else {
                    var acc = expr_agg.F64Sum.identity;
                    for (ps..pe) |i| {
                        if (!nullAt(c, i)) acc.add(floatAt(c, i));
                    }
                    const s = acc.result();
                    const val = if (is_avg) s / @as(f64, @floatFromInt(k)) else s;
                    @memset(def[ps..pe], 1);
                    @memset(out[ps..pe], val);
                }
            },
            .prefix => {
                var acc = expr_agg.F64Sum.identity;
                var hi_p: usize = ps;
                for (ps..pe) |row| {
                    const hi: usize = spans[row].hi;
                    while (hi_p < hi) : (hi_p += 1) {
                        if (!nullAt(c, hi_p)) acc.add(floatAt(c, hi_p));
                    }
                    const k = cnt[hi] - cnt[ps];
                    if (k == 0) {
                        def[row] = 0;
                        out[row] = 0.0;
                        any_null.* = true;
                    } else {
                        def[row] = 1;
                        const s = acc.result();
                        out[row] = if (is_avg) s / @as(f64, @floatFromInt(k)) else s;
                    }
                }
            },
            .suffix => {
                var acc = expr_agg.F64Sum.identity;
                var lo_p: usize = pe;
                var row = pe;
                while (row > ps) {
                    row -= 1;
                    const lo: usize = spans[row].lo;
                    while (lo_p > lo) {
                        lo_p -= 1;
                        if (!nullAt(c, lo_p)) acc.add(floatAt(c, lo_p));
                    }
                    const k = cnt[pe] - cnt[lo];
                    if (k == 0) {
                        def[row] = 0;
                        out[row] = 0.0;
                        any_null.* = true;
                    } else {
                        def[row] = 1;
                        const s = acc.result();
                        out[row] = if (is_avg) s / @as(f64, @floatFromInt(k)) else s;
                    }
                }
            },
            .sliding => {
                var lo_p: usize = ps;
                var mid: usize = ps;
                var hi_p: usize = ps;
                var front_base: usize = ps;
                var back_sum = expr_agg.F64Sum.identity;
                for (ps..pe) |row| {
                    const span = spans[row];
                    const lo: usize = span.lo;
                    const hi: usize = span.hi;
                    std.debug.assert(lo >= lo_p and hi >= hi_p and lo <= hi);

                    if (lo >= hi_p) {
                        lo_p = lo;
                        mid = lo;
                        hi_p = lo;
                        front_base = lo;
                        back_sum = expr_agg.F64Sum.identity;
                    }

                    while (hi_p < hi) : (hi_p += 1) {
                        if (!nullAt(c, hi_p)) back_sum.add(floatAt(c, hi_p));
                    }

                    if (lo > mid) {
                        const len = hi_p - lo;
                        var acc = expr_agg.F64Sum.identity;
                        var idx = len;
                        while (idx > 0) {
                            idx -= 1;
                            if (!nullAt(c, lo + idx)) acc.add(floatAt(c, lo + idx));
                            front_suf[idx] = acc;
                        }
                        front_base = lo;
                        mid = hi_p;
                        back_sum = expr_agg.F64Sum.identity;
                    }
                    lo_p = lo;

                    const k = cnt[hi] - cnt[lo];
                    if (k == 0) {
                        def[row] = 0;
                        out[row] = 0.0;
                        any_null.* = true;
                        continue;
                    }
                    def[row] = 1;
                    const has_front = lo < mid and cnt[mid] > cnt[lo];
                    const has_back = mid < hi and cnt[hi] > cnt[mid];
                    var total = expr_agg.F64Sum.identity;
                    if (has_front) total = front_suf[lo - front_base];
                    if (has_back) {
                        if (has_front) total.merge(back_sum) else total = back_sum;
                    }
                    const s = total.result();
                    out[row] = if (is_avg) s / @as(f64, @floatFromInt(k)) else s;
                }
            },
        }
        at = pe;
    }

    return .{
        .col = .{ .f64 = .{ .values = out, .def_levels = def, .max_def = 1, .has_nulls = any_null.* } },
        .physical = .DOUBLE,
        .nullable = true,
    };
}

/// Row `i` of an integer or DECIMAL column as a 256-bit integer, 0 for NULL.
fn integerAt(c: Column, i: usize) i256 {
    if (nullAt(c, i)) return 0;
    return switch (c) {
        .i32 => |x| x.values[i],
        .i64 => |x| x.values[i],
        .i128 => |x| x.values[i],
        else => unreachable,
    };
}

fn sumOrAvg(a: std.mem.Allocator, t: Table, r: Runs, spec: Spec, call: Call) !Out {
    const n = t.rows;
    const spans = try frames(a, t, r, spec, call);
    const ci = try argOf(call);
    const c = t.cols[ci];
    const is_avg = call.func == .avg;
    const def = try a.alloc(u32, n);
    var any_null = false;
    const cnt = try a.alloc(u32, n + 1);
    cnt[0] = 0;
    for (0..n) |i| cnt[i + 1] = cnt[i] + @intFromBool(!nullAt(c, i));

    switch (c) {
        .i32, .i64, .i128 => {
            // Only the types DuckDB sums as integers and DECIMALs: a DATE, a time or an unsigned integer is another function's.
            const width = try integerWidth(t, ci);
            // The sum of each row's frame, exact: the frames of a partition move forward, so a sliding total adds each row
            // once and takes it out once, in 256 bits, which no frame's sum or step of it can overflow. A DECIMAL's AVG
            // is finalized from that total before it narrows, since a frame of 38-digit values can pass i128 while its
            // mean fits.
            const mean_dec: ?expr_ast.Dec = if (is_avg) if (t.decs[ci]) |d| d.avg() else null else null;
            const sums = try a.alloc(i128, n);
            var at: usize = 0;
            while (at < n) {
                const ps: usize = r.pstart[at];
                const pe: usize = r.pend[at];
                var total: i256 = 0;
                var lo_p: usize = ps;
                var hi_p: usize = ps;
                for (ps..pe) |row| {
                    const span = spans[row];
                    std.debug.assert(span.lo >= lo_p);
                    while (hi_p < span.hi) : (hi_p += 1) total += integerAt(c, hi_p);
                    while (lo_p < span.lo) : (lo_p += 1) total -= integerAt(c, lo_p);
                    if (mean_dec) |m| {
                        const k = cnt[span.hi] - cnt[span.lo];
                        // The frame total is under 2^32 values of under 10^38: it fits the 192 bits the mean takes.
                        sums[row] = if (k == 0) 0 else try expr_agg.meanOf(@intCast(total), k, m.scale - t.decs[ci].?.scale);
                    } else sums[row] = std.math.cast(i128, total) orelse return error.WindowSumOverflow;
                }
                at = pe;
            }
            if (mean_dec) |m| {
                for (def, spans) |*d, s| d.* = @intFromBool(cnt[s.hi] > cnt[s.lo]);
                any_null = std.mem.indexOfScalar(u32, def, 0) != null;
                return .{ .col = .{ .i128 = .{ .values = sums, .def_levels = def, .max_def = 1, .has_nulls = any_null } }, .physical = m.physical(), .dec = m, .nullable = true };
            }
            if (is_avg) {
                const out = try a.alloc(f64, n);
                for (out, def, spans, 0..) |*o, *d, s, i| {
                    const k = cnt[s.hi] - cnt[s.lo];
                    d.* = @intFromBool(k > 0);
                    if (k == 0) {
                        o.* = 0;
                        any_null = true;
                        continue;
                    }
                    o.* = averageOf(sums[i], k, width);
                }
                return .{ .col = .{ .f64 = .{ .values = out, .def_levels = def, .max_def = 1, .has_nulls = any_null } }, .physical = .DOUBLE, .nullable = true };
            }
            if (t.decs[ci]) |dd| {
                const out = try a.alloc(i128, n);
                const limit = expr_ast.pow10(38);
                for (out, def, spans, 0..) |*o, *d, s, i| {
                    d.* = @intFromBool(cnt[s.hi] > cnt[s.lo]);
                    o.* = sums[i];
                    if (d.* == 0) any_null = true;
                    if (o.* >= limit or o.* <= -limit) return error.WindowSumOverflow;
                }
                const wide: expr_ast.Dec = .{ .precision = 38, .scale = dd.scale };
                return .{ .col = .{ .i128 = .{ .values = out, .def_levels = def, .max_def = 1, .has_nulls = any_null } }, .physical = wide.physical(), .dec = wide, .nullable = true };
            }
            if (c == .i128) return error.WindowArgumentType;
            // BIGINT, as zpq's own sum is (DuckDB's is a HUGEINT, which it writes to Parquet as a DOUBLE): a frame past
            // 64 bits is an error, by frame.
            const out = try a.alloc(i64, n);
            for (out, def, spans, 0..) |*o, *d, s, i| {
                d.* = @intFromBool(cnt[s.hi] > cnt[s.lo]);
                if (d.* == 0) any_null = true;
                o.* = std.math.cast(i64, sums[i]) orelse return error.WindowSumOverflow;
            }
            return .{ .col = .{ .i64 = .{ .values = out, .def_levels = def, .max_def = 1, .has_nulls = any_null } }, .physical = .INT64, .nullable = true };
        },
        .f32, .f64 => return sumOrAvgFloat(a, n, r, spans, cnt, c, def, &any_null, is_avg),
        else => return error.WindowArgumentType,
    }
}

/// The window columns for `spec`'s calls over `t`, in call order.
pub fn columns(a: std.mem.Allocator, t: Table, spec: Spec) ![]const Out {
    if (t.rows > std.math.maxInt(u32) - 1) return error.WindowTooManyRows;
    const r = try runs(a, t, spec);
    const out = try a.alloc(Out, spec.calls.len);
    for (spec.calls, out) |call, *o| o.* = try compute(a, t, r, spec, call);
    return out;
}

// ---- files

const Loaded = struct { table: Table, names: []const []const u8 };

/// An output column for a decoded one, typed as the file typed it.
fn passThrough(name: []const u8, c: Column, elem: schema.SchemaElement, dec: ?expr_ast.Dec) OutputCol {
    return .{
        .name = name,
        .col = c,
        .parquet_type = if (dec) |d| d.physical() else elem.type.?,
        .type_length = if (dec != null) null else elem.type_length,
        .nullable = (elem.repetition_type orelse .REQUIRED) != .REQUIRED,
        .logical_type = if (dec != null) null else elem.logical_type,
        .logical_type_raw = if (dec != null) &.{} else elem.logical_type_raw,
        .converted_type = if (dec != null) null else elem.converted_type,
        .dec = dec,
    };
}

pub const Request = struct {
    input: []const u8,
    output: []const u8,
    pass: plan_types.Pass,
    max_memory: usize = std.math.maxInt(usize),
    threads: usize = 0,
    /// `ZPQ_WINDOW_TRACE`: report the pass's phase times on stderr.
    trace: bool = false,
};

fn indexOf(names: []const []const u8, name: []const u8) !usize {
    for (names, 0..) |n, i| if (std.mem.eql(u8, n, name)) return i;
    return error.WindowColumnType;
}

const SortIdx = struct { col: usize, descending: bool, nulls_first: bool, unsigned: bool = false };

const SortOrder = struct {
    cols: []const Column,
    keys: []const SortIdx,

    /// General residual comparator for `std.sort.block` fallback when normalized radix/sample sorting is
    /// ineligible or unfunded. Equal rows keep their original order because `std.sort.block` is stable.
    fn less(self: SortOrder, x: u32, y: u32) bool {
        for (self.keys) |k| {
            const c = self.cols[k.col];
            const nx = nullAt(c, x);
            const ny = nullAt(c, y);
            if (nx or ny) {
                if (nx and ny) continue;
                return if (nx) k.nulls_first else !k.nulls_first;
            }
            const o = orderAt(c, x, y, k.unsigned);
            if (o == .eq) continue;
            return (o == .lt) != k.descending;
        }
        return false;
    }
};

const SortMode = enum { none, radix64, radix96, radix128, radix192, sample_sort, block_sort };

const FixedKeySpec = struct {
    col: usize,
    nullable: bool,
    descending: bool,
    nulls_first: bool,
    unsigned: bool,
    value_width: usize,
    total_width: usize,
};

fn buildFixedKeySpecs(
    cols: []const Column,
    keys: []const SortIdx,
    part_len: usize,
    out_specs: []FixedKeySpec,
) ?struct { total_bytes: usize, part_bytes: usize } {
    if (keys.len == 0) return null;
    var total_bytes: usize = 0;
    var part_bytes: usize = 0;
    for (keys, 0..) |k, i| {
        const c = cols[k.col];
        const vw: usize = switch (c) {
            .boolean => 1,
            .i32, .f32 => 4,
            .i64, .f64 => 8,
            .i128 => 16,
            .string => return null,
        };
        const nullable = switch (c) {
            inline else => |x| x.def_levels != null,
        };
        const tw = vw + @intFromBool(nullable);
        out_specs[i] = .{
            .col = k.col,
            .nullable = nullable,
            .descending = k.descending,
            .nulls_first = k.nulls_first,
            .unsigned = k.unsigned,
            .value_width = vw,
            .total_width = tw,
        };
        total_bytes += tw;
        if (i < part_len) part_bytes += tw;
    }
    if (total_bytes == 0 or total_bytes > 24) return null;
    return .{ .total_bytes = total_bytes, .part_bytes = part_bytes };
}

inline fn encodeWindowFixedKey(
    specs: []const FixedKeySpec,
    cols: []const Column,
    row: usize,
    dst: *[24]u8,
) void {
    var at: usize = 0;
    for (specs) |fs| {
        const c = cols[fs.col];
        const is_null = nullAt(c, row);
        if (row_radix_sort.encodeNullCell(dst, &at, fs.nullable, is_null, fs.nulls_first, fs.value_width)) continue;
        const out = dst[at..];
        switch (c) {
            .boolean => |x| out[0] = @intFromBool(x.values[row]) ^ row_radix_sort.descMask(fs.descending),
            .i32 => |x| row_radix_sort.encodeOrdered(i32, x.values[row], fs.unsigned, fs.descending, out),
            .i64 => |x| row_radix_sort.encodeOrdered(i64, x.values[row], fs.unsigned, fs.descending, out),
            .i128 => |x| row_radix_sort.encodeOrdered(i128, x.values[row], false, fs.descending, out),
            .f32 => |x| row_radix_sort.encodeOrdered(f32, x.values[row], false, fs.descending, out),
            .f64 => |x| row_radix_sort.encodeOrdered(f64, x.values[row], false, fs.descending, out),
            .string => unreachable,
        }
        at += fs.value_width;
    }
}

inline fn samePrefix(comptime E: type, a: E, b: E, part_bytes: usize) bool {
    if (part_bytes == 0) return true;
    if (comptime E == row_radix_sort.Key64Row32) {
        if (part_bytes >= 8) return a.k0 == b.k0;
        const shift: u6 = @intCast((8 - part_bytes) * 8);
        return (a.k0 >> shift) == (b.k0 >> shift);
    } else if (comptime E == row_radix_sort.Key96Row32) {
        if (part_bytes == 4) return a.k_hi == b.k_hi;
        if (part_bytes < 4) {
            const shift: u5 = @intCast((4 - part_bytes) * 8);
            return (a.k_hi >> shift) == (b.k_hi >> shift);
        }
        if (a.k_hi != b.k_hi) return false;
        const rem = part_bytes - 4;
        if (rem >= 8) return a.k_lo == b.k_lo;
        const shift: u6 = @intCast((8 - rem) * 8);
        return (a.k_lo >> shift) == (b.k_lo >> shift);
    } else if (comptime E == row_radix_sort.Key128Row32) {
        if (part_bytes == 8) return a.k0 == b.k0;
        if (part_bytes < 8) {
            const shift: u6 = @intCast((8 - part_bytes) * 8);
            return (a.k0 >> shift) == (b.k0 >> shift);
        }
        if (a.k0 != b.k0) return false;
        const rem = part_bytes - 8;
        if (rem >= 8) return a.k1 == b.k1;
        const shift: u6 = @intCast((8 - rem) * 8);
        return (a.k1 >> shift) == (b.k1 >> shift);
    } else {
        if (part_bytes <= 8) {
            if (part_bytes == 8) return a.k0 == b.k0;
            const shift: u6 = @intCast((8 - part_bytes) * 8);
            return (a.k0 >> shift) == (b.k0 >> shift);
        }
        if (a.k0 != b.k0) return false;
        if (part_bytes <= 16) {
            const rem = part_bytes - 8;
            if (rem == 8) return a.k1 == b.k1;
            const shift: u6 = @intCast((8 - rem) * 8);
            return (a.k1 >> shift) == (b.k1 >> shift);
        }
        if (a.k1 != b.k1) return false;
        const rem = part_bytes - 16;
        if (rem >= 8) return a.k2 == b.k2;
        const shift: u6 = @intCast((8 - rem) * 8);
        return (a.k2 >> shift) == (b.k2 >> shift);
    }
}

fn fillFixedEntries(
    comptime E: type,
    entries: []E,
    specs: []const FixedKeySpec,
    cols: []const Column,
    threads: usize,
) void {
    const n = entries.len;
    if (n == 0) return;
    const w = @min(@as(usize, 256), @min(@max(@as(usize, 1), threads), @max(@as(usize, 1), n / 4096)));
    if (w <= 1) {
        var buf: [24]u8 = @splat(0);
        for (entries, 0..) |*e, i| {
            @memset(buf[0..E.key_bytes], 0);
            encodeWindowFixedKey(specs, cols, i, &buf);
            e.* = E.initRow(buf[0..E.key_bytes].*, @intCast(i));
        }
        return;
    }
    var cursor: std.atomic.Value(usize) = .init(0);
    const FillTask = struct {
        entries: []E,
        specs: []const FixedKeySpec,
        cols: []const Column,
        workers: usize,
        cursor: *std.atomic.Value(usize),
        fn run(t: *@This()) void {
            var buf: [24]u8 = @splat(0);
            while (true) {
                const wi = t.cursor.fetchAdd(1, .monotonic);
                if (wi >= t.workers) return;
                const lo = t.entries.len / t.workers * wi + @min(wi, t.entries.len % t.workers);
                const hi = t.entries.len / t.workers * (wi + 1) + @min(wi + 1, t.entries.len % t.workers);
                for (lo..hi) |i| {
                    @memset(buf[0..E.key_bytes], 0);
                    encodeWindowFixedKey(t.specs, t.cols, i, &buf);
                    t.entries[i] = E.initRow(buf[0..E.key_bytes].*, @intCast(i));
                }
            }
        }
    };
    var tasks_buf: [256]FillTask = undefined;
    for (tasks_buf[0..w]) |*t| t.* = .{
        .entries = entries,
        .specs = specs,
        .cols = cols,
        .workers = w,
        .cursor = &cursor,
    };
    spawnTasks(FillTask, tasks_buf[0..w], FillTask.run);
}

/// A sorted position's place in its partition: `row_number` is `in_part`, `rank` `in_part - in_peers + 1` and
/// `dense_rank` `groups`.
const Place = struct {
    /// Positions since the partition's first and since the peer group's first, this one included.
    in_part: u32 = 0,
    in_peers: u32 = 0,
    /// The partition's peer groups up to this position's.
    groups: u32 = 0,

    fn next(p: Place, new_part: bool, new_peers: bool) Place {
        if (new_part) return .{ .in_part = 1, .in_peers = 1, .groups = 1 };
        return .{
            .in_part = p.in_part + 1,
            .in_peers = if (new_peers) 1 else p.in_peers + 1,
            .groups = p.groups + @intFromBool(new_peers),
        };
    }

    /// The place at a chunk's end, from the place before the chunk (`prev`), whether the chunk's first position starts a
    /// partition or a peer group, and `tail`, the chunk's end counted from the chunk's own start.
    fn join(prev: Place, new_part: bool, new_peers: bool, tail: Place, len: usize) Place {
        if (new_part or tail.in_part < len) return tail;
        return .{
            .in_part = prev.in_part + tail.in_part,
            .in_peers = if (!new_peers and tail.in_peers == len) prev.in_peers + tail.in_peers else tail.in_peers,
            .groups = prev.groups + tail.groups - @intFromBool(!new_peers),
        };
    }
};

/// Whether `evalFused` computes every call: rank calls, and `lag` / `lead` whose default the column's lane takes. A
/// default it does not take is an error only where a row uses it, which the general route finds row by row.
fn fusable(t: Table, calls: []const Call) bool {
    for (calls) |c| switch (c.func) {
        .row_number, .rank, .dense_rank => {},
        .lag, .lead => {
            const ci = c.arg orelse return false;
            if (c.default == .null) continue;
            switch (t.cols[ci]) {
                inline else => |x| {
                    _ = defaultIn(@typeInfo(@TypeOf(x.values)).pointer.child, c.default) catch return false;
                },
            }
        },
        else => return false,
    };
    return calls.len > 0;
}

/// A `lag` / `lead` call: the value `by` positions back or ahead in the partition, else the default.
const Shift = struct {
    /// The call's index among the pass's results.
    at: usize,
    src: Column,
    back: bool,
    by: u32,
    default: Default,
    /// The values in the source's lane, and their definition levels.
    out: Column,
    defs: []u32,
    any_null: std.atomic.Value(bool) = .init(false),

    fn chunk(s: *Shift, comptime E: type, entries: []const E, part_bytes: usize, lo: usize, hi: usize) void {
        switch (s.src) {
            inline else => |x, tag| {
                const T = @typeInfo(@TypeOf(x.values)).pointer.child;
                const out = @constCast(@field(s.out, @tagName(tag)).values);
                const zero: T = if (T == []const u8) "" else std.mem.zeroes(T);
                const default: ?T = if (s.default == .null) null else defaultIn(T, s.default) catch unreachable;
                var any_null = false;
                for (lo..hi) |i| {
                    const row = entries[i].row;
                    const j = if (s.back) i -% s.by else i +% s.by;
                    if (j < entries.len and samePrefix(E, entries[j], entries[i], part_bytes)) {
                        const from = entries[j].row;
                        out[row] = x.values[from];
                        const is_null = if (x.def_levels) |dl| dl[from] < x.max_def else false;
                        s.defs[row] = @intFromBool(!is_null);
                        any_null = any_null or is_null;
                    } else {
                        out[row] = default orelse zero;
                        s.defs[row] = @intFromBool(default != null);
                        any_null = any_null or default == null;
                    }
                }
                if (any_null) s.any_null.store(true, .monotonic);
            },
        }
    }
};

/// The pass's calls computed straight off entries sorted by (partition bytes, order bytes, row), each value written at
/// its row: no permutation, gathered columns, `Runs` or scatter. A partition is a run equal on the first `part_bytes`,
/// a peer group a run equal on all `key_bytes`, so the sort must be the partition then the ORDER BY. Chunks run in
/// parallel: each first finds its last position's place counted from its own start, which chains into every chunk's
/// starting place. Results go to `out`, scratch to `scratch`, whose frees must free; null when an allocation fails.
fn evalFused(
    comptime E: type,
    out: std.mem.Allocator,
    scratch: std.mem.Allocator,
    t: Table,
    entries: []const E,
    part_bytes: usize,
    key_bytes: usize,
    calls: []const Call,
    threads: usize,
) !?[]const Out {
    for (calls) |c| if (c.func == .lag or c.func == .lead) try checkDefault(t, c);
    const n = entries.len;
    // Calls of one rank function share one column.
    var vals: [3]?[]i64 = @splat(null);
    const outs = out.alloc(Out, calls.len) catch return null;
    const shifts = scratch.alloc(Shift, calls.len) catch return null;
    defer scratch.free(shifts);
    var n_shifts: usize = 0;
    defer for (shifts[0..n_shifts]) |s| scratch.free(s.defs);
    for (calls, outs, 0..) |c, *o, at| {
        const k: usize = switch (c.func) {
            .row_number => 0,
            .rank => 1,
            .dense_rank => 2,
            .lag, .lead => {
                const ci = c.arg.?;
                const lane: Column = switch (t.cols[ci]) {
                    inline else => |x, tag| @unionInit(Column, @tagName(tag), .{
                        .values = out.alloc(@typeInfo(@TypeOf(x.values)).pointer.child, n) catch return null,
                    }),
                };
                shifts[n_shifts] = .{
                    .at = at,
                    .src = t.cols[ci],
                    .back = c.func == .lag,
                    .by = c.offset,
                    .default = c.default,
                    .out = lane,
                    .defs = scratch.alloc(u32, n) catch return null,
                };
                n_shifts += 1;
                o.* = .{ .col = lane, .physical = elemType(t, ci), .from = ci, .dec = t.decs[ci], .nullable = true };
                continue;
            },
            else => unreachable,
        };
        if (vals[k] == null) vals[k] = out.alloc(i64, n) catch return null;
        o.* = i64Out(vals[k].?, null, false);
    }

    const Task = struct {
        entries: []const E,
        part_bytes: usize,
        key_bytes: usize,
        vals: [3]?[]i64,
        shifts: []Shift,
        lo: usize,
        hi: usize,
        start: Place = .{},
        tail: Place = .{},

        fn peers(task: *const @This()) bool {
            return task.vals[1] != null or task.vals[2] != null;
        }

        fn places(task: *const @This()) bool {
            return task.vals[0] != null or task.peers();
        }

        fn scan(task: *@This()) void {
            var p: Place = .{ .in_part = 1, .in_peers = 1, .groups = 1 };
            if (task.part_bytes == 0 and !task.peers()) {
                p.in_part = @intCast(task.hi - task.lo);
            } else {
                const peer_cols = task.peers();
                var open = true;
                var j = task.hi - 1;
                while (j > task.lo and samePrefix(E, task.entries[j - 1], task.entries[j], task.part_bytes)) : (j -= 1) {
                    p.in_part += 1;
                    if (!peer_cols) continue;
                    if (samePrefix(E, task.entries[j - 1], task.entries[j], task.key_bytes)) {
                        p.in_peers += @intFromBool(open);
                    } else {
                        open = false;
                        p.groups += 1;
                    }
                }
            }
            task.tail = p;
        }

        fn write(task: *@This()) void {
            for (task.shifts) |*s| s.chunk(E, task.entries, task.part_bytes, task.lo, task.hi);
            if (!task.places()) return;
            const peer_cols = task.peers();
            var p = task.start;
            for (task.lo..task.hi) |i| {
                const new_part = i == 0 or !samePrefix(E, task.entries[i - 1], task.entries[i], task.part_bytes);
                const new_peers = new_part or (peer_cols and !samePrefix(E, task.entries[i - 1], task.entries[i], task.key_bytes));
                p = p.next(new_part, new_peers);
                const row = task.entries[i].row;
                if (task.vals[0]) |o| o[row] = p.in_part;
                if (task.vals[1]) |o| o[row] = p.in_part - p.in_peers + 1;
                if (task.vals[2]) |o| o[row] = p.groups;
            }
        }
    };
    const w = @min(@as(usize, 256), @min(@max(@as(usize, 1), threads), @max(@as(usize, 1), n / 8192)));
    var tasks: [256]Task = undefined;
    for (tasks[0..w], 0..) |*task, wi| task.* = .{
        .entries = entries,
        .part_bytes = part_bytes,
        .key_bytes = key_bytes,
        .vals = vals,
        .shifts = shifts[0..n_shifts],
        .lo = n / w * wi + @min(wi, n % w),
        .hi = n / w * (wi + 1) + @min(wi + 1, n % w),
    };
    if (w > 1 and tasks[0].places()) {
        spawnTasks(Task, tasks[0..w], Task.scan);
        var prev: Place = .{};
        for (tasks[0..w]) |*task| {
            task.start = prev;
            const new_part = task.lo == 0 or !samePrefix(E, entries[task.lo - 1], entries[task.lo], part_bytes);
            const new_peers = new_part or !samePrefix(E, entries[task.lo - 1], entries[task.lo], key_bytes);
            prev = Place.join(prev, new_part, new_peers, task.tail, task.hi - task.lo);
        }
    }
    spawnTasks(Task, tasks[0..w], Task.write);

    // Definition levels only where a value is NULL, as the general route's scatter leaves them.
    for (shifts[0..n_shifts]) |*s| {
        if (!s.any_null.load(.monotonic)) continue;
        const defs = out.dupe(u32, s.defs) catch return null;
        switch (outs[s.at].col) {
            inline else => |*x| {
                x.def_levels = defs;
                x.max_def = 1;
                x.has_nulls = true;
            },
        }
    }
    return outs;
}

fn extractPermParallel(comptime E: type, entries: []const E, perm: []u32, threads: usize) void {
    const n = entries.len;
    if (n == 0) return;
    const w = @min(@as(usize, 256), @min(@max(@as(usize, 1), threads), @max(@as(usize, 1), n / 8192)));
    if (w <= 1) {
        for (entries, perm) |e, *p| p.* = e.row;
        return;
    }
    var cursor: std.atomic.Value(usize) = .init(0);
    const Task = struct {
        entries: []const E,
        perm: []u32,
        workers: usize,
        cursor: *std.atomic.Value(usize),
        fn run(t: *@This()) void {
            while (true) {
                const wi = t.cursor.fetchAdd(1, .monotonic);
                if (wi >= t.workers) return;
                const lo = t.entries.len / t.workers * wi + @min(wi, t.entries.len % t.workers);
                const hi = t.entries.len / t.workers * (wi + 1) + @min(wi + 1, t.entries.len % t.workers);
                for (lo..hi) |i| t.perm[i] = t.entries[i].row;
            }
        }
    };
    var tasks_buf: [256]Task = undefined;
    for (tasks_buf[0..w]) |*t| t.* = .{ .entries = entries, .perm = perm, .workers = w, .cursor = &cursor };
    spawnTasks(Task, tasks_buf[0..w], Task.run);
}

fn sortViaSampleSortBudgeted(
    gpa: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    cols: []const Column,
    keys: []const SortIdx,
    perm: []u32,
    threads: usize,
) !bool {
    const n = perm.len;
    if (n < 4096 or threads <= 1 or keys.len == 0) return false;
    // Check that entry array + at least 2-worker sample sort scratch fit before allocating.
    const base_need = n *| @sizeOf(row_sample_sort.Entry);
    const sort_need = row_sample_sort.workBytes(n, 2);
    if (base_need +| sort_need > budget.available()) return false;

    var charged: core_memory.Charged = .{ .child = gpa, .budget = budget };
    const ca = charged.allocator();
    const entries = ca.alloc(row_sample_sort.Entry, n) catch return false;
    defer ca.free(entries);

    var tails: rank.KeyTails = .{ .charged = .{ .child = gpa, .budget = budget }, .run_id = 0 };
    defer tails.deinit();

    var scratch: std.ArrayList(u8) = .empty;
    defer scratch.deinit(ca);

    for (0..n) |row| {
        scratch.clearRetainingCapacity();
        for (keys) |k| {
            const c = cols[k.col];
            const is_null = nullAt(c, row);
            if (is_null) {
                scratch.append(ca, row_radix_sort.nullMarker(k.nulls_first)) catch return false;
                continue;
            }
            scratch.append(ca, row_radix_sort.nonNullMarker(k.nulls_first)) catch return false;
            const mask = row_radix_sort.descMask(k.descending);
            var cell: [16]u8 = undefined;
            switch (c) {
                .boolean => |x| scratch.append(ca, @intFromBool(x.values[row]) ^ mask) catch return false,
                .i32 => |x| {
                    row_radix_sort.encodeOrdered(i32, x.values[row], k.unsigned, k.descending, &cell);
                    scratch.appendSlice(ca, cell[0..4]) catch return false;
                },
                .i64 => |x| {
                    row_radix_sort.encodeOrdered(i64, x.values[row], k.unsigned, k.descending, &cell);
                    scratch.appendSlice(ca, cell[0..8]) catch return false;
                },
                .i128 => |x| {
                    row_radix_sort.encodeOrdered(i128, x.values[row], false, k.descending, &cell);
                    scratch.appendSlice(ca, cell[0..16]) catch return false;
                },
                .f32 => |x| {
                    row_radix_sort.encodeOrdered(f32, x.values[row], false, k.descending, &cell);
                    scratch.appendSlice(ca, cell[0..4]) catch return false;
                },
                .f64 => |x| {
                    row_radix_sort.encodeOrdered(f64, x.values[row], false, k.descending, &cell);
                    scratch.appendSlice(ca, cell[0..8]) catch return false;
                },
                .string => |x| {
                    const s = x.values[row];
                    for (s) |byte| {
                        if (byte == 0) {
                            scratch.append(ca, 0 ^ mask) catch return false;
                            scratch.append(ca, 1 ^ mask) catch return false;
                        } else {
                            scratch.append(ca, byte ^ mask) catch return false;
                        }
                    }
                    scratch.append(ca, 0 ^ mask) catch return false;
                    scratch.append(ca, 0 ^ mask) catch return false;
                },
            }
        }
        const key = tails.append(scratch.items, .{ .file = 0, .rg = 0, .ord = @intCast(row) }) catch return false;
        entries[row] = .{ .key = key, .index = @intCast(row) };
    }

    const arenas = [_][]const u8{tails.bytes.items};
    row_sample_sort.sortBudgeted(gpa, budget, entries, &arenas, threads) catch return false;
    for (entries, perm) |e, *p| p.* = @intCast(e.index);
    return true;
}

/// The input rows' indices in the order of `keys`; the rows themselves are not moved.
/// Retained for direct unit tests and serial/unsupported fallback.
fn sortedRows(a: std.mem.Allocator, cols: []const Column, keys: []const SortIdx, rows: usize) ![]u32 {
    const perm = try a.alloc(u32, rows);
    for (perm, 0..) |*p, i| p.* = @intCast(i);
    if (keys.len > 0) std.sort.block(u32, perm, SortOrder{ .cols = cols, .keys = keys }, SortOrder.less);
    return perm;
}

/// Gathers `c` into window order indexed directly by `perm: []const u32`, eliminating the redundant `[]i64`
/// `pick` conversion array. Runs in parallel for large columns.
fn gatherPermParallel(a: std.mem.Allocator, c: Column, perm: []const u32, threads: usize) !Column {
    const n = perm.len;
    const has_defs = switch (c) {
        inline else => |x| x.def_levels != null,
    };
    const max_def = switch (c) {
        inline else => |x| x.max_def,
    };
    const has_nulls = switch (c) {
        inline else => |x| x.has_nulls,
    };
    const defs: ?[]u32 = if (has_defs) try a.alloc(u32, n) else null;
    const w = @min(@as(usize, 256), @min(@max(@as(usize, 1), threads), @max(@as(usize, 1), n / 8192)));

    switch (c) {
        inline else => |x, tag| {
            const T = @typeInfo(@TypeOf(x.values)).pointer.child;
            const out = try a.alloc(T, n);
            if (w <= 1) {
                if (defs) |d| {
                    const src_d = x.def_levels.?;
                    for (perm, out, d) |idx, *ov, *od| {
                        ov.* = x.values[idx];
                        od.* = src_d[idx];
                    }
                } else {
                    for (perm, out) |idx, *ov| ov.* = x.values[idx];
                }
            } else {
                var cursor: std.atomic.Value(usize) = .init(0);
                const Task = struct {
                    src_vals: []const T,
                    src_defs: ?[]const u32,
                    perm: []const u32,
                    out_vals: []T,
                    out_defs: ?[]u32,
                    workers: usize,
                    cursor: *std.atomic.Value(usize),
                    fn run(t: *@This()) void {
                        while (true) {
                            const wi = t.cursor.fetchAdd(1, .monotonic);
                            if (wi >= t.workers) return;
                            const lo = t.perm.len / t.workers * wi + @min(wi, t.perm.len % t.workers);
                            const hi = t.perm.len / t.workers * (wi + 1) + @min(wi + 1, t.perm.len % t.workers);
                            if (t.out_defs) |od| {
                                const sd = t.src_defs.?;
                                for (lo..hi) |i| {
                                    const idx = t.perm[i];
                                    t.out_vals[i] = t.src_vals[idx];
                                    od[i] = sd[idx];
                                }
                            } else {
                                for (lo..hi) |i| t.out_vals[i] = t.src_vals[t.perm[i]];
                            }
                        }
                    }
                };
                var tasks_buf: [256]Task = undefined;
                for (tasks_buf[0..w]) |*t| t.* = .{
                    .src_vals = x.values,
                    .src_defs = x.def_levels,
                    .perm = perm,
                    .out_vals = out,
                    .out_defs = defs,
                    .workers = w,
                    .cursor = &cursor,
                };
                spawnTasks(Task, tasks_buf[0..w], Task.run);
            }
            return @unionInit(Column, @tagName(tag), .{
                .values = out,
                .def_levels = defs,
                .max_def = max_def,
                .has_nulls = has_nulls,
            });
        },
    }
}

/// Scatters window result column `c` directly from sorted order back into original file order (`dst[perm[pos]] = src[pos]`),
/// eliminating the redundant `back: []i64` inverse-permutation array. Race-free in parallel because `perm` is a bijection.
fn scatterColParallel(a: std.mem.Allocator, c: Column, perm: []const u32, nullable: bool, threads: usize) !Column {
    const n = perm.len;
    const keep_defs = nullable and switch (c) {
        inline else => |x| x.def_levels != null and x.has_nulls,
    };
    const max_def: u32 = if (keep_defs) switch (c) {
        inline else => |x| x.max_def,
    } else 0;
    const defs: ?[]u32 = if (keep_defs) try a.alloc(u32, n) else null;
    const w = @min(@as(usize, 256), @min(@max(@as(usize, 1), threads), @max(@as(usize, 1), n / 8192)));

    switch (c) {
        inline else => |x, tag| {
            const T = @typeInfo(@TypeOf(x.values)).pointer.child;
            const out = try a.alloc(T, n);
            if (w <= 1) {
                if (defs) |d| {
                    const src_d = x.def_levels.?;
                    for (perm, 0..) |orig_row, pos| {
                        out[orig_row] = x.values[pos];
                        d[orig_row] = src_d[pos];
                    }
                } else {
                    for (perm, 0..) |orig_row, pos| out[orig_row] = x.values[pos];
                }
            } else {
                var cursor: std.atomic.Value(usize) = .init(0);
                const Task = struct {
                    src_vals: []const T,
                    src_defs: ?[]const u32,
                    perm: []const u32,
                    out_vals: []T,
                    out_defs: ?[]u32,
                    workers: usize,
                    cursor: *std.atomic.Value(usize),
                    fn run(t: *@This()) void {
                        while (true) {
                            const wi = t.cursor.fetchAdd(1, .monotonic);
                            if (wi >= t.workers) return;
                            const lo = t.perm.len / t.workers * wi + @min(wi, t.perm.len % t.workers);
                            const hi = t.perm.len / t.workers * (wi + 1) + @min(wi + 1, t.perm.len % t.workers);
                            if (t.out_defs) |od| {
                                const sd = t.src_defs.?;
                                for (lo..hi) |pos| {
                                    const orig_row = t.perm[pos];
                                    t.out_vals[orig_row] = t.src_vals[pos];
                                    od[orig_row] = sd[pos];
                                }
                            } else {
                                for (lo..hi) |pos| t.out_vals[t.perm[pos]] = t.src_vals[pos];
                            }
                        }
                    }
                };
                var tasks_buf: [256]Task = undefined;
                for (tasks_buf[0..w]) |*t| t.* = .{
                    .src_vals = x.values,
                    .src_defs = x.def_levels,
                    .perm = perm,
                    .out_vals = out,
                    .out_defs = defs,
                    .workers = w,
                    .cursor = &cursor,
                };
                spawnTasks(Task, tasks_buf[0..w], Task.run);
            }
            return @unionInit(Column, @tagName(tag), .{
                .values = out,
                .def_levels = defs,
                .max_def = max_def,
                .has_nulls = keep_defs,
            });
        },
    }
}

/// Copies a window output column into a `mem_stage.ColOwner` (deep-copying string payloads so it has zero
/// dependency on temporary pass arenas).
fn copyColToOwner(owner: *mem_stage.ColOwner, c: Column, nullable: bool) !Column {
    const ca = owner.allocator();
    const keep_defs = nullable and switch (c) {
        inline else => |x| x.def_levels != null and x.has_nulls,
    };
    const max_def: u32 = if (keep_defs) switch (c) {
        inline else => |x| x.max_def,
    } else 0;

    switch (c) {
        inline else => |x, tag| {
            const T = @typeInfo(@TypeOf(x.values)).pointer.child;
            const vals = try ca.alloc(T, x.values.len);
            if (comptime tag == .string) {
                var sb: usize = 0;
                for (x.values) |s| sb += s.len;
                const blob = try ca.alloc(u8, sb);
                var at: usize = 0;
                for (x.values, vals) |s, *dst| {
                    if (s.len > 0) @memcpy(blob[at..][0..s.len], s);
                    dst.* = blob[at..][0..s.len];
                    at += s.len;
                }
            } else if (x.values.len > 0) {
                @memcpy(vals, x.values);
            }
            const defs: ?[]u32 = if (keep_defs) blk: {
                const d = try ca.alloc(u32, x.values.len);
                @memcpy(d, x.def_levels.?);
                break :blk d;
            } else null;
            return @unionInit(Column, @tagName(tag), .{
                .values = vals,
                .def_levels = defs,
                .max_def = max_def,
                .has_nulls = keep_defs,
            });
        },
    }
}

const PassTimings = struct {
    mode: SortMode = .none,
    workers: usize = 1,
    rn_only: bool = false,
    fused: bool = false,
    rows: usize = 0,
    load_ns: u64 = 0,
    sort_ns: u64 = 0,
    eval_ns: u64 = 0,
    scatter_ns: u64 = 0,
    build_ns: u64 = 0,
};

fn emitWindowTrace(tm: PassTimings, trace: bool) void {
    if (!trace) return;
    @import("../core/remote_url.zig").tracePrint(
        "window_trace mode={s} workers={d} rn_only={} fused={} rows={d} load_ms={d:.2} sort_ms={d:.2} eval_ms={d:.2} scatter_ms={d:.2} build_ms={d:.2}\n",
        .{
            @tagName(tm.mode),
            tm.workers,
            tm.rn_only,
            tm.fused,
            tm.rows,
            @as(f64, @floatFromInt(tm.load_ns)) / 1e6,
            @as(f64, @floatFromInt(tm.sort_ns)) / 1e6,
            @as(f64, @floatFromInt(tm.eval_ns)) / 1e6,
            @as(f64, @floatFromInt(tm.scatter_ns)) / 1e6,
            @as(f64, @floatFromInt(tm.build_ns)) / 1e6,
        },
    );
}

fn loadTableParallel(
    gpa: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    a: std.mem.Allocator,
    bytes: []const u8,
    meta: *const schema.FileMetaData,
    threads: usize,
) !Loaded {
    const ncols = meta.schema.items.len - 1;
    var rows: usize = 0;
    for (meta.row_groups.items) |*rg| rows += @intCast(rg.num_rows);
    const n_rgs = meta.row_groups.items.len;

    const cols = try a.alloc(Column, ncols);
    const elems = try a.alloc(schema.SchemaElement, ncols);
    const decs = try a.alloc(?expr_ast.Dec, ncols);
    const names = try a.alloc([]const u8, ncols);
    const kinds = try a.alloc(?decimal_mod.Kind, ncols);
    const defs_arr = try a.alloc(?[]u32, ncols);
    const max_defs = try a.alloc(u32, ncols);
    const has_nulls = try a.alloc(std.atomic.Value(bool), ncols);

    var max_chunk_bytes: usize = 0;
    for (0..ncols) |ci| {
        const elem = meta.schema.items[ci + 1];
        if ((elem.num_children orelse 0) > 0) return error.WindowColumnType;
        if (elem.repetition_type == .REPEATED) return error.WindowColumnType;
        elems[ci] = elem;
        names[ci] = elem.name;
        decs[ci] = null;
        kinds[ci] = decimal_mod.kindFromSchema(&elem);
        if (kinds[ci]) |k| {
            if (k.precision > 38 or k.precision < 1 or k.scale < 0) return error.WindowColumnType;
            decs[ci] = .{ .precision = @intCast(k.precision), .scale = @intCast(k.scale) };
        } else {
            const phys = elem.type orelse return error.WindowColumnType;
            switch (phys) {
                .INT32, .INT64, .FLOAT, .DOUBLE, .BOOLEAN, .BYTE_ARRAY => {},
                .FIXED_LEN_BYTE_ARRAY => if (!lane_load.fixedBytes(elem) or elem.converted_type == .INTERVAL) return error.WindowColumnType,
                else => return error.WindowColumnType,
            }
        }
        const lane: LaneTag = if (kinds[ci] != null) .i128 else lane_load.laneOf(elem.type.?);
        const nullable = (elem.repetition_type orelse .REQUIRED) != .REQUIRED;
        max_defs[ci] = if (nullable) 1 else 0;
        defs_arr[ci] = if (nullable and rows > 0) try a.alloc(u32, rows) else null;
        has_nulls[ci] = .init(false);
        cols[ci] = try lane_load.allocColumn(a, lane, rows, defs_arr[ci], max_defs[ci]);
        for (meta.row_groups.items) |*rg| {
            const cm = rg.columns.items[ci].meta_data orelse return error.ColumnMetaMissing;
            const nr: usize = @intCast(rg.num_rows);
            const uncomp: usize = @intCast(@max(0, cm.total_uncompressed_size));
            max_chunk_bytes = @max(max_chunk_bytes, lane_load.chunkScratchBytes(nr, uncomp, lane, nullable));
        }
    }

    const n_jobs = ncols * n_rgs;
    if (n_jobs > 0 and rows > 0) {
        const rg_offsets = try a.alloc(usize, n_rgs);
        var row_off: usize = 0;
        for (meta.row_groups.items, rg_offsets) |*rg, *ro| {
            ro.* = row_off;
            row_off += @intCast(rg.num_rows);
        }

        // Derive funded decode workers from remaining credit.
        const avail = budget.available();
        const funded_w = lane_load.fundedWorkers(threads, n_jobs, avail, max_chunk_bytes);
        const initial_reset = lane_load.initialScratchReset(avail, max_chunk_bytes);

        const jobs = try a.alloc(lane_load.Job, n_jobs);
        for (0..ncols) |ci| for (0..n_rgs) |ri| {
            jobs[ci * n_rgs + ri] = .{ .ci = ci, .ri = ri };
        };
        defer for (jobs) |*j| j.release(gpa);
        const job_order = try lane_load.buildJobOrder(a, cols, n_rgs);

        var cursor: std.atomic.Value(usize) = .init(0);
        const Worker = struct {
            gpa: std.mem.Allocator,
            budget: *core_memory.SharedBudget,
            bytes: []const u8,
            meta: *const schema.FileMetaData,
            rg_offsets: []const usize,
            kinds: []const ?decimal_mod.Kind,
            elems: []const schema.SchemaElement,
            cols: []Column,
            defs_arr: []const ?[]u32,
            has_nulls: []std.atomic.Value(bool),
            jobs: []lane_load.Job,
            job_order: []const usize,
            cursor: *std.atomic.Value(usize),
            reset_mode: std.heap.ArenaAllocator.ResetMode,
            fn run(w: *@This()) void {
                var ch: core_memory.Charged = .{ .child = w.gpa, .budget = w.budget };
                var scratch = std.heap.ArenaAllocator.init(ch.allocator());
                defer scratch.deinit();
                while (true) {
                    const slot = w.cursor.fetchAdd(1, .monotonic);
                    if (slot >= w.job_order.len) return;
                    const job = &w.jobs[w.job_order[slot]];
                    const rg = &w.meta.row_groups.items[job.ri];
                    const n: usize = @intCast(rg.num_rows);
                    if (n == 0) continue;
                    const cm = rg.columns.items[job.ci].meta_data orelse {
                        job.err = error.ColumnMetaMissing;
                        continue;
                    };
                    const chunk = chunkOf(w.bytes, cm) catch |e| {
                        job.err = e;
                        continue;
                    };
                    const sink: lane_load.Sink = .{ .col = w.cols[job.ci], .defs = w.defs_arr[job.ci], .has_nulls = &w.has_nulls[job.ci], .kind = w.kinds[job.ci], .width = lane_load.widthOf(w.elems[job.ci]) };
                    const opts = column_mod.chunkOptions(.{}, w.meta, cm);
                    lane_load.decodeChunk(w.gpa, w.budget, &scratch, w.reset_mode, sink, job, chunk, cm, w.meta.storedLevels(cm.path_in_schema.items), opts, w.rg_offsets[job.ri], n, error.WindowColumnType) catch |e| {
                        job.err = e;
                    };
                }
            }
        };
        var wbuf: [256]Worker = undefined;
        for (wbuf[0..funded_w]) |*w| w.* = .{
            .gpa = gpa,
            .budget = budget,
            .bytes = bytes,
            .meta = meta,
            .rg_offsets = rg_offsets,
            .kinds = kinds,
            .elems = elems,
            .cols = cols,
            .defs_arr = defs_arr,
            .has_nulls = has_nulls,
            .jobs = jobs,
            .job_order = job_order,
            .cursor = &cursor,
            .reset_mode = initial_reset,
        };
        spawnTasks(Worker, wbuf[0..funded_w], Worker.run);

        // Deterministic serial retry if parallel workers collided on budget headroom.
        // This relies on `lane_load.decodeChunk` returning raw `error.OutOfMemory` (never
        // mapped through `charged.refusal()` upstream); mapping it to `ExceededMemoryBudget`
        // would silently disable the retry.
        if (funded_w > 1 or initial_reset != .free_all) {
            var any_oom = false;
            for (jobs) |*j| {
                if (j.err) |e| if (e == error.OutOfMemory) {
                    any_oom = true;
                    break;
                };
            }
            if (any_oom) {
                for (jobs) |*j| {
                    j.release(gpa);
                    j.err = null;
                }
                for (has_nulls) |*hn| hn.store(false, .monotonic);
                cursor.store(0, .monotonic);
                wbuf[0].reset_mode = .free_all;
                wbuf[0].run();
            }
        }

        // Deterministic first error in canonical (ci, ri) order.
        for (jobs) |*j| if (j.err) |e| return e;

        for (0..ncols) |ci| {
            if (cols[ci] == .string) try lane_load.mergeText(gpa, a, cols[ci].string.values, jobs[ci * n_rgs ..][0..n_rgs], rg_offsets);
        }
    }

    for (0..ncols) |ci| {
        lane_load.settle(&cols[ci], has_nulls[ci].load(.monotonic));
    }
    return .{ .table = .{ .rows = rows, .cols = cols, .elems = elems, .decs = decs }, .names = names };
}

/// What a pass hands back.
const PassRows = union(enum) {
    /// One value per input row, in input order.
    all: []const Out,
};

/// Executes one window pass over an in-memory `Table` using shared normalized-key parallel radix sort, fused rank and
/// offset calls (`evalFused`), funded worker selection, and clean fallback/rollback on tight budgets or unsupported keys.
fn executePass(
    gpa: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    out_owner: *mem_stage.ColOwner,
    t: Table,
    names: []const []const u8,
    pass: plan_types.Pass,
    threads_in: usize,
    tm: *PassTimings,
) !PassRows {
    if (t.rows > std.math.maxInt(u32) - 1) return error.WindowTooManyRows;
    const threads = @max(@as(usize, 1), threads_in);
    tm.rows = t.rows;
    tm.workers = threads;
    const out_alloc = out_owner.allocator();

    var scratch_charged: core_memory.Charged = .{ .child = gpa, .budget = budget };
    var scratch_arena = std.heap.ArenaAllocator.init(scratch_charged.allocator());
    defer scratch_arena.deinit();
    const sa = scratch_arena.allocator();

    const ncols = t.cols.len;
    const referenced = try sa.alloc(bool, ncols);
    @memset(referenced, false);
    const part = try sa.alloc(usize, pass.partition.len);
    for (pass.partition, part) |n, *p| p.* = try indexOf(names, n);
    const order = try sa.alloc(usize, pass.order.len);
    for (pass.order, order) |n, *p| p.* = try indexOf(names, n);
    const keys = try sa.alloc(SortIdx, pass.sort.len);
    for (pass.sort, keys) |k, *out| {
        const col = try indexOf(names, k.column);
        out.* = .{
            .col = col,
            .descending = k.descending,
            .nulls_first = k.nulls_first orelse false,
            .unsigned = schema.isUnsignedInt(t.elems[col]),
        };
    }
    const calls = try sa.alloc(Call, pass.calls.len);
    for (pass.calls, calls) |nc, *c| c.* = .{
        .func = nc.func,
        .arg = if (nc.arg) |n| try indexOf(names, n) else null,
        .offset = nc.offset,
        .default = nc.default,
        .frame = nc.frame,
    };
    for (part) |c| referenced[c] = true;
    for (order) |c| referenced[c] = true;
    for (calls) |c| if (c.arg) |ci| {
        referenced[ci] = true;
    };

    var all_rn = calls.len > 0;
    for (calls) |c| if (c.func != .row_number) {
        all_rn = false;
    };
    var part_prefix_matches = keys.len >= part.len;
    if (part_prefix_matches) {
        for (part, 0..) |pc, i| if (keys[i].col != pc) {
            part_prefix_matches = false;
            break;
        };
    }
    const rn_only = all_rn and part_prefix_matches;
    tm.rn_only = rn_only;
    // The sort is the partition then the ORDER BY: key bytes split partitions and peers as `runs` does.
    var sort_splits = part_prefix_matches and keys.len == part.len + order.len;
    if (sort_splits) for (order, keys[part.len..]) |oc, k| {
        sort_splits = sort_splits and k.col == oc;
    };
    const fused = sort_splits and fusable(t, calls);

    // Fast path 0: no sort keys at all (`OVER ()`).
    if (keys.len == 0) {
        tm.mode = .none;
        const t0 = nowMonoNs();
        if (rn_only) {
            const outs = try out_alloc.alloc(Out, calls.len);
            const vals = try out_alloc.alloc(i64, t.rows);
            for (vals, 0..) |*v, i| v.* = @intCast(i + 1);
            for (outs) |*o| o.* = i64Out(vals, null, false);
            tm.eval_ns = @intCast(nowMonoNs() - t0);
            return .{ .all = outs };
        }
        const outs = try columns(out_alloc, t, .{ .partition = part, .order = order, .descending = false, .calls = calls });
        tm.eval_ns = @intCast(nowMonoNs() - t0);
        return .{ .all = outs };
    }

    // Attempt shared normalized-key parallel radix sort (`Key64Row32` / `Key96Row32` / `Key128Row32` / `Key192Row32`).
    const fixed_specs = try sa.alloc(FixedKeySpec, keys.len);
    const fixed_info = if (t.rows >= 4096) buildFixedKeySpecs(t.cols, keys, part.len, fixed_specs) else null;

    var perm_opt: ?[]u32 = null;
    const t_sort = nowMonoNs();
    if (fixed_info) |fi| {
        const radix_mode: SortMode = if (fi.total_bytes <= 8)
            .radix64
        else if (fi.total_bytes <= 12)
            .radix96
        else if (fi.total_bytes <= 16)
            .radix128
        else
            .radix192;

        const runRadix = struct {
            fn go(
                comptime E: type,
                mode: SortMode,
                g_gpa: std.mem.Allocator,
                g_budget: *core_memory.SharedBudget,
                g_out: *mem_stage.ColOwner,
                g_sa: std.mem.Allocator,
                g_table: Table,
                g_specs: []const FixedKeySpec,
                g_part_bytes: usize,
                g_key_bytes: usize,
                g_fused: bool,
                g_calls: []const Call,
                g_threads: usize,
                g_tm: *PassTimings,
            ) !union(enum) { fused: []const Out, perm: []u32, fallback } {
                const g_rows = g_table.rows;
                const entry_bytes = g_rows *| @sizeOf(E);
                if (entry_bytes > g_budget.available()) return .fallback;
                var ch: core_memory.Charged = .{ .child = g_gpa, .budget = g_budget };
                const entries = ch.allocator().alloc(E, g_rows) catch return .fallback;
                defer ch.allocator().free(entries);

                fillFixedEntries(E, entries, g_specs, g_table.cols, g_threads);
                const funded_w = row_radix_sort.fundedWorkersForSort(E, g_rows, g_threads, g_budget.available());
                row_radix_sort.sortEntriesBudgeted(E, g_gpa, g_budget, entries, funded_w) catch |err| {
                    if (err == error.OutOfMemory) return .fallback;
                    return err;
                };
                g_tm.mode = mode;
                g_tm.workers = funded_w;

                if (g_fused) {
                    const t_ev = nowMonoNs();
                    g_tm.fused = true;
                    // An attempt that gives up takes back all it allocated: the route that follows starts from nothing.
                    const at = g_out.mark();
                    const outs = try evalFused(E, g_out.allocator(), ch.allocator(), g_table, entries, g_part_bytes, g_key_bytes, g_calls, g_threads) orelse {
                        g_out.rollback(at);
                        g_tm.fused = false;
                        return .fallback;
                    };
                    g_tm.eval_ns = @intCast(nowMonoNs() - t_ev);
                    return .{ .fused = outs };
                }

                const p = g_sa.alloc(u32, g_rows) catch return .fallback;
                extractPermParallel(E, entries, p, g_threads);
                return .{ .perm = p };
            }
        }.go;

        switch (radix_mode) {
            inline .radix64, .radix96, .radix128, .radix192 => |m| {
                const E = switch (m) {
                    .radix64 => row_radix_sort.Key64Row32,
                    .radix96 => row_radix_sort.Key96Row32,
                    .radix128 => row_radix_sort.Key128Row32,
                    else => row_radix_sort.Key192Row32,
                };
                switch (try runRadix(E, m, gpa, budget, out_owner, sa, t, fixed_specs, fi.part_bytes, fi.total_bytes, fused, calls, threads, tm)) {
                    .fused => |outs| {
                        tm.sort_ns = @intCast(@as(u64, @intCast(nowMonoNs() - t_sort)) -| tm.eval_ns);
                        return .{ .all = outs };
                    },
                    .perm => |p| perm_opt = p,
                    .fallback => {},
                }
            },
            else => unreachable,
        }
    }

    if (perm_opt == null) {
        const perm = try sa.alloc(u32, t.rows);
        if (try sortViaSampleSortBudgeted(gpa, budget, t.cols, keys, perm, threads)) {
            tm.mode = .sample_sort;
            tm.workers = row_sample_sort.fundedWorkers(t.rows, threads, budget.available());
        } else {
            for (perm, 0..) |*p, i| p.* = @intCast(i);
            std.sort.block(u32, perm, SortOrder{ .cols = t.cols, .keys = keys }, SortOrder.less);
            tm.mode = .block_sort;
            tm.workers = 1;
        }
        perm_opt = perm;
    }
    const perm = perm_opt.?;
    const t_after_sort = nowMonoNs();
    tm.sort_ns = @intCast(t_after_sort - t_sort);

    // Fast path for `rn_only` on sample_sort / block_sort: compute `row_number` directly over `perm`
    // without gathering input columns or allocating `Runs`!
    if (rn_only) {
        const vals = try out_alloc.alloc(i64, t.rows);
        var r: i64 = 0;
        for (perm, 0..) |row, i| {
            var new_part = i == 0;
            if (i > 0) {
                const prev = perm[i - 1];
                for (part) |pc| if (!sameAt(t.cols[pc], prev, row)) {
                    new_part = true;
                    break;
                };
            }
            r = if (new_part) 1 else r + 1;
            vals[row] = r;
        }
        const outs = try out_alloc.alloc(Out, calls.len);
        for (outs) |*o| o.* = i64Out(vals, null, false);
        tm.eval_ns = @intCast(nowMonoNs() - t_after_sort);
        return .{ .all = outs };
    }

    // General window evaluation: gather only referenced columns in parallel, evaluate calls, then scatter directly
    // back to original file order (no `pick: []i64` or `back: []i64` arrays).
    const view = try sa.alloc(Column, ncols);
    for (view, t.cols, referenced) |*v, c, used| {
        v.* = if (used) try gatherPermParallel(sa, c, perm, threads) else .{ .i64 = .{ .values = &.{} } };
    }
    const sorted: Table = .{ .rows = t.rows, .cols = view, .elems = t.elems, .decs = t.decs };
    const order_desc = order.len > 0 and keys[keys.len - 1].descending;
    const outs = try columns(sa, sorted, .{ .partition = part, .order = order, .descending = order_desc, .calls = calls });
    const t_after_eval = nowMonoNs();
    tm.eval_ns = @intCast(t_after_eval - t_after_sort);

    const moved = try out_alloc.alloc(Out, outs.len);
    for (outs, moved) |o, *m| {
        m.* = o;
        m.col = try scatterColParallel(out_alloc, o.col, perm, o.nullable, threads);
    }
    tm.scatter_ns = @intCast(nowMonoNs() - t_after_eval);
    return .{ .all = moved };
}

/// Runs one window pass in memory (`src_key` -> `dst_key`) inside `store`, sharing unchanged input columns via
/// `mem_stage.ColOwner` reference counting and charging all working & output buffers to `store.budget`.
pub fn runToMem(
    gpa: std.mem.Allocator,
    store: *mem_stage.Store,
    src_key: []const u8,
    dst_key: []const u8,
    pass: plan_types.Pass,
    threads: usize,
    trace: bool,
) !void {
    return runToMemInner(gpa, store, src_key, dst_key, pass, threads, trace) catch |err| switch (err) {
        error.OutOfMemory => error.ExceededMemoryBudget,
        else => err,
    };
}

fn runToMemInner(
    gpa: std.mem.Allocator,
    store: *mem_stage.Store,
    src_key: []const u8,
    dst_key: []const u8,
    pass: plan_types.Pass,
    threads: usize,
    trace: bool,
) !void {
    const src = store.get(src_key) orelse return error.WindowColumnType;
    for (src.elems) |elem| if (elem.type == .FIXED_LEN_BYTE_ARRAY and elem.converted_type == .INTERVAL) return error.WindowColumnType;
    const t_table: Table = .{
        .rows = src.rows,
        .cols = src.cols,
        .elems = src.elems,
        .decs = src.decs,
    };
    var tm: PassTimings = .{};

    // The results' owner. A single non-string result (the common `row_number`/`rank`/`sum` case) becomes its column's
    // owner, with no copy and no peak-memory spike; otherwise `publish` copies each result out and releases it.
    const out = try mem_stage.ColOwner.create(gpa, &store.budget);
    var held: ?*mem_stage.ColOwner = out;
    errdefer if (held) |o| o.release();
    const res = try executePass(gpa, &store.budget, out, t_table, src.names, pass, threads, &tm);
    const t_build = nowMonoNs();
    held = null;
    try publish(gpa, store, src, dst_key, pass, res, out);
    tm.build_ns = @intCast(nowMonoNs() - t_build);
    emitWindowTrace(tm, trace);
}

/// The table a pass leaves in the store: the source's columns shared as they are, then the calls' columns. The only
/// place a pass result becomes a `MemTable`. Takes `results_owner`, the owner the results were allocated into.
fn publish(
    gpa: std.mem.Allocator,
    store: *mem_stage.Store,
    src: *const mem_stage.MemTable,
    dst_key: []const u8,
    pass: plan_types.Pass,
    res: PassRows,
    results_owner: *mem_stage.ColOwner,
) !void {
    var owner_held: ?*mem_stage.ColOwner = results_owner;
    errdefer if (owner_held) |o| o.release();
    const results = switch (res) {
        .all => |outs| outs,
    };

    const in_cols = src.cols.len;
    const total_cols = in_cols + results.len;
    const dst = try gpa.create(mem_stage.MemTable);
    errdefer gpa.destroy(dst);
    dst.* = .{
        .gpa = gpa,
        .rows = src.rows,
        .cols = try gpa.alloc(Column, total_cols),
        .elems = try gpa.alloc(schema.SchemaElement, total_cols),
        .decs = try gpa.alloc(?expr_ast.Dec, total_cols),
        .names = try gpa.alloc([]const u8, total_cols),
        .owners = try gpa.alloc(*mem_stage.ColOwner, total_cols),
        .meta_arena = std.heap.ArenaAllocator.init(gpa),
    };
    var owned_count: usize = 0;
    errdefer {
        for (dst.owners[0..owned_count]) |o| o.release();
        gpa.free(dst.cols);
        gpa.free(dst.elems);
        gpa.free(dst.decs);
        gpa.free(dst.names);
        gpa.free(dst.owners);
        dst.meta_arena.deinit();
    }
    const ma = dst.meta_arena.allocator();

    // Retain all input columns zero-copy.
    for (0..in_cols) |ci| {
        dst.cols[ci] = src.cols[ci];
        dst.elems[ci] = try mem_stage.cloneSchemaElem(ma, src.elems[ci], src.names[ci]);
        dst.decs[ci] = src.decs[ci];
        dst.names[ci] = dst.elems[ci].name;
        src.owners[ci].retain();
        dst.owners[ci] = src.owners[ci];
        owned_count = ci + 1;
    }

    // Move each computed window column into its own `ColOwner` with heap-duped schema metadata.
    for (results, pass.results, 0..) |o, rname, i| {
        const ci = in_cols + i;
        if (results.len == 1 and o.col != .string) {
            dst.owners[ci] = results_owner;
            owner_held = null;
            owned_count = ci + 1;
            var col = o.col;
            if (!o.nullable) switch (col) {
                inline else => |*c| {
                    c.def_levels = null;
                    c.max_def = 0;
                    c.has_nulls = false;
                },
            };
            dst.cols[ci] = col;
        } else {
            const owner = try mem_stage.ColOwner.create(gpa, &store.budget);
            dst.owners[ci] = owner;
            owned_count = ci + 1;
            dst.cols[ci] = try copyColToOwner(owner, o.col, o.nullable);
        }
        var elem: schema.SchemaElement = if (o.from) |from|
            try mem_stage.cloneSchemaElem(ma, src.elems[from], rname)
        else
            .{
                .type = o.physical,
                .type_length = if (o.dec) |d| (if (d.physical() == .FIXED_LEN_BYTE_ARRAY) @as(?i32, 16) else null) else null,
                .repetition_type = if (o.nullable) .OPTIONAL else .REQUIRED,
                .name = try ma.dupe(u8, rname),
                .num_children = null,
                .scale = if (o.dec) |d| d.scale else null,
                .precision = if (o.dec) |d| d.precision else null,
                .field_id = null,
                .logical_type = if (o.dec) |d| .{ .DECIMAL = .{ .scale = d.scale, .precision = d.precision } } else null,
                .converted_type = if (o.dec != null) .DECIMAL else null,
            };
        elem.repetition_type = if (o.nullable) .OPTIONAL else .REQUIRED;
        dst.elems[ci] = elem;
        dst.decs[ci] = if (o.from) |from| src.decs[from] else o.dec;
        dst.names[ci] = dst.elems[ci].name;
    }
    if (owner_held) |o| o.release();
    owner_held = null;
    try store.put(dst_key, dst);
}

/// Read `req.input`, sort a view of it by the pass's keys, compute the calls, and write the file's columns, in the order
/// they were read, and the calls' to `req.output`. The rows keep the file's order: a later pass, or the final query, sees
/// them as the query's input had them.
pub fn run(gpa: std.mem.Allocator, req: Request) !void {
    return runLedgered(gpa, req) catch |err| switch (err) {
        error.OutOfMemory => error.ExceededMemoryBudget,
        else => err,
    };
}

fn runLedgered(gpa: std.mem.Allocator, req: Request) !void {
    var ledger: core_memory.SharedBudget = .{ .limit = req.max_memory };
    var charged: core_memory.Charged = .{ .child = gpa, .budget = &ledger };
    var arena_state = std.heap.ArenaAllocator.init(charged.allocator());
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const threads = @max(@as(usize, 1), req.threads);
    const mapped = try local_fs.mapFile(req.input);
    defer mapped.unmap();
    const meta = try metadata.open(a, mapped.bytes);

    var tm: PassTimings = .{};
    const t_load = nowMonoNs();
    const loaded = try loadTableParallel(gpa, &ledger, a, mapped.bytes, &meta, threads);
    tm.load_ns = @intCast(nowMonoNs() - t_load);
    const t = loaded.table;

    const out = try mem_stage.ColOwner.create(gpa, &ledger);
    defer out.release();
    const results = switch (try executePass(gpa, &ledger, out, t, loaded.names, req.pass, threads, &tm)) {
        .all => |outs| outs,
    };
    emitWindowTrace(tm, req.trace);

    const all = try a.alloc(OutputCol, t.cols.len + results.len);
    for (t.cols, 0..) |c, i| all[i] = passThrough(loaded.names[i], c, t.elems[i], t.decs[i]);
    for (results, req.pass.results, 0..) |o, name, i| {
        var col: OutputCol = if (o.from) |from| passThrough(name, o.col, t.elems[from], t.decs[from]) else .{
            .name = name,
            .col = o.col,
            .parquet_type = o.physical,
            .nullable = o.nullable,
            .dec = o.dec,
        };
        col.name = name;
        col.nullable = o.nullable;
        all[t.cols.len + i] = col;
    }

    const fd = try write.createFile(req.output);
    var open = true;
    defer if (open) local_fs.close(fd);
    errdefer local_fs.removeFile(req.output);
    var fd_sink: write.FdSink = .{ .fd = fd };
    const sink: streaming.Sink = fd_sink.sink();
    _ = try consumer.writeAggregateRows(a, sink, all, @intCast(t.rows), .ZSTD, .{}, .{
        .workers = threads,
        .budget = ledger.available(),
        .ledger = &ledger,
    });
    open = false;
    try local_fs.closeChecked(fd);
}

test "window: runs find partitions and peers" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const p = [_]i64{ 1, 1, 1, 2, 2, 3 };
    const o = [_]i64{ 5, 5, 7, 1, 2, 9 };
    const cols = [_]Column{
        .{ .i64 = .{ .values = &p } },
        .{ .i64 = .{ .values = &o } },
    };
    const t: Table = .{ .rows = 6, .cols = &cols, .elems = &.{}, .decs = &.{ null, null } };
    const r = try runs(a, t, .{ .partition = &.{0}, .order = &.{1}, .calls = &.{} });
    try T.expectEqualSlices(u32, &.{ 0, 0, 0, 3, 3, 5 }, r.pstart);
    try T.expectEqualSlices(u32, &.{ 3, 3, 3, 5, 5, 6 }, r.pend);
    try T.expectEqualSlices(u32, &.{ 0, 0, 2, 3, 4, 5 }, r.gstart);
    try T.expectEqualSlices(u32, &.{ 2, 2, 3, 4, 5, 6 }, r.gend);
    try T.expectEqualSlices(u32, &.{ 1, 1, 2, 1, 2, 1 }, r.dense);
}

test "window: ranking, offsets and frames over partitions of a sorted table" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // Partitions 1 (rows 0..3) and 2 (rows 3..6); the order key ties in rows 0 and 1.
    const p = [_]i64{ 1, 1, 1, 2, 2, 2 };
    const o = [_]i64{ 5, 5, 7, 1, 2, 2 };
    const v = [_]i64{ 10, 20, 30, 40, 50, 60 };
    const cols = [_]Column{
        .{ .i64 = .{ .values = &p } },
        .{ .i64 = .{ .values = &o } },
        .{ .i64 = .{ .values = &v } },
    };
    const elems = [_]schema.SchemaElement{ intElem(), intElem(), intElem() };
    const t: Table = .{ .rows = 6, .cols = &cols, .elems = &elems, .decs = &.{ null, null, null } };
    const calls = [_]Call{
        .{ .func = .row_number },
        .{ .func = .rank },
        .{ .func = .dense_rank },
        .{ .func = .lag, .arg = 2, .default = .{ .int = -1 } },
        .{ .func = .sum, .arg = 2 },
        .{ .func = .sum, .arg = 2, .frame = .{ .rows = true, .start = .{ .preceding = 1 }, .end = .current_row } },
        .{ .func = .max, .arg = 2, .frame = .{ .rows = true, .start = .current_row, .end = .unbounded_following } },
        .{ .func = .count_star, .frame = .{ .rows = true, .start = .{ .following = 5 }, .end = .{ .following = 9 } } },
        .{ .func = .percent_rank },
        .{ .func = .cume_dist },
    };
    const out = try columns(a, t, .{ .partition = &.{0}, .order = &.{1}, .calls = &calls });
    try T.expectEqualSlices(i64, &.{ 1, 2, 3, 1, 2, 3 }, out[0].col.i64.values);
    try T.expectEqualSlices(i64, &.{ 1, 1, 3, 1, 2, 2 }, out[1].col.i64.values);
    try T.expectEqualSlices(i64, &.{ 1, 1, 2, 1, 2, 2 }, out[2].col.i64.values);
    try T.expectEqualSlices(i64, &.{ -1, 10, 20, -1, 40, 50 }, out[3].col.i64.values);
    // The default frame ends at the last peer, so rows 0 and 1 share their sum, and 4 and 5.
    try T.expectEqualSlices(i64, &.{ 30, 30, 60, 40, 150, 150 }, out[4].col.i64.values);
    try T.expectEqualSlices(i64, &.{ 10, 30, 50, 40, 90, 110 }, out[5].col.i64.values);
    try T.expectEqualSlices(i64, &.{ 30, 30, 30, 60, 60, 60 }, out[6].col.i64.values);
    // A frame wholly past the partition's end is empty.
    try T.expectEqualSlices(i64, &.{ 0, 0, 0, 0, 0, 0 }, out[7].col.i64.values);
    // Rows before the row's peers over the other rows of the partition (0 for a partition of one); the rows up to its last peer over all.
    try T.expectEqualSlices(f64, &.{ 0, 0, 1, 0, 0.5, 0.5 }, out[8].col.f64.values);
    const third: f64 = 1.0 / 3.0;
    try T.expectEqualSlices(f64, &.{ 2.0 / 3.0, 2.0 / 3.0, 1, third, 1, 1 }, out[9].col.f64.values);
}

fn intElem() schema.SchemaElement {
    return .{ .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .name = "c", .num_children = null, .scale = null, .precision = null, .field_id = null };
}

test "window: frames are clamped into the partition" {
    const T = std.testing;
    var pstart = [_]u32{ 2, 2, 2 };
    var pend = [_]u32{ 5, 5, 5 };
    var gstart = [_]u32{ 2, 3, 4 };
    var gend = [_]u32{ 3, 4, 5 };
    var dense = [_]u32{ 1, 2, 3 };
    const r: Runs = .{ .pstart = &pstart, .pend = &pend, .gstart = &gstart, .gend = &gend, .dense = &dense };
    const far = frameOf(.{ .rows = true, .start = .{ .following = 40 }, .end = .{ .following = 50 } }, r, 1);
    try T.expectEqual(@as(u32, 5), far.lo);
    try T.expectEqual(@as(u32, 5), far.hi);
    const behind = frameOf(.{ .rows = true, .start = .{ .preceding = 50 }, .end = .{ .preceding = 40 } }, r, 1);
    try T.expectEqual(@as(u32, 2), behind.lo);
    try T.expectEqual(@as(u32, 2), behind.hi);
    const default = frameOf(.{}, r, 1);
    try T.expectEqual(@as(u32, 2), default.lo);
    try T.expectEqual(@as(u32, 4), default.hi);
    const whole = frameOf(.{ .end = .unbounded_following }, r, 1);
    try T.expectEqual(@as(u32, 5), whole.hi);
    // Peers on both sides.
    const peers = frameOf(.{ .start = .current_row }, r, 1);
    try T.expectEqual(@as(u32, 3), peers.lo);
    try T.expectEqual(@as(u32, 4), peers.hi);
}

fn offset(m: i128) plan_types.Reach {
    return .{ .number = .{ .mant = m, .scale = 0, .bits = 32 } };
}

fn reachFrame(start: Bound, end: Bound) Frame {
    return .{ .start = start, .end = end };
}

/// The frames of `f` over one partition whose ORDER BY key is `keys`, NULL where `nulls` says.
fn rangeSpans(a: std.mem.Allocator, keys: []const i64, nulls: []const bool, elem: schema.SchemaElement, descending: bool, f: Frame) ![]const Span {
    const p = try a.alloc(i64, keys.len);
    @memset(p, 1);
    const def = try a.alloc(u32, keys.len);
    for (def, nulls) |*d, is_null| d.* = @intFromBool(!is_null);
    const cols = try a.dupe(Column, &.{
        .{ .i64 = .{ .values = p } },
        .{ .i64 = .{ .values = keys, .def_levels = def, .max_def = 1, .has_nulls = true } },
    });
    const elems = try a.dupe(schema.SchemaElement, &.{ intElem(), elem });
    const t: Table = .{ .rows = keys.len, .cols = cols, .elems = elems, .decs = &.{ null, null } };
    const spec: Spec = .{ .partition = &.{0}, .order = &.{1}, .descending = descending, .calls = &.{} };
    const r = try runs(a, t, spec);
    const out = try a.alloc(Span, keys.len);
    try rangeFrames(t, r, spec, f, out);
    return out;
}

fn expectSpans(want: []const [2]u32, got: []const Span) !void {
    try std.testing.expectEqual(want.len, got.len);
    for (want, got) |w, g| {
        try std.testing.expectEqual(w[0], g.lo);
        try std.testing.expectEqual(w[1], g.hi);
    }
}

test "window: a RANGE offset frames the rows whose key is within reach, a NULL key its peers" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // Ascending, NULLs last: keys 1, 2, 2, 4, 7 and two NULLs.
    const keys = [_]i64{ 1, 2, 2, 4, 7, 0, 0 };
    const nulls = [_]bool{ false, false, false, false, false, true, true };
    try expectSpans(&.{ .{ 0, 3 }, .{ 0, 3 }, .{ 0, 3 }, .{ 3, 4 }, .{ 4, 5 }, .{ 5, 7 }, .{ 5, 7 } }, try rangeSpans(a, &keys, &nulls, intElem(), false, reachFrame(.{ .reach_preceding = offset(1) }, .{ .reach_following = offset(1) })));
    // The end 1 PRECEDING can leave a frame empty; a NULL key's frame runs to the end of its peers.
    try expectSpans(&.{ .{ 0, 0 }, .{ 0, 1 }, .{ 0, 1 }, .{ 0, 3 }, .{ 0, 4 }, .{ 0, 7 }, .{ 0, 7 } }, try rangeSpans(a, &keys, &nulls, intElem(), false, reachFrame(.unbounded_preceding, .{ .reach_preceding = offset(1) })));
    // 1 FOLLOWING to the end takes in the NULLs, which sort after every key.
    try expectSpans(&.{ .{ 1, 7 }, .{ 3, 7 }, .{ 3, 7 }, .{ 4, 7 }, .{ 5, 7 }, .{ 5, 7 }, .{ 5, 7 } }, try rangeSpans(a, &keys, &nulls, intElem(), false, reachFrame(.{ .reach_following = offset(1) }, .unbounded_following)));
    // Descending, NULLs first: 7, 4, 2, 2, 1 after two NULLs; before and after follow the order of the sort.
    const down = [_]i64{ 0, 0, 7, 4, 2, 2, 1 };
    const down_nulls = [_]bool{ true, true, false, false, false, false, false };
    try expectSpans(&.{ .{ 0, 2 }, .{ 0, 2 }, .{ 2, 3 }, .{ 3, 4 }, .{ 4, 6 }, .{ 4, 6 }, .{ 4, 7 } }, try rangeSpans(a, &down, &down_nulls, intElem(), true, reachFrame(.{ .reach_preceding = offset(1) }, .current_row)));
    // From the row's first peer to the last row with its key.
    try expectSpans(&.{ .{ 0, 1 }, .{ 1, 3 }, .{ 1, 3 }, .{ 3, 4 }, .{ 4, 5 }, .{ 5, 7 }, .{ 5, 7 } }, try rangeSpans(a, &keys, &nulls, intElem(), false, reachFrame(.current_row, .{ .reach_following = offset(0) })));
}

test "window: a RANGE offset past the key's type or the wrong way is an error, and the key's type decides" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const keys = [_]i64{ 100, 126, 127 };
    const none = [_]bool{ false, false, false };
    var tiny = intElem();
    tiny.converted_type = .INT_8;
    // 127 + 1 leaves a TINYINT; 200 is an INTEGER offset, and the sum is computed in that.
    try T.expectError(error.WindowRangeOverflow, rangeSpans(a, &keys, &none, tiny, false, reachFrame(.current_row, .{ .reach_following = offset(1) })));
    try expectSpans(&.{ .{ 0, 3 }, .{ 0, 3 }, .{ 0, 3 } }, try rangeSpans(a, &keys, &none, tiny, false, reachFrame(.{ .reach_preceding = offset(200) }, .unbounded_following)));
    try T.expectError(error.WindowRangeOffset, rangeSpans(a, &keys, &none, intElem(), false, reachFrame(.{ .reach_preceding = offset(-1) }, .current_row)));
    try T.expectError(error.WindowRangeOffset, rangeSpans(a, &keys, &none, intElem(), true, reachFrame(.current_row, .{ .reach_following = offset(-1) })));
    // An INTERVAL needs a DATE or TIMESTAMP key.
    try T.expectError(error.WindowRangeKey, rangeSpans(a, &keys, &none, intElem(), false, reachFrame(.{ .reach_preceding = .{ .interval = .{ .months = 0, .days = 1, .micros = 0 } } }, .current_row)));
}

/// The frames of `f` over one partition whose ORDER BY key is `key`, in the lane, element and DECIMAL it is given.
fn keySpans(a: std.mem.Allocator, key: Column, elem: schema.SchemaElement, dec: ?expr_ast.Dec, rows: usize, f: Frame) ![]const Span {
    const p = try a.alloc(i64, rows);
    @memset(p, 1);
    const cols = try a.dupe(Column, &.{ .{ .i64 = .{ .values = p } }, key });
    const elems = try a.dupe(schema.SchemaElement, &.{ intElem(), elem });
    const t: Table = .{ .rows = rows, .cols = cols, .elems = elems, .decs = &.{ null, dec } };
    const spec: Spec = .{ .partition = &.{0}, .order = &.{1}, .calls = &.{} };
    const r = try runs(a, t, spec);
    const out = try a.alloc(Span, rows);
    try rangeFrames(t, r, spec, f, out);
    return out;
}

test "window: an INTERVAL offset on a DATE moves by calendar months, the day clamped to the month" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // 2000-01-31, 2000-02-29, 2000-03-31.
    const days = [_]i64{ 10987, 11016, 11047 };
    const none = [_]bool{ false, false, false };
    var date = intElem();
    date.logical_type = .{ .DATE = .{} };
    const month: plan_types.Reach = .{ .interval = .{ .months = 1, .days = 0, .micros = 0 } };
    try expectSpans(&.{ .{ 0, 1 }, .{ 0, 2 }, .{ 1, 3 } }, try rangeSpans(a, &days, &none, date, false, reachFrame(.{ .reach_preceding = month }, .current_row)));
    // A whole number on a DATE is days.
    try expectSpans(&.{ .{ 0, 1 }, .{ 1, 2 }, .{ 2, 3 } }, try rangeSpans(a, &days, &none, date, false, reachFrame(.{ .reach_preceding = offset(1) }, .current_row)));
}

test "window: a RANGE offset's bound is an error where DuckDB's 38 digits or DATE's range runs out" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const big: i128 = std.math.pow(i128, 10, 38) - 1;
    const zero = [_]i128{big};
    const low = [_]i128{-big};
    const dec38_0: ?expr_ast.Dec = .{ .precision = 38, .scale = 0 };
    const dec38_37: ?expr_ast.Dec = .{ .precision = 38, .scale = 37 };
    const dec10_2: ?expr_ast.Dec = .{ .precision = 10, .scale = 2 };
    // DECIMAL(38, 0) at either limit: one more digit is an Out of Range error, DuckDB's too.
    try T.expectError(error.WindowRangeOverflow, keySpans(a, .{ .i128 = .{ .values = &zero } }, intElem(), dec38_0, 1, reachFrame(.current_row, .{ .reach_following = offset(1) })));
    try T.expectError(error.WindowRangeOverflow, keySpans(a, .{ .i128 = .{ .values = &low } }, intElem(), dec38_0, 1, reachFrame(.{ .reach_preceding = offset(1) }, .current_row)));
    try expectSpans(&.{.{ 0, 1 }}, try keySpans(a, .{ .i128 = .{ .values = &zero } }, intElem(), dec38_0, 1, reachFrame(.{ .reach_preceding = offset(1) }, .current_row)));
    // DECIMAL(38, 37) at its limit with the smallest offset: the same, one place to the right of the point.
    const least: plan_types.Reach = .{ .number = .{ .mant = 1, .scale = 37, .bits = 32 } };
    try T.expectError(error.WindowRangeOverflow, keySpans(a, .{ .i128 = .{ .values = &zero } }, intElem(), dec38_37, 1, reachFrame(.current_row, .{ .reach_following = least })));
    // An offset with more decimals than the key casts the key column up: a key too big for it is a Conversion Error.
    const milli: plan_types.Reach = .{ .number = .{ .mant = 1, .scale = 3, .bits = 32 } };
    try T.expectError(error.WindowRangeCast, keySpans(a, .{ .i128 = .{ .values = &zero } }, intElem(), dec10_2, 1, reachFrame(.current_row, .{ .reach_following = milli })));
    const small = [_]i128{500};
    try expectSpans(&.{.{ 0, 1 }}, try keySpans(a, .{ .i128 = .{ .values = &small } }, intElem(), dec10_2, 1, reachFrame(.current_row, .{ .reach_following = milli })));
    // And an offset with fewer decimals is the one cast up: 10^36 at scale 0 is 38 digits at the key's scale 2.
    const huge: plan_types.Reach = .{ .number = .{ .mant = std.math.pow(i128, 10, 36), .scale = 0, .bits = 32 } };
    try T.expectError(error.WindowRangeCast, keySpans(a, .{ .i128 = .{ .values = &small } }, intElem(), dec10_2, 1, reachFrame(.current_row, .{ .reach_following = huge })));
    // A fractional offset on an integer key: the BIGINT cast to DECIMAL(38, 20) fails, to DECIMAL(38, 19) it does not.
    const wide = [_]i64{1_000_000_000_000_000_000};
    const scale20: plan_types.Reach = .{ .number = .{ .mant = 1, .scale = 20, .bits = 32 } };
    const scale19: plan_types.Reach = .{ .number = .{ .mant = 1, .scale = 19, .bits = 32 } };
    try T.expectError(error.WindowRangeCast, keySpans(a, .{ .i64 = .{ .values = &wide } }, intElem(), null, 1, reachFrame(.{ .reach_preceding = scale20 }, .current_row)));
    try expectSpans(&.{.{ 0, 1 }}, try keySpans(a, .{ .i64 = .{ .values = &wide } }, intElem(), null, 1, reachFrame(.{ .reach_preceding = scale19 }, .current_row)));
    // The sum a fractional offset makes is a DECIMAL's: 10 + (10^38 - 1) leaves it.
    const one = [_]i64{1};
    const largest: plan_types.Reach = .{ .number = .{ .mant = big, .scale = 1, .bits = 32 } };
    try T.expectError(error.WindowRangeOverflow, keySpans(a, .{ .i64 = .{ .values = &one } }, intElem(), null, 1, reachFrame(.current_row, .{ .reach_following = largest })));
    // A DATE takes whole days that fit an INTEGER, and a sum the days a DATE holds: 2147483647 days past the epoch is
    // DuckDB's "Date out of range", while 3000000000 is a BIGINT and DuckDB binds no -(DATE, BIGINT).
    var date = intElem();
    date.logical_type = .{ .DATE = .{} };
    const epoch = [_]i64{0};
    const past: plan_types.Reach = .{ .number = .{ .mant = std.math.maxInt(i32), .scale = 0, .bits = 32 } };
    const fits: plan_types.Reach = .{ .number = .{ .mant = std.math.maxInt(i32) - 1, .scale = 0, .bits = 32 } };
    const wide_day: plan_types.Reach = .{ .number = .{ .mant = 3_000_000_000, .scale = 0, .bits = 64 } };
    try T.expectError(error.WindowRangeOverflow, keySpans(a, .{ .i64 = .{ .values = &epoch } }, date, null, 1, reachFrame(.current_row, .{ .reach_following = past })));
    try expectSpans(&.{.{ 0, 1 }}, try keySpans(a, .{ .i64 = .{ .values = &epoch } }, date, null, 1, reachFrame(.current_row, .{ .reach_following = fits })));
    try T.expectError(error.WindowRangeKey, keySpans(a, .{ .i64 = .{ .values = &epoch } }, date, null, 1, reachFrame(.{ .reach_preceding = wide_day }, .current_row)));
    // DuckDB's common type keeps the key's 38 - (precision - scale) digits left of the point, so an offset with
    // more decimals is rounded to that scale: DECIMAL(38, 1) 1.0 + 0.55 is 1.6, and its frame takes 1.6 in.
    const dec38_1: ?expr_ast.Dec = .{ .precision = 38, .scale = 1 };
    const dec37_1: ?expr_ast.Dec = .{ .precision = 37, .scale = 1 };
    const d38 = [_]i128{ 10, 16 };
    const fiftyfive: plan_types.Reach = .{ .number = .{ .mant = 55, .scale = 2, .bits = 32 } };
    try expectSpans(&.{ .{ 0, 2 }, .{ 1, 2 } }, try keySpans(a, .{ .i128 = .{ .values = &d38 } }, intElem(), dec38_1, 2, reachFrame(.current_row, .{ .reach_following = fiftyfive })));
    // A DECIMAL(37, 1) key keeps two decimals: 10.0 + 0.095 rounds to 10.10, and takes 10.1 in.
    const d37 = [_]i128{ 100, 101 };
    const ninetyfive: plan_types.Reach = .{ .number = .{ .mant = 95, .scale = 3, .bits = 32 } };
    try expectSpans(&.{ .{ 0, 2 }, .{ 1, 2 } }, try keySpans(a, .{ .i128 = .{ .values = &d37 } }, intElem(), dec37_1, 2, reachFrame(.current_row, .{ .reach_following = ninetyfive })));
    // A DECIMAL(38, 0) key has no decimals to give: 1 + 0.5 rounds half away from zero to 2.
    const d38_0 = [_]i128{ 1, 2 };
    const half: plan_types.Reach = .{ .number = .{ .mant = 5, .scale = 1, .bits = 32 } };
    try expectSpans(&.{ .{ 0, 2 }, .{ 1, 2 } }, try keySpans(a, .{ .i128 = .{ .values = &d38_0 } }, intElem(), dec38_0, 2, reachFrame(.current_row, .{ .reach_following = half })));
}

test "window: an integer AVG finalizes as DuckDB does, 16-bit types in doubles and the rest in long doubles" {
    const T = std.testing;
    try T.expectEqual(@as(f64, 2.5), averageOf(5, 2, 8));
    try T.expectEqual(@as(f64, 1.5), averageOf(3, 2, 16));
    try T.expectEqual(@as(f64, 3.5), averageOf(7, 2, 64));
}

test "window: charged allocator refuses past its ledger and returns credit on free" {
    const T = std.testing;
    var ledger: core_memory.SharedBudget = .{ .limit = 1000 };
    var counted: core_memory.Charged = .{ .child = T.allocator, .budget = &ledger };
    const a = counted.allocator();
    const first = try a.alloc(u8, 600);
    try T.expectError(error.OutOfMemory, a.alloc(u8, 600));
    const second = try a.alloc(u8, 400);
    try T.expectEqual(@as(usize, 1000), ledger.used.load(.monotonic));
    a.free(first);
    a.free(second);
    try T.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
}

test "window: rows sort stably by key, descending, NULLs where asked" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const k = [_]i64{ 2, 1, 2, 3, 1, 2 };
    const defs = [_]u32{ 1, 1, 0, 1, 1, 1 };
    const cols = [_]Column{.{ .i64 = .{ .values = &k, .def_levels = &defs, .max_def = 1, .has_nulls = true } }};
    // Ascending, NULL last: 1 1 2 2 2 NULL (the equal keys keep their order).
    const asc = try sortedRows(a, &cols, &.{.{ .col = 0, .descending = false, .nulls_first = false }}, 6);
    try T.expectEqualSlices(u32, &.{ 1, 4, 0, 5, 3, 2 }, asc);
    // Descending, NULL first.
    const desc = try sortedRows(a, &cols, &.{.{ .col = 0, .descending = true, .nulls_first = true }}, 6);
    try T.expectEqualSlices(u32, &.{ 2, 3, 0, 5, 1, 4 }, desc);
    // No keys: the file's order.
    const none = try sortedRows(a, &cols, &.{}, 6);
    try T.expectEqualSlices(u32, &.{ 0, 1, 2, 3, 4, 5 }, none);
}

test "window: sums slide per frame and do not overflow across partitions or steps" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const big: i128 = std.math.pow(i128, 10, 38) - 1;
    // Two partitions of two DECIMAL(38, 0) values at the limit; a frame of one row fits, a frame of two does not.
    const v = [_]i128{ big, big, big, big };
    const p = [_]i64{ 1, 1, 2, 2 };
    const cols = [_]Column{ .{ .i64 = .{ .values = &p } }, .{ .i128 = .{ .values = &v } } };
    const elems = [_]schema.SchemaElement{ intElem(), intElem() };
    const t: Table = .{ .rows = 4, .cols = &cols, .elems = &elems, .decs = &.{ null, .{ .precision = 38, .scale = 0 } } };
    const one_row: Call = .{ .func = .sum, .arg = 1, .frame = .{ .rows = true, .start = .current_row, .end = .current_row } };
    const out = try columns(a, t, .{ .partition = &.{0}, .order = &.{}, .calls = &.{one_row} });
    try T.expectEqualSlices(i128, &.{ big, big, big, big }, out[0].col.i128.values);
    const two_rows: Call = .{ .func = .sum, .arg = 1 };
    try T.expectError(error.WindowSumOverflow, columns(a, t, .{ .partition = &.{0}, .order = &.{}, .calls = &.{two_rows} }));
    // BIGINT sums are exact per frame and refused past 64 bits only where a frame is.
    const w = [_]i64{ std.math.maxInt(i64), 1, 5 };
    const q = [_]i64{ 1, 1, 2 };
    const wcols = [_]Column{ .{ .i64 = .{ .values = &q } }, .{ .i64 = .{ .values = &w } } };
    const wt: Table = .{ .rows = 3, .cols = &wcols, .elems = &elems, .decs = &.{ null, null } };
    const current: Call = .{ .func = .sum, .arg = 1, .frame = .{ .rows = true, .start = .current_row, .end = .current_row } };
    const fits = try columns(a, wt, .{ .partition = &.{0}, .order = &.{}, .calls = &.{current} });
    try T.expectEqualSlices(i64, &.{ std.math.maxInt(i64), 1, 5 }, fits[0].col.i64.values);
    try T.expectError(error.WindowSumOverflow, columns(a, wt, .{ .partition = &.{0}, .order = &.{}, .calls = &.{.{ .func = .sum, .arg = 1 }} }));
}

test "window: a DECIMAL AVG is the frame's exact sum over its count, rounded once, at the type avg gives it" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const big: i128 = std.math.pow(i128, 10, 38) - 1;
    const avg_all: Call = .{ .func = .avg, .arg = 1 };
    const elems = [_]schema.SchemaElement{ intElem(), intElem() };
    // Two values at the limit sum past i128, which the frame total survives: the mean is the value itself, in the
    // argument's own type at precision 38.
    const v = [_]i128{ big, big, -big, -big, 0, 1, -1, 0 };
    const p = [_]i64{ 1, 1, 2, 2, 3, 3, 4, 4 };
    const cols = [_]Column{ .{ .i64 = .{ .values = &p } }, .{ .i128 = .{ .values = &v } } };
    const t38: Table = .{ .rows = 8, .cols = &cols, .elems = &elems, .decs = &.{ null, .{ .precision = 38, .scale = 0 } } };
    const out = try columns(a, t38, .{ .partition = &.{0}, .order = &.{}, .calls = &.{avg_all} });
    // Half away from zero at each sign: (0 + 1) / 2 is 1, (-1 + 0) / 2 is -1.
    try T.expectEqualSlices(i128, &.{ big, big, -big, -big, 1, 1, -1, -1 }, out[0].col.i128.values);
    try T.expectEqual(expr_ast.Dec{ .precision = 38, .scale = 0 }, out[0].dec.?);
    // DECIMAL(10, 2) gives DECIMAL(14, 6): 1.01 and 1.02 average to exactly 1.015000, a NULL row is no value, and a
    // frame of only NULLs is NULL.
    const c = [_]i128{ 101, 102, 0, 7 };
    const q = [_]i64{ 1, 1, 2, 2 };
    const defs = [_]u32{ 1, 1, 0, 0 };
    const ccols = [_]Column{
        .{ .i64 = .{ .values = &q } },
        .{ .i128 = .{ .values = &c, .def_levels = &defs, .max_def = 1, .has_nulls = true } },
    };
    const tc: Table = .{ .rows = 4, .cols = &ccols, .elems = &elems, .decs = &.{ null, .{ .precision = 10, .scale = 2 } } };
    const cents = try columns(a, tc, .{ .partition = &.{0}, .order = &.{}, .calls = &.{avg_all} });
    try T.expectEqual(expr_ast.Dec{ .precision = 14, .scale = 6 }, cents[0].dec.?);
    try T.expectEqual(@as(i128, 1_015_000), cents[0].col.i128.values[0]);
    try T.expectEqual(@as(i128, 1_015_000), cents[0].col.i128.values[1]);
    try T.expectEqualSlices(u32, &.{ 1, 1, 0, 0 }, cents[0].col.i128.def_levels.?);
}

test "window: unsigned integers order as the unsigned numbers their raw bits are" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // UINT64 values 1, 2^63 and 2^64 - 1 sit in the i64 lane as 1, minInt and -1; UINT32 2^31 as minInt of i32.
    const wide = [_]i64{ 1, std.math.minInt(i64), -1 };
    const narrow = [_]i32{ 1, std.math.minInt(i32), -1 };
    const cols = [_]Column{ .{ .i64 = .{ .values = &wide } }, .{ .i32 = .{ .values = &narrow } } };
    try T.expectEqual(std.math.Order.lt, orderAt(cols[0], 0, 1, true));
    try T.expectEqual(std.math.Order.lt, orderAt(cols[0], 1, 2, true));
    try T.expectEqual(std.math.Order.gt, orderAt(cols[0], 0, 1, false));
    try T.expectEqual(std.math.Order.lt, orderAt(cols[1], 0, 1, true));
    const keys64 = [_]SortIdx{.{ .col = 0, .descending = false, .nulls_first = false, .unsigned = true }};
    try T.expectEqualSlices(u32, &.{ 0, 1, 2 }, try sortedRows(a, &cols, &keys64, 3));
    const desc32 = [_]SortIdx{.{ .col = 1, .descending = true, .nulls_first = false, .unsigned = true }};
    try T.expectEqualSlices(u32, &.{ 2, 1, 0 }, try sortedRows(a, &cols, &desc32, 3));
    // Signed, the same bits sort the other way round.
    const signed = [_]SortIdx{.{ .col = 0, .descending = false, .nulls_first = false }};
    try T.expectEqualSlices(u32, &.{ 1, 2, 0 }, try sortedRows(a, &cols, &signed, 3));
}

test "window: ntile spreads the remainder over the first buckets, and the value functions read the frame" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // Partition 1 has five rows, partition 2 two.
    const p = [_]i64{ 1, 1, 1, 1, 1, 2, 2 };
    const v = [_]i64{ 10, 20, 30, 40, 50, 60, 70 };
    const cols = [_]Column{ .{ .i64 = .{ .values = &p } }, .{ .i64 = .{ .values = &v } } };
    const elems = [_]schema.SchemaElement{ intElem(), intElem() };
    const t: Table = .{ .rows = 7, .cols = &cols, .elems = &elems, .decs = &.{ null, null } };
    const calls = [_]Call{
        .{ .func = .ntile, .offset = 2 },
        .{ .func = .ntile, .offset = 9 },
        .{ .func = .first_value, .arg = 1 },
        .{ .func = .last_value, .arg = 1, .frame = .{ .rows = true, .start = .{ .preceding = 1 }, .end = .{ .following = 1 } } },
        .{ .func = .nth_value, .arg = 1, .offset = 3 },
        .{ .func = .nth_value, .arg = 1, .offset = 2, .frame = .{ .rows = true, .start = .current_row, .end = .unbounded_following } },
    };
    const out = try columns(a, t, .{ .partition = &.{0}, .order = &.{1}, .calls = &calls });
    // Five rows in two buckets: three and two; two rows in two: one each; nine buckets of five rows: one row each.
    try T.expectEqualSlices(i64, &.{ 1, 1, 1, 2, 2, 1, 2 }, out[0].col.i64.values);
    try T.expectEqualSlices(i64, &.{ 1, 2, 3, 4, 5, 1, 2 }, out[1].col.i64.values);
    try T.expectEqualSlices(i64, &.{ 10, 10, 10, 10, 10, 60, 60 }, out[2].col.i64.values);
    // The frame is a row each side; the last row of each ends the partition.
    try T.expectEqualSlices(i64, &.{ 20, 30, 40, 50, 50, 70, 70 }, out[3].col.i64.values);
    // The default frame ends at the row's last peer: the third row of the partition exists from the third row on.
    const third = out[4].col.i64;
    try T.expectEqualSlices(u32, &.{ 0, 0, 1, 1, 1, 0, 0 }, third.def_levels.?);
    try T.expectEqual(@as(i64, 30), third.values[2]);
    // Two rows on from the current row: the next row, none for the last of a partition.
    const second = out[5].col.i64;
    try T.expectEqualSlices(u32, &.{ 1, 1, 1, 1, 0, 1, 0 }, second.def_levels.?);
    try T.expectEqual(@as(i64, 20), second.values[0]);
}

fn oracleWindowPass(
    a: std.mem.Allocator,
    t: Table,
    names: []const []const u8,
    pass: plan_types.Pass,
) ![]const Out {
    const part = try a.alloc(usize, pass.partition.len);
    for (pass.partition, part) |n, *p| p.* = try indexOf(names, n);
    const order = try a.alloc(usize, pass.order.len);
    for (pass.order, order) |n, *p| p.* = try indexOf(names, n);
    const keys = try a.alloc(SortIdx, pass.sort.len);
    for (pass.sort, keys) |k, *out| {
        const col = try indexOf(names, k.column);
        out.* = .{
            .col = col,
            .descending = k.descending,
            .nulls_first = k.nulls_first orelse false,
            .unsigned = schema.isUnsignedInt(t.elems[col]),
        };
    }
    const calls = try a.alloc(Call, pass.calls.len);
    for (pass.calls, calls) |nc, *c| c.* = .{
        .func = nc.func,
        .arg = if (nc.arg) |n| try indexOf(names, n) else null,
        .offset = nc.offset,
        .default = nc.default,
        .frame = nc.frame,
    };
    const perm = try sortedRows(a, t.cols, keys, t.rows);
    const view = try a.alloc(Column, t.cols.len);
    for (view, t.cols) |*v, c| v.* = try gatherPermParallel(a, c, perm, 1);
    const sorted: Table = .{ .rows = t.rows, .cols = view, .elems = t.elems, .decs = t.decs };
    const order_desc = order.len > 0 and keys[keys.len - 1].descending;
    const outs = try columns(a, sorted, .{ .partition = part, .order = order, .descending = order_desc, .calls = calls });
    const moved = try a.alloc(Out, outs.len);
    for (outs, moved) |o, *m| {
        m.* = o;
        m.col = try scatterColParallel(a, o.col, perm, o.nullable, 1);
    }
    return moved;
}

fn expectColsEqual(want: Column, got: Column) !void {
    const T = std.testing;
    try T.expectEqual(std.meta.activeTag(want), std.meta.activeTag(got));
    switch (want) {
        inline else => |w, tag| {
            const g = @field(got, @tagName(tag));
            try T.expectEqual(w.values.len, g.values.len);
            try T.expectEqual(w.def_levels != null, g.def_levels != null);
            try T.expectEqual(w.has_nulls, g.has_nulls);
            for (0..w.values.len) |i| {
                const wn = w.def_levels != null and w.def_levels.?[i] < w.max_def;
                const gn = g.def_levels != null and g.def_levels.?[i] < g.max_def;
                try T.expectEqual(wn, gn);
                if (wn) continue;
                switch (tag) {
                    .string => try T.expectEqualStrings(w.values[i], g.values[i]),
                    .f32, .f64 => if (std.math.isNan(w.values[i])) {
                        try T.expect(std.math.isNan(g.values[i]));
                    } else {
                        try T.expectEqual(w.values[i], g.values[i]);
                        try T.expectEqual(std.math.signbit(w.values[i]), std.math.signbit(g.values[i]));
                    },
                    else => try T.expectEqual(w.values[i], g.values[i]),
                }
            }
        },
    }
}

test "window: radix64/96/128/192, sample_sort, and fused row_number match block_sort across workers, ties, NULLs, signed zeros, NaNs, unsigned, and strings" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const n: usize = 6000;
    const p_vals = try a.alloc(i64, n);
    const p_defs = try a.alloc(u32, n);
    const f_vals = try a.alloc(f64, n);
    const f_defs = try a.alloc(u32, n);
    const u_vals = try a.alloc(i64, n);
    const d_vals = try a.alloc(i128, n);
    const s_vals = try a.alloc([]const u8, n);
    const s_defs = try a.alloc(u32, n);
    const i32_vals = try a.alloc(i32, n);

    const nan1: f64 = @bitCast(@as(u64, 0x7ff8000000000001));
    const nan2: f64 = @bitCast(@as(u64, 0xfff8000000000002));
    const str_pool = [_][]const u8{ "", "a", "a\x00b", "a\x00", "ab", "z", "alpha", "beta" };

    var rng = std.Random.DefaultPrng.init(0x2026_0702);
    const rand = rng.random();
    for (0..n) |i| {
        i32_vals[i] = @intCast(@as(i64, @intCast(i % 23)) - 11);
        if (i % 13 == 0) {
            p_vals[i] = 0;
            p_defs[i] = 0;
        } else {
            p_vals[i] = @as(i64, @intCast(rand.uintLessThan(u32, 31))) - 15;
            p_defs[i] = 1;
        }
        switch (i % 17) {
            0 => {
                f_vals[i] = 0.0;
                f_defs[i] = 0;
            },
            1 => {
                f_vals[i] = -0.0;
                f_defs[i] = 1;
            },
            2 => {
                f_vals[i] = 0.0;
                f_defs[i] = 1;
            },
            3 => {
                f_vals[i] = nan1;
                f_defs[i] = 1;
            },
            4 => {
                f_vals[i] = nan2;
                f_defs[i] = 1;
            },
            5 => {
                f_vals[i] = std.math.inf(f64);
                f_defs[i] = 1;
            },
            6 => {
                f_vals[i] = -std.math.inf(f64);
                f_defs[i] = 1;
            },
            else => {
                f_vals[i] = @as(f64, @floatFromInt(@as(i32, @intCast(rand.uintLessThan(u32, 25))) - 12)) * 0.5;
                f_defs[i] = 1;
            },
        }
        u_vals[i] = switch (i % 5) {
            0 => 0,
            1 => 1,
            2 => std.math.minInt(i64),
            3 => -1,
            else => @bitCast(rand.int(u64)),
        };
        d_vals[i] = (@as(i128, p_vals[i]) << 70) + @as(i128, @intCast(i % 97));
        if (i % 11 == 0) {
            s_vals[i] = "";
            s_defs[i] = 0;
        } else {
            s_vals[i] = str_pool[rand.uintLessThan(usize, str_pool.len)];
            s_defs[i] = 1;
        }
    }

    var u64_elem = intElem();
    u64_elem.logical_type = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } };
    var f64_elem = intElem();
    f64_elem.type = .DOUBLE;
    f64_elem.repetition_type = .OPTIONAL;
    var p_elem = intElem();
    p_elem.repetition_type = .OPTIONAL;
    var i32_elem = intElem();
    i32_elem.type = .INT32;
    var d_elem = intElem();
    d_elem.type = .FIXED_LEN_BYTE_ARRAY;
    d_elem.type_length = 16;
    d_elem.precision = 38;
    d_elem.scale = 0;
    var s_elem = intElem();
    s_elem.type = .BYTE_ARRAY;
    s_elem.repetition_type = .OPTIONAL;

    const cols = [_]Column{
        .{ .i64 = .{ .values = p_vals, .def_levels = p_defs, .max_def = 1, .has_nulls = true } },
        .{ .f64 = .{ .values = f_vals, .def_levels = f_defs, .max_def = 1, .has_nulls = true } },
        .{ .i64 = .{ .values = u_vals } },
        .{ .i128 = .{ .values = d_vals } },
        .{ .string = .{ .values = s_vals, .def_levels = s_defs, .max_def = 1, .has_nulls = true } },
        .{ .i32 = .{ .values = i32_vals } },
    };
    const elems = [_]schema.SchemaElement{ p_elem, f64_elem, u64_elem, d_elem, s_elem, i32_elem };
    const decs = [_]?expr_ast.Dec{ null, null, null, .{ .precision = 38, .scale = 0 }, null, null };
    const names = [_][]const u8{ "p", "f", "u", "d", "s", "k32" };
    const tbl: Table = .{ .rows = n, .cols = &cols, .elems = &elems, .decs = &decs };

    const rn_call = [_]plan_types.Call{.{ .func = .row_number }};
    const rank_calls = [_]plan_types.Call{ .{ .func = .rank }, .{ .func = .dense_rank }, .{ .func = .row_number } };
    const shift_calls = [_]plan_types.Call{
        .{ .func = .lag, .arg = "f", .offset = 1 },
        .{ .func = .lead, .arg = "s", .offset = 1 },
        .{ .func = .lag, .arg = "p", .offset = 0 },
        .{ .func = .lead, .arg = "d", .offset = 3 },
        .{ .func = .lag, .arg = "k32", .offset = 2, .default = .{ .int = -5 } },
        .{ .func = .lead, .arg = "f", .offset = 1, .default = .{ .float = 1.5 } },
        .{ .func = .lead, .arg = "s", .offset = 2, .default = .{ .string = "zz" } },
        .{ .func = .lag, .arg = "u", .offset = 1_000_000 },
        .{ .func = .rank },
    };
    const multi_calls = [_]plan_types.Call{
        .{ .func = .row_number },
        .{ .func = .rank },
        .{ .func = .dense_rank },
        .{ .func = .sum, .arg = "p" },
        .{ .func = .lag, .arg = "f", .offset = 1 },
        .{ .func = .lead, .arg = "s", .offset = 1 },
    };

    const cases = [_]struct { pass: plan_types.Pass, expect_mode: SortMode, fused: bool = true }{
        // 1. radix64 fused row_number (unsigned u64 DESC)
        .{
            .pass = .{
                .partition = &.{},
                .order = &.{"u"},
                .sort = &.{.{ .column = "u", .descending = true, .nulls_first = false }},
                .calls = &rn_call,
                .results = &.{"rn"},
            },
            .expect_mode = .radix64,
        },
        // 2. radix96 fused row_number (i32 + nullable i64 = 4 + 9 -> wait: 4+9=13 -> radix128; i32 + non-null u64 = 12 -> radix96)
        .{
            .pass = .{
                .partition = &.{"k32"},
                .order = &.{"u"},
                .sort = &.{
                    .{ .column = "k32", .descending = false, .nulls_first = false },
                    .{ .column = "u", .descending = false, .nulls_first = false },
                },
                .calls = &rn_call,
                .results = &.{"rn"},
            },
            .expect_mode = .radix96,
        },
        // 3. radix192 fused row_number (nullable p (9B) + nullable f with -0/+0/NaNs (9B) = 18B, NULLS FIRST + DESC)
        .{
            .pass = .{
                .partition = &.{"p"},
                .order = &.{"f"},
                .sort = &.{
                    .{ .column = "p", .descending = false, .nulls_first = true },
                    .{ .column = "f", .descending = true, .nulls_first = false },
                },
                .calls = &rn_call,
                .results = &.{"rn"},
            },
            .expect_mode = .radix192,
        },
        // 4a. radix192 fused rank calls: peers over NULL, -0/+0 and NaN order keys
        .{
            .pass = .{
                .partition = &.{"p"},
                .order = &.{"f"},
                .sort = &.{
                    .{ .column = "p", .descending = false, .nulls_first = false },
                    .{ .column = "f", .descending = true, .nulls_first = true },
                },
                .calls = &rank_calls,
                .results = &.{ "rk", "drk", "rn" },
            },
            .expect_mode = .radix192,
        },
        // 4b. radix64 fused rank calls with no PARTITION BY
        .{
            .pass = .{
                .partition = &.{},
                .order = &.{"k32"},
                .sort = &.{.{ .column = "k32", .descending = false, .nulls_first = false }},
                .calls = &rank_calls,
                .results = &.{ "rk", "drk", "rn" },
            },
            .expect_mode = .radix64,
        },
        // 4c. radix192 fused lag / lead over every lane, defaults, offset 0 and past the partition
        .{
            .pass = .{
                .partition = &.{"p"},
                .order = &.{"f"},
                .sort = &.{
                    .{ .column = "p", .descending = false, .nulls_first = true },
                    .{ .column = "f", .descending = false, .nulls_first = false },
                },
                .calls = &shift_calls,
                .results = &.{ "a", "b", "c", "d", "e", "f", "g", "h", "i" },
            },
            .expect_mode = .radix192,
        },
        // 4. radix192 general multi-call (peers, rank, dense_rank, sum, lag on f64 NaN/-0, lead on string)
        .{
            .pass = .{
                .partition = &.{"p"},
                .order = &.{"f"},
                .sort = &.{
                    .{ .column = "p", .descending = false, .nulls_first = false },
                    .{ .column = "f", .descending = false, .nulls_first = true },
                },
                .calls = &multi_calls,
                .results = &.{ "rn", "rk", "drk", "sp", "lf", "ls" },
            },
            .expect_mode = .radix192,
            .fused = false,
        },
        // 5. radix192 DECIMAL i128 (16B) + i32 (4B) = 20B
        .{
            .pass = .{
                .partition = &.{"k32"},
                .order = &.{"d"},
                .sort = &.{
                    .{ .column = "k32", .descending = false, .nulls_first = false },
                    .{ .column = "d", .descending = true, .nulls_first = false },
                },
                .calls = &rn_call,
                .results = &.{"rn"},
            },
            .expect_mode = .radix192,
        },
        // 6. string key (with embedded NUL bytes + NULLs) -> sample_sort
        .{
            .pass = .{
                .partition = &.{"s"},
                .order = &.{"f"},
                .sort = &.{
                    .{ .column = "s", .descending = true, .nulls_first = true },
                    .{ .column = "f", .descending = false, .nulls_first = false },
                },
                .calls = &multi_calls,
                .results = &.{ "rn", "rk", "drk", "sp", "lf", "ls" },
            },
            .expect_mode = .sample_sort,
            .fused = false,
        },
    };

    for (cases) |c| {
        const oracle = try oracleWindowPass(a, tbl, &names, c.pass);
        for ([_]usize{ 1, 2, 3, 5, 8 }) |workers| {
            var budget: core_memory.SharedBudget = .{ .limit = 256 << 20 };
            var out_budget: core_memory.SharedBudget = .{ .limit = std.math.maxInt(usize) };
            const out = try mem_stage.ColOwner.create(T.allocator, &out_budget);
            defer out.release();
            var tm: PassTimings = .{};
            const got = (try executePass(T.allocator, &budget, out, tbl, &names, c.pass, workers, &tm)).all;
            const want_mode: SortMode = if (c.expect_mode == .sample_sort and workers == 1) .block_sort else c.expect_mode;
            try T.expectEqual(want_mode, tm.mode);
            try T.expectEqual(c.fused, tm.fused);
            try T.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
            try T.expectEqual(oracle.len, got.len);
            for (oracle, got) |w, g| {
                try expectColsEqual(w.col, g.col);
                try T.expectEqual(w.nullable, g.nullable);
                try T.expectEqual(w.from, g.from);
                try T.expectEqual(w.physical, g.physical);
            }
        }
    }
}

test "window: sorted and heavy-skew partition controls match across worker counts" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    // Enough rows for eight chunks, so partitions and peer groups cross chunk borders.
    const n: usize = 65_536;
    const p_vals = try a.alloc(i64, n);
    const o_vals = try a.alloc(i64, n);
    const elems = [_]schema.SchemaElement{ intElem(), intElem() };
    const decs = [_]?expr_ast.Dec{ null, null };
    const names = [_][]const u8{ "p", "o" };
    const rank_calls = [_]plan_types.Call{
        .{ .func = .row_number },
        .{ .func = .rank },
        .{ .func = .dense_rank },
        .{ .func = .rank },
        .{ .func = .lag, .arg = "o", .offset = 1 },
        .{ .func = .lead, .arg = "o", .offset = 3, .default = .{ .int = 99 } },
        .{ .func = .lag, .arg = "p", .offset = 0 },
    };
    const pass: plan_types.Pass = .{
        .partition = &.{"p"},
        .order = &.{"o"},
        .sort = &.{
            .{ .column = "p", .descending = false, .nulls_first = false },
            .{ .column = "o", .descending = true, .nulls_first = false },
        },
        .calls = &rank_calls,
        .results = &.{ "rn", "rk", "drk", "rk2", "lg", "ld", "l0" },
    };

    const Shapes = enum { sorted, reverse_sorted, all_equal, heavy_skew };
    for ([_]Shapes{ .sorted, .reverse_sorted, .all_equal, .heavy_skew }) |shape| {
        for (0..n) |i| {
            switch (shape) {
                .sorted => {
                    p_vals[i] = @intCast(i / 64);
                    o_vals[i] = @intCast(i);
                },
                .reverse_sorted => {
                    p_vals[i] = @intCast((n - 1 - i) / 64);
                    o_vals[i] = @intCast(n - 1 - i);
                },
                .all_equal => {
                    p_vals[i] = 42;
                    o_vals[i] = @intCast(i % 7); // heavy order ties too
                },
                .heavy_skew => {
                    // 99% in partition 0, plus tiny 1- and 2-row partitions straddling chunk edges
                    p_vals[i] = if (i % 128 == 0) @intCast(i / 128 + 1) else 0;
                    o_vals[i] = @intCast((i * 17) % 1024);
                },
            }
        }
        const cols = [_]Column{ .{ .i64 = .{ .values = p_vals } }, .{ .i64 = .{ .values = o_vals } } };
        const tbl: Table = .{ .rows = n, .cols = &cols, .elems = &elems, .decs = &decs };
        const oracle = try oracleWindowPass(a, tbl, &names, pass);
        for ([_]usize{ 1, 2, 3, 5, 8 }) |workers| {
            var budget: core_memory.SharedBudget = .{ .limit = 128 << 20 };
            var out_budget: core_memory.SharedBudget = .{ .limit = std.math.maxInt(usize) };
            const out = try mem_stage.ColOwner.create(T.allocator, &out_budget);
            defer out.release();
            var tm: PassTimings = .{};
            const got = (try executePass(T.allocator, &budget, out, tbl, &names, pass, workers, &tm)).all;
            try T.expectEqual(SortMode.radix128, tm.mode);
            try T.expect(tm.fused);
            try T.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
            for (oracle, got) |want, g| try expectColsEqual(want.col, g.col);
        }
    }
}

test "window: a fused pass computes every chunk whichever worker threads fail to start" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    // Three chunks at -j3: the carry scan, the write and the string lane each meet every failure point.
    const n: usize = 24_576;
    const i_vals = try a.alloc(i64, n);
    const s_vals = try a.alloc([]const u8, n);
    for (i_vals, s_vals, 0..) |*i, *sv, k| {
        i.* = @intCast(k);
        sv.* = try std.fmt.allocPrint(a, "s{d}", .{k});
    }
    var str_elem = intElem();
    str_elem.type = .BYTE_ARRAY;
    const cols = [_]Column{ .{ .i64 = .{ .values = i_vals } }, .{ .string = .{ .values = s_vals } } };
    const elems = [_]schema.SchemaElement{ intElem(), str_elem };
    const names = [_][]const u8{ "i", "s" };
    const tbl: Table = .{ .rows = n, .cols = &cols, .elems = &elems, .decs = &.{ null, null } };
    const calls = [_]plan_types.Call{
        .{ .func = .row_number },
        .{ .func = .rank },
        .{ .func = .lead, .arg = "i" },
        .{ .func = .lag, .arg = "s", .offset = 2 },
    };
    const pass: plan_types.Pass = .{ .sort = &.{.{ .column = "i" }}, .partition = &.{}, .order = &.{"i"}, .calls = &calls, .results = &.{ "rn", "rk", "ld", "lg" } };
    const oracle = try oracleWindowPass(a, tbl, &names, pass);
    defer spawn.resetFailure();
    for ([_]usize{ 3, 16 }) |workers| {
        var starts: usize = 0;
        while (true) : (starts += 1) {
            spawn.injectFailureAfter(starts);
            var budget: core_memory.SharedBudget = .{ .limit = 64 << 20 };
            var out_budget: core_memory.SharedBudget = .{ .limit = std.math.maxInt(usize) };
            const out = try mem_stage.ColOwner.create(T.allocator, &out_budget);
            defer out.release();
            var tm: PassTimings = .{};
            const got = (try executePass(T.allocator, &budget, out, tbl, &names, pass, workers, &tm)).all;
            try T.expect(tm.fused);
            for (oracle, got) |w, g| try expectColsEqual(w.col, g.col);
            // Past the last spawn the pass ran on every thread it asked for: every failure point has been met.
            if (spawn.failuresInjected() == 0) break;
        }
        try T.expect(starts > 3);
    }
}

test "window: fused lag and lead raise the general route's default errors" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const n: usize = 4096;
    const i_vals = try a.alloc(i64, n);
    const u_vals = try a.alloc(i32, n);
    for (i_vals, u_vals, 0..) |*i, *u, k| {
        i.* = @intCast(n - k);
        u.* = @intCast(k % 7);
    }
    var u_elem = intElem();
    u_elem.type = .INT32;
    u_elem.logical_type = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } };
    const cols = [_]Column{ .{ .i64 = .{ .values = i_vals } }, .{ .i32 = .{ .values = u_vals } } };
    const elems = [_]schema.SchemaElement{ intElem(), u_elem };
    const names = [_][]const u8{ "i", "u" };
    const tbl: Table = .{ .rows = n, .cols = &cols, .elems = &elems, .decs = &.{ null, null } };
    const sort = [_]plan_types.SortKey{.{ .column = "i" }};
    const Case = struct { calls: []const plan_types.Call, fused: bool, err: ?anyerror };
    const cases = [_]Case{
        // Refused before any row is read, though offset 0 never takes the default.
        .{ .calls = &.{.{ .func = .lag, .arg = "u", .offset = 0, .default = .{ .int = -1 } }}, .fused = true, .err = error.WindowDefaultType },
        // A default the lane does not take fails where a row takes it: the partition's last row here.
        .{ .calls = &.{ .{ .func = .lead, .arg = "i", .offset = 1, .default = .{ .string = "x" } }, .{ .func = .row_number } }, .fused = false, .err = error.WindowDefaultType },
        // ... and not at all when no row does.
        .{ .calls = &.{.{ .func = .lead, .arg = "i", .offset = 0, .default = .{ .string = "x" } }}, .fused = false, .err = null },
        // Over a REQUIRED column the result is still nullable.
        .{ .calls = &.{.{ .func = .lag, .arg = "i", .offset = 1, .default = .{ .int = 0 } }}, .fused = true, .err = null },
    };
    for (cases) |c| {
        const results = [_][]const u8{ "a", "b" };
        const pass: plan_types.Pass = .{ .sort = &sort, .partition = &.{}, .order = &.{"i"}, .calls = c.calls, .results = results[0..c.calls.len] };
        for ([_]usize{ 1, 4, 16 }) |workers| {
            var budget: core_memory.SharedBudget = .{ .limit = 64 << 20 };
            var out_budget: core_memory.SharedBudget = .{ .limit = std.math.maxInt(usize) };
            const out = try mem_stage.ColOwner.create(T.allocator, &out_budget);
            defer out.release();
            var tm: PassTimings = .{};
            const got = executePass(T.allocator, &budget, out, tbl, &names, pass, workers, &tm);
            try T.expectEqual(SortMode.radix64, tm.mode);
            try T.expectEqual(c.fused, tm.fused);
            if (c.err) |e| {
                try T.expectError(e, got);
                try T.expectError(e, oracleWindowPass(a, tbl, &names, pass));
                continue;
            }
            const outs = (try got).all;
            const oracle = try oracleWindowPass(a, tbl, &names, pass);
            for (oracle, outs) |w, g| {
                try expectColsEqual(w.col, g.col);
                try T.expect(g.nullable);
            }
        }
    }
}

test "window: runToMem funded-worker budget fallback and clean rollback on ExceededMemoryBudget" {
    const T = std.testing;
    const n: usize = 8192;
    const rn_call = [_]plan_types.Call{.{ .func = .row_number }};
    const pass: plan_types.Pass = .{
        .partition = &.{"p"},
        .order = &.{"o"},
        .sort = &.{
            .{ .column = "p", .descending = false, .nulls_first = false },
            .{ .column = "o", .descending = true, .nulls_first = false },
        },
        .calls = &rn_call,
        .results = &.{"rn"},
    };

    const makeInput = struct {
        fn build(store: *mem_stage.Store) !void {
            const o0 = try mem_stage.ColOwner.create(T.allocator, &store.budget);
            const o1 = try mem_stage.ColOwner.create(T.allocator, &store.budget);
            const pv = try o0.allocator().alloc(i64, n);
            const ov = try o1.allocator().alloc(i64, n);
            for (0..n) |i| {
                pv[i] = @intCast(i % 19);
                ov[i] = @intCast((i * 37) % 503);
            }
            var ma = std.heap.ArenaAllocator.init(T.allocator);
            const e0 = try mem_stage.cloneSchemaElem(ma.allocator(), intElem(), "p");
            const e1 = try mem_stage.cloneSchemaElem(ma.allocator(), intElem(), "o");
            const tbl = try T.allocator.create(mem_stage.MemTable);
            tbl.* = .{
                .gpa = T.allocator,
                .rows = n,
                .cols = try T.allocator.dupe(Column, &.{
                    .{ .i64 = .{ .values = pv } },
                    .{ .i64 = .{ .values = ov } },
                }),
                .elems = try T.allocator.dupe(schema.SchemaElement, &.{ e0, e1 }),
                .decs = try T.allocator.dupe(?expr_ast.Dec, &.{ null, null }),
                .names = try T.allocator.dupe([]const u8, &.{ e0.name, e1.name }),
                .owners = try T.allocator.dupe(*mem_stage.ColOwner, &.{ o0, o1 }),
                .meta_arena = ma,
            };
            try store.put("in.parquet", tbl);
        }
    }.build;

    // 1. Generous budget -> radix succeeds.
    var store_hi = mem_stage.Store.init(T.allocator, 64 << 20);
    defer store_hi.deinit();
    try makeInput(&store_hi);
    try runToMem(T.allocator, &store_hi, "in.parquet", "out.parquet", pass, 4, false);
    const ref_rn = try T.allocator.dupe(i64, store_hi.get("out.parquet").?.cols[2].i64.values);
    defer T.allocator.free(ref_rn);
    store_hi.remove("in.parquet");
    store_hi.remove("out.parquet");
    try T.expectEqual(@as(usize, 0), store_hi.budget.used.load(.monotonic));

    // 2. Tight budget: enough for input (128KB) + perm (32KB) + out_rn (64KB) + arena slack (~160KB),
    //    but NOT enough for radix128 entries (192KB) + aux (192KB) -> falls back to block_sort and matches exactly!
    var store_mid = mem_stage.Store.init(T.allocator, 320 * 1024);
    defer store_mid.deinit();
    try makeInput(&store_mid);
    try runToMem(T.allocator, &store_mid, "in.parquet", "out.parquet", pass, 4, false);
    try T.expectEqualSlices(i64, ref_rn, store_mid.get("out.parquet").?.cols[2].i64.values);
    store_mid.remove("in.parquet");
    store_mid.remove("out.parquet");
    try T.expectEqual(@as(usize, 0), store_mid.budget.used.load(.monotonic));

    // 3. Impossible budget: input (128KB) fits in 180KB, but output (64KB) + perm (32KB) cannot -> ExceededMemoryBudget & clean rollback!
    var store_low = mem_stage.Store.init(T.allocator, 180 * 1024);
    defer store_low.deinit();
    try makeInput(&store_low);
    const used_after_in = store_low.budget.used.load(.monotonic);
    try T.expectError(error.ExceededMemoryBudget, runToMem(T.allocator, &store_low, "in.parquet", "out.parquet", pass, 4, false));
    try T.expect(store_low.get("out.parquet") == null);
    try T.expectEqual(used_after_in, store_low.budget.used.load(.monotonic));
    store_low.remove("in.parquet");
    try T.expectEqual(@as(usize, 0), store_low.budget.used.load(.monotonic));
}

test "window: a pass leaves only its results charged at every store limit, whichever route it took" {
    const T = std.testing;
    const n: usize = 4096;
    const makeInput = struct {
        fn build(store: *mem_stage.Store) !void {
            const o0 = try mem_stage.ColOwner.create(T.allocator, &store.budget);
            const o1 = try mem_stage.ColOwner.create(T.allocator, &store.budget);
            const iv = try o0.allocator().alloc(i64, n);
            const sv = try o1.allocator().alloc([]const u8, n);
            for (iv, sv, 0..) |*i, *sx, k| {
                i.* = @intCast(k);
                sx.* = "abc"[0 .. k % 4];
            }
            var ma = std.heap.ArenaAllocator.init(T.allocator);
            const e0 = try mem_stage.cloneSchemaElem(ma.allocator(), intElem(), "i");
            var str_elem = intElem();
            str_elem.type = .BYTE_ARRAY;
            const e1 = try mem_stage.cloneSchemaElem(ma.allocator(), str_elem, "s");
            const tbl = try T.allocator.create(mem_stage.MemTable);
            tbl.* = .{
                .gpa = T.allocator,
                .rows = n,
                .cols = try T.allocator.dupe(Column, &.{ .{ .i64 = .{ .values = iv } }, .{ .string = .{ .values = sv } } }),
                .elems = try T.allocator.dupe(schema.SchemaElement, &.{ e0, e1 }),
                .decs = try T.allocator.dupe(?expr_ast.Dec, &.{ null, null }),
                .names = try T.allocator.dupe([]const u8, &.{ e0.name, e1.name }),
                .owners = try T.allocator.dupe(*mem_stage.ColOwner, &.{ o0, o1 }),
                .meta_arena = ma,
            };
            try store.put("in.parquet", tbl);
        }
    }.build;
    const passes = [_]plan_types.Pass{
        .{ .sort = &.{.{ .column = "i", .descending = true }}, .partition = &.{}, .order = &.{"i"}, .calls = &.{.{ .func = .row_number }}, .results = &.{"b"} },
        .{ .sort = &.{.{ .column = "i" }}, .partition = &.{}, .order = &.{"i"}, .calls = &.{ .{ .func = .rank }, .{ .func = .dense_rank } }, .results = &.{ "r", "d" } },
        .{ .sort = &.{.{ .column = "i" }}, .partition = &.{}, .order = &.{"i"}, .calls = &.{.{ .func = .lag, .arg = "s" }}, .results = &.{"l"} },
    };
    for (passes) |pass| {
        var roomy = mem_stage.Store.init(T.allocator, 64 << 20);
        defer roomy.deinit();
        try makeInput(&roomy);
        const input = roomy.budget.used.load(.monotonic);
        try runToMem(T.allocator, &roomy, "in.parquet", "out.parquet", pass, 4, false);
        const left = roomy.budget.used.load(.monotonic);
        // From a limit the input just fits to one the radix route fits: every fallback in between.
        var limit = input;
        while (limit < input + (512 << 10)) : (limit += 512) {
            for ([_]usize{ 1, 4 }) |workers| {
                var store = mem_stage.Store.init(T.allocator, limit);
                defer store.deinit();
                try makeInput(&store);
                runToMem(T.allocator, &store, "in.parquet", "out.parquet", pass, workers, false) catch |err| {
                    try T.expectEqual(error.ExceededMemoryBudget, err);
                    try T.expectEqual(input, store.budget.used.load(.monotonic));
                    continue;
                };
                try T.expectEqual(left, store.budget.used.load(.monotonic));
            }
        }
    }
}

test "window: DOUBLE and FLOAT SUM/AVG use Neumaier F64Sum across whole, prefix, suffix, sliding, peers, NULLs, -0.0, NaN/Inf exit, and overflow" {
    const T = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    // 1. Catastrophic cancellation across whole, prefix, suffix, sliding (two-stack), and RANGE peers.
    // Partition 1 (0..4): [1e16, 1.0, -1e16, 2.5], order keys [1, 1, 2, 2]
    // Partition 2 (4..8): [1e16, NULL, 1.0, -1e16] (with NULL)
    // Partition 3 (8..10): [NULL, NULL] (all-NULL)
    // Partition 4 (10..13): [-0.0, -0.0, -0.0] (all negative zero)
    // Partition 5 (13..15): [-0.0, 0.0] (mixed zero -> +0.0)
    const p = [_]i64{ 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 4, 4, 4, 5, 5 };
    const o = [_]i64{ 1, 1, 2, 2, 1, 2, 3, 4, 1, 2, 1, 2, 3, 1, 2 };
    const d = [_]f64{ 1e16, 1.0, -1e16, 2.5, 1e16, 0.0, 1.0, -1e16, 0.0, 0.0, -0.0, -0.0, -0.0, -0.0, 0.0 };
    const defs = [_]u32{ 1, 1, 1, 1, 1, 0, 1, 1, 0, 0, 1, 1, 1, 1, 1 };
    var f64_elem = intElem();
    f64_elem.type = .DOUBLE;
    f64_elem.repetition_type = .OPTIONAL;
    const cols = [_]Column{
        .{ .i64 = .{ .values = &p } },
        .{ .i64 = .{ .values = &o } },
        .{ .f64 = .{ .values = &d, .def_levels = &defs, .max_def = 1, .has_nulls = true } },
    };
    const elems = [_]schema.SchemaElement{ intElem(), intElem(), f64_elem };
    const tbl: Table = .{ .rows = p.len, .cols = &cols, .elems = &elems, .decs = &.{ null, null, null } };
    const calls = [_]Call{
        // 0: whole partition SUM
        .{ .func = .sum, .arg = 2, .frame = .{ .end = .unbounded_following } },
        // 1: whole partition AVG
        .{ .func = .avg, .arg = 2, .frame = .{ .end = .unbounded_following } },
        // 2: default RANGE prefix SUM (peers share answer)
        .{ .func = .sum, .arg = 2 },
        // 3: ROWS suffix SUM
        .{ .func = .sum, .arg = 2, .frame = .{ .rows = true, .start = .current_row, .end = .unbounded_following } },
        // 4: bounded sliding ROWS BETWEEN 3 PRECEDING AND CURRENT ROW (triggers two-stack queue)
        .{ .func = .sum, .arg = 2, .frame = .{ .rows = true, .start = .{ .preceding = 3 }, .end = .current_row } },
        // 5: bounded sliding AVG
        .{ .func = .avg, .arg = 2, .frame = .{ .rows = true, .start = .{ .preceding = 3 }, .end = .current_row } },
        // 6: empty frame past partition end
        .{ .func = .sum, .arg = 2, .frame = .{ .rows = true, .start = .{ .following = 10 }, .end = .{ .following = 12 } } },
    };
    const out = try columns(a, tbl, .{ .partition = &.{0}, .order = &.{1}, .calls = &calls });

    for (out) |res| {
        try T.expectEqual(schema.Type.DOUBLE, res.physical);
        try T.expect(res.nullable);
    }

    // Whole partition SUM & AVG: exact 3.5 / 0.875 on p=1, exact 1.0 / (1/3) on p=2 (3 non-NULLs), NULL on p=3,
    // exact -0.0 bit pattern on p=4, +0.0 on p=5.
    const neg_zero_bits: u64 = @bitCast(@as(f64, -0.0));
    const pos_zero_bits: u64 = @bitCast(@as(f64, 0.0));
    for (0..4) |i| {
        try T.expectEqual(@as(f64, 3.5), out[0].col.f64.values[i]);
        try T.expectEqual(@as(f64, 0.875), out[1].col.f64.values[i]);
    }
    for (4..8) |i| {
        try T.expectEqual(@as(f64, 1.0), out[0].col.f64.values[i]);
        try T.expectEqual(@as(f64, 1.0 / 3.0), out[1].col.f64.values[i]);
    }
    try T.expectEqual(@as(u32, 0), out[0].col.f64.def_levels.?[8]);
    try T.expectEqual(@as(u32, 0), out[0].col.f64.def_levels.?[9]);
    try T.expectEqual(@as(u32, 0), out[1].col.f64.def_levels.?[8]);
    try T.expectEqual(@as(u32, 0), out[1].col.f64.def_levels.?[9]);
    for (10..13) |i| {
        try T.expectEqual(neg_zero_bits, @as(u64, @bitCast(out[0].col.f64.values[i])));
        try T.expectEqual(neg_zero_bits, @as(u64, @bitCast(out[1].col.f64.values[i])));
        try T.expectEqual(neg_zero_bits, @as(u64, @bitCast(out[2].col.f64.values[i])));
        try T.expectEqual(neg_zero_bits, @as(u64, @bitCast(out[3].col.f64.values[i])));
        try T.expectEqual(neg_zero_bits, @as(u64, @bitCast(out[4].col.f64.values[i])));
        try T.expectEqual(neg_zero_bits, @as(u64, @bitCast(out[5].col.f64.values[i])));
    }
    try T.expectEqual(pos_zero_bits, @as(u64, @bitCast(out[0].col.f64.values[13])));
    try T.expectEqual(pos_zero_bits, @as(u64, @bitCast(out[0].col.f64.values[14])));

    // Default RANGE peers on p=1: rows 0,1 share [0..2) -> 1e16; rows 2,3 share [0..4) -> 3.5!
    try T.expectEqual(@as(f64, 1e16), out[2].col.f64.values[0]);
    try T.expectEqual(@as(f64, 1e16), out[2].col.f64.values[1]);
    try T.expectEqual(@as(f64, 3.5), out[2].col.f64.values[2]);
    try T.expectEqual(@as(f64, 3.5), out[2].col.f64.values[3]);

    // Suffix SUM on p=1 row 0 covers all 4 rows -> 3.5!
    try T.expectEqual(@as(f64, 3.5), out[3].col.f64.values[0]);
    try T.expectEqual(@as(f64, 2.5), out[3].col.f64.values[3]);

    // Sliding SUM & AVG on p=1 row 3 covers [0..4) -> 3.5 / 0.875; p=2 row 7 covers [4..8) -> 1.0 / (1/3).
    try T.expectEqual(@as(f64, 3.5), out[4].col.f64.values[3]);
    try T.expectEqual(@as(f64, 0.875), out[5].col.f64.values[3]);
    try T.expectEqual(@as(f64, 1.0), out[4].col.f64.values[7]);
    try T.expectEqual(@as(f64, 1.0 / 3.0), out[5].col.f64.values[7]);

    // Empty frame -> all NULL.
    for (out[6].col.f64.def_levels.?) |dv| try T.expectEqual(@as(u32, 0), dv);

    // 2. Non-finite (NaN, +Inf, -Inf) entering AND leaving a bounded sliding window + overflow (1e308 + 1e308).
    const sp = [_]i64{ 1, 1, 1, 1, 1, 1, 1, 1, 2, 2 };
    const so = [_]i64{ 1, 2, 3, 4, 5, 6, 7, 8, 1, 2 };
    const sd = [_]f64{
        std.math.nan(f64),
        1.0,
        2.0,
        std.math.inf(f64),
        4.0,
        -std.math.inf(f64),
        8.0,
        16.0,
        1e308,
        1e308,
    };
    const scols = [_]Column{
        .{ .i64 = .{ .values = &sp } },
        .{ .i64 = .{ .values = &so } },
        .{ .f64 = .{ .values = &sd } },
    };
    const stbl: Table = .{ .rows = sp.len, .cols = &scols, .elems = &elems, .decs = &.{ null, null, null } };
    const slide2 = [_]Call{
        .{ .func = .sum, .arg = 2, .frame = .{ .rows = true, .start = .{ .preceding = 1 }, .end = .current_row } },
        .{ .func = .avg, .arg = 2, .frame = .{ .rows = true, .start = .{ .preceding = 1 }, .end = .current_row } },
    };
    const sout = try columns(a, stbl, .{ .partition = &.{0}, .order = &.{1}, .calls = &slide2 });
    const sv = sout[0].col.f64.values;
    const av = sout[1].col.f64.values;
    try T.expect(std.math.isNan(sv[0]));
    try T.expect(std.math.isNan(sv[1]));
    // NaN left the 2-row window at row 2 ([1.0, 2.0]) -> recovers cleanly to 3.0 / 1.5!
    try T.expectEqual(@as(f64, 3.0), sv[2]);
    try T.expectEqual(@as(f64, 1.5), av[2]);
    try T.expect(std.math.isPositiveInf(sv[3]));
    try T.expect(std.math.isPositiveInf(sv[4]));
    try T.expect(std.math.isNegativeInf(sv[5]));
    try T.expect(std.math.isNegativeInf(sv[6]));
    // -Inf left the 2-row window at row 7 ([8.0, 16.0]) -> recovers cleanly to 24.0 / 12.0!
    try T.expectEqual(@as(f64, 24.0), sv[7]);
    try T.expectEqual(@as(f64, 12.0), av[7]);
    // Overflow: 1e308 + 1e308 -> +Inf for SUM and AVG.
    try T.expectEqual(@as(f64, 1e308), sv[8]);
    try T.expect(std.math.isPositiveInf(sv[9]));
    try T.expect(std.math.isPositiveInf(av[9]));

    // 3. FLOAT (f32) widens to nullable DOUBLE.
    const fp = [_]i64{ 1, 1, 1 };
    const fv = [_]f32{ 1.5, 2.5, -0.0 };
    const fdefs = [_]u32{ 1, 1, 0 };
    var f32_elem = intElem();
    f32_elem.type = .FLOAT;
    f32_elem.repetition_type = .OPTIONAL;
    const fcols = [_]Column{
        .{ .i64 = .{ .values = &fp } },
        .{ .f32 = .{ .values = &fv, .def_levels = &fdefs, .max_def = 1, .has_nulls = true } },
    };
    const felems = [_]schema.SchemaElement{ intElem(), f32_elem };
    const ftbl: Table = .{ .rows = 3, .cols = &fcols, .elems = &felems, .decs = &.{ null, null } };
    const fcalls = [_]Call{
        .{ .func = .sum, .arg = 1, .frame = .{ .end = .unbounded_following } },
        .{ .func = .avg, .arg = 1, .frame = .{ .end = .unbounded_following } },
    };
    const fout = try columns(a, ftbl, .{ .partition = &.{0}, .order = &.{}, .calls = &fcalls });
    try T.expectEqual(schema.Type.DOUBLE, fout[0].physical);
    try T.expectEqual(schema.Type.DOUBLE, fout[1].physical);
    try T.expectEqualSlices(f64, &.{ 4.0, 4.0, 4.0 }, fout[0].col.f64.values);
    try T.expectEqualSlices(f64, &.{ 2.0, 2.0, 2.0 }, fout[1].col.f64.values);
}

test "window: DOUBLE sliding SUM/AVG worker determinism, budget fallback, and clean rollback on ExceededMemoryBudget" {
    const T = std.testing;
    const n: usize = 4096;
    const calls = [_]plan_types.Call{
        .{
            .func = .sum,
            .arg = "d",
            .frame = .{ .rows = true, .start = .{ .preceding = 3 }, .end = .current_row },
        },
        .{
            .func = .avg,
            .arg = "d",
            .frame = .{ .rows = true, .start = .{ .preceding = 3 }, .end = .current_row },
        },
    };
    const pass: plan_types.Pass = .{
        .partition = &.{"p"},
        .order = &.{"o"},
        .sort = &.{
            .{ .column = "p", .descending = false, .nulls_first = false },
            .{ .column = "o", .descending = false, .nulls_first = false },
        },
        .calls = &calls,
        .results = &.{ "ws", "wa" },
    };

    var f64_elem = intElem();
    f64_elem.type = .DOUBLE;

    const makeInput = struct {
        fn build(store: *mem_stage.Store, fe: schema.SchemaElement) !void {
            const o0 = try mem_stage.ColOwner.create(T.allocator, &store.budget);
            const o1 = try mem_stage.ColOwner.create(T.allocator, &store.budget);
            const o2 = try mem_stage.ColOwner.create(T.allocator, &store.budget);
            const pv = try o0.allocator().alloc(i64, n);
            const ov = try o1.allocator().alloc(i64, n);
            const dv = try o2.allocator().alloc(f64, n);
            const pat = [_]f64{ 1e16, 1.0, -1e16, 2.5 };
            for (0..n) |i| {
                pv[i] = @intCast(i / 64);
                ov[i] = @intCast(i % 64);
                dv[i] = pat[i % 4];
            }
            var ma = std.heap.ArenaAllocator.init(T.allocator);
            const e0 = try mem_stage.cloneSchemaElem(ma.allocator(), intElem(), "p");
            const e1 = try mem_stage.cloneSchemaElem(ma.allocator(), intElem(), "o");
            const e2 = try mem_stage.cloneSchemaElem(ma.allocator(), fe, "d");
            const tbl = try T.allocator.create(mem_stage.MemTable);
            tbl.* = .{
                .gpa = T.allocator,
                .rows = n,
                .cols = try T.allocator.dupe(Column, &.{
                    .{ .i64 = .{ .values = pv } },
                    .{ .i64 = .{ .values = ov } },
                    .{ .f64 = .{ .values = dv } },
                }),
                .elems = try T.allocator.dupe(schema.SchemaElement, &.{ e0, e1, e2 }),
                .decs = try T.allocator.dupe(?expr_ast.Dec, &.{ null, null, null }),
                .names = try T.allocator.dupe([]const u8, &.{ e0.name, e1.name, e2.name }),
                .owners = try T.allocator.dupe(*mem_stage.ColOwner, &.{ o0, o1, o2 }),
                .meta_arena = ma,
            };
            try store.put("in.parquet", tbl);
        }
    }.build;

    // 1. Worker determinism across -j 1, 2, 4, 8 and exact 3.5 / 0.875 on every 4th row of every partition.
    var ref_sum: ?[]f64 = null;
    defer if (ref_sum) |s| T.allocator.free(s);
    var ref_avg: ?[]f64 = null;
    defer if (ref_avg) |s| T.allocator.free(s);

    for ([_]usize{ 1, 2, 4, 8 }) |workers| {
        var store = mem_stage.Store.init(T.allocator, 64 << 20);
        defer store.deinit();
        try makeInput(&store, f64_elem);
        try runToMem(T.allocator, &store, "in.parquet", "out.parquet", pass, workers, false);
        const out_tbl = store.get("out.parquet").?;
        const got_s = out_tbl.cols[3].f64.values;
        const got_a = out_tbl.cols[4].f64.values;
        var row: usize = 3;
        while (row < n) : (row += 4) {
            try T.expectEqual(@as(f64, 3.5), got_s[row]);
            try T.expectEqual(@as(f64, 0.875), got_a[row]);
        }
        if (ref_sum == null) {
            ref_sum = try T.allocator.dupe(f64, got_s);
            ref_avg = try T.allocator.dupe(f64, got_a);
        } else {
            for (ref_sum.?, got_s) |w, g| try T.expectEqual(@as(u64, @bitCast(w)), @as(u64, @bitCast(g)));
            for (ref_avg.?, got_a) |w, g| try T.expectEqual(@as(u64, @bitCast(w)), @as(u64, @bitCast(g)));
        }
        store.remove("in.parquet");
        store.remove("out.parquet");
        try T.expectEqual(@as(usize, 0), store.budget.used.load(.monotonic));
    }

    // 2. Impossible budget -> ExceededMemoryBudget with clean rollback and zero output.
    var store_low = mem_stage.Store.init(T.allocator, 128 * 1024);
    defer store_low.deinit();
    try makeInput(&store_low, f64_elem);
    const used_after_in = store_low.budget.used.load(.monotonic);
    try T.expectError(error.ExceededMemoryBudget, runToMem(T.allocator, &store_low, "in.parquet", "out.parquet", pass, 4, false));
    try T.expect(store_low.get("out.parquet") == null);
    try T.expectEqual(used_after_in, store_low.budget.used.load(.monotonic));
    store_low.remove("in.parquet");
    try T.expectEqual(@as(usize, 0), store_low.budget.used.load(.monotonic));
}

test "window: loadTableParallel has identical budget threshold across worker counts" {
    const T = std.testing;
    const rg_rows: usize = 8192;
    const n_rgs: usize = 4;

    // Build a 4-RG Parquet buffer with a nullable STRING col BEFORE a nullable INT64 col
    // to exercise `buildJobOrder` (non-string jobs first) and `scratch.reset(.free_all)`.
    var build_arena_state = std.heap.ArenaAllocator.init(T.allocator);
    defer build_arena_state.deinit();
    const ba = build_arena_state.allocator();

    const s_vals = try ba.alloc([]const u8, rg_rows);
    const s_defs = try ba.alloc(u32, rg_rows);
    const i_vals = try ba.alloc(i64, rg_rows);
    const i_defs = try ba.alloc(u32, rg_rows);
    for (0..rg_rows) |r| {
        const is_null = (r % 17 == 0);
        s_defs[r] = if (is_null) 0 else 1;
        s_vals[r] = if (is_null) "" else try std.fmt.allocPrint(ba, "val_{d:05}", .{r});
        i_defs[r] = if (r % 13 == 0) 0 else 1;
        i_vals[r] = if (r % 13 == 0) 0 else @intCast(r * 3 + 7);
    }
    const chunk_cols = [_]OutputCol{
        .{
            .name = "s",
            .col = .{ .string = .{ .values = s_vals, .def_levels = s_defs, .max_def = 1, .has_nulls = true } },
            .parquet_type = .BYTE_ARRAY,
            .nullable = true,
            .logical_type = .{ .STRING = .{} },
            .converted_type = .UTF8,
        },
        .{
            .name = "x",
            .col = .{ .i64 = .{ .values = i_vals, .def_levels = i_defs, .max_def = 1, .has_nulls = true } },
            .parquet_type = .INT64,
            .nullable = true,
        },
    };

    var msink: streaming.MemorySink = .{ .arena = ba };
    var pfile = try consumer.AggregateFile.init(ba, msink.sink());
    defer pfile.deinit();
    for (0..n_rgs) |_| {
        try pfile.append(&chunk_cols, rg_rows, .SNAPPY, .{}, .{});
    }
    _ = try pfile.finish(&chunk_cols);
    const parquet_bytes = msink.buffer.items;

    // 1. Empty 0-row Parquet table succeeds cleanly at threads = 1 and threads = 4.
    var esink: streaming.MemorySink = .{ .arena = ba };
    var efile = try consumer.AggregateFile.init(ba, esink.sink());
    defer efile.deinit();
    const empty_cols = [_]OutputCol{
        .{ .name = "s", .col = .{ .string = .{ .values = &.{} } }, .parquet_type = .BYTE_ARRAY, .nullable = true, .logical_type = .{ .STRING = .{} }, .converted_type = .UTF8 },
        .{ .name = "x", .col = .{ .i64 = .{ .values = &.{} } }, .parquet_type = .INT64, .nullable = true },
    };
    _ = try efile.finish(&empty_cols);
    for ([_]usize{ 1, 4 }) |tw| {
        var b: core_memory.SharedBudget = .{ .limit = 16 << 20 };
        var ch: core_memory.Charged = .{ .child = T.allocator, .budget = &b };
        var ar = std.heap.ArenaAllocator.init(ch.allocator());
        defer {
            ar.deinit();
            std.debug.assert(b.used.load(.monotonic) == 0);
        }
        const meta = try metadata.open(ar.allocator(), esink.buffer.items);
        const got = try loadTableParallel(T.allocator, &b, ar.allocator(), esink.buffer.items, &meta, tw);
        try T.expectEqual(@as(usize, 0), got.table.rows);
    }

    // 2. Find exact serial (-j 1) minimum budget by binary search, then sweep +/- 64 KiB across -j 1, 2, 4, 8.
    const tryLoadAt = struct {
        fn run(bytes: []const u8, limit: usize, tw: usize, ref_x: ?[]const i64, ref_s_first: ?[]const u8) !bool {
            var b: core_memory.SharedBudget = .{ .limit = limit };
            var ch: core_memory.Charged = .{ .child = T.allocator, .budget = &b };
            var ar = std.heap.ArenaAllocator.init(ch.allocator());
            defer {
                ar.deinit();
                std.debug.assert(b.used.load(.monotonic) == 0);
            }
            const meta = metadata.open(ar.allocator(), bytes) catch |e| switch (e) {
                error.OutOfMemory => return false,
                else => return e,
            };
            const got = loadTableParallel(T.allocator, &b, ar.allocator(), bytes, &meta, tw) catch |e| switch (e) {
                error.OutOfMemory => return false,
                else => return e,
            };
            try T.expectEqual(rg_rows * n_rgs, got.table.rows);
            if (ref_x) |rx| try T.expectEqualSlices(i64, rx, got.table.cols[1].i64.values);
            if (ref_s_first) |rs| try T.expectEqualStrings(rs, got.table.cols[0].string.values[1]);
            return true;
        }
    }.run;

    var ref_x: ?[]const i64 = null;
    defer if (ref_x) |rx| T.allocator.free(rx);
    {
        var b: core_memory.SharedBudget = .{ .limit = 64 << 20 };
        var ch: core_memory.Charged = .{ .child = T.allocator, .budget = &b };
        var ar = std.heap.ArenaAllocator.init(ch.allocator());
        defer ar.deinit();
        const meta = try metadata.open(ar.allocator(), parquet_bytes);
        const got = try loadTableParallel(T.allocator, &b, ar.allocator(), parquet_bytes, &meta, 1);
        ref_x = try T.allocator.dupe(i64, got.table.cols[1].i64.values);
    }

    var lo: usize = 0;
    var hi: usize = 32 << 20;
    while (lo + 1024 < hi) {
        const mid = lo + (hi - lo) / 2;
        if (try tryLoadAt(parquet_bytes, mid, 1, null, null)) {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    const min_j1 = hi;
    try T.expect(min_j1 > 64 * 1024);

    // Every step around the exact cliff produces an identical answer/OOM decision across -j 1, 2, 4, 8.
    const test_limits = [_]usize{
        min_j1 - 64 * 1024,
        min_j1 - 16 * 1024,
        min_j1 - 1024,
        min_j1,
        min_j1 + 32 * 1024,
        min_j1 + 256 * 1024,
        min_j1 + 2 * 1024 * 1024,
        min_j1 + 8 * 1024 * 1024,
    };
    for (test_limits) |lim| {
        const want = try tryLoadAt(parquet_bytes, lim, 1, ref_x, "val_00001");
        for ([_]usize{ 2, 4, 8 }) |tw| {
            const got = try tryLoadAt(parquet_bytes, lim, tw, ref_x, "val_00001");
            try T.expectEqual(want, got);
        }
    }
    try T.expect(!(try tryLoadAt(parquet_bytes, min_j1 - 64 * 1024, 4, null, null)));
    try T.expect(try tryLoadAt(parquet_bytes, min_j1, 4, ref_x, "val_00001"));
}
