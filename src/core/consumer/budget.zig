const std = @import("std");
const blocking = @import("../blocking.zig");
const expr_ast = @import("../expr/ast.zig");
const expr_agg = @import("../expr/agg.zig");
const filter_ast = @import("../filter/ast.zig");
const decimal_mod = @import("../parquet/decimal.zig");
const AggRowGroup = @import("types.zig").AggRowGroup;

/// The memory a query's scan workers' decoded row groups may take together (`scan.runMultiAggregate` gives it half of
/// `max_memory`). A worker reserves a row group's estimate (`decodeEstimate`) before decoding it and gives it back
/// after, so a row group that does not fit beside the others waits for them. One bigger than a worker's share decodes
/// in slices of rows, and one that does not fit the whole budget even so is refused before anything is allocated,
/// rather than killed by the OS.
pub const DecodeBudget = struct {
    limit: usize,
    workers: usize = 1,
    used: std.atomic.Value(usize) = .init(0),
    /// Bumped by every release; a worker whose row group does not fit sleeps on it until one does.
    released: std.atomic.Value(u32) = .init(0),
    /// Workers asleep in `acquire`: a release with none wakes nobody, and costs no system call.
    waiters: std.atomic.Value(u32) = .init(0),

    /// What one worker may hold without staging: its even share.
    pub fn share(self: *const DecodeBudget) usize {
        return self.limit / @max(1, self.workers);
    }

    /// Others hold the budget for a whole row group's decode, milliseconds at least, so a worker that does not fit
    /// sleeps until a release rather than spin or poll on a core a decoding worker needs (Lambda has two).
    pub fn acquire(self: *DecodeBudget, bytes: usize) error{RowGroupTooLarge}!void {
        if (bytes > self.limit) return error.RowGroupTooLarge;
        if (self.tryAcquire(bytes)) return;
        _ = self.waiters.fetchAdd(1, .seq_cst);
        defer _ = self.waiters.fetchSub(1, .seq_cst);
        while (true) {
            // Read `released` before trying: a release between the two moves it, and the wait returns at once.
            const seen = self.released.load(.seq_cst);
            if (self.tryAcquire(bytes)) return;
            blocking.io.futexWaitUncancelable(u32, &self.released.raw, seen);
        }
    }

    pub fn release(self: *DecodeBudget, bytes: usize) void {
        _ = self.used.fetchSub(bytes, .release);
        _ = self.released.fetchAdd(1, .seq_cst);
        if (self.waiters.load(.seq_cst) > 0) blocking.io.futexWake(u32, &self.released.raw, std.math.maxInt(u32));
    }

    /// `acquire` without waiting: false, holding nothing, when the bytes do not fit now. For optional scratch whose
    /// caller has a path that needs none.
    pub fn tryAcquire(self: *DecodeBudget, bytes: usize) bool {
        while (true) {
            const cur = self.used.load(.monotonic);
            if (cur + bytes > self.limit) return false;
            if (self.used.cmpxchgWeak(cur, cur + bytes, .acquire, .monotonic) == null) return true;
        }
    }
};

fn exprColumnBytes(in: AggRowGroup, e: expr_ast.Expr) usize {
    return switch (e) {
        .literal => 0,
        .col_ref => |c| blk: {
            const cm = in.rg.columnMeta(c.col_idx) orelse break :blk 0;
            if (cm.type != .BYTE_ARRAY and cm.type != .FIXED_LEN_BYTE_ARRAY) break :blk 0;
            break :blk @intCast(@max(0, cm.total_uncompressed_size));
        },
        .binop => |b| exprColumnBytes(in, b.left.*) +| exprColumnBytes(in, b.right.*),
        .call => |c| blk: {
            var sum: usize = 0;
            for (c.args) |a| sum +|= exprColumnBytes(in, a.*);
            break :blk sum;
        },
        .case_ => |c| blk: {
            var sum: usize = if (c.else_) |el| exprColumnBytes(in, el.*) else 0;
            for (c.whens) |w| if (w.then) |t| {
                sum +|= exprColumnBytes(in, t.*);
            };
            break :blk sum;
        },
    };
}

fn exprCopyBytes(in: AggRowGroup, e: expr_ast.Expr, rows: usize) usize {
    return switch (e) {
        .literal, .col_ref => 0,
        .binop => |b| blk: {
            var sum = exprCopyBytes(in, b.left.*, rows) +| exprCopyBytes(in, b.right.*, rows);
            if (b.op == .concat) sum +|= @max(rows *| 16, exprColumnBytes(in, e) *| 2);
            break :blk sum;
        },
        .call => |c| blk: {
            var sum: usize = 0;
            for (c.args) |a| sum +|= exprCopyBytes(in, a.*, rows);
            const copies = switch (c.func) {
                .upper, .lower, .replace, .regexp_replace, .lpad, .rpad, .repeat, .concat_ws => true,
                .cast_text, .strftime, .date_name, .chr => true,
                else => false,
            };
            if (copies) sum +|= @max(rows *| 16, exprColumnBytes(in, e) *| 2);
            break :blk sum;
        },
        .case_ => |c| blk: {
            var sum: usize = if (c.else_) |el| exprCopyBytes(in, el.*, rows) else 0;
            for (c.whens) |w| {
                sum +|= filterEstimate(in, w.cond, rows);
                if (w.then) |t| sum +|= exprCopyBytes(in, t.*, rows);
            }
            break :blk sum;
        },
    };
}

fn exprEstimate(in: AggRowGroup, e: expr_ast.Expr, rows: usize) usize {
    if (e == .col_ref or e == .literal) return 0;
    // Input leaf columns are already counted above (`depth == 1`), so only charge operator outputs (`depth - 1`).
    const ops: usize = @max(1, e.depth() -| 1);
    return rows *| 16 *| ops +| exprCopyBytes(in, e, rows);
}

fn filterEstimate(in: AggRowGroup, f: filter_ast.Filter, rows: usize) usize {
    return switch (f) {
        .expr => |e| exprEstimate(in, e.left.*, rows) +| exprEstimate(in, e.right.*, rows),
        .expr_like => |m| exprEstimate(in, m.expr.*, rows),
        .expr_in => |e| exprEstimate(in, e.expr.*, rows),
        .expr_null_check => |m| exprEstimate(in, m.expr.*, rows),
        .and_filter, .or_filter => |c| blk: {
            var sum: usize = 0;
            for (c.children) |child| sum +|= filterEstimate(in, child, rows);
            break :blk sum;
        },
        else => 0,
    };
}

/// Bytes decoding `cols` of `in` takes, from its metadata: each leaf's values in its batch lane (a string as a slice
/// plus its page bytes, which the values point into), its levels, and a computed argument's intermediate columns.
/// An estimate, kept on the high side; it decides waiting and staging, not correctness. Saturating: each footer count
/// is bounded (`metadata.max_row_count`), but a wide schema sums many of them.
pub fn decodeEstimate(in: AggRowGroup, cols: []const bool, calls: []const expr_agg.AggCall, grouped: bool) usize {
    return decodeEstimateWithKeys(in, cols, calls, &.{}, grouped);
}

/// Like `decodeEstimate`, also counting computed GROUP BY keys and any expression-based WHERE/FILTER predicates.
pub fn decodeEstimateWithKeys(
    in: AggRowGroup,
    cols: []const bool,
    calls: []const expr_agg.AggCall,
    keys: []const expr_ast.Expr,
    grouped: bool,
) usize {
    const rows: usize = @intCast(@max(0, in.rg.num_rows));
    var total: usize = rows / 8 + 64; // selection
    for (cols, 0..) |needed, ci| {
        if (!needed) continue;
        const cm = in.rg.columnMeta(ci) orelse continue;
        const n: usize = @intCast(@max(0, cm.num_values));
        const levels = in.meta.storedLevels(cm.path_in_schema.items);
        const se = in.meta.settledSchema(cm.path_in_schema.items);
        const decimal = if (se) |e| decimal_mod.exactKind(&e) != null else false;
        const lane: usize = switch (cm.type) {
            .BOOLEAN => 1,
            .INT32 => if (decimal) 12 else 8, // a decimal's f64 view beside its integers; unsigned widens to 8
            .FLOAT, .DOUBLE, .INT96 => 8,
            .INT64 => if (decimal) 16 else 8,
            .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => 24, // slice, or a decimal's f64 view and i128
        };
        total +|= n *| lane;
        // A chunk of another type is decoded beside the settled lane it converts to.
        if (in.meta.widened(cm.path_in_schema.items)) |w| if (w.converts()) {
            total +|= n *| 24;
        };
        if (cm.type == .BYTE_ARRAY or cm.type == .FIXED_LEN_BYTE_ARRAY) {
            total +|= @intCast(@max(0, cm.total_uncompressed_size));
        }
        if (levels.max_def > 0) total +|= n *| 4;
        if (levels.max_rep > 0) total +|= n *| 4;
    }
    // Computed expressions materialize a 16-byte lane per operator plus copied string buffers for allocating ops.
    for (calls) |c| {
        if (c.arg) |a| total +|= exprEstimate(in, a, rows);
        if (c.where) |w| total +|= filterEstimate(in, w, rows);
    }
    for (keys) |k| total +|= exprEstimate(in, k, rows);
    return total +| if (grouped) rows *| 4 else 0;
}

test "a decode budget's waiting worker sleeps until a release makes room, then holds its bytes" {
    var budget: DecodeBudget = .{ .limit = 100 };
    try budget.acquire(80);
    const Waiter = struct {
        fn run(b: *DecodeBudget, got: *std.atomic.Value(bool)) void {
            b.acquire(50) catch return;
            got.store(true, .release);
        }
    };
    var got: std.atomic.Value(bool) = .init(false);
    const t = try std.Thread.spawn(.{}, Waiter.run, .{ &budget, &got });
    for (0..10) |_| {
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
        try std.testing.expect(!got.load(.acquire));
    }
    budget.release(80);
    t.join();
    try std.testing.expect(got.load(.acquire));
    try std.testing.expectEqual(@as(usize, 50), budget.used.load(.monotonic));
    try std.testing.expectError(error.RowGroupTooLarge, budget.acquire(101));
    budget.release(50);
}

test "decodeEstimateWithKeys counts computed GROUP BY keys and copied string bytes without raising plain columns" {
    const schema_mod = @import("../schema.zig");
    var path_buf = [_][]const u8{"s"};
    var path_list: std.ArrayList([]const u8) = .initBuffer(&path_buf);
    path_list.items.len = 1;
    const col_meta: schema_mod.ColumnMetaData = .{
        .type = .BYTE_ARRAY,
        .encodings = .empty,
        .path_in_schema = path_list,
        .codec = .UNCOMPRESSED,
        .num_values = 100_000,
        .total_uncompressed_size = 4 << 20,
        .total_compressed_size = 4 << 20,
        .data_page_offset = 0,
        .index_page_offset = null,
        .dictionary_page_offset = null,
    };
    var cols_buf = [_]schema_mod.ColumnChunk{.{ .file_path = null, .file_offset = 0, .meta_data = col_meta }};
    var cols_list: std.ArrayList(schema_mod.ColumnChunk) = .initBuffer(&cols_buf);
    cols_list.items.len = 1;
    var rg: schema_mod.RowGroup = .{
        .columns = cols_list,
        .total_byte_size = 4 << 20,
        .num_rows = 100_000,
    };
    var meta: schema_mod.FileMetaData = .{
        .version = 1,
        .schema = .empty,
        .num_rows = 100_000,
        .created_by = null,
        .row_groups = .empty,
    };
    const read = [_]bool{true};
    const in: AggRowGroup = .{
        .src = .{ .bytes = &.{}, .byte_origin = 0 },
        .rg = &rg,
        .meta = &meta,
        .read = &read,
        .consumed = &read,
        .filter = null,
    };
    var col_expr: expr_ast.Expr = .{ .col_ref = .{
        .col_idx = 0,
        .physical_type = .BYTE_ARRAY,
        .expr_type = .str,
    } };
    var start_lit: expr_ast.Expr = .{ .literal = .{ .i64 = 1 } };
    var len_lit: expr_ast.Expr = .{ .literal = .{ .i64 = 20 } };
    var sub_args = [_]*expr_ast.Expr{ &col_expr, &start_lit, &len_lit };
    const sub_expr: expr_ast.Expr = .{ .call = .{
        .func = .substring,
        .args = &sub_args,
        .result_type = .str,
        .depth = 2,
    } };
    var up_args = [_]*expr_ast.Expr{&col_expr};
    const up_expr: expr_ast.Expr = .{ .call = .{
        .func = .upper,
        .args = &up_args,
        .result_type = .str,
        .depth = 2,
    } };

    const plain = decodeEstimate(in, &read, &.{}, true);
    try std.testing.expectEqual(plain, decodeEstimateWithKeys(in, &read, &.{}, &.{col_expr}, true));
    const sub_est = decodeEstimateWithKeys(in, &read, &.{}, &.{sub_expr}, true);
    try std.testing.expectEqual(plain + 100_000 * 16, sub_est);
    const up_est = decodeEstimateWithKeys(in, &read, &.{}, &.{up_expr}, true);
    try std.testing.expectEqual(sub_est + (8 << 20), up_est);

    // Computed copying string in an aggregate argument and per-agg FILTER gets the same copy reservation.
    const agg_call: expr_agg.AggCall = .{ .func = .min, .arg = up_expr, .where = null, .alias = "m", .result = .bytes };
    try std.testing.expectEqual(up_est, decodeEstimateWithKeys(in, &read, &.{agg_call}, &.{}, true));
    var rhs_lit: expr_ast.Expr = .{ .literal = .{ .str = "X" } };
    var up_copy = up_expr;
    const filt_call: expr_agg.AggCall = .{
        .func = .count,
        .arg = null,
        .where = .{ .expr = .{ .op = .Eq, .left = &up_copy, .right = &rhs_lit } },
        .alias = "c",
        .result = .i64,
    };
    try std.testing.expectEqual(up_est, decodeEstimateWithKeys(in, &read, &.{filt_call}, &.{}, true));
}
