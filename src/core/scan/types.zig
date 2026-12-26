const schema = @import("../schema.zig");
const expr_agg = @import("../expr/agg.zig");
const expr_ast = @import("../expr/ast.zig");
pub const BorrowedSpan = struct {
    lo: usize,
    hi: usize,

    pub fn contains(spans: []const BorrowedSpan, value: []const u8) bool {
        const at = @intFromPtr(value.ptr);
        var lo: usize = 0;
        var hi = spans.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            if (spans[mid].lo <= at) lo = mid + 1 else hi = mid;
        }
        return lo > 0 and at < spans[lo - 1].hi and value.len <= spans[lo - 1].hi - at;
    }
};

/// What one GROUP BY result column holds. `nullable` is false only for counts, matching the 1-row output.
pub const GroupColType = struct {
    lane: enum { i64, f64, string, avg, dec, avg_dec },
    /// The DECIMAL type of a `dec` column, or of an `avg_dec` mean.
    dec: ?expr_ast.Dec = null,
    nullable: bool,
    /// The column whose values pass through unchanged (a bare key, min/max of a column), to type the output by.
    source: ?schema.SchemaElement = null,

    /// The SQL integer type an aggregate call's `i64` column has: COUNT is BIGINT, SUM HUGEINT, MIN and MAX of a bare
    /// column that column's own type (`source`). Null for any other: the min or max of an expression has a type zpq
    /// does not resolve. Kept apart from `GroupColType` so every scan strategy reports one type for a column.
    pub fn intType(call: expr_agg.AggCall, source: ?schema.SchemaElement) ?expr_ast.IntType {
        if (call.result != .i64) return null;
        return switch (call.func) {
            .count, .count_distinct, .approx_count_distinct => .i64,
            .sum => .i128,
            .min, .max, .arg_max, .arg_min => if (source) |elem| expr_ast.IntType.ofElement(elem) else null,
            else => null,
        };
    }
};

pub const BoundOutputColumn = @import("contracts.zig").BoundOutputColumn;

/// Zig's 16 MiB default makes worker creation expensive for short scans. Safe to shrink: these workers decode, and
/// every nesting path here is bounded.
pub const WORKER_STACK_SIZE: usize = 1 << 20;

/// Rows a build task claims at a time.
pub const row_block = 4096;
