const expr_ast = @import("../expr/ast.zig");

pub const ColSource = union(enum) {
    key: usize,
    agg: usize,
};

/// A GROUP BY output column, bound once per query: the key or aggregate that fills it and the name it prints under.
/// The JSON and Parquet outputs both take their columns from these.
pub const BoundOutputColumn = struct {
    source: ColSource,
    name: []const u8,
    /// Original expression, reconstructed from retained keys only after the aggregate. The source key is one
    /// retained integer dependency, used for lane classification; names and original projection order stay bound.
    derived: ?expr_ast.Expr = null,
};
