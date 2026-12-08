const std = @import("std");
const winEnvValue = @import("../core/system.zig").winEnvValue;
const scan = @import("../core/scan.zig");

/// The sketched count cut (`scan.SketchTopK`) runs wherever it is eligible; `ZPQ_SKETCH_TOPK=0` turns it off,
/// `ZPQ_SKETCH_ADMIT` and `ZPQ_SKETCH_BITS` tune it, and `ZPQ_SKETCH_TRACE=1` reports its decisions on stderr.
pub fn sketchFromEnv(env: std.process.Environ) ?scan.SketchTopK {
    if (envDisables(env, "ZPQ_SKETCH_TOPK")) return null;
    var cfg: scan.SketchTopK = .{};
    if (winEnvValue(env, "ZPQ_SKETCH_ADMIT")) |v| cfg.admit_per_row = std.fmt.parseInt(usize, v, 10) catch cfg.admit_per_row;
    if (winEnvValue(env, "ZPQ_SKETCH_BITS")) |v| cfg.cell_bits = std.math.clamp(std.fmt.parseInt(u6, v, 10) catch cfg.cell_bits, 10, 30);
    cfg.trace = winEnvValue(env, "ZPQ_SKETCH_TRACE") != null;
    cfg.census = !envDisables(env, "ZPQ_SKETCH_CENSUS");
    return cfg;
}

/// What a query reads of its environment, once (`scan.Tuning`).
pub fn tuningFromEnv(env: std.process.Environ) scan.Tuning {
    return .{
        .join_trace = winEnvValue(env, "ZPQ_JOIN_TRACE") != null,
        .cd_repeat = !envDisables(env, "ZPQ_CD_REPEAT"),
        .cd_smt = envFlag(env, "ZPQ_CD_SMT"),
        .cd_trace = envFlag(env, "ZPQ_CD_TRACE"),
        .tree_plans = envDisables(env, "ZPQ_EXPR_PROGRAM_PLANS"),
    };
}

/// Whether `name` is set to "0" in `env`.
pub fn envFlag(env: std.process.Environ, name: []const u8) bool {
    const value = winEnvValue(env, name) orelse return false;
    return std.mem.eql(u8, value, "1");
}

pub fn envDisables(env: std.process.Environ, name: []const u8) bool {
    const v = winEnvValue(env, name) orelse return false;
    return std.mem.eql(u8, v, "0");
}

test "a query's tuning comes from the environment it is given, not the process's" {
    const none = tuningFromEnv(.empty);
    try std.testing.expect(!none.join_trace and none.cd_repeat and !none.cd_smt and !none.cd_trace and !none.tree_plans);
    const lines = [_:null]?[*:0]const u8{
        "ZPQ_JOIN_TRACE=yes", "ZPQ_CD_REPEAT=0", "ZPQ_CD_SMT=1", "ZPQ_CD_TRACE=1", "ZPQ_EXPR_PROGRAM_PLANS=0",
    };
    const set = tuningFromEnv(.{ .block = .{ .slice = &lines } });
    try std.testing.expect(set.join_trace and !set.cd_repeat and set.cd_smt and set.cd_trace and set.tree_plans);
    // Only an exact "1" switches a flag on, and only "0" the repeat cache or the reference plans.
    const other = [_:null]?[*:0]const u8{ "ZPQ_CD_SMT=0", "ZPQ_CD_REPEAT=1", "ZPQ_EXPR_PROGRAM_PLANS=1" };
    const off = tuningFromEnv(.{ .block = .{ .slice = &other } });
    try std.testing.expect(!off.cd_smt and off.cd_repeat and !off.tree_plans);
}
