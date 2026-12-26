//! Which columns an aggregate query reads, decided from the parsed query and the footers.
//!
//! Two consumers act on the same decisions and must never disagree: the S3 planner in `engine.zig` fetches exactly
//! the chunks a plan names into a compact buffer, and the scan workers in `scan.zig` decode exactly those chunks. Local
//! mmap hands workers the whole file, so a divergence there passes every local run and fails only over the network;
//! hence one policy, here, for both. A chunk the S3 planner leaves out on purpose has its offset poisoned, so a reader
//! that disagrees anyway fails with MissingChunkBytes instead of decoding stray bytes.

const std = @import("std");
const expr_ast = @import("expr/ast.zig");
const expr_agg = @import("expr/agg.zig");
const owner_lane = @import("owner_lanes.zig").Lane;

/// One normalized integer program for every owner finish. Integer AVG already uses exact isum in the canonical
/// accumulator, so SUM/count sharing changes neither its rounding nor its partial order. FLOAT stays canonical.
pub const OwnerProgram = struct {
    pub const Arg = struct { kind: owner_lane, col: expr_ast.ColRef };
    pub const Projection = union(enum) {
        weight,
        lane: usize,
        avg: struct { sum: usize, count: usize },
        distinct,
    };
    args: [4]Arg = undefined,
    len: usize = 0,
    distinct_arg: ?expr_ast.ColRef = null,

    pub fn init(calls: []const expr_agg.AggCall) ?OwnerProgram {
        var p: OwnerProgram = .{};
        for (calls) |call| {
            if (call.where != null or call.offset != 0 or call.state or call.func.extended()) return null;
            if (call.arg == null) {
                if (call.func != .count or call.result != .i64) return null;
                continue;
            }
            const arg = call.arg.?;
            if (arg != .col_ref) return null;
            const col = arg.col_ref;
            if (call.func == .count) {
                if (call.result != .i64 or !p.add(.present_count, col)) return null;
                continue;
            }
            if (col.expr_type != .i64 or (col.physical_type != .INT32 and col.physical_type != .INT64))
                return null;
            if (call.func == .count_distinct) {
                if (call.result != .i64) return null;
                if (p.distinct_arg) |other| if (other.col_idx != col.col_idx) return null;
                p.distinct_arg = col;
                continue;
            }
            // A UINT64 row may already exceed the signed partial lane before any coalescing takes place.
            if (col.unsigned_64) return null;
            switch (call.func) {
                .sum, .min, .max => {
                    if (call.result != .i64) return null;
                    const kind: owner_lane = switch (call.func) {
                        .sum => .sum,
                        .min => .min,
                        .max => .max,
                        else => unreachable,
                    };
                    if (!p.add(kind, col)) return null;
                },
                .avg => if (call.result != .avg_f64 or !p.add(.sum, col) or !p.add(.present_count, col))
                    return null,
                else => unreachable,
            }
        }
        // At most four args: insertion is as stable as the block sort and a fraction of its code.
        std.sort.insertion(Arg, p.args[0..p.len], {}, struct {
            fn less(_: void, a: Arg, b: Arg) bool {
                if (a.kind == b.kind) return a.col.col_idx < b.col.col_idx;
                return @backingInt(a.kind) < @backingInt(b.kind);
            }
        }.less);
        return p;
    }

    fn add(p: *OwnerProgram, kind: owner_lane, col: expr_ast.ColRef) bool {
        if (p.find(kind, col.col_idx) != null) return true;
        if (p.len == p.args.len) return false;
        p.args[p.len] = .{ .kind = kind, .col = col };
        p.len += 1;
        return true;
    }

    fn find(p: OwnerProgram, kind: owner_lane, column: usize) ?usize {
        for (p.args[0..p.len], 0..) |arg, i| if (arg.kind == kind and arg.col.col_idx == column) return i;
        return null;
    }

    pub fn matches(p: OwnerProgram, comptime kinds: []const owner_lane) bool {
        if (p.len != kinds.len) return false;
        inline for (kinds, 0..) |kind, i| if (p.args[i].kind != kind) return false;
        return true;
    }

    pub fn projection(p: OwnerProgram, call: expr_agg.AggCall) ?Projection {
        if (call.arg == null) return if (call.func == .count) .weight else null;
        if (call.arg.? != .col_ref) return null;
        const col = call.arg.?.col_ref.col_idx;
        return switch (call.func) {
            .count => .{ .lane = p.find(.present_count, col) orelse return null },
            .sum => .{ .lane = p.find(.sum, col) orelse return null },
            .min => .{ .lane = p.find(.min, col) orelse return null },
            .max => .{ .lane = p.find(.max, col) orelse return null },
            .avg => .{ .avg = .{
                .sum = p.find(.sum, col) orelse return null,
                .count = p.find(.present_count, col) orelse return null,
            } },
            .count_distinct => if (p.distinct_arg != null and p.distinct_arg.?.col_idx == col) .distinct else null,
            .var_samp, .var_pop, .stddev_samp, .stddev_pop, .approx_count_distinct, .quantile_cont, .string_agg, .arg_max, .arg_min => null,
        };
    }

    pub fn integer(p: OwnerProgram, group: anytype, call: expr_agg.AggCall, distinct: ?u64) !?i128 {
        return switch (p.projection(call) orelse return error.BadAggArg) {
            .weight => @intCast(group.weight),
            .lane => |i| group.integerAt(i),
            .distinct => if (distinct) |n| @as(i128, n) else error.BadAggArg,
            .avg => error.BadAggArg,
        };
    }
};
