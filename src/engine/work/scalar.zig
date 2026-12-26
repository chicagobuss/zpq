//! Seals one nullable cell from a single-column scalar subquery relation.
//!
//! Zero active rows yield `.null_`. One active row yields its value (with `.bytes`
//! duplicated onto the attempt lease). More than one active row returns
//! `error.SubqueryRows` from `seal` — never from `tile`, so upstream execution
//! errors on earlier segments or the subquery itself always complete first.

const std = @import("std");
const c = @import("../contract.zig");
const stage = @import("../stage.zig");
const rows = @import("rows.zig");

comptime {
    _ = @as(c.Start, start);
}

pub const Scalar = struct {
    const Reply = stage.Reply(@This());
    pub const can_run_ahead = true;

    lease: c.Lease,
    workers: []Worker,
    owned: c.ScalarValue = .null_,

    pub const Worker = struct {
        parent: *Scalar,
        seen: u8 = 0,
        value: c.ScalarValue = .null_,

        pub fn tile(w: *Worker, input: c.Tile) !Reply {
            std.debug.assert(input.columns.len == 1);
            if (w.seen >= 2) return .{};
            const s = w.parent;
            for (0..input.len) |lane| {
                if (!c.isSet(input.keep, lane)) continue;
                if (w.seen == 0) {
                    const val: c.ScalarValue = if (rows.value(input.columns[0], lane)) |v| switch (v) {
                        .boolean => |b| .{ .boolean = b },
                        .int => |i| .{ .int = i },
                        .wide => |wi| .{ .wide = wi },
                        .double => |d| .{ .double = d },
                        .bytes => |b| .{ .bytes = try s.lease.allocator.dupe(u8, b) },
                    } else .null_;
                    w.value = val;
                    w.seen = 1;
                } else {
                    if (w.value == .bytes) s.lease.allocator.free(w.value.bytes);
                    w.value = .null_;
                    w.seen = 2;
                    break;
                }
            }
            return .{};
        }
    };

    pub fn seal(s: *Scalar) !c.Outcome {
        var total: usize = 0;
        var chosen: c.ScalarValue = .null_;
        for (s.workers) |*w| {
            if (w.seen == 1 and total == 0) {
                chosen = w.value;
                w.value = .null_;
            } else if (w.value == .bytes) {
                s.lease.allocator.free(w.value.bytes);
                w.value = .null_;
            }
            total +|= w.seen;
        }
        if (total > 1) {
            if (chosen == .bytes) s.lease.allocator.free(chosen.bytes);
            return error.SubqueryRows;
        }
        s.owned = chosen;
        return .{ .sealed = .{ .scalar = s.owned } };
    }

    pub fn deinit(s: *Scalar) void {
        const a = s.lease.allocator;
        for (s.workers) |*w| {
            if (w.value == .bytes) a.free(w.value.bytes);
            w.value = .null_;
        }
        if (s.owned == .bytes) {
            a.free(s.owned.bytes);
            s.owned = .null_;
        }
        a.free(s.workers);
        a.destroy(s);
    }
};

pub fn start(
    step: c.Step,
    _: []const c.Product,
    lease: c.Lease,
    workers: usize,
    _: c.Evaluator,
) anyerror!c.RunningStep {
    if (step.op != .scalar) return error.InvalidStepOp;
    if (workers == 0) return error.InvalidWorkers;
    const a = lease.allocator;
    const s = try a.create(Scalar);
    errdefer a.destroy(s);
    const ws = try a.alloc(Scalar.Worker, workers);
    for (ws) |*w| w.* = .{ .parent = s };
    s.* = .{ .lease = lease, .workers = ws };
    return stage.running(Scalar, s);
}
