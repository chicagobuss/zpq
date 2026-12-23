//! Which file does which kind of step. A new kind of step is one line here.

const c = @import("contract.zig");

pub const start: c.Start = dispatch;

fn dispatch(step: c.Step, products: []const c.Product, lease: c.Lease, workers: usize, evaluator: c.Evaluator) !c.Store {
    const begin: c.Start = switch (step.op) {
        .rows => @import("work/select.zig").start,
        .group => |group| switch (group.loop) {
            .general => @import("work/group.zig").start,
            .candidates => @import("work/candidates.zig").start,
            .coded => return error.UnsupportedStep,
        },
        .build => @import("work/join.zig").startBuild,
        .probe => @import("work/join.zig").startProbe,
        .sort => @import("work/sort.zig").start,
        .window => @import("work/window.zig").start,
        .copy => @import("work/copy.zig").start,
        .limit => @import("work/limit.zig").start,
        .read, .encode => return error.UnsupportedStep,
    };
    return begin(step, products, lease, workers, evaluator);
}
