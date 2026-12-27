//! Which file does which kind of step. A new kind of step is one line here.

const c = @import("contract.zig");

pub const start: c.Start = dispatch;

fn dispatch(step: c.Step, products: []const c.Product, lease: c.Lease, workers: usize, evaluator: c.Evaluator) !c.RunningStep {
    const begin: c.Start = switch (step.op) {
        .rows => @import("work/select.zig").start,
        .group => |group| switch (group.loop) {
            .general, .coded => @import("work/group.zig").start,
            .candidates => @import("work/candidates.zig").start,
            .first => @import("work/first.zig").start,
        },
        .regroup => @import("work/group.zig").startAgain,
        .keys => |keys| if (keys.span != null) @import("work/join_span.zig").start else @import("work/join.zig").startBuild,
        .cells => @import("work/cells.zig").start,
        .build => @import("work/join.zig").startBuild,
        .probe => |probe| switch (probe.does) {
            .keep => @import("work/join_keep.zig").start,
            .keep_if, .pair => @import("work/join.zig").startProbe,
        },
        .marks => @import("work/join_marks.zig").start,
        .sort => |sort| if (sort.inPlace()) @import("work/full_sort.zig").start else @import("work/top_n.zig").start,
        .window => @import("work/window.zig").start,
        .limit => @import("work/limit.zig").start,
        .scalar => @import("work/scalar.zig").start,
        .read => return error.UnsupportedStep,
    };
    return begin(step, products, lease, workers, evaluator);
}
