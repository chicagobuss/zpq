//! For the tests of steps that go on once all rows are in: calls their workers round by round, as the driver does.
const std = @import("std");
const c = @import("../contract.zig");

const One = struct {
    worker: c.StepWorker,
    drained: anyerror!c.Drained = .done,

    fn run(one: *One) void {
        one.drained = one.worker.drain(one.worker.ctx);
    }
};

/// Each worker in a thread of its own, or one after another. There are at most eight.
pub fn seal(step: c.RunningStep, workers: usize, threads: bool) !c.Product {
    var all: [8]One = undefined;
    var again = true;
    while (again) {
        for (all[0..workers], 0..) |*one, n| one.* = .{ .worker = step.worker(step.ctx, n) };
        if (threads) {
            var running: [8]std.Thread = undefined;
            for (running[0..workers], all[0..workers]) |*thread, *one| thread.* = try .spawn(.{}, One.run, .{one});
            for (running[0..workers]) |thread| thread.join();
        } else for (all[0..workers]) |*one| one.run();
        again = false;
        for (all[0..workers]) |one| again = (try one.drained) == .again or again;
    }
    return (try step.seal(step.ctx)).sealed;
}
