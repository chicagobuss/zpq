//! A step written as two plain structs, `Shared` and `Shared.Worker`, made into the `RunningStep` the driver runs.
//!
//!     Shared.workers: []Worker     one state per worker
//!     Shared.seal(s) !Outcome      once, after every worker has drained
//!     Shared.deinit(s) void
//!     Worker.tile(w, Tile) !Reply
//!     Worker.frame(w, Frame) !Reply           only if the step takes undecoded chunks
//!     Worker.more(w) !Reply                   only if it ever answers `more`
//!     Worker.endSegment(w, segment, ?Rest) !Reply    if there is something to do then
//!     Worker.drain(w) !Reply                  the same

const std = @import("std");
const c = @import("contract.zig");

pub fn running(comptime Shared: type, shared: *Shared) c.RunningStep {
    const Of = struct {
        fn of(ctx: *anyopaque) *Shared {
            return @ptrCast(@alignCast(ctx));
        }
        fn worker(ctx: *anyopaque, n: usize) c.StepWorker {
            return workerOf(Shared.Worker, &of(ctx).workers[n]);
        }
        fn seal(ctx: *anyopaque) anyerror!c.Outcome {
            return of(ctx).seal();
        }
        fn deinit(ctx: *anyopaque) void {
            of(ctx).deinit();
        }
    };
    return .{ .ctx = shared, .worker = Of.worker, .seal = Of.seal, .deinit = Of.deinit };
}

fn workerOf(comptime Worker: type, worker: *Worker) c.StepWorker {
    const Of = struct {
        fn of(ctx: *anyopaque) *Worker {
            return @ptrCast(@alignCast(ctx));
        }
        fn tile(ctx: *anyopaque, input: c.Tile) anyerror!c.Reply {
            return of(ctx).tile(input);
        }
        fn frame(ctx: *anyopaque, input: c.Frame) anyerror!c.Reply {
            return if (@hasDecl(Worker, "frame")) of(ctx).frame(input) else error.UnexpectedFrame;
        }
        fn more(ctx: *anyopaque) anyerror!c.Reply {
            return if (@hasDecl(Worker, "more")) of(ctx).more() else error.NothingMore;
        }
        fn endSegment(ctx: *anyopaque, segment: u64, rest: ?c.Rest) anyerror!c.Reply {
            return if (@hasDecl(Worker, "endSegment")) of(ctx).endSegment(segment, rest) else .{};
        }
        fn drain(ctx: *anyopaque) anyerror!c.Reply {
            return if (@hasDecl(Worker, "drain")) of(ctx).drain() else .{};
        }
    };
    return .{
        .ctx = worker,
        .tile = Of.tile,
        .frame = Of.frame,
        .more = Of.more,
        .endSegment = Of.endSegment,
        .drain = Of.drain,
    };
}
