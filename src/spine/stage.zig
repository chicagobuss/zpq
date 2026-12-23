//! A step written as two plain structs, `Shared` and `Shared.Worker`, made into the `Store` the driver runs.
//!
//!     Shared.workers: []Worker     one state per worker
//!     Shared.seal(s) !Outcome      once, after every worker has drained
//!     Shared.deinit(s) void
//!     Worker.tile(w, Tile) !Reply  and Worker.frame(w, Frame) !Reply for a step that takes undecoded chunks, or
//!                                  Worker.summary(w, Summary) !Reply for one that takes counts in place of rows
//!     Worker.more(w) !Reply        needed only by a step that answers `more`
//!     Worker.end(w, segment) !Reply, Worker.drain(w) !Reply    when there is something to do then

const std = @import("std");
const c = @import("contract.zig");

pub fn store(comptime Shared: type, shared: *Shared) c.Store {
    const Of = struct {
        fn of(ctx: *anyopaque) *Shared {
            return @ptrCast(@alignCast(ctx));
        }
        fn worker(ctx: *anyopaque, n: usize) c.Worker {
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

fn workerOf(comptime Worker: type, worker: *Worker) c.Worker {
    const Of = struct {
        fn of(ctx: *anyopaque) *Worker {
            return @ptrCast(@alignCast(ctx));
        }
        fn take(ctx: *anyopaque, offer: c.Offer) anyerror!c.Reply {
            switch (offer) {
                .tile => |tile| if (@hasDecl(Worker, "tile")) return of(ctx).tile(tile),
                .frame => |frame| if (@hasDecl(Worker, "frame")) return of(ctx).frame(frame),
                .summary => |summary| if (@hasDecl(Worker, "summary")) return of(ctx).summary(summary),
            }
            return error.UnexpectedOffer;
        }
        fn more(ctx: *anyopaque) anyerror!c.Reply {
            return if (@hasDecl(Worker, "more")) of(ctx).more() else error.NothingMore;
        }
        fn end(ctx: *anyopaque, segment: u64) anyerror!c.Reply {
            return if (@hasDecl(Worker, "end")) of(ctx).end(segment) else .{};
        }
        fn drain(ctx: *anyopaque) anyerror!c.Reply {
            return if (@hasDecl(Worker, "drain")) of(ctx).drain() else .{};
        }
    };
    return .{ .ctx = worker, .take = Of.take, .resumeWork = Of.more, .endBlock = Of.end, .drain = Of.drain };
}
