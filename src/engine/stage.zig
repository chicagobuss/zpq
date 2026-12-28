//! A step written as two plain structs, `Shared` and `Shared.Worker`, made into the `RunningStep` the driver runs.
//!
//!     Shared.workers: []Worker     one state per worker
//!     Shared.deinit(s) void
//!     Shared.seal(s) !Outcome      only in a keeper: once, after every worker has drained
//!     Worker.tile(w, Tile) !Reply
//!     Worker.counted(w, Counted) !Reply              only if a read may count for it
//!     Worker.knows(w, Values) !bool                  the same, and only if it can say that some change nothing
//!     Worker.frame(w, Frame) !Reply                  only if the step takes undecoded chunks
//!     Worker.lookup(w) Lookup                        only a probe that a reader can ask in its place
//!     Worker.more(w) !Reply                          only if it ever answers `more`
//!     Worker.endSegment(w, segment, ?Rest) !Reply    if there is something to do then
//!     Worker.drain(w) !Drained                       the same, only in a keeper
//!
//! `Reply` is `stage.Reply(Shared)`. A step that isn't a keeper can't say `enough` or `last` with it, and one
//! that has no `more` can't say `more`: that doesn't compile.

const c = @import("contract.zig");

/// What the functions of a step's workers return: a `contract.Reply` without what such a step may not say.
pub fn Reply(comptime Shared: type) type {
    return struct {
        /// Only a keeper has seen every row before this one.
        enough: ?Segment = null,
        last: ?Segment = null,
        output: ?c.Offer = null,
        flow: Flow = .next,

        const Segment = if (@hasDecl(Shared, "seal")) u64 else noreturn;
        pub const Flow = union(enum) {
            next,
            more: if (@hasDecl(Shared.Worker, "more")) void else noreturn,
            not_proven: c.Reason,
        };

        fn any(r: @This()) c.Reply {
            return .{
                .enough = if (r.enough) |segment| segment else null,
                .last = if (r.last) |segment| segment else null,
                .output = r.output,
                .flow = switch (r.flow) {
                    .next => .next,
                    .more => .more,
                    .not_proven => |reason| .{ .not_proven = reason },
                },
            };
        }
    };
}

pub fn running(comptime Shared: type, shared: *Shared) c.RunningStep {
    const Of = struct {
        fn of(ctx: *anyopaque) *Shared {
            return @ptrCast(@alignCast(ctx));
        }
        fn worker(ctx: *anyopaque, n: usize) c.StepWorker {
            return workerOf(Shared, &of(ctx).workers[n]);
        }
        fn seal(ctx: *anyopaque) anyerror!c.Outcome {
            return if (@hasDecl(Shared, "seal")) of(ctx).seal() else error.PhaseWithoutKeeper;
        }
        fn deinit(ctx: *anyopaque) void {
            of(ctx).deinit();
        }
        fn expects(ctx: *anyopaque, rows: u64) anyerror!void {
            return of(ctx).expects(rows);
        }
    };
    return .{
        .ctx = shared,
        .worker = Of.worker,
        .seal = Of.seal,
        .deinit = Of.deinit,
        .seen = if (@hasField(Shared, "counted")) shared.counted else &.{},
        .can_run_ahead = @hasDecl(Shared, "can_run_ahead") and Shared.can_run_ahead,
        .expects = if (@hasDecl(Shared, "expects")) Of.expects else null,
    };
}

fn workerOf(comptime Shared: type, worker: *Shared.Worker) c.StepWorker {
    const Worker = Shared.Worker;
    if (@hasDecl(Worker, "drain") and !@hasDecl(Shared, "seal")) @compileError("only a keeper drains");
    const Of = struct {
        fn of(ctx: *anyopaque) *Worker {
            return @ptrCast(@alignCast(ctx));
        }
        fn tile(ctx: *anyopaque, input: c.Tile) anyerror!c.Reply {
            return (try of(ctx).tile(input)).any();
        }
        fn counted(ctx: *anyopaque, input: c.Counted) anyerror!c.Reply {
            return (try of(ctx).counted(input)).any();
        }
        fn knows(ctx: *anyopaque, values: c.Values) anyerror!bool {
            return of(ctx).knows(values);
        }
        fn frame(ctx: *anyopaque, input: c.Frame) anyerror!c.Reply {
            return if (@hasDecl(Worker, "frame")) (try of(ctx).frame(input)).any() else error.UnexpectedFrame;
        }
        fn more(ctx: *anyopaque) anyerror!c.Reply {
            return if (@hasDecl(Worker, "more")) (try of(ctx).more()).any() else unreachable; // it can't have said so
        }
        fn endSegment(ctx: *anyopaque, segment: u64, rest: ?c.Rest) anyerror!c.Reply {
            return if (@hasDecl(Worker, "endSegment")) (try of(ctx).endSegment(segment, rest)).any() else .{};
        }
        fn drain(ctx: *anyopaque) anyerror!c.Drained {
            return if (@hasDecl(Worker, "drain")) of(ctx).drain() else .done;
        }
    };
    return .{
        .ctx = worker,
        .lookup = if (@hasDecl(Worker, "lookup")) worker.lookup() else null,
        .tile = Of.tile,
        .counted = if (@hasDecl(Worker, "counted")) Of.counted else null,
        .knows = if (@hasDecl(Worker, "knows")) Of.knows else null,
        .frame = Of.frame,
        .more = Of.more,
        .endSegment = Of.endSegment,
        .drain = Of.drain,
    };
}
