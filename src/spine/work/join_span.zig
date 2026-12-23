//! The keys of a join's other side, if the footers say between which values they lie. Each sets its bit as it comes by,
//! so none is held, and there is nothing left to do once the last row is read.
const std = @import("std");
const C = @import("../contract.zig");
const K = @import("keys.zig");
const R = @import("rows.zig");
const Block = @import("block.zig").Block;
const KeyIndex = @import("key_index.zig").KeyIndex;
const stage = @import("../stage.zig");
const mark = @import("../shapes.zig").mark;
const Scratch = @import("../../core/scratch.zig").Scratch;
const Allocator = std.mem.Allocator;

pub fn start(step: C.Step, _: []const C.Product, lease: C.Lease, workers: usize, evaluator: C.Evaluator) !C.RunningStep {
    const plan = step.op.keys;
    const span = plan.span.?;
    std.debug.assert(plan.keys.len == 1);
    const a = lease.allocator;
    const s = try a.create(Span);
    errdefer a.destroy(s);
    const own = try a.alloc(Span.Worker, workers);
    errdefer a.free(own);
    var set: K.Set = try .init(a, span.lo, span.hi);
    set.clear(.{ .n = 0, .of = 1 });
    s.* = .{
        .a = a,
        .key = plan.keys[0],
        .evaluator = evaluator,
        .bytes = lease.bytes,
        .index = .{ .allocator = a, .wants = .keys, .finder = .{ .set = set } },
        .workers = own,
    };
    for (own) |*w| w.* = .{ .shared = s, .scratch = .of(a, lease.bytes, workers) };
    return stage.running(Span, s);
}

const Span = struct {
    const Reply = stage.Reply(@This());
    a: Allocator,
    key: C.ProgramId,
    evaluator: C.Evaluator,
    bytes: usize,
    index: KeyIndex,
    workers: []Worker,

    pub const Worker = struct {
        shared: *Span,
        /// The key of the last tile.
        scratch: Scratch,
        rows: usize = 0,
        with_key: usize = 0,

        pub fn tile(w: *Worker, input: C.Tile) !Reply {
            const s = w.shared;
            w.scratch.clear();
            const key = try s.evaluator.eval(s.key, input, .{ .allocator = w.scratch.allocator(), .bytes = s.bytes });
            if (R.columnType(key) != .int) return error.KeyTypeMismatch;
            var room: [R.block]u32 = undefined;
            var from: usize = 0;
            while (R.nextBlock(input, &from, &room)) |lanes| {
                const n = lanes.each.len;
                mark(.join_sets_bits, n);
                w.rows += n;
                w.with_key += switch (Block(i64).of(key, lanes)) {
                    inline else => |some| s.index.finder.set.add(some, n, s.workers.len == 1),
                } orelse return error.StatisticsMismatch;
            }
            return .{};
        }
    };

    pub fn seal(s: *Span) !C.Outcome {
        s.index.rows = 0;
        s.index.bounds.rows = 0;
        for (s.workers) |*w| {
            s.index.rows += w.rows;
            s.index.bounds.rows += w.with_key;
            w.scratch.release();
        }
        try s.index.finish(&.{});
        return .{ .sealed = .{ .keys = s.index.sealed() } };
    }

    pub fn deinit(s: *Span) void {
        for (s.workers) |*w| w.scratch.deinit();
        s.index.deinit();
        s.a.free(s.workers);
        s.a.destroy(s);
    }
};
