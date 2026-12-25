//! The keys of a join's other side, if the footers say between which values they lie. Each sets its bit as it comes by,
//! so none is held. Several workers do that in words of their own if there is room for these, and once the last row is
//! read each puts a share of them together.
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
    errdefer set.deinit(a);
    try set.giveOwn(a, workers, @min(most_own, lease.bytes / 16));
    set.clear(.{ .n = 0, .of = 1 });
    s.* = .{
        .a = a,
        .key = plan.keys[0],
        .evaluator = evaluator,
        .bytes = lease.bytes,
        .index = .{ .allocator = a, .wants = .keys, .finder = .{ .set = set } },
        .workers = own,
    };
    for (own, 0..) |*w, n| {
        const mine, const alone = s.index.finder.set.of(.{ .n = n, .of = workers });
        w.* = .{ .shared = s, .n = n, .set = mine, .alone = alone, .scratch = .of(a, lease.bytes, workers) };
    }
    return stage.running(Span, s);
}

/// So many bytes at most for the words of all workers. How many rows will come nobody knows here.
const most_own = 32 << 20;

const Span = struct {
    const Reply = stage.Reply(@This());
    a: Allocator,
    key: C.ProgramId,
    evaluator: C.Evaluator,
    bytes: usize,
    index: KeyIndex,
    workers: []Worker,
    merged: std.atomic.Value(bool) = .init(false),

    pub const Worker = struct {
        shared: *Span,
        n: usize,
        /// Where it sets its bits, and whether nobody else does so there.
        set: K.Set,
        alone: bool,
        /// The key of the last tile.
        scratch: Scratch,
        rows: usize = 0,
        with_key: usize = 0,

        pub fn tile(w: *Worker, input: C.Tile) !Reply {
            const s = w.shared;
            w.scratch.clear();
            const key = try s.evaluator.eval(s.key, input, .{ .allocator = w.scratch.allocator(), .bytes = s.bytes });
            if (R.columnType(key) != .int) return error.KeyTypeMismatch;
            if (w.rows == 0 and w.isApart()) @memset(w.set.words, 0);
            var room: [R.block]u32 = undefined;
            var from: usize = 0;
            while (R.nextBlock(input, &from, &room)) |lanes| {
                const n = lanes.each.len;
                mark(.join_sets_bits, n);
                w.rows += n;
                w.with_key += switch (Block(i64).of(key, lanes)) {
                    inline else => |some| w.set.add(some, n, w.alone),
                } orelse return error.StatisticsMismatch;
            }
            return .{};
        }

        /// All rows are in.
        pub fn drain(w: *Worker) !C.Drained {
            w.shared.merge(.{ .n = w.n, .of = w.shared.workers.len });
            return .done;
        }

        /// Whether its words are its own. They hold nothing before its first row.
        fn isApart(w: *const Worker) bool {
            return w.set.words.ptr != w.shared.index.finder.set.words.ptr;
        }
    };

    /// A worker's share of the words, from all workers that had rows.
    fn merge(s: *Span, share: K.Share) void {
        const set = &s.index.finder.set;
        const from, const to = share.part(set.words.len);
        for (s.workers) |*w| if (w.rows > 0 and w.isApart()) set.addAll(w.set.words[from..to], from);
        s.merged.store(true, .monotonic);
    }

    pub fn seal(s: *Span) !C.Outcome {
        if (!s.merged.load(.monotonic)) s.merge(.{ .n = 0, .of = 1 });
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
