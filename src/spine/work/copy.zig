//! Raw copy step (battle query 8): forwards whole kept `Frame`s untouched (zero decoding!)
//! and passes partial `Tile`s through to the output `Sink` unchanged.
//!
//! Matches `contract.Start` at 63ac7236 and `stage.store` at 11d49a2c. Imports only `std`,
//! `../contract.zig`, and `../stage.zig` — never sees Parquet or any file format.
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const Allocator = std.mem.Allocator;

comptime {
    _ = @as(C.Start, start);
}

pub const CopyStore = struct {
    allocator: Allocator,
    workers: []Worker,

    pub const Worker = struct {
        frames_forwarded: u64 = 0,
        tiles_forwarded: u64 = 0,

        pub fn frame(w: *Worker, f: C.Frame) !C.Reply {
            if (f.rows == 0) return .{};
            w.frames_forwarded += 1;
            return .{ .output = .{ .frame = f } };
        }

        pub fn tile(w: *Worker, t: C.Tile) !C.Reply {
            if (t.len == 0) return .{};
            w.tiles_forwarded += 1;
            return .{ .output = .{ .tile = t } };
        }
    };

    pub fn seal(_: *CopyStore) !C.Outcome {
        return .streamed;
    }

    pub fn deinit(self: *CopyStore) void {
        const a = self.allocator;
        a.free(self.workers);
        a.destroy(self);
    }
};

pub fn start(
    step: C.Step,
    _: []const C.Product,
    lease: C.Lease,
    workers: usize,
    _: C.Evaluator,
) anyerror!C.Store {
    if (step.op != .copy) return error.InvalidStepOp;
    if (workers == 0) return error.InvalidWorkers;
    const a = lease.allocator;

    const self = try a.create(CopyStore);
    errdefer a.destroy(self);
    const ws = try a.alloc(CopyStore.Worker, workers);
    @memset(ws, .{});
    self.* = .{ .allocator = a, .workers = ws };
    return stage.store(CopyStore, self);
}

// ---------------------------------------------------------------------------
// Tests: raw Frame passthrough, partial Tile passthrough, empty input, OOM
// ---------------------------------------------------------------------------

const DummyEval = struct {
    fn eval(_: *const anyopaque, _: C.Id, _: C.Tile, _: C.Lease) anyerror!C.Column {
        return error.Unused;
    }
};
const dummy_eval: C.Evaluator = .{ .ctx = &dummy_eval, .evaluate = DummyEval.eval };

fn runCopyScenario(a: Allocator) !void {
    const schema = [_]C.Field{.{ .name = "id", .ty = .int }};
    const step: C.Step = .{ .relation = 0, .inputs = &.{}, .schema = &schema, .op = .copy };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 4096 }, 2, dummy_eval);
    defer st.deinit(st.ctx);

    const w0 = st.worker(st.ctx, 0);
    const raw_bytes = "opaque-compressed-rg-bytes";
    const r0 = try w0.take(w0.ctx, .{ .frame = .{
        .ordinal = 2,
        .rows = 100,
        .format = "parquet/rg-v1",
        .bytes = raw_bytes,
    } });
    try std.testing.expectEqual(@as(u64, 2), r0.output.?.frame.ordinal);
    try std.testing.expectEqualStrings(raw_bytes, r0.output.?.frame.bytes);

    const r_empty_f = try w0.take(w0.ctx, .{ .frame = .{ .ordinal = 3, .rows = 0 } });
    try std.testing.expect(r_empty_f.output == null);
    const r_empty_t = try w0.take(w0.ctx, .{ .tile = .{ .columns = &.{}, .len = 0 } });
    try std.testing.expect(r_empty_t.output == null);

    const vals = [_]i64{ 1, 2, 3 };
    const w1 = st.worker(st.ctx, 1);
    const r1 = try w1.take(w1.ctx, .{ .tile = .{ .columns = &.{.{ .data = .{ .int = &vals } }}, .len = 3, .segment = 1, .first = 10 } });
    try std.testing.expectEqual(@as(usize, 3), r1.output.?.tile.len);
    try std.testing.expectEqual(@as(u64, 1), r1.output.?.tile.segment);
    try std.testing.expectEqual(@as(u64, 10), r1.output.?.tile.first);

    try std.testing.expectEqual(C.Outcome.streamed, try st.seal(st.ctx));
}

test "copy: forwards raw Frames and partial Tiles untouched, and handles OOM" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runCopyScenario, .{});
}
