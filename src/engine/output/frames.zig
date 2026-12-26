//! The step in which the workers turn rows into frames, so that a sink has little left to do. It is the same for every
//! format: what differs is the `Buffer` that takes the rows, and that the sink fills itself where rows come as tiles.
//!
//! A `Buffer` has:
//!
//!     name: []const u8                               what its frames are marked with
//!     Of                                             what it has to know of the answer
//!     width(Of) usize                                how many slots a tile has
//!     init(Allocator, Of) Buffer
//!     deinit(*Buffer) void
//!     rows: u64                                      how many it holds
//!     fill(*Buffer, C.Tile, usize, usize) Filled     takes rows from a lane on, until it has that many bytes
//!     frame(*Buffer) C.Frame                         lends its rows
//!     clear(*Buffer) void                            forgets them and keeps its memory
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const Allocator = std.mem.Allocator;

/// The lane it came to and why it stopped there. A row that can't be taken leaves the rows before it as they are.
pub const Filled = struct { lane: usize, why: enum { end, enough, refused } };

/// Each worker's buffer is lent out once it has `most` bytes, or less if all of them together would take more than a
/// small part of the memory.
pub const small_part = 32;

/// A row that can't be taken ends the frame before it, and the rest of its tile goes on as it came. The sink meets that
/// row in its turn, and fails with the same message as if it had taken them all. A row there is no memory for goes the
/// same way.
pub fn start(comptime Buffer: type, of: Buffer.Of, most: usize, lease: C.Lease, workers: usize) !C.RunningStep {
    const Shared = Step(Buffer);
    const a = lease.allocator;
    const s = try a.create(Shared);
    errdefer a.destroy(s);
    s.* = .{
        .allocator = a,
        .of = of,
        .enough = @min(most, lease.bytes / small_part / workers),
        .workers = try a.alloc(Shared.Worker, workers),
    };
    for (s.workers) |*w| w.* = .{ .shared = s, .buffer = .init(a, of), .rest = .init(a) };
    return stage.running(Shared, s);
}

fn Step(comptime Buffer: type) type {
    return struct {
        allocator: Allocator,
        of: Buffer.Of,
        enough: usize,
        workers: []Worker,

        const Shared = @This();
        const Reply = stage.Reply(Shared);

        pub fn deinit(s: *Shared) void {
            const a = s.allocator;
            for (s.workers) |*w| {
                w.buffer.deinit();
                w.rest.deinit();
            }
            a.free(s.workers);
            a.destroy(s);
        }

        pub const Worker = struct {
            shared: *const Shared,
            buffer: Buffer,
            /// The last frame was made of what is in the buffer, and has been used by now.
            lent: bool = false,
            segment: u64 = 0,
            /// The tile at hand, from `lane` on.
            input: C.Tile = .{ .columns = &.{}, .len = 0 },
            lane: usize = 0,
            /// Whether the rest of the tile is for the sink to take.
            refused: bool = false,
            /// Where the rest says which rows it still has.
            rest: std.heap.ArenaAllocator,

            pub fn tile(w: *Worker, input: C.Tile) !Reply {
                w.input = input;
                w.lane = 0;
                w.segment = input.segment;
                w.refused = input.columns.len != Buffer.width(w.shared.of);
                return w.more();
            }

            pub fn more(w: *Worker) !Reply {
                w.reuse();
                if (!w.refused) {
                    const filled = w.buffer.fill(w.input, w.lane, w.shared.enough);
                    w.lane = filled.lane;
                    switch (filled.why) {
                        .end => return .{},
                        .enough => return w.handOn(.more),
                        .refused => w.refused = true,
                    }
                }
                if (w.buffer.rows > 0) return w.handOn(.more);
                w.refused = false;
                // It may have been the memory that was missing, and what follows needs a little.
                w.buffer.deinit();
                w.buffer = .init(w.shared.allocator, w.shared.of);
                return .{ .output = .{ .tile = try w.remaining() } };
            }

            pub fn endSegment(w: *Worker, _: u64, _: ?C.Rest) !Reply {
                w.reuse();
                return if (w.buffer.rows > 0) w.handOn(.next) else .{};
            }

            fn reuse(w: *Worker) void {
                if (!w.lent) return;
                w.lent = false;
                w.buffer.clear();
            }

            fn handOn(w: *Worker, flow: Reply.Flow) Reply {
                w.lent = true;
                var frame = w.buffer.frame();
                frame.segment = w.segment;
                return .{ .flow = flow, .output = .{ .frame = frame } };
            }

            /// The tile without the rows that are in frames already.
            fn remaining(w: *Worker) !C.Tile {
                var left = w.input;
                w.input = .{ .columns = &.{}, .len = 0 };
                if (w.lane == 0) return left;
                _ = w.rest.reset(.retain_capacity);
                const keep = try w.rest.allocator().alloc(u64, std.math.divCeil(usize, left.len, 64) catch unreachable);
                if (left.keep.len == 0) {
                    @memset(keep, ~@as(u64, 0));
                    const after: u6 = @intCast(left.len % 64);
                    if (after > 0) keep[keep.len - 1] = (@as(u64, 1) << after) - 1;
                } else @memcpy(keep, left.keep);
                @memset(keep[0 .. w.lane / 64], 0);
                keep[w.lane / 64] &= ~@as(u64, 0) << @intCast(w.lane % 64);
                left.keep = keep;
                return left;
            }
        };
    };
}
