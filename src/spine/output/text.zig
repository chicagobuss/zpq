//! What JSONL, JSON and CSV share: a sink that writes rows as text, and a step in which the workers do that before the
//! sink gets them. Both write a row with the same function of the format.
//!
//! A `Format` has:
//!
//!     name: []const u8                             what its frames are marked with
//!     between: []const u8                          before every row but the first
//!     open(w, schema) !void                        before the first row, or at the end if there is none
//!     row(w, schema, tile, lane, ?*Diag) !void     one row
//!     close(w) !void                               after the last
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const Diag = @import("../../core/diag.zig").Diag;
const Allocator = std.mem.Allocator;

const futex_io = std.Io.Threaded.global_single_threaded.io();

/// Writes to any `std.Io.Writer`. What is out can't be taken back, so a second attempt goes on where the first ended.
pub fn Sink(comptime Format: type) type {
    return struct {
        schema: C.Schema,
        writer: *std.Io.Writer,
        diag: ?*Diag,
        opened: bool = false,
        /// Whether a row is out, as part of a tile or of a frame.
        begun: bool = false,

        const Self = @This();

        pub fn init(schema: C.Schema, writer: *std.Io.Writer, diag: ?*Diag) Self {
            return .{ .schema = schema, .writer = writer, .diag = diag };
        }

        pub fn sink(s: *Self) C.Sink {
            return .{ .ctx = s, .mode = .resumable, .encode = encode, .write = write, .commit = commit, .abort = abort };
        }

        fn write(ctx: *anyopaque, offer: C.Offer) anyerror!void {
            const s: *Self = @ptrCast(@alignCast(ctx));
            const w = s.writer;
            switch (offer) {
                .tile => |tile| {
                    if (tile.columns.len != s.schema.len) return error.SchemaMismatch;
                    for (0..tile.len) |lane| if (C.isSet(tile.keep, lane)) {
                        try s.open();
                        if (s.begun) try w.writeAll(Format.between);
                        try Format.row(w, s.schema, tile, lane, s.diag);
                        s.begun = true;
                    };
                },
                .frame => |frame| {
                    if (!std.mem.eql(u8, frame.format, Format.name)) return error.UnexpectedFrame;
                    if (frame.rows == 0) return;
                    try s.open();
                    try w.writeAll(if (s.begun) frame.bytes else frame.bytes[Format.between.len..]);
                    s.begun = true;
                },
            }
        }

        fn open(s: *Self) !void {
            if (s.opened) return;
            try Format.open(s.writer, s.schema);
            s.opened = true;
        }

        fn commit(ctx: *anyopaque) anyerror!void {
            const s: *Self = @ptrCast(@alignCast(ctx));
            try s.open();
            try Format.close(s.writer);
            try s.writer.flush();
        }

        fn abort(_: *anyopaque) void {}

        fn encode(ctx: *const anyopaque, lease: C.Lease, workers: usize) anyerror!C.RunningStep {
            const s: *const Self = @ptrCast(@alignCast(ctx));
            return Rows(Format).start(s.schema, lease, workers);
        }
    };
}

/// A sink on the process's standard output. Call `open` in place, since the sink points to the buffer.
pub fn Stdout(comptime Format: type) type {
    return struct {
        buffer: [4096]u8 = undefined,
        file: std.Io.File.Writer = undefined,
        inner: Sink(Format) = undefined,

        pub fn open(s: *@This(), schema: C.Schema, diag: ?*Diag) C.Sink {
            s.file = std.Io.File.stdout().writer(futex_io, &s.buffer);
            s.inner = .init(schema, &s.file.interface, diag);
            return s.inner.sink();
        }
    };
}

/// A frame is handed on once it has this much text, or less if all workers together would take more than a small part
/// of the memory.
const enough_text = 64 << 10;
const small_part = 32;

/// Each worker writes its rows into a buffer of its own and lends it out as a frame.
///
/// A row that can't be written ends the frame before it, and the rest of its tile goes on as it came. The sink meets
/// that row in its turn, and fails with the same rows before it and the same message as if it had written them all. A
/// row there is no memory for goes the same way.
fn Rows(comptime Format: type) type {
    return struct {
        allocator: Allocator,
        enough: usize,
        workers: []Worker,

        const Shared = @This();
        const Reply = stage.Reply(Shared);

        fn start(schema: C.Schema, lease: C.Lease, workers: usize) !C.RunningStep {
            const a = lease.allocator;
            const s = try a.create(Shared);
            errdefer a.destroy(s);
            s.* = .{
                .allocator = a,
                .enough = @min(enough_text, lease.bytes / small_part / workers),
                .workers = try a.alloc(Worker, workers),
            };
            for (s.workers) |*w| w.* = .{ .shared = s, .schema = schema, .text = .init(a), .rest = .init(a) };
            return stage.running(Shared, s);
        }

        pub fn deinit(s: *Shared) void {
            const a = s.allocator;
            for (s.workers) |*w| {
                w.text.deinit();
                w.rest.deinit();
            }
            a.free(s.workers);
            a.destroy(s);
        }

        pub const Worker = struct {
            shared: *const Shared,
            schema: C.Schema,
            text: std.Io.Writer.Allocating,
            rows: u64 = 0,
            /// The last frame was made of this text, and has been used by now.
            lent: bool = false,
            segment: u64 = 0,
            /// The tile at hand, from `lane` on.
            input: C.Tile = .{ .columns = &.{}, .len = 0 },
            lane: usize = 0,
            /// Whether the rest of the tile is for the sink to write.
            refused: bool = false,
            /// Where the rest says which rows it still has.
            rest: std.heap.ArenaAllocator,

            pub fn tile(w: *Worker, input: C.Tile) !Reply {
                w.input = input;
                w.lane = 0;
                w.segment = input.segment;
                w.refused = input.columns.len != w.schema.len;
                return w.more();
            }

            pub fn more(w: *Worker) !Reply {
                w.reuse();
                while (!w.refused and w.lane < w.input.len) : (w.lane += 1) {
                    if (!C.isSet(w.input.keep, w.lane)) continue;
                    if (w.rows > 0 and w.text.written().len >= w.shared.enough) return w.handOn(.more);
                    const whole = w.text.written().len;
                    w.write(w.lane) catch {
                        w.text.shrinkRetainingCapacity(whole);
                        w.refused = true;
                        break;
                    };
                    w.rows += 1;
                }
                if (!w.refused) return .{};
                if (w.rows > 0) return w.handOn(.more);
                w.refused = false;
                // It may have been the memory that was missing, and what follows needs a little.
                w.text.deinit();
                w.text = .init(w.shared.allocator);
                return .{ .output = .{ .tile = try w.remaining() } };
            }

            pub fn endSegment(w: *Worker, _: u64, _: ?C.Rest) !Reply {
                w.reuse();
                return if (w.rows > 0) w.handOn(.next) else .{};
            }

            fn write(w: *Worker, lane: usize) !void {
                try w.text.writer.writeAll(Format.between);
                try Format.row(&w.text.writer, w.schema, w.input, lane, null);
            }

            fn reuse(w: *Worker) void {
                if (!w.lent) return;
                w.lent = false;
                w.text.clearRetainingCapacity();
                w.rows = 0;
            }

            fn handOn(w: *Worker, flow: Reply.Flow) Reply {
                w.lent = true;
                return .{ .flow = flow, .output = .{ .frame = .{
                    .segment = w.segment,
                    .rows = w.rows,
                    .format = Format.name,
                    .bytes = w.text.written(),
                    .retain = retain,
                } } };
            }

            /// The tile without the rows that are already text.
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

fn retain(frame: C.Frame, a: Allocator) !C.Frame {
    var own = frame;
    own.bytes = try a.dupe(u8, frame.bytes);
    return own;
}
