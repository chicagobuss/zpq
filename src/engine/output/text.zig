//! What JSONL, JSON and CSV share: a sink that writes rows as text, and a step in which the workers do that before the
//! sink gets them. Both write a row with the same function of the format.
//!
//! A `Format` has:
//!
//!     name: []const u8                             what its frames are marked with
//!     between: []const u8                          before every row but the first
//!     open(w, schema, shape) !void                 before the first row, or at the end if there is none
//!     row(w, schema, shape, tile, lane, ?*Diag) !void
//!                                                  one row
//!     close(w) !void                               after the last
const std = @import("std");
const C = @import("../contract.zig");
const frames = @import("frames.zig");
const recheck = @import("recheck.zig");
const Diag = @import("../../core/diag.zig").Diag;
const Allocator = std.mem.Allocator;

/// Takes back all that was written, where that can be done: in a buffer, or a file nobody has seen yet.
pub const Restart = struct { ctx: *anyopaque, run: *const fn (*anyopaque) anyerror!void };

/// Writes to any `std.Io.Writer`. A second attempt goes on where the first ended, or from the first row with `restart`
/// or `rechecked`.
pub fn Sink(comptime Format: type) type {
    return struct {
        schema: C.Schema,
        shape: ?[]const C.Bound.Shape = null,
        writer: *std.Io.Writer,
        diag: ?*Diag,
        restart: ?Restart = null,
        /// It writes to `writer`. For sources that nobody can tell from others: see `.rechecked` in the contract.
        rechecked: ?*recheck.Writer = null,
        opened: bool = false,
        /// Whether a row is out, as part of a tile or of a frame.
        begun: bool = false,

        const Self = @This();

        pub fn init(schema: C.Schema, writer: *std.Io.Writer, diag: ?*Diag) Self {
            return initShape(schema, null, writer, diag);
        }

        pub fn initShape(schema: C.Schema, shape: ?[]const C.Bound.Shape, writer: *std.Io.Writer, diag: ?*Diag) Self {
            return .{ .schema = schema, .shape = shape, .writer = writer, .diag = diag };
        }

        pub fn sink(s: *Self) C.Sink {
            return .{
                .ctx = s,
                .mode = if (s.restart != null) .staged else if (s.rechecked != null) .rechecked else .resumable,
                .begin = if (s.restart != null or s.rechecked != null) begin else null,
                .encode = encode,
                .write = write,
                .commit = commit,
                .abort = abort,
            };
        }

        fn begin(ctx: *anyopaque, _: C.Lease) anyerror!void {
            const s: *Self = @ptrCast(@alignCast(ctx));
            if (s.restart) |restart| try restart.run(restart.ctx) else s.rechecked.?.begin();
            s.opened = false;
            s.begun = false;
        }

        fn to(s: *const Self) *std.Io.Writer {
            return if (s.rechecked) |one| &one.interface else s.writer;
        }

        fn why(s: *const Self, err: anyerror) anyerror {
            const changed = if (s.rechecked) |one| one.changed else false;
            return if (changed) error.SourceChanged else err;
        }

        fn write(ctx: *anyopaque, offer: C.Offer) anyerror!void {
            const s: *Self = @ptrCast(@alignCast(ctx));
            s.put(offer) catch |err| {
                // The rows before the one that failed go out, as they do without `rechecked`.
                if (err != error.WriteFailed) s.handOn() catch |other| return s.why(other);
                return s.why(err);
            };
            s.handOn() catch |err| return s.why(err);
        }

        fn handOn(s: *Self) !void {
            if (s.rechecked) |one| try one.interface.flush();
        }

        fn put(s: *Self, offer: C.Offer) !void {
            const w = s.to();
            switch (offer) {
                .tile => |tile| {
                    if (tile.columns.len != s.schema.len) return error.SchemaMismatch;
                    for (0..tile.len) |lane| if (C.isSet(tile.keep, lane)) {
                        try s.open();
                        if (s.begun) try w.writeAll(Format.between);
                        try Format.row(w, s.schema, s.shape, tile, lane, s.diag);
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
            if (@hasDecl(Format, "check")) try Format.check(s.shape, s.diag);
            try Format.open(s.to(), s.schema, s.shape);
            s.opened = true;
        }

        fn commit(ctx: *anyopaque) anyerror!void {
            const s: *Self = @ptrCast(@alignCast(ctx));
            s.finish() catch |err| return s.why(err);
        }

        fn finish(s: *Self) !void {
            try s.open();
            try Format.close(s.to());
            if (s.rechecked) |one| try one.finish() else try s.writer.flush();
        }

        fn abort(_: *anyopaque) void {}

        fn encode(ctx: *const anyopaque, lease: C.Lease, workers: usize) anyerror!C.RunningStep {
            const s: *const Self = @ptrCast(@alignCast(ctx));
            return frames.start(Rows(Format), .{ .schema = s.schema, .shape = s.shape }, enough_text, lease, workers);
        }
    };
}

/// A frame is handed on once it has this much text.
const enough_text = 64 << 10;

/// Rows as text, each with what belongs between it and the row before.
fn Rows(comptime Format: type) type {
    return struct {
        of: Of,
        text: std.Io.Writer.Allocating,
        rows: u64 = 0,

        const Self = @This();
        pub const name = Format.name;
        pub const Of = struct { schema: C.Schema, shape: ?[]const C.Bound.Shape };

        pub fn width(of: Of) usize {
            return of.schema.len;
        }

        pub fn init(a: Allocator, of: Of) Self {
            return .{ .of = of, .text = .init(a) };
        }

        pub fn deinit(s: *Self) void {
            s.text.deinit();
        }

        pub fn clear(s: *Self) void {
            s.text.clearRetainingCapacity();
            s.rows = 0;
        }

        pub fn fill(s: *Self, tile: C.Tile, from: usize, enough: usize) frames.Filled {
            for (from..tile.len) |lane| if (C.isSet(tile.keep, lane)) {
                const whole = s.text.written().len;
                if (s.rows > 0 and whole >= enough) return .{ .lane = lane, .why = .enough };
                s.write(tile, lane) catch {
                    s.text.shrinkRetainingCapacity(whole);
                    return .{ .lane = lane, .why = .refused };
                };
                s.rows += 1;
            };
            return .{ .lane = tile.len, .why = .end };
        }

        fn write(s: *Self, tile: C.Tile, lane: usize) !void {
            try s.text.writer.writeAll(Format.between);
            try Format.row(&s.text.writer, s.of.schema, s.of.shape, tile, lane, null);
        }

        pub fn frame(s: *Self) C.Frame {
            return .{ .rows = s.rows, .format = name, .bytes = s.text.written(), .retain = retain };
        }
    };
}

fn retain(frame: C.Frame, a: Allocator) !C.Frame {
    var own = frame;
    own.bytes = try a.dupe(u8, frame.bytes);
    return own;
}
