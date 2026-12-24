//! Groups for a reader that takes them in any order: some that are finished, or shares that nobody has put together
//! yet. Those a worker makes when it comes to them, in a table that it uses for one after the other. So of a large
//! result there is never more at once than one share for each worker, and it is handed on while it is still in the
//! cache.

const std = @import("std");
const c = @import("../contract.zig");
const Part = @import("groups.zig").Part;
const Layout = @import("groups.zig").Layout;
const Scratch = @import("../../core/scratch.zig").Scratch;

pub const Source = union(enum) {
    /// Pieces of parts that stay where they are.
    finished: []const Piece,
    unmade: Unmade,

    pub const Piece = struct { part: *const Part, from: u32, len: u32 };
    pub const Unmade = struct {
        ctx: *anyopaque,
        /// How many shares there are, by the first bits of a hash.
        shares: usize,
        layout: *const Layout,
        /// Put a share into an empty part. What its texts lie in stays until the reader is gone.
        fill: *const fn (ctx: *anyopaque, part: *Part, share: usize) anyerror!void,
    };

    pub fn segments(source: Source) usize {
        return switch (source) {
            .finished => |pieces| pieces.len,
            .unmade => |unmade| unmade.shares,
        };
    }
};

pub fn open(source: Source, schema: c.Schema, lease: c.Lease, workers: usize) !c.Reader {
    const a = lease.allocator;
    const r = try a.create(Reading);
    errdefer a.destroy(r);
    r.* = .{ .source = source, .schema = schema, .lease = lease, .places = try a.alloc(Place, workers) };
    for (r.places) |*place| place.* = .{ .scratch = .of(a, lease.bytes, workers) };
    return .{ .ctx = r, .vtable = &.{
        .segment = segment,
        .nextTile = nextTile,
        .close = close,
        .deinit = deinit,
    } };
}

/// Where a worker is.
const Place = struct {
    /// The segment it has yet to begin with.
    next: ?usize = null,
    /// What is left of the one it is at.
    left: Source.Piece = .{ .part = undefined, .from = 0, .len = 0 },
    /// How many rows of it are out.
    first: u64 = 0,
    own: ?Part = null,
    scratch: Scratch,
};

const Reading = struct { source: Source, schema: c.Schema, lease: c.Lease, places: []Place };

fn of(ctx: *anyopaque) *Reading {
    return @ptrCast(@alignCast(ctx));
}

fn segment(ctx: *anyopaque, worker: usize, n: usize) !bool {
    const r = of(ctx);
    if (n >= r.source.segments()) return false;
    const at = &r.places[worker];
    at.next = n;
    at.left.len = 0;
    return true;
}

fn nextTile(ctx: *anyopaque, worker: usize, feedback: c.Feedback) !?c.Next {
    const r = of(ctx);
    const at = &r.places[worker];
    at.scratch.clear();
    if (feedback.stop) {
        at.next = null;
        at.left.len = 0;
        return null;
    }
    if (at.next) |n| {
        at.next = null;
        at.first = 0;
        at.left = switch (r.source) {
            .finished => |pieces| pieces[n],
            .unmade => |unmade| made: {
                if (at.own) |*own| own.clear() else {
                    at.own = .init(r.lease.allocator, unmade.layout);
                    at.own.?.borrows = true;
                }
                const own = &at.own.?;
                try unmade.fill(unmade.ctx, own, n);
                break :made .{ .part = own, .from = 0, .len = @intCast(own.len()) };
            },
        };
    }
    const left = &at.left;
    if (left.len == 0) return null;
    const len: u32 = @intCast(@min(left.len, r.lease.rows));
    var tile = try left.part.tile(at.scratch.allocator(), r.schema, left.from, len);
    tile.first = at.first;
    at.first += len;
    left.from += len;
    left.len -= len;
    return .{ .offer = .{ .tile = tile } };
}

fn close(_: *anyopaque) void {}

fn deinit(ctx: *anyopaque) void {
    const r = of(ctx);
    const a = r.lease.allocator;
    for (r.places) |*at| {
        if (at.own) |*own| own.deinit();
        at.scratch.deinit();
    }
    a.free(r.places);
    a.destroy(r);
}
