//! What an earlier phase sealed, read again: as the segments of a later arm, or as what its reader may leave out.

const std = @import("std");
const c = @import("contract.zig");

/// Groups are gathered this many at a time, whatever the lease says. Each gathering is a segment, so workers can share
/// them.
const groups_per_segment = c.Lease.least_rows;

/// `seen`: they are not another table's, but were found where they will be looked for.
pub const Keys = struct { set: c.KeySet, with_null: bool, seen: bool };

/// What another read is cut by once `product` is sealed: a join table's keys, or the keys of the groups that are
/// candidates. Lives as long as `lease` and `product`.
pub fn keysOf(product: c.Product, lease: c.Lease) !Keys {
    switch (product) {
        .lookup => |table| return .{ .set = table.key_set, .with_null = false, .seen = false },
        .groups => |groups| {
            const keys = (try gather(groups, 0, groups.len, lease)).columns[0];
            if (keys.data != .bytes) return error.UnsupportedPlan;
            const present = try lease.allocator.alloc(c.Text, groups.len);
            var n: usize = 0;
            for (keys.data.bytes, 0..) |key, i| if (c.isSet(keys.valid, i)) {
                present[n] = key;
                n += 1;
            };
            std.mem.sortUnstable(c.Text, present[0..n], {}, c.textBefore);
            return .{ .set = .{ .keys = .{ .bytes = present[0..n] } }, .with_null = n < groups.len, .seen = true };
        },
        .rows => return error.UnsupportedPlan,
    }
}

/// How many workers it is worth to read `product` again, with rows of `schema`.
pub fn workersFor(product: c.Product, schema: c.Schema) usize {
    var rows: u64 = 0;
    switch (product) {
        .rows => |stored| for (stored.tiles) |tile| {
            rows += tile.len;
        },
        .lookup => |table| for (table.rows.tiles) |tile| {
            rows += tile.len;
        },
        .groups => |groups| rows = groups.len,
    }
    var width: u64 = 0;
    for (schema) |field| width += field.lane().width();
    return c.workersFor(segmentsOf(product), rows *| width);
}

fn segmentsOf(product: c.Product) usize {
    return switch (product) {
        .rows => |rows| rows.tiles.len,
        .lookup => |table| table.rows.tiles.len,
        .groups => |groups| (groups.len + groups_per_segment - 1) / groups_per_segment,
    };
}

/// Groups come out by number, the one that appeared first in the input before the others. In that order they reach a
/// sort too, which leaves equal rows as they came.
pub fn open(product: c.Product, lease: c.Lease, workers: usize) !c.Reader {
    const s = try lease.allocator.create(Stored);
    errdefer lease.allocator.destroy(s);
    s.* = .{ .product = product, .lease = lease, .at = try lease.allocator.alloc(Place, workers) };
    @memset(s.at, .{ .scratch = .init(lease.allocator) });
    return .{ .ctx = s, .vtable = &.{
        .segment = segment,
        .nextTile = nextTile,
        .pause = pause,
        .close = close,
        .deinit = deinit,
    } };
}

const Place = struct { segment: ?usize = null, scratch: std.heap.ArenaAllocator };

const Stored = struct {
    product: c.Product,
    lease: c.Lease,
    at: []Place,
    paused: std.atomic.Value(bool) = .init(false),
};

fn of(ctx: *anyopaque) *Stored {
    return @ptrCast(@alignCast(ctx));
}

fn segment(ctx: *anyopaque, worker: usize, n: usize, from_row: u64) !bool {
    const s = of(ctx);
    if (n >= segmentsOf(s.product)) return false;
    // A segment is one tile, so one that was begun has been read in full.
    s.at[worker].segment = if (from_row == 0) n else null;
    return true;
}

fn nextTile(ctx: *anyopaque, worker: usize, feedback: c.Feedback) !?c.Offer {
    const s = of(ctx);
    const at = &s.at[worker];
    const n = at.segment orelse return null;
    at.segment = null;
    if (feedback.stop or s.paused.load(.acquire)) return null;
    var tile = switch (s.product) {
        .rows => |rows| rows.tiles[n],
        .lookup => |table| table.rows.tiles[n],
        .groups => |groups| groups: {
            _ = at.scratch.reset(.retain_capacity);
            const from = n * groups_per_segment;
            const len = @min(groups_per_segment, groups.len - from);
            break :groups try gather(groups, from, len, .{ .allocator = at.scratch.allocator(), .bytes = s.lease.bytes });
        },
    };
    tile.first = 0;
    return .{ .tile = tile };
}

fn gather(groups: c.GroupTable, from: usize, len: usize, lease: c.Lease) !c.Tile {
    const indices = try lease.allocator.alloc(usize, len);
    for (indices, from..) |*index, i| index.* = i;
    return groups.gather(groups.ctx, indices, lease);
}

fn pause(ctx: *anyopaque, on: bool) void {
    of(ctx).paused.store(on, .release); // whoever sees it also sees why
}

fn close(_: *anyopaque) void {}

fn deinit(ctx: *anyopaque) void {
    const s = of(ctx);
    for (s.at) |*at| at.scratch.deinit();
    s.lease.allocator.free(s.at);
    s.lease.allocator.destroy(s);
}
