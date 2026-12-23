//! What an earlier phase sealed, read again: as the segments of a later arm, or as what its reader may leave out.

const std = @import("std");
const c = @import("contract.zig");

/// Groups are gathered this many at a time. Each gathering is a segment, so workers can share them.
const groups_per_segment = 2048;

/// A cut that had to wait for `product`, now that it is known: a join's keys, or the keys of the groups that are
/// candidates. Lives as long as `lease` and `product`.
pub fn resolve(waiting: c.Cut, product: c.Product, lease: c.Lease) !c.Cut {
    const id = switch (waiting.after_seal.target) {
        .column => |id| id,
        .positions => return error.UnsupportedPlan, // no step keeps track of source positions yet
    };
    switch (product) {
        .lookup => |table| return .{ .column = .{ .id = id, .set = table.key_set, .keep_null = false } },
        .groups => |groups| {
            const keys = (try gather(groups, 0, groups.len, lease)).columns[0];
            if (keys.data != .text) return error.UnsupportedPlan;
            const present = try lease.allocator.alloc(c.Text, groups.len);
            var n: usize = 0;
            for (keys.data.text, 0..) |key, i| if (has(keys.valid, i)) {
                present[n] = key;
                n += 1;
            };
            std.mem.sortUnstable(c.Text, present[0..n], {}, before);
            const set: c.KeySet = .{ .keys = .{ .text = present[0..n] } };
            return .{ .column = .{ .id = id, .set = set, .keep_null = n < groups.len } };
        },
        .rows => return error.UnsupportedPlan,
    }
}

fn before(_: void, a: c.Text, b: c.Text) bool {
    return std.mem.lessThan(u8, a, b);
}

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
    const count = switch (s.product) {
        .rows => |rows| rows.tiles.len,
        .lookup => |table| table.rows.tiles.len,
        .groups => |groups| (groups.len + groups_per_segment - 1) / groups_per_segment,
    };
    if (n >= count) return false;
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

fn has(valid: []const u64, i: usize) bool {
    return valid.len == 0 or valid[i / 64] >> @intCast(i % 64) & 1 != 0;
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
