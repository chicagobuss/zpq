//! What an earlier phase sealed, read again: as the segments of a later arm, or as the bounds of its reader.

const std = @import("std");
const c = @import("contract.zig");

/// Groups are gathered this many at a time. Each gathering is a segment, so workers can share them.
const groups_per_segment = 2048;

/// The bounds a sealed result sets for a read of the rows that can still matter: a join's keys, or the text keys of the
/// groups that are candidates. Lives as long as `lease`.
pub fn bounds(product: c.Product, lease: c.Lease) !c.Feedback {
    const tile = switch (product) {
        .lookup => |table| return .{ .membership = table.membership },
        .rows => return .{},
        .groups => |groups| try gather(groups, 0, groups.len, lease),
    };
    if (tile.len == 0 or tile.columns[0].data != .text) return .{};
    const keys = tile.columns[0];
    const present = try lease.allocator.alloc(c.Text, tile.len);
    var n: usize = 0;
    for (keys.data.text, 0..) |key, i| if (has(keys.valid, i)) {
        present[n] = key;
        n += 1;
    };
    return .{ .text_keys = present[0..n], .keep_null = n < tile.len };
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
