//! What an earlier phase sealed, read again: as the segments of a later arm, or as what its reader may leave out.

const std = @import("std");
const c = @import("contract.zig");
const Scratch = @import("../core/scratch.zig").Scratch;

/// Groups are gathered this many at a time, whatever the lease says. Each gathering is a segment, so workers can share
/// them.
const groups_per_segment = c.Lease.least_rows;

/// `seen`: they are not another table's, but were found where they will be looked for.
pub const Keys = struct { set: c.KeySet, with_null: bool, seen: bool };

/// What another read is cut by once `product` is sealed: a join table's keys, or the keys of the groups that are
/// candidates. Lives as long as `lease` and `product`.
pub fn keysOf(product: c.Product, lease: c.Lease) !Keys {
    switch (product) {
        // If a key has failed, whoever gets there hears of it, also a row without a key.
        .keys => |keys| return .{ .set = keys.key_set, .with_null = keys.fault != null, .seen = false },
        .matches => |table| return .{ .set = table.keys.key_set, .with_null = table.keys.fault != null, .seen = false },
        .groups => |groups| {
            const keys = (try gather(groups, 0, groups.len, lease)).columns[0];
            switch (keys.data) {
                .dictionary, .omitted => return error.UnsupportedPlan,
                inline else => |values, lane| {
                    const T = @TypeOf(values[0]);
                    const present = try lease.allocator.alloc(T, groups.len);
                    var n: usize = 0;
                    for (values, 0..) |key, i| if (c.isSet(keys.valid, i)) {
                        present[n] = key;
                        n += 1;
                    };
                    std.mem.sortUnstable(T, present[0..n], {}, before(T));
                    const set: c.KeySet = .{ .keys = @unionInit(c.Plain, @tagName(lane), present[0..n]) };
                    return .{ .set = set, .with_null = n < groups.len, .seen = true };
                },
            }
        },
        .rows, .mergeable, .shares, .cells, .scalar => return error.UnsupportedPlan,
    }
}

/// The keys that a table can be asked for.
pub fn askable(product: c.Product) !c.Keys {
    return switch (product) {
        .keys => |keys| keys,
        .matches => |table| table.keys,
        else => error.InvalidPlan,
    };
}

/// The order that `KeySet.keys` has to be in. A group's key is never the other zero.
fn before(comptime T: type) fn (void, T, T) bool {
    return switch (T) {
        c.Text => c.textBefore,
        else => struct {
            fn less(_: void, x: T, y: T) bool {
                return switch (T) {
                    bool => !x and y,
                    f64 => x < y or (std.math.isNan(y) and !std.math.isNan(x)),
                    else => x < y,
                };
            }
        }.less,
    };
}

/// How many workers it is worth to read `product` again, with rows of `schema`.
pub fn workersFor(product: c.Product, schema: c.Schema) usize {
    var rows: u64 = 0;
    switch (product) {
        .rows => |stored| for (stored.tiles) |tile| {
            rows += tile.len;
        },
        .matches => |table| for (table.rows.tiles) |tile| {
            rows += tile.len;
        },
        inline .groups, .shares => |groups| rows = groups.len,
        .mergeable => |groups| rows = groups.view.len,
        .keys, .cells, .scalar => return 0,
    }
    var width: u64 = 0;
    for (schema) |field| width += field.lane().width();
    return c.workersFor(segmentsOf(product), rows *| width);
}

fn segmentsOf(product: c.Product) usize {
    return switch (product) {
        .rows => |rows| rows.tiles.len,
        .matches => |table| table.rows.tiles.len,
        .groups => |groups| segmentsIn(groups),
        .mergeable => |groups| segmentsIn(groups.view),
        .shares => |shares| shares.segments,
        .keys, .cells, .scalar => 0,
    };
}

fn segmentsIn(groups: c.GroupTable) usize {
    return (groups.len + groups_per_segment - 1) / groups_per_segment;
}

/// Groups come out by number, the one that appeared first in the input before the others. In that order they reach a
/// sort too, which leaves equal rows as they came.
pub fn open(product: c.Product, lease: c.Lease, workers: usize) !c.Reader {
    if (product == .shares) return product.shares.open(product.shares.ctx, workers);
    const s = try lease.allocator.create(Stored);
    errdefer lease.allocator.destroy(s);
    s.* = .{ .product = product, .lease = lease, .at = try lease.allocator.alloc(Place, workers) };
    @memset(s.at, .{ .scratch = .of(lease.allocator, lease.bytes, workers) });
    return .{ .ctx = s, .vtable = &.{
        .segment = segment,
        .nextTile = nextTile,
        .close = close,
        .deinit = deinit,
    } };
}

const Place = struct { segment: ?usize = null, scratch: Scratch };

const Stored = struct {
    product: c.Product,
    lease: c.Lease,
    at: []Place,
};

fn of(ctx: *anyopaque) *Stored {
    return @ptrCast(@alignCast(ctx));
}

fn segment(ctx: *anyopaque, worker: usize, n: usize) !bool {
    const s = of(ctx);
    if (n >= segmentsOf(s.product)) return false;
    s.at[worker].segment = n;
    return true;
}

fn nextTile(ctx: *anyopaque, worker: usize, feedback: c.Feedback) !?c.Next {
    const s = of(ctx);
    const at = &s.at[worker];
    const n = at.segment orelse return null;
    at.segment = null;
    if (feedback.stop) return null;
    var tile = switch (s.product) {
        .rows => |rows| rows.tiles[n],
        .matches => |table| table.rows.tiles[n],
        .groups => |groups| try gatherSegment(groups, n, at, s.lease),
        .mergeable => |groups| try gatherSegment(groups.view, n, at, s.lease),
        .shares, .keys, .cells, .scalar => unreachable,
    };
    tile.first = 0;
    return .{ .offer = .{ .tile = tile } };
}

fn gatherSegment(groups: c.GroupTable, n: usize, at: *Place, lease: c.Lease) !c.Tile {
    at.scratch.clear();
    const from = n * groups_per_segment;
    const len = @min(groups_per_segment, groups.len - from);
    return gather(groups, from, len, .{ .allocator = at.scratch.allocator(), .bytes = lease.bytes });
}

fn gather(groups: c.GroupTable, from: usize, len: usize, lease: c.Lease) !c.Tile {
    const indices = try lease.allocator.alloc(usize, len);
    for (indices, from..) |*index, i| index.* = i;
    return groups.gather(groups.ctx, indices, lease);
}

fn close(_: *anyopaque) void {}

fn deinit(ctx: *anyopaque) void {
    const s = of(ctx);
    for (s.at) |*at| at.scratch.deinit();
    s.lease.allocator.free(s.at);
    s.lease.allocator.destroy(s);
}
