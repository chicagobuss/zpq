//! Groups for a reader that takes them in any order: some that are finished, or shares that nobody has put together
//! yet. Those a worker makes when it comes to them, in a table that it uses for one after the other. So of a large
//! result there is never more at once than one share for each worker, and it is handed on while it is still in the
//! cache.

const c = @import("../contract.zig");
const Part = @import("group_table.zig").Part;
const Layout = @import("group_table.zig").Layout;
const Numbers = @import("numbers.zig").Numbers;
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

/// `numbers`: they are groups too, after those of `source`.
pub fn open(source: Source, numbers: ?*const Numbers, schema: c.Schema, lease: c.Lease, workers: usize) !c.Reader {
    const a = lease.allocator;
    const r = try a.create(Reading);
    errdefer a.destroy(r);
    r.* = .{ .source = source, .numbers = numbers, .schema = schema, .lease = lease, .places = try a.alloc(Place, workers) };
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
    /// Or of the numbers, if it is at those.
    bits: Numbers.Bits = .{},
    /// How many rows of it are out.
    first: u64 = 0,
    own: ?Part = null,
    scratch: Scratch,
};

const Reading = struct {
    source: Source,
    numbers: ?*const Numbers,
    schema: c.Schema,
    lease: c.Lease,
    places: []Place,

    /// The next tile of numbers, or null if there are no more here.
    fn listed(r: *const Reading, at: *Place) !?c.Tile {
        const numbers = r.numbers orelse return null;
        if (at.bits.from == at.bits.end) return null;
        const a = at.scratch.allocator();
        const some = numbers.list(&at.bits, try a.alloc(i64, r.lease.rows));
        if (some.len == 0) return null;
        const column = try a.create(c.Column);
        column.* = .{ .data = .{ .int = some } };
        defer at.first += some.len;
        return .{ .columns = column[0..1], .len = some.len, .first = at.first };
    }
};

fn of(ctx: *anyopaque) *Reading {
    return @ptrCast(@alignCast(ctx));
}

fn segment(ctx: *anyopaque, worker: usize, n: usize) !bool {
    const r = of(ctx);
    const others = r.source.segments();
    const at = &r.places[worker];
    at.left.len = 0;
    at.bits = .{};
    at.next = if (n < others) n else null;
    if (n >= others) {
        const numbers = r.numbers orelse return false;
        if (n - others >= numbers.pieces()) return false;
        at.bits = numbers.piece(n - others);
        at.first = 0;
    }
    return true;
}

fn nextTile(ctx: *anyopaque, worker: usize, feedback: c.Feedback) !?c.Next {
    const r = of(ctx);
    const at = &r.places[worker];
    at.scratch.clear();
    if (feedback.stop) {
        at.next = null;
        at.left.len = 0;
        at.bits = .{};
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
    if (left.len == 0) return .{ .offer = .{ .tile = try r.listed(at) orelse return null } };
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
