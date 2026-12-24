//! Where to divide a large row group, so that several workers can read it. All columns are divided at the same rows.
//!
//! Pages end at other rows in each column, and many writers put a small column into one page, however many rows it has.
//! So a part often begins inside a page. Whoever reads it unpacks that page and passes over the rows before its own,
//! and unpacks the dictionary too, just as the readers of the other parts do. A division is only made where that is
//! little next to the part's own bytes. It goes by the file and the plan, and never by how many workers there are.
const std = @import("std");
const C = @import("../contract.zig");
const parquet = @import("parquet.zig");
const Page = @import("feed.zig").Page;
const A = std.mem.Allocator;

const testing = @import("builtin").is_test;
/// For tests that compare with a read that divides nothing.
pub threadlocal var never: if (testing) bool else void = if (testing) false else {};

pub inline fn allowed() bool {
    return !testing or !never;
}

/// With so many row groups there is something to do for everybody, and all that is done twice would be wasted.
pub const enough = 32;
/// About so many parts are made of all that a read has.
const wanted = 64;
/// Every part begins where a tile does in the row group.
const grid = C.Lease.most_rows;
/// What is done twice may be one part in so many of what is done.
const share = 4;

/// The most parts that `rows` rows can be divided into.
pub fn most(rows: usize) usize {
    return @max(1, std.math.divCeil(usize, rows, grid) catch unreachable);
}

/// Whether so many rows can be divided at all.
pub fn isLarge(rows: usize) bool {
    return rows >= 2 * grid;
}

/// The fewest decoded bytes in a part, if the large row groups of the read have `all`.
pub fn least(all: u64) u64 {
    return @max(C.worth_a_worker, all / wanted);
}

/// The rows that the parts of `g` begin with, without row 0. None if it is better read whole, or if a page header can't
/// be read: what is the matter with it is said by whoever gets there. Only headers are looked at. `bytes` is the file,
/// and `each` the fewest decoded bytes in a part.
pub fn starts(
    a: A,
    brief: A,
    g: parquet.RowGroup,
    bytes: []const u8,
    plan: C.ReadPlan,
    each: u64,
) error{OutOfMemory}![]const usize {
    const rows = g.segment.rows;
    const decoded = g.decoded(plan);
    if (!isLarge(rows) or decoded < 2 * each) return &.{};
    // What has to be unpacked again to begin with a row, for each multiple of `grid`.
    const again = try brief.alloc(u64, most(rows));
    defer brief.free(again);
    @memset(again, 0);
    for (0..plan.columns.len) |i| {
        const span = (g.chunk(plan, i, bytes.len) catch return &.{}) orelse continue;
        walk(bytes[span.start..][0..span.len], rows, again) catch return &.{};
    }
    var out: std.ArrayList(usize) = .empty;
    const size: Size = .{ .rows = rows, .decoded = decoded };
    var from: usize = 0;
    while (true) {
        const n = size.rowsOf(each, if (from == 0) 0 else again[from / grid]);
        if (n >= rows - from) break;
        // Of the next few places the one that costs least, or else the first one after them that isn't too dear.
        const near = from + n + n / 2;
        var best: ?usize = null;
        var to = from + n;
        while (to < rows) : (to += grid) {
            if (to > near and best != null) break;
            if (size.rowsOf(each, again[to / grid]) > rows - to) continue;
            if (best == null or again[to / grid] < again[best.? / grid]) best = to;
        }
        from = best orelse break;
        try out.append(a, from);
    }
    return out.items;
}

const Size = struct {
    rows: usize,
    decoded: u64,

    /// How many rows a part has at least, if it begins with unpacking `again` bytes: a multiple of `grid`.
    fn rowsOf(s: Size, each: u64, again: u64) usize {
        const bytes: u128 = @max(each, share *| again);
        const n = std.math.lossyCast(usize, bytes * s.rows / s.decoded);
        return std.mem.alignForward(usize, @min(@max(n, 1), s.rows), grid);
    }
};

/// Add what a column's chunk costs again at each of the places.
fn walk(chunk: []const u8, rows: usize, again: []u64) !void {
    var rest = chunk;
    var row: usize = 0;
    var dictionary: u64 = 0;
    while (row < rows) {
        const page = try Page.read(rest);
        if (page.size > rest.len or page.rows > rows - row) return error.BadPageHeader;
        rest = rest[page.size..];
        if (page.dictionary) {
            dictionary = page.unpacked;
            continue;
        }
        const end = row + page.rows;
        var at = std.mem.alignForward(usize, row + 1, grid);
        while (at < end) : (at += grid) again[at / grid] +|= page.unpacked;
        row = end;
    }
    for (again) |*one| one.* +|= dictionary;
}

const t = std.testing;

fn sizesOf(rows: usize, decoded: u64) Size {
    return .{ .rows = rows, .decoded = decoded };
}

test "spine read: a part has at least its bytes, and more if much is unpacked again" {
    const size = sizesOf(1 << 20, 64 << 20); // 64 bytes a row
    try t.expectEqual(32 << 10, size.rowsOf(2 << 20, 0));
    try t.expectEqual(32 << 10, size.rowsOf(2 << 20, 512 << 10));
    try t.expectEqual(64 << 10, size.rowsOf(2 << 20, 1 << 20));
    try t.expectEqual(grid, size.rowsOf(1, 0));
    try t.expectEqual(1 << 20, size.rowsOf(2 << 20, 1 << 40));
}

test "spine read: how many parts there can be" {
    try t.expectEqual(1, most(0));
    try t.expectEqual(1, most(grid));
    try t.expectEqual(2, most(grid + 1));
}
