//! The texts of a column that is held, while few of them differ: each different one once, and by row only its number.
//!
//! A status, a country or a priority says one of a few words in every row. As a text that takes 16 bytes and the word, as
//! a number 4. And who gets the column in codes tests or groups each word once, not each row.
const std = @import("std");
const C = @import("../contract.zig");
const R = @import("rows.zig");
const Allocator = std.mem.Allocator;

/// So many different texts are few. This and what the rows say is all that decides how a column is held: neither who
/// read which rows nor how a file stores them does.
pub const most = 1 << 12;

pub const FewTexts = struct {
    /// Each once, in the order in which they came.
    texts: std.ArrayList(C.Text) = .empty,
    numbers: std.StringHashMapUnmanaged(u32) = .empty,
    /// By row the number of its text. That of a NULL means nothing.
    codes: std.ArrayList(u32) = .empty,
    /// The numbers of a reader's dictionary by its codes, as far as rows had them, and which dictionary that is.
    known: []u32 = &.{},
    from: ?struct { segment: u64, id: u64 } = null,

    const unknown = std.math.maxInt(u32);

    pub fn deinit(f: *FewTexts, allocator: Allocator) void {
        f.settle(allocator);
        f.texts.deinit(allocator);
        f.codes.deinit(allocator);
        f.* = .{};
    }

    /// No more rows will come. Gives back what only they would need.
    pub fn settle(f: *FewTexts, allocator: Allocator) void {
        f.numbers.deinit(allocator);
        f.numbers = .empty;
        allocator.free(f.known);
        f.known = &.{};
        f.from = null;
    }

    /// The number of a text, or null if it would be one too many. A new one is copied into `copies`, or stays where it is.
    pub fn numberOf(f: *FewTexts, allocator: Allocator, copies: ?Allocator, text: C.Text) !?u32 {
        if (f.numbers.get(text)) |number| return number;
        if (f.texts.items.len == most) return null;
        const own = if (copies) |to| try to.dupe(u8, text) else text;
        const number: u32 = @intCast(f.texts.items.len);
        try f.texts.append(allocator, own);
        try f.numbers.put(allocator, own, number);
        return number;
    }

    /// Put in what `column` has in these lanes of a tile. False if its texts are too many, and then no row is put in.
    pub fn append(f: *FewTexts, allocator: Allocator, copies: Allocator, column: C.Column, lanes: R.Lanes, segment: u64) !bool {
        const n = lanes.each.len;
        try R.reserve(&f.codes, allocator, n);
        const codes = f.codes.unusedCapacitySlice()[0..n];
        switch (column.data) {
            .bytes => |values| for (codes, lanes.each) |*code, lane| {
                code.* = if (R.valid(column.valid, lane)) //
                    try f.numberOf(allocator, copies, values[lane]) orelse return false
                else
                    0;
            },
            .dictionary => |its| {
                const values = its.values.bytes;
                const known = try f.knownOf(allocator, its, n, segment);
                for (codes, lanes.each) |*code, lane| {
                    code.* = 0;
                    if (!R.valid(column.valid, lane)) continue;
                    const its_code = its.codes[lane];
                    if (known.len > 0) code.* = known[its_code];
                    if (known.len > 0 and code.* != unknown) continue;
                    code.* = try f.numberOf(allocator, copies, values[its_code]) orelse return false;
                    if (known.len > 0) known[its_code] = code.*;
                }
            },
            else => unreachable, // it is a column of texts
        }
        f.codes.items.len += n;
        return true;
    }

    /// What is known of this dictionary. Nothing can be kept of one that is only there for a tile, unless that has more
    /// rows than it has texts.
    fn knownOf(f: *FewTexts, allocator: Allocator, its: C.Dictionary, rows: usize, segment: u64) ![]u32 {
        const n = its.values.bytes.len;
        if (its.id) |id| {
            if (f.from) |from| if (from.segment == segment and from.id == id and f.known.len == n) return f.known;
            f.from = .{ .segment = segment, .id = id };
        } else {
            f.from = null;
            if (n > rows) return &.{};
        }
        if (f.known.len != n) {
            allocator.free(f.known);
            f.known = &.{};
            f.known = try allocator.alloc(u32, n);
        }
        @memset(f.known, unknown);
        return f.known;
    }

    /// The text of a row, and of a NULL any.
    pub fn textOf(f: *const FewTexts, row: usize) C.Text {
        return if (f.texts.items.len == 0) "" else f.texts.items[f.codes.items[row]];
    }
};
