//! Row groups whose bounds leave no row of a `>` but for a NaN, which is above every number. Few writers count them, so
//! whoever has the values in memory looks for one: that is much less work than to evaluate the filter. Compressed values
//! aren't worth it, since unpacking them is most of the work either way. From a store that column comes first, whatever
//! its codec is, and the others only if it has a NaN.
const std = @import("std");
const C = @import("../contract.zig");
const nanprobe = @import("../../core/filter/nanprobe.zig");
const Segment = @import("cuts.zig").Segment;

/// Whether `cuts` leave no row of `segment` because one of its columns has no NaN. `file` is all of its file, and `a`
/// may be emptied after.
pub fn ruleOut(a: std.mem.Allocator, segment: Segment, cuts: []const C.Cut, file: []const u8) !bool {
    for (cuts) |cut| {
        const id = asks(segment, cut) orelse continue;
        if (!stored(segment, id)) continue;
        const footer = segment.footer.?;
        if (try nanprobe.nanFree(a, footer.meta, footer.rg, id, file)) return true;
    }
    return false;
}

/// Whether `ruleOut` has to look at any values.
pub fn mayRuleOut(segment: Segment, cuts: []const C.Cut) bool {
    return for (cuts) |cut| {
        if (asks(segment, cut)) |id| if (stored(segment, id)) break true;
    } else false;
}

/// The column that decides whether `cuts` leave a row of `segment`: they do only if it has a NaN, and it is stored in a
/// way that lets `absent` tell.
pub fn deciding(segment: Segment, cuts: []const C.Cut) ?usize {
    return for (cuts) |cut| {
        const id = asks(segment, cut) orelse continue;
        const cm = &segment.footer.?.rg.columns.items[id].meta_data.?;
        // A count of some says that there is one.
        if (cm.statistics) |said| if (said.nan_count != null) continue;
        for (cm.encodings.items) |one| switch (one) {
            .PLAIN, .PLAIN_DICTIONARY, .RLE_DICTIONARY, .RLE, .BIT_PACKED => {},
            else => break,
        } else break id;
    } else null;
}

/// Whether column `id` has no NaN, by all bytes of its chunk. What can't be read may have one.
pub fn absent(a: std.mem.Allocator, segment: Segment, id: usize, chunk: []const u8) !bool {
    const footer = segment.footer.?;
    return nanprobe.nanFreeIn(a, footer.meta, footer.rg, id, chunk);
}

fn stored(segment: Segment, id: usize) bool {
    return segment.footer.?.rg.columns.items[id].meta_data.?.codec == .UNCOMPRESSED;
}

/// The column of which `cut` leaves no row unless it has a NaN.
fn asks(segment: Segment, cut: C.Cut) ?usize {
    if (cut != .column) return null;
    const rg = (segment.footer orelse return null).rg;
    const id = cut.column.id.index();
    if (id >= rg.columns.items.len) return null;
    const chunk = &rg.columns.items[id];
    const cm = chunk.meta_data orelse return null;
    if (chunk.nan_free or cm.type != .FLOAT and cm.type != .DOUBLE) return null;
    // What the footer would leave if it said that there is none.
    chunk.nan_free = true;
    defer chunk.nan_free = false;
    return if (segment.judge(&.{cut}) == .none) id else null;
}
