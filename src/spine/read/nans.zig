//! Row groups whose bounds leave no row of a `>` but for a NaN, which is above every number. Few writers count them, so
//! whoever has the values in memory looks for one: that is much less work than to evaluate the filter. Compressed values
//! aren't worth it, since unpacking them is most of the work either way.
const std = @import("std");
const C = @import("../contract.zig");
const nanprobe = @import("../../core/filter/nanprobe.zig");
const Segment = @import("cuts.zig").Segment;

/// Whether `cuts` leave no row of `segment` because one of its columns has no NaN. `file` is all of its file, and `a`
/// may be emptied after.
pub fn ruleOut(a: std.mem.Allocator, segment: Segment, cuts: []const C.Cut, file: []const u8) !bool {
    for (cuts) |cut| {
        const id = asks(segment, cut) orelse continue;
        const footer = segment.footer.?;
        if (try nanprobe.nanFree(a, footer.meta, footer.rg, id, file)) return true;
    }
    return false;
}

/// Whether `ruleOut` has to look at any values.
pub fn mayRuleOut(segment: Segment, cuts: []const C.Cut) bool {
    return for (cuts) |cut| {
        if (asks(segment, cut) != null) break true;
    } else false;
}

/// The column of which `cut` leaves no row unless it has a NaN.
fn asks(segment: Segment, cut: C.Cut) ?usize {
    if (cut != .column) return null;
    const rg = (segment.footer orelse return null).rg;
    const id = cut.column.id.index();
    if (id >= rg.columns.items.len) return null;
    const chunk = &rg.columns.items[id];
    const cm = chunk.meta_data orelse return null;
    if (chunk.nan_free or cm.codec != .UNCOMPRESSED or cm.type != .FLOAT and cm.type != .DOUBLE) return null;
    // What the footer would leave if it said that there is none.
    chunk.nan_free = true;
    defer chunk.nan_free = false;
    return if (segment.judge(&.{cut}) == .none) id else null;
}
