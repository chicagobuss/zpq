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
    const footer = segment.footer orelse return false;
    const rg = footer.rg;
    for (cuts) |cut| {
        if (cut != .column) continue;
        const id = cut.column.id.index();
        if (id >= rg.columns.items.len) continue;
        const chunk = &rg.columns.items[id];
        const cm = chunk.meta_data orelse continue;
        if (chunk.nan_free or cm.codec != .UNCOMPRESSED or cm.type != .FLOAT and cm.type != .DOUBLE) continue;
        // What the footer would leave if it said that there is none.
        chunk.nan_free = true;
        const none = segment.judge(&.{cut}) == .none;
        chunk.nan_free = false;
        if (none and try nanprobe.nanFree(a, footer.meta, rg, id, file)) return true;
    }
    return false;
}
