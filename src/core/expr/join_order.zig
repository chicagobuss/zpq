//! Which tables of a join may be the one whose rows are read, and which have to wait for others: what
//! `engine/meaning/joins.zig` has to know before it chooses an order.

const std = @import("std");

/// The two members an equality joins, and whether an outer join's ON wrote it: all the ordering rules read of an edge.
pub const Link = struct { left_member: usize, right_member: usize, is_left: bool = false };

pub fn memberBit(member: usize) u64 {
    return @as(u64, 1) << @intCast(member);
}

/// Adds to `deps` the members each member waits for before it may join. An outer join's member waits for the other
/// end of each equality its ON wrote (always an earlier member) and for every member its ON's residual reads
/// (`residual_reads`), or for member 0 when its ON names no other. A plain member that an INNER equality ties to an
/// outer join's member waits for that member: joined first, it would meet rows the outer join has yet to pad.
pub fn outerDeps(deps: []u64, left_join: []const bool, links: []const Link, residual_reads: []const u64) void {
    for (links) |e| if (e.is_left) {
        deps[@max(e.left_member, e.right_member)] |= memberBit(@min(e.left_member, e.right_member));
    };
    for (deps, left_join, residual_reads, 0..) |*waits, left, reads, i| {
        if (!left) continue;
        waits.* |= reads & ~memberBit(i);
        if (waits.* == 0) waits.* = 1;
    }
    for (links) |e| if (!e.is_left) {
        if (left_join[e.left_member] and !left_join[e.right_member]) deps[e.right_member] |= memberBit(e.left_member);
        if (left_join[e.right_member] and !left_join[e.left_member]) deps[e.left_member] |= memberBit(e.right_member);
    };
}

/// The members that may be the probe, whose rows the join streams. `plain[i]`: member `i` is no outer join's, waits
/// for none and has no residual. All of them when every member is plain; otherwise those an INNER equality chain of
/// plain members ties to member 0, and none when member 0 is not plain.
pub fn probeEligible(a: std.mem.Allocator, plain: []const bool, links: []const Link) ![]bool {
    const eligible = try a.alloc(bool, plain.len);
    @memset(eligible, std.mem.allEqual(bool, plain, true));
    if (eligible[0] or !plain[0]) return eligible;
    eligible[0] = true;
    var changed = true;
    while (changed) {
        changed = false;
        for (links) |e| {
            const l = e.left_member;
            const r = e.right_member;
            if (e.is_left or !plain[l] or !plain[r] or eligible[l] == eligible[r]) continue;
            eligible[l] = true;
            eligible[r] = true;
            changed = true;
        }
    }
    return eligible;
}
