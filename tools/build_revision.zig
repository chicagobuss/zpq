const std = @import("std");

/// How many digits of its commit tell one program from another.
const digits = 12;

pub fn current(b: *std.Build) []const u8 {
    // Git observes refs, the index and tracked worktree files, including linked worktrees and packed refs.
    // Those inputs cannot be represented by a dependency on just .git/HEAD in the configuration cache.
    b.graph.poisonCache();
    const abbrev = std.fmt.comptimePrint("--abbrev={d}", .{digits});
    return switch (b.runFallible(&.{ "git", "describe", "--always", "--dirty", "--exclude=*", abbrev }, .{
        .cwd = .{ .path = b.root.toString(b.allocator) catch @panic("OOM") },
        .stderr_behavior = .ignore,
    })) {
        .success => |revision| std.mem.trim(u8, revision, "\r\n"),
        else => "unknown",
    };
}

/// What tells a program from another of the same version. A release is given its whole commit, a build from a checkout
/// takes `current`: from the same commit both are one program, so that a released `zpq fanout` works with a Lambda
/// function that its user built.
pub fn identity(revision: []const u8) []const u8 {
    return if (revision.len == 40) revision[0..digits] else revision;
}

// Not a test, because no tier runs those of the build itself: this is checked by every build.
comptime {
    const release = "7accb97da4aba841199189ccfdb7ef0cb95bb071";
    const other = "7accb97da4a0a841199189ccfdb7ef0cb95bb071";
    std.debug.assert(std.mem.eql(u8, identity(release), identity(release[0..digits])));
    std.debug.assert(!std.mem.eql(u8, identity(release), identity(other)));
    std.debug.assert(!std.mem.eql(u8, identity(release), identity(release[0..digits] ++ "-dirty")));
}
