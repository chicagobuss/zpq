//! What `--help` prints: one text for zpq as a whole and one for each command.

const std = @import("std");

pub const Page = enum { zpq, query, inspect, repack, schema, conform, fanout, info };

pub fn text(page: Page) []const u8 {
    return switch (page) {
        inline else => |p| @embedFile("help/" ++ @tagName(p) ++ ".txt"),
    };
}

/// Whether an argument asks for help.
pub fn asked(arg: []const u8) bool {
    return std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h");
}

test "each command has its own text, and the first one names them all" {
    inline for (comptime std.enums.values(Page)) |page| {
        try std.testing.expect(std.mem.startsWith(u8, text(page), if (page == .zpq) "zpq: " else "zpq " ++ @tagName(page) ++ ": "));
        if (page != .zpq) try std.testing.expect(std.mem.indexOf(u8, text(.zpq), "\n  zpq " ++ @tagName(page) ++ " ") != null);
    }
}
