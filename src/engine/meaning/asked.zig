//! From a query's text, or its flags, to a tree that can be bound. Whoever binds one goes through here, so that two
//! programs that are asked the same thing also mean the same.

const std = @import("std");
const admit = @import("admit.zig");
const flags = @import("flags.zig");
const tree = @import("tree.zig");
const Programs = @import("programs.zig").Programs;

pub const Text = union(enum) {
    sql: []const u8,
    flags: flags.FlagQuery,
};

pub const Asked = struct {
    root: *tree.Node,
    /// See `flags.Built`.
    column_set: ?[]const []const u8 = null,
    /// See `tree.mentioned`.
    names: ?[]const []const u8,
};

/// `limit`: one that is given beside the text.
pub fn parse(arena: std.mem.Allocator, programs: *Programs, text: Text, limit: ?usize, admitted: ?admit.Admit) !Asked {
    switch (text) {
        .sql => |sql| {
            const root = try admit.parseOne(arena, programs.parse, sql, admitted);
            if (limit) |most| try tree.attachLimit(arena, programs.parse, root, most);
            return .{ .root = root, .names = try tree.mentioned(arena, root, null) };
        },
        .flags => |given| {
            var asked = given;
            if (limit) |most| {
                if (asked.limit != null) return error.LimitConflict;
                asked.limit = most;
            }
            programs.rules = Programs.Rules.flags;
            const built = try flags.build(arena, programs.parse, asked, programs.diag);
            return .{ .root = built.node, .column_set = built.column_set, .names = try tree.mentioned(arena, built.node, built.column_set) };
        },
    }
}
