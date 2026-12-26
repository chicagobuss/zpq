//! Duplicate-name check for formats that flatten `avg_state(x)` into `<name>__sum` and `<name>__count` columns
//! (CSV, Parquet, Arrow, and libzpq Arrow streams). JSON and NDJSON keep `avg_state(x)` as one object under `<name>`
//! and never collide on `__sum` / `__count`.
const std = @import("std");
const C = @import("../contract.zig");
const Diag = @import("../../core/diag.zig").Diag;

fn eqlSuffixedIgnoreCase(name: []const u8, prefix: []const u8, suffix: []const u8) bool {
    return name.len == prefix.len + suffix.len and
        std.ascii.eqlIgnoreCase(name[0..prefix.len], prefix) and
        std.ascii.eqlIgnoreCase(name[prefix.len..], suffix);
}

/// Whether `other` collides with either expanded column (`<avg_name>__sum`, `<avg_name>__count`) of an `avg_state`.
pub fn matchesExpanded(avg_name: []const u8, other: []const u8) bool {
    return eqlSuffixedIgnoreCase(other, avg_name, "__sum") or
        eqlSuffixedIgnoreCase(other, avg_name, "__count");
}

/// Refuses expanded `avg_state` column-name collisions (ASCII case-insensitive) with `DuplicateOutputColumn`, setting
/// `diag.column` to the colliding flattened name. Non-`avg_state` pairs are left to `bind.zig:selectList` and
/// `shape.of` so single-table `SELECT *` columns differing only by case continue to work.
pub fn check(diag: ?*Diag, shape: ?[]const C.Bound.Shape) error{DuplicateOutputColumn}!void {
    const all = shape orelse return;
    for (all, 0..) |one, i| for (all[0..i]) |other| {
        if (one.is != .avg_state and other.is != .avg_state) continue;
        if (one.is == .avg_state and other.is == .avg_state) {
            if (std.ascii.eqlIgnoreCase(other.name, one.name)) {
                Diag.setColumn(diag, one.name);
                return error.DuplicateOutputColumn;
            }
            continue;
        }
        if (other.is == .avg_state) {
            if (matchesExpanded(other.name, one.name)) {
                Diag.setColumn(diag, one.name);
                return error.DuplicateOutputColumn;
            }
        } else {
            var buf: [256]u8 = undefined;
            if (eqlSuffixedIgnoreCase(other.name, one.name, "__sum")) {
                Diag.setColumn(diag, std.fmt.bufPrint(&buf, "{s}__sum", .{one.name}) catch other.name);
                return error.DuplicateOutputColumn;
            }
            if (eqlSuffixedIgnoreCase(other.name, one.name, "__count")) {
                Diag.setColumn(diag, std.fmt.bufPrint(&buf, "{s}__count", .{one.name}) catch other.name);
                return error.DuplicateOutputColumn;
            }
        }
    };
}

/// Returns an arena-owned copy of the first colliding expanded `avg_state` column name, or null if all names are distinct.
pub fn firstDuplicate(arena: std.mem.Allocator, shape: ?[]const C.Bound.Shape) error{OutOfMemory}!?[]const u8 {
    var diag: Diag = .{};
    check(&diag, shape) catch return try arena.dupe(u8, diag.column.get());
    return null;
}

test "flat_names: refuses expanded avg_state collisions and allows distinct pairs" {
    const t = std.testing;
    const col: C.Bound.Shape = .{ .name = "a__count", .is = .{ .column = .{ .slot = 2, .nullable = false } } };
    const col_sum: C.Bound.Shape = .{ .name = "a__sum", .is = .{ .column = .{ .slot = 2, .nullable = false } } };
    const col_ci: C.Bound.Shape = .{ .name = "A__COUNT", .is = .{ .column = .{ .slot = 2, .nullable = false } } };
    const col_sum_ci: C.Bound.Shape = .{ .name = "A__SUM", .is = .{ .column = .{ .slot = 2, .nullable = false } } };
    const grp: C.Bound.Shape = .{ .name = "a__count", .is = .{ .group = .{ .there = null, .fields = &.{} } } };
    const avg_a: C.Bound.Shape = .{ .name = "a", .is = .{ .avg_state = .{ .sum = 0, .count = 1 } } };
    const avg_a2: C.Bound.Shape = .{ .name = "A", .is = .{ .avg_state = .{ .sum = 0, .count = 1 } } };
    const avg_count: C.Bound.Shape = .{ .name = "a__count", .is = .{ .avg_state = .{ .sum = 0, .count = 1 } } };
    const avg_sum: C.Bound.Shape = .{ .name = "a__sum", .is = .{ .avg_state = .{ .sum = 0, .count = 1 } } };
    const avg_space: C.Bound.Shape = .{ .name = "a b", .is = .{ .avg_state = .{ .sum = 0, .count = 1 } } };
    const col_space: C.Bound.Shape = .{ .name = "a b__count", .is = .{ .column = .{ .slot = 2, .nullable = false } } };
    const avg_bare: C.Bound.Shape = .{ .name = "avg_state", .is = .{ .avg_state = .{ .sum = 0, .count = 1 } } };
    const col_bare: C.Bound.Shape = .{ .name = "avg_state__count", .is = .{ .column = .{ .slot = 2, .nullable = false } } };

    for ([_]struct { []const C.Bound.Shape, []const u8 }{
        .{ &.{ avg_a, col }, "a__count" },
        .{ &.{ avg_a, col_sum }, "a__sum" },
        .{ &.{ col, avg_a }, "a__count" },
        .{ &.{ col_sum, avg_a }, "a__sum" },
        .{ &.{ avg_a, col_ci }, "A__COUNT" },
        .{ &.{ avg_a, col_sum_ci }, "A__SUM" },
        .{ &.{ col_ci, avg_a }, "a__count" },
        .{ &.{ avg_a, grp }, "a__count" },
        .{ &.{ grp, avg_a }, "a__count" },
        .{ &.{ avg_space, col_space }, "a b__count" },
        .{ &.{ avg_bare, col_bare }, "avg_state__count" },
        .{ &.{ avg_a, avg_a2 }, "A" },
    }) |case| {
        var diag: Diag = .{};
        try t.expectError(error.DuplicateOutputColumn, check(&diag, case[0]));
        try t.expectEqualStrings(case[1], diag.column.get());
        const dup = (try firstDuplicate(t.allocator, case[0])).?;
        defer t.allocator.free(dup);
        try t.expectEqualStrings(case[1], dup);
    }

    // Allowed: null shape, distinct avg_state pairs ("a" and "a__count"/"a__sum"), and non-avg_state case variants.
    try check(null, null);
    try t.expectEqual(@as(?[]const u8, null), try firstDuplicate(t.allocator, null));
    for ([_][]const C.Bound.Shape{
        &.{ avg_a, avg_count },
        &.{ avg_a, avg_sum },
        &.{ .{ .name = "a", .is = .{ .column = .{ .slot = 0, .nullable = false } } }, .{ .name = "A", .is = .{ .column = .{ .slot = 1, .nullable = false } } } },
    }) |ok_shape| {
        var diag: Diag = .{};
        try check(&diag, ok_shape);
        try t.expectEqual(@as(?[]const u8, null), try firstDuplicate(t.allocator, ok_shape));
    }
}
