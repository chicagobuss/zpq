//! The lowest and highest whole number that a column has in each row group, for whoever divides a table by it.
const std = @import("std");
const c = @import("../contract.zig");
const facts = @import("facts.zig");
const snapshot = @import("snapshot.zig");
const Kept = @import("footer.zig").Kept;

const A = std.mem.Allocator;
const Span = c.KeysPlan.Span;

/// Of each of the source's files, the keys of its row groups. Fails if the footers don't say.
pub fn of(a: A, brief: A, source: c.Source, key: c.ColumnId) ![]const []const Span {
    const id = key.index();
    var field = source.schema[id];
    if (field.meaning != .int or !field.meaning.int.signed or field.meaning.int.bits > 64)
        return error.AlignedJoinKeyType;
    // A count of the NULLs has to be there.
    field.nullable = true;
    const files = (snapshot.all(source) orelse return error.AlignedJoinMissingStats).files;
    const out = try a.alloc([]const Span, files.len);
    var arena: std.heap.ArenaAllocator = .init(brief);
    defer arena.deinit();
    for (files, out) |file, *all| {
        const footer = switch (file.format) {
            .parquet => |its| its.footer,
            .csv => null,
        } orelse return error.AlignedJoinMissingStats;
        const table = try Kept.table(brief, footer.meta);
        defer brief.free(table);
        const spans = try a.alloc(Span, footer.kept.groups.len);
        for (spans, 0..) |*span, n| {
            _ = arena.reset(.retain_capacity);
            const group = try footer.kept.groupIn(table, arena.allocator(), footer.meta, n, &.{@intCast(id)});
            const known = facts.chunk(footer.meta, &group, id, field) orelse return error.AlignedJoinMissingStats;
            if (known.nulls != 0 or known.bounds == null or known.bounds.? != .int)
                return error.AlignedJoinMissingStats;
            const bounds = known.bounds.?.int;
            span.* = .{
                .lo = bounds.lower orelse return error.AlignedJoinMissingStats,
                .hi = bounds.upper orelse return error.AlignedJoinMissingStats,
            };
        }
        all.* = spans;
    }
    return out;
}
