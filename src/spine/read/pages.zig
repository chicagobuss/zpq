//! Which rows of a row group its page index rules out. Each page is judged like a small row group of its own, so the
//! rules for NULL, NaN, writers and cut bounds are those that hold for a row group's statistics.
const std = @import("std");
const C = @import("../contract.zig");
const parquet = @import("parquet.zig");
const Segment = @import("cuts.zig").Segment;
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const stats = @import("../../core/parquet/statistics.zig");
const A = std.mem.Allocator;

/// The rows from `from` up to `to`.
pub const Range = struct { from: usize, to: usize };

/// Fewer rows than this in a row aren't worth an end of a tile.
const least = 256;

/// The rows that a cut leaves none of, in order and from `a`. An index that isn't in `file`, is damaged or contradicts
/// itself rules nothing out.
pub fn ruledOut(a: A, brief: A, g: parquet.RowGroup, file: parquet.Parts, cuts: []const C.Cut) ![]const Range {
    var out: std.ArrayList(Range) = .empty;
    for (cuts, 0..) |cut, i| {
        if (!asks(cut)) continue;
        const id = cut.column.id;
        for (cuts[0..i]) |before| {
            if (asks(before) and before.column.id == id) break;
        } else try ofColumn(brief, g, file, id, cuts, &out);
    }
    std.mem.sort(Range, out.items, {}, struct {
        fn before(_: void, x: Range, y: Range) bool {
            return x.from < y.from;
        }
    }.before);
    // Together, since several columns rule out rows and their pages end anywhere.
    var n: usize = 0;
    for (out.items) |one| {
        if (n > 0 and one.from <= out.items[n - 1].to) {
            out.items[n - 1].to = @max(out.items[n - 1].to, one.to);
            continue;
        }
        if (n > 0 and !worth(out.items[n - 1])) n -= 1;
        out.items[n] = one;
        n += 1;
    }
    if (n > 0 and !worth(out.items[n - 1])) n -= 1;
    return a.dupe(Range, out.items[0..n]);
}

fn worth(one: Range) bool {
    return one.to - one.from >= least;
}

/// Whether a cut can rule out a page. Keys that were found by reading the column are in every part of it.
pub fn asks(cut: C.Cut) bool {
    return cut == .column and !cut.column.seen and !(cut.column.set == .all and cut.column.keep_null);
}

/// Whether `ruledOut` has any row from the index of this column.
pub fn rulesOut(a: A, g: parquet.RowGroup, file: parquet.Parts, id: C.ColumnId, cuts: []const C.Cut) !bool {
    var out: std.ArrayList(Range) = .empty;
    try ofColumn(a, g, file, id, cuts, &out);
    return out.items.len > 0;
}

fn ofColumn(
    a: A,
    g: parquet.RowGroup,
    file: parquet.Parts,
    id: C.ColumnId,
    cuts: []const C.Cut,
    out: *std.ArrayList(Range),
) !void {
    if (id.index() >= g.rg.columns.items.len) return;
    const chunk = g.rg.columns.items[id.index()];
    const cm = chunk.meta_data orelse return;
    var own: std.ArrayList(C.Cut) = .empty;
    for (cuts) |cut| if (asks(cut) and cut.column.id == id) try own.append(a, cut);
    if (g.segment.judge(own.items) == .every) return;

    const values = try indexOf(schema.ColumnIndex, a, file, chunk.column_index_offset, chunk.column_index_length) orelse
        return;
    const rows = try indexOf(schema.OffsetIndex, a, file, chunk.offset_index_offset, chunk.offset_index_length) orelse
        return;
    const element = g.meta.storedSchema(cm.path_in_schema.items);
    const levels = g.meta.storedLevels(cm.path_in_schema.items);
    if (levels.max_rep > 0) return;
    if (!stats.pageIndexWriterUsable(&values, cm, element, g.meta.created_by)) return;
    if (!stats.pageIndexIsPlausible(&values, &rows, cm, element, levels, g.rg.num_rows, .corroborated)) return;

    // Row groups of one page each, with nothing in them but this column.
    const all = try a.alloc(schema.ColumnChunk, id.index() + 1);
    @memset(all, .{ .file_path = null, .file_offset = 0, .meta_data = null });
    const one = &all[id.index()];
    one.* = chunk;
    var page: schema.RowGroup = .{ .columns = .fromOwnedSlice(all), .total_byte_size = 0, .num_rows = 0 };
    const whole: schema.Statistics = cm.statistics orelse .{};
    const pages = rows.page_locations.items;
    for (pages, 0..) |at, i| {
        const from: usize = @intCast(at.first_row_index);
        const to: usize = if (i + 1 < pages.len) @intCast(pages[i + 1].first_row_index) else g.segment.rows;
        const nothing = values.null_pages.items[i];
        // No bound is written as an empty one, and among texts that would say that all of them are empty.
        const open = nothing or values.max_values.items[i].len == 0;
        page.num_rows = @intCast(to - from);
        one.meta_data.?.num_values = page.num_rows;
        one.meta_data.?.statistics = .{
            .min_value = if (open) null else values.min_values.items[i],
            .max_value = if (open) null else values.max_values.items[i],
            // The format lets a writer shorten these, and it doesn't say where one did.
            .is_min_value_exact = false,
            .is_max_value_exact = false,
            .null_count = if (nothing) page.num_rows else if (values.null_counts) |each| each.items[i] else null,
            .nan_count = if (whole.nan_count == 0) 0 else if (values.nan_counts) |each| each.items[i] else null,
        };
        const small: Segment = .{ .n = 0, .rows = to - from, .footer = .{ .meta = g.meta, .rg = &page } };
        if (small.judge(own.items) == .none) try out.append(a, .{ .from = from, .to = to });
    }
}

pub fn indexOf(comptime T: type, a: A, file: parquet.Parts, offset: ?i64, len: ?i32) !?T {
    var reader: thrift.Reader = .init(file.stated(offset, len) orelse return null);
    return T.read(a, &reader) catch |err| if (err == error.OutOfMemory) error.OutOfMemory else null;
}
