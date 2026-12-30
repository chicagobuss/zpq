//! Which rows of a row group its page index rules out. Each page is judged like a small row group of its own, so the
//! rules for NULL, NaN, writers and cut bounds are those that hold for a row group's statistics.
const std = @import("std");
const C = @import("../contract.zig");
const parquet = @import("parquet.zig");
const Segment = @import("cuts.zig").Segment;
const schema = @import("../../core/schema.zig");
const thrift = @import("../../core/thrift.zig");
const stats = @import("../../core/parquet/statistics.zig");
const writer_stats = @import("../../core/parquet/writer_statistics.zig");
const A = std.mem.Allocator;

/// The rows from `from` up to `to`.
pub const Range = struct { from: usize, to: usize };

/// The first row of each page of a column that has ruled out rows, as its index says. Behind `last` it doesn't matter
/// which rows a page has: there the last page ends that may have a wanted one.
pub const Begins = struct { column: C.ColumnId, rows: []const usize = &.{}, last: usize = 0 };

/// Fewer rows than this in a row aren't worth an end of a tile.
const least = 256;

/// The rows that a cut leaves none of, in order and from `a`. An index that isn't in `file`, is damaged or contradicts
/// itself rules nothing out. Whoever reads the pages can compare them with what `begins` gets.
pub fn ruledOut(
    a: A,
    brief: A,
    g: parquet.RowGroup,
    file: parquet.Parts,
    cuts: []const C.Cut,
    begins: ?*[]Begins,
) ![]const Range {
    var asked: std.ArrayList(Begins) = .empty;
    var out: std.ArrayList(Range) = .empty;
    for (cuts, 0..) |cut, i| {
        if (!asks(cut)) continue;
        const id = cut.column.id;
        for (cuts[0..i]) |before| {
            if (asks(before) and before.column.id == id) break;
        } else {
            const before = out.items.len;
            var own = try ofColumn(brief, g, file, id, cuts, &out);
            if (begins == null or out.items.len == before) continue;
            own.rows = try a.dupe(usize, own.rows);
            try asked.append(brief, own);
        }
    }
    if (begins) |to| to.* = try a.dupe(Begins, asked.items);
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

/// The rows between those that are wanted by their places, which ascend and are all different. `first` is the place of
/// the first of the row group's `rows`.
pub fn between(a: A, wanted: []const i64, first: i64, rows: usize) ![]const Range {
    var out: std.ArrayList(Range) = .empty;
    var from: usize = 0;
    for (@import("cuts.zig").theirs(wanted, first, rows)) |place| {
        const at: usize = @intCast(place - first);
        if (worth(.{ .from = from, .to = at })) try out.append(a, .{ .from = from, .to = at });
        from = at + 1;
    }
    if (worth(.{ .from = from, .to = rows })) try out.append(a, .{ .from = from, .to = rows });
    return out.items;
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
    _ = try ofColumn(a, g, file, id, cuts, &out);
    return out.items.len > 0;
}

/// Returns nothing about the pages if the index isn't asked.
fn ofColumn(
    a: A,
    g: parquet.RowGroup,
    file: parquet.Parts,
    id: C.ColumnId,
    cuts: []const C.Cut,
    out: *std.ArrayList(Range),
) !Begins {
    var it: Begins = .{ .column = id };
    if (id.index() >= g.rg.columns.items.len) return it;
    const chunk = g.rg.columns.items[id.index()];
    const cm = chunk.meta_data orelse return it;
    var own: std.ArrayList(C.Cut) = .empty;
    for (cuts) |cut| if (asks(cut) and cut.column.id == id) try own.append(a, cut);
    if (g.segment.judge(own.items) == .every) return it;

    const values = try indexOf(schema.ColumnIndex, a, file, chunk.column_index_offset, chunk.column_index_length) orelse
        return it;
    const rows = try indexOf(schema.OffsetIndex, a, file, chunk.offset_index_offset, chunk.offset_index_length) orelse
        return it;
    const element = g.meta.storedSchema(cm.leaf) orelse return it;
    const levels = g.meta.storedLevels(cm.leaf) orelse return it;
    if (levels.max_rep > 0) return it;
    if (!stats.pageIndexWriterUsable(&values, cm, element, g.meta)) return it;
    if (!stats.pageIndexIsPlausible(&values, &rows, cm, element, levels, g.rg.num_rows, .corroborated)) return it;
    var ctx = writer_stats.chunkContext(cm, g.meta);
    ctx.trust_unknown = g.meta.trust_unknown;
    const pol = writer_stats.policy(g.meta.created_by, cm.type, element, ctx);

    // Row groups of one page each, with nothing in them but this column.
    const all = try a.alloc(schema.ColumnChunk, id.index() + 1);
    @memset(all, .{ .file_path = null, .file_offset = 0, .meta_data = null });
    const one = &all[id.index()];
    one.* = chunk;
    var page: schema.RowGroup = .{ .columns = .fromOwnedSlice(all), .total_byte_size = 0, .num_rows = 0 };
    const whole: schema.Statistics = cm.statistics orelse .{};
    const pages = rows.page_locations.items;
    const begins = try a.alloc(usize, pages.len);
    for (begins, pages) |*row, at| row.* = @intCast(at.first_row_index);
    for (begins, 0..) |from, i| {
        const to: usize = if (i + 1 < pages.len) begins[i + 1] else g.segment.rows;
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
            .null_count = blk: {
                const raw_nc: ?i64 = if (nothing)
                    page.num_rows
                else if (values.null_counts) |each|
                    each.items[i]
                else
                    null;
                break :blk if (pol.acceptsNullCount(raw_nc)) raw_nc else null;
            },
            .nan_count = if (whole.nan_count == 0) 0 else if (values.nan_counts) |each| each.items[i] else null,
        };
        const small: Segment = .{ .n = 0, .rows = to - from, .footer = .{ .meta = g.meta, .rg = &page } };
        if (small.judge(own.items) == .none) try out.append(a, .{ .from = from, .to = to }) else it.last = to;
    }
    it.rows = begins;
    return it;
}

pub fn indexOf(comptime T: type, a: A, file: parquet.Parts, offset: ?i64, len: ?i32) !?T {
    var reader: thrift.Reader = .init(file.stated(offset, len) orelse return null);
    return T.read(a, &reader) catch |err| if (err == error.OutOfMemory) error.OutOfMemory else null;
}
