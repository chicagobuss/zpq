//! What the footers of all files together establish for the planner. Whatever one row group leaves open stays unknown:
//! a fact here may choose a plan, so none is an estimate. Which statistics count is `statistics.zig`'s decision.
const std = @import("std");
const C = @import("../contract.zig");
const counts = @import("counts.zig");
const cuts_of = @import("cuts.zig");
const Kept = @import("footer.zig").Kept;
const both = @import("footer.zig").both;
const best = @import("best.zig");
const snapshot = @import("snapshot.zig");
const schema = @import("../../core/schema.zig");
const dec_sum = @import("../../core/dec_sum.zig");
const decimal = @import("../../core/parquet/decimal.zig");
const stats = @import("../../core/parquet/statistics.zig");
const A = std.mem.Allocator;

/// Asked by the planner: see `C.Facts.About`.
pub const About = struct {
    a: A,
    brief: A,
    source: C.Source,
    files: []const snapshot.File,
    rows: u64,
    /// By column, once somebody has asked. A column that nothing is known of is in here too.
    known: []?C.ColumnFacts,

    /// The answers come from `a`. All that is taken from `brief` is given back before each of them.
    pub fn of(a: A, brief: A, source: C.Source, files: []const snapshot.File, rows: u64) !C.Facts.About {
        const s = try a.create(About);
        s.* = .{
            .a = a,
            .brief = brief,
            .source = source,
            .files = files,
            .rows = rows,
            .known = try a.alloc(?C.ColumnFacts, source.schema.len),
        };
        @memset(s.known, null);
        return .{ .ctx = s, .column = column, .left = left, .spares = spares };
    }

    fn column(ctx: *anyopaque, id: C.ColumnId) error{OutOfMemory}!C.ColumnFacts {
        const s: *About = @ptrCast(@alignCast(ctx));
        if (id.index() >= s.known.len) return .{};
        const known = &s.known[id.index()];
        if (known.* == null) known.* = s.workOut(@intCast(id.index())) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            // Statistics can be too damaged for this while the rows can still be read.
            else => .{},
        };
        return known.*.?;
    }

    fn workOut(s: *const About, id: u32) !C.ColumnFacts {
        // Its statistics are in an order that we don't know either.
        for (s.source.unsupported) |one| if (one.column.index() == id) return .{};
        for (s.files) |f| switch (f.format) {
            .parquet => |its| if (!its.footer.?.has(&.{id})) return .{},
            .csv => return .{},
        };
        counts.add(.columns_asked_about);
        var arena: std.heap.ArenaAllocator = .init(s.brief);
        defer arena.deinit();
        var sum: Sum = .{};
        defer sum.own.deinit(s.brief);
        var told: Told = .{};
        for (s.files) |f| {
            const footer = switch (f.format) {
                .parquet => |its| its.footer.?,
                .csv => return .{},
            };
            const table = try Kept.table(s.brief, footer.meta);
            defer s.brief.free(table);
            for (0..footer.kept.groups.len) |n| {
                // To keep its blocks it would make one of them, and nobody would hear that the limit had no room for that.
                _ = arena.reset(.free_all);
                const rg = try footer.kept.groupIn(table, arena.allocator(), footer.meta, n, &.{id});
                try sum.add(s.brief, footer.meta, &rg, id, s.source.schema[id]);
                if (s.source.trusted) try told.add(footer.meta, &rg, id, s.source.schema[id]);
            }
        }
        var out = sum.finish(s.source.schema[id].lane(), s.rows);
        if (s.source.trusted) out.told = .{ .nulls = told.nulls, .least = told.least, .greatest = told.greatest };
        return out;
    }

    fn left(ctx: *anyopaque, cuts: []const C.Cut) error{OutOfMemory}!C.Facts.Left {
        const s: *const About = @ptrCast(@alignCast(ctx));
        return s.countLeft(cuts) catch |err| switch (err) {
            error.OutOfMemory => error.OutOfMemory,
            else => .{ .least = 0, .most = s.rows },
        };
    }

    /// At most the rows of the row groups that no footer rules out, and at least those of the ones that it says pass.
    fn countLeft(s: *const About, cuts: []const C.Cut) !C.Facts.Left {
        var arena: std.heap.ArenaAllocator = .init(s.brief);
        defer arena.deinit();
        const ids = try s.brief.alloc(u32, cuts.len);
        defer s.brief.free(ids);
        const columns = s.asked(ids, cuts, null) orelse return .{ .least = 0, .most = s.rows };
        var out: C.Facts.Left = .{ .least = 0, .most = 0 };
        for (s.files) |f| {
            const footer = f.format.parquet.footer.?;
            const table = try Kept.table(s.brief, footer.meta);
            defer s.brief.free(table);
            for (0..footer.kept.groups.len) |at| {
                _ = arena.reset(.free_all);
                const rg = try footer.kept.groupIn(table, arena.allocator(), footer.meta, at, columns);
                const rows = std.math.cast(usize, rg.num_rows) orelse return error.BadMetadata;
                const segment: cuts_of.Segment = .{ .n = at, .rows = rows, .footer = .{ .meta = footer.meta, .rg = &rg } };
                const verdict = segment.judge(cuts);
                if (verdict != .none) out.most +|= rows;
                if (verdict == .every) out.least +|= rows;
            }
        }
        return out;
    }

    /// The columns of these cuts and `also`, ascending, in `ids`. Null if a footer can't be asked about one of them.
    fn asked(s: *const About, ids: []u32, cuts: []const C.Cut, also: ?C.ColumnId) ?[]const u32 {
        for (ids[0..cuts.len], cuts) |*id, cut| id.* = @intCast(cut.column.id.index());
        if (also) |id| ids[cuts.len] = @intCast(id.index());
        std.mem.sort(u32, ids, {}, std.sort.asc(u32));
        var n: usize = 0;
        for (ids) |id| if (n == 0 or id != ids[n - 1]) {
            ids[n] = id;
            n += 1;
        };
        const columns = ids[0..n];
        for (s.source.unsupported) |one| for (columns) |id| if (one.column.index() == id) return null;
        for (s.files) |f| switch (f.format) {
            .parquet => |its| if (!its.footer.?.has(columns)) return null,
            .csv => return null,
        };
        return columns;
    }

    fn spares(ctx: *anyopaque, search: C.Facts.Search, columns: []const C.ColumnId) error{OutOfMemory}!u64 {
        const s: *const About = @ptrCast(@alignCast(ctx));
        var arena: std.heap.ArenaAllocator = .init(s.brief);
        defer arena.deinit();
        return s.countSpared(arena.allocator(), search, columns) catch |err| switch (err) {
            error.OutOfMemory => error.OutOfMemory,
            else => 0,
        };
    }

    /// As if all row groups were of one size, and all columns compressed as well as the whole of the files is.
    fn countSpared(s: *const About, a: A, search: C.Facts.Search, columns: []const C.ColumnId) !u64 {
        const also = if (search.by) |by| by.column else null;
        const ids = try a.alloc(u32, search.cuts.len + @intFromBool(also != null));
        const read = s.asked(ids, search.cuts, also) orelse return 0;
        var brief: std.heap.ArenaAllocator = .init(a);
        var sort = search.by;
        if (sort) |*by| by.wanted = search.wanted;
        var looks: std.ArrayList(best.Look) = .empty;
        var groups: u64 = 0;
        var reached: usize = 0;
        var stored: u64 = 0;
        var unpacked: u64 = 0;
        var own: u64 = 0;
        for (s.files) |f| {
            const footer = f.format.parquet.footer.?;
            stored +|= f.len;
            for (footer.kept.columns, footer.kept.unpacked) |id, bytes| for (columns) |one| {
                if (one.index() == id) own +|= bytes orelse 0;
            };
            const table = try Kept.table(a, footer.meta);
            for (footer.kept.groups, 0..) |kept, at| {
                unpacked +|= std.math.cast(u64, kept.bytes) orelse return error.BadMetadata;
                _ = brief.reset(.retain_capacity);
                const rg = try footer.kept.groupIn(table, brief.allocator(), footer.meta, at, read);
                const rows = try kept.count();
                const own_footer: cuts_of.Footer = .{ .meta = footer.meta, .rg = &rg };
                const segment: cuts_of.Segment = .{ .n = at, .rows = rows, .footer = own_footer };
                groups += 1;
                if (sort) |by|
                    try looks.append(a, try .ahead(a, by, s.source.schema, segment, search.cuts))
                else
                    reached += @intFromBool(segment.judge(search.cuts) != .none);
            }
        }
        if (sort) |by| reached = try best.reach(a, by, s.source.schema, looks.items);
        const for_nothing = reached -| search.wanted;
        if (for_nothing == 0 or unpacked == 0) return 0;
        const its = @as(u128, own) * @min(stored, unpacked) / unpacked;
        return @intCast(its * for_nothing / groups);
    }
};

/// The same for answers. There are more rules for these than for a plan or for ruling rows out: a bound has to be a
/// value that is there, and what a footer leaves open or contradicts is unknown.
const Told = struct {
    nulls: ?u64 = 0,
    least: End = .none,
    greatest: End = .none,

    const End = C.ColumnFacts.Told.End;

    fn add(t: *Told, m: *const schema.FileMetaData, rg: *const schema.RowGroup, id: usize, field: C.Field) !void {
        const rows = std.math.cast(u64, rg.num_rows) orelse return error.BadMetadata;
        if (rows == 0) return;
        if (id >= rg.columns.items.len) return error.BadMetadata;
        const cm = rg.columns.items[id].meta_data orelse return error.BadMetadata;
        // As the file has them. `range` takes them to what the query reads the column as.
        const own = m.asStored();
        const st = stats.chunkStats(rg, id, &own, .plausible);
        const said: schema.Statistics = cm.statistics orelse .{};
        // In this file each row has a value then. A footer that counts NULLs all the same isn't one to answer with.
        const always = (own.storedLevels(cm.leaf) orelse return error.BadMetadata).max_def == 0;
        const nulls: ?u64 = if (always) 0 else if (st.null_count) |n| std.math.cast(u64, n) else null;
        const present = if (nulls) |n| rows - @min(n, rows) else rows;
        // Whoever gave a bound saw a value, whether we can read that bound or not.
        const any_bound = said.min_value != null or said.max_value != null or said.min != null or said.max != null;
        const nans: u64 = if (said.nan_count) |n| std.math.cast(u64, n) orelse std.math.maxInt(u64) else 0;
        if (always and (said.null_count orelse 0) != 0 or nans > present or present == 0 and any_bound) {
            // One of those claims is false, and nobody knows which.
            t.* = .{ .nulls = null, .least = .unknown, .greatest = .unknown };
            return;
        }
        t.nulls = if (t.nulls != null and nulls != null) try std.math.add(u64, t.nulls.?, nulls.?) else null;
        if (present == 0) return;

        var least: End = .unknown;
        var greatest: End = .unknown;
        if (range(field.meaning, rg, id, m, st)) |bounds| switch (bounds) {
            inline .int, .wide => |b| {
                least = .{ .whole = b.lower.? };
                greatest = .{ .whole = b.upper.? };
            },
            .double => |b| {
                // There are bounds, but every value is said to be a NaN.
                if (nans < present) least = .{ .double = b.lower.? };
                if (said.nan_count == 0) greatest = .{ .double = b.upper.? };
            },
            .bytes => {},
        };
        t.least = further(t.least, if (st.min_exact) least else .unknown, .lt);
        t.greatest = further(t.greatest, if (st.max_exact) greatest else .unknown, .gt);
    }

    /// The one of the two that is further out.
    fn further(one: End, other: End, out: std.math.Order) End {
        if (one == .unknown or other == .none) return one;
        if (other == .unknown or one == .none) return other;
        const order = switch (one) {
            .whole => |x| std.math.order(x, other.whole),
            .double => |x| std.math.order(x, other.double),
            .none, .unknown => unreachable,
        };
        return if (order == out) one else other;
    }
};

/// What all row groups together say about one column. None of them has to stay for the next one, but for its bounds.
pub const Sum = struct {
    nulls: ?u64 = 0,
    texts: ?u64 = 0,
    room: ?u64 = 0,
    bounds: Bounds = .none,
    /// The bounds of each row group, if it is a column of whole numbers.
    own: std.ArrayList([2]i64) = .empty,

    pub fn add(
        s: *Sum,
        a: A,
        m: *const schema.FileMetaData,
        rg: *const schema.RowGroup,
        id: usize,
        field: C.Field,
    ) !void {
        const one = chunk(m, rg, id, field) orelse return error.BadMetadata;
        if (rg.num_rows == 0) return;
        const missing = one.nulls;
        s.nulls = if (s.nulls != null and missing != null) try std.math.add(u64, s.nulls.?, missing.?) else null;
        // A chunk of nothing but NULLs has no bounds, and takes nothing away from the others'.
        if (missing == @as(u64, @intCast(rg.num_rows))) return;
        s.texts = both(s.texts, one.texts);
        s.room = both(s.room, roomIn(m, &rg.columns.items[id].meta_data.?));
        const own: ?[2]i128 = if (one.bounds) |bounds| switch (bounds) {
            .int => |b| .{ b.lower.?, b.upper.? },
            .wide => |b| .{ b.lower.?, b.upper.? },
            .double, .bytes => null,
        } else null;
        s.bounds.widen(own);
        if (own != null and field.lane() == .int) try s.own.append(a, .{ @intCast(own.?[0]), @intCast(own.?[1]) });
    }

    pub fn finish(s: *const Sum, lane: C.Lane, rows: u64) C.ColumnFacts {
        const bounds: ?[2]i128 = if (s.bounds == .is) s.bounds.is else null;
        return .{
            .distinct_upper = distinct(lane, bounds, rows -| (s.nulls orelse 0)),
            .room = s.room,
            .nulls = s.nulls,
            .texts = if (lane == .bytes) s.texts else null,
            .bounds = if (lane != .int or bounds == null) null else .{
                .lo = @intCast(bounds.?[0]),
                .hi = @intCast(bounds.?[1]),
            },
            .apart = lane == .int and bounds != null and areApart(s.own.items),
        };
    }

    /// Whether no two have more in common than an end. Sorts them.
    fn areApart(all: [][2]i64) bool {
        std.mem.sort([2]i64, all, {}, struct {
            fn before(_: void, x: [2]i64, y: [2]i64) bool {
                return if (x[0] == y[0]) x[1] < y[1] else x[0] < y[0];
            }
        }.before);
        return for (all[0..all.len -| 1], all[@min(1, all.len)..]) |x, y| {
            if (y[0] < x[1]) break false;
        } else true;
    }
};

/// What a footer says about one column of one row group. Null for what it leaves open.
pub const Chunk = struct {
    nulls: ?u64,
    nans: ?u64,
    bounds: ?C.Range,
    texts: ?u64,
};

pub fn chunk(m: *const schema.FileMetaData, rg: *const schema.RowGroup, id: usize, field: C.Field) ?Chunk {
    if (id >= rg.columns.items.len) return null;
    const cm = rg.columns.items[id].meta_data orelse return null;
    const st = stats.chunkStats(rg, id, m, .corroborated);
    // A column that can't be NULL needs no count.
    const nulls: ?i64 = if (field.nullable) st.null_count else 0;
    const nans: ?i64 = if (rg.columns.items[id].nan_free) 0 else if (cm.statistics) |s| s.nan_count else null;
    return .{
        .nulls = if (nulls) |n| std.math.cast(u64, n) else null,
        .nans = if (nans) |n| std.math.cast(u64, n) else null,
        .bounds = range(field.meaning, rg, id, m, st),
        .texts = if (cm.type == .BYTE_ARRAY) cm.byte_array_bytes else null,
    };
}

/// How many different values a chunk has at most. Some writers count them. Otherwise each stands in it at least once,
/// unless it is stored as a difference to another.
fn roomIn(m: *const schema.FileMetaData, cm: *const schema.ColumnMetaData) ?u64 {
    if (cm.type == .BOOLEAN) return 2;
    if (cm.statistics) |s| if (s.distinct_count) |n| if (n > 0) return @intCast(n);
    for (cm.encodings.items) |encoding| switch (encoding) {
        .PLAIN, .PLAIN_DICTIONARY, .RLE_DICTIONARY, .RLE, .BIT_PACKED => {},
        else => return null,
    };
    const each: u64 = switch (cm.type) {
        .BOOLEAN => unreachable,
        .INT32, .FLOAT, .BYTE_ARRAY => 4,
        .INT64, .DOUBLE => 8,
        .INT96 => 12,
        .FIXED_LEN_BYTE_ARRAY => len: {
            const stored = m.storedSchema(cm.leaf) orelse return null;
            break :len @max(1, std.math.cast(u64, stored.element.type_length orelse return null) orelse return null);
        },
    };
    const bytes = std.math.cast(u64, cm.total_uncompressed_size) orelse return null;
    return if (cm.encodings.items.len == 0 or bytes == 0) null else bytes / each;
}

const Bounds = union(enum) {
    none,
    unknown,
    is: [2]i128,

    fn widen(b: *Bounds, more: ?[2]i128) void {
        const r = more orelse {
            b.* = .unknown;
            return;
        };
        switch (b.*) {
            .unknown => {},
            .none => b.* = .{ .is = r },
            .is => |have| b.* = .{ .is = .{ @min(have[0], r[0]), @max(have[1], r[1]) } },
        }
    }
};

/// Trusted exact bounds of chunk `id` in settled integer/decimal units, carrying source-to-settled scaling and
/// widening (e.g. DECIMAL(9,1) raw `10` -> settled scale-2 `100`, unsigned INT32/INT64 using modern bounds only).
/// Returns null whenever physical bounds are absent or cannot prove settled lane order.
pub fn exactRange(
    rg: *const schema.RowGroup,
    id: usize,
    m: *const schema.FileMetaData,
    st: stats.ChunkStats,
) ?[2]i128 {
    if (id >= rg.columns.items.len) return null;
    const cm = rg.columns.items[id].meta_data orelse return null;
    const b = st.bounds orelse blk: {
        if (m.stored == null) return null;
        const own = m.asStored();
        break :blk stats.chunkStats(rg, id, &own, .corroborated).bounds orelse return null;
    };
    const settled_elem = m.settledSchema(cm.leaf) orelse return null;
    const stored = m.storedSchema(cm.leaf) orelse return null;
    const raw = storedExactRange(cm, stored.element, b) orelse return null;

    if (decimal.kindFromSchema(&settled_elem)) |to_dec| {
        const from_scale: i32 = if (decimal.kindFromSchema(&stored.element)) |from_dec| from_dec.scale else 0;
        if (to_dec.scale < from_scale or to_dec.scale - from_scale > dec_sum.max_precision) return null;
        const shift: u8 = @intCast(to_dec.scale - from_scale);
        if (shift == 0) return raw;
        const factor = dec_sum.pow10(shift);
        const lo = std.math.mul(i128, raw[0], factor) catch return null;
        const hi = std.math.mul(i128, raw[1], factor) catch return null;
        return .{ lo, hi };
    }
    return raw;
}

fn storedExactRange(cm: schema.ColumnMetaData, elem: schema.SchemaElement, b: stats.Bounds) ?[2]i128 {
    if (decimal.kindFromSchema(&elem)) |k| {
        const lo = decimal.statToI128(b.min, k) orelse return null;
        const hi = decimal.statToI128(b.max, k) orelse return null;
        return .{ lo, hi };
    }
    if (schema.isUnsignedInt(elem)) {
        // Ignore deprecated signed min/max on unsigned columns: only modern min_value/max_value use unsigned order.
        const s = cm.statistics orelse return null;
        if (s.min_value == null or s.max_value == null) return null;
        return switch (cm.type) {
            .INT32 => if (b.min.len == 4 and b.max.len == 4) .{
                std.mem.readInt(u32, b.min[0..4], .little),
                std.mem.readInt(u32, b.max[0..4], .little),
            } else null,
            .INT64 => if (b.min.len == 8 and b.max.len == 8) .{
                std.mem.readInt(u64, b.min[0..8], .little),
                std.mem.readInt(u64, b.max[0..8], .little),
            } else null,
            else => null,
        };
    }
    if (!stats.signedIntOrder(elem)) return null;
    return switch (cm.type) {
        .INT32 => if (b.min.len == 4 and b.max.len == 4) .{
            std.mem.readInt(i32, b.min[0..4], .little),
            std.mem.readInt(i32, b.max[0..4], .little),
        } else null,
        .INT64 => if (b.min.len == 8 and b.max.len == 8) .{
            std.mem.readInt(i64, b.min[0..8], .little),
            std.mem.readInt(i64, b.max[0..8], .little),
        } else null,
        else => null,
    };
}

fn range(
    meaning: C.Meaning,
    rg: *const schema.RowGroup,
    id: usize,
    m: *const schema.FileMetaData,
    st: stats.ChunkStats,
) ?C.Range {
    const cm = rg.columns.items[id].meta_data.?;
    switch (meaning.lane()) {
        .boolean => return null,
        .int => {
            const r = exactRange(rg, id, m, st) orelse return null;
            const lo = std.math.cast(i64, r[0]) orelse return null;
            const hi = std.math.cast(i64, r[1]) orelse return null;
            return .{ .int = .{ .lower = lo, .upper = hi } };
        },
        .wide => {
            const r = exactRange(rg, id, m, st) orelse return null;
            return .{ .wide = .{ .lower = r[0], .upper = r[1] } };
        },
        .double => {
            const b = st.bounds orelse return null;
            const stored = m.storedSchema(cm.leaf);
            const is_f16 = stored != null and schema.isFloat16(stored.?.element);
            const lo = number(cm.type, is_f16, b.min) orelse return null;
            const hi = number(cm.type, is_f16, b.max) orelse return null;
            if (std.math.isNan(lo) or std.math.isNan(hi)) return null;
            return .{ .double = .{ .lower = lo, .upper = hi } };
        },
        .bytes => {
            const b = st.bounds orelse return null;
            if (m.widened(cm.leaf) != null) return null;
            return .{ .bytes = .{ .lower = b.min, .upper = b.max } };
        },
    }
}

fn number(ty: schema.Type, is_f16: bool, v: []const u8) ?f64 {
    return switch (ty) {
        .FLOAT => if (v.len == 4) @as(f32, @bitCast(std.mem.readInt(u32, v[0..4], .little))) else null,
        .DOUBLE => if (v.len == 8) @bitCast(std.mem.readInt(u64, v[0..8], .little)) else null,
        .FIXED_LEN_BYTE_ARRAY => if (is_f16 and v.len == 2)
            @floatCast(@as(f16, @bitCast(std.mem.readInt(u16, v[0..2], .little))))
        else
            null,
        else => null,
    };
}

/// No more distinct values than rows that have one, nor than the bounds have room for.
fn distinct(lane: C.Lane, bounds: ?[2]i128, present: u64) u64 {
    if (lane == .boolean) return @min(2, present);
    const b = bounds orelse return present;
    const span: u128 = @bitCast(b[1] -% b[0]);
    return @min(std.math.lossyCast(u64, span) +| 1, present);
}

test "facts: row groups are apart if no two have more in common than an end, whatever lies between them" {
    const t = std.testing;
    const Case = struct { bool, []const [2]i64 };
    for ([_]Case{
        .{ true, &.{} },
        .{ true, &.{.{ 1, 9 }} },
        .{ true, &.{ .{ 5, 9 }, .{ 1, 5 }, .{ 5, 5 }, .{ 5, 5 } } },
        .{ true, &.{ .{ std.math.minInt(i64), -1 }, .{ 0, std.math.maxInt(i64) } } },
        // The gap is wider than what they have in common.
        .{ false, &.{ .{ 1, 10 }, .{ 9, 20 }, .{ 1000, 1001 } } },
        .{ false, &.{ .{ 1, 10 }, .{ 1, 10 }, .{ 1000, 1001 } } },
        .{ false, &.{ .{ 1, 10 }, .{ 3, 3 } } },
    }) |case| {
        var room: [4][2]i64 = undefined;
        @memcpy(room[0..case[1].len], case[1]);
        try t.expectEqual(case[0], Sum.areApart(room[0..case[1].len]));
    }
}
