const std = @import("std");
const t = std.testing;
const A = std.mem.Allocator;
const C = @import("../contract.zig");
const read = @import("../read.zig");
const parquet = @import("parquet.zig");
const rows = @import("../work/rows.zig");
const schema = @import("../../core/schema.zig");
const ledger = @import("../../core/ledger.zig");
const decimal = @import("../../core/parquet/decimal.zig");
const column_view = @import("../../core/parquet/column_view.zig");
const SliceReader = @import("../../core/consumer/slice_reader.zig").SliceReader;
const RGSrc = @import("../../core/consumer/types.zig").RGSrc;
const Page = @import("feed.zig").Page;
const Feeds = @import("feed.zig").Feeds;
const From = @import("tiles.zig").From;
const Tiles = @import("tiles.zig").Tiles;
const Scratch = @import("../../core/scratch.zig").Scratch;

/// For tests of readers whose plans have no filter to evaluate.
pub const none: C.Evaluator = .{ .ctx = undefined, .evaluate = noProgram };
fn noProgram(_: *const anyopaque, _: C.ProgramId, _: C.Tile, _: C.Lease) anyerror!C.Column {
    return error.UnknownExpression;
}

/// Also for tests: every program is a condition that all rows meet.
pub const all_pass: C.Evaluator = .{ .ctx = undefined, .evaluate = allPass };
fn allPass(_: *const anyopaque, _: C.ProgramId, tile: C.Tile, lease: C.Lease) anyerror!C.Column {
    const yes = try lease.allocator.alloc(bool, tile.len);
    @memset(yes, true);
    return .{ .data = .{ .boolean = yes } };
}

pub const File = struct {
    name: []const u8,
    bytes: []u8,
    meta: *const schema.FileMetaData,
    columns: []const C.ReadSlot,
    all: [1]parquet.Span,

    pub fn open(a: A, name: []const u8) !File {
        const path = try std.fmt.allocPrint(a, "ci/fixtures/parquet/{s}", .{name});
        const src = try read.describe(null, a, t.allocator, null, path);
        const meta = try @import("footer_tools.zig").whole(a, path);
        var columns: std.ArrayList(C.ReadSlot) = .empty;
        for (src.schema, 0..) |_, id| {
            // What the tiles are compared with (`wholeColumn`) has one value per row.
            if (meta.storedLevels(.of(id))) |its| if (its.max_rep > 0) continue;
            for (src.unsupported) |u| {
                if (u.column.index() == id) break;
            } else try columns.append(a, .of(id));
        }
        const bytes = try @import("../../local_fs.zig").readFile(a, path);
        return .{
            .name = name,
            .bytes = bytes,
            .all = .{.{ .start = 0, .len = bytes.len }},
            .meta = meta,
            .columns = columns.items,
        };
    }
    pub fn parts(f: *const File) From {
        return .{ .parts = .{ .spans = f.all[0..1], .bytes = f.bytes } };
    }
    pub fn group(f: File, a: A, plan: C.ReadPlan, n: usize) !parquet.RowGroup {
        return .init(a, f.meta, n, &f.meta.row_groups.items[n], f.bytes.len, plan);
    }
};

/// The rows of one row group as text, and the error that ended them.
pub const Text = struct {
    out: std.ArrayList(u8) = .empty,
    /// Where each row begins.
    starts: std.ArrayList(usize) = .empty,
    failed: ?anyerror = null,
    ids: usize = 0,
    parts: usize = 0,

    pub fn add(d: *Text, a: A, x: C.Tile) !void {
        try t.expectEqual(d.starts.items.len, x.first);
        for (x.columns) |col| if (col.data == .dictionary) {
            if (col.data.dictionary.id != null) d.ids += 1;
        };
        for (0..x.len) |i| {
            try d.starts.append(a, d.out.items.len);
            for (x.columns) |col| {
                const v = rows.value(col, i) orelse {
                    try d.out.appendSlice(a, "NULL|");
                    continue;
                };
                switch (v) {
                    // In one file every row has 100 KB of text.
                    .bytes => |b| if (b.len > 256)
                        try d.out.print(a, "{d}:{x}|", .{ b.len, std.hash.Wyhash.hash(0, b) })
                    else
                        try d.out.print(a, "{x}|", .{b}),
                    .double => |f| try d.out.print(a, "{x}|", .{@as(u64, @bitCast(f))}),
                    inline else => |other| try d.out.print(a, "{}|", .{other}),
                }
            }
            try d.out.append(a, '\n');
        }
    }
    /// The row group decoded at once.
    fn whole(a: A, f: File, g: parquet.RowGroup, plan: C.ReadPlan) !Text {
        var d: Text = .{};
        const cols = try a.alloc(C.Column, plan.columns.len);
        for (cols, plan.columns) |*col, slot| col.* = wholeColumn(a, f, g, slot.column.id) catch |err| {
            d.failed = err;
            return d;
        };
        for (cols, plan.columns) |*col, slot| if (slot.column.wants == .presence) {
            const yes = try a.alloc(bool, g.segment.rows);
            @memset(yes, true);
            col.data = .{ .boolean = yes };
        };
        try d.add(a, .{ .columns = cols, .len = g.segment.rows, .segment = g.segment.n, .first = 0 });
        return d;
    }
    /// The same in tiles of at most `most` rows, from row `from` on. All rows before it are left empty.
    pub fn tiles(a: A, f: File, g: parquet.RowGroup, plan: C.ReadPlan, most: usize, from: usize) !Text {
        return rowsOf(a, f.parts(), g, plan, most, from);
    }
    /// With the pages coming one by one, and `room` bytes of them held at a time.
    fn fed(a: A, f: File, g: parquet.RowGroup, plan: C.ReadPlan, most: usize, from: usize, room: usize) !Text {
        const feeds: *Feeds = try .init(t.allocator, .{ .mapped = f.bytes }, g, plan, room, .full);
        defer feeds.deinit();
        return rowsOf(a, .{ .feeds = feeds }, g, plan, most, from);
    }
    fn rowsOf(a: A, file: From, g: parquet.RowGroup, plan: C.ReadPlan, most: usize, from: usize) !Text {
        var d: Text = .{};
        for (0..from) |_| try d.starts.append(a, 0);
        var x: Tiles = .init(.{ .allocator = t.allocator, .bytes = 64 << 20, .rows = most }, 1, none);
        defer x.deinit();
        var scratch: Scratch = .of(t.allocator, 64 << 20, 1);
        defer scratch.deinit();
        while (d.starts.items.len < g.segment.rows) {
            scratch.clear();
            const step = x.offer(&scratch, g, file, plan, d.starts.items.len, &.{}) catch |err| {
                d.failed = err;
                break;
            };
            const tile = step.next.offer.tile;
            try t.expectEqual(tile.len, step.rows);
            try t.expect(tile.len <= most and tile.first % most + tile.len <= most);
            d.parts += 1;
            try d.add(a, tile);
        }
        return d;
    }
};

/// Reference decode of every row in a column via SliceReader, placed in the lane the steps read.
fn wholeColumn(a: A, f: File, g: parquet.RowGroup, id: C.ColumnId) !C.Column {
    const n = g.segment.rows;
    const cm = g.rg.columns.items[id.index()].meta_data orelse return error.BadMetadata;
    const settled = g.meta.settledSchema(cm.leaf) orelse return error.BadMetadata;
    const meaning = @import("describe.zig").meaningOf(&settled) orelse return error.UnsupportedColumn;
    const own = g.meta.storedSchema(cm.leaf) orelse return error.BadMetadata;
    if (cm.num_values != g.rg.num_rows) return error.ColumnRowCountMismatch;
    const all: RGSrc = .{ .bytes = f.bytes, .byte_origin = 0 };
    var reader = (try SliceReader.init(a, t.allocator, g.rg, g.meta, all, id.index(), .{ .encoded = false })) orelse
        return error.UnsupportedColumn;
    defer reader.deinit();
    const exact_times = cm.type == .INT96 and !own.element.isNullType();
    if (exact_times) {
        reader.dec = null;
        reader.int96 = false;
    }
    const got = try reader.next(a, n);
    // From the 12 bytes themselves: 64 bits of nanoseconds don't reach every year.
    const col: column_view.Column = if (!exact_times) got else blk: {
        const int96 = @import("../../core/parquet/int96.zig");
        const times = try a.alloc(i128, n);
        for (times, got.string.values) |*to, v| to.* = if (v.len == 0) 0 else int96.int96ToNanos(v);
        break :blk .{ .i128 = .{
            .values = times,
            .def_levels = got.string.def_levels,
            .max_def = got.string.max_def,
            .has_nulls = got.string.has_nulls,
        } };
    };
    switch (col) {
        inline else => |c, tag| {
            if (own.element.isNullType()) {
                for (c.def_levels orelse return error.UnexpectedPage) |d| if (d >= c.max_def) return error.UnexpectedPage;
                return parquet.nulls(a, meaning.lane(), n);
            }
            const valid = try parquet.validity(a, c.def_levels, c.max_def, n);
            const values: C.Plain = if (decimal.kindFromSchema(&settled)) |k|
                if (tag == .f64) try decimalPlain(a, k.precision <= 18, c.unscaled orelse return error.UnsupportedColumn, valid) else return error.BadColumn
            else
                try plain(a, tag, c.values, valid, schema.isUnsignedIntTo32(settled), schema.isUnsignedInt64(settled));
            try t.expectEqual(meaning.lane(), std.meta.activeTag(values));
            switch (values) {
                inline else => |v, lane| {
                    return .{ .valid = valid, .data = @unionInit(@FieldType(C.Column, "data"), @tagName(lane), v) };
                },
            }
        },
    }
}

fn decimalPlain(a: A, narrow: bool, exact: column_view.Exact, valid: []const u64) !C.Plain {
    if (narrow) {
        return switch (exact) {
            .i64 => |vals| .{ .int = vals },
            .i32 => |vals| blk: {
                const out = try a.alloc(i64, vals.len);
                for (out, vals, 0..) |*dst, v, i| if (C.isSet(valid, i)) {
                    dst.* = v;
                } else {
                    dst.* = 0;
                };
                break :blk .{ .int = out };
            },
            .i128 => |vals| blk: {
                const out = try a.alloc(i64, vals.len);
                for (out, vals, 0..) |*dst, v, i| if (C.isSet(valid, i)) {
                    dst.* = std.math.cast(i64, v) orelse return error.Overflow;
                } else {
                    dst.* = 0;
                };
                break :blk .{ .int = out };
            },
        };
    }
    return switch (exact) {
        .i128 => |vals| .{ .wide = vals },
        inline .i32, .i64 => |vals| blk: {
            const out = try a.alloc(i128, vals.len);
            for (out, vals, 0..) |*dst, v, i| if (C.isSet(valid, i)) {
                dst.* = v;
            } else {
                dst.* = 0;
            };
            break :blk .{ .wide = out };
        },
    };
}

fn plain(a: A, comptime tag: anytype, values: anytype, valid: []const u64, unsigned_32: bool, unsigned_64: bool) !C.Plain {
    return switch (tag) {
        .i64 => if (unsigned_64) blk: {
            const wide = try a.alloc(i128, values.len);
            for (wide, values, 0..) |*dst, v, i| dst.* = if (C.isSet(valid, i)) @as(u64, @bitCast(v)) else 0;
            break :blk .{ .wide = wide };
        } else .{ .int = values },
        .i128 => .{ .wide = values },
        .f64 => .{ .double = values },
        .string => .{ .bytes = values },
        .boolean => .{ .boolean = values },
        .i32 => blk: {
            const wide = try a.alloc(i64, values.len);
            for (wide, values, 0..) |*dst, v, i| {
                if (!C.isSet(valid, i)) {
                    dst.* = 0;
                } else if (unsigned_32) {
                    dst.* = @as(u32, @bitCast(v));
                } else {
                    dst.* = v;
                }
            }
            break :blk .{ .int = wide };
        },
        .f32 => blk: {
            const wide = try a.alloc(f64, values.len);
            for (wide, values, 0..) |*dst, v, i| dst.* = if (C.isSet(valid, i)) v else 0;
            break :blk .{ .double = wide };
        },
    };
}

/// Compares a file's tiles with its row groups decoded whole. Returns how many comparisons there were.
const Compared = struct {
    same: usize = 0,
    failed: usize = 0,
    ids: usize = 0,
    presence: usize = 0,
    /// Tiles with fewer rows than were gone through.
    short: usize = 0,
    /// Steps over rows that nobody asked for.
    passed: usize = 0,
    /// Any error will do, as long as there is one.
    lax: bool = false,

    fn all(seen: *Compared, f: File) !void {
        if (f.columns.len == 0) return;
        // What is compared goes after each plan: a wide file has many.
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        for ([_]@FieldType(C.ReadPlan, "mode"){ .codes, .decoded }) |mode| for (0..@min(f.meta.row_groups.items.len, 2)) |n| {
            // A damaged column would hide the others, so each is read alone, and then all are together.
            for (0..f.columns.len + 1) |k| {
                _ = arena.reset(.{ .retain_with_limit = 16 << 20 });
                const plan: C.ReadPlan = .{
                    .source = .of(0),
                    .columns = if (k < f.columns.len) f.columns[k..][0..1] else f.columns,
                    .mode = mode,
                };
                const g = f.group(a, plan, n) catch continue;
                if (g.segment.rows > 40_000) continue;
                errdefer std.debug.print("{s} column {d} group {d} {t}\n", .{ f.name, k, n, mode });
                const want: Text = try .whole(a, f, g, plan);
                var first: ?Text = null;
                for ([_]usize{ 16 << 10, 256, if (g.segment.rows <= 300) 1 else 32, 16 << 10, 1024 }, 0..) |most, i| {
                    const room: usize = if (i == 3) 1 else 5000;
                    const got: Text = if (i < 3)
                        try .tiles(a, f, g, plan, most, 0)
                    else
                        try .fed(a, f, g, plan, most, 0, room);
                    if (seen.lax) {
                        try t.expectEqual(want.failed == null, got.failed == null);
                    } else try t.expectEqual(want.failed, got.failed);
                    if (want.failed == null) {
                        try t.expectEqualStrings(want.out.items, got.out.items);
                    } else seen.failed += 1;
                    if (first) |one| {
                        try t.expectEqualStrings(one.out.items, got.out.items);
                    } else first = got;
                    seen.ids += got.ids;
                    seen.same += 1;
                }
                if (mode == .codes and want.failed == null and g.segment.rows > 0) try seen.levels(a, f, plan, n);
                if (want.failed == null and g.segment.rows > 0) try seen.few(a, f, plan, n, want);
            }
        };
    }

    /// The same rows if only some places are asked for, near each other or not. Of a tile that has few of them no more
    /// than the stretch around them comes out, and what is read next goes on in the right place.
    fn few(seen: *Compared, a: A, f: File, all_of: C.ReadPlan, n: usize, want: Text) !void {
        var g = try f.group(a, all_of, n);
        g.segment.first = 1000;
        const last = g.segment.rows - 1;
        for ([_][]const usize{
            &.{0}, &.{last}, &.{ last / 2, last / 2 + 1 }, &.{ 63, 64, 129, 700, 5000, 5001 }, &.{ 0, last },
        }) |asked| {
            var places: std.ArrayList(i64) = .empty;
            for (asked, 0..) |row, i| if (row <= last and (i == 0 or row > asked[i - 1]))
                try places.append(a, @intCast(1000 + row));
            defer Tiles.unknown = false;
            for ([_]usize{ 16 << 10, 256 }) |most| for ([_][2]bool{ .{ false, false }, .{ true, false }, .{ false, true } }) |how| {
                const fed = how[0];
                Tiles.unknown = how[1];
                const feeds: ?*Feeds = if (fed) try .init(t.allocator, .{ .mapped = f.bytes }, g, all_of, 1, .full) else null;
                defer if (feeds) |one| one.deinit();
                var x: Tiles = .init(.{ .allocator = t.allocator, .bytes = 64 << 20, .rows = most }, 1, none);
                defer x.deinit();
                var scratch: Scratch = .of(t.allocator, 64 << 20, 1);
                defer scratch.deinit();
                var got: Text = .{};
                var expected: std.ArrayList(u8) = .empty;
                var row: usize = 0;
                while (row <= last) {
                    scratch.clear();
                    const from: From = if (feeds) |one| .{ .feeds = one } else f.parts();
                    const step = try x.offer(&scratch, g, from, all_of, row, &.{.{ .positions = places.items }});
                    defer row += step.rows;
                    const tile = if (step.next == .offer) step.next.offer.tile else {
                        seen.passed += 1;
                        continue;
                    };
                    // Known rows that are far from each other don't share a tile.
                    if (!Tiles.unknown) for (0..tile.len / 512) |i| {
                        const some = tile.keep[8 * i ..][0..8];
                        try t.expect(std.mem.indexOfNone(u64, some, &.{0}) != null);
                    };
                    try t.expect(tile.first >= row and tile.first + tile.len <= row + step.rows);
                    seen.short += @intFromBool(tile.len < step.rows);
                    var one: Text = .{};
                    try one.add(a, .{ .columns = tile.columns, .len = tile.len });
                    for (0..tile.len) |i| if (C.isSet(tile.keep, i)) {
                        const at = tile.first + i;
                        const until = if (at < last) want.starts.items[at + 1] else want.out.items.len;
                        try expected.appendSlice(a, want.out.items[want.starts.items[at]..until]);
                        const end = if (i + 1 < tile.len) one.starts.items[i + 1] else one.out.items.len;
                        try got.out.appendSlice(a, one.out.items[one.starts.items[i]..end]);
                        try got.starts.append(a, at);
                    };
                }
                try t.expectEqual(places.items.len, got.starts.items.len);
                for (places.items, got.starts.items) |place, at| try t.expectEqual(place, @as(i64, @intCast(1000 + at)));
                try t.expectEqualStrings(expected.items, got.out.items);
            };
        }
    }

    /// Asked only which rows have a value, a column whose values can be read says that, also from the middle on.
    fn levels(seen: *Compared, a: A, f: File, values: C.ReadPlan, n: usize) !void {
        var plan = values;
        const slots = try a.dupe(C.ReadSlot, values.columns);
        for (slots) |*slot| slot.column.wants = .presence;
        plan.columns = slots;
        const g = try f.group(a, plan, n);
        const want: Text = try .whole(a, f, g, plan);
        for ([_]usize{ 0, g.segment.rows / 3, g.segment.rows - 1 }) |from| for ([_]usize{ 16 << 10, 256 }) |most| {
            for ([_]Text{ try .tiles(a, f, g, plan, most, from), try .fed(a, f, g, plan, most, from, 1) }) |got| {
                try t.expectEqual(null, got.failed);
                try t.expectEqualStrings(want.out.items[want.starts.items[from]..], got.out.items);
                seen.presence += 1;
            }
        };
    }
};

test "engine read: tiles hold the values of the whole row group, whatever their size, and fail where it does" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var dir = try std.Io.Dir.cwd().openDir(t.io, "ci/fixtures/parquet", .{ .iterate = true });
    defer dir.close(t.io);
    var files = dir.iterate();
    var seen: Compared = .{};
    while (try files.next(t.io)) |entry| {
        if (!std.mem.endsWith(u8, entry.name, ".parquet")) continue;
        _ = arena.reset(.retain_capacity);
        const f = File.open(arena.allocator(), entry.name) catch continue;
        try seen.all(f);
    }
    try t.expect(seen.same > 2000 and seen.failed > 10 and seen.ids > 100 and seen.presence > 1000);
    errdefer std.debug.print("{d} short, {d} passed\n", .{ seen.short, seen.passed });
    try t.expect(seen.short > 1000 and seen.passed > 1000);
}

test "engine read: which rows have a group comes out of one reading of a column below it" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const f: File = try .open(arena.allocator(), "struct_fields.parquet");
    const id: C.ReadSlot = .of(0);
    const x: C.ReadSlot = .of(3); // st.deep.x
    const st: C.ReadSlot = .{ .column = .{ .id = x.column.id, .wants = .{ .group = 1 } } };
    const deep: C.ReadSlot = .{ .column = .{ .id = x.column.id, .wants = .{ .group = 2 } } };
    const no_value: C.ReadSlot = .{ .column = .{ .id = .of(1), .wants = .{ .group = 1 } } }; // st, by way of st.a
    const required: C.ReadSlot = .{ .column = .{ .id = .of(7), .wants = .{ .group = 1 } } }; // req, by way of req.o
    // With how many columns are read for them.
    for ([_]struct { []const C.ReadSlot, usize }{
        .{ &.{ id, st, x, deep }, 2 },
        .{ &.{ deep, st, id }, 2 },
        .{ &.{ no_value, x, id, required, st }, 3 },
        .{ &.{ id, .{ .column = .{ .id = x.column.id, .wants = .presence } }, st, deep }, 2 },
        .{ &.{ id, required }, 1 },
    }) |case| for (0..3) |n| for ([_]usize{ 16 << 10, 64, 8 }) |most| for ([_]bool{ false, true }) |fed| for ([_]usize{ 0, 37 }) |from| {
        var own: std.heap.ArenaAllocator = .init(t.allocator);
        defer own.deinit();
        const a = own.allocator();
        const plan: C.ReadPlan = .{ .source = .of(0), .columns = case[0] };
        const g = try f.group(a, plan, n);
        try t.expectEqual(case[1], g.spans.len);
        const feeds: *Feeds = try .init(t.allocator, .{ .mapped = f.bytes }, g, plan, 1, .full);
        defer feeds.deinit();
        var tiles: Tiles = .init(.{ .allocator = t.allocator, .bytes = 64 << 20, .rows = most }, 1, none);
        defer tiles.deinit();
        var scratch: Scratch = .of(t.allocator, 64 << 20, 1);
        defer scratch.deinit();
        var at = from;
        while (at < g.segment.rows) {
            scratch.clear();
            const step = try tiles.offer(&scratch, g, if (fed) .{ .feeds = feeds } else f.parts(), plan, at, &.{});
            const tile = step.next.offer.tile;
            for (0..tile.len) |i| {
                const row = 100 * n + at + i;
                errdefer std.debug.print("row {d}\n", .{row});
                const has_st = row % 7 != 0 and n != 1;
                const has_deep = has_st and row % 4 != 0;
                const has_x = has_deep and row % 6 != 1;
                for (plan.columns, tile.columns) |slot, col| {
                    const got = rows.value(col, i);
                    const has = switch (slot.column.wants) {
                        .group => |names| if (slot.column.id == required.column.id) true else if (names == 1) has_st else has_deep,
                        else => slot.column.id == id.column.id or has_x,
                    };
                    try t.expectEqual(has, got != null);
                    if (got) |v| switch (slot.column.wants) {
                        .value => try t.expectEqual(if (slot.column.id == id.column.id) row else 10 * row, @as(usize, @intCast(v.int))),
                        else => try t.expect(v.boolean),
                    };
                }
            }
            at += step.rows;
        }
    };
    // Its number of names leaves out the column's own, and there is at least one.
    const a = arena.allocator();
    for ([_]C.ReadSlot{
        .{ .column = .{ .id = x.column.id, .wants = .{ .group = 0 } } },
        .{ .column = .{ .id = x.column.id, .wants = .{ .group = 3 } } },
        .{ .column = .{ .id = id.column.id, .wants = .{ .group = 1 } } },
    }) |slot| try t.expectError(error.BadColumn, f.group(a, .{ .source = .of(0), .columns = &.{slot} }, 0));
}

/// What the same column may be in the other files of a query.
const Other = enum {
    bigint,
    double,
    decimal,
    optional,
    null_type,
    /// Here it is the file read that has the type without values.
    from_null_type,

    fn of(o: Other, e: schema.SchemaElement) schema.SchemaElement {
        var x = e;
        x.repetition_type = .OPTIONAL;
        if (o == .optional) return x;
        x.converted_type = null;
        x.logical_type = null;
        x.logical_type_raw = &.{};
        if (o == .bigint or o == .double) x.type_length = null;
        switch (o) {
            .bigint => x.type = .INT64,
            .double => x.type = .DOUBLE,
            .decimal => {
                const k = @import("../../core/parquet/decimal.zig").kindFromSchema(&e);
                const scale = 2 + if (k) |one| one.scale else 0;
                const precision = @min(38, 4 + if (k) |one| one.precision else 20);
                x.type = .FIXED_LEN_BYTE_ARRAY;
                x.type_length = 16;
                x.logical_type = .{ .DECIMAL = .{ .scale = @intCast(scale), .precision = @intCast(precision) } };
            },
            .null_type, .from_null_type => x.logical_type = .UNKNOWN,
            .optional => unreachable,
        }
        return x;
    }
};

test "engine read: tiles hold a column's values in the type that all files agree on" {
    const column_types = @import("../../core/parquet/column_types.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    var converted: [@typeInfo(Other).@"enum".field_names.len]usize = @splat(0);
    var seen: Compared = .{};
    for ([_][]const u8{
        "sql_uints",
        "decimal_exact",
        "decimal_int_dictionary",
        "legacy_decimal_s2",
        "mixed_int96",
        "mixed_float16",
        "mixed_bigint",
        "mixed_null_type",
        "dba_flba_len6",
        "nullable_mix",
        "sql_epoch_limits",
        "lambda_int8",
        "decimal_int96_page_index",
        "sql_sign_decimal",
    }) |name| for (std.enums.values(Other)) |other| {
        _ = arena.reset(.retain_capacity);
        const a = arena.allocator();
        var f: File = try .open(a, try std.fmt.allocPrint(a, "{s}.parquet", .{name}));
        const elements = try a.dupe(schema.SchemaElement, f.meta.schema.items);
        for (elements) |*e| if (e.type != null) {
            e.* = other.of(e.*);
        };
        var far = f.meta.*;
        far.schema = .fromOwnedSlice(elements);
        far.schema_bytes = &.{};
        far.leaf_index = null;
        var near = f.meta.*;
        near.leaf_index = null; // it knows the schema from before
        const metas: [2]schema.FileMetaData = if (other == .from_null_type) .{ far, near } else .{ near, far };
        const settled = try column_types.settleAs(a, &metas, &.{});
        f.meta = &settled[0];
        for (f.columns) |slot| {
            if (f.meta.widened(.of(slot.column.id.index())) != null) converted[@backingInt(other)] += 1;
        }
        errdefer std.debug.print("{t}: ", .{other});
        // Values in a type that has none: decoded whole, some are taken for a page cut short.
        seen.lax = other == .from_null_type;
        try seen.all(f);
    };
    for (converted) |n| try t.expect(n > 0);
    try t.expect(seen.failed > 0 and seen.failed < seen.same / 2);
}

/// A file of nine columns, each with a page of 1024 rows and one of 476 in each row group.
pub fn paged(a: A) !File {
    return .open(a, "decimal_int96_page_index.parquet");
}
/// Where page `n` of the data pages of a column is.
pub fn page(f: File, g: parquet.RowGroup, plan: C.ReadPlan, slot: usize, n: usize) ![]u8 {
    const span = (try g.chunk(plan, slot, f.bytes.len)).?;
    var at = span.start;
    var left = n;
    while (true) {
        const p = try Page.read(f.bytes[at .. span.start + span.len]);
        if (!p.dictionary) {
            if (left == 0) return f.bytes[at..][0..p.size];
            left -= 1;
        }
        at += p.size;
    }
}

test "engine read: a page between wanted rows stays closed, but the next tile can need the last page" {
    const Few = struct {
        fn evaluate(_: *const anyopaque, _: C.ProgramId, tile: C.Tile, lease: C.Lease) !C.Column {
            const keep = try lease.allocator.alloc(bool, tile.len);
            @memset(keep, false);
            keep[0] = true;
            keep[350] = true;
            return .{ .data = .{ .boolean = keep } };
        }
    };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // The first file has 128-row pages spanning two mask words. In the second, a 40-row page
    // starts at 480 and holds the first wanted row of the second tile.
    for ([_]struct { []const u8, usize, usize }{
        .{ "filtered_records_ordered.parquet", 2, 1281 },
        .{ "topn_gather_a.parquet", 0, 1000 },
    }) |case| {
        const name, const slot, const base = case;
        const f: File = try .open(a, name);
        const plan: C.ReadPlan = .{
            .source = .of(0),
            .columns = f.columns[slot..][0..1],
            .filter = .{ .program = .of(0), .reads = &.{}, .only = &.{}, .implied = false },
        };
        const g = try f.group(a, plan, 1);
        var x: Tiles = .init(.{ .allocator = a, .bytes = 64 << 20, .rows = 512 }, 1, .{
            .ctx = undefined,
            .evaluate = Few.evaluate,
        });
        defer x.deinit();
        var scratch: Scratch = .of(a, 64 << 20, 1);
        defer scratch.deinit();
        for ([_]usize{ 0, 512 }) |from| {
            scratch.clear();
            const tile = (try x.offer(&scratch, g, f.parts(), plan, from, &.{})).next.offer.tile;
            const id = tile.columns[0];
            // The optional id has no NULLs. Only an unopened page supplies one.
            try t.expect(rows.value(id, 200) == null);
            for ([_]usize{ 0, 350 }) |i| try t.expectEqual(@as(i64, @intCast(base + from + i)), rows.value(id, i).?.int);
        }
    }
}

test "engine read: the rows before a damaged page come out, and the error only when it is asked for" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const f = try paged(a);
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = f.columns, .mode = .codes };
    const g = try f.group(a, plan, 0);
    const good: Text = try .tiles(a, f, g, plan, 16 << 10, 0);
    try t.expectEqual(1500, good.starts.items.len);
    // In the first column, one in the middle, and the last: those before it have then gone on.
    for ([_]usize{ 0, 4, f.columns.len - 1 }) |k| {
        const second = try page(f, g, plan, k, 1);
        const kept = try a.dupe(u8, second);
        @memset(second[0..8], 0xff);
        var why: ?anyerror = null;
        for ([_]usize{ 16 << 10, 1024, 512, 64, 1 }) |most| {
            for ([_]Text{ try .tiles(a, f, g, plan, most, 0), try .fed(a, f, g, plan, most, 0, 1) }) |got| {
                try t.expectEqual(1024, got.starts.items.len);
                try t.expectEqualStrings(good.out.items[0..good.starts.items[1024]], got.out.items);
                try t.expect(got.failed != null);
                if (why) |err| try t.expectEqual(err, got.failed.?);
                why = got.failed;
            }
        }
        @memcpy(second, kept);

        // Going on after a page that has nothing to say any more doesn't open it.
        const first = try page(f, g, plan, k, 0);
        const intact = try a.dupe(u8, first);
        const payload = first.len - first.len / 2;
        @memset(first[payload..], 0xff);
        const after: Text = try .tiles(a, f, g, plan, 256, 1024);
        try t.expectEqual(null, after.failed);
        try t.expectEqualStrings(good.out.items[good.starts.items[1024]..], after.out.items);
        @memcpy(first, intact);
    }
}

test "engine read: tiles go on from any row" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const f = try paged(a);
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = f.columns, .mode = .codes };
    const g = try f.group(a, plan, 1);
    const all: Text = try .tiles(a, f, g, plan, 16 << 10, 0);
    for ([_]usize{ 1, 63, 255, 256, 1023, 1024, 1025, 1499 }) |from| for ([_]usize{ 16 << 10, 256 }) |most| {
        for ([_]Text{ try .tiles(a, f, g, plan, most, from), try .fed(a, f, g, plan, most, from, 1) }) |got|
            try t.expectEqualStrings(all.out.items[all.starts.items[from]..], got.out.items);
    };
}

/// Two row groups of 20,000 rows. A page of texts has 8,193 of them, and the last text of the first is very long.
pub const texts = "text_page_ends.parquet";

test "engine read: however many rows the files before it claim to have, a row group can be read" {
    const Places = @import("cuts.zig").Places;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const f: File = try .open(a, "mixed_codec.parquet");
    const usual_plan: C.ReadPlan = .{ .source = .of(0), .columns = f.columns };
    const placed: C.ReadPlan = .{ .source = .of(0), .columns = try std.mem.concat(a, C.ReadSlot, &.{ f.columns[0..1], &.{.position} }) };
    const usual = try f.group(a, usual_plan, 0);
    const want: Text = try .tiles(a, f, usual, usual_plan, 64, 0);
    try t.expectEqual(null, want.failed);
    const n: i64 = @intCast(usual.segment.rows);
    try t.expect(n > 64);
    const most = std.math.maxInt(i64);
    // With one row more before it, its last row has no position any more, and without them all it is as ever.
    for ([_]i64{ most - n, most - n + 1, most - 65, most }) |before| {
        errdefer std.debug.print("{d} rows before it\n", .{before});
        var places: Places = .{};
        try t.expectEqual(0, places.take(before));
        var g = try f.group(a, usual_plan, 0);
        g.segment.first = places.take(n);
        const got: Text = try .tiles(a, f, g, usual_plan, 64, 0);
        try t.expectEqual(null, got.failed);
        try t.expectEqualStrings(want.out.items, got.out.items);
        const fits = before == most - n;
        try t.expectEqual(if (fits) before else null, g.segment.first);
        g = try f.group(a, placed, 0);
        g.segment.first = if (fits) before else null;
        const counted: Text = try .tiles(a, f, g, placed, 64, 0);
        try t.expectEqual(if (fits) null else @as(?anyerror, error.UnsupportedColumn), counted.failed);
        // Nobody behind it has one either.
        if (!fits) try t.expectEqual(null, places.take(1));
    }
}

test "engine read: a page of plain texts ends a tile too, and in smaller tiles it still does" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const f: File = try .open(a, texts);
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = f.columns, .mode = .codes };
    const g = try f.group(a, plan, 0);
    var opened: usize = 0;
    for (0..3) |n| opened = @max(opened, (try Page.read(try page(f, g, plan, 0, n))).opened);
    var budget: ledger.SharedBudget = .{ .limit = 64 << 20 };
    var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
    var x: Tiles = .init(.{ .allocator = charged.allocator(), .bytes = 64 << 10, .rows = 16 << 10 }, 1, none);
    defer x.deinit();
    var scratch: Scratch = .of(charged.allocator(), 64 << 10, 1);
    defer scratch.deinit();
    var row: usize = 0;
    // The first page is followed by a multiple of 16K, the second and third come too soon or not at all.
    for ([_]usize{ 8193, 16384, 20000 }) |end| {
        scratch.clear();
        const tile = (try x.offer(&scratch, g, f.parts(), plan, row, &.{})).next.offer.tile;
        try t.expectEqual(row, tile.first);
        row += tile.len;
        try t.expectEqual(end, row);
    }
    x.release();
    scratch.release();

    // The long text is in no page together with another, and no copy of it is made.
    x.most = 1024;
    x.rows = 1024;
    row = 0;
    var ends: usize = 0;
    budget.limit = opened + (128 << 10);
    while (row < g.segment.rows) {
        scratch.clear();
        row += (try x.offer(&scratch, g, f.parts(), plan, row, &.{})).next.offer.tile.len;
        try t.expect(row % 1024 == 0 or row == 8193 or row == 20000);
        ends += @intFromBool(row == 8193);
    }
    try t.expectEqual(1, ends);
}

test "engine read: a limit that ends with a page doesn't open the next one" {
    const query = @import("../query.zig");
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const f: File = try .open(a, texts);
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = f.columns };
    @memset((try page(f, try f.group(a, plan, 0), plan, 0, 1))[0..8], 0xff);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "x.parquet", .data = f.bytes });
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    for ([_]usize{ 1, 8 }) |workers| for ([_]usize{ 8193, 8194 }) |limit| {
        const sql = try std.fmt.allocPrint(a, "SELECT s, n FROM '{s}/x.parquet' LIMIT {d}", .{ dir, limit });
        var q: query.Query = undefined;
        try q.init(t.allocator, sql, .{ .workers = workers, .all_workers = true }, null, null);
        defer q.deinit();
        var out: std.Io.Writer.Allocating = .init(t.allocator);
        defer out.deinit();
        var sink = query.jsonl.Sink.init(q.schema(), &out.writer, null);
        const ran = q.run(t.allocator, sink.sink());
        if (limit == 8194) {
            if (ran) |_| return error.TestExpectedError else |_| {}
        } else {
            _ = try ran;
            try t.expectEqual(8193, std.mem.countScalar(u8, out.written(), '\n'));
        }
    };
}

/// Fails one allocation and then goes on, or fails every one from it on.
const Short = struct {
    left: usize = std.math.maxInt(usize),
    once: bool,
    failed: bool = false,

    fn allocator(s: *Short) A {
        return .{ .ptr = s, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn refuses(s: *Short) bool {
        if (s.left > 0) {
            s.left -= 1;
            return false;
        }
        s.failed = true;
        if (s.once) s.left = std.math.maxInt(usize);
        return true;
    }
    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const s: *Short = @ptrCast(@alignCast(ctx));
        return if (s.refuses()) null else t.allocator.rawAlloc(len, alignment, ret);
    }
    fn resize(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ret: usize) bool {
        return t.allocator.rawResize(memory, alignment, len, ret);
    }
    fn remap(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ret: usize) ?[*]u8 {
        return t.allocator.rawRemap(memory, alignment, len, ret);
    }
    fn free(_: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret: usize) void {
        t.allocator.rawFree(memory, alignment, ret);
    }
};

test "engine read: after memory ran out at any point, the same row can be asked for again" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const f = try paged(a);
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = f.columns, .mode = .codes };
    const g = try f.group(a, plan, 0);
    const want: Text = try .tiles(a, f, g, plan, 1024, 0);
    for ([_]bool{ true, false }) |once| for ([_]bool{ false, true }) |fed| {
        var after: usize = 0;
        while (true) : (after += 1) {
            var short: Short = .{ .once = once };
            const feeds: *Feeds = try .init(short.allocator(), .{ .mapped = f.bytes }, g, plan, 1, .full);
            defer feeds.deinit();
            const file: From = if (fed) .{ .feeds = feeds } else f.parts();
            var x: Tiles = .init(.{ .allocator = short.allocator(), .bytes = 64 << 20, .rows = 1024 }, 1, none);
            defer x.deinit();
            var scratch: Scratch = .of(short.allocator(), 64 << 20, 1);
            defer scratch.deinit();
            short.left = after;
            var got: Text = .{};
            while (got.starts.items.len < g.segment.rows) {
                scratch.clear();
                const step = x.offer(&scratch, g, file, plan, got.starts.items.len, &.{}) catch |err| {
                    try t.expectEqual(error.OutOfMemory, err);
                    short.left = std.math.maxInt(usize);
                    continue;
                };
                try got.add(a, step.next.offer.tile);
            }
            try t.expectEqualStrings(want.out.items, got.out.items);
            if (!short.failed) break;
        }
        try t.expect(after > 50);
    };
}

test "engine read: a worker holds a page and a tile, not the row group" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const f: File = try .open(a, "topn_descending.parquet");
    const plan: C.ReadPlan = .{ .source = .of(0), .columns = f.columns };
    const g = try f.group(a, plan, 0);
    try t.expectEqual(100_000, g.segment.rows);
    var budget: ledger.SharedBudget = .{ .limit = 64 << 20 };
    var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
    var x: Tiles = .init(.{ .allocator = charged.allocator(), .bytes = 64 << 20, .rows = 16 << 10 }, 1, none);
    defer x.deinit();
    var scratch: Scratch = .of(charged.allocator(), 64 << 20, 1);
    defer scratch.deinit();
    var row: usize = 0;
    var most: usize = 0;
    while (row < g.segment.rows) {
        scratch.clear();
        row += (try x.offer(&scratch, g, f.parts(), plan, row, &.{})).next.offer.tile.len;
        most = @max(most, budget.used.load(.monotonic));
    }
    try t.expect(most < g.decoded(plan) / 3);
    x.release();
    scratch.release();
    try t.expectEqual(0, budget.used.load(.monotonic));
}

// Counted below the memory for a tile and the one for a row group. Text pages' levels don't go through them: a reader
// gives those back at its end.
test "engine read: once the first row groups are through, tiles ask for no more memory" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    for ([_][]const u8{ "topn_descending.parquet", "topn_gather_a.parquet", texts }) |name| {
        errdefer std.debug.print("{s}\n", .{name});
        const f: File = try .open(a, name);
        for ([_]@FieldType(C.ReadPlan, "mode"){ .decoded, .codes }) |mode| {
            errdefer std.debug.print("{t}\n", .{mode});
            const plan: C.ReadPlan = .{ .source = .of(0), .columns = f.columns, .mode = mode };
            var asked: [2]usize = undefined;
            for (&asked, [_]usize{ 16, 64 }) |*count, segments| {
                // Whether a block can grow where it is depends on its address, so none can here.
                var under: std.testing.FailingAllocator = .init(t.allocator, .{ .resize_fail_index = 0 });
                var x: Tiles = .init(.{ .allocator = t.allocator, .bytes = 1 << 30, .rows = 16 << 10 }, 1, none);
                defer x.deinit();
                x.group = .of(under.allocator(), 1 << 30, 1);
                var scratch: Scratch = .of(under.allocator(), 1 << 30, 1);
                defer scratch.deinit();
                for (0..segments) |n| {
                    var g = try f.group(a, plan, n % f.meta.row_groups.items.len);
                    g.segment.n = n;
                    var row: usize = 0;
                    while (row < g.segment.rows) {
                        scratch.clear();
                        row += (try x.offer(&scratch, g, f.parts(), plan, row, &.{})).next.offer.tile.len;
                    }
                    scratch.clear();
                    x.close();
                }
                count.* = under.alloc_index;
            }
            try t.expectEqual(asked[0], asked[1]);
        }
    }
}

test "engine read: scattered filter keeps mask for dictionary f16/f32/f64 lists" {
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const n_rows: usize = 128;
    const dim: usize = 8;
    const n_dict: usize = 16;
    const query = @import("../query.zig");
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    const Case = struct {
        name: []const u8,
        ty: schema.Type,
        tlen: ?i32,
        lt: ?schema.LogicalType,
        w: usize,
    };
    const cases = [_]Case{
        .{ .name = "f16.parquet", .ty = .FIXED_LEN_BYTE_ARRAY, .tlen = 2, .lt = .{ .FLOAT16 = .{} }, .w = 2 },
        .{ .name = "f32.parquet", .ty = .FLOAT, .tlen = null, .lt = null, .w = 4 },
        .{ .name = "f64.parquet", .ty = .DOUBLE, .tlen = null, .lt = null, .w = 8 },
    };
    for (cases) |c| {
        var buf: std.ArrayList(u8) = .empty;
        try buf.appendSlice(a, "PAR1");
        const id_off: i64 = @intCast(buf.items.len);
        var id_pay: std.ArrayList(u8) = .empty;
        for (0..n_rows) |r| try id_pay.appendSlice(a, &std.mem.toBytes(std.mem.nativeToLittle(i64, @intCast(r))));
        var id_w: @import("../../core/thrift.zig").Writer = .init(a);
        try (schema.PageHeader{
            .type = .DATA_PAGE,
            .uncompressed_page_size = @intCast(id_pay.items.len),
            .compressed_page_size = @intCast(id_pay.items.len),
            .crc = null,
            .dictionary_page_header = null,
            .data_page_header_v2 = null,
            .data_page_header = .{
                .num_values = n_rows,
                .encoding = .PLAIN,
                .definition_level_encoding = .RLE,
                .repetition_level_encoding = .RLE,
            },
        }).write(&id_w);
        try buf.appendSlice(a, id_w.bytes());
        try buf.appendSlice(a, id_pay.items);
        const id_end = buf.items.len;

        const dict_off: i64 = @intCast(buf.items.len);
        var dict_pay: std.ArrayList(u8) = .empty;
        for (0..n_dict) |k| {
            const v: f64 = @floatFromInt(k + 1);
            switch (c.w) {
                2 => try dict_pay.appendSlice(a, &std.mem.toBytes(@as(u16, @bitCast(@as(f16, @floatCast(v)))))),
                4 => try dict_pay.appendSlice(a, &std.mem.toBytes(@as(u32, @bitCast(@as(f32, @floatCast(v)))))),
                else => try dict_pay.appendSlice(a, &std.mem.toBytes(@as(u64, @bitCast(v)))),
            }
        }
        var dw: @import("../../core/thrift.zig").Writer = .init(a);
        try (schema.PageHeader{
            .type = .DICTIONARY_PAGE,
            .uncompressed_page_size = @intCast(dict_pay.items.len),
            .compressed_page_size = @intCast(dict_pay.items.len),
            .crc = null,
            .data_page_header = null,
            .data_page_header_v2 = null,
            .dictionary_page_header = .{ .num_values = n_dict, .encoding = .PLAIN, .is_sorted = null },
        }).write(&dw);
        try buf.appendSlice(a, dw.bytes());
        try buf.appendSlice(a, dict_pay.items);

        const emb_off: i64 = @intCast(buf.items.len);
        const nvals = n_rows * dim;
        var reps = try a.alloc(u32, nvals);
        var defs = try a.alloc(u32, nvals);
        var idxs = try a.alloc(u32, nvals);
        for (0..n_rows) |r| for (0..dim) |d| {
            reps[r * dim + d] = @intFromBool(d > 0);
            defs[r * dim + d] = 3;
            idxs[r * dim + d] = @intCast((r * 5 + d) % n_dict);
        };
        const hybrid = @import("../../core/parquet/encoding/hybrid_rle.zig");
        const rb = try hybrid.encode(a, reps, 1);
        const db = try hybrid.encode(a, defs, 2);
        const ib = try hybrid.encode(a, idxs, 4);
        var pay: std.ArrayList(u8) = .empty;
        for ([_][]const u8{ rb, db }) |lv| {
            try pay.appendSlice(a, &std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(lv.len))));
            try pay.appendSlice(a, lv);
        }
        try pay.append(a, 4);
        try pay.appendSlice(a, ib);
        var ew: @import("../../core/thrift.zig").Writer = .init(a);
        try (schema.PageHeader{
            .type = .DATA_PAGE,
            .uncompressed_page_size = @intCast(pay.items.len),
            .compressed_page_size = @intCast(pay.items.len),
            .crc = null,
            .dictionary_page_header = null,
            .data_page_header_v2 = null,
            .data_page_header = .{
                .num_values = nvals,
                .encoding = .RLE_DICTIONARY,
                .definition_level_encoding = .RLE,
                .repetition_level_encoding = .RLE,
            },
        }).write(&ew);
        try buf.appendSlice(a, ew.bytes());
        try buf.appendSlice(a, pay.items);
        const emb_end = buf.items.len;

        var items: std.ArrayList(schema.SchemaElement) = .empty;
        try items.appendSlice(a, &.{
            .{ .name = "s", .type = null, .type_length = null, .repetition_type = null, .num_children = 2,
                .scale = null, .precision = null, .field_id = null },
            .{ .name = "id", .type = .INT64, .type_length = null, .repetition_type = .REQUIRED, .num_children = null,
                .scale = null, .precision = null, .field_id = null },
            .{ .name = "emb", .type = null, .type_length = null, .repetition_type = .OPTIONAL, .num_children = 1,
                .logical_type = .{ .LIST = .{} }, .converted_type = .LIST,
                .scale = null, .precision = null, .field_id = null },
            .{ .name = "list", .type = null, .type_length = null, .repetition_type = .REPEATED, .num_children = 1,
                .scale = null, .precision = null, .field_id = null },
            .{ .name = "element", .type = c.ty, .type_length = c.tlen, .repetition_type = .OPTIONAL,
                .num_children = null, .logical_type = c.lt, .scale = null, .precision = null, .field_id = null },
        });
        var chunks: std.ArrayList(schema.ColumnChunk) = .empty;
        try chunks.appendSlice(a, &.{
            .{ .file_path = null, .file_offset = 0, .meta_data = .{
                .type = .INT64, .encodings = .fromOwnedSlice(try a.dupe(schema.Encoding, &.{.PLAIN})),
                .path_in_schema = .fromOwnedSlice(try a.dupe([]const u8, &.{"id"})), .codec = .UNCOMPRESSED,
                .num_values = n_rows, .total_uncompressed_size = @intCast(id_end - @as(usize, @intCast(id_off))),
                .total_compressed_size = @intCast(id_end - @as(usize, @intCast(id_off))),
                .data_page_offset = id_off, .index_page_offset = null, .dictionary_page_offset = null,
                .statistics = null } },
            .{ .file_path = null, .file_offset = 0, .meta_data = .{
                .type = c.ty, .encodings = .fromOwnedSlice(try a.dupe(schema.Encoding, &.{ .RLE_DICTIONARY, .RLE })),
                .path_in_schema = .fromOwnedSlice(try a.dupe([]const u8, &.{ "emb", "list", "element" })),
                .codec = .UNCOMPRESSED, .num_values = nvals,
                .total_uncompressed_size = @intCast(emb_end - @as(usize, @intCast(dict_off))),
                .total_compressed_size = @intCast(emb_end - @as(usize, @intCast(dict_off))),
                .data_page_offset = emb_off, .index_page_offset = null, .dictionary_page_offset = dict_off,
                .statistics = null } },
        });
        var meta: schema.FileMetaData = .{
            .version = 1, .schema = items, .num_rows = n_rows, .created_by = null, .row_groups = .empty,
        };
        try meta.row_groups.append(a, .{
            .columns = chunks, .num_rows = n_rows, .total_byte_size = @intCast(emb_end - 4),
        });
        var fw: @import("../../core/thrift.zig").Writer = .init(a);
        try meta.write(&fw);
        try buf.appendSlice(a, fw.bytes());
        try buf.appendSlice(a, &std.mem.toBytes(std.mem.nativeToLittle(u32, @intCast(fw.bytes().len))));
        try buf.appendSlice(a, "PAR1");
        try tmp.dir.writeFile(t.io, .{ .sub_path = c.name, .data = buf.items });

        const path = try std.fmt.allocPrint(a, "{s}/{s}", .{ dir, c.name });
        // id % 32 == 0 hits rows 0,32,64,96 so both 64-row mask words are non-zero (`sparse` would drop `keep`).
        const sql = try std.fmt.allocPrint(a, "SELECT id, emb FROM '{s}' WHERE id % 32 = 0 ORDER BY id", .{path});
        var want: []const u8 = "";
        for ([_]bool{ false, true }) |scan_all| {
            var q: query.Query = undefined;
            try q.init(t.allocator, sql, .{ .workers = 1, .all_workers = true, .scan_all = scan_all }, null, null);
            defer q.deinit();
            var out: std.Io.Writer.Allocating = .init(a);
            var sink: query.jsonl.Sink = .init(q.schema(), &out.writer, null);
            _ = try q.run(t.allocator, sink.sink());
            if (!scan_all) {
                want = out.written();
                try t.expectEqual(@as(usize, 4), std.mem.count(u8, want, "\n"));
            } else try t.expectEqualStrings(want, out.written());
        }
        // Check against unfiltered query filtered to those rows.
        const all_sql = try std.fmt.allocPrint(a, "SELECT id, emb FROM '{s}' ORDER BY id", .{path});
        var qa: query.Query = undefined;
        try qa.init(t.allocator, all_sql, .{ .workers = 1, .all_workers = true }, null, null);
        defer qa.deinit();
        var all_out: std.Io.Writer.Allocating = .init(a);
        var asink: query.jsonl.Sink = .init(qa.schema(), &all_out.writer, null);
        _ = try qa.run(t.allocator, asink.sink());
        var expected: std.ArrayList(u8) = .empty;
        var lines = std.mem.splitScalar(u8, all_out.written(), '\n');
        var ri: usize = 0;
        while (lines.next()) |ln| : (ri += 1) {
            if (ln.len > 0 and ri % 32 == 0) {
                try expected.appendSlice(a, ln);
                try expected.append(a, '\n');
            }
        }
        try t.expectEqualStrings(expected.items, want);
    }
}
