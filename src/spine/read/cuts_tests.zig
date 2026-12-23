const std = @import("std");
const C = @import("../contract.zig");
const cuts = @import("cuts.zig");
const schema = @import("../../core/schema.zig");
const Set = C.KeySet;

const Fixture = struct {
    a: std.mem.Allocator,
    ty: schema.Type,
    min: ?[]const u8 = null,
    max: ?[]const u8 = null,
    nulls: ?i64 = 0,
    nans: ?i64 = null,

    fn judge(f: Fixture, list: []const C.Cut) !cuts.Verdict {
        var path: std.ArrayList([]const u8) = .empty;
        try path.append(f.a, "c");
        var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = 10 };
        try rg.columns.append(f.a, .{ .file_path = null, .file_offset = 0, .meta_data = .{
            .type = f.ty,
            .encodings = .empty,
            .path_in_schema = path,
            .codec = .UNCOMPRESSED,
            .num_values = 10,
            .total_uncompressed_size = 0,
            .total_compressed_size = 0,
            .data_page_offset = 0,
            .index_page_offset = null,
            .dictionary_page_offset = null,
            .statistics = .{ .min_value = f.min, .max_value = f.max, .null_count = f.nulls, .nan_count = f.nans },
        } });
        var elems: std.ArrayList(schema.SchemaElement) = .empty;
        const leaf: schema.SchemaElement = .{
            .type = f.ty,
            .type_length = null,
            .repetition_type = .OPTIONAL,
            .name = "c",
            .num_children = null,
            .scale = null,
            .precision = null,
            .field_id = null,
        };
        var root = leaf;
        root.type = null;
        root.repetition_type = null;
        root.num_children = 1;
        try elems.appendSlice(f.a, &.{ root, leaf });
        const meta: schema.FileMetaData = .{
            .version = 1,
            .schema = elems,
            .num_rows = 10,
            .created_by = null,
            .row_groups = .empty,
        };
        return (cuts.Segment{ .n = 0, .rows = 10, .footer = .{ .meta = &meta, .rg = &rg } }).judge(&.{list});
    }

    fn expect(f: Fixture, want: cuts.Verdict, set: Set, keep_null: bool) !void {
        const cut: C.Cut = .{ .column = .{ .id = 0, .set = set, .keep_null = keep_null } };
        try std.testing.expectEqual(want, try f.judge(&.{cut}));
    }
};

fn le(comptime v: anytype) []const u8 {
    return &comptime std.mem.toBytes(v);
}

test "spine read: integer cuts skip, stay open or cover, and NULL decides with keep_null" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var f: Fixture = .{ .a = arena.allocator(), .ty = .INT32, .min = le(@as(i32, 10)), .max = le(@as(i32, 20)) };
    try f.expect(.every, .{ .range = .{ .int = .{ .lower = 10, .upper = 20 } } }, false);
    try f.expect(.some, .{ .range = .{ .int = .{ .lower = 10, .lower_inclusive = false } } }, false);
    try f.expect(.none, .{ .range = .{ .int = .{ .lower = 20, .lower_inclusive = false } } }, false);
    try f.expect(.none, .{ .range = .{ .int = .{ .lower = 1 << 40 } } }, false);
    try f.expect(.every, .{ .range = .{ .int = .{ .upper = 1 << 40 } } }, false);
    try f.expect(.none, .{ .keys = .{ .int = &.{ -(1 << 40), 9, 21, 1 << 40 } } }, false);
    try f.expect(.some, .{ .keys = .{ .int = &.{ 9, 15 } } }, false);
    try f.expect(.none, .{ .keys = .{ .int = &.{} } }, false);
    var many: [100_000]i64 = undefined;
    for (&many, 0..) |*k, i| k.* = @as(i64, @intCast(i)) * 7 - 350_000 + @as(i64, if (i > 50_000) 18 else 0);
    // Around 10 to 20 lie 0 and 25, or with the gap moved down, 14.
    try f.expect(.none, .{ .keys = .{ .int = &many } }, false);
    many[50_001] = 14;
    try f.expect(.some, .{ .keys = .{ .int = &many } }, false);
    try f.expect(.none, .{ .membership = .{ .sorted = &.{ 9, 21 } } }, false);
    try f.expect(.some, .{ .membership = .{ .sorted = &.{12} } }, false);
    try f.expect(.none, .none, true);
    try f.expect(.every, .all, false);
    // No NULL is known to be there, so keeping NULL changes nothing.
    try f.expect(.none, .{ .keys = .{ .int = &.{9} } }, true);

    for ([_]?i64{ 3, null }) |nulls| {
        f.nulls = nulls;
        try f.expect(.some, .{ .keys = .{ .int = &.{9} } }, true);
        try f.expect(.none, .{ .keys = .{ .int = &.{9} } }, false);
        try f.expect(.some, .{ .range = .{ .int = .{ .lower = 10 } } }, false);
        try f.expect(.some, .none, true);
        try f.expect(.every, .all, true);
    }
    f = .{ .a = f.a, .ty = .INT32, .nulls = 10 };
    try f.expect(.none, .{ .range = .{ .int = .{ .lower = 10 } } }, false);
    try f.expect(.every, .{ .range = .{ .int = .{ .lower = 10 } } }, true);
    try f.expect(.every, .none, true);
}

test "spine read: a float cut skips past the bounds only without NaN, and never covers" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var f: Fixture = .{ .a = arena.allocator(), .ty = .DOUBLE, .min = le(@as(f64, 1)), .max = le(@as(f64, 2)) };
    const above: C.Range = .{ .double = .{ .lower = 3 } };
    const below: C.Range = .{ .double = .{ .upper = 0 } };
    try f.expect(.some, .{ .range = above }, false);
    try f.expect(.none, .{ .range = below }, false);
    f.nans = 0;
    try f.expect(.none, .{ .range = above }, false);
    try f.expect(.some, .{ .range = .{ .double = .{ .lower = 0, .upper = 5 } } }, false);

    // 0.1 rounds up to a FLOAT, 0.3 too: the FLOAT itself is above the DOUBLE.
    const tenth: f32 = 0.1;
    f = .{ .a = f.a, .ty = .FLOAT, .min = le(tenth), .max = le(tenth), .nans = 0 };
    try f.expect(.none, .{ .keys = .{ .double = &.{0.1} } }, false);
    try f.expect(.some, .{ .keys = .{ .double = &.{tenth} } }, false);
    try f.expect(.some, .{ .range = .{ .double = .{ .lower = 0.1, .lower_inclusive = false } } }, false);
    try f.expect(.none, .{ .range = .{ .double = .{ .upper = 0.1 } } }, false);
    try f.expect(.none, .{ .range = .{ .double = .{ .lower = 1e300 } } }, false);
    // The first key inside the bounds is no FLOAT, a later one is.
    f = .{ .a = f.a, .ty = .FLOAT, .min = le(@as(f32, 0.25)), .max = le(@as(f32, 0.75)), .nans = 0 };
    try f.expect(.some, .{ .keys = .{ .double = &.{ 0.1, 0.3, 0.5 } } }, false);
    try f.expect(.none, .{ .keys = .{ .double = &.{ 0.1, 0.8, 2 } } }, false);
    // Only a NaN among the keys keeps a chunk whose NaN count is unknown.
    f.nans = null;
    try f.expect(.none, .{ .keys = .{ .double = &.{ 0, 1 } } }, false);
    try f.expect(.some, .{ .keys = .{ .double = &.{ 0, 1, std.math.nan(f64) } } }, false);
}

test "spine read: text and boolean cuts, and several cuts together" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const f: Fixture = .{ .a = arena.allocator(), .ty = .BYTE_ARRAY, .min = "b", .max = "d" };
    try f.expect(.none, .{ .keys = .{ .text = &.{ "a", "e" } } }, false);
    try f.expect(.some, .{ .keys = .{ .text = &.{ "a", "c" } } }, false);
    try f.expect(.every, .{ .range = .{ .text = .{ .lower = "b" } } }, false);
    const b: Fixture = .{ .a = f.a, .ty = .BOOLEAN, .min = &.{1}, .max = &.{1} };
    try b.expect(.none, .{ .keys = .{ .boolean = &.{false} } }, false);
    try b.expect(.some, .{ .keys = .{ .boolean = &.{true} } }, false);

    const range: C.Range = .{ .text = .{ .lower = "b" } };
    const from: C.Cut = .{ .column = .{ .id = 0, .set = .{ .range = range }, .keep_null = false } };
    const key: C.Cut = .{ .column = .{ .id = 0, .set = .{ .keys = .{ .text = &.{"a"} } }, .keep_null = false } };
    try std.testing.expectEqual(.every, try f.judge(&.{}));
    try std.testing.expectEqual(.every, try f.judge(&.{ from, from }));
    try std.testing.expectEqual(.none, try f.judge(&.{ from, key }));
    try std.testing.expectEqual(.none, try f.judge(&.{ from, .{ .positions = &.{} } }));
    try std.testing.expectEqual(.some, try f.judge(&.{ from, .{ .positions = &.{.{ .segment = 0, .row = 3 }} } }));
}

test "spine read: positions keep their rows alone, and awaited keys keep theirs in values and codes alike" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const at: C.Cut = .{ .positions = &.{
        .{ .segment = 1, .row = 0 },
        .{ .segment = 3, .row = 1 },
        .{ .segment = 3, .row = 4 },
    } };
    const s: cuts.Segment = .{ .n = 3, .rows = 5 };
    try std.testing.expectEqual(.some, s.judge(&.{&.{at}}));
    try std.testing.expectEqual(.every, (cuts.Segment{ .n = 1, .rows = 1 }).judge(&.{&.{at}}));
    try std.testing.expectEqual(.none, (cuts.Segment{ .n = 2, .rows = 5 }).judge(&.{&.{at}}));
    var plan: C.ReadPlan = .{ .source = 0, .columns = &.{7} };
    const list: [1]C.Cut = .{at};
    try std.testing.expectEqual(0b1000, (try s.lanes(a, plan, &.{}, 1, 4, &.{&list}))[0] & 0b1110);
    const short: cuts.Segment = .{ .n = 3, .rows = 4 };
    try std.testing.expectError(error.BadPosition, short.lanes(a, plan, &.{}, 0, 4, &.{&list}));

    const nan = std.math.nan(f64);
    const two: C.Plain = .{ .double = &.{ 2, nan } };
    const keys: [1]C.Cut = .{.{ .column = .{ .id = 7, .set = .{ .keys = two }, .keep_null = true } }};
    const values: C.Column = .{ .valid = &.{0b10111}, .data = .{ .double = &.{ 1, 2, nan, 0, 3 } } };
    const codes: C.Column = .{ .valid = &.{0b10111}, .data = .{ .dictionary = .{
        .values = .{ .double = &.{ 1, nan, 2, 3 } },
        .codes = &.{ 0, 2, 1, 0, 3 },
    } } };
    for ([_]C.Column{ values, codes }) |col| {
        plan.cuts = &.{};
        try std.testing.expectEqual(0, (try s.lanes(a, plan, &.{col}, 0, 5, &.{&keys})).len);
        plan.cuts = &.{.{ .after_seal = .{ .producer = 1, .target = .{ .column = 7 } } }};
        try std.testing.expectEqual(0b01110, (try s.lanes(a, plan, &.{col}, 0, 5, &.{&keys}))[0]);
        try std.testing.expectEqual(0b00010, (try s.lanes(a, plan, &.{col}, 0, 5, &.{ &keys, &list }))[0]);
    }
}
