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
            .leaf = .of(0),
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
            .created_by = schema.ZPQ_CREATED_BY,
            .row_groups = .empty,
        };
        return (cuts.Segment{ .n = 0, .rows = 10, .footer = .{ .meta = &meta, .rg = &rg } }).judge(list);
    }

    fn expect(f: Fixture, want: cuts.Verdict, set: Set, keep_null: bool) !void {
        const cut: C.Cut = .{ .column = .{ .id = .of(0), .set = set, .keep_null = keep_null } };
        try std.testing.expectEqual(want, f.judge(&.{cut}));
    }
};

fn le(comptime v: anytype) []const u8 {
    return &comptime std.mem.toBytes(v);
}

test "engine read: integer cuts skip, stay open or cover, and NULL decides with keep_null" {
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

test "engine read: a float cut skips past the bounds only without NaN, and never covers" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var f: Fixture = .{ .a = arena.allocator(), .ty = .DOUBLE, .min = le(@as(f64, 1)), .max = le(@as(f64, 2)) };
    const above: C.Range = .{ .double = .{ .lower = 3 } };
    const below: C.Range = .{ .double = .{ .upper = 0 } };
    try f.expect(.some, .{ .range = above }, false);
    try f.expect(.none, .{ .range = below }, false);
    // Writers leave NaN out of the bounds, and most don't say that there is one.
    const around: C.Range = .{ .double = .{ .lower = 0, .upper = 5 } };
    try f.expect(.some, .{ .range = around }, false);
    f = .{ .a = f.a, .ty = .FLOAT, .min = le(@as(f32, 1)), .max = le(@as(f32, 2)) };
    try f.expect(.some, .{ .range = around }, false);
    f = .{ .a = f.a, .ty = .DOUBLE, .min = le(@as(f64, 1)), .max = le(@as(f64, 2)) };
    f.nans = 0;
    try f.expect(.none, .{ .range = above }, false);
    try f.expect(.some, .{ .range = around }, false);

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

test "engine read: text and boolean cuts, and several cuts together" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const f: Fixture = .{ .a = arena.allocator(), .ty = .BYTE_ARRAY, .min = "b", .max = "d" };
    try f.expect(.none, .{ .keys = .{ .bytes = &.{ "a", "e" } } }, false);
    try f.expect(.some, .{ .keys = .{ .bytes = &.{ "a", "c" } } }, false);
    try f.expect(.every, .{ .range = .{ .bytes = .{ .lower = "b" } } }, false);
    const b: Fixture = .{ .a = f.a, .ty = .BOOLEAN, .min = &.{1}, .max = &.{1} };
    try b.expect(.none, .{ .keys = .{ .boolean = &.{false} } }, false);
    try b.expect(.some, .{ .keys = .{ .boolean = &.{true} } }, false);

    const range: C.Range = .{ .bytes = .{ .lower = "b" } };
    const from: C.Cut = .{ .column = .{ .id = .of(0), .set = .{ .range = range }, .keep_null = false } };
    const key: C.Cut = .{ .column = .{ .id = .of(0), .set = .{ .keys = .{ .bytes = &.{"a"} } }, .keep_null = false } };
    try std.testing.expectEqual(.every, f.judge(&.{}));
    try std.testing.expectEqual(.every, f.judge(&.{ from, from }));
    try std.testing.expectEqual(.none, f.judge(&.{ from, key }));
    // Whoever has seen a key in this column knows better than the footer. No key at all is still none.
    var seen = key;
    seen.column.seen = true;
    try std.testing.expectEqual(.some, f.judge(&.{ from, seen }));
    seen.column.set = .none;
    try std.testing.expectEqual(.none, f.judge(&.{ from, seen }));
}

test "engine read: keys the plan waited for keep their rows in values and codes alike" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var plan: C.ReadPlan = .{ .source = .of(0), .columns = &.{.of(7)} };
    const nan = std.math.nan(f64);
    const two: C.Plain = .{ .double = &.{ 2, nan } };
    const set: Set = .{ .keys = two };
    const keys: [1]C.Cut = .{.{ .column = .{ .id = .of(7), .set = set, .keep_null = true, .seen = true } }};
    const values: C.Column = .{ .valid = &.{0b10111}, .data = .{ .double = &.{ 1, 2, nan, 0, 3 } } };
    const codes: C.Column = .{ .valid = &.{0b10111}, .data = .{ .dictionary = .{
        .values = .{ .double = &.{ 1, nan, 2, 3 } },
        .codes = &.{ 0, 2, 1, 0, 3 },
    } } };
    for ([_]C.Column{ values, codes }) |col| {
        plan.cuts = &.{};
        try std.testing.expectEqual(0, (try cuts.lanesKept(a, plan, &.{col}, 5, &keys, null, null)).len);
        plan.cuts = &.{.{ .keys_of = .{ .producer = .of(1), .at = .{ .column = .of(7) } } }};
        try std.testing.expectEqual(0b01110, (try cuts.lanesKept(a, plan, &.{col}, 5, &keys, null, null))[0]);
    }
}

test "engine read: every lane is asked by itself, however many there are and whatever a NULL holds" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const plan: C.ReadPlan = .{
        .source = .of(0),
        .columns = &.{.of(7)},
        .cuts = &.{.{ .keys_of = .{ .producer = .of(1), .at = .{ .column = .of(7) } } }},
    };
    var random: std.Random.DefaultPrng = .init(7);
    const r = random.random();
    const entries: []const i64 = &.{ 40, 10, 30, 20, 50 };
    for ([_]usize{ 1, 63, 64, 65, 200 }) |len| for ([_]bool{ false, true }) |keep_null| for (0..3) |nulls| {
        const values = try a.alloc(i64, len);
        const coded = try a.alloc(u32, len);
        const valid = try a.alloc(u64, (len + 63) / 64);
        // What the bits after the last lane say means nothing.
        for (valid) |*word| word.* = if (nulls == 0) 0 else r.int(u64);
        for (values, coded, 0..) |*v, *code, i| {
            code.* = r.uintLessThan(u32, entries.len);
            v.* = entries[code.*];
            if (nulls > 0 and !C.isSet(valid, i)) code.* = if (r.boolean()) std.math.maxInt(u32) else entries.len;
        }
        const bits: []const u64 = if (nulls == 0) &.{} else valid;
        const set: Set = .{ .keys = .{ .int = &.{ 10, 25, 40 } } };
        const keys: [1]C.Cut = .{.{ .column = .{ .id = .of(7), .set = set, .keep_null = keep_null, .seen = true } }};
        for ([_]C.Column{
            .{ .valid = bits, .data = .{ .int = values } },
            .{ .valid = bits, .data = .{ .dictionary = .{ .values = .{ .int = entries }, .codes = coded } } },
        }) |col| {
            const keep = try cuts.lanesKept(a, plan, &.{col}, len, &keys, null, null);
            for (values, 0..) |v, i| {
                const want = if (C.isSet(bits, i)) v == 10 or v == 40 else keep_null;
                try std.testing.expectEqual(want, C.isSet(keep, i));
            }
            var count: usize = 0;
            for (keep) |word| count += @popCount(word);
            for (0..len) |i| count -= @intFromBool(C.isSet(keep, i));
            try std.testing.expectEqual(0, count);
        }
    };
}

test "engine read: a join's keys leave out rows only where few of a tile seem to have one" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const plan: C.ReadPlan = .{
        .source = .of(0),
        .columns = &.{.of(7)},
        .cuts = &.{.{ .keys_of = .{ .producer = .of(1), .at = .{ .column = .of(7) } } }},
    };
    const entries: []const C.Text = &.{ "a", "b", "c", "d" };
    // With so many entries that the keys are few.
    const more: []const C.Text = &.{ "a", "b", "c", "d", "g", "h", "i", "j", "k", "l", "m", "n" };
    const set: Set = .{ .keys = .{ .bytes = &.{ "b", "d", "f" } } };
    const either = [_]bool{ false, true };
    for ([_]usize{ 1, 40, 64, 65, 1000 }) |len| for (either) |nulls| for (either) |seen| {
        // None has a key, only the last one, the last eighth, the last half, all.
        for ([_]usize{ 0, 1, len / 8, len / 2, len }) |stay| {
            const codes = try a.alloc(u32, len);
            const texts = try a.alloc(C.Text, len);
            for (codes, texts, 0..) |*code, *text, row| {
                code.* = if (row + stay < len) 2 * @as(u32, @intCast(row % 2)) else 1;
                text.* = entries[code.*];
            }
            // Whatever a NULL's lane holds, it has no key.
            const valid = try a.alloc(u64, (len + 63) / 64);
            @memset(valid, 0);
            const bits: []const u64 = if (nulls) valid else &.{};
            for ([_]C.Column{
                .{ .valid = bits, .data = .{ .dictionary = .{ .values = .{ .bytes = more }, .codes = codes } } },
                .{ .valid = bits, .data = .{ .dictionary = .{ .values = .{ .bytes = entries }, .codes = codes } } },
                .{ .valid = bits, .data = .{ .bytes = texts } },
            }, 0..) |col, which| {
                const cut: C.Cut = .{ .column = .{ .id = .of(7), .set = set, .keep_null = false, .seen = seen } };
                const keep = try cuts.lanesKept(a, plan, &.{col}, len, &.{cut}, null, null);
                // Only the probe of a join asks again. What an earlier read has found is asked for here alone.
                // A tile with hardly more rows than a look takes is looked up as well, and so is one whose dictionary
                // has far more entries than there are keys.
                const always = seen or len <= 64 or which == 0;
                if (always or nulls or stay == 0) try std.testing.expect(keep.len > 0);
                if (!always and !nulls and stay >= len / 2) try std.testing.expectEqual(0, keep.len);
                if (keep.len > 0) for (0..len) |row|
                    try std.testing.expectEqual(!nulls and row + stay >= len, C.isSet(keep, row));
            }
        }
    };
}

test "engine read: cuts scale drifted DECIMAL stats and honor unsigned INT32 modern bounds" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // 1. File stores DECIMAL(9, 1) raw 10..10 (value 1.0), settled at DECIMAL(10, 2) (cut 1.00 = 100).
    {
        var path: std.ArrayList([]const u8) = .empty;
        try path.append(a, "d");
        var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = 4 };
        try rg.columns.append(a, .{ .file_path = null, .file_offset = 0, .meta_data = .{
            .type = .INT32,
            .encodings = .empty,
            .path_in_schema = path,
            .leaf = .of(0),
            .codec = .UNCOMPRESSED,
            .num_values = 4,
            .total_uncompressed_size = 0,
            .total_compressed_size = 0,
            .data_page_offset = 0,
            .index_page_offset = null,
            .dictionary_page_offset = null,
            .statistics = .{ .min_value = le(@as(i32, 10)), .max_value = le(@as(i32, 10)), .null_count = 0 },
        } });
        const root: schema.SchemaElement = .{
            .type = null,
            .type_length = null,
            .repetition_type = null,
            .name = "schema",
            .num_children = 1,
            .scale = null,
            .precision = null,
            .field_id = null,
        };
        const stored_leaf: schema.SchemaElement = .{
            .type = .INT32,
            .type_length = null,
            .repetition_type = .REQUIRED,
            .name = "d",
            .num_children = null,
            .scale = 1,
            .precision = 9,
            .field_id = null,
            .logical_type = .{ .DECIMAL = .{ .scale = 1, .precision = 9 } },
        };
        const settled_leaf: schema.SchemaElement = .{
            .type = .INT64,
            .type_length = null,
            .repetition_type = .REQUIRED,
            .name = "d",
            .num_children = null,
            .scale = 2,
            .precision = 10,
            .field_id = null,
            .logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 10 } },
        };
        var settled_elems: std.ArrayList(schema.SchemaElement) = .empty;
        try settled_elems.appendSlice(a, &.{ root, settled_leaf });
        const stored_elems = try a.dupe(schema.SchemaElement, &.{ root, stored_leaf });
        const meta: schema.FileMetaData = .{
            .version = 2,
            .schema = settled_elems,
            .stored = stored_elems,
            .num_rows = 4,
            .created_by = null,
            .row_groups = .empty,
        };
        const seg: cuts.Segment = .{ .n = 0, .rows = 4, .footer = .{ .meta = &meta, .rg = &rg } };
        // Cut for 1.00 (= 100 in settled scale-2) matches 1.0 (= 10 in stored scale-1) and keeps the chunk!
        try std.testing.expectEqual(.some, seg.judge(&.{.{ .column = .{ .id = .of(0), .set = .{ .keys = .{ .int = &.{100} } }, .keep_null = false } }}));
        // Cut for 0.10 (= 10 in settled scale-2) correctly skips!
        try std.testing.expectEqual(.none, seg.judge(&.{.{ .column = .{ .id = .of(0), .set = .{ .keys = .{ .int = &.{10} } }, .keep_null = false } }}));
        // Membership pushdown for {100} keeps the chunk, {10} skips it.
        try std.testing.expectEqual(.some, seg.judge(&.{.{ .column = .{ .id = .of(0), .set = .{ .membership = .{ .sorted = &.{100} } }, .keep_null = false } }}));
        try std.testing.expectEqual(.none, seg.judge(&.{.{ .column = .{ .id = .of(0), .set = .{ .membership = .{ .sorted = &.{10} } }, .keep_null = false } }}));
    }

    // 2. UINT_32 on physical INT32 containing UINT32_MAX: modern bounds keep 4294967295; deprecated bounds return .some.
    {
        var path: std.ArrayList([]const u8) = .empty;
        try path.append(a, "u");
        const root: schema.SchemaElement = .{
            .type = null,
            .type_length = null,
            .repetition_type = null,
            .name = "schema",
            .num_children = 1,
            .scale = null,
            .precision = null,
            .field_id = null,
        };
        const u32_leaf: schema.SchemaElement = .{
            .type = .INT32,
            .type_length = null,
            .repetition_type = .REQUIRED,
            .name = "u",
            .num_children = null,
            .scale = null,
            .precision = null,
            .field_id = null,
            .logical_type = .{ .INTEGER = .{ .bitWidth = 32, .isSigned = false } },
        };
        var elems: std.ArrayList(schema.SchemaElement) = .empty;
        try elems.appendSlice(a, &.{ root, u32_leaf });
        const meta: schema.FileMetaData = .{
            .version = 2,
            .schema = elems,
            .num_rows = 4,
            .created_by = null,
            .row_groups = .empty,
        };

        var rg_mod: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = 4 };
        try rg_mod.columns.append(a, .{ .file_path = null, .file_offset = 0, .meta_data = .{
            .type = .INT32,
            .encodings = .empty,
            .path_in_schema = path,
            .leaf = .of(0),
            .codec = .UNCOMPRESSED,
            .num_values = 4,
            .total_uncompressed_size = 0,
            .total_compressed_size = 0,
            .data_page_offset = 0,
            .index_page_offset = null,
            .dictionary_page_offset = null,
            .statistics = .{
                .min_value = le(@as(u32, 0)),
                .max_value = le(@as(u32, std.math.maxInt(u32))),
                .null_count = 0,
            },
        } });
        const seg_mod: cuts.Segment = .{ .n = 0, .rows = 4, .footer = .{ .meta = &meta, .rg = &rg_mod } };
        const max_u32: i64 = std.math.maxInt(u32);
        try std.testing.expectEqual(.some, seg_mod.judge(&.{.{ .column = .{ .id = .of(0), .set = .{ .keys = .{ .int = &.{max_u32} } }, .keep_null = false } }}));
        try std.testing.expectEqual(.none, seg_mod.judge(&.{.{ .column = .{ .id = .of(0), .set = .{ .keys = .{ .int = &.{max_u32 + 1} } }, .keep_null = false } }}));

        // Deprecated min/max on unsigned column: ignored -> conservative .some.
        var rg_dep: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = 4 };
        try rg_dep.columns.append(a, .{ .file_path = null, .file_offset = 0, .meta_data = .{
            .type = .INT32,
            .encodings = .empty,
            .path_in_schema = path,
            .leaf = .of(0),
            .codec = .UNCOMPRESSED,
            .num_values = 4,
            .total_uncompressed_size = 0,
            .total_compressed_size = 0,
            .data_page_offset = 0,
            .index_page_offset = null,
            .dictionary_page_offset = null,
            .statistics = .{
                .min = le(@as(i32, -1)),
                .max = le(@as(i32, 10)),
                .null_count = 0,
            },
        } });
        const seg_dep: cuts.Segment = .{ .n = 0, .rows = 4, .footer = .{ .meta = &meta, .rg = &rg_dep } };
        try std.testing.expectEqual(.some, seg_dep.judge(&.{.{ .column = .{ .id = .of(0), .set = .{ .keys = .{ .int = &.{max_u32} } }, .keep_null = false } }}));
    }
}

test "cuts: Cut.any evaluates min within branch, max across branches, missing stats, NULL/NaN, and Segment.passes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Two-column INT64 + DOUBLE schema: col 0 = a (INT64), col 1 = b (INT64), col 2 = f (DOUBLE).
    const mkCol = struct {
        fn mk(alloc: std.mem.Allocator, name: []const u8, pt: schema.Type, lo: ?[]const u8, hi: ?[]const u8, nulls: ?i64) !schema.ColumnChunk {
            var path: std.ArrayList([]const u8) = .empty;
            try path.append(alloc, name);
            return .{ .file_path = null, .file_offset = 0, .meta_data = .{
                .type = pt,
                .encodings = .empty,
                .path_in_schema = path,
                .leaf = .of(std.mem.indexOfScalar(u8, "abf", name[0]).?),
                .codec = .UNCOMPRESSED,
                .num_values = 10,
                .total_uncompressed_size = 0,
                .total_compressed_size = 0,
                .data_page_offset = 0,
                .index_page_offset = null,
                .dictionary_page_offset = null,
                .statistics = if (lo != null or hi != null or nulls != null) .{
                    .min_value = lo,
                    .max_value = hi,
                    .null_count = nulls,
                } else null,
            } };
        }
        fn le(alloc: std.mem.Allocator, v: anytype) ![]const u8 {
            const bytes = std.mem.toBytes(std.mem.nativeToLittle(@TypeOf(v), v));
            return alloc.dupe(u8, &bytes);
        }
    };

    var elems: std.ArrayList(schema.SchemaElement) = .empty;
    try elems.append(a, .{
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .name = "root",
        .num_children = 3,
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    for ([_]struct { name: []const u8, pt: schema.Type }{
        .{ .name = "a", .pt = .INT64 },
        .{ .name = "b", .pt = .INT64 },
        .{ .name = "f", .pt = .DOUBLE },
    }) |col| {
        try elems.append(a, .{
            .type = col.pt,
            .type_length = null,
            .repetition_type = .OPTIONAL,
            .name = col.name,
            .num_children = null,
            .scale = null,
            .precision = null,
            .field_id = null,
        });
    }
    const meta: schema.FileMetaData = .{
        .version = 2,
        .schema = elems,
        .num_rows = 10,
        .row_groups = .empty,
        .created_by = schema.ZPQ_CREATED_BY,
    };

    // RG with a in [200, 500] (no nulls), b in [10, 20] (no nulls), f in [1.0, 5.0] (no nulls).
    var rg: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = 10 };
    try rg.columns.append(a, try mkCol.mk(a, "a", .INT64, try mkCol.le(a, @as(i64, 200)), try mkCol.le(a, @as(i64, 500)), 0));
    try rg.columns.append(a, try mkCol.mk(a, "b", .INT64, try mkCol.le(a, @as(i64, 10)), try mkCol.le(a, @as(i64, 20)), 0));
    try rg.columns.append(a, try mkCol.mk(a, "f", .DOUBLE, try mkCol.le(a, @as(f64, 1.0)), try mkCol.le(a, @as(f64, 5.0)), 0));
    const seg: cuts.Segment = .{ .n = 0, .rows = 10, .footer = .{ .meta = &meta, .rg = &rg } };

    // 1. a < 100 OR a > 1000 -> .none on [200, 500].
    const br_lt = [_]C.Cut{.{ .column = .{ .id = .of(0), .set = .{ .range = .{ .int = .{ .upper = 100, .upper_inclusive = false } } }, .keep_null = false } }};
    const br_gt = [_]C.Cut{.{ .column = .{ .id = .of(0), .set = .{ .range = .{ .int = .{ .lower = 1000, .lower_inclusive = false } } }, .keep_null = false } }};
    const or_two: C.Cut = .{ .any = &.{ &br_lt, &br_gt } };
    try std.testing.expectEqual(.none, seg.judge(&.{or_two}));

    // 2. a < 100 OR a >= 200 -> .every (second branch proves all rows pass, 0 nulls).
    const br_ge200 = [_]C.Cut{.{ .column = .{ .id = .of(0), .set = .{ .range = .{ .int = .{ .lower = 200, .lower_inclusive = true } } }, .keep_null = false } }};
    const or_every: C.Cut = .{ .any = &.{ &br_lt, &br_ge200 } };
    try std.testing.expectEqual(.every, seg.judge(&.{or_every}));

    // 3. Segment.passes must check .any cuts when implied = true.
    const br_some = [_]C.Cut{.{ .column = .{ .id = .of(0), .set = .{ .range = .{ .int = .{ .upper = 300, .upper_inclusive = false } } }, .keep_null = false } }};
    const or_some: C.Cut = .{ .any = &.{ &br_some, &br_gt } };
    try std.testing.expectEqual(.some, seg.judge(&.{or_some}));
    const plan_some: C.ReadPlan = .{
        .source = .of(0),
        .columns = &.{.{ .column = .{ .id = .of(0) } }},
        .cuts = &.{or_some},
        .filter = .{ .program = .of(1), .reads = &.{.of(0)}, .only = &.{}, .implied = true },
    };
    try std.testing.expectEqual(@as(?C.ProgramId, null), seg.passes(plan_some));
    const plan_every: C.ReadPlan = .{
        .source = .of(0),
        .columns = &.{.{ .column = .{ .id = .of(0) } }},
        .cuts = &.{or_every},
        .filter = .{ .program = .of(1), .reads = &.{.of(0)}, .only = &.{}, .implied = true },
    };
    try std.testing.expectEqual(@as(?C.ProgramId, .of(1)), seg.passes(plan_every));

    // 4. (a = 1 AND b = 15) OR (a = 300 AND b = 99) -> both branches .none -> .none.
    const br_ab1 = [_]C.Cut{
        .{ .column = .{ .id = .of(0), .set = .{ .keys = .{ .int = &.{1} } }, .keep_null = false } },
        .{ .column = .{ .id = .of(1), .set = .{ .keys = .{ .int = &.{15} } }, .keep_null = false } },
    };
    const br_ab2 = [_]C.Cut{
        .{ .column = .{ .id = .of(0), .set = .{ .keys = .{ .int = &.{300} } }, .keep_null = false } },
        .{ .column = .{ .id = .of(1), .set = .{ .keys = .{ .int = &.{99} } }, .keep_null = false } },
    };
    try std.testing.expectEqual(.none, seg.judge(&.{.{ .any = &.{ &br_ab1, &br_ab2 } }}));

    // 5. Missing stats on one branch -> .some (never drops).
    var rg_miss: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = 10 };
    try rg_miss.columns.append(a, try mkCol.mk(a, "a", .INT64, try mkCol.le(a, @as(i64, 200)), try mkCol.le(a, @as(i64, 500)), 0));
    try rg_miss.columns.append(a, try mkCol.mk(a, "b", .INT64, null, null, null));
    try rg_miss.columns.append(a, try mkCol.mk(a, "f", .DOUBLE, try mkCol.le(a, @as(f64, 1.0)), try mkCol.le(a, @as(f64, 5.0)), 0));
    const seg_miss: cuts.Segment = .{ .n = 0, .rows = 10, .footer = .{ .meta = &meta, .rg = &rg_miss } };
    const br_b99 = [_]C.Cut{.{ .column = .{ .id = .of(1), .set = .{ .keys = .{ .int = &.{99} } }, .keep_null = false } }};
    try std.testing.expectEqual(.some, seg_miss.judge(&.{.{ .any = &.{ &br_lt, &br_b99 } }}));

    // 6. Empty .any is .none; empty branch is .every.
    try std.testing.expectEqual(.none, seg.judge(&.{.{ .any = &.{} }}));
    try std.testing.expectEqual(.every, seg.judge(&.{.{ .any = &.{&.{}} }}));

    // 7. Float NaN: f < 0.0 OR f > 10.0 on [1.0, 5.0] without NaN vs with NaN in min/max.
    const br_flt = [_]C.Cut{.{ .column = .{ .id = .of(2), .set = .{ .range = .{ .double = .{ .upper = 0.0, .upper_inclusive = false } } }, .keep_null = false } }};
    const br_fgt = [_]C.Cut{.{ .column = .{ .id = .of(2), .set = .{ .range = .{ .double = .{ .lower = 10.0, .lower_inclusive = false } } }, .keep_null = false } }};
    // Because float stats without NaN-free guarantee can still contain NaN (NaN > 10.0), prune.zig keeps .some.
    try std.testing.expectEqual(.some, seg.judge(&.{.{ .any = &.{ &br_flt, &br_fgt } }}));
    // When max is NaN, must NEVER prune (.some).
    var rg_nan: schema.RowGroup = .{ .columns = .empty, .total_byte_size = 0, .num_rows = 10 };
    try rg_nan.columns.append(a, try mkCol.mk(a, "a", .INT64, try mkCol.le(a, @as(i64, 200)), try mkCol.le(a, @as(i64, 500)), 0));
    try rg_nan.columns.append(a, try mkCol.mk(a, "b", .INT64, try mkCol.le(a, @as(i64, 10)), try mkCol.le(a, @as(i64, 20)), 0));
    try rg_nan.columns.append(a, try mkCol.mk(a, "f", .DOUBLE, try mkCol.le(a, @as(f64, 1.0)), try mkCol.le(a, std.math.nan(f64)), 0));
    const seg_nan: cuts.Segment = .{ .n = 0, .rows = 10, .footer = .{ .meta = &meta, .rg = &rg_nan } };
    try std.testing.expectEqual(.some, seg_nan.judge(&.{.{ .any = &.{ &br_flt, &br_fgt } }}));
}
