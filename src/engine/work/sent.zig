//! Groups on their way from one program to another, before their answers are worked out. A block has up to `rows.block`
//! of them, and in it stands one column after the other: the keys, where the groups begin, and what each total has. All
//! that is a number goes as whole words less the smallest of the block, in as few bytes as the largest needs.

const std = @import("std");
const c = @import("../contract.zig");
const groups_of = @import("group_table.zig");
const rows = @import("rows.zig");
const totals_of = @import("totals.zig");
const wire = @import("wire.zig");
const Allocator = std.mem.Allocator;
const Parts = groups_of.Parts;
const Part = groups_of.Part;
const Layout = groups_of.Layout;
const Out = wire.Out;
const In = wire.In;

/// The groups `from` and after, as they are numbered.
pub fn write(out: *Out, parts: *const Parts, from: usize, n: usize) !void {
    std.debug.assert(n > 0 and n <= rows.block);
    const layout = parts.list[0].layout;
    const places = parts.order[from..][0..n];
    var room: [rows.block]u64 = undefined;
    const words = room[0..n];
    try out.word(n);
    for (layout.keys, 0..) |key, k| try writeColumn(out, key.lane, n, Key{ .parts = parts, .places = places, .k = k });
    for (places, words) |place, *word| word.* = parts.list[place.part].startOf(place.group).segment;
    try out.column(words);
    for (places, words) |place, *word| word.* = parts.list[place.part].startOf(place.group).row;
    try out.column(words);
    for (layout.totals, 0..) |own, which| switch (own.keep) {
        inline else => |keep| if (comptime !canSend(keep)) return error.UnsupportedAggregate else {
            const Total = totals_of.Of(keep);
            for (0..Total.sent_words) |at| {
                for (places, words) |place, *word| word.* = parts.list[place.part].total(keep, which, place.group).sent()[at];
                try out.column(words);
            }
            if (@hasDecl(Total, "sendApart"))
                for (places) |place| try parts.list[place.part].total(keep, which, place.group).sendApart(out);
        },
    };
}

const Key = struct {
    parts: *const Parts,
    places: []const groups_of.Place,
    k: usize,

    fn at(key: Key, i: usize) ?rows.Value {
        return key.parts.list[key.places[i].part].value(key.k, key.places[i].group);
    }
};

/// Rows as they are, in a block of their own.
pub fn writeRows(out: *Out, schema: c.Schema, columns: []const c.Column, lanes: []const u32) !void {
    std.debug.assert(lanes.len > 0 and lanes.len <= rows.block);
    const Row = struct {
        column: c.Column,
        lanes: []const u32,

        fn at(row: @This(), i: usize) ?rows.Value {
            return rows.value(row.column, row.lanes[i]);
        }
    };
    try out.word(lanes.len);
    for (schema, columns) |field, column| try writeColumn(out, field.lane(), lanes.len, Row{ .column = column, .lanes = lanes });
}

/// `n` values, of which `from.at(i)` is the one of row `i`.
fn writeColumn(out: *Out, column: c.Lane, n: usize, from: anytype) !void {
    var room: [rows.block]u64 = undefined;
    const words = room[0..n];
    var valid: [rows.block / 8]u8 = @splat(0);
    var absent = false;
    for (0..n) |i| {
        if (from.at(i) == null) absent = true else valid[i / 8] |= @as(u8, 1) << @intCast(i % 8);
    }
    try out.raw(&.{@intFromBool(absent)});
    if (absent) try out.raw(valid[0 .. (n + 7) / 8]);
    switch (column) {
        inline .boolean, .int, .double => |lane| {
            for (words, 0..) |*word, i| word.* = if (from.at(i)) |x|
                wordOf(lane, @field(x, @tagName(lane)))
            else
                wordOf(lane, std.mem.zeroes(rows.Of(lane)));
            try out.column(words);
        },
        .wide => inline for (0..2) |half| {
            for (words, 0..) |*word, i| {
                const x = if (from.at(i)) |x| wire.zigzag(i128, x.wide) else 0;
                word.* = @truncate(x >> (64 * half));
            }
            try out.column(words);
        },
        .bytes => {
            for (words, 0..) |*word, i| word.* = if (from.at(i)) |x| x.bytes.len else 0;
            try out.column(words);
            for (0..n) |i| if (from.at(i)) |x| try out.raw(x.bytes);
        },
    }
}

/// Whether a total's state can go to another program. The others grow with the number of rows.
pub fn canSend(comptime keep: totals_of.Keep) bool {
    return @hasDecl(totals_of.Of(keep), "sent_words");
}

fn wordOf(comptime lane: c.Lane, x: rows.Of(lane)) u64 {
    return switch (lane) {
        .boolean => @intFromBool(x),
        // In the order of the numbers.
        .int => @as(u64, @bitCast(x)) ^ 1 << 63,
        .double => @bitCast(x),
        else => comptime unreachable,
    };
}
fn ofWord(comptime lane: c.Lane, word: u64) !rows.Of(lane) {
    return switch (lane) {
        .boolean => if (word > 1) error.DamagedGroups else word == 1,
        .int => @bitCast(word ^ 1 << 63),
        .double => @bitCast(word),
        else => comptime unreachable,
    };
}

/// Adds the rows in `bytes` to `tiles`, which say whose `share` they are. Everything that stays is a copy in `arena`.
pub fn readRows(arena: Allocator, tiles: *std.ArrayList(c.Tile), brief: Allocator, schema: c.Schema, share: u32, bytes: []const u8) !void {
    var in: In = .{ .left = bytes, .brief = brief, .share = share };
    while (in.left.len > 0) {
        const n = try lengthOf(&in);
        const columns = try brief.alloc(c.Column, schema.len);
        for (columns, schema) |*column, field| column.* = try readColumn(&in, field.lane(), n);
        const all: rows.Indices = .{ .range = .{ .start = 0, .len = n } };
        try tiles.append(arena, try rows.gather(arena, .{ .columns = columns }, all, .{ .copy_text = true, .segment = share }));
    }
}

fn lengthOf(in: *In) !usize {
    const n = std.math.cast(usize, try in.word()) orelse return error.DamagedGroups;
    return if (n == 0 or n > rows.block) error.DamagedGroups else n;
}

fn readColumn(in: *In, lane: c.Lane, n: usize) !c.Column {
    const a = in.brief;
    var valid: []u64 = &.{};
    if ((try in.raw(1))[0] != 0) {
        valid = try a.alloc(u64, (n + 63) / 64);
        @memset(valid, 0);
        for (try in.raw((n + 7) / 8), 0..) |byte, i| valid[i / 8] |= @as(u64, byte) << @intCast(i % 8 * 8);
    }
    return .{ .valid = valid, .data = switch (lane) {
        inline .boolean, .int, .double => |which| data: {
            const all = try a.alloc(rows.Of(which), n);
            for (all, try in.column(n)) |*x, word| x.* = try ofWord(which, word);
            break :data @unionInit(@FieldType(c.Column, "data"), @tagName(which), all);
        },
        .wide => data: {
            const all = try a.alloc(i128, n);
            for (all, try in.column(n), try in.column(n)) |*x, low, high| x.* = wire.unzigzag(i128, @as(u128, high) << 64 | low);
            break :data .{ .wide = all };
        },
        .bytes => data: {
            const all = try a.alloc(c.Text, n);
            for (all, try in.column(n)) |*x, len| x.* = try in.text(len);
            break :data .{ .bytes = all };
        },
    } };
}

/// Groups of the same keys and totals from many programs, put together.
pub const Merged = struct {
    a: Allocator,
    layout: Layout,
    part: [1]Part,
    parts: Parts,
    brief: std.heap.ArenaAllocator,

    /// `schema`: the keys, then the answers. All of it is borrowed. The rest has to stay where it is.
    pub fn init(m: *Merged, a: Allocator, schema: c.Schema, keys: usize, totals: []const c.Total, answers: []const c.Answer) !void {
        for (totals) |total| switch (total.keep) {
            inline else => |keep| if (!canSend(keep) or total.distinct != null) return error.UnsupportedAggregate,
        };
        m.* = .{
            .a = a,
            .layout = try .init(a, schema[0..keys], totals, answers, false),
            .part = undefined,
            .parts = .{ .schema = schema, .totals = totals },
            .brief = .init(a),
        };
        m.layout.purpose = .regroup;
        m.part[0] = .init(a, &m.layout);
        m.parts.list = &m.part;
    }

    pub fn deinit(m: *Merged) void {
        m.part[0].deinit();
        m.parts.freeNumbers(m.a);
        m.layout.deinit(m.a);
        m.brief.deinit();
    }

    /// Add the blocks in `bytes`, which nobody needs afterwards.
    pub fn add(m: *Merged, share: u32, bytes: []const u8) !void {
        var in: In = .{ .left = bytes, .brief = m.brief.allocator(), .share = share };
        while (in.left.len > 0) {
            defer _ = m.brief.reset(.retain_capacity);
            try m.block(&in);
        }
    }

    fn block(m: *Merged, in: *In) !void {
        const part = &m.part[0];
        const n = try lengthOf(in);
        const keys = try in.brief.alloc(c.Column, m.layout.keys.len);
        for (keys, m.layout.keys) |*key, own| key.* = try readColumn(in, own.lane, n);

        const positions = try in.brief.alloc(c.Position, n);
        for (positions, try in.column(n), try in.column(n)) |*position, segment, row| position.* = try in.position(segment, row);

        var lane_room: [rows.block]u32 = undefined;
        var hashes: [rows.block]u64 = undefined;
        var groups: [rows.block]u32 = undefined;
        for (lane_room[0..n], 0..) |*lane, i| lane.* = @intCast(i);
        const lanes: rows.Lanes = .of(lane_room[0..n]);
        rows.hash(.{ .columns = keys }, lanes.indices(), .equal, hashes[0..n], null);
        try part.findAll(keys, .{ .columns = keys, .len = n, .positions = positions }, lanes, hashes[0..n], groups[0..n]);

        for (m.layout.totals, 0..) |own, which| switch (own.keep) {
            inline else => |keep| if (comptime !canSend(keep)) unreachable else {
                const Total = totals_of.Of(keep);
                var columns: [Total.sent_words][]const u64 = undefined;
                for (&columns) |*column| column.* = try in.column(n);
                for (groups[0..n], 0..) |group, i| {
                    var words: [Total.sent_words]u64 = undefined;
                    for (&words, columns) |*word, column| word.* = column[i];
                    const more = try Total.received(words, in);
                    try part.mergeTotal(keep, which, group, &more);
                }
            },
        };
    }

    /// No more come. The answers are worked out now, and fail here if one can't be.
    pub fn finish(m: *Merged) !c.MergeableGroups {
        try m.part[0].finish();
        try m.parts.numberAll(m.a);
        return m.parts.mergeable();
    }
};

test "so many groups that they are numbered in pieces have the order of their rows, and all memory goes back" {
    const t = std.testing;
    const groups = 3 * 4096;
    // Every request in `finish` fails once, and in the end none does.
    var fails: usize = 0;
    while (true) : (fails += 1) {
        var limited: t.FailingAllocator = .init(t.allocator, .{});
        var m: Merged = undefined;
        try m.init(limited.allocator(), &.{.{ .name = "k", .meaning = .int64, .nullable = false }}, 1, &.{}, &.{});
        defer m.deinit();
        for (0..groups) |i| {
            const key: c.Column = .{ .data = .{ .int = &.{@intCast(i)} } };
            var hash: [1]u64 = undefined;
            rows.hash(.{ .columns = &.{key} }, rows.Lanes.of(&.{0}).indices(), .equal, &hash, null);
            // The last one that comes is the first in the input.
            _ = try m.part[0].findOne(&.{key}, 0, hash[0], .{ .segment = 0, .row = groups - 1 - i });
        }
        limited.fail_index = limited.alloc_index + fails;
        const merged = m.finish() catch |err| {
            try t.expectEqual(error.OutOfMemory, err);
            continue;
        };
        try t.expect(m.parts.pieces > 1);
        try t.expectEqual(groups, merged.view.len);
        var arena: std.heap.ArenaAllocator = .init(t.allocator);
        defer arena.deinit();
        const some = [_]usize{ 0, 1, groups / 2, groups - 1 };
        const tile = try merged.view.gather(merged.view.ctx, &some, .{ .allocator = arena.allocator(), .bytes = 0 });
        for (some, tile.columns[0].data.int[0..some.len]) |i, key| {
            try t.expectEqual(@as(i64, @intCast(groups - 1 - i)), key);
        }
        break;
    }
    // The order, the grid, and what is sorted in each part and each piece.
    try t.expect(fails >= 4);
}

test "the least and the largest text of a group come from several programs, however long, and all memory goes back" {
    const t = std.testing;
    const calls: []const c.Total = &.{ .{ .keep = .min_bytes, .arg = .of(1) }, .{ .keep = .max_bytes, .arg = .of(1) } };
    const answers: []const c.Answer = &.{ .{ .of = 0, .as = .itself }, .{ .of = 1, .as = .itself } };
    const schema: c.Schema = &.{
        .{ .name = "k", .meaning = .int64 },
        .{ .name = "least", .meaning = .text, .nullable = true },
        .{ .name = "largest", .meaning = .text, .nullable = true },
    };
    // None has room in the record. The second is the least and the third the largest, and both need more room.
    const texts = [_]c.Text{ &@as([30]u8, @splat('m')), &@as([70]u8, @splat('a')), &@as([150]u8, @splat('z')) };
    var all: Merged = undefined;
    try all.init(t.allocator, schema, 1, calls, answers);
    defer all.deinit();
    for (&texts, 0..) |*text, share| {
        var one: Merged = undefined;
        try one.init(t.allocator, schema, 1, calls, answers);
        defer one.deinit();
        const part = &one.part[0];
        const columns: [2]c.Column = .{ .{ .data = .{ .int = &.{7} } }, .{ .data = .{ .bytes = text[0..1] } } };
        const lane: rows.Lanes = .of(&.{0});
        var hash: [1]u64 = undefined;
        rows.hash(.{ .columns = columns[0..1] }, lane.indices(), .equal, &hash, null);
        const group = try part.findOne(columns[0..1], 0, hash[0], .{ .segment = 0, .row = 0 });
        for (0..calls.len) |which| try part.fold(which, &.{group}, lane, columns[1], null, .{ .segment = 0, .row = 0 });
        _ = try one.finish();
        var out: Out = .{ .a = t.allocator };
        defer out.bytes.deinit(t.allocator);
        try write(&out, &one.parts, 0, 1);
        try all.add(@intCast(share), out.bytes.items);
    }
    try t.expectEqual(1, (try all.finish()).view.len);
    try t.expectEqualStrings(texts[1], all.part[0].value(1, 0).?.bytes);
    try t.expectEqualStrings(texts[2], all.part[0].value(2, 0).?.bytes);
}
