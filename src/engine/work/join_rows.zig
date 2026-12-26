//! The rows a join holds, column by column. Each worker puts in those it read. Then all of them are one table in the
//! order of the input, where a row's number is its place.
//!
//! If one worker read them all, its columns are that table: nothing is copied, and nothing is there twice. Otherwise all
//! workers copy them side by side. Texts stay where they were put, whoever put them there.
//!
//! A column of texts of which few differ is held in codes, see `few_texts.zig`. But for a key: the index reads each row's.
const std = @import("std");
const C = @import("../contract.zig");
const K = @import("keys.zig");
const R = @import("rows.zig");
const few_texts = @import("few_texts.zig");
const FewTexts = few_texts.FewTexts;
const Allocator = std.mem.Allocator;

pub const Rows = struct {
    parts: []Part,
    memory: std.heap.ArenaAllocator,
    /// Of the table.
    columns: []C.Column = &.{},
    len: usize = 0,
    /// Those of its columns that are copied, by themselves: an arena would take half as much again for them.
    copies: std.ArrayList(Copy) = .empty,
    from: []From = &.{},

    /// A run of part `part`, and which row of the table its first one is.
    const From = struct { part: usize, run: Run, to: usize };
    /// A column of the table while it is filled.
    const Copy = struct {
        valid: []u64,
        values: union(enum) {
            plain: Values(Slice),
            /// And by part, what number in the table each of its numbers is.
            codes: struct { by_row: []u32, numbers: []const []const u32 },
        },
    };

    fn Slice(comptime T: type) type {
        return []T;
    }

    /// `keys` says of each column whether it is one. It has to outlive the rows.
    pub fn init(allocator: Allocator, workers: usize, keys: []const bool) !Rows {
        const parts = try allocator.alloc(Part, workers);
        for (parts) |*part| part.* = .{ .allocator = allocator, .keys = keys, .texts = .init(allocator) };
        return .{ .parts = parts, .memory = .init(allocator) };
    }

    pub fn deinit(r: *Rows) void {
        const allocator = r.memory.child_allocator;
        for (r.copies.items) |made| {
            allocator.free(made.valid);
            switch (made.values) {
                .plain => |plain| switch (plain) {
                    inline else => |values| allocator.free(values),
                },
                .codes => |codes| allocator.free(codes.by_row),
            }
        }
        for (r.parts) |*part| part.deinit();
        allocator.free(r.parts);
        r.memory.deinit();
        r.* = undefined;
    }

    /// Once, by one worker, when all rows are in. `columns` are there from then on. What they hold is, too, if the rows
    /// don't have to be copied, and otherwise as soon as all shares are.
    pub fn unite(r: *Rows) !void {
        var most = &r.parts[0];
        for (r.parts) |*part| {
            r.len += part.len;
            if (part.len > most.len) most = part;
        }
        if (r.len == 0) return;
        const a = r.memory.allocator();
        r.columns = try a.alloc(C.Column, most.columns.len);
        if (most.len == r.len and most.inOrder()) {
            for (most.columns, r.columns) |*from, *to| to.* = from.whole(most.allocator);
            return;
        }

        var runs: usize = 0;
        for (r.parts) |part| runs += part.runs.items.len;
        r.from = try a.alloc(From, runs);
        runs = 0;
        for (r.parts, 0..) |*part, n| for (part.runs.items) |run| {
            r.from[runs] = .{ .part = n, .run = run, .to = 0 };
            runs += 1;
        };
        std.mem.sortUnstable(From, r.from, {}, struct {
            fn before(_: void, one: From, other: From) bool {
                return one.run.first.before(other.run.first);
            }
        }.before);
        var to: usize = 0;
        for (r.from) |*from| {
            from.to = to;
            to += from.run.len;
        }

        try r.copies.ensureTotalCapacityPrecise(a, r.columns.len);
        const allocator = r.memory.child_allocator;
        for (r.columns, most.columns, 0..) |*column, like, n| {
            const nulls = for (r.parts) |part| {
                if (part.len > 0 and part.columns[n].nulls.has_null) break true;
            } else false;
            const valid = try allocator.alloc(u64, if (nulls) r.len / 64 + 1 else 0);
            errdefer allocator.free(valid);
            @memset(valid, 0);
            if (try r.fewOf(n)) |few| {
                const codes = try allocator.alloc(u32, r.len);
                r.copies.appendAssumeCapacity(.{ .valid = valid, .values = .{ .codes = .{ .by_row = codes, .numbers = few.numbers } } });
                column.* = inCodes(valid, few.texts, codes);
                continue;
            }
            switch (like.values) {
                inline else => |list, lane| {
                    const values = try allocator.alloc(std.meta.Child(@TypeOf(list.items)), r.len);
                    r.copies.appendAssumeCapacity(.{ .valid = valid, .values = .{ .plain = @unionInit(Values(Slice), @tagName(lane), values) } });
                    column.* = .{ .valid = valid, .data = @unionInit(@FieldType(C.Column, "data"), @tagName(lane), values) };
                },
            }
        }
    }

    /// The different texts of column `n` in all parts, and by part what number each of its own has among them. Null if
    /// they aren't few, or if it is no such column.
    fn fewOf(r: *Rows, n: usize) !?struct { texts: []const C.Text, numbers: []const []const u32 } {
        for (r.parts) |*part| if (part.len > 0 and part.columns[n].few == null) return null;
        const a = r.memory.allocator();
        const allocator = r.memory.child_allocator;
        var all: FewTexts = .{};
        defer all.deinit(allocator);
        const numbers = try a.alloc([]const u32, r.parts.len);
        for (r.parts, numbers) |*part, *to| {
            to.* = &.{};
            if (part.len == 0) continue;
            const own = try a.alloc(u32, part.columns[n].few.?.texts.items.len);
            for (part.columns[n].few.?.texts.items, own) |text, *number| //
                number.* = try all.numberOf(allocator, null, text) orelse return null;
            to.* = own;
        }
        return .{ .texts = try a.dupe(C.Text, all.texts.items), .numbers = numbers };
    }

    /// Each worker, after that.
    pub fn copy(r: *const Rows, share: K.Share) void {
        const begin, const end = share.part(r.len);
        for (r.from) |from| {
            const first = @max(begin, from.to);
            const last = @min(end, from.to + from.run.len);
            if (first >= last) continue;
            const place = from.run.start + (first - from.to);
            for (r.copies.items, r.parts[from.part].columns) |to, *column| {
                if (to.valid.len > 0) for (first..last, place..) |row, at| {
                    if (column.nulls.isValidAt(at)) to.valid[row / 64] |= @as(u64, 1) << @truncate(row);
                };
                switch (to.values) {
                    .codes => |codes| {
                        const numbers = codes.numbers[from.part];
                        // One that has only NULLs has no texts, so there is no number either.
                        if (numbers.len == 0) @memset(codes.by_row[first..last], 0) else //
                        for (codes.by_row[first..last], column.few.?.codes.items[place..][0 .. last - first]) |*code, own| code.* = numbers[own];
                    },
                    .plain => |plain| if (column.few) |*few| {
                        // Together the parts have too many.
                        for (plain.bytes[first..last], place..) |*text, at| text.* = few.textOf(at);
                    } else switch (plain) {
                        inline else => |values, lane| {
                            const list = @field(column.values, @tagName(lane));
                            @memcpy(values[first..last], list.items[place..][0 .. last - first]);
                        },
                    },
                }
            }
        }
    }

    /// After that: the rows of part `n` are in the table by now. Keeping them here too would take the same memory again
    /// for as long as the other side is read.
    pub fn release(r: *Rows, n: usize) void {
        if (r.copies.items.len > 0) r.parts[n].release();
    }
};

/// Some rows of a part that follow each other in one segment of the input.
const Run = struct { first: C.Position, start: usize, len: usize };

/// A held column in codes. It stays the same all the time, so any name will do for its texts.
fn inCodes(valid: []const u64, texts: []const C.Text, codes: []const u32) C.Column {
    return .{ .valid = valid, .data = .{ .dictionary = .{ .values = .{ .bytes = texts }, .codes = codes, .id = 0 } } };
}

fn Values(comptime Of: fn (type) type) type {
    return union(C.Lane) {
        boolean: Of(bool),
        int: Of(i64),
        wide: Of(i128),
        double: Of(f64),
        bytes: Of(C.Text),
    };
}

fn List(comptime T: type) type {
    return std.ArrayList(T);
}

/// What one worker read. An error ends the attempt, so nobody looks at the rows after one.
pub const Part = struct {
    allocator: Allocator,
    keys: []const bool,
    /// There from the first row on.
    columns: []Held = &.{},
    texts: std.heap.ArenaAllocator,
    runs: std.ArrayList(Run) = .empty,
    len: usize = 0,

    const Held = struct {
        nulls: R.NullBits = .{},
        /// None as long as `few` has them.
        values: Values(List),
        few: ?FewTexts = null,

        /// All there will ever be. Gives back what the lists have beyond their rows.
        fn whole(h: *Held, allocator: Allocator) C.Column {
            if (h.nulls.has_null) h.nulls.bits.shrinkAndFree(allocator, h.nulls.bits.items.len);
            const valid: []const u64 = if (h.nulls.has_null) h.nulls.bits.items else &.{};
            if (h.few) |*few| {
                few.settle(allocator);
                few.codes.shrinkAndFree(allocator, few.codes.items.len);
                return inCodes(valid, few.texts.items, few.codes.items);
            }
            switch (h.values) {
                inline else => |*list, lane| {
                    list.shrinkAndFree(allocator, list.items.len);
                    return .{ .valid = valid, .data = @unionInit(@FieldType(C.Column, "data"), @tagName(lane), list.items) };
                },
            }
        }
    };

    fn deinit(p: *Part) void {
        p.release();
        p.allocator.free(p.columns);
        p.runs.deinit(p.allocator);
        p.texts.deinit();
    }

    /// Give back all but the texts.
    fn release(p: *Part) void {
        for (p.columns) |*column| {
            column.nulls.deinit(p.allocator);
            if (column.few) |*few| few.deinit(p.allocator);
            switch (column.values) {
                inline else => |*list| list.clearAndFree(p.allocator),
            }
        }
    }

    fn inOrder(p: *const Part) bool {
        const runs = p.runs.items;
        for (runs[0 .. runs.len - 1], runs[1..]) |one, next| if (!one.first.before(next.first)) return false;
        return true;
    }

    /// Put in the kept rows of `tile`, with what `columns` have in its lanes.
    pub fn append(p: *Part, tile: C.Tile, columns: []const C.Column) !void {
        var buffer: [R.block]u32 = undefined;
        var at: usize = 0;
        while (R.nextBlock(tile, &at, &buffer)) |lanes| {
            if (p.len == 0 and p.columns.len == 0) {
                p.columns = try p.allocator.alloc(Held, columns.len);
                for (p.columns, columns, p.keys) |*to, from, is_key| to.* = .{
                    .values = switch (R.columnType(from)) {
                        inline else => |lane| @unionInit(Values(List), @tagName(lane), .empty),
                    },
                    .few = if (R.columnType(from) == .bytes and !is_key) .{} else null,
                };
            }
            // A worker reads a segment alone, so what it keeps of one is a single run, however long the tiles are.
            const runs = p.runs.items;
            const n = lanes.each.len;
            if (runs.len > 0 and runs[runs.len - 1].first.segment == tile.segment) {
                runs[runs.len - 1].len += n;
            } else try p.runs.append(p.allocator, .{ .first = try tile.position(lanes.each[0]), .start = p.len, .len = n });
            for (p.columns, columns) |*to, from| try p.add(to, from, lanes, tile.segment);
            p.len += n;
        }
    }

    fn add(p: *Part, to: *Held, from: C.Column, lanes: R.Lanes, segment: u64) !void {
        if (to.values != R.columnType(from)) return error.KeyTypeMismatch;
        if (from.valid.len > 0 or to.nulls.has_null) for (lanes.each, p.len..) |lane, row| {
            if (R.valid(from.valid, lane)) //
                try to.nulls.markPresent(p.allocator, row)
            else
                try to.nulls.markNull(p.allocator, row);
        };
        if (to.few) |*few| {
            const copies = p.texts.allocator();
            if (try few.append(p.allocator, copies, from, lanes, segment)) return;
            // Too many. From here on each row has its own, and those that are there get theirs.
            const list = &to.values.bytes;
            try R.reserve(list, p.allocator, p.len + lanes.each.len);
            for (list.addManyAsSliceAssumeCapacity(p.len), 0..) |*text, row| text.* = few.textOf(row);
            few.deinit(p.allocator);
            to.few = null;
        }
        switch (to.values) {
            inline else => |*list, tag| {
                const n = lanes.each.len;
                try R.reserve(list, p.allocator, n);
                const out = list.addManyAsSliceAssumeCapacity(n);
                const text = tag == .bytes;
                const none = if (text) "" else std.mem.zeroes(std.meta.Child(@TypeOf(out)));
                switch (from.data) {
                    .omitted => unreachable, // it has no type
                    .dictionary => |its| {
                        const values = @field(its.values, @tagName(tag));
                        for (out, lanes.each) |*value, lane| //
                            value.* = if (R.valid(from.valid, lane)) values[its.codes[lane]] else none;
                    },
                    else => {
                        const values = @field(from.data, @tagName(tag));
                        if (text and from.valid.len > 0) {
                            for (out, lanes.each) |*value, lane| value.* = if (R.valid(from.valid, lane)) values[lane] else none;
                        } else if (lanes.run) {
                            @memcpy(out, values[lanes.each[0]..][0..n]);
                        } else for (out, lanes.each) |*value, lane| value.* = values[lane];
                    },
                }
                if (text) try p.own(out);
            },
        }
    }

    /// Copies what these texts lie in, which is only lent.
    fn own(p: *Part, texts: []C.Text) !void {
        var bytes: usize = 0;
        for (texts) |text| bytes += text.len;
        var free = try p.texts.allocator().alloc(u8, bytes);
        for (texts) |*text| {
            const to = free[0..text.len];
            free = free[text.len..];
            @memcpy(to, text.*);
            text.* = to;
        }
    }
};

test "join rows: any workers make the same table, and one makes it without a copy" {
    const t = std.testing;
    const all = 8000;
    const S = struct {
        fn has(row: usize) bool {
            return row % 7 != 3;
        }
        fn kept(row: usize) bool {
            return row % 5 != 1 and (row < 1024 or row > 1300);
        }
    };
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    // For each row a number, with NULLs and without, a text that no other row has, and one of three, in codes and not.
    const numbers = try a.alloc(i64, all);
    const codes = try a.alloc(u32, all);
    const texts = try a.alloc(C.Text, all);
    for (numbers, codes, texts, 0..) |*number, *code, *text, row| {
        number.* = @intCast(row);
        code.* = if (S.has(row)) @intCast(row % 3) else 99; // of a NULL it means nothing
        text.* = try std.fmt.allocPrint(a, "{d}", .{row * row});
    }
    const names: []const C.Text = &.{ "a", "", "ccc" };
    const plain = try a.alloc(C.Text, all);
    for (plain, 0..) |*text, row| text.* = names[row % 3];
    const coded: C.Dictionary = .{ .values = .{ .bytes = names }, .codes = codes };

    // The last is a key.
    const keys = [_]bool{ false, false, false, false, false, false, true };
    for ([_]usize{ 1, 3 }) |workers| for ([_]bool{ true, false }) |rising| for ([_]usize{ 1, 100, 1500 }) |most| {
        var held: Rows = try .init(t.allocator, workers, &keys);
        defer held.deinit();
        // Segments of 1500 rows, each in tiles of `most`. The last segment is a short one.
        const segments = 6;
        for (0..segments) |nth| {
            const segment = if (rising) nth else segments - 1 - nth;
            const first = segment * 1500;
            const end = @min(all, first + 1500);
            var at = first;
            while (at < end) {
                const n = @min(most, end - at);
                defer at += n;
                var valid: [1500 / 64 + 1]u64 = @splat(0);
                var keep: [1500 / 64 + 1]u64 = @splat(0);
                for (0..n) |lane| {
                    if (S.has(at + lane)) valid[lane / 64] |= @as(u64, 1) << @truncate(lane);
                    if (S.kept(at + lane)) keep[lane / 64] |= @as(u64, 1) << @truncate(lane);
                }
                try held.parts[segment % workers].append(.{
                    .segment = segment,
                    .first = at - first,
                    .len = n,
                    .keep = keep[0 .. (n + 63) / 64],
                    .columns = &.{},
                }, &.{
                    .{ .data = .{ .int = numbers[at..][0..n] } },
                    .{ .valid = &valid, .data = .{ .int = numbers[at..][0..n] } },
                    .{ .valid = &valid, .data = .{ .bytes = texts[at..][0..n] } },
                    .{ .valid = &valid, .data = .{ .bytes = plain[at..][0..n] } },
                    .{ .valid = &valid, .data = .{ .dictionary = .{ .values = coded.values, .codes = codes[at..][0..n] } } },
                    .{ .valid = &valid, .data = .{ .dictionary = .{ .values = coded.values, .codes = codes[at..][0..n], .id = 1 } } },
                    .{ .valid = &valid, .data = .{ .dictionary = .{ .values = coded.values, .codes = codes[at..][0..n], .id = 1 } } },
                });
            }
        }
        try held.unite();
        for (0..workers) |n| held.copy(.{ .n = n, .of = workers });
        for (0..workers) |n| held.release(n);
        try t.expectEqual(workers == 1 and rising, held.copies.items.len == 0);
        // However many workers there are, and whatever one of them has.
        try t.expect(held.columns[2].data == .bytes and held.columns[6].data == .bytes);
        for (held.columns[3..6]) |column| try t.expectEqual(names.len, column.data.dictionary.values.bytes.len);

        var row: usize = 0;
        for (0..all) |input| if (S.kept(input)) {
            const texts_of_it = [_]C.Text{ texts[input], names[input % 3], names[input % 3], names[input % 3], names[input % 3] };
            try t.expectEqual(@as(i64, @intCast(input)), held.columns[0].data.int[row]);
            for (held.columns[1..]) |column| try t.expectEqual(S.has(input), R.valid(column.valid, row));
            if (S.has(input)) {
                try t.expectEqual(@as(i64, @intCast(input)), held.columns[1].data.int[row]);
                for (held.columns[2..], texts_of_it) |column, text| try t.expectEqualStrings(text, R.value(column, row).?.bytes);
            }
            row += 1;
        };
        try t.expectEqual(row, held.len);
    };
}

test "join rows: a column of texts is in codes up to a number of different ones, and one with only NULLs has none" {
    const t = std.testing;
    var arena: std.heap.ArenaAllocator = .init(t.allocator);
    defer arena.deinit();
    const texts = try arena.allocator().alloc(C.Text, few_texts.most + 1);
    for (texts, 0..) |*text, n| text.* = try std.fmt.allocPrint(arena.allocator(), "{d}", .{n});
    const no_row = try arena.allocator().alloc(u64, few_texts.most / 64 + 1);
    @memset(no_row, 0);
    for ([_]usize{ 1, 2 }) |workers| for ([_]usize{ few_texts.most, few_texts.most + 1 }) |n| {
        var held: Rows = try .init(t.allocator, workers, &.{ false, false });
        defer held.deinit();
        // Twice the same, so what the workers have adds up to more than there is.
        for (0..2) |segment| try held.parts[segment % workers].append(.{ .segment = segment, .len = n, .columns = &.{} }, &.{
            .{ .data = .{ .bytes = texts[0..n] } },
            .{ .valid = no_row, .data = .{ .bytes = texts[0..n] } },
        });
        try held.unite();
        for (0..workers) |nth| held.copy(.{ .n = nth, .of = workers });
        try t.expectEqual(n == few_texts.most, held.columns[0].data == .dictionary);
        for (0..2 * n) |row| try t.expectEqualStrings(texts[row % n], R.value(held.columns[0], row).?.bytes);
        try t.expectEqual(0, held.columns[1].data.dictionary.values.bytes.len);
        try t.expectEqual(null, R.value(held.columns[1], n));
    };
}
