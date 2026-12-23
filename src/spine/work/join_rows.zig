//! The rows a join holds, column by column. Each worker puts in those it read. Then all of them are one table in the
//! order of the input, where a row's number is its place.
//!
//! If one worker read them all, its columns are that table: nothing is copied, and nothing is there twice. Otherwise all
//! workers copy them side by side. Texts stay where they were put, whoever put them there.
const std = @import("std");
const C = @import("../contract.zig");
const K = @import("keys.zig");
const R = @import("rows.zig");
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

    /// A run of the part it came from, and which row of the table its first one is.
    const From = struct { part: *const Part, run: Run, to: usize };
    /// A column of the table while it is filled.
    const Copy = struct { valid: []u64, values: Values(Slice) };

    fn Slice(comptime T: type) type {
        return []T;
    }

    pub fn init(allocator: Allocator, workers: usize) !Rows {
        const parts = try allocator.alloc(Part, workers);
        for (parts) |*part| part.* = .{ .allocator = allocator, .texts = .init(allocator) };
        return .{ .parts = parts, .memory = .init(allocator) };
    }

    pub fn deinit(r: *Rows) void {
        const allocator = r.memory.child_allocator;
        for (r.copies.items) |made| {
            allocator.free(made.valid);
            switch (made.values) {
                inline else => |values| allocator.free(values),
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
        for (r.parts) |*part| for (part.runs.items) |run| {
            r.from[runs] = .{ .part = part, .run = run, .to = 0 };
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
            switch (like.values) {
                inline else => |list, lane| {
                    const values = try allocator.alloc(std.meta.Child(@TypeOf(list.items)), r.len);
                    r.copies.appendAssumeCapacity(.{ .valid = valid, .values = @unionInit(Values(Slice), @tagName(lane), values) });
                    column.* = .{ .valid = valid, .data = @unionInit(@FieldType(C.Column, "data"), @tagName(lane), values) };
                },
            }
        }
    }

    /// Each worker, after that.
    pub fn copy(r: *const Rows, share: K.Share) void {
        const begin, const end = share.part(r.len);
        for (r.from) |from| {
            const first = @max(begin, from.to);
            const last = @min(end, from.to + from.run.len);
            if (first >= last) continue;
            const place = from.run.start + (first - from.to);
            for (r.copies.items, from.part.columns) |to, column| {
                if (to.valid.len > 0) for (first..last, place..) |row, at| {
                    if (column.nulls.isValidAt(at)) to.valid[row / 64] |= @as(u64, 1) << @truncate(row);
                };
                switch (to.values) {
                    inline else => |values, lane| {
                        const list = @field(column.values, @tagName(lane));
                        @memcpy(values[first..last], list.items[place..][0 .. last - first]);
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
    /// There from the first row on.
    columns: []Held = &.{},
    texts: std.heap.ArenaAllocator,
    runs: std.ArrayList(Run) = .empty,
    len: usize = 0,

    const Held = struct {
        nulls: R.NullBits = .{},
        values: Values(List),

        /// All there will ever be. Gives back what the lists have beyond their rows.
        fn whole(h: *Held, allocator: Allocator) C.Column {
            if (h.nulls.has_null) h.nulls.bits.shrinkAndFree(allocator, h.nulls.bits.items.len);
            const valid: []const u64 = if (h.nulls.has_null) h.nulls.bits.items else &.{};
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
                for (p.columns, columns) |*to, from| to.* = .{ .values = switch (R.columnType(from)) {
                    inline else => |lane| @unionInit(Values(List), @tagName(lane), .empty),
                } };
            }
            // A worker reads a segment alone, so what it keeps of one is a single run, however long the tiles are.
            const runs = p.runs.items;
            const n = lanes.each.len;
            if (runs.len > 0 and runs[runs.len - 1].first.segment == tile.segment) {
                runs[runs.len - 1].len += n;
            } else try p.runs.append(p.allocator, .{ .first = try tile.position(lanes.each[0]), .start = p.len, .len = n });
            for (p.columns, columns) |*to, from| try p.add(to, from, lanes);
            p.len += n;
        }
    }

    fn add(p: *Part, to: *Held, from: C.Column, lanes: R.Lanes) !void {
        if (to.values != R.columnType(from)) return error.KeyTypeMismatch;
        if (from.valid.len > 0 or to.nulls.has_null) for (lanes.each, p.len..) |lane, row| {
            if (R.valid(from.valid, lane)) //
                try to.nulls.markPresent(p.allocator, row)
            else
                try to.nulls.markNull(p.allocator, row);
        };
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
    const all = 5000;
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
    // Three numbers for each row, two of them with NULLs, one of these in codes, and a text of both kinds.
    const numbers = try a.alloc(i64, all);
    const codes = try a.alloc(u32, all);
    const texts = try a.alloc(C.Text, all);
    for (numbers, codes, texts, 0..) |*number, *code, *text, row| {
        number.* = @intCast(row);
        code.* = if (S.has(row)) @intCast(row % 3) else 99; // of a NULL it means nothing
        text.* = try std.fmt.allocPrint(a, "{d}", .{row * row});
    }
    const names: []const C.Text = &.{ "a", "", "ccc" };

    for ([_]usize{ 1, 3 }) |workers| for ([_]bool{ true, false }) |rising| for ([_]usize{ 1, 100, 1500 }) |most| {
        var held: Rows = try .init(t.allocator, workers);
        defer held.deinit();
        // Segments of 1500 rows, each in tiles of `most`. The last segment is a short one.
        const segments = 4;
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
                    .{ .valid = &valid, .data = .{ .dictionary = .{ .values = .{ .bytes = names }, .codes = codes[at..][0..n] } } },
                });
            }
        }
        try held.unite();
        for (0..workers) |n| held.copy(.{ .n = n, .of = workers });
        for (0..workers) |n| held.release(n);
        try t.expectEqual(workers == 1 and rising, held.copies.items.len == 0);

        var row: usize = 0;
        for (0..all) |input| if (S.kept(input)) {
            try t.expectEqual(@as(i64, @intCast(input)), held.columns[0].data.int[row]);
            for (held.columns[1..]) |column| try t.expectEqual(S.has(input), R.valid(column.valid, row));
            if (S.has(input)) {
                try t.expectEqual(@as(i64, @intCast(input)), held.columns[1].data.int[row]);
                try t.expectEqualStrings(texts[input], held.columns[2].data.bytes[row]);
                try t.expectEqualStrings(names[input % 3], held.columns[3].data.bytes[row]);
            }
            row += 1;
        };
        try t.expectEqual(row, held.len);
    };
}
