//! Worker-local normalized row runs. Keys and tails remain owned until the final ordering has completed.
const std = @import("std");
const rank = @import("rank.zig");
const radix = @import("row_radix_sort.zig");
const sample = @import("row_sample_sort.zig");
const memory = @import("../core/memory.zig");

pub const Mode = enum { heap, select, full };

pub const Run = struct {
    tails: rank.KeyTails,
    entries: std.ArrayList(sample.Entry) = .empty,
    scratch: std.ArrayList(u8) = .empty,
    keep: usize,
    cache: usize,
    mode: Mode,
    live_tail: usize = 0,
    /// The item (row group, in scan order) whose rows are being offered: kept with each row, so the winners' row
    /// groups are known after the sort without a lookup.
    item: usize = 0,

    pub fn init(allocator: std.mem.Allocator, budget: *memory.SharedBudget, id: u16, keep: usize, cache: usize) Run {
        return .{
            .tails = .{ .charged = .{ .child = allocator, .budget = budget }, .run_id = id },
            .keep = keep,
            .cache = cache,
            .mode = if (keep == std.math.maxInt(usize))
                .full
            else if (keep <= cache / @sizeOf(sample.Entry))
                .heap
            else
                .select,
        };
    }

    /// Give the entries back, once copied out; their key tails stay.
    pub fn dropEntries(self: *Run) void {
        self.entries.deinit(self.tails.charged.allocator());
        self.entries = .empty;
    }

    pub fn deinit(self: *Run) void {
        self.entries.deinit(self.tails.charged.allocator());
        self.scratch.deinit(self.tails.charged.allocator());
        self.tails.deinit();
    }

    pub fn offerCells(self: *Run, bound: []const rank.BoundKey, cells: []const rank.SortCell, pos: rank.RowPos) !void {
        var size: usize = 0;
        for (bound, cells) |b, cell| {
            const width = if (b.valueWidth()) |w| w + 1 else if (cell == .str)
                try std.math.add(usize, try std.math.mul(usize, cell.str.len, 2), 3)
            else
                1;
            size = try std.math.add(usize, size, width);
        }
        try self.scratch.resize(self.tails.charged.allocator(), size);
        var w: std.Io.Writer = .fixed(self.scratch.items);
        for (bound, cells) |b, cell| try rank.encodeBoundCell(&w, b, cell);
        try self.offer(w.buffered(), pos);
    }

    fn less(self: *const Run, a: sample.Entry, b: sample.Entry) bool {
        return a.key.order(self.tails.bytes.items, b.key, self.tails.bytes.items) == .lt;
    }

    fn later(self: *const Run, a: sample.Entry, b: sample.Entry) bool {
        return self.less(b, a);
    }

    fn siftUp(self: *Run, initial: usize) void {
        var i = initial;
        while (i > 0) {
            const parent = (i - 1) / 2;
            if (!self.later(self.entries.items[i], self.entries.items[parent])) break;
            std.mem.swap(sample.Entry, &self.entries.items[i], &self.entries.items[parent]);
            i = parent;
        }
    }

    fn siftDown(self: *Run) void {
        var i: usize = 0;
        while (i < self.entries.items.len / 2) {
            const left = i * 2 + 1;
            const right = left + 1;
            const child = if (right < self.entries.items.len and
                self.later(self.entries.items[right], self.entries.items[left])) right else left;
            if (!self.later(self.entries.items[child], self.entries.items[i])) break;
            std.mem.swap(sample.Entry, &self.entries.items[child], &self.entries.items[i]);
            i = child;
        }
    }

    /// A pivot that does not depend on the order the entries arrive in: the median of three, drawn by a fixed generator.
    /// The middle element was the extreme one at every pass on input that improves group after group (a descending
    /// column read in ascending order), which spent the depth guard and then a full sort on each trim. Any pivot keeps
    /// the same `keep` entries (the order is total), so the choice cannot change a byte.
    fn pivotOf(self: *const Run, lo: usize, hi: usize, state: *u64) sample.Entry {
        var picks: [3]sample.Entry = undefined;
        for (&picks) |*pick| {
            state.* = state.* *% 6364136223846793005 +% 1442695040888963407;
            pick.* = self.entries.items[lo + @as(usize, @intCast((state.* >> 33) % (hi - lo)))];
        }
        if (self.less(picks[1], picks[0])) std.mem.swap(sample.Entry, &picks[0], &picks[1]);
        if (self.less(picks[2], picks[1])) std.mem.swap(sample.Entry, &picks[1], &picks[2]);
        if (self.less(picks[1], picks[0])) std.mem.swap(sample.Entry, &picks[0], &picks[1]);
        return picks[1];
    }

    /// Partition around the full key and source position. The depth guard bounds adversarial inputs.
    fn trim(self: *Run) void {
        var lo: usize = 0;
        var hi = self.entries.items.len;
        var depth: usize = 2 * @as(usize, @bitSizeOf(usize));
        var state: u64 = 0x9e3779b97f4a7c15;
        while (lo < hi and self.keep > lo and self.keep < hi) {
            if (depth == 0) {
                std.mem.sortUnstable(sample.Entry, self.entries.items[lo..hi], self, less);
                break;
            }
            depth -= 1;
            const pivot = self.pivotOf(lo, hi, &state);
            var i = lo;
            var left = lo;
            var right = hi;
            while (i < right) {
                if (self.less(self.entries.items[i], pivot)) {
                    std.mem.swap(sample.Entry, &self.entries.items[i], &self.entries.items[left]);
                    i += 1;
                    left += 1;
                } else if (self.less(pivot, self.entries.items[i])) {
                    right -= 1;
                    std.mem.swap(sample.Entry, &self.entries.items[i], &self.entries.items[right]);
                } else {
                    i += 1;
                }
            }
            if (self.keep <= left) hi = left else if (self.keep >= right) lo = right else break;
        }
        for (self.entries.items[self.keep..]) |entry| self.live_tail -= entry.key.tail_len;
        self.entries.items.len = self.keep;
    }

    /// Discard tails of evicted rows before they can grow with the number of scanned rows.
    fn compact(self: *Run) !void {
        if (self.tails.bytes.items.len <= 2 *| @max(self.live_tail, self.cache)) return;
        var fresh: rank.KeyTails = .{
            .charged = .{ .child = self.tails.charged.child, .budget = self.tails.charged.budget },
            .run_id = self.tails.run_id,
        };
        errdefer fresh.deinit();
        const allocator = fresh.charged.allocator();
        for (self.entries.items) |*entry| {
            const key = &entry.key;
            const tail = self.tails.bytes.items[key.tail_offset..][0..key.tail_len];
            const offset = std.math.cast(u32, fresh.bytes.items.len) orelse return error.KeyArenaTooLarge;
            try fresh.bytes.appendSlice(allocator, tail);
            key.tail_offset = offset;
        }
        self.tails.deinit();
        self.tails = fresh;
    }

    pub fn offer(self: *Run, bytes: []const u8, pos: rank.RowPos) !void {
        if (self.keep == 0) return;
        var candidate: rank.InlineEntry = .{
            .prefix = @splat(0),
            .prefix_len = @intCast(@min(16, bytes.len)),
            .tail_offset = 0,
            .tail_len = std.math.cast(u32, bytes.len -| 16) orelse return error.KeyArenaTooLarge,
            .position = rank.encodeRowPos(pos),
            .run_id = self.tails.run_id,
        };
        @memcpy(candidate.prefix[0..candidate.prefix_len], bytes[0..candidate.prefix_len]);
        if (self.mode == .heap and self.entries.items.len == self.keep) {
            const worst = self.entries.items[0].key;
            if (candidate.order(bytes[@min(16, bytes.len)..], worst, self.tails.bytes.items) != .lt) return;
            self.live_tail -= worst.tail_len;
            self.entries.items[0] = .{ .key = try self.tails.append(bytes, pos), .index = self.item };
            self.live_tail += candidate.tail_len;
            self.siftDown();
        } else {
            const entry: sample.Entry = .{ .key = try self.tails.append(bytes, pos), .index = self.item };
            try self.entries.append(self.tails.charged.allocator(), entry);
            self.live_tail += entry.key.tail_len;
            if (self.mode == .heap) self.siftUp(self.entries.items.len - 1);
            if (self.mode == .select and self.entries.items.len >= self.keep *| 2) self.trim();
        }
        try self.compact();
    }

    pub fn finish(self: *Run) void {
        if (self.mode == .select and self.entries.items.len > self.keep) self.trim();
    }

    fn keyByte(self: *const Run, key: rank.InlineEntry, i: usize) u8 {
        return if (i < key.prefix_len) key.prefix[i] else self.tails.bytes.items[key.tail_offset + i - key.prefix_len];
    }

    /// A full worker's worst first key is a safe shared cutoff, even when later keys break its ties.
    pub fn cutoff(self: *Run, bound: rank.BoundKey) !?rank.SortCell {
        if (self.mode == .full or self.keep == 0 or self.entries.items.len < self.keep) return null;
        self.finish();
        var worst = self.entries.items[0];
        if (self.mode == .select) for (self.entries.items[1..]) |entry| {
            if (self.later(entry, worst)) worst = entry;
        };
        const key = worst.key;
        if (bound.kind == .string) {
            var at: usize = 0;
            if (bound.nullable) {
                const marker = self.keyByte(key, at);
                at += 1;
                if (marker == radix.nullMarker(bound.nulls_first)) return .null;
            }
            const mask = radix.descMask(bound.descending);
            const len = @as(usize, key.prefix_len) + key.tail_len;
            try self.scratch.resize(self.tails.charged.allocator(), len);
            var out: usize = 0;
            while (at < len) {
                const byte = self.keyByte(key, at) ^ mask;
                at += 1;
                if (byte == 0) {
                    if (at == len) return error.InvalidKey;
                    const escaped = self.keyByte(key, at) ^ mask;
                    at += 1;
                    if (escaped == 0) return .{ .str = self.scratch.items[0..out] };
                    if (escaped != 0xff) return error.InvalidKey;
                }
                self.scratch.items[out] = byte;
                out += 1;
            }
            return error.InvalidKey;
        }
        const total = bound.fixedWidth().?;
        var fixed: [17]u8 = undefined;
        for (0..total) |i| fixed[i] = self.keyByte(key, i);
        return radix.decodeFixedWidth(bound.kind, bound.nullable, bound.descending, bound.nulls_first, fixed[0..total]);
    }
};

test "worker runs retain stable best rows and release the ledger" {
    const t = std.testing;
    for ([_]usize{ 1, 9, std.math.maxInt(usize) }) |keep| {
        var budget: memory.SharedBudget = .{ .limit = 1 << 20 };
        var run = Run.init(t.allocator, &budget, 0, keep, 128);
        const expected_mode: @TypeOf(run.mode) = if (keep == 1) .heap else if (keep == 9) .select else .full;
        try t.expectEqual(expected_mode, run.mode);
        for (0..100) |i| {
            var bytes: [24]u8 = @splat('a');
            std.mem.writeInt(u64, bytes[16..24], 99 - i, .big);
            try run.offer(&bytes, .{ .file = 0, .rg = 0, .ord = @intCast(i) });
        }
        run.finish();
        try t.expectEqual(@min(keep, 100), run.entries.items.len);
        for (run.entries.items) |entry| {
            const tail = run.tails.bytes.items[entry.key.tail_offset..][0..entry.key.tail_len];
            try t.expect(std.mem.readInt(u64, tail[0..8], .big) < @min(keep, 100));
        }
        run.deinit();
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    }
}

test "worker entries remember their item, and giving the entries back keeps the tails" {
    const t = std.testing;
    for ([_]usize{ 2, 9, std.math.maxInt(usize) }) |keep| {
        var budget: memory.SharedBudget = .{ .limit = 1 << 20 };
        var run = Run.init(t.allocator, &budget, 0, keep, 128);
        defer run.deinit();
        for (0..60) |i| {
            run.item = i / 20;
            var bytes: [24]u8 = @splat('a');
            std.mem.writeInt(u64, bytes[16..24], @intCast(i % 7), .big);
            try run.offer(&bytes, .{ .file = 0, .rg = @intCast(i / 20), .ord = @intCast(i) });
        }
        run.finish();
        for (run.entries.items) |entry| {
            const ord = std.mem.readInt(u32, entry.key.position[8..12], .big);
            try t.expectEqual(@as(usize, ord / 20), entry.index);
        }
        const held = budget.used.load(.monotonic);
        const tails = run.tails.bytes.capacity;
        run.dropEntries();
        try t.expectEqual(@as(usize, 0), run.entries.items.len);
        try t.expect(budget.used.load(.monotonic) < held);
        try t.expect(budget.used.load(.monotonic) >= tails);
    }
}

test "trimming keeps the best entries of input that improves group after group" {
    const t = std.testing;
    var budget: memory.SharedBudget = .{ .limit = 64 << 20 };
    const keep: usize = 1000;
    var run = Run.init(t.allocator, &budget, 0, keep, 128);
    defer run.deinit();
    // Eleven groups of 1,000 rows, each wholly better than the last, ascending within: a descending column in order.
    for (0..11) |g| for (0..1000) |i| {
        var bytes: [24]u8 = @splat('a');
        std.mem.writeInt(u64, bytes[16..24], (10 - g) * 1_000_000 + i, .big);
        try run.offer(&bytes, .{ .file = 0, .rg = @intCast(g), .ord = @intCast(i) });
    };
    run.finish();
    try t.expectEqual(keep, run.entries.items.len);
    // The best group is the last: every entry kept is one of its rows.
    for (run.entries.items) |entry| try t.expectEqual(@as(u32, 10), std.mem.readInt(u32, entry.key.position[4..8], .big));
}

test "worker run allocation failures release all charged memory" {
    const t = std.testing;
    const Check = struct {
        fn run(a: std.mem.Allocator, keep: usize) !void {
            var budget: memory.SharedBudget = .{ .limit = 1 << 20 };
            defer std.debug.assert(budget.used.load(.monotonic) == 0);
            {
                var local = Run.init(a, &budget, 0, keep, 128);
                defer local.deinit();
                for (0..80) |i| {
                    var bytes: [40]u8 = @splat('x');
                    std.mem.writeInt(u64, bytes[32..40], 79 - i, .big);
                    try local.offer(&bytes, .{ .file = 0, .rg = 0, .ord = @intCast(i) });
                }
                local.finish();
            }
            try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
        }
    };
    for ([_]usize{ 2, 9, std.math.maxInt(usize) }) |keep| {
        try t.checkAllAllocationFailures(t.allocator, Check.run, .{keep});
    }
}

test "worker runs break shared-prefix ties by position" {
    const t = std.testing;
    for ([_]usize{ 2, 15, std.math.maxInt(usize) }) |keep| {
        var budget: memory.SharedBudget = .{ .limit = 1 << 20 };
        var run = Run.init(t.allocator, &budget, 0, keep, 128);
        defer run.deinit();
        for (0..300) |i| {
            var bytes: [20]u8 = @splat('x');
            bytes[19] = @intCast(i % 3);
            try run.offer(&bytes, .{ .file = 0, .rg = 0, .ord = @intCast(299 - i) });
        }
        run.finish();
        std.mem.sortUnstable(sample.Entry, run.entries.items, @as(*const Run, &run), Run.less);
        for (run.entries.items, 0..) |entry, i| {
            const pos = std.mem.readInt(u32, entry.key.position[8..12], .big);
            try t.expectEqual(@as(u32, @intCast(2 + i * 3)), pos);
            if (i == 99) break;
        }
    }
}

test "worker large keeps reserve only observed rows" {
    const t = std.testing;
    var budget: memory.SharedBudget = .{ .limit = 4096 };
    var run = Run.init(t.allocator, &budget, 0, std.math.maxInt(usize) - 1, 128);
    try t.expectEqual(@TypeOf(run.mode).select, run.mode);
    for (0..3) |i| try run.offer("key", .{ .file = 0, .rg = 0, .ord = @intCast(i) });
    run.finish();
    try t.expectEqual(@as(usize, 3), run.entries.items.len);
    try t.expect(budget.used.load(.monotonic) < 4096);
    run.deinit();
    try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
}

test "worker run rejects an unfunded entry without leaking" {
    const t = std.testing;
    for ([_]usize{ 0, 32, 1024 }) |limit| {
        var budget: memory.SharedBudget = .{ .limit = limit };
        var run = Run.init(t.allocator, &budget, 0, 1, 128);
        const got = run.offer("a key longer than the inline prefix", .{ .file = 0, .rg = 0 });
        if (limit < 1024) {
            if (got) |_| return error.TestUnexpectedResult else |err| {
                try t.expect(err == error.OutOfMemory or err == error.ExceededMemoryBudget);
            }
        } else {
            try got;
        }
        run.deinit();
        try t.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
    }
}

test "worker cutoffs recover the first bound key" {
    const t = std.testing;
    const examples = [_]struct { kind: rank.KeyKind, value: rank.SortCell }{
        .{ .kind = .boolean, .value = .{ .int = 1 } },
        .{ .kind = .i32, .value = .{ .int = std.math.minInt(i32) } },
        .{ .kind = .i64, .value = .{ .int = -34567 } },
        .{ .kind = .i128, .value = .{ .int = std.math.minInt(i128) } },
        .{ .kind = .u32, .value = .{ .int = std.math.maxInt(u32) } },
        .{ .kind = .u64, .value = .{ .int = std.math.maxInt(u64) } },
        .{ .kind = .float, .value = .{ .float = -123.25 } },
        .{ .kind = .string, .value = .{ .str = "abcdefghijklmnop\x00long-tail" } },
    };
    for (examples) |example| for ([_]bool{ false, true }) |desc| for ([_]bool{ false, true }) |first| {
        var budget: memory.SharedBudget = .{ .limit = 4096 };
        var run = Run.init(t.allocator, &budget, 0, 1, 128);
        defer run.deinit();
        const bound: rank.BoundKey = .{ .kind = example.kind, .nullable = true, .descending = desc, .nulls_first = first };
        try run.offerCells(&.{bound}, &.{example.value}, .{ .file = 0, .rg = 0 });
        const actual = (try run.cutoff(bound)).?;
        try t.expectEqual(std.meta.activeTag(example.value), std.meta.activeTag(actual));
        switch (example.value) {
            .int => |v| try t.expectEqual(v, actual.int),
            .float => |v| try t.expectEqual(v, actual.float),
            .str => |v| try t.expectEqualStrings(v, actual.str),
            .null => unreachable,
        }
        var null_run = Run.init(t.allocator, &budget, 0, 1, 128);
        defer null_run.deinit();
        try null_run.offerCells(&.{bound}, &.{.null}, .{ .file = 0, .rg = 0 });
        try t.expect((try null_run.cutoff(bound)).? == .null);
    };
}

test "worker selection cutoff is the worst retained row" {
    const t = std.testing;
    var budget: memory.SharedBudget = .{ .limit = 1 << 20 };
    var run = Run.init(t.allocator, &budget, 0, 9, 128);
    defer run.deinit();
    const key: rank.BoundKey = .{ .kind = .i64, .nullable = true, .descending = false, .nulls_first = false };
    for (0..80) |i| try run.offerCells(&.{key}, &.{.{ .int = @intCast(79 - i) }}, .{ .file = 0, .rg = 0, .ord = @intCast(i) });
    try t.expectEqual(@as(i128, 8), (try run.cutoff(key)).?.int);
    try t.expectEqual(@as(usize, 9), run.entries.items.len);
}

test "worker cutoff ignores later keys when publishing a bound" {
    const t = std.testing;
    var budget: memory.SharedBudget = .{ .limit = 1 << 20 };
    var run = Run.init(t.allocator, &budget, 0, 2, 128);
    defer run.deinit();
    const keys = [_]rank.BoundKey{
        .{ .kind = .i64, .nullable = true, .descending = false, .nulls_first = false },
        .{ .kind = .string, .nullable = true, .descending = false, .nulls_first = false },
    };
    try run.offerCells(&keys, &.{ .{ .int = 1 }, .{ .str = "z" } }, .{ .file = 0, .rg = 0, .ord = 0 });
    try run.offerCells(&keys, &.{ .{ .int = 1 }, .{ .str = "a" } }, .{ .file = 0, .rg = 0, .ord = 1 });
    try run.offerCells(&keys, &.{ .{ .int = 2 }, .{ .str = "a" } }, .{ .file = 0, .rg = 0, .ord = 2 });
    try t.expectEqual(@as(i128, 1), (try run.cutoff(keys[0])).?.int);
}

test "worker cutoff decodes every fixed-width key kind across directions and null placements" {
    const t = std.testing;
    const kinds = [_]rank.KeyKind{ .boolean, .i32, .u32, .i64, .u64, .i128, .float };
    for (kinds) |kind| {
        for ([_]bool{ false, true }) |desc| {
            for ([_]bool{ false, true }) |nulls_first| {
                var budget: memory.SharedBudget = .{ .limit = 1 << 20 };
                var run = Run.init(t.allocator, &budget, 0, 2, 128);
                defer run.deinit();
                const bound: rank.BoundKey = .{ .kind = kind, .nullable = true, .descending = desc, .nulls_first = nulls_first };
                const vals: [3]rank.SortCell = switch (kind) {
                    .boolean => .{ .null, .{ .int = 0 }, .{ .int = 1 } },
                    .i32 => .{ .null, .{ .int = -42 }, .{ .int = 100 } },
                    .u32 => .{ .null, .{ .int = 10 }, .{ .int = std.math.maxInt(u32) } },
                    .i64 => .{ .null, .{ .int = std.math.minInt(i64) }, .{ .int = 77 } },
                    .u64 => .{ .null, .{ .int = 5 }, .{ .int = std.math.maxInt(u64) } },
                    .i128 => .{ .null, .{ .int = std.math.minInt(i128) }, .{ .int = std.math.maxInt(i128) } },
                    .float => .{ .null, .{ .float = -0.0 }, .{ .float = std.math.nan(f64) } },
                    .string => unreachable,
                };
                for (vals, 0..) |v, i| try run.offerCells(&.{bound}, &.{v}, .{ .file = 0, .rg = 0, .ord = @intCast(i) });
                const got = (try run.cutoff(bound)).?;
                if (kind == .float and got == .float and std.math.isNan(got.float)) {
                    try t.expect(std.math.isNan(vals[2].float));
                } else {
                    const key: rank.RowSortKey = .{
                        .spec = .{ .passthrough = .{ .ci = 0 } },
                        .descending = desc,
                        .unsigned = kind == .u32 or kind == .u64,
                        .nulls_first = nulls_first,
                    };
                    var ordered = vals;
                    const Ctx = struct {
                        k: rank.RowSortKey,
                        fn less(ctx: @This(), a: rank.SortCell, b: rank.SortCell) bool {
                            return rank.cellOrder(ctx.k, a, b) == .lt;
                        }
                    };
                    std.mem.sort(rank.SortCell, &ordered, Ctx{ .k = key }, Ctx.less);
                    try t.expectEqual(std.math.Order.eq, rank.cellOrder(key, ordered[1], got));
                }
            }
        }
    }
}
