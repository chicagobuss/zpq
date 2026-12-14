//! One query-wide exact string identity, shared by full integer GROUP BY and scalar string DISTINCT.
//! Rows carry their hash into a partition lock; only a new global key writes bytes into a chunk arena.
const std = @import("std");
const agg = @import("expr/agg.zig");
const eval = @import("filter/eval.zig");
const selection = @import("filter/selection.zig");
const SelectedBatch = @import("selected_batch.zig").SelectedBatch;
const partagg = @import("partagg.zig");
const memory = @import("memory.zig");
const hw = @import("hw.zig");
const spawn = @import("spawn.zig");

pub fn batchRows() usize {
    const rows = hw.l2BytesPerWorkerOrDefault() / 4 / 16;
    return std.math.floorPowerOfTwo(usize, std.math.clamp(rows, 256, 16384));
}

/// Rows of `per_row`-byte keys whose copies fit in one worker's L2. A filtered scan hashes the survivors in
/// partition order, so that window has to reside; the dense path streams through `batchRows`.
pub fn rowsThatFit(per_row: usize) usize {
    const rows = hw.l2BytesPerWorkerOrDefault() / @max(1, per_row);
    const fit = std.math.clamp(rows, 64, batchRows());
    // Tests read this after a filtered owner runs. Production does not.
    test_fit = fit;
    return fit;
}

/// Last window `rowsThatFit` returned on this thread. A filtered-owner test compares it with the footer width.
pub threadlocal var test_fit: usize = 0;

/// The partitions only spread the locks here, so there are few: each keeps enough of a window's rows that the misses
/// of their probes overlap (`Sink.windows`). A budget too small for them gets fewer.
pub fn partBits(limit: usize) u6 {
    return @min(partagg.partBits(limit), 7);
}

pub const State = struct {
    gpa: std.mem.Allocator,
    ledger: *memory.SharedBudget,
    calls: []const agg.AggCall,
    key_col: usize,
    keys_only: bool,
    parts: []partagg.Part,
    locals: []Sink,
    shift: u6,
    credit: usize,

    pub fn setupBytes(workers: usize, limit: usize) usize {
        const parts: usize = @as(usize, 1) << @intCast(partBits(limit));
        return parts * @sizeOf(partagg.Part) + workers * (@sizeOf(Sink) + batchRows() * 16 +
            (parts * 2 + 1) * @sizeOf(u32));
    }

    pub fn init(
        gpa: std.mem.Allocator,
        ledger: *memory.SharedBudget,
        calls: []const agg.AggCall,
        key_col: usize,
        keys_only: bool,
        workers: usize,
    ) !?State {
        const credit = ledger.drawExact(setupBytes(workers, ledger.limit)) orelse return null;
        errdefer ledger.release(credit);
        const bits = partBits(ledger.limit);
        const parts = try gpa.alloc(partagg.Part, @as(usize, 1) << @intCast(bits));
        errdefer gpa.free(parts);
        for (parts) |*p| {
            p.* = .{ .table = .init(gpa, 0) };
            p.table.shared = ledger;
            p.table.compact.configure(calls);
        }
        const locals = try gpa.alloc(Sink, workers);
        for (locals) |*local| local.* = .{};
        errdefer {
            for (locals) |*local| local.deinit(gpa);
            gpa.free(locals);
        }
        const rows = batchRows();
        std.debug.assert(std.math.isPowerOfTwo(rows)); // `Sink.windows` masks a hash into `ids`.
        for (locals) |*local| {
            local.hashes = try gpa.alloc(u64, rows);
            local.order = try gpa.alloc(u32, rows);
            local.ids = try gpa.alloc(u32, rows);
            local.counts = try gpa.alloc(u32, parts.len + 1);
            local.at = try gpa.alloc(u32, parts.len);
        }
        return .{
            .gpa = gpa,
            .ledger = ledger,
            .calls = calls,
            .key_col = key_col,
            .keys_only = keys_only,
            .parts = parts,
            .locals = locals,
            .shift = @intCast(64 - @as(u7, bits)),
            .credit = credit,
        };
    }

    pub fn bind(self: *State) void {
        for (self.locals, 0..) |*local, i| {
            local.state = self;
            local.phase = i * self.parts.len / self.locals.len;
        }
    }

    pub fn count(self: *const State) usize {
        var n: usize = 0;
        for (self.parts) |*p| n += p.table.groupCount();
        return n;
    }

    pub fn deinit(self: *State) void {
        const Task = struct {
            state: *State,
            cursor: *std.atomic.Value(usize),
            fn run(t: *@This()) void {
                while (true) {
                    const p = t.cursor.fetchAdd(1, .monotonic);
                    if (p >= t.state.parts.len) return;
                    t.state.parts[p].table.deinit();
                }
            }
        };
        var cursor: std.atomic.Value(usize) = .init(0);
        var storage: [64]Task = undefined;
        const tasks = storage[0..@max(1, @min(self.locals.len, storage.len))];
        for (tasks) |*t| t.* = .{ .state = self, .cursor = &cursor };
        if (tasks.len == 1 or !spawn.runTree(Task, tasks, .{ .stack_size = 1 << 20 }, Task.run)) tasks[0].run();
        for (self.locals) |*local| local.deinit(self.gpa);
        self.gpa.free(self.locals);
        self.gpa.free(self.parts);
        self.ledger.release(self.credit);
        self.* = undefined;
    }
};

pub const Sink = struct {
    state: *State = undefined,
    phase: usize = 0,
    hashes: []u64 = &.{},
    order: []u32 = &.{},
    ids: []u32 = &.{},
    counts: []u32 = &.{},
    at: []u32 = &.{},

    fn deinit(self: *Sink, gpa: std.mem.Allocator) void {
        gpa.free(self.hashes);
        gpa.free(self.order);
        gpa.free(self.ids);
        gpa.free(self.counts);
        gpa.free(self.at);
    }

    pub fn startErased(_: *anyopaque, _: u64, _: usize) void {}
    pub fn batchErased(ctx: *anyopaque, view: SelectedBatch, lookup: []const ?usize) anyerror!void {
        const self: *Sink = @ptrCast(@alignCast(ctx));
        return self.batch(view, lookup);
    }

    pub fn batch(self: *Sink, view: SelectedBatch, lookup: []const ?usize) !void {
        try view.validate();
        if (self.state.key_col >= lookup.len) return error.BadColumn;
        const ci = lookup[self.state.key_col] orelse return error.BadColumn;
        if (ci >= view.batch.cols.len or view.batch.cols[ci] != .string) return error.BadColumn;
        // Validate every original index before any mutation; integer folds permit non-monotone gathered views.
        var maximum: u64 = view.batch.num_rows -| 1;
        if (view.input_rows) |rows| {
            maximum = 0;
            for (rows) |r| maximum = @max(maximum, r);
        }
        _ = std.math.add(u64, view.input_base, maximum) catch return error.BadColumn;
        var charged: memory.Charged = .{ .child = std.heap.page_allocator, .budget = self.state.ledger };
        var scratch = std.heap.ArenaAllocator.init(charged.allocator());
        defer scratch.deinit();
        self.windows(view, lookup, ci, &scratch) catch |err| return charged.refusal(err);
    }

    fn windows(
        self: *Sink,
        view: SelectedBatch,
        lookup: []const ?usize,
        ci: usize,
        scratch: *std.heap.ArenaAllocator,
    ) !void {
        var off: usize = 0;
        while (off < view.batch.num_rows) {
            const n = @min(self.hashes.len, view.batch.num_rows - off);
            {
                defer _ = scratch.reset(.retain_capacity);
                const a = scratch.allocator();
                const cols = try a.alloc(eval.Batch.Column, view.batch.cols.len);
                for (cols, view.batch.cols) |*out, col| out.* = try col.sliceRows(off, n);
                const window_batch: eval.Batch = .{ .cols = cols, .num_rows = n };
                var sel = try selection.SelectionVector.init(a, n);
                if (view.selected) |selected| for (0..n) |r| if (!selected.isActive(off + r)) sel.set(r, false);
                const key = cols[ci];
                @memset(self.counts, 0);
                if (self.state.keys_only) @memset(self.ids, std.math.maxInt(u32));
                for (0..n) |r| {
                    if (!sel.isActive(r)) continue;
                    const raw = try stringAt(key, r);
                    if (self.state.keys_only and raw == null) {
                        sel.set(r, false);
                        continue;
                    }
                    const hash = std.hash.Wyhash.hash(0, raw orelse &.{});
                    // A set needs a value once. Without this, a frequent one queues every worker on its partition's
                    // lock. `ids` holds, by hash, a row this window has kept.
                    if (self.state.keys_only) {
                        const kept = &self.ids[@as(usize, @truncate(hash)) & (self.ids.len - 1)];
                        if (kept.* < r and self.hashes[kept.*] == hash and
                            std.mem.eql(u8, (try stringAt(key, kept.*)).?, raw.?))
                        {
                            sel.set(r, false);
                            continue;
                        }
                        kept.* = @intCast(r);
                    }
                    self.hashes[r] = hash;
                    self.counts[@as(usize, @intCast(hash >> self.state.shift)) + 1] += 1;
                }
                for (1..self.counts.len) |p| self.counts[p] += self.counts[p - 1];
                @memcpy(self.at, self.counts[0..self.at.len]);
                for (sel.mask, 0..) |word, w| {
                    var bits = word;
                    while (bits != 0) : (bits &= bits - 1) {
                        const r = w * 64 + @ctz(bits);
                        const p: usize = @intCast(self.hashes[r] >> self.state.shift);
                        self.order[self.at[p]] = @intCast(r);
                        self.at[p] += 1;
                    }
                }
                for (self.state.calls) |call| if (call.arg) |arg| {
                    if (call.func == .count) continue;
                    const at_col = lookup[arg.col_ref.col_idx] orelse return error.BadColumn;
                    cols[at_col] = try materializeValues(a, cols[at_col], &sel);
                };
                var preps = try agg.prepareGrouped(a, self.state.calls, &window_batch, lookup, &sel);
                defer preps.deinit();
                // Stagger workers rather than row offsets: RG/window boundaries are commonly powers of two.
                const first = self.phase;
                self.phase = (first + 1) % self.state.parts.len;
                // Take the free partitions first and wait only for those still busy on the second pass.
                for ([_]bool{ false, true }) |wait| for (0..self.state.parts.len) |step| {
                    const p = (first + step) % self.state.parts.len;
                    const rows = self.order[self.counts[p]..self.at[p]];
                    if (rows.len == 0) continue;
                    const part = &self.state.parts[p];
                    if (wait) partagg.PartAgg.lock(part) else if (!part.lock.tryLock()) continue;
                    defer partagg.PartAgg.unlock(part);
                    self.at[p] = self.counts[p];
                    for (rows) |r| part.table.prefetchStringSlot(self.hashes[r]);
                    for (rows) |r| part.table.prefetchStringKey(self.hashes[r]);
                    for (rows) |r| {
                        const ordinal = view.input_base + if (view.input_rows) |input| input[off + r] else off + r;
                        self.ids[r] = try part.table.getOrInsertStringHashed(
                            try stringAt(key, r),
                            self.state.calls,
                            ordinal,
                            self.hashes[r],
                        );
                    }
                    try preps.fold(
                        self.state.gpa,
                        part.table.accumulators.items,
                        self.ids,
                        rows,
                        self.state.calls,
                        if (part.table.compact.stride != 0) &part.table.compact else null,
                    );
                };
            }
            off += n;
        }
    }
};

// Prepared integer kernels read row values. Keep key codes intact and widen only selected numeric payloads;
// null and rejected rows may carry poison codes and must never index a dictionary.
fn materializeValues(
    a: std.mem.Allocator,
    col: eval.Batch.Column,
    sel: *const selection.SelectionVector,
) !eval.Batch.Column {
    return switch (col) {
        inline .i32, .i64 => |c, tag| blk: {
            if (!c.codesOnly()) break :blk col;
            const codes = c.codes.?;
            const values = try a.alloc(@TypeOf(c.dict[0]), codes.len);
            @memset(values, 0);
            for (0..sel.len) |r| if (sel.isActive(r) and !agg.isRowNull(col, r)) {
                if (codes[r] >= c.dict.len) return error.BadColumn;
                values[r] = c.dict[codes[r]];
            };
            var out = c;
            out.values = values;
            break :blk @unionInit(eval.Batch.Column, @tagName(tag), out);
        },
        else => col,
    };
}

fn stringAt(col: eval.Batch.Column, row: usize) !?[]const u8 {
    if (agg.isRowNull(col, row)) return null;
    const c = col.string;
    if (c.codes) |codes| {
        if (row >= codes.len or codes[row] >= c.dict.len) return error.BadColumn;
        return c.dict[codes[row]];
    }
    if (row >= c.values.len) return error.BadColumn;
    return c.values[row];
}

const testing = std.testing;

test "rowsThatFit clamps a filtered key window between 64 and batchRows" {
    const saved = hw.test_cpu;
    defer hw.test_cpu = saved;
    // 8 KiB shared by two is a 4 KiB share. A huge key hits the floor; a 1-byte key hits the batch ceiling.
    hw.test_cpu = .{ .l2 = .{ .bytes = 8 << 10, .line_bytes = 64, .max_sharing = 2 } };
    try std.testing.expectEqual(@as(usize, 64), rowsThatFit(std.math.maxInt(usize)));
    try std.testing.expectEqual(batchRows(), rowsThatFit(0));
    try std.testing.expectEqual(batchRows(), rowsThatFit(1));
    // 64 KiB shared by two is 32 KiB. A 79-byte key fits 414 rows, strictly inside the clamps.
    hw.test_cpu = .{ .l2 = .{ .bytes = 64 << 10, .line_bytes = 64, .max_sharing = 2 } };
    const mid = rowsThatFit(79);
    try std.testing.expectEqual(@as(usize, 414), mid);
    try std.testing.expect(mid > 64 and mid < batchRows());
    // A share larger than the batch ceiling clamps a 1-byte key to batchRows.
    hw.test_cpu = .{ .l2 = .{ .bytes = 64 << 20, .line_bytes = 64, .max_sharing = 1 } };
    try std.testing.expectEqual(batchRows(), rowsThatFit(1));
}

test "shared strings keep one global identity across callbacks and gathered NULL empty selected poison" {
    const a = testing.allocator;
    var ledger: memory.SharedBudget = .{ .limit = 64 << 20 };
    var state = (try State.init(a, &ledger, &.{}, 0, false, 2)).?;
    state.bind();
    {
        defer state.deinit();
        const codes = [_]u32{ 0, 1, 99, 999, 2, 1 };
        const defs = [_]u32{ 1, 1, 0, 1, 1, 1 };
        const col: eval.Batch.Column = .{ .string = .{
            .values = &.{},
            .dict = &.{ "", "long\x00key", "other" },
            .codes = &codes,
            .def_levels = &defs,
            .max_def = 1,
        } };
        const batch: eval.Batch = .{ .cols = &.{col}, .num_rows = codes.len };
        var mask = [_]u64{0b110111};
        const selected: selection.SelectionVector = .{ .allocator = a, .mask = &mask, .len = codes.len };
        const view: SelectedBatch = .{
            .batch = &batch,
            .selected = &selected,
            .input_rows = &.{ 9, 7, 5, 3, 1, 0 },
            .input_base = 100,
        };
        try state.locals[0].batch(view, &.{0});
        try state.locals[1].batch(.{ .batch = &batch, .selected = &selected }, &.{0});
        try testing.expectEqual(@as(usize, 4), state.count());
        var seen: usize = 0;
        for (state.parts) |*part| for (0..part.table.groupCount()) |g| {
            try testing.expect(part.table.first.items[g] < 6);
            seen += 1;
        };
        try testing.expectEqual(@as(usize, 4), seen);
    }
    try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
    var only = (try State.init(a, &ledger, &.{}, 0, true, 1)).?;
    only.bind();
    {
        defer only.deinit();
        const col: eval.Batch.Column = .{ .string = .{
            .values = &.{ "", "ignored", "x", "x" },
            .def_levels = &.{ 1, 0, 1, 1 },
            .max_def = 1,
        } };
        const batch: eval.Batch = .{ .cols = &.{col}, .num_rows = 4 };
        try only.locals[0].batch(.{ .batch = &batch }, &.{0});
        try only.locals[0].batch(.{ .batch = &batch }, &.{0});
        try testing.expectEqual(@as(usize, 2), only.count());
    }
    try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
}

/// One worker's keys-only sink over `windows`, each one batch. Returns the rows each left for the partition locks.
fn keptRows(comptime n: usize, windows: [n]eval.Batch.Column, want: usize) ![n]usize {
    const a = testing.allocator;
    var ledger: memory.SharedBudget = .{ .limit = 64 << 20 };
    defer testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic)) catch unreachable;
    var state = (try State.init(a, &ledger, &.{}, 0, true, 1)).?;
    defer state.deinit();
    state.bind();
    const local = &state.locals[0];
    var kept: [n]usize = undefined;
    for (windows, &kept) |col, *rows| {
        const len = if (col.string.codes) |codes| codes.len else col.string.values.len;
        try testing.expect(len <= local.hashes.len);
        const batch: eval.Batch = .{ .cols = &.{col}, .num_rows = len };
        try local.batch(.{ .batch = &batch }, &.{0});
        rows.* = local.counts[state.parts.len];
    }
    try testing.expectEqual(want, state.count());
    return kept;
}

test "scalar string DISTINCT takes a window's repeated value to the partition locks once" {
    const saved = hw.test_cpu;
    defer hw.test_cpu = saved;
    // The smallest window, one between and the largest: `ids` is masked, so each has to be a power of two.
    for ([_]usize{ 8 << 10, 100 << 10, 64 << 20 }, [_]usize{ 256, 1024, 16384 }) |l2, rows| {
        hw.test_cpu = .{ .l2 = .{ .bytes = l2, .line_bytes = 64, .max_sharing = 1 } };
        try testing.expectEqual(rows, batchRows());
        const values = try testing.allocator.alloc([]const u8, rows);
        defer testing.allocator.free(values);
        for ([_][]const u8{ "", "one value wider than sixteen bytes" }) |value| {
            @memset(values, value);
            const col: eval.Batch.Column = .{ .string = .{ .values = values } };
            // Each window starts over: it keeps one row of its own.
            try testing.expectEqual([_]usize{ 1, 1 }, try keptRows(2, .{ col, col }, 1));
        }
    }
}

test "scalar string DISTINCT never keeps a NULL row beside empty and repeated strings" {
    const dict = [_][]const u8{ "", "repeated", "other" };
    // NULL rows carry codes outside the dictionary, or an empty placeholder: neither is a value.
    const coded: eval.Batch.Column = .{ .string = .{
        .values = &.{},
        .dict = &dict,
        .codes = &.{ 999, 0, 999, 0, 1, 999, 1, 2, 0, 1 },
        .def_levels = &.{ 0, 1, 0, 1, 1, 0, 1, 1, 1, 1 },
        .max_def = 1,
    } };
    try testing.expectEqual([_]usize{3}, try keptRows(1, .{coded}, 3));
    const only_null: eval.Batch.Column = .{ .string = .{
        .values = &.{ "", "", "" },
        .def_levels = &.{ 0, 0, 0 },
        .max_def = 1,
    } };
    try testing.expectEqual([_]usize{0}, try keptRows(1, .{only_null}, 0));
    // The row that kept "repeated" in one window is NULL in the next, where the value comes back later: the first
    // window's row must not stand for it.
    const before: eval.Batch.Column = .{ .string = .{
        .values = &.{ "other", "repeated", "repeated" },
        .def_levels = &.{ 1, 1, 1 },
        .max_def = 1,
    } };
    const after: eval.Batch.Column = .{ .string = .{
        .values = &.{ "", "", "repeated", "repeated" },
        .def_levels = &.{ 1, 0, 1, 1 },
        .max_def = 1,
    } };
    try testing.expectEqual([_]usize{ 2, 2 }, try keptRows(2, .{ before, after }, 3));
}

test "scalar string DISTINCT counts a value again after another took its place in the window" {
    const mask = batchRows() - 1;
    const first = std.hash.Wyhash.hash(0, "0") & mask;
    var buf: [20]u8 = undefined;
    var i: usize = 1;
    const rival = while (true) : (i += 1) {
        const s = try std.fmt.bufPrint(&buf, "{d}", .{i});
        if (std.hash.Wyhash.hash(0, s) & mask == first) break s;
    };
    // The return takes the lock again, where the table finds it: one more row, no more values.
    const col: eval.Batch.Column = .{ .string = .{ .values = &.{ "0", rival, "0", "0", rival } } };
    try testing.expectEqual([_]usize{4}, try keptRows(1, .{col}, 2));
}

test "shared strings fill the free partitions while one is busy, then take its rows once" {
    const a = testing.allocator;
    const calls = [_]agg.AggCall{.{ .func = .count, .alias = "c", .result = .i64, .arg = null, .where = null }};
    const distinct = 100;
    var text: [distinct][8]u8 = undefined;
    var values: [2 * distinct][]const u8 = undefined; // each value twice
    for (&text, 0..) |*t, i| {
        values[i] = try std.fmt.bufPrint(t, "key-{d}", .{i});
        values[i + distinct] = values[i];
    }
    const Run = struct {
        local: *Sink,
        batch: *const eval.Batch,
        failed: ?anyerror = null,
        done: std.atomic.Value(bool) = .init(false),
        fn run(t: *@This()) void {
            t.local.batch(.{ .batch = t.batch }, &.{0}) catch |e| {
                t.failed = e;
            };
            t.done.store(true, .release);
        }
    };
    var ledger: memory.SharedBudget = .{ .limit = 64 << 20 };
    var state = (try State.init(a, &ledger, &calls, 0, false, 1)).?;
    defer state.deinit();
    state.bind();
    // The busy partition is the one the worker comes to first.
    const busy: usize = @intCast(std.hash.Wyhash.hash(0, values[0]) >> state.shift);
    var elsewhere: usize = 0;
    for (values[0..distinct]) |v| elsewhere += @intFromBool(std.hash.Wyhash.hash(0, v) >> state.shift != busy);
    try testing.expect(elsewhere > 0 and elsewhere < distinct);
    state.locals[0].phase = busy;
    const batch: eval.Batch = .{ .cols = &.{.{ .string = .{ .values = &values } }}, .num_rows = values.len };
    var task: Run = .{ .local = &state.locals[0], .batch = &batch };
    {
        partagg.PartAgg.lock(&state.parts[busy]);
        const thread = std.Thread.spawn(.{}, Run.run, .{&task}) catch |e| {
            partagg.PartAgg.unlock(&state.parts[busy]);
            return e;
        };
        defer thread.join();
        defer partagg.PartAgg.unlock(&state.parts[busy]);
        // A contended lock is the worker waiting here, with nothing else left to do.
        while (state.parts[busy].lock.state.load(.acquire) != .contended and !task.done.load(.acquire))
            std.Thread.yield() catch {};
        var filled: usize = 0;
        for (state.parts, 0..) |*part, p| if (p != busy) {
            partagg.PartAgg.lock(part);
            defer partagg.PartAgg.unlock(part);
            filled += part.table.groupCount();
        };
        try testing.expectEqual(elsewhere, filled);
        try testing.expectEqual(@as(usize, 0), state.parts[busy].table.groupCount());
    }
    if (task.failed) |e| return e;
    try testing.expectEqual(@as(usize, distinct), state.count());
    for (state.parts) |*part| for (0..part.table.groupCount()) |g|
        try testing.expectEqual(@as(u64, 2), part.table.readAcc(g, 0, 1).count);
}

test "shared strings return all occupied ledger credit after mid-insert refusal" {
    const a = testing.allocator;
    var ledger: memory.SharedBudget = .{ .limit = 4 << 20 };
    const occupied = ledger.drawExact(1 << 20).?;
    defer ledger.release(occupied);
    const raw = try a.alloc(u8, 70000 * 64);
    defer a.free(raw);
    var keys: [64][]const u8 = undefined;
    for (&keys, 0..) |*key, i| {
        const bytes = raw[i * 70000 ..][0..70000];
        @memset(bytes, @intCast(i));
        key.* = bytes;
    }
    {
        var state = (try State.init(a, &ledger, &.{}, 0, false, 1)).?;
        defer state.deinit();
        state.bind();
        const batch: eval.Batch = .{ .cols = &.{.{ .string = .{ .values = &keys } }}, .num_rows = keys.len };
        try testing.expectError(error.ExceededMemoryBudget, state.locals[0].batch(.{ .batch = &batch }, &.{0}));
        try testing.expect(ledger.used.load(.monotonic) <= ledger.limit);
    }
    try testing.expectEqual(occupied, ledger.used.load(.monotonic));
}

fn failingSetup(a: std.mem.Allocator) !void {
    // FailingAllocator's byte counters are not atomic. Keep two-worker setup coverage but retire on this thread;
    // the ordinary allocator tests exercise parallel retirement.
    spawn.injectFailureAfter(0);
    defer spawn.resetFailure();
    var ledger: memory.SharedBudget = .{ .limit = 4 << 20 };
    defer testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic)) catch unreachable;
    var state = (try State.init(a, &ledger, &.{}, 0, true, 2)).?;
    defer state.deinit();
    state.bind();
    const batch: eval.Batch = .{
        .cols = &.{.{ .string = .{ .values = &.{ "first", "second", "third" } } }},
        .num_rows = 3,
    };
    try state.locals[0].batch(.{ .batch = &batch }, &.{0});
}

test "shared strings unwind every failed setup and table allocation" {
    try testing.checkAllAllocationFailures(testing.allocator, failingSetup, .{});
}

test "shared strings materialize coded integer payloads once without reading rejected or NULL poison" {
    const a = testing.allocator;
    var ledger: memory.SharedBudget = .{ .limit = 16 << 20 };
    const col = @import("expr/ast.zig").Expr{ .col_ref = .{
        .col_idx = 1,
        .physical_type = .INT64,
        .expr_type = .i64,
    } };
    const calls = [_]agg.AggCall{
        .{ .func = .count, .alias = "c", .result = .i64, .arg = null, .where = null },
        .{ .func = .sum, .alias = "s", .result = .i64, .arg = col, .where = null },
    };
    {
        var state = (try State.init(a, &ledger, &calls, 0, false, 1)).?;
        defer state.deinit();
        state.bind();
        const cols = [_]eval.Batch.Column{
            .{ .string = .{ .values = &.{ "a", "a", "b", "b" } } },
            .{ .i64 = .{
                .values = &.{},
                .codes = &.{ 0, 999, 99, 1 },
                .dict = &.{ -7, 10 },
                .def_levels = &.{ 1, 1, 0, 1 },
                .max_def = 1,
            } },
        };
        var mask = [_]u64{0b1101};
        const sel: selection.SelectionVector = .{ .allocator = a, .len = 4, .mask = &mask };
        const batch: eval.Batch = .{ .cols = &cols, .num_rows = 4 };
        try state.locals[0].batch(.{ .batch = &batch, .selected = &sel }, &.{ 0, 1 });
        try testing.expectEqual(@as(usize, 2), state.count());
        for (state.parts) |*part| for (0..part.table.groupCount()) |g| {
            const is_a = std.mem.eql(u8, part.table.keyAt(g)[5..], "a");
            try testing.expectEqual(@as(u64, if (is_a) 1 else 2), part.table.readAcc(g, 0, 2).count);
            try testing.expectEqual(@as(i128, if (is_a) -7 else 10), part.table.readAcc(g, 1, 2).sum_i.?);
        };
    }
    try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
}
