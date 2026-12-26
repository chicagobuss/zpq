const std = @import("std");
const expr_agg = @import("../expr/agg.zig");
const expr_ast = @import("../expr/ast.zig");
const core_memory = @import("../memory.zig");
const BorrowedSpan = @import("types.zig").BorrowedSpan;
const GroupColType = @import("types.zig").GroupColType;
const TypedAnswer = @import("typed_answer.zig").TypedAnswer;
const IntegerStream = @import("integer_stream.zig").IntegerStream;
const ByteStream = @import("byte_stream.zig").ByteStream;
const output_values = @import("output_values.zig");
const AggValue = output_values.AggValue;
const AggOutputItem = output_values.AggOutputItem;
const orderByKey = output_values.orderByKey;

/// The aggregate answer, owned in the `gpa` passed to `runMultiAggregate`; `deinit` frees all of it, including a
/// partly built one. Without GROUP BY, `aggs` holds one value per aggregate; with it, `group_rows` holds one row per
/// group, its values in `group_cols` order.
pub const AggOutput = struct {
    aggs: []AggOutputItem = &.{},
    group_cols: ?[]const []const u8 = null,
    group_rows: ?[]const []const AggValue = null,
    /// Without GROUP BY: HAVING failed the one group, so the answer has no row (`aggs` still holds its values).
    no_row: bool = false,
    /// One allocation the GROUP BY rows are views into, instead of one allocation a row. A row outside it (built
    /// alone, as tests build them) is its own allocation; `releaseRow` frees a row either way. The strings values own
    /// are always their own allocations.
    slab: []AggValue = &.{},
    /// The column types of rows widened with computed columns (`ResultProgram.finishPost`), which the scan's own
    /// types no longer describe. Empty otherwise.
    owned_types: []GroupColType = &.{},
    /// The GROUP BY answer as typed columns instead of rows (`MultiAggArgs.typed_answer`); `group_rows` is then null.
    typed: ?TypedAnswer = null,
    integer_stream: ?IntegerStream = null,
    byte_stream: ?ByteStream = null,
    string_arenas: []*expr_agg.KeyArena = &.{},
    /// By the scan's column: the fetch (`expr_ast.Fetch`) whose key value its cells hold until the caller fetches it,
    /// once the answer is cut (`rows.fillDeferred`); empty when no cell waits. On `gpa`.
    deferred_fetch: []const ?expr_ast.Expr = &.{},
    /// Blocks holding strings fetched for the rows (`rows.FetchStrings`), owned here, each among `borrowed_strings`.
    fetched_blocks: [][]u8 = &.{},
    borrowed_strings: []BorrowedSpan = &.{},
    arena_ledger: ?*core_memory.SharedBudget = null,
    arena_credit: usize = 0,

    pub fn rowCount(self: AggOutput) usize {
        if (self.group_rows) |rows| return rows.len;
        if (self.typed) |answer| return answer.rows;
        if (self.integer_stream) |stream| return stream.state.group_count;
        if (self.byte_stream) |stream| return stream.state.group_count;
        return if (self.no_row or self.aggs.len == 0) 0 else 1;
    }

    pub fn deinit(self: *AggOutput, gpa: std.mem.Allocator) void {
        for (self.aggs) |item| {
            gpa.free(item.alias);
            self.freeValue(gpa, item.value);
        }
        gpa.free(self.aggs);
        if (self.group_rows) |rows| {
            for (rows) |row| self.releaseRow(gpa, row);
            gpa.free(rows);
        }
        gpa.free(self.slab);
        gpa.free(self.owned_types);
        if (self.typed) |*t| t.deinit(gpa);
        if (self.integer_stream) |s| s.state.deinit();
        if (self.byte_stream) |s| s.state.deinit();
        if (self.group_cols) |cols| {
            for (cols) |c| gpa.free(c);
            gpa.free(cols);
        }
        for (self.string_arenas) |strings| {
            strings.deinit(gpa);
            gpa.destroy(strings);
        }
        gpa.free(self.string_arenas);
        gpa.free(self.deferred_fetch);
        for (self.fetched_blocks) |b| gpa.free(b);
        gpa.free(self.fetched_blocks);
        gpa.free(self.borrowed_strings);
        self.detachArenaLedger();
        self.* = .{};
    }

    /// A returned engine result outlives its query-local ledger. Its arenas remain owned by the result.
    pub fn detachArenaLedger(self: *AggOutput) void {
        if (self.arena_ledger) |budget| budget.release(self.arena_credit);
        self.arena_ledger = null;
        self.arena_credit = 0;
    }

    /// Free what row `row` owns: its values' strings, and the row itself unless it lies in `slab`.
    pub fn releaseRow(self: *const AggOutput, gpa: std.mem.Allocator, row: []const AggValue) void {
        for (row) |v| self.freeValue(gpa, v);
        self.releaseRowSlice(gpa, row);
    }

    /// Free row `row`'s own allocation, its values left alone (taken over elsewhere or already freed).
    pub fn releaseRowSlice(self: *const AggOutput, gpa: std.mem.Allocator, row: []const AggValue) void {
        if (!self.inSlab(row)) gpa.free(row);
    }

    fn inSlab(self: *const AggOutput, row: []const AggValue) bool {
        if (row.len == 0 or self.slab.len == 0) return row.len == 0;
        const lo = @intFromPtr(self.slab.ptr);
        const at = @intFromPtr(row.ptr);
        return at >= lo and at < lo + self.slab.len * @sizeOf(AggValue);
    }

    /// Move the rows into a slab sized to them when the one they lie in is mostly rows a cut dropped (or they lie in
    /// none), so a short answer does not hold every group's memory. All or nothing: on a failure `self` is unchanged.
    pub fn compactRows(self: *AggOutput, gpa: std.mem.Allocator) error{OutOfMemory}!void {
        const rows = self.group_rows orelse return;
        var cells: usize = 0;
        var loose = false;
        for (rows) |row| {
            cells += row.len;
            loose = loose or !self.inSlab(row);
        }
        if (!loose and self.slab.len <= 2 * cells + 4096) return;
        const fresh = try gpa.alloc(AggValue, cells);
        errdefer gpa.free(fresh);
        const views = try gpa.alloc([]const AggValue, rows.len);
        var at: usize = 0;
        for (rows, views) |row, *v| {
            @memcpy(fresh[at..][0..row.len], row);
            v.* = fresh[at..][0..row.len];
            at += row.len;
        }
        for (rows) |row| self.releaseRowSlice(gpa, row);
        gpa.free(rows);
        gpa.free(self.slab);
        self.slab = fresh;
        self.group_rows = views;
    }

    /// Take over `blocks` (the strings rows were fetched into) and borrow every string in them.
    pub fn adoptFetched(self: *AggOutput, gpa: std.mem.Allocator, blocks: []const []u8) !void {
        return self.adoptFetchedOn(gpa, gpa, blocks);
    }

    /// `adoptFetched` drawing its two lists from `lists`, which must free into `gpa` (`deinit` frees them there); a
    /// test passes a failing one.
    pub fn adoptFetchedOn(self: *AggOutput, gpa: std.mem.Allocator, lists: std.mem.Allocator, blocks: []const []u8) !void {
        if (blocks.len == 0) return;
        const owned = try std.mem.concat(lists, []u8, &.{ self.fetched_blocks, @constCast(blocks) });
        errdefer lists.free(owned);
        const spans = try lists.alloc(BorrowedSpan, self.borrowed_strings.len + blocks.len);
        @memcpy(spans[0..self.borrowed_strings.len], self.borrowed_strings);
        for (blocks, spans[self.borrowed_strings.len..]) |b, *sp| sp.* = .{ .lo = @intFromPtr(b.ptr), .hi = @intFromPtr(b.ptr) + b.len };
        std.mem.sortUnstable(BorrowedSpan, spans, {}, struct {
            fn less(_: void, a: BorrowedSpan, b: BorrowedSpan) bool {
                return a.lo < b.lo;
            }
        }.less);
        gpa.free(self.fetched_blocks);
        gpa.free(self.borrowed_strings);
        self.fetched_blocks = owned;
        self.borrowed_strings = spans;
    }

    pub fn freeValue(self: *const AggOutput, gpa: std.mem.Allocator, v: AggValue) void {
        switch (v) {
            .s => |s| if (!BorrowedSpan.contains(self.borrowed_strings, s)) gpa.free(s),
            else => {},
        }
    }

    /// Sort, then cut, the GROUP BY rows per `order`. Stable, so ties keep first-appearance order and the answer is
    /// the same at every `-j`. The dropped rows are freed here.
    pub fn applyResultOrder(self: *AggOutput, gpa: std.mem.Allocator, order: expr_ast.ResultOrder) error{OutOfMemory}!void {
        const rows = self.group_rows orelse return;
        if (order.keys.len == 0 and order.limit == null and order.offset == 0) return;
        if (order.limit) |n| if (n > 0 and order.offset +| n < rows.len / 2) return self.keepFirst(gpa, order, @intCast(order.offset +| n));
        const sorted = try gpa.alloc([]const AggValue, rows.len);
        defer gpa.free(sorted);
        @memcpy(sorted, rows);
        std.sort.block([]const AggValue, sorted, order.keys, rowLessThan);
        const start: usize = @intCast(@min(order.offset, sorted.len));
        const end: usize = if (order.limit) |n| @intCast(@min(sorted.len, start +| n)) else sorted.len;
        // Allocated before anything is freed, so a failure leaves the answer whole.
        const kept = try gpa.dupe([]const AggValue, sorted[start..end]);
        for (sorted[0..start]) |row| self.releaseRow(gpa, row);
        for (sorted[end..]) |row| self.releaseRow(gpa, row);
        gpa.free(rows);
        self.group_rows = kept;
    }

    /// `applyResultOrder` for a cut of `m` rows well short of all of them: the `m` least rows by the order, ties by
    /// their place in the answer (as the stable sort breaks them), kept in a heap of `m` instead of sorting everything.
    fn keepFirst(self: *AggOutput, gpa: std.mem.Allocator, order: expr_ast.ResultOrder, m: usize) error{OutOfMemory}!void {
        const rows = self.group_rows.?;
        const Item = struct { row: []const AggValue, i: usize };
        const Ctx = struct {
            keys: []const expr_ast.OrderKey,
            fn before(keys: []const expr_ast.OrderKey, a: Item, b: Item) bool {
                if (rowLessThan(keys, a.row, b.row)) return true;
                if (rowLessThan(keys, b.row, a.row)) return false;
                return a.i < b.i;
            }
            // The heap's top is the last row kept, so a row that sorts before it replaces it.
            fn later(ctx: @This(), a: Item, b: Item) std.math.Order {
                if (before(ctx.keys, b, a)) return .lt;
                if (before(ctx.keys, a, b)) return .gt;
                return .eq;
            }
        };
        var heap: std.PriorityQueue(Item, Ctx, Ctx.later) = .initContext(.{ .keys = order.keys });
        defer heap.deinit(gpa);
        try heap.ensureTotalCapacity(gpa, m);
        for (rows, 0..) |row, i| {
            const item: Item = .{ .row = row, .i = i };
            if (heap.count() == m) {
                if (!Ctx.before(order.keys, item, heap.peek().?)) continue;
                _ = heap.pop();
            }
            heap.push(gpa, item) catch unreachable; // within the capacity reserved above
        }
        const items = heap.items;
        std.mem.sortUnstable(Item, items, order.keys, Ctx.before);
        const start: usize = @intCast(@min(order.offset, items.len));
        const keep = try gpa.alloc(bool, rows.len);
        defer gpa.free(keep);
        const kept = try gpa.alloc([]const AggValue, items.len - start);
        @memset(keep, false);
        for (items[start..], kept) |item, *k| {
            k.* = item.row;
            keep[item.i] = true;
        }
        for (rows, keep) |row, kp| if (!kp) self.releaseRow(gpa, row);
        gpa.free(rows);
        self.group_rows = kept;
    }

    fn rowLessThan(keys: []const expr_ast.OrderKey, a: []const AggValue, b: []const AggValue) bool {
        for (keys) |key| {
            const ord = orderByKey(a[key.column], b[key.column], key);
            if (ord != .eq) return ord == .lt;
        }
        return false;
    }
};
