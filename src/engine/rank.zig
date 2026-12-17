const ENCODE_REGION_RESERVE = @import("write_window.zig").ENCODE_REGION_RESERVE;
const filter_prune = @import("../core/filter/prune.zig");
const filter_selection = @import("../core/filter/selection.zig");
const huge_pages = @import("../core/huge_pages.zig");
const spawn_util = @import("../core/spawn.zig");
const decimal_mod = @import("../core/parquet/decimal.zig");
const s3FetchWindow = @import("s3_fetch.zig").s3FetchWindow;
const system = @import("../core/system.zig");
const nowMonoNs = @import("../clock.zig").monoNs;
const profile = @import("../profile.zig");
const work_cursor = @import("../io/work_cursor.zig");
const filter_parser = @import("../core/filter/parser.zig");
const filter_eval = @import("../core/filter/eval.zig");
const row_radix_sort = @import("row_radix_sort.zig");
const row_sample_sort = @import("row_sample_sort.zig");
const row_run = @import("row_run.zig");
const engine_types = @import("types.zig");
const Context = engine_types.Context;
const QueryArgs = engine_types.QueryArgs;
const Timings = engine_types.Timings;
const envDisables = @import("env.zig").envDisables;
const std = @import("std");
const schema = @import("../core/schema.zig");
const metadata = @import("../core/parquet/metadata.zig");
const column_mod = @import("../core/parquet/column.zig");
const statistics = @import("../core/parquet/statistics.zig");
const consumer = @import("../core/consumer.zig");
const scan = @import("../core/scan.zig");
const top_n = @import("../core/scan/top_n.zig");
const core_memory = @import("../core/memory.zig");
const filter_ast = @import("../core/filter/ast.zig");
const expr_ast = @import("../core/expr/ast.zig");
const expr_eval = @import("../core/expr/eval.zig");
const plan_facts = @import("../core/expr/plan_facts.zig");

pub const RowSortKey = engine_types.RowSortKey;

test {
    _ = row_radix_sort;
    _ = row_sample_sort;
    _ = row_run;
    _ = @import("row_auto.zig");
}

/// One sort key value of a row. NULL sorts last in either direction.
pub const SortCell = union(enum) {
    null,
    int: i128,
    float: f64,
    str: []const u8,

    fn order(a: SortCell, b: SortCell) std.math.Order {
        if (a == .null or b == .null) return if (a == .null and b == .null) .eq else if (a == .null) .gt else .lt;
        return switch (a) {
            .int => |x| std.math.order(x, b.int),
            .float => |x| floatOrder(x, b.float),
            .str => |x| std.mem.order(u8, x, b.str),
            .null => unreachable,
        };
    }

    fn floatOrder(a: f64, b: f64) std.math.Order {
        if (std.math.isNan(a) or std.math.isNan(b)) {
            return if (std.math.isNan(a) == std.math.isNan(b)) .eq else if (std.math.isNan(a)) .gt else .lt;
        }
        return std.math.order(a, b);
    }
};

/// Key `k`'s value in row `row` of a buffer holding the key columns, borrowed from it.
pub fn sortCell(buf: consumer.OutputAggregator.ColumnBuf, row: usize, unsigned: bool) SortCell {
    switch (buf) {
        inline else => |tb, tag| {
            if (tb.def_levels.items.len > 0 and tb.def_levels.items[row] < tb.max_def) return .null;
            const v = tb.values.items[row];
            return switch (tag) {
                .i32 => .{ .int = if (unsigned) @as(u32, @bitCast(v)) else v },
                .i64 => .{ .int = if (unsigned) @as(u64, @bitCast(v)) else v },
                .i128 => .{ .int = v },
                .boolean => .{ .int = @intFromBool(v) },
                .f32, .f64 => .{ .float = v },
                .string => .{ .str = v },
            };
        },
    }
}

/// Where a row stands in the input, for ties: file, row group, and its place among the row group's filtered rows.
pub const RowPos = struct {
    file: u32,
    rg: u32,
    ord: u32 = 0,

    pub fn order(a: RowPos, b: RowPos) std.math.Order {
        if (a.file != b.file) return std.math.order(a.file, b.file);
        if (a.rg != b.rg) return std.math.order(a.rg, b.rg);
        return std.math.order(a.ord, b.ord);
    }
};

/// Keeps the first `h` (OFFSET + LIMIT) plain rows by a SQL ORDER BY across row groups, ties by input position, as a
/// stable sort of every row would. A row group's filter and key columns decode first; only a row group holding a row
/// that enters the heap decodes its output columns, and those rows are copied out, owned, before it is released. The
/// heap's top is the last row kept, so a row that sorts before it replaces it; one that ties it comes later in the
/// input and does not.
pub const TopRows = struct {
    gpa: std.mem.Allocator,
    meta: *const schema.FileMetaData,
    specs: []const consumer.OutputCol,
    keys: []const RowSortKey,
    key_specs: []consumer.OutputCol,
    h: usize,
    /// Bytes the kept rows and their heap may take, half of `limit` (or of `decode_floor`: under a tiny budget the
    /// heap's layout, which decides the store's capacity, decided the answer); past it the query fails cleanly.
    budget: usize,
    /// The query's budget, `--max-memory`: what the kept rows and a row group's decode hold together.
    limit: usize,
    /// The live account of that budget: the store, the heap, a compaction's copy and a row group's decode all draw
    /// from it before they allocate. Kept off the struct, which is moved after `init`.
    mem: *Mem,
    /// The rows admitted so far, their output columns copied; a heap entry indexes one. Rows evicted stay until
    /// `compact` drops them.
    store_arena: *std.heap.ArenaAllocator,
    store: consumer.OutputAggregator,
    heap: std.PriorityQueue(Entry, *const TopRows, later),

    const pending = std.math.maxInt(usize);
    /// What the account holds at least, a fixed slack: under a tiny budget a few bytes of noise decided the answer.
    const decode_floor: usize = 1 << 20;

    const Mem = struct {
        ledger: core_memory.SharedBudget,
        charged: core_memory.Charged,

        fn allocator(m: *Mem) std.mem.Allocator {
            return m.charged.allocator();
        }
    };

    const Entry = struct {
        cells: []SortCell,
        pos: RowPos,
        /// Its row in `store`, or `pending` until its row group's output columns are copied.
        row: usize,
        /// Per cell, the bytes its string's block holds, which a newcomer reusing it may fill (its own key may be
        /// shorter). Empty: each string's length.
        caps: []usize = &.{},
    };

    pub fn init(
        gpa: std.mem.Allocator,
        meta: *const schema.FileMetaData,
        specs: []const consumer.OutputCol,
        keys: []const RowSortKey,
        h: usize,
        limit: usize,
    ) !TopRows {
        const key_specs = try gpa.alloc(consumer.OutputCol, keys.len);
        errdefer gpa.free(key_specs);
        for (keys, key_specs) |k, *spec| spec.* = k.spec;
        const mem = try gpa.create(Mem);
        errdefer gpa.destroy(mem);
        mem.* = .{ .ledger = .{ .limit = @max(limit, decode_floor) }, .charged = undefined };
        mem.charged = .{ .child = gpa, .budget = &mem.ledger };
        const store_arena = try gpa.create(std.heap.ArenaAllocator);
        store_arena.* = .init(mem.allocator());
        errdefer {
            store_arena.deinit();
            gpa.destroy(store_arena);
        }
        return .{
            .gpa = gpa,
            .meta = meta,
            .specs = specs,
            .keys = keys,
            .key_specs = key_specs,
            .h = h,
            .budget = @max(limit, decode_floor) / 2,
            .limit = limit,
            .mem = mem,
            .store_arena = store_arena,
            .store = try consumer.initOutputAggregator(store_arena.allocator(), meta, specs),
            .heap = .empty,
        };
    }

    pub fn deinit(self: *TopRows) void {
        self.heap.deinit(self.mem.allocator());
        self.store_arena.deinit();
        self.gpa.destroy(self.store_arena);
        self.gpa.destroy(self.mem);
        self.gpa.free(self.key_specs);
    }

    /// Whether row (`a_cells`, `a_pos`) sorts before row (`b_cells`, `b_pos`). NULL is last in either direction, first
    /// under a NULLS FIRST key.
    pub fn before(keys: []const RowSortKey, a_cells: []const SortCell, a_pos: RowPos, b_cells: []const SortCell, b_pos: RowPos) bool {
        for (keys, a_cells, b_cells) |k, a, b| {
            const ord = cellOrder(k, a, b);
            if (ord != .eq) return ord == .lt;
        }
        return a_pos.order(b_pos) == .lt;
    }

    fn later(self: *const TopRows, a: Entry, b: Entry) std.math.Order {
        if (before(self.keys, b.cells, b.pos, a.cells, a.pos)) return .lt;
        if (before(self.keys, a.cells, a.pos, b.cells, b.pos)) return .gt;
        return .eq;
    }

    /// Offer one row group's filtered rows.
    pub fn offer(
        self: *TopRows,
        rg: *const schema.RowGroup,
        meta: *const schema.FileMetaData,
        src: consumer.RGSrc,
        filter: ?filter_ast.Filter,
        fetch: []const bool,
        at: RowPos,
        timings: *consumer.Timings,
        options: consumer.DecodeOptions,
    ) !void {
        if (self.h == 0) return;
        // The row group decodes on the same account as the rows it keeps, each drawn before it is allocated: what does
        // not fit refuses there, not after it was resident.
        return self.offerOn(self.mem.allocator(), rg, meta, src, filter, fetch, at, timings, options) catch |e|
            self.mem.charged.refusal(e);
    }

    fn offerOn(
        self: *TopRows,
        dg: std.mem.Allocator,
        rg: *const schema.RowGroup,
        meta: *const schema.FileMetaData,
        src: consumer.RGSrc,
        filter: ?filter_ast.Filter,
        fetch: []const bool,
        at: RowPos,
        timings: *consumer.Timings,
        options: consumer.DecodeOptions,
    ) !void {
        var rg_arena = std.heap.ArenaAllocator.init(dg);
        defer rg_arena.deinit();
        const ra = rg_arena.allocator();
        var keyed = try consumer.initOutputAggregator(ra, meta, self.key_specs);
        const n = try consumer.appendProjectedRGWithOptions(
            &keyed,
            dg,
            rg,
            meta,
            src,
            filter,
            fetch,
            self.key_specs,
            timings,
            options,
        );
        timings.rows_scanned += @intCast(rg.num_rows);
        timings.rows_matched += n;
        if (n == 0) return;

        self.heap.context = self;
        const scratch = try ra.alloc(SortCell, self.keys.len);
        var admitted = false;
        const sa = self.store_arena.allocator();
        for (0..n) |i| {
            for (self.keys, keyed.cols, scratch) |k, buf, *cell| cell.* = sortCell(buf, i, k.unsigned);
            const pos: RowPos = .{ .file = at.file, .rg = at.rg, .ord = @intCast(i) };
            // An evicted row's keys are the newcomer's: its cells, and its strings where the new ones fit, so input
            // that improves on every row (descending, for an ascending key) holds one copy per kept row, not per row.
            var cells: []SortCell = &.{};
            var caps: []usize = &.{};
            const relation: std.math.Order = if (self.heap.count() == self.h and
                before(self.keys, scratch, pos, self.heap.peek().?.cells, self.heap.peek().?.pos)) .gt else .eq;
            switch (top_n.admission(self.h, self.heap.count(), relation)) {
                .skip => continue,
                .replace => {
                    const out = self.heap.pop().?;
                    cells = out.cells;
                    const fresh_caps = out.caps.len != cells.len;
                    caps = if (fresh_caps) try sa.alloc(usize, cells.len) else out.caps;
                    for (scratch, cells, caps) |c, *d, *cap| {
                        if (fresh_caps) cap.* = if (d.* == .str) d.str.len else 0;
                        d.* = try reuseCell(sa, d.*, cap, c);
                    }
                },
                .append => {
                    cells = try sa.alloc(SortCell, self.keys.len);
                    caps = try sa.alloc(usize, self.keys.len);
                    for (scratch, cells, caps) |c, *d, *cap| {
                        d.* = try ownCell(sa, c);
                        cap.* = if (c == .str) c.str.len else 0;
                    }
                },
            }
            try self.heap.push(self.mem.allocator(), .{ .cells = cells, .pos = pos, .row = pending, .caps = caps });
            admitted = true;
        }
        if (!admitted) return;

        // The rows that entered and are still kept: copy their output columns, decoded once for the row group.
        var outputs = try consumer.initOutputAggregator(ra, meta, self.specs);
        const m = try consumer.appendProjectedRGWithOptions(
            &outputs,
            dg,
            rg,
            meta,
            src,
            filter,
            fetch,
            self.specs,
            timings,
            options,
        );
        if (m != n) return error.ShortDecode;
        for (self.heap.items) |*e| if (e.row == pending) {
            try copyRow(&self.store, &outputs, e.pos.ord);
            e.row = self.store.num_rows - 1;
        };
        if (self.store.num_rows > 2 *| self.h +| 1024) try self.compact();
        const held = self.storeUsed() + self.heap.cap * @sizeOf(Entry);
        if (held > self.budget) return error.ExceededMemoryBudget;
    }

    /// Bytes the store's arena has handed out: its nodes' used ends, not the tails a node reserves half again past
    /// them (counted, a few bytes more per row moved the answer's threshold by a node). The account holds the rest.
    fn storeUsed(self: *const TopRows) usize {
        var used: usize = 0;
        var it = self.store_arena.state.used_list;
        while (it) |node| : (it = node.next) {
            // The low bit of a node's size marks a resize in flight; sizes are even.
            const size = @as(usize, @bitCast(node.size)) & ~@as(usize, 1);
            used += @min(node.end_index, size - @sizeOf(@TypeOf(node.*)));
        }
        return used;
    }

    /// Whether a row group whose rows' first key is at best `best` holds no row the heap would keep: the heap is full
    /// and `best` sorts strictly after its last row's first key, so every row of the group sorts after that row
    /// whatever its later keys and position. A tie keeps the group.
    pub fn cutsOff(self: *const TopRows, best: SortCell) bool {
        if (self.h == 0 or self.heap.count() < self.h) return false;
        return sortsAfter(self.keys[0], best, self.heap.peek().?.cells[0]);
    }

    fn ownCell(arena: std.mem.Allocator, c: SortCell) !SortCell {
        return if (c == .str) .{ .str = try arena.dupe(u8, c.str) } else c;
    }

    /// `c` owned in place of `old`, an evicted row's cell whose string's block holds `cap.*` bytes: into that block
    /// when it fits (keys whose lengths alternate kept shrinking it), else copied anew, `cap` becoming its size.
    fn reuseCell(arena: std.mem.Allocator, old: SortCell, cap: *usize, c: SortCell) !SortCell {
        if (c != .str) return c;
        if (old == .str and cap.* >= c.str.len) {
            const into = @constCast(old.str.ptr)[0..c.str.len];
            @memcpy(into, c.str);
            return .{ .str = into };
        }
        const owned = try ownCell(arena, c);
        cap.* = c.str.len;
        return owned;
    }

    /// Rebuild `store` with only the rows the heap still keeps.
    fn compact(self: *TopRows) !void {
        const fresh = try self.gpa.create(std.heap.ArenaAllocator);
        fresh.* = .init(self.mem.allocator());
        errdefer {
            fresh.deinit();
            self.gpa.destroy(fresh);
        }
        const fa = fresh.allocator();
        var store = try consumer.initOutputAggregator(fa, self.meta, self.specs);
        const cells = try fa.alloc([]SortCell, self.heap.items.len);
        const caps = try fa.alloc([]usize, self.heap.items.len);
        for (self.heap.items, cells, caps) |e, *dst, *cap| {
            try copyRow(&store, &self.store, e.row);
            dst.* = try fa.alloc(SortCell, e.cells.len);
            cap.* = try fa.alloc(usize, e.cells.len);
            for (e.cells, dst.*, cap.*) |c, *d, *k| {
                d.* = try ownCell(fa, c);
                k.* = if (c == .str) c.str.len else 0;
            }
        }
        // Nothing can fail from here: swap the rows in.
        for (self.heap.items, cells, caps, 0..) |*e, c, k, i| {
            e.cells = c;
            e.caps = k;
            e.row = i;
        }
        self.store_arena.deinit();
        self.gpa.destroy(self.store_arena);
        self.store_arena = fresh;
        self.store = store;
    }

    /// The kept rows in their order, on `arena`.
    pub fn ranked(self: *TopRows, arena: std.mem.Allocator) !consumer.OutputAggregator {
        const entries = try arena.dupe(Entry, self.heap.items);
        std.mem.sortUnstable(Entry, entries, self.keys, struct {
            fn lt(keys: []const RowSortKey, a: Entry, b: Entry) bool {
                return before(keys, a.cells, a.pos, b.cells, b.pos);
            }
        }.lt);
        var out = try consumer.initOutputAggregator(arena, self.meta, self.specs);
        for (entries) |e| try copyRow(&out, &self.store, e.row);
        return out;
    }
};

/// How two values of one ORDER BY key compare: the key's direction between values, and NULL after every value, or
/// before every value under NULLS FIRST, whichever the direction.
pub fn cellOrder(key: RowSortKey, a: SortCell, b: SortCell) std.math.Order {
    var ord = a.order(b);
    if (key.descending and a != .null and b != .null) ord = ord.invert();
    if (key.nulls_first and (a == .null) != (b == .null)) ord = ord.invert();
    return ord;
}

/// Writes one self-delimiting cell into caller-owned storage. The caller reserves the storage in its query ledger.
/// A bound key has one type across rows; mixed non-null cell tags are not comparable by cellOrder either.
pub fn encodeSortCell(w: *std.Io.Writer, key: RowSortKey, cell: SortCell) !void {
    if (cell == .null) {
        try w.writeByte(row_radix_sort.nullMarker(key.nulls_first));
        return;
    }
    try w.writeByte(row_radix_sort.nonNullMarker(key.nulls_first));
    const mask = row_radix_sort.descMask(key.descending);
    switch (cell) {
        .null => unreachable,
        .int => |v| {
            var bytes: [16]u8 = undefined;
            row_radix_sort.encodeOrdered(i128, v, false, key.descending, &bytes);
            try w.writeAll(&bytes);
        },
        .float => |v| {
            var bytes: [8]u8 = undefined;
            row_radix_sort.encodeOrdered(f64, v, false, key.descending, &bytes);
            try w.writeAll(&bytes);
        },
        .str => |v| {
            for (v) |b| {
                try w.writeByte(b ^ mask);
                if (b == 0) try w.writeByte(0xff ^ mask);
            }
            try w.writeByte(mask);
            try w.writeByte(mask);
        },
    }
}

pub const KeyKind = enum { boolean, i32, i64, i128, u32, u64, float, string };
pub const BoundKey = struct {
    kind: KeyKind,
    nullable: bool,
    descending: bool,
    nulls_first: bool,

    pub fn valueWidth(self: BoundKey) ?usize {
        return switch (self.kind) {
            .boolean => 1,
            .i32, .u32 => 4,
            .i64, .u64, .float => 8,
            .i128 => 16,
            .string => null,
        };
    }

    pub fn fixedWidth(self: BoundKey) ?usize {
        return (self.valueWidth() orelse return null) + @intFromBool(self.nullable);
    }
};

/// Bound widths are checked before encoding; a null fixed-width cell occupies the same space as a value.
pub fn encodeBoundCell(w: *std.Io.Writer, bound: BoundKey, cell: SortCell) !void {
    if (bound.kind != .string) {
        var bytes: [17]u8 = undefined;
        const written = try row_radix_sort.encodeFixedWidth(bound.kind, cell, bound.nullable, bound.descending, bound.nulls_first, &bytes);
        try w.writeAll(bytes[0..written]);
        return;
    }
    if (cell == .null) {
        if (!bound.nullable) return error.UnexpectedNull;
        try w.writeByte(row_radix_sort.nullMarker(bound.nulls_first));
        return;
    }
    if (cell != .str) return error.KeyTypeMismatch;
    if (bound.nullable) try w.writeByte(row_radix_sort.nonNullMarker(bound.nulls_first));
    const mask = row_radix_sort.descMask(bound.descending);
    for (cell.str) |b| {
        try w.writeByte(b ^ mask);
        if (b == 0) try w.writeByte(0xff ^ mask);
    }
    try w.writeByte(mask);
    try w.writeByte(mask);
}

pub fn encodeRowPos(pos: RowPos) [12]u8 {
    var bytes: [12]u8 = undefined;
    std.mem.writeInt(u32, bytes[0..4], pos.file, .big);
    std.mem.writeInt(u32, bytes[4..8], pos.rg, .big);
    std.mem.writeInt(u32, bytes[8..12], pos.ord, .big);
    return bytes;
}

/// Fixed-width entries keep key bytes immediately followed by the serialized input position.
pub fn appendRowPos(w: *std.Io.Writer, pos: RowPos) !void {
    const bytes = encodeRowPos(pos);
    try w.writeAll(&bytes);
}

/// A run owns the arena; entry offsets survive its reallocation and every allocation draws from the query ledger.
pub const KeyTails = struct {
    charged: core_memory.Charged,
    bytes: std.ArrayList(u8) = .empty,
    run_id: u16 = 0,

    pub fn deinit(self: *KeyTails) void {
        self.bytes.deinit(self.charged.allocator());
    }

    pub fn append(self: *KeyTails, key: []const u8, pos: RowPos) !InlineEntry {
        const tail = key[@min(key.len, 16)..];
        const offset, const len = try tailBounds(self.bytes.items.len, tail.len);
        self.bytes.appendSlice(self.charged.allocator(), tail) catch |err| return self.charged.refusal(err);
        var entry: InlineEntry = .{ .prefix = @splat(0), .prefix_len = @intCast(@min(key.len, 16)), .tail_offset = offset, .tail_len = len, .position = encodeRowPos(pos), .run_id = self.run_id };
        @memcpy(entry.prefix[0..entry.prefix_len], key[0..entry.prefix_len]);
        return entry;
    }
};

fn tailBounds(offset_in: usize, len_in: usize) !struct { u32, u32 } {
    const offset = std.math.cast(u32, offset_in) orelse return error.KeyArenaTooLarge;
    const len = std.math.cast(u32, len_in) orelse return error.KeyArenaTooLarge;
    if (len > std.math.maxInt(u32) - offset) return error.KeyArenaTooLarge;
    return .{ offset, len };
}

pub const InlineEntry = struct {
    prefix: [16]u8,
    prefix_len: u8,
    tail_offset: u32,
    tail_len: u32,
    position: [12]u8,
    run_id: u16,

    pub fn keyOrder(a: InlineEntry, aa: []const u8, b: InlineEntry, ba: []const u8) std.math.Order {
        const aw0 = std.mem.readInt(u64, a.prefix[0..8], .big);
        const bw0 = std.mem.readInt(u64, b.prefix[0..8], .big);
        if (aw0 != bw0) return std.math.order(aw0, bw0);
        const aw1 = std.mem.readInt(u64, a.prefix[8..16], .big);
        const bw1 = std.mem.readInt(u64, b.prefix[8..16], .big);
        if (aw1 != bw1) return std.math.order(aw1, bw1);
        if (a.tail_len == 0 and b.tail_len == 0) {
            return std.math.order(a.prefix_len, b.prefix_len);
        }
        if (a.prefix_len != b.prefix_len) return std.math.order(a.prefix_len, b.prefix_len);
        std.debug.assert(a.tail_len == 0 or a.prefix_len == 16);
        std.debug.assert(b.tail_len == 0 or b.prefix_len == 16);
        const atail = aa[a.tail_offset..][0..a.tail_len];
        const btail = ba[b.tail_offset..][0..b.tail_len];
        return std.mem.order(u8, atail, btail);
    }

    pub fn order(a: InlineEntry, aa: []const u8, b: InlineEntry, ba: []const u8) std.math.Order {
        const k = a.keyOrder(aa, b, ba);
        if (k != .eq) return k;
        const ap0 = std.mem.readInt(u64, a.position[0..8], .big);
        const bp0 = std.mem.readInt(u64, b.position[0..8], .big);
        if (ap0 != bp0) return std.math.order(ap0, bp0);
        const ap1 = std.mem.readInt(u32, a.position[8..12], .big);
        const bp1 = std.mem.readInt(u32, b.position[8..12], .big);
        return std.math.order(ap1, bp1);
    }

    /// Scatter preserves the run id, so equal inline prefixes still use each entry's own tail arena.
    pub fn orderRuns(a: InlineEntry, b: InlineEntry, arenas: []const []const u8) std.math.Order {
        return a.order(arenas[a.run_id], b, arenas[b.run_id]);
    }
};

test "inline entry two-word keyOrder matches byte-wise normalized order across prefix and tail lengths" {
    const t = std.testing;
    var budget: core_memory.SharedBudget = .{ .limit = 64 * 1024 };
    var left: KeyTails = .{ .charged = .{ .child = t.allocator, .budget = &budget }, .run_id = 0 };
    defer left.deinit();
    var right: KeyTails = .{ .charged = .{ .child = t.allocator, .budget = &budget }, .run_id = 1 };
    defer right.deinit();
    const samples = [_][]const u8{
        "",
        "\x00",
        "\x00\x00",
        "a",
        "a\x00",
        "a\x00\x00",
        "aaaaaaa",
        "aaaaaaaa",
        "aaaaaaaab",
        "abcdefghijklmno",
        "abcdefghijklmnop",
        "abcdefghijklmnop\x00",
        "abcdefghijklmnop\x00\x00",
        "abcdefghijklmnop\xff",
        "zzzzzzzzzzzzzzzzzz",
    };
    const positions = [_]RowPos{
        .{ .file = 0, .rg = 0, .ord = 0 },
        .{ .file = 0, .rg = 0, .ord = 1 },
        .{ .file = 0, .rg = 1, .ord = 0 },
        .{ .file = 1, .rg = 0, .ord = 0 },
    };
    for (samples) |ka| {
        for (positions) |pa| {
            const ea = try left.append(ka, pa);
            for (samples) |kb| {
                for (positions) |pb| {
                    const eb = try right.append(kb, pb);
                    const ref_k = std.mem.order(u8, ka, kb);
                    try t.expectEqual(ref_k, ea.keyOrder(left.bytes.items, eb, right.bytes.items));
                    const ref_pos = std.mem.order(u8, &encodeRowPos(pa), &encodeRowPos(pb));
                    const ref_ord = if (ref_k != .eq) ref_k else ref_pos;
                    try t.expectEqual(ref_ord, ea.order(left.bytes.items, eb, right.bytes.items));
                }
            }
        }
    }
}

test "inline entries retain tail arena identity across runs" {
    const t = std.testing;
    var budget: core_memory.SharedBudget = .{ .limit = 4096 };
    var left: KeyTails = .{ .charged = .{ .child = t.allocator, .budget = &budget }, .run_id = 0 };
    defer left.deinit();
    var right: KeyTails = .{ .charged = .{ .child = t.allocator, .budget = &budget }, .run_id = 1 };
    defer right.deinit();
    const a = try left.append("abcdefghijklmnopz", .{ .file = 0, .rg = 0 });
    const b = try right.append("abcdefghijklmnopa", .{ .file = 1, .rg = 0 });
    const c = try right.append("abcdefghijklmnopz", .{ .file = 1, .rg = 0 });
    const arenas = [_][]const u8{ left.bytes.items, right.bytes.items };
    try t.expectEqual(std.math.Order.gt, a.orderRuns(b, &arenas));
    try t.expectEqual(std.math.Order.lt, a.orderRuns(c, &arenas));
    try t.expectEqual(std.math.Order.eq, a.keyOrder(arenas[a.run_id], c, arenas[c.run_id]));
}

fn randomBoundCell(r: std.Random, kind: KeyKind, nullable: bool) SortCell {
    if (nullable and r.int(u3) == 0) return .null;
    return switch (kind) {
        .boolean => .{ .int = r.int(u1) },
        .i32 => .{ .int = r.int(i32) },
        .i64 => .{ .int = r.int(i64) },
        .i128 => .{ .int = switch (r.int(u2)) {
            0 => std.math.minInt(i128),
            1 => std.math.maxInt(i128),
            else => r.int(i128),
        } },
        .u32 => .{ .int = r.int(u32) },
        .u64 => .{ .int = if (r.boolean()) r.int(u64) else std.math.maxInt(u64) },
        .float => .{ .float = @bitCast(switch (r.int(u3)) {
            0 => @as(u64, 0),
            1 => 0x8000000000000000,
            2 => 0x7ff0000000000000,
            3 => 0xfff0000000000000,
            4 => 0x7ff0000000000001,
            5 => 0xfff8000000000001,
            else => r.int(u64),
        }) },
        .string => .{ .str = (&[_][]const u8{ "", "\x00", "\xff", "a\x00b", "abcdefghijklmnopq0", "abcdefghijklmnopq1", "abcdefghijklmnop\x00\xff", "abcdefghijklmnop" })[r.int(u3)] },
    };
}

test "compiled bound tuple encoding agrees with row comparator" {
    const t = std.testing;
    var prng: std.Random.DefaultPrng = .init(0x94a130c65e72b1);
    const r = prng.random();
    const kinds = [_]KeyKind{ .boolean, .i32, .i64, .i128, .u32, .u64, .float, .string };
    for (0..100_000) |_| {
        var ab: [256]u8 = undefined;
        var bb: [256]u8 = undefined;
        var aw: std.Io.Writer = .fixed(&ab);
        var bw: std.Io.Writer = .fixed(&bb);
        var expected: std.math.Order = .eq;
        const same = r.int(u2) == 0;
        for (0..(@as(usize, r.int(u2)) + 1)) |_| {
            const kind = kinds[r.int(u3)];
            const desc = r.boolean();
            const first = r.boolean();
            const bound: BoundKey = .{ .kind = kind, .nullable = r.boolean(), .descending = desc, .nulls_first = first };
            const key: RowSortKey = .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = desc, .unsigned = kind == .u32 or kind == .u64, .nulls_first = first };
            const a = randomBoundCell(r, kind, bound.nullable);
            const b = if (same) a else randomBoundCell(r, kind, bound.nullable);
            try encodeBoundCell(&aw, bound, a);
            try encodeBoundCell(&bw, bound, b);
            if (expected == .eq) expected = cellOrder(key, a, b);
        }
        try t.expectEqual(expected, std.mem.order(u8, aw.buffered(), bw.buffered()));
        const a: RowPos = .{ .file = r.int(u32), .rg = r.int(u32), .ord = r.int(u32) };
        const b: RowPos = .{ .file = r.int(u32), .rg = r.int(u32), .ord = r.int(u32) };
        try appendRowPos(&aw, a);
        try appendRowPos(&bw, b);
        try t.expectEqual(if (expected == .eq) a.order(b) else expected, std.mem.order(u8, aw.buffered(), bw.buffered()));
    }
}

test "bound keys pin widths, range and null placement" {
    const t = std.testing;
    const kinds = [_]KeyKind{ .boolean, .i32, .i64, .i128, .u32, .u64, .float };
    const widths = [_]usize{ 1, 4, 8, 16, 4, 8, 8 };
    for (kinds, widths) |kind, width| for ([_]bool{ false, true }) |nullable| {
        const bound: BoundKey = .{ .kind = kind, .nullable = nullable, .descending = false, .nulls_first = false };
        try t.expectEqual(width + @intFromBool(nullable), bound.fixedWidth().?);
        var buf: [32]u8 = undefined;
        var w: std.Io.Writer = .fixed(&buf);
        try encodeBoundCell(&w, bound, if (kind == .float) .{ .float = 0 } else .{ .int = 0 });
        try t.expectEqual(bound.fixedWidth().?, w.buffered().len);
        if (nullable) {
            var nbuf: [32]u8 = undefined;
            var nw: std.Io.Writer = .fixed(&nbuf);
            try encodeBoundCell(&nw, bound, .null);
            try t.expectEqual(bound.fixedWidth().?, nw.buffered().len);
            try t.expectEqual(std.math.Order.lt, std.mem.order(u8, w.buffered(), nw.buffered()));
        }
    };
    var buf: [32]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);
    const b: BoundKey = .{ .kind = .i32, .nullable = false, .descending = false, .nulls_first = false };
    try t.expectError(error.KeyOutOfRange, encodeBoundCell(&w, b, .{ .int = @as(i128, std.math.maxInt(i32)) + 1 }));
    try t.expectError(error.UnexpectedNull, encodeBoundCell(&w, b, .null));
    try t.expectError(error.KeyTypeMismatch, encodeBoundCell(&w, b, .{ .str = "x" }));
    try t.expectEqual(@as(usize, 0), w.buffered().len);
    var short: [2]u8 = undefined;
    var sw: std.Io.Writer = .fixed(&short);
    try t.expectError(error.WriteFailed, encodeBoundCell(&sw, b, .{ .int = 1 }));
}

test "bound keys agree with cellOrder for numeric widths" {
    const t = std.testing;
    const kinds = [_]KeyKind{ .boolean, .i32, .i64, .i128, .u32, .u64, .float };
    for (kinds) |kind| for ([_]bool{ false, true }) |descending| for ([_]bool{ false, true }) |first| {
        const bound: BoundKey = .{ .kind = kind, .nullable = true, .descending = descending, .nulls_first = first };
        const key: RowSortKey = .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = descending, .unsigned = false, .nulls_first = first };
        const values: [4]SortCell = switch (kind) {
            .boolean => .{ .null, .{ .int = 0 }, .{ .int = 1 }, .{ .int = 1 } },
            .i32 => .{ .null, .{ .int = std.math.minInt(i32) }, .{ .int = 0 }, .{ .int = std.math.maxInt(i32) } },
            .i64 => .{ .null, .{ .int = std.math.minInt(i64) }, .{ .int = 0 }, .{ .int = std.math.maxInt(i64) } },
            .i128 => .{ .null, .{ .int = std.math.minInt(i128) }, .{ .int = 0 }, .{ .int = std.math.maxInt(i128) } },
            .u32 => .{ .null, .{ .int = 0 }, .{ .int = 1 }, .{ .int = std.math.maxInt(u32) } },
            .u64 => .{ .null, .{ .int = 0 }, .{ .int = 1 }, .{ .int = std.math.maxInt(u64) } },
            .float => .{ .null, .{ .float = -std.math.inf(f64) }, .{ .float = -0.0 }, .{ .float = std.math.nan(f64) } },
            .string => unreachable,
        };
        for (values) |a| for (values) |b| {
            var ab: [32]u8 = undefined;
            var bb: [32]u8 = undefined;
            var aw: std.Io.Writer = .fixed(&ab);
            var bw: std.Io.Writer = .fixed(&bb);
            try encodeBoundCell(&aw, bound, a);
            try encodeBoundCell(&bw, bound, b);
            try t.expectEqual(cellOrder(key, a, b), std.mem.order(u8, aw.buffered(), bw.buffered()));
        };
    };
}

test "inline entries compare tails before positions and charge their arena" {
    const t = std.testing;
    var budget: core_memory.SharedBudget = .{ .limit = 4096 };
    var arena: KeyTails = .{ .charged = .{ .child = t.allocator, .budget = &budget } };
    defer arena.deinit();
    const a = try arena.append("abcdefghijklmnop0", .{ .file = 256, .rg = 0, .ord = 0 });
    const b = try arena.append("abcdefghijklmnop1", .{ .file = 1, .rg = 0, .ord = 0 });
    try t.expectEqual(std.math.Order.lt, a.order(arena.bytes.items, b, arena.bytes.items));
    const peer = try arena.append("abcdefghijklmnop0", .{ .file = 255, .rg = 256, .ord = 65536 });
    try t.expectEqual(std.math.Order.eq, a.keyOrder(arena.bytes.items, peer, arena.bytes.items));
    try t.expectEqual(std.math.Order.gt, a.order(arena.bytes.items, peer, arena.bytes.items));
    var abuf: [128]u8 = undefined;
    var bbuf: [128]u8 = undefined;
    var aw: std.Io.Writer = .fixed(&abuf);
    var bw: std.Io.Writer = .fixed(&bbuf);
    const str: BoundKey = .{ .kind = .string, .nullable = true, .descending = false, .nulls_first = false };
    const int: BoundKey = .{ .kind = .i32, .nullable = false, .descending = true, .nulls_first = false };
    try encodeBoundCell(&aw, str, .{ .str = "abcdefghijklmnop0" });
    try encodeBoundCell(&bw, str, .{ .str = "abcdefghijklmnop1" });
    try encodeBoundCell(&aw, int, .{ .int = -1 });
    try encodeBoundCell(&bw, int, .{ .int = 1 });
    const multi_a = try arena.append(aw.buffered(), .{ .file = 256, .rg = 0 });
    const multi_b = try arena.append(bw.buffered(), .{ .file = 0, .rg = 0 });
    try t.expectEqual(std.math.Order.lt, multi_a.order(arena.bytes.items, multi_b, arena.bytes.items));
    try t.expect(budget.used.load(.monotonic) > 0);
    var small: core_memory.SharedBudget = .{ .limit = 0 };
    var refused: KeyTails = .{ .charged = .{ .child = t.allocator, .budget = &small } };
    defer refused.deinit();
    try t.expectError(error.ExceededMemoryBudget, refused.append("abcdefghijklmnop0", .{ .file = 0, .rg = 0 }));
    try t.expectEqual(@as(usize, 0), small.used.load(.monotonic));
    var failing = std.testing.FailingAllocator.init(t.allocator, .{ .fail_index = 0 });
    var budget2: core_memory.SharedBudget = .{ .limit = 4096 };
    var oom: KeyTails = .{ .charged = .{ .child = failing.allocator(), .budget = &budget2 } };
    defer oom.deinit();
    try t.expectError(error.OutOfMemory, oom.append("abcdefghijklmnop0", .{ .file = 0, .rg = 0 }));
    try t.expectEqual(@as(usize, 0), budget2.used.load(.monotonic));
    _ = try tailBounds(std.math.maxInt(u32), 0);
    try t.expectError(error.KeyArenaTooLarge, tailBounds(std.math.maxInt(u32), 1));
}

test "bound strings and serialized positions preserve ordering" {
    const t = std.testing;
    const strings = [_]SortCell{ .null, .{ .str = "" }, .{ .str = "\x00" }, .{ .str = "a" }, .{ .str = "a\x00" }, .{ .str = "abcdefghijklmnop0" }, .{ .str = "abcdefghijklmnop1" } };
    for ([_]bool{ false, true }) |desc| for ([_]bool{ false, true }) |first| {
        const bound: BoundKey = .{ .kind = .string, .nullable = true, .descending = desc, .nulls_first = first };
        const key: RowSortKey = .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = desc, .unsigned = false, .nulls_first = first };
        for (strings) |a| for (strings) |b| {
            var ab: [128]u8 = undefined;
            var bb: [128]u8 = undefined;
            var aw: std.Io.Writer = .fixed(&ab);
            var bw: std.Io.Writer = .fixed(&bb);
            try encodeBoundCell(&aw, bound, a);
            try encodeBoundCell(&bw, bound, b);
            try t.expectEqual(cellOrder(key, a, b), std.mem.order(u8, aw.buffered(), bw.buffered()));
        };
    };
    const positions = [_]RowPos{
        .{ .file = 0, .rg = 0, .ord = 255 },                  .{ .file = 0, .rg = 0, .ord = 256 },
        .{ .file = 0, .rg = 255, .ord = 0 },                  .{ .file = 0, .rg = 256, .ord = 0 },
        .{ .file = 255, .rg = 0, .ord = 0 },                  .{ .file = 256, .rg = 0, .ord = 0 },
        .{ .file = std.math.maxInt(u32), .rg = 0, .ord = 0 },
    };
    for (positions) |a| for (positions) |b| {
        const ab = encodeRowPos(a);
        const bb = encodeRowPos(b);
        try t.expectEqual(RowPos.order(a, b), std.mem.order(u8, &ab, &bb));
    };
}

/// The complete key precedes position, including string tails. Peer equality ignores the position.
pub const NormalizedEntry = struct {
    key: []const u8,
    pos: RowPos,

    pub fn order(a: NormalizedEntry, b: NormalizedEntry) std.math.Order {
        const keys = std.mem.order(u8, a.key, b.key);
        return if (keys == .eq) RowPos.order(a.pos, b.pos) else keys;
    }

    pub fn peers(a: NormalizedEntry, b: NormalizedEntry) bool {
        return std.mem.eql(u8, a.key, b.key);
    }
};

test "normalized keys agree with cellOrder" {
    const t = std.testing;
    const ints = [_]SortCell{ .null, .{ .int = std.math.minInt(i128) }, .{ .int = -1 }, .{ .int = 0 }, .{ .int = 1 }, .{ .int = std.math.maxInt(u64) }, .{ .int = std.math.maxInt(i128) } };
    const floats = [_]SortCell{ .null, .{ .float = -std.math.inf(f64) }, .{ .float = -1 }, .{ .float = -0.0 }, .{ .float = 0.0 }, .{ .float = 1 }, .{ .float = std.math.inf(f64) }, .{ .float = @bitCast(@as(u64, 0xfff8000000000001)) }, .{ .float = @bitCast(@as(u64, 0x7ff0000000000001)) } };
    const strings = [_]SortCell{ .null, .{ .str = "" }, .{ .str = "\x00" }, .{ .str = "\x00a" }, .{ .str = "a" }, .{ .str = "a\x00" }, .{ .str = "abcdefghijklmnopq0" }, .{ .str = "abcdefghijklmnopq1" }, .{ .str = "\xff" } };
    const groups = [_][]const SortCell{ &ints, &floats, &strings };
    for ([_]bool{ false, true }) |desc| for ([_]bool{ false, true }) |first| {
        const key: RowSortKey = .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = desc, .unsigned = false, .nulls_first = first };
        for (groups) |cells| for (cells) |a| for (cells) |b| {
            var abuf: [256]u8 = undefined;
            var bbuf: [256]u8 = undefined;
            var aw: std.Io.Writer = .fixed(&abuf);
            var bw: std.Io.Writer = .fixed(&bbuf);
            try encodeSortCell(&aw, key, a);
            try encodeSortCell(&bw, key, b);
            try t.expectEqual(cellOrder(key, a, b), std.mem.order(u8, aw.buffered(), bw.buffered()));
        };
        var state: u64 = 0x9e3779b97f4a7c15;
        for (0..256) |_| {
            state = state *% 6364136223846793005 +% 1;
            const x = state;
            state = state *% 6364136223846793005 +% 1;
            const y = state;
            const pairs = [_][2]SortCell{
                .{ .{ .int = @as(i64, @bitCast(x)) }, .{ .int = @as(i64, @bitCast(y)) } },
                .{ .{ .float = @bitCast(x) }, .{ .float = @bitCast(y) } },
            };
            for (pairs) |pair| {
                var abuf: [32]u8 = undefined;
                var bbuf: [32]u8 = undefined;
                var aw: std.Io.Writer = .fixed(&abuf);
                var bw: std.Io.Writer = .fixed(&bbuf);
                try encodeSortCell(&aw, key, pair[0]);
                try encodeSortCell(&bw, key, pair[1]);
                try t.expectEqual(cellOrder(key, pair[0], pair[1]), std.mem.order(u8, aw.buffered(), bw.buffered()));
            }
        }
    };
}

test "normalized keys compare complete tails before subsequent keys and position" {
    const t = std.testing;
    const key: RowSortKey = .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = false, .unsigned = false };
    var abuf: [128]u8 = undefined;
    var bbuf: [128]u8 = undefined;
    var aw: std.Io.Writer = .fixed(&abuf);
    var bw: std.Io.Writer = .fixed(&bbuf);
    try encodeSortCell(&aw, key, .{ .str = "abcdefghijklmnopq0" });
    try encodeSortCell(&bw, key, .{ .str = "abcdefghijklmnopq1" });
    try encodeSortCell(&aw, key, .{ .int = 10 });
    try encodeSortCell(&bw, key, .{ .int = -10 });
    const a: NormalizedEntry = .{ .key = aw.buffered(), .pos = .{ .file = 1, .rg = 0, .ord = 0 } };
    const b: NormalizedEntry = .{ .key = bw.buffered(), .pos = .{ .file = 0, .rg = 0, .ord = 0 } };
    try t.expectEqual(std.math.Order.lt, a.order(b));
    const peer: NormalizedEntry = .{ .key = a.key, .pos = b.pos };
    try t.expect(a.peers(peer));
    try t.expectEqual(std.math.Order.gt, a.order(peer));
}

/// The best first-key value any row of a row group can have, from the column chunk's statistics: its min ascending, its
/// max descending, NULL when every row is NULL. Null when the statistics prove nothing: a computed key, bounds missing,
/// in an order zpq does not read, or of a type whose cell is not plainly the bound. Floats descending prove nothing
/// either: a NaN sorts first there, and writers leave NaN out of the bounds. Under NULLS FIRST a row group holding a
/// NULL has NULL for its best, and one whose null count is unknown proves nothing.
fn rowGroupBest(rg: *const schema.RowGroup, meta: *const schema.FileMetaData, key: RowSortKey) ?SortCell {
    const ci = switch (key.spec) {
        .passthrough => |pt| pt.ci,
        .computed => return null,
    };
    const cm = rg.columnMeta(ci) orelse return null;
    const st = statistics.chunkStats(rg, ci, meta, .corroborated);
    if (key.nulls_first) {
        const nulls = st.null_count orelse return null;
        if (nulls > 0) return .null;
    }
    const b = st.bounds orelse {
        const nulls = st.null_count orelse return null;
        return if (rg.num_rows > 0 and nulls == rg.num_rows) .null else null;
    };
    const bytes = if (key.descending) b.max else b.min;
    const elem = meta.settledSchema(cm.path_in_schema.items) orelse return null;
    if (elem.type == null or elem.type.? != cm.type) return null;
    switch (cm.type) {
        .INT32, .INT64 => {
            // DECIMAL, among others, is neither: its cell is not read from the bound here.
            if (!statistics.signedIntOrder(elem) and !schema.isUnsignedInt(elem)) return null;
            if (cm.type == .INT32) {
                if (bytes.len != 4) return null;
                const v = std.mem.readInt(i32, bytes[0..4], .little);
                return .{ .int = if (key.unsigned) @as(u32, @bitCast(v)) else v };
            }
            if (bytes.len != 8) return null;
            const v = std.mem.readInt(i64, bytes[0..8], .little);
            return .{ .int = if (key.unsigned) @as(u64, @bitCast(v)) else v };
        },
        .FLOAT, .DOUBLE => {
            if (key.descending or elem.logical_type != null or elem.converted_type != null) return null;
            const v: f64 = if (cm.type == .FLOAT) blk: {
                if (bytes.len != 4) return null;
                break :blk @as(f32, @bitCast(std.mem.readInt(u32, bytes[0..4], .little)));
            } else blk: {
                if (bytes.len != 8) return null;
                break :blk @as(f64, @bitCast(std.mem.readInt(u64, bytes[0..8], .little)));
            };
            return if (std.math.isNan(v)) null else .{ .float = v };
        },
        .BYTE_ARRAY => return if (statistics.bytewiseOrder(elem)) .{ .str = bytes } else null,
        else => return null,
    }
}

/// The worst first key any row of a row group can have: the value end of its bounds, the best key of the opposite
/// order, whatever its NULLs (`rowGroupBest` of the key turned around, NULLs last). A group of NULLs only is NULL.
pub fn rowGroupWorst(rg: *const schema.RowGroup, meta: *const schema.FileMetaData, key: RowSortKey) ?SortCell {
    var opposite = key;
    opposite.descending = !key.descending;
    opposite.nulls_first = false;
    return rowGroupBest(rg, meta, opposite);
}

/// Whether every output column and sort key is a bare input column, which no row can fail to produce.
pub fn allPassthrough(specs: []const consumer.OutputCol, keys: []const RowSortKey) bool {
    // A named leaf is renamed and flattened by the general path; the gather copies leaves as they are.
    for (specs) |spec| if (spec == .computed or spec.passthrough.name != null) return false;
    for (keys) |key| if (key.spec == .computed) return false;
    return true;
}

/// Whether no output column or sort key can raise an evaluation error on any row.
pub fn rowCannotFail(specs: []const consumer.OutputCol, keys: []const RowSortKey) bool {
    for (specs) |spec| if (spec == .computed and !plan_facts.cannotFail(spec.computed.expr)) return false;
    for (keys) |key| if (key.spec == .computed and !plan_facts.cannotFail(key.spec.computed.expr)) return false;
    return true;
}

/// Whether no expression term of `f` can raise an error on a row. A join lookup counts as safe, as it did before
/// computed terms could fail.
pub fn filterExprsCannotFail(f: filter_ast.Filter) bool {
    return switch (f) {
        .and_filter, .or_filter => |c| for (c.children) |child| {
            if (!filterExprsCannotFail(child)) break false;
        } else true,
        .expr, .expr_like, .expr_in, .expr_null_check => plan_facts.filterCannotFail(f),
        .lookup => |l| if (l.residual) |r| filterExprsCannotFail(r.filter) else true,
        else => true,
    };
}

fn flatExprSafe(meta: *const schema.FileMetaData, e: expr_ast.Expr) bool {
    if (!plan_facts.cannotFail(e)) return false;
    var walk = schema.LeafIterator.init(meta.schema.items);
    var ci: usize = 0;
    while (walk.next()) |leaf| : (ci += 1) if (leaf.max_rep > 0 and plan_facts.mentions(e, ci)) return false;
    return true;
}

/// Index into `keys` when `spec` was already evaluated as sort key `ki` and can be taken losslessly from `SortCell`s.
fn matchingKey(meta: *const schema.FileMetaData, spec: consumer.OutputCol, keys: []const RowSortKey) ?usize {
    switch (spec) {
        .passthrough => |pt| {
            var walk: schema.LeafIterator = undefined;
            const leaf = meta.leafAt(pt.ci, &walk) orelse return null;
            if (leaf.element.type == .FLOAT or (pt.name == null and leaf.max_def > 1)) return null;
            for (keys, 0..) |key, ki| if (key.spec == .passthrough and key.spec.passthrough.ci == pt.ci) return ki;
        },
        .computed => |c| for (keys, 0..) |key, ki| {
            if (key.spec == .computed and c.expr.eql(key.spec.computed.expr)) return ki;
        },
    }
    return null;
}

fn outputMaxDef(meta: *const schema.FileMetaData, spec: consumer.OutputCol) u32 {
    var walk: schema.LeafIterator = undefined;
    return switch (spec) {
        .passthrough => |pt| if (meta.leafAt(pt.ci, &walk)) |l|
            (if (pt.name != null) @intFromBool(l.max_def > 0) else @intCast(@max(0, l.max_def)))
        else
            0,
        .computed => |c| @intFromBool(c.expr.mayBeNull()),
    };
}

fn fillColFromWinners(
    col: *consumer.OutputAggregator.ColumnBuf,
    mem: *ReservedMem,
    meta: *const schema.FileMetaData,
    spec: consumer.OutputCol,
    key: RowSortKey,
    ki: usize,
    winners: []const RankEntry,
) !void {
    const any_null = for (winners) |w| {
        if (w.cells[ki] == .null) break true;
    } else false;
    const max_def = @max(outputMaxDef(meta, spec), @intFromBool(any_null));
    switch (col.*) {
        inline else => |*ob, tag| {
            const T = @typeInfo(@TypeOf(ob.values.items)).pointer.child;
            const vals = try mem.alloc(T, winners.len);
            const defs: ?[]u32 = if (max_def > 0) try mem.alloc(u32, winners.len) else null;
            var total: usize = 0;
            if (T == []const u8) for (winners) |w| if (w.cells[ki] == .str) {
                total += w.cells[ki].str.len;
            };
            const str_bytes: []u8 = if (total > 0) try mem.alloc(u8, total) else &.{};
            var at: usize = 0;
            for (winners, 0..) |w, k| {
                const c = w.cells[ki];
                if (defs) |d| d[k] = if (c == .null) 0 else max_def;
                vals[k] = if (c == .null) (if (T == []const u8) "" else std.mem.zeroes(T)) else switch (tag) {
                    .i32 => if (key.unsigned) @bitCast(@as(u32, @intCast(c.int))) else @intCast(c.int),
                    .i64 => if (key.unsigned) @bitCast(@as(u64, @intCast(c.int))) else @intCast(c.int),
                    .i128 => c.int,
                    .boolean => c.int != 0,
                    .f32 => @floatCast(c.float),
                    .f64 => c.float,
                    .string => if (c.str.len == 0) "" else blk: {
                        @memcpy(str_bytes[at .. at + c.str.len], c.str);
                        defer at += c.str.len;
                        break :blk str_bytes[at .. at + c.str.len];
                    },
                };
            }
            ob.values = .initBuffer(vals);
            ob.values.items.len = vals.len;
            if (defs) |d| {
                ob.def_levels = .initBuffer(d);
                ob.def_levels.items.len = d.len;
            }
            ob.max_def = max_def;
        },
    }
}

/// A row group of the plain-row Top-N scan, and the best first key its statistics allow (`rowGroupBest`).
pub const RankedRG = struct {
    file: u32,
    rg: u32,
    best: ?SortCell,

    /// Most promising first, so the heap fills with good rows early and its cutoff rules more row groups out. Row
    /// groups without a bound go first, in input order: they are read whatever the cutoff.
    fn sooner(key: RowSortKey, a: RankedRG, b: RankedRG) bool {
        const x = a.best orelse return b.best != null;
        const y = b.best orelse return false;
        return cellOrder(key, x, y) == .lt;
    }
};

/// Every row group of every input, with its first-key bound. Ordered most promising first when every input's bytes
/// are all in; a gated input is fetched in input order, so there the order stays and only the bounds are used.
pub fn rankRowGroups(
    arena: std.mem.Allocator,
    inputs: []const scan.Input,
    metas: []const schema.FileMetaData,
    key: RowSortKey,
    bounded: bool,
) ![]RankedRG {
    var n: usize = 0;
    for (metas) |*m| n += m.row_groups.items.len;
    const out = try arena.alloc(RankedRG, n);
    var at: usize = 0;
    for (metas, 0..) |*m, fi| for (m.row_groups.items, 0..) |*rg, ri| {
        out[at] = .{ .file = @intCast(fi), .rg = @intCast(ri), .best = if (bounded) rowGroupBest(rg, m, key) else null };
        at += 1;
    };
    if (!bounded) return out;
    for (inputs) |in| if (in.gate != null) return out;
    std.mem.sort(RankedRG, out, key, RankedRG.sooner);
    return out;
}

/// Append row `row` of `src` to `dst`, both built for the same output columns, its strings copied onto `dst`'s arena.
/// A column whose rows so far carried no definition levels gains them, all present, once one row does.
fn copyRow(dst: *consumer.OutputAggregator, src: *const consumer.OutputAggregator, row: usize) !void {
    for (dst.cols, src.cols) |*d, s| switch (d.*) {
        inline else => |*dt, tag| {
            const st = @field(s, @tagName(tag));
            std.debug.assert(!st.coded);
            var v = st.values.items[row];
            if (@TypeOf(v) == []const u8) v = try dst.arena.dupe(u8, v);
            try dt.values.append(dst.arena, v);
            if (st.def_levels.items.len > 0 or dt.def_levels.items.len > 0) {
                dt.max_def = @max(dt.max_def, st.max_def);
                while (dt.def_levels.items.len + 1 < dt.values.items.len) try dt.def_levels.append(dst.arena, dt.max_def);
                const level = if (st.def_levels.items.len > 0) st.def_levels.items[row] else dt.max_def;
                try dt.def_levels.append(dst.arena, level);
            }
        },
    };
    dst.num_rows += 1;
}

/// Whether first key `a` sorts strictly after `b` under `key` (NULL last in either direction, first under NULLS FIRST).
pub fn sortsAfter(key: RowSortKey, a: SortCell, b: SortCell) bool {
    return cellOrder(key, a, b) == .gt;
}

test "cellOrder: NULL last in either direction, first under NULLS FIRST" {
    const t = std.testing;
    const asc: RowSortKey = .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = false, .unsigned = false };
    var desc = asc;
    desc.descending = true;
    var first = asc;
    first.nulls_first = true;
    var desc_first = desc;
    desc_first.nulls_first = true;
    const v1: SortCell = .{ .int = 1 };
    const v2: SortCell = .{ .int = 2 };
    try t.expectEqual(std.math.Order.lt, cellOrder(asc, v1, .null));
    try t.expectEqual(std.math.Order.lt, cellOrder(desc, v1, .null));
    try t.expectEqual(std.math.Order.gt, cellOrder(first, v1, .null));
    try t.expectEqual(std.math.Order.gt, cellOrder(desc_first, v1, .null));
    try t.expectEqual(std.math.Order.eq, cellOrder(first, .null, .null));
    try t.expectEqual(std.math.Order.lt, cellOrder(first, v1, v2));
    try t.expectEqual(std.math.Order.gt, cellOrder(desc_first, v1, v2));
    try t.expect(sortsAfter(first, v1, .null));
    try t.expect(!sortsAfter(first, .null, v1));
}

test "rowGroupBest reads the first key a row group can reach, and only what its statistics prove" {
    const testing = std.testing;
    const fixtures = @import("../core/parquet/test_fixtures.zig");
    var arena_state = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const asc: RowSortKey = .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = false, .unsigned = false };
    const desc: RowSortKey = .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = true, .unsigned = false };
    var lo: [8]u8 = undefined;
    var hi: [8]u8 = undefined;
    std.mem.writeInt(i64, &lo, -7, .little);
    std.mem.writeInt(i64, &hi, 40, .little);

    var c = try fixtures.StatsColumn.init(a, fixtures.statsLeaf(.INT64), .{ .min_value = &lo, .max_value = &hi });
    try testing.expectEqual(@as(i128, -7), rowGroupBest(&c.rg, &c.fm, asc).?.int);
    try testing.expectEqual(@as(i128, 40), rowGroupBest(&c.rg, &c.fm, desc).?.int);
    const computed: RowSortKey = .{ .spec = .{ .computed = .{ .expr = undefined, .alias = "e" } }, .descending = false, .unsigned = false };
    try testing.expect(rowGroupBest(&c.rg, &c.fm, computed) == null);

    // Unsigned: the max's bits are a value above every signed one.
    var uleaf = fixtures.statsLeaf(.INT64);
    uleaf.logical_type = .{ .INTEGER = .{ .bitWidth = 64, .isSigned = false } };
    const all_ones: [8]u8 = @splat(0xff);
    c = try fixtures.StatsColumn.init(a, uleaf, .{ .min_value = &lo, .max_value = &all_ones });
    const udesc: RowSortKey = .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = true, .unsigned = true };
    try testing.expectEqual(@as(i128, std.math.maxInt(u64)), rowGroupBest(&c.rg, &c.fm, udesc).?.int);

    // DECIMAL is not read; a double proves its min ascending, nothing descending, and a NaN bound nothing.
    var dec = fixtures.statsLeaf(.INT64);
    dec.logical_type = .{ .DECIMAL = .{ .scale = 2, .precision = 18 } };
    c = try fixtures.StatsColumn.init(a, dec, .{ .min_value = &lo, .max_value = &hi });
    try testing.expect(rowGroupBest(&c.rg, &c.fm, asc) == null);
    var dlo: [8]u8 = undefined;
    std.mem.writeInt(u64, &dlo, @bitCast(@as(f64, -2.5)), .little);
    c = try fixtures.StatsColumn.init(a, fixtures.statsLeaf(.DOUBLE), .{ .min_value = &dlo, .max_value = &dlo });
    try testing.expectEqual(@as(f64, -2.5), rowGroupBest(&c.rg, &c.fm, asc).?.float);
    try testing.expect(rowGroupBest(&c.rg, &c.fm, desc) == null);
    std.mem.writeInt(u64, &dlo, @bitCast(std.math.nan(f64)), .little);
    c = try fixtures.StatsColumn.init(a, fixtures.statsLeaf(.DOUBLE), .{ .min_value = &dlo, .max_value = &dlo });
    try testing.expect(rowGroupBest(&c.rg, &c.fm, asc) == null);

    // Strings in bytewise order; a group of NULLs only is NULL at best; no statistics prove nothing.
    var sleaf = fixtures.statsLeaf(.BYTE_ARRAY);
    sleaf.logical_type = .{ .STRING = .{} };
    c = try fixtures.StatsColumn.init(a, sleaf, .{ .min_value = "apple", .max_value = "pear" });
    try testing.expectEqualStrings("pear", rowGroupBest(&c.rg, &c.fm, desc).?.str);
    c = try fixtures.StatsColumn.init(a, fixtures.statsLeaf(.INT64), .{ .null_count = 100 });
    try testing.expect(rowGroupBest(&c.rg, &c.fm, asc).? == .null);
    c = try fixtures.StatsColumn.init(a, fixtures.statsLeaf(.INT64), .{ .null_count = 3 });
    try testing.expect(rowGroupBest(&c.rg, &c.fm, asc) == null);

    // The worst key is the other end of the bounds, whatever the NULLs; a double's max proves nothing (NaN is last).
    const nulls: schema.Statistics = .{ .min_value = &lo, .max_value = &hi, .null_count = 5 };
    c = try fixtures.StatsColumn.init(a, fixtures.statsLeaf(.INT64), nulls);
    try testing.expectEqual(@as(i128, 40), rowGroupWorst(&c.rg, &c.fm, asc).?.int);
    try testing.expectEqual(@as(i128, -7), rowGroupWorst(&c.rg, &c.fm, desc).?.int);
    c = try fixtures.StatsColumn.init(a, fixtures.statsLeaf(.DOUBLE), .{ .min_value = &dlo, .max_value = &dlo });
    try testing.expect(rowGroupWorst(&c.rg, &c.fm, asc) == null);
}

test "TopRows.cutsOff passes over a row group only when its best first key sorts strictly after the last row kept" {
    const testing = std.testing;
    inline for (.{ false, true }) |descending| {
        const keys = [_]RowSortKey{.{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = descending, .unsigned = false }};
        var top: TopRows = undefined;
        top.keys = &keys;
        top.h = 2;
        top.heap = .empty;
        top.heap.context = &top;
        defer top.heap.deinit(testing.allocator);
        var c5 = [_]SortCell{.{ .int = 5 }};
        var c9 = [_]SortCell{.{ .int = 9 }};
        try top.heap.push(testing.allocator, .{ .cells = &c5, .pos = .{ .file = 0, .rg = 3 }, .row = 0 });
        // Not full yet: nothing is ruled out.
        try testing.expect(!top.cutsOff(.{ .int = 1000 }));
        try top.heap.push(testing.allocator, .{ .cells = &c9, .pos = .{ .file = 0, .rg = 1 }, .row = 1 });
        // The last row kept is 9 ascending, 5 descending. A tie is kept: the group's rows may sit earlier.
        const last: i128 = if (descending) 5 else 9;
        const worse: i128 = if (descending) 4 else 10;
        const better: i128 = if (descending) 6 else 8;
        try testing.expect(top.cutsOff(.{ .int = worse }));
        try testing.expect(!top.cutsOff(.{ .int = last }));
        try testing.expect(!top.cutsOff(.{ .int = better }));
        // NULL sorts last either way.
        try testing.expect(top.cutsOff(.null));
    }
    // Once the last row kept is NULL, no group sorts strictly after it.
    const keys = [_]RowSortKey{.{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = false, .unsigned = false }};
    var top: TopRows = undefined;
    top.keys = &keys;
    top.h = 1;
    top.heap = .empty;
    top.heap.context = &top;
    defer top.heap.deinit(testing.allocator);
    var cn = [_]SortCell{.null};
    try top.heap.push(testing.allocator, .{ .cells = &cn, .pos = .{ .file = 0, .rg = 0 }, .row = 0 });
    try testing.expect(!top.cutsOff(.null));
    try testing.expect(!top.cutsOff(.{ .int = 1 }));
}

test "RankedRG.sooner reads unbounded row groups first in input order, then the most promising, NULL last" {
    const testing = std.testing;
    inline for (.{ false, true }) |descending| {
        const key: RowSortKey = .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = descending, .unsigned = false };
        var rgs = [_]RankedRG{
            .{ .file = 0, .rg = 0, .best = .{ .int = 3 } },
            .{ .file = 0, .rg = 1, .best = null },
            .{ .file = 0, .rg = 2, .best = .null },
            .{ .file = 1, .rg = 0, .best = .{ .int = 7 } },
            .{ .file = 1, .rg = 1, .best = null },
            .{ .file = 1, .rg = 2, .best = .{ .int = 3 } },
        };
        std.mem.sort(RankedRG, &rgs, key, RankedRG.sooner);
        const want: [6][2]u32 = if (descending)
            .{ .{ 0, 1 }, .{ 1, 1 }, .{ 1, 0 }, .{ 0, 0 }, .{ 1, 2 }, .{ 0, 2 } }
        else
            .{ .{ 0, 1 }, .{ 1, 1 }, .{ 0, 0 }, .{ 1, 2 }, .{ 1, 0 }, .{ 0, 2 } };
        for (rgs, want) |r, w| {
            try testing.expectEqual(w[0], r.file);
            try testing.expectEqual(w[1], r.rg);
        }
    }
}

test "allPassthrough keeps a computed output or key off the bound-first Top-N" {
    const testing = std.testing;
    const bare = [_]consumer.OutputCol{ .{ .passthrough = .{ .ci = 0 } }, .{ .passthrough = .{ .ci = 3 } } };
    const key: RowSortKey = .{ .spec = .{ .passthrough = .{ .ci = 1 } }, .descending = false, .unsigned = false };
    try testing.expect(allPassthrough(&bare, &.{key}));
    const computed: consumer.OutputCol = .{ .computed = .{ .expr = undefined, .alias = "z" } };
    try testing.expect(!allPassthrough(&.{ bare[0], computed }, &.{key}));
    try testing.expect(!allPassthrough(&bare, &.{ key, .{ .spec = computed, .descending = true, .unsigned = false } }));
}

test "the serial Top-N keeps one key copy per kept row when every row evicts the last, within its budget" {
    // 100000 descending values in one row group: under ORDER BY k LIMIT 1 each row improves on the one kept. Its key
    // was copied anew per row on memory the budget did not see (a 4M-row file held 150 MiB at 64M, or was killed).
    const path_in = "ci/fixtures/parquet/topn_descending.parquet";
    const gpa = std.testing.allocator;
    const bytes = metadata.readFileSlice(path_in, gpa) catch |err| {
        if (err == error.FileNotFound) return error.SkipZigTest;
        return err;
    };
    defer gpa.free(bytes);
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const meta = try metadata.open(arena_state.allocator(), bytes);
    const specs = [_]consumer.OutputCol{.{ .passthrough = .{ .ci = 0 } }};
    const keys = [_]RowSortKey{.{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = false, .unsigned = false }};
    var top: TopRows = try .init(gpa, &meta, &specs, &keys, 1, 64 << 20);
    defer top.deinit();
    var timings: consumer.Timings = .{};
    try top.offer(&meta.row_groups.items[0], &meta, .{ .bytes = bytes, .byte_origin = 0 }, null, &.{true}, .{
        .file = 0,
        .rg = 0,
    }, &timings, .{});
    try std.testing.expectEqual(@as(usize, 1), top.heap.count());
    try std.testing.expectEqual(SortCell{ .int = 0 }, top.heap.peek().?.cells[0]);
    // One kept row's keys and output, not a copy per row (3.2 MB); and every byte of it on the live account.
    try std.testing.expect(top.store_arena.queryCapacity() < 64 << 10);
    try std.testing.expect(top.mem.ledger.used.load(.monotonic) >= top.store_arena.queryCapacity());
    try std.testing.expect(top.mem.ledger.used.load(.monotonic) < 256 << 10);
    // Past the account, the row group's decode refuses cleanly before it is allocated.
    var tight: TopRows = try .init(gpa, &meta, &specs, &keys, 1, 0);
    defer tight.deinit();
    const src: consumer.RGSrc = .{ .bytes = bytes, .byte_origin = 0 };
    const refused = tight.offer(&meta.row_groups.items[0], &meta, src, null, &.{true}, .{ .file = 0, .rg = 0 }, &timings, .{});
    if (refused) |_| {} else |e| try std.testing.expectEqual(error.ExceededMemoryBudget, e);
}

test "an evicted key's string block is reused up to its size, not its last key's length" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var cap: usize = 0;
    var cell = try TopRows.reuseCell(a, .null, &cap, .{ .str = "a long first key" });
    const block = cell.str.ptr;
    try std.testing.expectEqual(@as(usize, 16), cap);
    // Shorter, then long again: both into the first block, which keeps its size.
    cell = try TopRows.reuseCell(a, cell, &cap, .{ .str = "short" });
    try std.testing.expectEqual(block, cell.str.ptr);
    cell = try TopRows.reuseCell(a, cell, &cap, .{ .str = "sixteen bytes ok" });
    try std.testing.expectEqual(block, cell.str.ptr);
    try std.testing.expectEqualStrings("sixteen bytes ok", cell.str);
    // Longer than the block: copied anew, its size the new key's.
    cell = try TopRows.reuseCell(a, cell, &cap, .{ .str = "a key longer than the block" });
    try std.testing.expect(cell.str.ptr != block);
    try std.testing.expectEqual(@as(usize, 27), cap);
}

/// The most rows the parallel plain-row Top-N keeps (OFFSET + LIMIT); past it, or without a LIMIT, `TopRows` runs.
/// Every worker holds a heap of that many keys, so it bounds the heaps as well as the gather.
pub const max_gather_rows: usize = 1 << 16;

/// Bytes the parallel plain-row Top-N may hold at once: its heaps and their key copies, the merge, and the winners'
/// gathered columns. Each is reserved before it is allocated and given back when freed, so a refusal comes before the
/// memory does; it sends the query to `TopRows`, which answers the same. Row group decoding is not counted here, as it
/// is not for `TopRows`.
const Reservation = struct {
    /// What the heaps, the gather and the workers' decode regions (`RankWorker.decode`) hold together.
    ledger: core_memory.SharedBudget,

    fn take(self: *Reservation, n: usize) error{ExceededMemoryBudget}!void {
        _ = self.ledger.drawExact(n) orelse return error.ExceededMemoryBudget;
    }

    fn give(self: *Reservation, n: usize) void {
        self.ledger.release(n);
    }
};

/// Exact blocks on `gpa`, each reserved before it is allocated: no arena, whose next block grows with the last, so
/// what is held is what was reserved. One thread's at a time.
const ReservedMem = struct {
    gpa: std.mem.Allocator,
    res: *Reservation,
    blocks: std.ArrayList([]align(16) u8) = .empty,

    fn alloc(m: *ReservedMem, comptime T: type, n: usize) ![]T {
        comptime std.debug.assert(@alignOf(T) <= 16);
        const size = std.math.mul(usize, n, @sizeOf(T)) catch return error.ExceededMemoryBudget;
        try m.res.take(size);
        errdefer m.res.give(size);
        try m.blocks.ensureUnusedCapacity(m.gpa, 1);
        const b = try m.gpa.alignedAlloc(u8, .@"16", size);
        m.blocks.appendAssumeCapacity(b);
        return @alignCast(std.mem.bytesAsSlice(T, b));
    }

    fn deinit(m: *ReservedMem) void {
        for (m.blocks.items) |b| {
            m.res.give(b.len);
            m.gpa.free(b);
        }
        m.blocks.deinit(m.gpa);
    }
};

/// The plain-row ordering over inputs whose bytes are all in, in two passes. Workers rank row groups by their filter
/// and key columns alone, each keeping its best `h` (keys, physical row position): a row outside a worker's best h
/// has h rows ahead of it overall, so the heaps together hold the answer. They share the best cutoff any full heap has
/// reached, and pass over a row group or row whose first key sorts strictly after it; a stale cutoff is only weaker.
/// Once the heaps merge to the final h rows, the output columns are read for those rows alone (`GatherTask`).
const RankShared = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    inputs: []const scan.Input,
    metas: []const schema.FileMetaData,
    filter: ?filter_ast.Filter,
    fetch: []const bool,
    keys: []const RowSortKey,
    key_specs: []const consumer.OutputCol,
    h: usize,
    offset: usize = 0,
    prune: bool,
    /// The first key is a bare string column (`dictionaryBest`), and whether the filter reads that column alone.
    dict_key: ?DictKey,
    options: consumer.DecodeOptions,
    profiler: ?*profile.Profiler,
    cursor: work_cursor.AtomicWorkCursor(RankedRG),
    res: *Reservation,
    run_bound: ?[]const BoundKey = null,
    fixed_cols: []const FixedColMeta = &.{},
    fixed_width: usize = 0,
    radix_mode: ?RadixMode = null,
    rg_file_base: []const usize = &.{},
    rg_to_item: []const u32 = &.{},
    /// The run route only: per item, whether its key columns were read and a row survived the filter. Each is written
    /// by the one worker that took the item and read after the join: what the output pass must cover (`needsReading`).
    touched: []bool = &.{},
    /// A worker failed: the others stop taking row groups.
    failed: std.atomic.Value(bool) = .init(false),
    /// Bumped with every new cutoff, so a worker copies it only when it changed.
    cut_version: std.atomic.Value(u64) = .init(0),
    cut_mutex: std.Io.Mutex = .init,
    /// The first key of some full heap's last row, its string on `gpa`. Guarded by `cut_mutex`.
    cut: ?SortCell = null,
    /// The last item whose rows made up `cut`: every one of them sits in an item at or before it. Guarded by `cut_mutex`.
    cut_src: usize = 0,

    fn deinit(self: *RankShared) void {
        if (self.cut) |c| if (c == .str) {
            self.res.give(c.str.len);
            self.gpa.free(c.str);
        };
    }

    fn itemIndexOf(self: *const RankShared, pos: RowPos) usize {
        if (self.rg_to_item.len > 0 and pos.file < self.rg_file_base.len) {
            const idx = self.rg_file_base[pos.file] + pos.rg;
            if (idx < self.rg_to_item.len) {
                const it = self.rg_to_item[idx];
                if (it != std.math.maxInt(u32)) return it;
            }
        }
        for (self.cursor.items, 0..) |it, i| {
            if (it.file == pos.file and it.rg == pos.rg) return i;
        }
        unreachable;
    }
};

const RadixMode = enum { k64, k128, k192 };

const FixedColMeta = struct {
    kind: KeyKind,
    nullable: bool,
    descending: bool,
    nulls_first: bool,
    unsigned: bool,
    width: usize,
};

fn fixedValueWidth(kind: KeyKind) usize {
    return switch (kind) {
        .boolean => 1,
        .i32, .u32 => 4,
        .i128 => 16,
        .i64, .u64, .float => 8,
        .string => unreachable,
    };
}

fn encodeFixedKeyAt(
    cols_meta: []const FixedColMeta,
    cols: []const consumer.OutputAggregator.ColumnBuf,
    row: usize,
    dst: *[24]u8,
) void {
    var at: usize = 0;
    for (cols_meta, cols) |fc, buf| {
        const vw = fixedValueWidth(fc.kind);
        const is_null = switch (buf) {
            inline else => |tb| tb.def_levels.items.len > 0 and tb.def_levels.items[row] < tb.max_def,
        };
        if (row_radix_sort.encodeNullCell(dst, &at, fc.nullable, is_null, fc.nulls_first, vw)) continue;
        const out = dst[at..];
        switch (buf) {
            .boolean => |tb| out[0] = @intFromBool(tb.values.items[row]) ^ row_radix_sort.descMask(fc.descending),
            .i32 => |tb| row_radix_sort.encodeOrdered(i32, tb.values.items[row], fc.unsigned, fc.descending, out),
            .i64 => |tb| row_radix_sort.encodeOrdered(i64, tb.values.items[row], fc.unsigned, fc.descending, out),
            .i128 => |tb| row_radix_sort.encodeOrdered(i128, tb.values.items[row], false, fc.descending, out),
            .f32 => |tb| row_radix_sort.encodeOrdered(f64, @as(f64, tb.values.items[row]), false, fc.descending, out),
            .f64 => |tb| row_radix_sort.encodeOrdered(f64, tb.values.items[row], false, fc.descending, out),
            .string => unreachable,
        }
        at += vw;
    }
}

fn encodeCutCellPrefix(fc: FixedColMeta, cell: SortCell, dst: *[24]u8) void {
    const written = row_radix_sort.encodeFixedWidth(fc.kind, cell, fc.nullable, fc.descending, fc.nulls_first, dst) catch unreachable;
    std.debug.assert(written == fc.width);
}

fn decodeCutCellFromPrefix(fc: FixedColMeta, key_bytes: []const u8) SortCell {
    return row_radix_sort.decodeFixedWidth(fc.kind, fc.nullable, fc.descending, fc.nulls_first, key_bytes);
}

fn RadixWorkerList(comptime E: type) type {
    return struct {
        charged: core_memory.Charged,
        entries: std.ArrayList(E) = .empty,
        keep: usize,
        has_thresh: bool = false,
        thresh: E = undefined,

        fn deinit(self: *@This()) void {
            self.entries.deinit(self.charged.allocator());
            self.entries = .empty;
        }

        fn trimToKeep(self: *@This()) void {
            if (self.entries.items.len <= self.keep) {
                if (self.entries.items.len == self.keep and self.keep > 0 and !self.has_thresh) {
                    var worst = self.entries.items[0];
                    for (self.entries.items[1..]) |e| {
                        if (E.less({}, worst, e)) worst = e;
                    }
                    self.thresh = worst;
                    self.has_thresh = true;
                }
                return;
            }
            if (self.keep == 0) {
                self.entries.items.len = 0;
                return;
            }
            self.thresh = row_radix_sort.nthElementMsd(E, self.entries.items, self.keep - 1);
            self.entries.items.len = self.keep;
            self.has_thresh = true;
        }
    };
}

const RadixWorker = union(RadixMode) {
    k64: RadixWorkerList(row_radix_sort.Key64Pos64),
    k128: RadixWorkerList(row_radix_sort.Key128Pos64),
    k192: RadixWorkerList(row_radix_sort.Key192Pos64),

    fn init(mode: RadixMode, gpa: std.mem.Allocator, budget: *core_memory.SharedBudget, keep: usize) RadixWorker {
        const ch: core_memory.Charged = .{ .child = gpa, .budget = budget };
        return switch (mode) {
            .k64 => .{ .k64 = .{ .charged = ch, .keep = keep } },
            .k128 => .{ .k128 = .{ .charged = ch, .keep = keep } },
            .k192 => .{ .k192 = .{ .charged = ch, .keep = keep } },
        };
    }

    fn deinit(self: *RadixWorker) void {
        switch (self.*) {
            inline else => |*x| x.deinit(),
        }
    }

    fn cutKey0(self: *RadixWorker, fc0: FixedColMeta) ?SortCell {
        return switch (self.*) {
            inline else => |*x| blk: {
                if (x.keep == 0 or x.entries.items.len < x.keep) break :blk null;
                x.trimToKeep();
                var raw: [24]u8 = @splat(0);
                for (0..fc0.width) |bi| raw[bi] = x.thresh.keyByte(bi);
                break :blk decodeCutCellFromPrefix(fc0, raw[0..fc0.width]);
            },
        };
    }
};

const DictKey = struct { ci: usize, filtered: bool };

const RankEntry = struct {
    cells: []SortCell,
    /// `ord` is the row's physical place in its row group, before the filter.
    pos: RowPos,
    /// `cells` and their strings: one block on `gpa`, reserved, freed when the entry leaves the heap.
    block: []align(@alignOf(SortCell)) u8,

    fn later(keys: []const RowSortKey, a: RankEntry, b: RankEntry) std.math.Order {
        if (TopRows.before(keys, b.cells, b.pos, a.cells, a.pos)) return .lt;
        if (TopRows.before(keys, a.cells, a.pos, b.cells, b.pos)) return .gt;
        return .eq;
    }

    fn lessThan(keys: []const RowSortKey, a: RankEntry, b: RankEntry) bool {
        return TopRows.before(keys, a.cells, a.pos, b.cells, b.pos);
    }
};

fn boundKind(col: consumer.OutputAggregator.ColumnBuf, unsigned: bool) KeyKind {
    return switch (col) {
        .boolean => .boolean,
        .i32 => if (unsigned) .u32 else .i32,
        .i64 => if (unsigned) .u64 else .i64,
        .i128 => .i128,
        .f32, .f64 => .float,
        .string => .string,
    };
}

const RankWorker = struct {
    shared: *RankShared,
    index: usize,
    /// Its capacity, `h`, reserved and allocated up front: a push never grows it.
    heap: std.PriorityQueue(RankEntry, []const RowSortKey, RankEntry.later),
    normalized: ?row_run.Run = null,
    radix: ?RadixWorker = null,
    /// This worker's copy of the shared cutoff, as of `cut_seen`; its string on `cut_buf`, its source item `cut_src`.
    cut: ?SortCell = null,
    cut_buf: std.ArrayList(u8) = .empty,
    cut_seen: u64 = 0,
    cut_src: usize = 0,
    /// The item being ranked.
    at: usize = 0,
    timings: consumer.Timings = .{},
    err: ?anyerror = null,
    /// Where `err` was raised when it is a decode error (`consumer.decodeFailure`).
    failure: ?consumer.DecodeSite = null,
    /// The item that failed, for a deterministic choice among failing workers.
    err_at: usize = std.math.maxInt(usize),
    /// Row groups whose rows this worker offered, for its profile span.
    ranked: usize = 0,
    /// What a row group decodes on, rewound for the next with its pages kept: on the general allocator, which maps
    /// every large block afresh (`core.memory.fixHeapThreshold`), each row group's decode was faulted in anew. Drawn
    /// from the reservation as its blocks reach new pages, and held while kept: a row group it cannot take fails the
    /// ranking (`ExceededMemoryBudget`), which then runs as `TopRows`.
    decode: huge_pages.Region,

    fn init(shared: *RankShared, index: usize) !RankWorker {
        if (shared.radix_mode) |rm| {
            var decode: huge_pages.Region = .init(shared.gpa, ENCODE_REGION_RESERVE);
            decode.budget = &shared.res.ledger;
            return .{
                .shared = shared,
                .index = index,
                .heap = .initContext(shared.keys),
                .radix = RadixWorker.init(rm, shared.gpa, &shared.res.ledger, shared.h),
                .decode = decode,
            };
        }
        if (shared.run_bound != null) {
            const id = std.math.cast(u16, index) orelse return error.SortDeclined;
            const hw = @import("../core/hw.zig");
            const cache = hw.l2BytesPerWorkerOrDefault();
            var decode: huge_pages.Region = .init(shared.gpa, ENCODE_REGION_RESERVE);
            decode.budget = &shared.res.ledger;
            return .{
                .shared = shared,
                .index = index,
                .heap = .initContext(shared.keys),
                .normalized = row_run.Run.init(shared.gpa, &shared.res.ledger, id, shared.h, cache),
                .decode = decode,
            };
        }
        const size = std.math.mul(usize, shared.h, @sizeOf(RankEntry)) catch return error.ExceededMemoryBudget;
        try shared.res.take(size);
        errdefer shared.res.give(size);
        var heap: std.PriorityQueue(RankEntry, []const RowSortKey, RankEntry.later) = .initContext(shared.keys);
        try heap.ensureTotalCapacityPrecise(shared.gpa, shared.h);
        var decode: huge_pages.Region = .init(shared.gpa, ENCODE_REGION_RESERVE);
        decode.budget = &shared.res.ledger;
        return .{ .shared = shared, .index = index, .heap = heap, .decode = decode };
    }

    fn deinit(w: *RankWorker) void {
        const s = w.shared;
        if (w.radix) |*rw| rw.deinit();
        if (w.normalized) |*local_run| local_run.deinit();
        for (w.heap.items) |e| w.free(e);
        s.res.give(w.heap.capacity() * @sizeOf(RankEntry));
        w.heap.deinit(s.gpa);
        s.res.give(w.cut_buf.capacity);
        w.cut_buf.deinit(s.gpa);
        w.decode.deinit();
    }

    fn run(w: *RankWorker) void {
        const s = w.shared;
        const prof = profile.threadOf(s.profiler, .scan);
        const span = profile.Span.begin(prof);
        w.timings.prof = prof;
        defer span.end(.scan_worker, profile.args(.{ w.index, w.ranked }));
        while (!s.failed.load(.monotonic)) {
            const item = s.cursor.next() orelse break;
            w.step(item) catch |e| {
                w.err = if (e == error.OutOfMemory and w.decode.refused) error.ExceededMemoryBudget else e;
                w.failure = consumer.decodeFailure();
                w.err_at = item - s.cursor.items.ptr;
                s.failed.store(true, .monotonic);
                break;
            };
        }
    }

    fn step(w: *RankWorker, item: *const RankedRG) !void {
        consumer.setDecodeFailure(null);
        const s = w.shared;
        const meta = &s.metas[item.file];
        const rg = &meta.row_groups.items[item.rg];
        if (s.prune) if (s.filter) |f| if (filter_prune.pruneRowGroup(rg, f, meta) == .skip) return;
        try w.refreshCut();
        w.at = item - s.cursor.items.ptr;
        if (w.normalized) |*local_run| local_run.item = w.at;
        // The serial heap passes over a row group on its statistics only against rows of row groups before it. A cut
        // made of rows from later ones, or from a worker that has not finished them, can rule out a row group that
        // heap reads, and so hide an error it would raise: the run route uses only a cut from items before this one.
        const earlier = s.run_bound == null or w.cut_src < w.at;
        if (earlier) if (item.best) |best| if (w.cut) |c| if (sortsAfter(s.keys[0], best, c)) return;
        if (s.dict_key != null) if (w.cut) |c| {
            defer w.decode.rewind();
            var dict_mem = std.heap.ArenaAllocator.init(w.decode.allocator());
            defer dict_mem.deinit();
            if (try w.dictionaryBest(dict_mem.allocator(), rg, meta, item.*)) |best| {
                if (sortsAfter(s.keys[0], best, c)) return;
            }
        };
        try w.rank(rg, meta, item.*);
        try w.publishCut();
    }

    /// Offer one row group's filtered rows to the heap, by their keys alone.
    fn rank(w: *RankWorker, rg: *const schema.RowGroup, meta: *const schema.FileMetaData, item: RankedRG) !void {
        const s = w.shared;
        if (try w.rankLengthStream(rg, meta, item)) return;
        defer w.decode.rewind();
        const da = w.decode.allocator();
        var rg_arena = std.heap.ArenaAllocator.init(da);
        defer rg_arena.deinit();
        const ra = rg_arena.allocator();
        var keyed = try consumer.initOutputAggregator(ra, meta, s.key_specs);
        const src: consumer.RGSrc = .{ .bytes = s.inputs[item.file].bytes, .byte_origin = 0 };
        var p: consumer.ProjectedRG = undefined;
        try p.init(&keyed, da, rg, meta, src, s.filter, s.fetch, s.key_specs, &w.timings, s.options);
        defer p.deinit();
        w.ranked += 1;
        w.timings.rows_scanned += @intCast(rg.num_rows);
        w.timings.rows_matched += p.surviving;
        if (p.surviving == 0) return;
        if (s.touched.len != 0) s.touched[w.at] = true;
        for (0..s.key_specs.len) |i| try p.projectColumn(&keyed, i, da, &w.timings);
        keyed.num_rows += p.surviving;

        if (w.radix) |*rw| {
            if (s.h == 0) return;
            var cut_buf: [24]u8 = @splat(0);
            const has_cut = w.cut != null;
            const cut_w0 = s.fixed_cols[0].width;
            if (has_cut) encodeCutCellPrefix(s.fixed_cols[0], w.cut.?, &cut_buf);
            var key_buf: [24]u8 = @splat(0);
            switch (rw.*) {
                inline else => |*list, tag| {
                    const E = @typeInfo(@TypeOf(list.entries.items)).pointer.child;
                    const alloc = list.charged.allocator();
                    // Pre-size when small to avoid geometric resizes on single-RG reads.
                    if (p.surviving <= list.keep) {
                        list.entries.ensureUnusedCapacity(alloc, p.surviving) catch return error.SortDeclined;
                    }
                    var row_at: usize = 0;
                    for (p.sel.mask, 0..) |word, wi| {
                        var bits = word;
                        while (bits != 0) : (bits &= bits - 1) {
                            const at = row_at;
                            row_at += 1;
                            encodeFixedKeyAt(s.fixed_cols, keyed.cols, at, &key_buf);
                            if (has_cut and std.mem.order(u8, key_buf[0..cut_w0], cut_buf[0..cut_w0]) == .gt) continue;
                            const pos: RowPos = .{ .file = item.file, .rg = item.rg, .ord = @intCast(wi * 64 + @ctz(bits)) };
                            const packed_pos = row_radix_sort.packPos(pos);
                            const entry: E = switch (tag) {
                                .k64 => row_radix_sort.Key64Pos64.initPos(key_buf[0..8].*, packed_pos),
                                .k128 => row_radix_sort.Key128Pos64.initPos(key_buf[0..16].*, packed_pos),
                                .k192 => row_radix_sort.Key192Pos64.initPos(key_buf[0..24].*, packed_pos),
                            };
                            if (list.has_thresh and !E.less({}, entry, list.thresh)) continue;
                            list.entries.append(alloc, entry) catch return error.SortDeclined;
                            if (list.entries.items.len >= list.keep *| 2) list.trimToKeep();
                        }
                    }
                },
            }
            return;
        }

        const scratch = try ra.alloc(SortCell, s.keys.len);
        var i: usize = 0;
        for (p.sel.mask, 0..) |word, wi| {
            var bits = word;
            while (bits != 0) : (bits &= bits - 1) {
                const at = i;
                i += 1;
                for (s.keys, keyed.cols, scratch) |k, buf, *cell| cell.* = sortCell(buf, at, k.unsigned);
                if (w.cut) |c| if (sortsAfter(s.keys[0], scratch[0], c)) continue;
                const pos: RowPos = .{ .file = item.file, .rg = item.rg, .ord = @intCast(wi * 64 + @ctz(bits)) };
                if (w.normalized) |*local_run| {
                    local_run.offerCells(s.run_bound.?, scratch, pos) catch return error.SortDeclined;
                    continue;
                }
                try w.offerHeap(scratch, pos);
            }
        }
    }

    fn offerHeap(w: *RankWorker, cells: []const SortCell, pos: RowPos) !void {
        const s = w.shared;
        const relation: std.math.Order = if (s.h != 0 and w.heap.count() == s.h and
            TopRows.before(s.keys, cells, pos, w.heap.peek().?.cells, w.heap.peek().?.pos)) .gt else .eq;
        switch (top_n.admission(s.h, w.heap.count(), relation)) {
            .skip => return,
            .replace => {
                const old = w.heap.pop().?;
                if (w.reuse(old, cells, pos)) return;
                w.free(old);
            },
            .append => {},
        }
        try w.admit(cells, pos);
    }

    fn tightenLen(cell: SortCell, nf: bool, min_len: *i64, skip_null: *bool) void {
        if (cell == .null and nf) min_len.* = std.math.maxInt(i64);
        if (cell == .int) {
            min_len.* = @max(min_len.*, @as(i64, @intCast(cell.int)));
            if (!nf) skip_null.* = true;
        }
    }

    /// Streaming top-K for `ORDER BY length(col) DESC [, col] LIMIT K` (and `strlen`), skipping
    /// values whose byte length is below the current cutoff before UTF-8 counting or string copies.
    fn rankLengthStream(w: *RankWorker, rg: *const schema.RowGroup, meta: *const schema.FileMetaData, item: RankedRG) !bool {
        const s = w.shared;
        if (s.filter != null or s.h == 0 or w.radix != null or w.normalized != null or
            s.keys.len == 0 or s.keys.len > 2 or !s.keys[0].descending or s.keys[0].spec != .computed) return false;
        const e = s.keys[0].spec.computed.expr;
        if (e != .call or (e.call.func != .length and e.call.func != .strlen) or e.call.args.len != 1 or
            e.call.args[0].* != .col_ref or e.call.args[0].col_ref.expr_type != .str) return false;
        const ci = e.call.args[0].col_ref.col_idx;
        if (s.keys.len == 2 and (s.keys[1].spec != .passthrough or s.keys[1].spec.passthrough.ci != ci)) return false;
        const cm = if (ci < rg.columns.items.len) rg.columns.items[ci].meta_data orelse return false else return false;
        const levels = meta.storedLevels(cm.path_in_schema.items);
        if (cm.type != .BYTE_ARRAY or cm.num_values != rg.num_rows or levels.max_rep != 0 or
            meta.widened(cm.path_in_schema.items) != null) return false;
        for (cm.encodings.items) |enc| switch (enc) {
            .PLAIN, .PLAIN_DICTIONARY, .RLE_DICTIONARY, .RLE, .BIT_PACKED => {},
            else => return false,
        };
        const start: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
        const clen: usize = @intCast(cm.total_compressed_size);
        if (start + clen > s.inputs[item.file].bytes.len) return error.MissingChunkBytes;
        const is_char = e.call.func == .length;
        const nf = s.keys[0].nulls_first;
        defer w.decode.rewind();
        const da = w.decode.allocator();
        var page_arena = std.heap.ArenaAllocator.init(da);
        defer page_arena.deinit();
        var scratch: column_mod.DecodeScratch = .init(s.gpa);
        defer scratch.deinit();
        var reader = column_mod.ColumnChunkReader([]const u8).initWithOptions(
            s.inputs[item.file].bytes[start..][0..clen], cm.codec, levels, page_arena.allocator(), column_mod.chunkOptions(s.options, meta, cm), &scratch,
        );
        reader.recycleDataPages();
        reader.dictionary_arena = da;
        reader.pages.dictionary_arena = da;
        reader.value_budget = @intCast(cm.num_values);
        var cut_min: i64 = -1;
        var skip_null = false;
        if (w.cut) |c| tightenLen(c, nf, &cut_min, &skip_null);
        if (w.heap.count() == s.h) tightenLen(w.heap.peek().?.cells[0], nf, &cut_min, &skip_null);
        var dict_max: i64 = -1;
        var row_ord: u32 = 0;
        const t0 = nowMonoNs();
        while (true) {
            _ = page_arena.reset(.retain_capacity);
            if (!try reader.nextPage()) break;
            const rows = reader.current_page_num_values;
            if (rows == 0) continue;
            var rem_present: usize = rows;
            const defs: ?[]u32 = if (levels.max_def == 0 or reader.current_def_all_present) null else blk: {
                const d = try page_arena.allocator().alloc(u32, rows);
                try reader.readDefLevels(d);
                rem_present = 0;
                for (d) |v| rem_present += @intFromBool(v == levels.max_def);
                break :blk d;
            };
            const is_plain = reader.active == .plain;
            if (!is_plain) {
                if (reader.active != .rle_dict) return error.UnexpectedPage;
                if (dict_max < 0) {
                    dict_max = 0;
                    for (reader.active.rle_dict.dictionary) |v| dict_max = @max(dict_max, @as(i64, @intCast(v.len)));
                }
            }
            if ((if (is_plain) cut_min == std.math.maxInt(i64) else dict_max < cut_min) and (defs == null or skip_null)) {
                row_ord += @intCast(rows);
                continue;
            }
            var slice_buf: [256][]const u8 = undefined;
            var bp: usize = 0;
            var bl: usize = 0;
            for (0..rows) |r| {
                const rp: RowPos = .{ .file = item.file, .rg = item.rg, .ord = row_ord };
                row_ord += 1;
                if (defs) |d| if (d[r] < levels.max_def) {
                    if (!skip_null) try w.offerLength(null, "", rp, &cut_min, &skip_null);
                    continue;
                };
                if (bp == bl) {
                    const want = slice_buf[0..@min(rem_present, slice_buf.len)];
                    bl = (if (is_plain) reader.active.plain.decode(want) else reader.active.rle_dict.decode(want)) catch return error.UnexpectedPage;
                    bp = 0;
                    if (bl == 0) return error.UnexpectedPage;
                    rem_present -= bl;
                }
                const slice = slice_buf[bp];
                bp += 1;
                if (@as(i64, @intCast(slice.len)) < cut_min) continue;
                const val: i64 = @intCast(if (is_char) expr_eval.charCount(slice) else slice.len);
                if (val < cut_min) continue;
                try w.offerLength(val, slice, rp, &cut_min, &skip_null);
            }
        }
        if (row_ord != rg.num_rows) return error.UnexpectedPage;
        w.timings.decode_ns += @intCast(nowMonoNs() - t0);
        w.timings.paths.mark(.length_top_k);
        w.ranked += 1;
        w.timings.rows_scanned += @intCast(rg.num_rows);
        w.timings.rows_matched += @intCast(rg.num_rows);
        if (s.touched.len != 0) s.touched[w.at] = true;
        return true;
    }

    fn offerLength(w: *RankWorker, val_opt: ?i64, slice: []const u8, pos: RowPos, min_len: *i64, skip_null: *bool) !void {
        var cells: [2]SortCell = if (val_opt) |v| .{ .{ .int = v }, .{ .str = slice } } else .{ .null, .null };
        try w.offerHeap(cells[0..w.shared.keys.len], pos);
        if (w.heap.count() == w.shared.h) tightenLen(w.heap.peek().?.cells[0], w.shared.keys[0].nulls_first, min_len, skip_null);
    }

    /// Push a row into the heap (which has room), its cells and strings copied into one reserved block.
    fn admit(w: *RankWorker, cells_in: []const SortCell, pos: RowPos) !void {
        const s = w.shared;
        const head = cells_in.len * @sizeOf(SortCell);
        var size = head;
        for (cells_in) |c| if (c == .str) {
            size += c.str.len;
        };
        try s.res.take(size);
        errdefer s.res.give(size);
        const block = try s.gpa.alignedAlloc(u8, .of(SortCell), size);
        const cells: []SortCell = @alignCast(std.mem.bytesAsSlice(SortCell, block[0..head]));
        var tail = block[head..];
        for (cells_in, cells) |c, *d| {
            d.* = c;
            if (c == .str) {
                @memcpy(tail[0..c.str.len], c.str);
                d.* = .{ .str = tail[0..c.str.len] };
                tail = tail[c.str.len..];
            }
        }
        std.debug.assert(w.heap.count() < w.heap.capacity());
        w.heap.push(s.gpa, .{ .cells = cells, .pos = pos, .block = block }) catch unreachable;
    }

    /// Reuse an evicted heap block in place when it has the exact byte size needed (always true for fixed-width
    /// keys), avoiding per-row allocator and shared-budget churn on reverse-ordered inputs.
    fn reuse(w: *RankWorker, old: RankEntry, cells_in: []const SortCell, pos: RowPos) bool {
        const head = cells_in.len * @sizeOf(SortCell);
        var size = head;
        for (cells_in) |c| if (c == .str) {
            size += c.str.len;
        };
        if (size != old.block.len) return false;
        const cells: []SortCell = @alignCast(std.mem.bytesAsSlice(SortCell, old.block[0..head]));
        var tail = old.block[head..];
        for (cells_in, cells) |c, *d| {
            d.* = c;
            if (c == .str) {
                @memcpy(tail[0..c.str.len], c.str);
                d.* = .{ .str = tail[0..c.str.len] };
                tail = tail[c.str.len..];
            }
        }
        std.debug.assert(w.heap.count() < w.heap.capacity());
        w.heap.push(w.shared.gpa, .{ .cells = cells, .pos = pos, .block = old.block }) catch unreachable;
        return true;
    }

    fn free(w: *RankWorker, e: RankEntry) void {
        w.shared.res.give(e.block.len);
        w.shared.gpa.free(e.block);
    }

    /// The best first key any row of a row group can have, from its string key chunk's dictionary: the smallest entry
    /// ascending, the largest descending, among those the filter keeps when it reads that column alone. NULL when no
    /// entry qualifies (the group's rows then have a NULL key or none qualifies). A safe bound whether or not a row
    /// uses the entry; null when the chunk is not dictionary-encoded throughout, so a value may not be an entry.
    fn dictionaryBest(
        w: *RankWorker,
        ra: std.mem.Allocator,
        rg: *const schema.RowGroup,
        meta: *const schema.FileMetaData,
        item: RankedRG,
    ) !?SortCell {
        const s = w.shared;
        const dk = s.dict_key.?;
        const src: consumer.RGSrc = .{ .bytes = s.inputs[item.file].bytes, .byte_origin = 0 };
        const dict = (try consumer.chunkDictionary(ra, rg, meta, src, dk.ci)) orelse return null;
        var kept: ?filter_selection.SelectionVector = null;
        if (dk.filtered) if (s.filter) |f| {
            const cols = [_]filter_eval.Batch.Column{.{ .string = .{ .values = dict } }};
            const lookup = try ra.alloc(?usize, meta.schema.items.len);
            @memset(lookup, null);
            lookup[dk.ci] = 0;
            var sel = try filter_selection.SelectionVector.init(ra, dict.len);
            try filter_eval.evaluate(f, &.{ .cols = &cols, .num_rows = dict.len }, &sel, lookup, ra);
            kept = sel;
        };
        var best: ?[]const u8 = null;
        const want: std.math.Order = if (s.keys[0].descending) .gt else .lt;
        for (dict, 0..) |v, k| {
            if (kept) |sel| if (!sel.isActive(k)) continue;
            if (best == null or std.mem.order(u8, v, best.?) == want) best = v;
        }
        return if (best) |b| .{ .str = b } else .null;
    }

    /// Copy the shared cutoff when it changed since this worker last looked.
    fn refreshCut(w: *RankWorker) !void {
        const s = w.shared;
        if (s.cut_version.load(.acquire) == w.cut_seen) return;
        s.cut_mutex.lockUncancelable(s.io);
        defer s.cut_mutex.unlock(s.io);
        const c = s.cut orelse return;
        if (c == .str and c.str.len > w.cut_buf.capacity) {
            const grow = c.str.len - w.cut_buf.capacity;
            try s.res.take(grow);
            w.cut_buf.ensureTotalCapacityPrecise(s.gpa, c.str.len) catch |e| {
                s.res.give(grow);
                return e;
            };
        }
        w.cut_buf.clearRetainingCapacity();
        w.cut = if (c == .str) .{ .str = blk: {
            w.cut_buf.appendSliceAssumeCapacity(c.str);
            break :blk w.cut_buf.items;
        } } else c;
        w.cut_src = s.cut_src;
        w.cut_seen = s.cut_version.load(.monotonic);
    }

    /// Share this worker's cutoff when its heap is full and its last row's first key beats the shared one. Its rows
    /// come from this worker's items so far, none after the one just ranked.
    fn publishCut(w: *RankWorker) !void {
        const s = w.shared;
        const mine = if (w.radix) |*rw|
            (rw.cutKey0(s.fixed_cols[0]) orelse return)
        else if (w.normalized) |*local_run|
            (local_run.cutoff(s.run_bound.?[0]) catch return error.SortDeclined) orelse return
        else blk: {
            if (w.heap.count() < s.h) return;
            break :blk w.heap.peek().?.cells[0];
        };
        if (w.cut) |c| if (!sortsAfter(s.keys[0], c, mine)) return;
        s.cut_mutex.lockUncancelable(s.io);
        defer s.cut_mutex.unlock(s.io);
        if (s.cut) |c| if (!sortsAfter(s.keys[0], c, mine)) return;
        const owned: SortCell = if (mine == .str) blk: {
            try s.res.take(mine.str.len);
            break :blk .{ .str = s.gpa.dupe(u8, mine.str) catch |e| {
                s.res.give(mine.str.len);
                return e;
            } };
        } else mine;
        if (s.cut) |c| if (c == .str) {
            s.res.give(c.str.len);
            s.gpa.free(c.str);
        };
        s.cut = owned;
        s.cut_src = w.at;
        _ = s.cut_version.fetchAdd(1, .release);
    }
};

test "a Top-N worker's decode is drawn from the reservation before it is allocated, and refused past it" {
    var reservation: Reservation = .{ .ledger = .{ .limit = 4 << 20 } };
    var shared: RankShared = undefined;
    shared.gpa = std.testing.allocator;
    shared.res = &reservation;
    shared.h = 1;
    shared.keys = &.{};
    shared.run_bound = null;
    shared.radix_mode = null;
    var worker = try RankWorker.init(&shared, 0);
    defer worker.deinit();
    if (worker.decode.buf.len == 0) return error.SkipZigTest;
    const before = reservation.ledger.used.load(.monotonic);
    // Past the reservation: refused before anything is allocated, as the ranking's own refusal.
    try std.testing.expectError(error.OutOfMemory, worker.decode.allocator().alloc(u8, 8 << 20));
    try std.testing.expect(worker.decode.refused);
    try std.testing.expectEqual(before, reservation.ledger.used.load(.monotonic));
    worker.decode.refused = false;
    // Within it: held, a huge page at a time, as long as the worker keeps it.
    const bytes = try worker.decode.allocator().alloc(u8, 1 << 20);
    @memset(bytes, 1);
    try std.testing.expect(reservation.ledger.used.load(.monotonic) >= before + bytes.len);
}

/// The winners of one row group, by their physical rows, ascending.
const GatherGroup = struct {
    file: u32,
    rg: u32,
    rows: []const u32,
};

/// One output column of one row group holding winners: its winners' values, read a run of rows at a time with the
/// pages between them passed over (`consumer.SliceReader.skip`). Its buffers are sized once, for its rows, and every
/// byte is reserved first.
const GatherTask = struct {
    inputs: []const scan.Input,
    metas: []const schema.FileMetaData,
    group: *const GatherGroup,
    spec: consumer.OutputCol,
    options: consumer.DecodeOptions,
    /// In the output column's lane; a string's values point into `bytes` once `read` returns.
    buf: consumer.OutputAggregator.ColumnBuf,
    mem: ReservedMem,
    bytes: std.ArrayList(u8) = .empty,
    err: ?anyerror = null,
    /// Where `err` was raised when it is a decode error (`consumer.decodeFailure`).
    failure: ?consumer.DecodeSite = null,
    /// The run route's read (`readWhole`): the chunk decoded whole by the serial heap's own function, the winners' values
    /// taken from it. Otherwise a page without a winner is passed over by its header and a fault in it goes unseen.
    whole: bool = false,

    fn deinit(t: *GatherTask) void {
        t.mem.res.give(t.bytes.capacity);
        t.bytes.deinit(t.mem.gpa);
        t.mem.deinit();
    }

    /// Back to before `run`, everything it held given back: for a task the reservation refused beside the others,
    /// to run again alone.
    fn reset(t: *GatherTask) void {
        t.deinit();
        t.bytes = .empty;
        t.mem = .{ .gpa = t.mem.gpa, .res = t.mem.res };
        t.buf = switch (t.buf) {
            inline else => |_, tag| @unionInit(consumer.OutputAggregator.ColumnBuf, @tagName(tag), .{}),
        };
        t.err = null;
    }

    fn run(t: *GatherTask) void {
        // The column's decode (its scratch, a page, a byte-array dictionary and a run of rows) draws from the
        // reservation before it is allocated, as the heaps and the gathered values do: runners decoding at once
        // held a page or a dictionary each past it. Refused, the gather fails, and the query ranks serially.
        var decode: core_memory.Charged = .{ .child = t.mem.gpa, .budget = &t.mem.res.ledger };
        (if (t.whole) t.readWhole(decode.allocator()) else t.read(decode.allocator())) catch |e| {
            t.err = decode.refusal(e);
            t.failure = consumer.decodeFailure();
        };
    }

    /// The winners' values of this chunk, read as the serial heap reads a row group it admits from: the whole chunk
    /// decoded by the function the heap decodes it with (`consumer.decodeOutputChunk`), so every value of it, a winner's
    /// or not, passes the same page checks and logical conversions, then the winners' rows taken by physical row. A
    /// group without winners is decoded and dropped.
    fn readWhole(t: *GatherTask, dg: std.mem.Allocator) !void {
        const ci = t.spec.passthrough.ci;
        const g = t.group;
        const n = g.rows.len;
        const meta = &t.metas[g.file];
        const rg = &meta.row_groups.items[g.rg];
        const src: consumer.RGSrc = .{ .bytes = t.inputs[g.file].bytes, .byte_origin = 0 };
        const cm = rg.columns.items[ci].meta_data orelse return error.ColumnMetaMissing;
        const max_def = meta.settledLevels(cm.path_in_schema.items).max_def;
        var late = std.heap.ArenaAllocator.init(dg);
        defer late.deinit();
        const col = try consumer.decodeOutputChunk(late.allocator(), rg, meta, src, ci, t.buf, t.options);
        switch (col) {
            inline else => |c, tag| {
                if (!std.mem.eql(u8, @tagName(std.meta.activeTag(t.buf)), @tagName(tag))) return error.TypeMismatch;
                const tb = &@field(t.buf, @tagName(tag));
                const T = @typeInfo(@TypeOf(tb.values.items)).pointer.child;
                for (g.rows) |ord| if (ord >= c.values.len) return error.ShortDecode;
                tb.values = .initBuffer(try t.mem.alloc(T, n));
                if (max_def > 0) tb.def_levels = .initBuffer(try t.mem.alloc(u32, n));
                if (T == []const u8) {
                    var bytes: usize = 0;
                    for (g.rows) |ord| bytes += c.values[ord].len;
                    try t.growBytes(bytes);
                    for (g.rows) |ord| {
                        t.bytes.appendSliceAssumeCapacity(c.values[ord]);
                        tb.values.appendAssumeCapacity(&.{});
                    }
                } else for (g.rows) |ord| tb.values.appendAssumeCapacity(c.values[ord]);
                if (max_def > 0) {
                    for (g.rows) |ord| tb.def_levels.appendAssumeCapacity(if (c.def_levels) |dl| dl[ord] else c.max_def);
                    tb.max_def = c.max_def;
                }
            },
        }
        // A string's values point into `bytes`, which does not move again.
        if (t.buf == .string) {
            var at: usize = 0;
            for (t.buf.string.values.items, g.rows) |*v, ord| {
                const len = col.string.values[ord].len;
                v.* = t.bytes.items[at..][0..len];
                at += len;
            }
        }
    }

    fn read(t: *GatherTask, dg: std.mem.Allocator) !void {
        const g = t.group;
        const n = g.rows.len;
        const meta = &t.metas[g.file];
        const rg = &meta.row_groups.items[g.rg];
        const src: consumer.RGSrc = .{ .bytes = t.inputs[g.file].bytes, .byte_origin = 0 };
        const max_def = outputMaxDef(meta, t.spec);
        // A string's byte offsets into `bytes`, one past each value.
        var ends: []usize = &.{};
        switch (t.buf) {
            inline else => |*tb| {
                const T = @typeInfo(@TypeOf(tb.values.items)).pointer.child;
                tb.values = .initBuffer(try t.mem.alloc(T, n));
                if (max_def > 0) tb.def_levels = .initBuffer(try t.mem.alloc(u32, n));
                if (T == []const u8) ends = try t.mem.alloc(usize, n);
            },
        }
        var setup = std.heap.ArenaAllocator.init(dg);
        defer setup.deinit();
        const da = setup.allocator();
        const num_leaves = rg.columns.items.len;
        var lookup: []?usize = &.{};
        var cis_buf: [1]usize = undefined;
        const cis: []const usize = switch (t.spec) {
            .passthrough => |pt| blk: {
                if (pt.ci >= num_leaves or rg.columns.items[pt.ci].meta_data == null) return error.ColumnMetaMissing;
                cis_buf[0] = pt.ci;
                break :blk &cis_buf;
            },
            .computed => |c| blk: {
                const used = try da.alloc(bool, num_leaves);
                @memset(used, false);
                plan_facts.markSet(used, c.expr, true);
                lookup = try da.alloc(?usize, @max(num_leaves, meta.schema.items.len));
                @memset(lookup, null);
                var count: usize = 0;
                for (used) |u| count += @intFromBool(u);
                const list = try da.alloc(usize, count);
                var k: usize = 0;
                for (used, 0..) |u, ci| if (u) {
                    if (rg.columns.items[ci].meta_data == null) return error.ColumnMetaMissing;
                    lookup[ci] = k;
                    list[k] = ci;
                    k += 1;
                };
                break :blk list;
            },
        };
        // A byte-array dictionary and its pages each draw their own inflated size (`SliceReader.chargePages`): on an
        // arena on `dg` a 60 MB page was charged as the 90 MB node holding it.
        var held = std.heap.ArenaAllocator.init(t.mem.gpa);
        defer held.deinit();
        const readers = try da.alloc(consumer.SliceReader, cis.len);
        var n_open: usize = 0;
        defer for (readers[0..n_open]) |*r| r.deinit();
        for (cis, readers) |ci, *r| {
            r.* = (try consumer.SliceReader.init(held.allocator(), dg, rg, meta, src, ci, t.options)) orelse
                return error.NestedRowOutputNotSupported;
            n_open += 1;
            r.chargePages(t.mem.gpa, &t.mem.res.ledger);
        }
        const batch_cols: []filter_eval.Batch.Column = if (t.spec == .computed)
            try da.alloc(filter_eval.Batch.Column, cis.len)
        else
            &.{};
        var at: usize = 0;
        var i: usize = 0;
        while (i < n) {
            var j = i + 1;
            while (j < n and g.rows[j] == g.rows[j - 1] + 1) j += 1;
            var slice = std.heap.ArenaAllocator.init(dg);
            defer slice.deinit();
            const sa = slice.allocator();
            const col = switch (t.spec) {
                .passthrough => |pt| blk: {
                    try readers[0].skip(sa, g.rows[i] - at);
                    const lane = try consumer.outputLane(t.buf, try readers[0].next(sa, j - i), sa);
                    break :blk try consumer.namedLevels(sa, pt, lane);
                },
                .computed => |c| blk: {
                    for (readers, batch_cols) |*r, *bc| {
                        try r.skip(sa, g.rows[i] - at);
                        bc.* = try r.next(sa, j - i);
                    }
                    const batch: filter_eval.Batch = .{ .cols = batch_cols, .num_rows = j - i };
                    break :blk try consumer.computedLane(sa, t.buf, try expr_eval.evalExpr(sa, &batch, lookup, c.expr));
                },
            };
            switch (col) {
                inline else => |c, tag| {
                    if (!std.mem.eql(u8, @tagName(std.meta.activeTag(t.buf)), @tagName(tag))) return error.TypeMismatch;
                    const tb = &@field(t.buf, @tagName(tag));
                    if (@TypeOf(c.values) == []const []const u8) {
                        var run_bytes: usize = 0;
                        for (c.values) |v| run_bytes += v.len;
                        try t.growBytes(run_bytes);
                        for (c.values, ends[i..j]) |v, *e| {
                            t.bytes.appendSliceAssumeCapacity(v);
                            e.* = t.bytes.items.len;
                        }
                        tb.values.items.len += c.values.len;
                    } else tb.values.appendSliceAssumeCapacity(c.values);
                    if (max_def > 0) {
                        if (c.def_levels) |dl| {
                            if (t.spec == .computed and c.max_def != max_def) {
                                for (dl) |d| tb.def_levels.appendAssumeCapacity(@intFromBool(d >= c.max_def));
                            } else tb.def_levels.appendSliceAssumeCapacity(dl);
                        } else tb.def_levels.appendNTimesAssumeCapacity(max_def, j - i);
                        tb.max_def = max_def;
                    }
                },
            }
            at = g.rows[j - 1] + 1;
            i = j;
        }
        if (t.buf == .string) for (t.buf.string.values.items, ends, 0..) |*v, end, k| {
            v.* = t.bytes.items[if (k == 0) 0 else ends[k - 1]..end];
        };
    }

    /// Room for `more` string bytes, the grown buffer reserved before it is allocated.
    fn growBytes(t: *GatherTask, more: usize) !void {
        const need = t.bytes.items.len + more;
        if (need <= t.bytes.capacity) return;
        const old = t.bytes.capacity;
        const cap = @max(need, old *| 2);
        // Both blocks while the bytes move.
        try t.mem.res.take(cap);
        t.bytes.ensureTotalCapacityPrecise(t.mem.gpa, cap) catch |e| {
            t.mem.res.give(cap);
            return e;
        };
        t.mem.res.give(old);
    }
};

const GatherRunner = struct {
    cursor: *work_cursor.AtomicWorkCursor(GatherTask),

    fn run(g: *GatherRunner) void {
        while (g.cursor.next()) |t| t.run();
    }
};

/// Run `ctxs` on threads of their own, or on this one when there is one context or no thread starts.
fn runAll(comptime Ctx: type, ctxs: []Ctx, comptime func: fn (*Ctx) void) void {
    if (ctxs.len > 1 and spawn_util.runTree(Ctx, ctxs, .{ .stack_size = scan.WORKER_STACK_SIZE }, func)) return;
    func(&ctxs[0]);
}

/// Leaf `ci` when the first sort key is a bare string column, whose dictionary bounds a row group's keys
/// (`RankWorker.dictionaryBest`): BYTE_ARRAY, not DECIMAL (whose lane is numeric), compared as raw bytes as its
/// `SortCell` is. `filtered` when the filter reads that column alone, so it can judge each dictionary entry.
fn dictionaryKey(meta: *const schema.FileMetaData, key: RowSortKey, filter: ?filter_ast.Filter) ?DictKey {
    // Under NULLS FIRST a row group's NULL keys sort before every entry its dictionary holds, so no entry bounds them.
    if (key.nulls_first) return null;
    const ci = switch (key.spec) {
        .passthrough => |pt| pt.ci,
        .computed => return null,
    };
    var walk: schema.LeafIterator = undefined;
    const leaf = meta.leafAt(ci, &walk) orelse return null;
    if (leaf.element.type != .BYTE_ARRAY or leaf.max_rep > 0 or decimal_mod.kindFromSchema(leaf.element) != null) return null;
    const f = filter orelse return .{ .ci = ci, .filtered = false };
    var buf: [64]usize = undefined;
    var fba = std.heap.FixedBufferAllocator.init(std.mem.sliceAsBytes(&buf));
    var cols: std.ArrayList(usize) = .empty;
    f.collectColumns(&cols, fba.allocator()) catch return .{ .ci = ci, .filtered = false };
    for (cols.items) |c| if (c != ci) return .{ .ci = ci, .filtered = false };
    return .{ .ci = ci, .filtered = true };
}

fn flatSpecSafe(meta: *const schema.FileMetaData, spec: consumer.OutputCol) bool {
    var walk: schema.LeafIterator = undefined;
    return switch (spec) {
        .passthrough => |pt| if (meta.leafAt(pt.ci, &walk)) |leaf| leaf.max_rep == 0 else true,
        .computed => |c| flatExprSafe(meta, c.expr),
    };
}

/// Whether the plain-row Top-N can rank in parallel and gather its winners (`RankShared`): a LIMIT keeping at most
/// `max_gather_rows`, keys and outputs that cannot fail on any row over flat leaves, and every input's bytes already
/// in: a gated input releases a row group's bytes once read, and the gather reads winners' groups again.
pub fn gatherEligible(
    env: std.process.Environ,
    inputs: []const scan.Input,
    meta: *const schema.FileMetaData,
    limit: ?usize,
    keep: usize,
    specs: []const consumer.OutputCol,
    keys: []const RowSortKey,
) bool {
    const l = limit orelse return false;
    if (l == 0 or keep > max_gather_rows) return false;
    if (envDisables(env, "ZPQ_TOPN_GATHER")) return false;
    for (inputs) |in| if (in.gate != null) return false;
    for (keys) |key| if (!flatSpecSafe(meta, key.spec)) return false;
    for (specs) |spec| if (!flatSpecSafe(meta, spec)) return false;
    return true;
}

pub fn runEligible(
    env: std.process.Environ,
    inputs: []const scan.Input,
    meta: *const schema.FileMetaData,
    specs: []const consumer.OutputCol,
    keys: []const RowSortKey,
) bool {
    if (envDisables(env, "ZPQ_TOPN_GATHER")) return false;
    if (!allPassthrough(specs, keys)) return false;
    for (inputs) |in| if (in.gate != null) return false;
    var walk: schema.LeafIterator = undefined;
    for (specs) |spec| {
        const leaf = meta.leafAt(spec.passthrough.ci, &walk) orelse continue;
        if (leaf.max_rep > 0) return false;
    }
    return true;
}

test "row gather rejects gated inputs and repeated outputs" {
    const t = std.testing;
    const Gate = struct {
        fn wait(_: *anyopaque, _: usize) anyerror!void {}
        fn done(_: *anyopaque, _: usize, _: usize) void {}
    };
    var elems = [_]schema.SchemaElement{
        .{ .type = null, .type_length = null, .repetition_type = null, .name = "root", .num_children = 1, .scale = null, .precision = null, .field_id = null },
        .{ .type = .INT32, .type_length = null, .repetition_type = .REQUIRED, .name = "v", .num_children = null, .scale = null, .precision = null, .field_id = null },
    };
    var schema_list: std.ArrayList(schema.SchemaElement) = .initBuffer(&elems);
    schema_list.items.len = elems.len;
    const meta: schema.FileMetaData = .{ .version = 1, .schema = schema_list, .num_rows = 0, .created_by = null, .row_groups = .empty };
    var dummy: u8 = 0;
    var inputs = [_]scan.Input{.{ .name = "x", .bytes = "" }};
    const specs = [_]consumer.OutputCol{.{ .passthrough = .{ .ci = 0 } }};
    const keys = [_]RowSortKey{.{ .spec = specs[0], .descending = false, .unsigned = false }};
    try t.expect(gatherEligible(.empty, &inputs, &meta, 10, 10, &specs, &keys));
    try t.expect(runEligible(.empty, &inputs, &meta, &specs, &keys));
    inputs[0].gate = .{ .ctx = &dummy, .wait = Gate.wait, .done = Gate.done };
    try t.expect(!gatherEligible(.empty, &inputs, &meta, 10, 10, &specs, &keys));
    try t.expect(!runEligible(.empty, &inputs, &meta, &specs, &keys));
    inputs[0].gate = null;
    elems[1].repetition_type = .REPEATED;
    try t.expect(!gatherEligible(.empty, &inputs, &meta, 10, 10, &specs, &keys));
    try t.expect(!runEligible(.empty, &inputs, &meta, &specs, &keys));
}

/// The parallel plain-row Top-N's answer: the first `h` rows in order (`TopRows.ranked`'s), held in reserved memory
/// on `gpa` until `deinit`.
const Gathered = struct {
    out: consumer.OutputAggregator,
    sort_did_work: bool = false,
    run_mode: ?row_run.Mode = null,
    applied_offset: usize = 0,
    /// The answer's columns and the merge's arrays.
    mem: ReservedMem,
    /// The winners' columns per row group; the answer's strings point into them.
    tasks: []GatherTask = &.{},

    pub fn deinit(g: *Gathered) void {
        for (g.tasks) |*t| t.deinit();
        g.mem.deinit();
    }
};

/// What a plain-row Top-N may hold: the query's budget, less the S3 fetch window beside it when an input is fetched
/// (the window is its own account), and at most half of it, as an aggregate's decode leaves the other half.
pub fn topnLimit(ctx: Context, args: QueryArgs, inputs: []const scan.Input) usize {
    const window: usize = @min(@as(usize, @intCast(s3FetchWindow(ctx.env, args.max_memory))), args.max_memory / 2);
    for (inputs) |in| if (in.gate != null) return args.max_memory -| window;
    return args.max_memory;
}

/// One ranking pass (`RankShared`): workers take `items`, each keeping its best `h` rows by their keys alone, and the
/// heaps merge into `entries`, best first. Address-pinned once `go` has started the workers.
const RankRun = struct {
    shared: RankShared,
    workers: []RankWorker = &.{},
    live: usize = 0,
    /// Every worker's heap, sorted: the first `h` are the pass's best rows. Their blocks go with the workers. The run
    /// route holds the winners alone.
    entries: []RankEntry = &.{},
    /// The rows the workers kept in all, before the cut to `h`.
    retained: usize = 0,
    /// The run route: per item, whether an emitted winner sits in it, whether any winner exists, and the last item holding one.
    has_winner: []bool = &.{},
    any_winner: bool = false,
    last_winner: usize = 0,

    /// `seed`: the best first key a full heap elsewhere already reached, from which rows are passed over at once.
    fn init(
        ctx: Context,
        arena: std.mem.Allocator,
        args: QueryArgs,
        inputs: []const scan.Input,
        metas: []const schema.FileMetaData,
        filter: ?filter_ast.Filter,
        fetch: []const bool,
        keys: []const RowSortKey,
        h: usize,
        items: []RankedRG,
        res: *Reservation,
        seed: ?SortCell,
    ) !RankRun {
        const key_specs = try arena.alloc(consumer.OutputCol, keys.len);
        for (keys, key_specs) |k, *spec| spec.* = k.spec;
        return .{ .shared = .{
            .gpa = ctx.gpa,
            .io = ctx.io,
            .inputs = inputs,
            .metas = metas,
            .filter = filter,
            .fetch = fetch,
            .keys = keys,
            .key_specs = key_specs,
            .h = h,
            .prune = !args.scan_all,
            .dict_key = dictionaryKey(&metas[0], keys[0], filter),
            .options = .{ .fast_levels = args.fast_levels, .expand_limit = args.max_memory },
            .profiler = args.profiler,
            .cursor = .{ .items = items },
            .res = res,
            .cut = seed,
            .cut_version = .init(@intFromBool(seed != null)),
        } };
    }

    fn deinit(r: *RankRun) void {
        r.release();
        r.shared.deinit();
    }

    /// The workers and their heaps go back: positions already read out of `entries` stay, its keys do not.
    fn release(r: *RankRun) void {
        for (r.workers[0..r.live]) |*w| w.deinit();
        r.live = 0;
    }

    fn go(
        r: *RankRun,
        mem: *ReservedMem,
        args: QueryArgs,
        threads: usize,
        t: *Timings,
        forced_run: bool,
    ) !void {
        const s = &r.shared;
        const prof = profile.threadOf(args.profiler, .main);
        if (forced_run) {
            const bound = try mem.alloc(BoundKey, s.keys.len);
            const fixed = try mem.alloc(FixedColMeta, s.keys.len);
            var charged: core_memory.Charged = .{ .child = mem.gpa, .budget = &mem.res.ledger };
            var temporary = std.heap.ArenaAllocator.init(charged.allocator());
            defer temporary.deinit();
            const req_all = temporary.allocator().alloc(bool, s.keys.len) catch return error.ExceededMemoryBudget;
            @memset(req_all, true);
            var any_string = false;
            for (s.metas, 0..) |*meta, file| {
                const cols = consumer.initOutputAggregator(temporary.allocator(), meta, s.key_specs) catch
                    return error.SortDeclined;
                for (cols.cols, s.keys, 0..) |col, key, i| {
                    const kind = boundKind(col, key.unsigned);
                    if (kind == .string) any_string = true;
                    var walk: schema.LeafIterator = undefined;
                    const leaf = meta.leafAt(key.spec.passthrough.ci, &walk) orelse return error.SortDeclined;
                    if (kind == .i32 or kind == .i64 or kind == .u32 or kind == .u64) {
                        if (schema.isUnsignedInt(leaf.element.*) != key.unsigned) return error.SortDeclined;
                    }
                    if ((leaf.element.repetition_type orelse .OPTIONAL) != .REQUIRED) req_all[i] = false;
                    if (file == 0) {
                        bound[i] = .{
                            .kind = kind,
                            .nullable = true,
                            .descending = key.descending,
                            .nulls_first = key.nulls_first,
                        };
                    } else if (bound[i].kind != kind) return error.SortDeclined;
                }
            }
            s.run_bound = bound;
            var fixed_w: usize = 0;
            if (!any_string) {
                for (bound, s.keys, req_all, 0..) |b, k, req, i| {
                    const nullable = !req;
                    const vw = b.valueWidth().?;
                    const kw = vw + @intFromBool(nullable);
                    fixed[i] = .{
                        .kind = b.kind,
                        .nullable = nullable,
                        .descending = b.descending,
                        .nulls_first = b.nulls_first,
                        .unsigned = k.unsigned,
                        .width = kw,
                    };
                    fixed_w += kw;
                }
            }
            // Build O(1) `(file, rg) -> item_index` lookup when RG count is compact.
            var total_rgs: usize = 0;
            var max_rgs_in_file: usize = 0;
            for (s.metas) |m| {
                total_rgs += m.row_groups.items.len;
                max_rgs_in_file = @max(max_rgs_in_file, m.row_groups.items.len);
            }
            if (total_rgs <= 65_536) {
                const fbase = try mem.alloc(usize, s.metas.len);
                var base_at: usize = 0;
                for (s.metas, fbase) |m, *fb| {
                    fb.* = base_at;
                    base_at += m.row_groups.items.len;
                }
                const map = try mem.alloc(u32, total_rgs);
                @memset(map, std.math.maxInt(u32));
                for (s.cursor.items, 0..) |it, idx| map[fbase[it.file] + it.rg] = @intCast(idx);
                s.rg_file_base = fbase;
                s.rg_to_item = map;
            }
            const hw = @import("../core/hw.zig");
            const cache = hw.l2BytesPerWorkerOrDefault();
            const radix_eligible_mode = s.h == std.math.maxInt(usize) or s.h > cache / @sizeOf(row_sample_sort.Entry);
            if (radix_eligible_mode and !any_string and fixed_w > 0 and fixed_w <= 24 and row_radix_sort.posFits(s.metas.len, max_rgs_in_file)) {
                const rm: RadixMode = if (fixed_w <= 8) .k64 else if (fixed_w <= 16) .k128 else .k192;
                const entry_sz: usize = switch (rm) {
                    .k64 => @sizeOf(row_radix_sort.Key64Pos64),
                    .k128 => @sizeOf(row_radix_sort.Key128Pos64),
                    .k192 => @sizeOf(row_radix_sort.Key192Pos64),
                };
                var est_rows: usize = 0;
                for (s.cursor.items) |it| est_rows +|= @intCast(@max(0, s.metas[it.file].row_groups.items[it.rg].num_rows));
                const n_w = std.math.clamp(threads, 1, s.cursor.items.len);
                const max_worker_keep = @min(est_rows, n_w *| s.h *| 2);
                const need_est = max_worker_keep *| entry_sz +| @min(est_rows, s.h) *| entry_sz;
                if (need_est <= s.res.ledger.available()) {
                    s.fixed_cols = fixed;
                    s.fixed_width = fixed_w;
                    s.radix_mode = rm;
                }
            }
            // The serial heap has no dictionary cut: it decodes the data pages of every row group it does not rule out
            // by statistics, so the run route, whose reads must cover those, takes none either.
            s.dict_key = null;
            s.touched = try mem.alloc(bool, s.cursor.items.len);
            @memset(s.touched, false);
        }
        // Every worker holds a heap of h: fewer workers rather than heaps taking more than an eighth of the budget.
        var n_workers = std.math.clamp(threads, 1, s.cursor.items.len);
        if (!forced_run) while (n_workers > 1 and n_workers *| s.h *| @sizeOf(RankEntry) > s.res.ledger.limit / 8) {
            n_workers -= 1;
        };

        const t_rank = nowMonoNs();
        r.workers = try mem.alloc(RankWorker, n_workers);
        for (r.workers) |*w| {
            w.* = try .init(s, r.live);
            r.live += 1;
        }
        // When the best-bounded row group alone proves a cutoff that prunes at least two-thirds of the remaining
        // row groups (`pays`), run that pilot row group first on worker 0 so the shared cutoff is published before
        // parallel workers grab doomed row groups.
        var skip_rest = false;
        if (!forced_run and n_workers > 1 and s.cut == null and s.h > 0 and s.cursor.items.len > 1) {
            const first = s.cursor.items[0];
            const fmeta = &s.metas[first.file];
            if (rowGroupWorst(&fmeta.row_groups.items[first.rg], fmeta, s.keys[0])) |worst| {
                var beyond: usize = 0;
                for (s.cursor.items[1..]) |it| if (it.best) |b| if (sortsAfter(s.keys[0], b, worst)) {
                    beyond += 1;
                };
                if (pays(s.cursor.items.len - beyond, s.cursor.items.len)) {
                    if (s.cursor.next()) |pilot_item| {
                        r.workers[0].timings.prof = prof;
                        r.workers[0].step(pilot_item) catch |e| {
                            r.workers[0].err = if (e == error.OutOfMemory and r.workers[0].decode.refused)
                                error.ExceededMemoryBudget
                            else
                                e;
                            r.workers[0].failure = consumer.decodeFailure();
                            r.workers[0].err_at = 0;
                            s.failed.store(true, .monotonic);
                        };
                        if (s.failed.load(.monotonic)) {
                            skip_rest = true;
                        } else if (s.cut) |c| {
                            skip_rest = true;
                            for (s.cursor.items[1..]) |it| {
                                const b = it.best orelse {
                                    skip_rest = false;
                                    break;
                                };
                                if (!sortsAfter(s.keys[0], b, c)) {
                                    skip_rest = false;
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }
        if (!skip_rest) runAll(RankWorker, r.workers, RankWorker.run);
        const t_merge = nowMonoNs();
        profile.record(prof, .scan, t_rank, t_merge, profile.args(.{n_workers}));

        var failed: ?*const RankWorker = null;
        for (r.workers) |*w| {
            w.decode.deinit();
            t.core.decode_ns += w.timings.decode_ns;
            t.core.eval_ns += w.timings.eval_ns;
            t.core.rows_scanned += w.timings.rows_scanned;
            t.core.rows_matched += w.timings.rows_matched;
            t.core.paths.merge(w.timings.paths);
            if (w.err != null and (failed == null or w.err_at < failed.?.err_at)) failed = w;
        }
        if (failed) |w| {
            consumer.setDecodeFailure(w.failure);
            return w.err.?;
        }

        if (forced_run) {
            if (s.radix_mode != null) {
                try r.orderFixedRadix(mem, n_workers);
            } else {
                try r.orderNormalized(mem, n_workers);
            }
            profile.record(prof, .merge, t_merge, nowMonoNs(), profile.args(.{ r.retained, r.entries.len }));
            return;
        }
        var n_entries: usize = 0;
        for (r.workers) |w| n_entries += w.heap.count();
        r.retained = n_entries;
        r.entries = try mem.alloc(RankEntry, n_entries);
        var at: usize = 0;
        for (r.workers) |w| {
            @memcpy(r.entries[at..][0..w.heap.count()], w.heap.items);
            at += w.heap.count();
        }
        std.mem.sortUnstable(RankEntry, r.entries, s.keys, RankEntry.lessThan);
        profile.record(prof, .merge, t_merge, nowMonoNs(), profile.args(.{ n_entries, @min(s.h, n_entries) }));
    }

    fn orderFixedRadix(r: *RankRun, mem: *ReservedMem, workers: usize) !void {
        const s = &r.shared;
        const rm = s.radix_mode.?;
        var scratch: ReservedMem = .{ .gpa = mem.gpa, .res = mem.res };
        defer scratch.deinit();
        switch (rm) {
            inline else => |tag| {
                const E = switch (tag) {
                    .k64 => row_radix_sort.Key64Pos64,
                    .k128 => row_radix_sort.Key128Pos64,
                    .k192 => row_radix_sort.Key192Pos64,
                };
                var count: usize = 0;
                const offsets = try scratch.alloc(usize, r.workers.len);
                for (r.workers, offsets) |*w, *off| {
                    off.* = count;
                    const len = @field(w.radix.?, @tagName(tag)).entries.items.len;
                    count = std.math.add(usize, count, len) catch return error.SortDeclined;
                }
                if (count > std.math.maxInt(u32)) return error.SortDeclined;
                const entries = try scratch.alloc(E, count);
                if (count > 0) {
                    var shared_cursor: std.atomic.Value(usize) = .init(0);
                    const CopyRunner = struct {
                        workers: []RankWorker,
                        offsets: []const usize,
                        dst: []E,
                        cursor: *std.atomic.Value(usize),
                        fn exec(t: *@This()) void {
                            while (true) {
                                const wi = t.cursor.fetchAdd(1, .monotonic);
                                if (wi >= t.workers.len) return;
                                const rw = &@field(t.workers[wi].radix.?, @tagName(tag));
                                const src = rw.entries.items;
                                if (src.len > 0) @memcpy(t.dst[t.offsets[wi]..][0..src.len], src);
                                rw.deinit();
                            }
                        }
                    };
                    const ctasks = try scratch.alloc(CopyRunner, @min(workers, r.workers.len));
                    for (ctasks) |*ct| ct.* = .{ .workers = r.workers, .offsets = offsets, .dst = entries, .cursor = &shared_cursor };
                    runAll(CopyRunner, ctasks, CopyRunner.exec);
                }
                const winners_keep = if (s.h < count)
                    row_radix_sort.selectTopKBudgeted(E, mem.gpa, &mem.res.ledger, entries, s.h, workers) catch return error.SortDeclined
                else blk: {
                    row_radix_sort.sortEntriesBudgeted(E, mem.gpa, &mem.res.ledger, entries, workers) catch return error.SortDeclined;
                    break :blk count;
                };
                r.retained = count;
                r.has_winner = try mem.alloc(bool, s.cursor.items.len);
                @memset(r.has_winner, false);
                r.any_winner = winners_keep > 0;
                for (entries[0..winners_keep]) |e| {
                    const p = row_radix_sort.unpackPos(e.pos);
                    const idx = s.itemIndexOf(p);
                    r.last_winner = @max(r.last_winner, idx);
                }
                const start = @min(s.offset, winners_keep);
                const out_slice = entries[start..winners_keep];
                r.entries = try mem.alloc(RankEntry, out_slice.len);
                for (out_slice, r.entries) |e, *dst| {
                    const p = row_radix_sort.unpackPos(e.pos);
                    r.has_winner[s.itemIndexOf(p)] = true;
                    dst.* = .{
                        .pos = p,
                        .cells = &.{},
                        .block = &.{},
                    };
                }
            },
        }
    }

    /// The run route's merge: every worker's kept rows ordered by one sample sort, and the first `h` of them read out
    /// as `entries`, with the items they sit in. The workers' entry arrays go back once copied (their key tails stay:
    /// the sort reads them), so the merge holds the copy and the sort's target, not a third array, and nothing past
    /// the winners reaches the gather.
    fn orderNormalized(r: *RankRun, mem: *ReservedMem, workers: usize) !void {
        const s = &r.shared;
        var scratch: ReservedMem = .{ .gpa = mem.gpa, .res = mem.res };
        defer scratch.deinit();
        var count: usize = 0;
        for (r.workers) |*w| {
            const run = &w.normalized.?;
            run.finish();
            count = std.math.add(usize, count, run.entries.items.len) catch return error.SortDeclined;
        }
        if (count > std.math.maxInt(u32)) return error.SortDeclined;
        const entries = try scratch.alloc(row_sample_sort.Entry, count);
        const arenas = try scratch.alloc([]const u8, workers);
        var at: usize = 0;
        for (r.workers, 0..) |*w, i| {
            const run = &w.normalized.?;
            arenas[i] = run.tails.bytes.items;
            @memcpy(entries[at..][0..run.entries.items.len], run.entries.items);
            at += run.entries.items.len;
            run.dropEntries();
        }
        row_sample_sort.sortBudgeted(mem.gpa, &mem.res.ledger, entries, arenas, workers) catch return error.SortDeclined;
        r.retained = count;
        const winners_keep = @min(s.h, count);
        r.has_winner = try mem.alloc(bool, s.cursor.items.len);
        @memset(r.has_winner, false);
        r.any_winner = winners_keep > 0;
        for (entries[0..winners_keep]) |entry| {
            r.last_winner = @max(r.last_winner, entry.index);
        }
        const start = @min(s.offset, winners_keep);
        const out_slice = entries[start..winners_keep];
        r.entries = try mem.alloc(RankEntry, out_slice.len);
        for (out_slice, r.entries) |entry, *dst| {
            r.has_winner[entry.index] = true;
            const pos = entry.key.position;
            dst.* = .{
                .pos = .{
                    .file = std.mem.readInt(u32, pos[0..4], .big),
                    .rg = std.mem.readInt(u32, pos[4..8], .big),
                    .ord = std.mem.readInt(u32, pos[8..12], .big),
                },
                .cells = &.{},
                .block = &.{},
            };
        }
    }

    /// Whether the run route reads item `i`'s output columns though no emitted winner sits in it. The serial heap reads
    /// them for every row group it admits a row from, winners or not, so a fault there is one it raises. It admits from a
    /// row group that was read and held rows, unless the `h` winners all sit in earlier row groups (including rows dropped
    /// by OFFSET, whose row groups are still covered via `any_winner` and `i <= last_winner`).
    fn needsReading(r: *const RankRun, i: usize) bool {
        return r.shared.touched[i] and !r.has_winner[i] and r.any_winner and i <= r.last_winner;
    }
};

test "the run route reads a row group without winners only where the serial heap could have admitted from it" {
    // Items 0..5: 0 read, no winner, before the last winner; 1 a winner; 2 not read (skipped); 3 the last winner;
    // 4 read, no winner, after the last winner; 5 read with no rows surviving.
    var touched = [_]bool{ true, true, false, true, true, false };
    var has_winner = [_]bool{ false, true, false, true, false, false };
    var r: RankRun = undefined;
    r.shared.touched = &touched;
    r.has_winner = &has_winner;
    r.any_winner = true;
    r.last_winner = 3;
    const want = [_]bool{ true, false, false, false, false, false };
    for (want, 0..) |w, i| try std.testing.expectEqual(w, r.needsReading(i));
    // With OFFSET discarding item 3's winners, `has_winner[3]` is false, so item 3 still needs reading.
    has_winner = .{ false, true, false, false, false, false };
    try std.testing.expect(r.needsReading(3));
    // With the winners all in item 0, every later item is past them.
    has_winner = .{ true, false, false, false, false, false };
    r.last_winner = 0;
    for (0..6) |i| try std.testing.expect(!r.needsReading(i));
    // With zero winners at all, nothing needs reading.
    r.any_winner = false;
    has_winner = .{ false, false, false, false, false, false };
    for (0..6) |i| try std.testing.expect(!r.needsReading(i));
}

/// Whether the cut pays when `left` of `total` row groups stay to be read: it reads them a second time, under its
/// bound, to save grouping the rows that match. Measured against the scan, that second read costs about three times
/// what the scan spends on a row when almost nothing matches, so it pays only while a third or fewer stay.
fn pays(left: usize, total: usize) bool {
    return 3 *| left <= total;
}

test "the cut pays only while a third of the row groups or fewer stay to be read" {
    try std.testing.expect(pays(1, 25));
    try std.testing.expect(pays(8, 25));
    try std.testing.expect(!pays(9, 25));
    try std.testing.expect(!pays(25, 25));
}

/// The `h`-th best first key of the rows `filter` keeps, or null when fewer than `h` survive: what a LIMIT's cut
/// is made of. The first row group alone goes first, on this thread, so a cutoff exists before the rest are read (a
/// parallel start would read as many row groups as workers, whatever the first one proves); the row groups its
/// cutoff and the filter's statistics do not rule out then run in parallel under it. When `economical`, null too
/// where the cut cannot pay (`pays`): before anything is read, when the footers' bounds show that the pilot's cutoff
/// could not pass over enough row groups, and after the pilot, when it did not. Only a bare integer key, whose cells
/// own nothing. `items` are `rankRowGroups`' (bounded, so the likeliest first); `budget` caps the heaps and decode
/// together. Whatever fails, the caller still has the whole scan to run.
pub fn kthKey(
    ctx: Context,
    arena: std.mem.Allocator,
    args: QueryArgs,
    inputs: []const scan.Input,
    metas: []const schema.FileMetaData,
    filter: ?filter_ast.Filter,
    fetch: []const bool,
    key: RowSortKey,
    h: usize,
    items: []RankedRG,
    budget: usize,
    economical: bool,
    t: *Timings,
) !?SortCell {
    if (h == 0) return null;
    // A row group the filter's statistics rule out is read by no one.
    var live: usize = 0;
    for (items) |item| {
        const meta = &metas[item.file];
        const rg = &meta.row_groups.items[item.rg];
        if (filter) |f| if (!args.scan_all and filter_prune.pruneRowGroup(rg, f, meta) == .skip) continue;
        items[live] = item;
        live += 1;
    }
    var rest = items[0..live];
    if (rest.len == 0) return null;
    const total = rest.len;
    if (economical) {
        // Once the pilot holds `h` rows its cutoff is no worse than the worst key its row group can have, so every
        // row group whose best key sorts strictly after that is passed over. With no statistics on the pilot, or
        // more than a third left to read, the cut cannot pay.
        const pilot = &metas[rest[0].file];
        const worst = rowGroupWorst(&pilot.row_groups.items[rest[0].rg], pilot, key) orelse return null;
        var beyond: usize = 0;
        for (rest[1..]) |item| if (item.best) |b| if (sortsAfter(key, b, worst)) {
            beyond += 1;
        };
        if (!pays(total - beyond, total)) return null;
    }
    const res = try arena.create(Reservation);
    res.* = .{ .ledger = .{ .limit = budget } };
    var mem: ReservedMem = .{ .gpa = ctx.gpa, .res = res };
    defer mem.deinit();
    const keys = &[_]RowSortKey{key};
    var best: std.ArrayList(SortCell) = .empty;
    var seed: ?SortCell = null;
    var threads: usize = 1;
    // Pass one reads the pilot row group; pass two, the others the cutoff leaves.
    for (0..2) |pass| {
        const pass_items = rest[0..if (pass == 0) 1 else rest.len];
        var run = try RankRun.init(ctx, arena, args, inputs, metas, filter, fetch, keys, h, pass_items, res, seed);
        defer run.deinit();
        try run.go(&mem, args, threads, t, false);
        for (run.entries[0..@min(h, run.entries.len)]) |e| try best.append(arena, e.cells[0]);
        std.mem.sort(SortCell, best.items, key, struct {
            fn lt(k: RowSortKey, a: SortCell, b: SortCell) bool {
                return cellOrder(k, a, b) == .lt;
            }
        }.lt);
        if (best.items.len > h) best.shrinkRetainingCapacity(h);
        if (pass == 1) break;
        if (best.items.len == h) seed = best.items[h - 1];
        var tail: usize = 0;
        for (rest[1..]) |item| {
            if (item.best) |b| if (seed) |c| if (sortsAfter(key, b, c)) continue;
            rest[1 + tail] = item;
            tail += 1;
        }
        if (tail == 0) break;
        if (economical and !pays(tail + 1, total)) return null;
        rest = rest[1..][0..tail];
        threads = if (args.parallelism > 0) args.parallelism else system.discoverAvailableParallelism(ctx.env);
    }
    return if (best.items.len == h) best.items[h - 1] else null;
}

/// The plain-row Top-N ranked in parallel and gathered (see `RankShared`). Null when its memory would pass the
/// budget, refused before it is allocated and with everything given back; the caller then runs `TopRows`.
pub fn rankAndGather(
    ctx: Context,
    arena: std.mem.Allocator,
    args: QueryArgs,
    inputs: []const scan.Input,
    metas: []const schema.FileMetaData,
    filter: ?filter_ast.Filter,
    fetch: []const bool,
    specs: []const consumer.OutputCol,
    keys: []const RowSortKey,
    h: usize,
    items: []RankedRG,
    t: *Timings,
) !?Gathered {
    const forced_run = @import("env.zig").envFlag(ctx.env, "ZPQ_ROWS_RUN");
    return rankAndGatherWith(ctx, arena, args, inputs, metas, filter, fetch, specs, keys, h, items, t, forced_run, null);
}

/// `rankAndGather` with its route given: `forced_run` runs the worker-run route whoever chose it, on `cap` workers
/// when the executor chose it (funded, `row_auto`) and on every one it would have taken when a knob forced it. A run
/// declines to the caller's serial heap on any failure.
pub fn rankAndGatherWith(
    ctx: Context,
    arena: std.mem.Allocator,
    args: QueryArgs,
    inputs: []const scan.Input,
    metas: []const schema.FileMetaData,
    filter: ?filter_ast.Filter,
    fetch: []const bool,
    specs: []const consumer.OutputCol,
    keys: []const RowSortKey,
    h: usize,
    items: []RankedRG,
    t: *Timings,
    forced_run: bool,
    cap: ?usize,
) !?Gathered {
    return rankAndGatherWithOffset(ctx, arena, args, inputs, metas, filter, fetch, specs, keys, h, 0, items, t, forced_run, cap);
}

pub fn rankAndGatherWithOffset(
    ctx: Context,
    arena: std.mem.Allocator,
    args: QueryArgs,
    inputs: []const scan.Input,
    metas: []const schema.FileMetaData,
    filter: ?filter_ast.Filter,
    fetch: []const bool,
    specs: []const consumer.OutputCol,
    keys: []const RowSortKey,
    h: usize,
    offset: usize,
    items: []RankedRG,
    t: *Timings,
    forced_run: bool,
    cap: ?usize,
) !?Gathered {
    // Setup that fails answers as the run does when it fails later: the run route declines, and the serial heap meets
    // the same failure, or none, itself.
    const res = arena.create(Reservation) catch |e| return if (forced_run) null else e;
    // Heaps, gather and the workers' decode together: the query's budget.
    res.* = .{ .ledger = .{ .limit = topnLimit(ctx, args, inputs) } };
    // What it held at most, answered or declined: a declined run's draw is as much the query's as the answer's.
    defer if (args.profiler) |p| p.noteLedger(res.ledger.peak.load(.monotonic), res.ledger.limit);
    const saved = t.core;
    var cur_cap = cap;
    while (true) {
        var g: Gathered = .{
            .out = consumer.initOutputAggregator(arena, &metas[0], specs) catch |e| return if (forced_run) null else e,
            .mem = .{ .gpa = ctx.gpa, .res = res },
        };
        gatherInto(
            &g,
            ctx,
            arena,
            args,
            inputs,
            metas,
            filter,
            fetch,
            specs,
            keys,
            h,
            offset,
            items,
            t,
            forced_run,
            cur_cap,
        ) catch |e| {
            g.deinit();
            if (forced_run) {
                consumer.setDecodeFailure(null);
                std.debug.assert(res.ledger.used.load(.monotonic) == 0);
                return null;
            }
            if (e == error.ExceededMemoryBudget or e == error.SortDeclined) {
                t.core = saved;
                consumer.setDecodeFailure(null);
                std.debug.assert(res.ledger.used.load(.monotonic) == 0);
                core_memory.trimHeap();
                const auto_threads = system.discoverAvailableParallelism(ctx.env);
                const asked = if (args.parallelism > 0) args.parallelism else auto_threads;
                if (e == error.ExceededMemoryBudget and cur_cap == null and asked > 1) {
                    cur_cap = 1;
                    continue;
                }
                return null;
            }
            return e;
        };
        return g;
    }
}

const WinnerSlot = struct { group: u32, row: u32 };

fn tryBuildParallelGatherGroups(
    pm: *ReservedMem,
    gpa: std.mem.Allocator,
    res: *Reservation,
    metas: []const schema.FileMetaData,
    total_rgs: usize,
    winners: []const RankEntry,
    slots: []WinnerSlot,
    rows: []u32,
    n_read: usize,
    forced_run: bool,
    run: *const RankRun,
    items: []RankedRG,
    threads: usize,
) !?[]GatherGroup {
    var par_mem: ReservedMem = .{ .gpa = gpa, .res = res };
    defer par_mem.deinit();

    const RgMeta = struct { file: u32, rg: u32 };
    const ActiveGrp = struct { rg_id: usize, start: usize, end: usize };
    const fbase = par_mem.alloc(usize, metas.len) catch |e| return if (e == error.ExceededMemoryBudget) null else e;
    const rg_meta = par_mem.alloc(RgMeta, total_rgs) catch |e| return if (e == error.ExceededMemoryBudget) null else e;
    var b_at: usize = 0;
    for (metas, fbase, 0..) |m, *fb, fi| {
        fb.* = b_at;
        for (0..m.row_groups.items.len) |ri| {
            rg_meta[b_at + ri] = .{ .file = @intCast(fi), .rg = @intCast(ri) };
        }
        b_at += m.row_groups.items.len;
    }
    const bw: usize = @min(@as(usize, 256), @min(@max(@as(usize, 1), threads), @max(@as(usize, 1), winners.len / 4096)));
    const hist = par_mem.alloc(u32, bw * total_rgs) catch |e| return if (e == error.ExceededMemoryBudget) null else e;
    @memset(hist, 0);
    const pairs = par_mem.alloc(u64, winners.len) catch |e| return if (e == error.ExceededMemoryBudget) null else e;

    var count_cursor: std.atomic.Value(usize) = .init(0);
    const CountTask = struct {
        winners: []const RankEntry,
        fbase: []const usize,
        hist: []u32,
        total_rgs: usize,
        workers: usize,
        cursor: *std.atomic.Value(usize),
        fn exec(task: *@This()) void {
            while (true) {
                const wi = task.cursor.fetchAdd(1, .monotonic);
                if (wi >= task.workers) return;
                const lo = task.winners.len / task.workers * wi + @min(wi, task.winners.len % task.workers);
                const hi = task.winners.len / task.workers * (wi + 1) + @min(wi + 1, task.winners.len % task.workers);
                const c = task.hist[wi * task.total_rgs ..][0..task.total_rgs];
                for (task.winners[lo..hi]) |w| c[task.fbase[w.pos.file] + w.pos.rg] += 1;
            }
        }
    };
    const ctasks = par_mem.alloc(CountTask, bw) catch |e| return if (e == error.ExceededMemoryBudget) null else e;
    const active = par_mem.alloc(ActiveGrp, total_rgs) catch |e| return if (e == error.ExceededMemoryBudget) null else e;

    var scatter_cursor: std.atomic.Value(usize) = .init(0);
    const ScatterTask = struct {
        winners: []const RankEntry,
        fbase: []const usize,
        hist: []u32,
        pairs: []u64,
        total_rgs: usize,
        workers: usize,
        cursor: *std.atomic.Value(usize),
        fn exec(task: *@This()) void {
            while (true) {
                const wi = task.cursor.fetchAdd(1, .monotonic);
                if (wi >= task.workers) return;
                const lo = task.winners.len / task.workers * wi + @min(wi, task.winners.len % task.workers);
                const hi = task.winners.len / task.workers * (wi + 1) + @min(wi + 1, task.winners.len % task.workers);
                const c = task.hist[wi * task.total_rgs ..][0..task.total_rgs];
                for (task.winners[lo..hi], lo..) |w, k| {
                    const rg_id = task.fbase[w.pos.file] + w.pos.rg;
                    const dst = c[rg_id];
                    task.pairs[dst] = (@as(u64, w.pos.ord) << 32) | @as(u64, @intCast(k));
                    c[rg_id] = dst + 1;
                }
            }
        }
    };
    const stasks = par_mem.alloc(ScatterTask, bw) catch |e| return if (e == error.ExceededMemoryBudget) null else e;

    for (ctasks) |*ct| ct.* = .{ .winners = winners, .fbase = fbase, .hist = hist, .total_rgs = total_rgs, .workers = bw, .cursor = &count_cursor };
    runAll(CountTask, ctasks, CountTask.exec);

    var n_groups: usize = 0;
    var off: usize = 0;
    for (0..total_rgs) |rg_id| {
        const g_start = off;
        for (0..bw) |wi| {
            const slot = &hist[wi * total_rgs + rg_id];
            const cnt = slot.*;
            slot.* = @intCast(off);
            off += cnt;
        }
        if (off > g_start) {
            active[n_groups] = .{ .rg_id = rg_id, .start = g_start, .end = off };
            n_groups += 1;
        }
    }
    std.debug.assert(off == winners.len);

    var gcursor: std.atomic.Value(usize) = .init(0);
    const SortGroupTask = struct {
        active: []const ActiveGrp,
        rg_meta: []const RgMeta,
        pairs: []u64,
        rows: []u32,
        slots: []WinnerSlot,
        groups: []GatherGroup,
        cursor: *std.atomic.Value(usize),
        fn exec(task: *@This()) void {
            while (true) {
                const gi = task.cursor.fetchAdd(1, .monotonic);
                if (gi >= task.active.len) return;
                const ag = task.active[gi];
                const sub = task.pairs[ag.start..ag.end];
                std.mem.sortUnstable(u64, sub, {}, std.sort.asc(u64));
                for (sub, 0..) |pair, r_idx| {
                    task.rows[ag.start + r_idx] = @intCast(pair >> 32);
                    const orig_k: usize = @intCast(pair & 0xffff_ffff);
                    task.slots[orig_k] = .{ .group = @intCast(gi), .row = @intCast(r_idx) };
                }
                const rm = task.rg_meta[ag.rg_id];
                task.groups[gi] = .{ .file = rm.file, .rg = rm.rg, .rows = task.rows[ag.start..ag.end] };
            }
        }
    };
    const gtasks = par_mem.alloc(SortGroupTask, @min(@max(@as(usize, 1), threads), n_groups)) catch |e| return if (e == error.ExceededMemoryBudget) null else e;

    const groups = try pm.alloc(GatherGroup, n_groups + n_read);

    for (stasks) |*st| st.* = .{ .winners = winners, .fbase = fbase, .hist = hist, .pairs = pairs, .total_rgs = total_rgs, .workers = bw, .cursor = &scatter_cursor };
    runAll(ScatterTask, stasks, ScatterTask.exec);

    for (gtasks) |*gt| gt.* = .{
        .active = active[0..n_groups],
        .rg_meta = rg_meta,
        .pairs = pairs,
        .rows = rows,
        .slots = slots,
        .groups = groups,
        .cursor = &gcursor,
    };
    runAll(SortGroupTask, gtasks, SortGroupTask.exec);

    var gi: usize = n_groups;
    if (forced_run) for (items, 0..) |item, i| if (run.needsReading(i)) {
        groups[gi] = .{ .file = item.file, .rg = item.rg, .rows = &.{} };
        gi += 1;
    };
    return groups;
}

fn gatherInto(
    g: *Gathered,
    ctx: Context,
    arena: std.mem.Allocator,
    args: QueryArgs,
    inputs: []const scan.Input,
    metas: []const schema.FileMetaData,
    filter: ?filter_ast.Filter,
    fetch: []const bool,
    specs: []const consumer.OutputCol,
    keys: []const RowSortKey,
    h: usize,
    offset: usize,
    items: []RankedRG,
    t: *Timings,
    forced_run: bool,
    cap: ?usize,
) !void {
    const gpa = ctx.gpa;
    const res = g.mem.res;
    const prof = profile.threadOf(args.profiler, .main);
    if (items.len == 0) return;
    const asked = if (args.parallelism > 0) args.parallelism else system.discoverAvailableParallelism(ctx.env);
    // Workers the ledger funds, where the executor chose the run: the scan's and the gather's alike.
    const threads = if (cap) |c| @max(@min(asked, c), 1) else asked;
    // What ordering and planning the gather need, held here and given back when this returns, before the answer is
    // printed. On the other routes it is the answer's own account, as it always was.
    var plan: ReservedMem = .{ .gpa = gpa, .res = res };
    defer plan.deinit();
    var order: ReservedMem = .{ .gpa = gpa, .res = res };
    defer order.deinit();
    const pm: *ReservedMem = if (forced_run) &plan else &g.mem;
    var run = try RankRun.init(ctx, arena, args, inputs, metas, filter, fetch, keys, h, items, res, null);
    run.shared.offset = if (forced_run) offset else 0;
    defer run.deinit();
    try run.go(pm, args, threads, t, forced_run);
    const entries = run.entries;
    g.sort_did_work = forced_run and run.retained > 1;
    if (forced_run and g.sort_did_work) {
        g.run_mode = if (run.workers[0].normalized) |n| n.mode else if (h == std.math.maxInt(usize)) .full else .select;
    }
    if (forced_run) g.applied_offset = offset;
    const winners = if (forced_run) entries else entries[0..@min(h, entries.len)];

    // The run route also reads the output columns of row groups the serial heap would (`needsReading`).
    var n_read: usize = 0;
    if (forced_run) for (0..items.len) |i| {
        if (run.needsReading(i)) n_read += 1;
    };
    if (winners.len == 0 and n_read == 0) return;

    const t_gather = nowMonoNs();
    const need = try plan.alloc(usize, specs.len);
    var n_need: usize = 0;
    for (specs, 0..) |spec, ci| {
        if (!forced_run) if (matchingKey(&metas[0], spec, keys)) |ki| {
            try fillColFromWinners(&g.out.cols[ci], &g.mem, &metas[0], spec, keys[ki], ki, winners);
            continue;
        };
        need[n_need] = ci;
        n_need += 1;
    }
    if (n_need == 0) {
        run.release();
        g.out.num_rows = winners.len;
        profile.record(prof, .project, t_gather, nowMonoNs(), profile.args(.{ winners.len, specs.len }));
        return;
    }

    // Winners by place in the input, grouped by row group; `slots[k]` is winner k's group and row within it.
    var total_rgs: usize = 0;
    for (metas) |m| total_rgs += m.row_groups.items.len;
    const om: *ReservedMem = if (forced_run) &order else &g.mem;
    const use_par_group = winners.len >= 4096 and total_rgs > 0 and total_rgs <= 4096 and winners.len <= std.math.maxInt(u32);

    const slots = try pm.alloc(WinnerSlot, winners.len);
    const rows = try pm.alloc(u32, winners.len);
    var groups: ?[]GatherGroup = null;

    if (winners.len == 0) {
        const gs = try pm.alloc(GatherGroup, n_read);
        var gi: usize = 0;
        for (items, 0..) |item, i| if (run.needsReading(i)) {
            gs[gi] = .{ .file = item.file, .rg = item.rg, .rows = &.{} };
            gi += 1;
        };
        groups = gs;
    } else if (use_par_group) {
        groups = try tryBuildParallelGatherGroups(
            pm,
            gpa,
            res,
            metas,
            total_rgs,
            winners,
            slots,
            rows,
            n_read,
            forced_run,
            &run,
            items,
            threads,
        );
    }

    if (groups == null) {
        const by_pos = try om.alloc(u32, winners.len);
        for (by_pos, 0..) |*b, k| b.* = @intCast(k);
        std.mem.sortUnstable(u32, by_pos, winners, struct {
            fn lt(ws: []const RankEntry, a: u32, b: u32) bool {
                return ws[a].pos.order(ws[b].pos) == .lt;
            }
        }.lt);
        var n_groups: usize = 0;
        for (by_pos, 0..) |k, n| {
            if (n == 0 or winners[k].pos.file != winners[by_pos[n - 1]].pos.file or
                winners[k].pos.rg != winners[by_pos[n - 1]].pos.rg) n_groups += 1;
        }
        const gs = try pm.alloc(GatherGroup, n_groups + n_read);
        var gi: usize = 0;
        var start: usize = 0;
        for (by_pos, 0..) |k, n| {
            const p = winners[k].pos;
            rows[n] = p.ord;
            const last = n + 1 == by_pos.len or winners[by_pos[n + 1]].pos.file != p.file or
                winners[by_pos[n + 1]].pos.rg != p.rg;
            slots[k] = .{ .group = @intCast(gi), .row = @intCast(n - start) };
            if (last) {
                gs[gi] = .{ .file = p.file, .rg = p.rg, .rows = rows[start .. n + 1] };
                gi += 1;
                start = n + 1;
            }
        }
        if (forced_run) for (items, 0..) |item, i| if (run.needsReading(i)) {
            gs[gi] = .{ .file = item.file, .rg = item.rg, .rows = &.{} };
            gi += 1;
        };
        groups = gs;
    }
    const built_groups = groups.?;
    // Only positions are needed from here: the heaps go before the winners' columns are read.
    run.release();
    if (forced_run) {
        order.deinit();
        order = .{ .gpa = gpa, .res = res };
    }

    const tasks = try g.mem.alloc(GatherTask, built_groups.len * n_need);
    for (built_groups, 0..) |*grp, k| for (need[0..n_need], 0..) |ci, ti| {
        tasks[k * n_need + ti] = .{
            .inputs = inputs,
            .metas = metas,
            .group = grp,
            .spec = specs[ci],
            .options = .{ .fast_levels = args.fast_levels, .expand_limit = args.max_memory },
            .buf = switch (g.out.cols[ci]) {
                inline else => |_, tag| @unionInit(consumer.OutputAggregator.ColumnBuf, @tagName(tag), .{}),
            },
            .mem = .{ .gpa = gpa, .res = res },
            .whole = forced_run,
        };
    };
    g.tasks = tasks;
    var cursor: work_cursor.AtomicWorkCursor(GatherTask) = .{ .items = tasks };
    const runners = try arena.alloc(GatherRunner, std.math.clamp(threads, 1, tasks.len));
    for (runners) |*r| r.* = .{ .cursor = &cursor };
    runAll(GatherRunner, runners, GatherRunner.run);
    // A task the reservation refused beside the others runs again alone, after them: fewer at once rather than none.
    if (runners.len > 1) for (tasks) |*task| if (task.err) |e| if (e == error.ExceededMemoryBudget) {
        task.reset();
        task.run();
    };
    // The first failure in task order, so the error does not depend on which thread met it first.
    for (tasks) |*task| if (task.err) |e| {
        consumer.setDecodeFailure(task.failure);
        return e;
    };

    // The answer's columns, in rank order, borrowing the tasks' strings.
    if (winners.len > 0) {
        for (need[0..n_need], 0..) |ci, ti| switch (g.out.cols[ci]) {
            inline else => |*ob, tag| {
                const T = @typeInfo(@TypeOf(ob.values.items)).pointer.child;
                const first = &@field(tasks[ti].buf, @tagName(tag));
                const vals = try g.mem.alloc(T, winners.len);
                const defs: ?[]u32 = if (first.def_levels.capacity > 0) try g.mem.alloc(u32, winners.len) else null;
                if (winners.len >= 16_384 and threads > 1) {
                    const aw: usize = @min(@as(usize, 64), @min(threads, winners.len / 4096));
                    var assemble_cursor: std.atomic.Value(usize) = .init(0);
                    const AssembleTask = struct {
                        tasks: []const GatherTask,
                        slots: []const WinnerSlot,
                        vals: []T,
                        defs: ?[]u32,
                        n_need: usize,
                        ti: usize,
                        workers: usize,
                        cursor: *std.atomic.Value(usize),
                        fn exec(atask: *@This()) void {
                            while (true) {
                                const wi = atask.cursor.fetchAdd(1, .monotonic);
                                if (wi >= atask.workers) return;
                                const lo = atask.slots.len / atask.workers * wi + @min(wi, atask.slots.len % atask.workers);
                                const hi = atask.slots.len / atask.workers * (wi + 1) + @min(wi + 1, atask.slots.len % atask.workers);
                                for (atask.slots[lo..hi], lo..) |sl, k| {
                                    const idx = sl.group * atask.n_need + atask.ti;
                                    const src = &@field(atask.tasks[idx].buf, @tagName(tag));
                                    atask.vals[k] = src.values.items[sl.row];
                                    if (atask.defs) |d| d[k] = src.def_levels.items[sl.row];
                                }
                            }
                        }
                    };
                    var atasks_buf: [64]AssembleTask = undefined;
                    const atasks = atasks_buf[0..aw];
                    for (atasks) |*atask| atask.* = .{
                        .tasks = tasks,
                        .slots = slots,
                        .vals = vals,
                        .defs = defs,
                        .n_need = n_need,
                        .ti = ti,
                        .workers = aw,
                        .cursor = &assemble_cursor,
                    };
                    runAll(AssembleTask, atasks, AssembleTask.exec);
                } else {
                    for (slots, 0..) |s, k| {
                        const src = &@field(tasks[s.group * n_need + ti].buf, @tagName(tag));
                        vals[k] = src.values.items[s.row];
                        if (defs) |d| d[k] = src.def_levels.items[s.row];
                    }
                }
                ob.values = .initBuffer(vals);
                ob.values.items.len = vals.len;
                if (defs) |d| {
                    ob.def_levels = .initBuffer(d);
                    ob.def_levels.items.len = d.len;
                }
                ob.max_def = first.max_def;
            },
        };
    }
    g.out.num_rows = winners.len;
    // The answer holds copies of the values and points at the strings' bytes, so the tasks' own value arrays go back:
    // on the run route they are as long as the winners, held through the output otherwise.
    if (forced_run) for (tasks) |*task| {
        task.mem.deinit();
        task.mem = .{ .gpa = gpa, .res = res };
    };
    profile.record(prof, .project, t_gather, nowMonoNs(), profile.args(.{ winners.len, specs.len }));
}

test "dictionaryKey takes a bare string first key, judged by the filter only when it reads that column alone" {
    std.Io.Dir.cwd().access(std.testing.io, topn_gather_inputs[0], .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const meta = try metadata.open(a, try metadata.readFileSlice(topn_gather_inputs[0], a));
    const key = struct {
        fn of(ci: usize) RowSortKey {
            return .{ .spec = .{ .passthrough = .{ .ci = ci } }, .descending = false, .unsigned = false };
        }
    }.of;
    const on_c = try filter_parser.parse(a, "c != ''", &meta, null);
    const on_k = try filter_parser.parse(a, "c != '' AND k > 3", &meta, null);
    try std.testing.expectEqual(DictKey{ .ci = 7, .filtered = true }, dictionaryKey(&meta, key(7), on_c).?);
    try std.testing.expectEqual(DictKey{ .ci = 7, .filtered = false }, dictionaryKey(&meta, key(7), on_k).?);
    try std.testing.expectEqual(DictKey{ .ci = 2, .filtered = false }, dictionaryKey(&meta, key(2), null).?);
    // Not strings: an integer, and a DECIMAL whose lane is numeric.
    try std.testing.expect(dictionaryKey(&meta, key(0), null) == null);
    try std.testing.expect(dictionaryKey(&meta, key(5), null) == null);
}

pub const topn_gather_inputs = [_][]const u8{
    "ci/fixtures/parquet/topn_gather_a.parquet",
    "ci/fixtures/parquet/topn_gather_b.parquet",
};

test "fixed-width key encoder and cut round-trip agree with encodeBoundCell across types and null placements" {
    const t = std.testing;
    var prng: std.Random.DefaultPrng = .init(0x52a1d1c0);
    const r = prng.random();
    const kinds = [_]KeyKind{ .boolean, .i32, .u32, .i64, .u64, .i128, .float };
    for (kinds) |kind| {
        for ([_]bool{ false, true }) |nullable| {
            for ([_]bool{ false, true }) |desc| {
                for ([_]bool{ false, true }) |nulls_first| {
                    const bound: BoundKey = .{ .kind = kind, .nullable = nullable, .descending = desc, .nulls_first = nulls_first };
                    const fc: FixedColMeta = .{
                        .kind = kind,
                        .nullable = nullable,
                        .descending = desc,
                        .nulls_first = nulls_first,
                        .unsigned = kind == .u32 or kind == .u64,
                        .width = bound.fixedWidth().?,
                    };
                    for (0..64) |_| {
                        const cell = randomBoundCell(r, kind, nullable);
                        var ref_buf: [24]u8 = @splat(0);
                        var ref_w: std.Io.Writer = .fixed(&ref_buf);
                        try encodeBoundCell(&ref_w, bound, cell);
                        var cut_buf: [24]u8 = @splat(0);
                        encodeCutCellPrefix(fc, cell, &cut_buf);
                        try t.expectEqualSlices(u8, ref_buf[0..fc.width], cut_buf[0..fc.width]);
                        const dec = decodeCutCellFromPrefix(fc, cut_buf[0..fc.width]);
                        if (cell == .float and std.math.isNan(cell.float)) {
                            try t.expect(dec == .float and std.math.isNan(dec.float));
                        } else if (cell == .float and cell.float == 0.0) {
                            try t.expect(dec == .float and dec.float == 0.0 and !std.math.signbit(dec.float));
                        } else {
                            try t.expectEqual(std.math.Order.eq, SortCell.order(cell, dec));
                        }

                        var single_def = [_]u32{if (cell == .null) 0 else 1};
                        const defs_slice: []u32 = if (nullable) &single_def else &.{};
                        const col_buf: consumer.OutputAggregator.ColumnBuf = switch (kind) {
                            .boolean => .{ .boolean = .{ .values = .initBuffer(@constCast(&[_]bool{if (cell == .null) false else cell.int != 0})), .def_levels = .initBuffer(defs_slice), .max_def = 1 } },
                            .i32 => .{ .i32 = .{ .values = .initBuffer(@constCast(&[_]i32{if (cell == .null) 0 else @intCast(cell.int)})), .def_levels = .initBuffer(defs_slice), .max_def = 1 } },
                            .u32 => .{ .i32 = .{ .values = .initBuffer(@constCast(&[_]i32{if (cell == .null) 0 else @bitCast(@as(u32, @intCast(cell.int)))})), .def_levels = .initBuffer(defs_slice), .max_def = 1 } },
                            .i64 => .{ .i64 = .{ .values = .initBuffer(@constCast(&[_]i64{if (cell == .null) 0 else @intCast(cell.int)})), .def_levels = .initBuffer(defs_slice), .max_def = 1 } },
                            .u64 => .{ .i64 = .{ .values = .initBuffer(@constCast(&[_]i64{if (cell == .null) 0 else @bitCast(@as(u64, @intCast(cell.int)))})), .def_levels = .initBuffer(defs_slice), .max_def = 1 } },
                            .i128 => .{ .i128 = .{ .values = .initBuffer(@constCast(&[_]i128{if (cell == .null) 0 else cell.int})), .def_levels = .initBuffer(defs_slice), .max_def = 1 } },
                            .float => .{ .f64 = .{ .values = .initBuffer(@constCast(&[_]f64{if (cell == .null) 0 else cell.float})), .def_levels = .initBuffer(defs_slice), .max_def = 1 } },
                            .string => unreachable,
                        };
                        var mut_col = col_buf;
                        switch (mut_col) {
                            inline else => |*tb| {
                                tb.values.items.len = 1;
                                if (nullable) tb.def_levels.items.len = 1;
                            },
                        }
                        var col_encoded: [24]u8 = @splat(0);
                        encodeFixedKeyAt(&.{fc}, &.{mut_col}, 0, &col_encoded);
                        try t.expectEqualSlices(u8, cut_buf[0..fc.width], col_encoded[0..fc.width]);
                    }
                }
            }
        }
    }
}

test "radix rank gather matches serial heap across Top-K, offsets, and multi-worker merges" {
    std.Io.Dir.cwd().access(std.testing.io, topn_gather_inputs[0], .{}) catch return error.SkipZigTest;
    std.Io.Dir.cwd().access(std.testing.io, topn_gather_inputs[1], .{}) catch return error.SkipZigTest;
    const t = std.testing;
    const gpa = t.allocator;
    var arena_state = std.heap.ArenaAllocator.init(gpa);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    var inputs: [2]scan.Input = undefined;
    var metas: [2]schema.FileMetaData = undefined;
    var items_list: std.ArrayList(RankedRG) = .empty;
    defer items_list.deinit(gpa);
    for (topn_gather_inputs, 0..) |path, fi| {
        const bytes = try metadata.readFileSlice(path, a);
        const meta = try metadata.open(a, bytes);
        inputs[fi] = .{ .name = path, .bytes = bytes, .logical_size = bytes.len };
        metas[fi] = meta;
        for (0..meta.row_groups.items.len) |ri| try items_list.append(gpa, .{ .file = @intCast(fi), .rg = @intCast(ri), .best = null });
    }
    const items = try a.dupe(RankedRG, items_list.items);
    const specs = [_]consumer.OutputCol{
        .{ .passthrough = .{ .ci = 0 } },
        .{ .passthrough = .{ .ci = 1 } },
    };
    const fetch = try a.alloc(bool, metas[0].row_groups.items[0].columns.items.len);
    @memset(fetch, true);
    const keys = [_]RowSortKey{
        .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = false, .unsigned = false, .nulls_first = true },
    };
    const ctx: Context = .{ .gpa = gpa, .io = std.testing.io, .env = .empty };
    const args: QueryArgs = .{ .inputs = &.{}, .max_memory = 32 << 20, .parallelism = 4 };
    var tm: Timings = .{};

    var heap = (try rankAndGatherWith(ctx, a, args, &inputs, &metas, null, fetch, &specs, &keys, 12, items, &tm, false, null)).?;
    defer heap.deinit();
    var radix = (try rankAndGatherWith(ctx, a, args, &inputs, &metas, null, fetch, &specs, &keys, 12, items, &tm, true, 4)).?;
    defer radix.deinit();
    try t.expectEqual(heap.out.num_rows, radix.out.num_rows);
    for (0..heap.out.num_rows) |row| {
        try t.expectEqual(std.math.Order.eq, SortCell.order(sortCell(heap.out.cols[0], row, false), sortCell(radix.out.cols[0], row, false)));
    }

    var off = (try rankAndGatherWithOffset(ctx, a, args, &inputs, &metas, null, fetch, &specs, &keys, 12, 5, items, &tm, true, 4)).?;
    defer off.deinit();
    try t.expectEqual(@as(usize, 5), off.applied_offset);
    try t.expectEqual(heap.out.num_rows - 5, off.out.num_rows);
    for (0..off.out.num_rows) |row| {
        try t.expectEqual(std.math.Order.eq, SortCell.order(sortCell(heap.out.cols[0], row + 5, false), sortCell(off.out.cols[0], row, false)));
    }
}

test "RadixWorker trim, cutoff, and budgeted selectTopKBudgeted handle tight budgets without leaking" {
    const t = std.testing;
    var budget: core_memory.SharedBudget = .{ .limit = 256 * 1024 };
    var w = RadixWorker.init(.k64, t.allocator, &budget, 5);
    defer w.deinit();
    const fc: FixedColMeta = .{ .kind = .i64, .nullable = false, .descending = false, .nulls_first = true, .unsigned = false, .width = 8 };
    for (0..20) |idx| {
        const val: i64 = @as(i64, @intCast(20 - idx)) * 10;
        var buf: [24]u8 = @splat(0);
        encodeCutCellPrefix(fc, .{ .int = val }, &buf);
        const e = row_radix_sort.Key64Pos64.initPos(buf[0..8].*, row_radix_sort.packPos(.{ .file = 0, .rg = 0, .ord = @intCast(idx) }));
        try w.k64.entries.append(w.k64.charged.allocator(), e);
        if (w.k64.entries.items.len >= 10) w.k64.trimToKeep();
    }
    const cut = w.cutKey0(fc).?;
    try t.expectEqual(SortCell{ .int = 50 }, cut);

    // Budget too tight for multi-worker radix scratch must still succeed via selectTopKBudgeted fallback and zero leaks.
    var tight_budget: core_memory.SharedBudget = .{ .limit = 4096 };
    var ch: core_memory.Charged = .{ .child = t.allocator, .budget = &tight_budget };
    const entries = try ch.allocator().alloc(row_radix_sort.Key64Pos64, 64);
    defer ch.allocator().free(entries);
    for (entries, 0..) |*e, i| {
        var kb: [8]u8 = undefined;
        std.mem.writeInt(u64, &kb, row_radix_sort.normI64(@intCast(63 - i)), .big);
        e.* = row_radix_sort.Key64Pos64.initPos(kb, i);
    }
    const kept = try row_radix_sort.selectTopKBudgeted(row_radix_sort.Key64Pos64, t.allocator, &tight_budget, entries, 7, 8);
    try t.expectEqual(@as(usize, 7), kept);
    for (0..7) |i| {
        var kb: [8]u8 = undefined;
        std.mem.writeInt(u64, &kb, row_radix_sort.normI64(@intCast(i)), .big);
        for (0..8) |bi| try t.expectEqual(kb[bi], entries[i].keyByte(bi));
    }
}
