//! The two steps of a join: one collects the rows of one side by key, the other looks the other side's rows up.
//!
//! INNER, LEFT, SEMI, ANTI and SQL's NOT IN, each with the rest of its ON condition where there is one. That
//! rest is evaluated for each pair of rows before a LEFT JOIN decides that a row found no partner. A row's
//! partners come out in the order the other side was read in, whatever the number of workers.
//!
//! Where no row can find two, the tile itself goes on: `keep` leaves out the rows that aren't wanted, and what the
//! others found stands beside them. Nothing of the tile is copied, and codes stay codes. Otherwise the pairs come out
//! in tiles of their own, and while there are more of them the step answers `more` and is called again.
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const R = @import("rows.zig");
const HeldRows = @import("join_rows.zig").Rows;
const JoinIndex = @import("join_table.zig").JoinIndex;
const KeyIndex = @import("key_index.zig").KeyIndex;
const Finder = @import("join_find.zig").Finder;
const Hits = @import("join_find.zig").Hits;
const Bits = @import("join_keep.zig").Bits;
const block = @import("block.zig");
const Entries = @import("join_entries.zig").Entries;
const mark = @import("../shapes.zig").mark;
const K = @import("keys.zig");
const Found = K.Rows.Found;
const Scratch = @import("../../core/scratch.zig").Scratch;
const Allocator = std.mem.Allocator;

const default_out_cap: usize = R.block;

/// How many hits ahead of its use a loop asks for a key's rows.
const ahead = 16;

comptime {
    _ = @as(C.Start, startBuild);
    _ = @as(C.Start, startProbe);
}

fn hasKept(t: C.Tile) bool {
    if (t.keep.len == 0) return t.len > 0;
    for (0..t.len) |r| if (R.valid(t.keep, r)) return true;
    return false;
}

/// What `column` has in these rows, side by side. They are numbers, or null for a row that isn't there: that is a NULL.
fn gather(a: Allocator, column: C.Column, rows: anytype) !C.Column {
    const all_there = std.meta.Elem(@TypeOf(rows)) == usize;
    const missing = !all_there and std.mem.indexOfScalar(?usize, rows, null) != null;
    const present: []u64 = if (missing or column.valid.len > 0) try a.alloc(u64, (rows.len + 63) / 64) else &.{};
    @memset(present, 0);
    if (present.len > 0) for (rows, 0..) |one, i| {
        const row: usize = if (all_there) one else one orelse continue;
        present[i >> 6] |= @as(u64, @intFromBool(R.valid(column.valid, row))) << @truncate(i);
    };
    return .{ .valid = present, .data = switch (column.data) {
        .omitted => .omitted,
        .dictionary => |its| .{ .dictionary = .{
            .values = its.values,
            .codes = try gatherEach(u32, a, its.codes, rows),
            .id = its.id,
            .whole = its.whole,
        } },
        inline else => |values, lane| @unionInit(
            @FieldType(C.Column, "data"),
            @tagName(lane),
            try gatherEach(std.meta.Elem(@TypeOf(values)), a, values, rows),
        ),
    } };
}

fn gatherEach(comptime T: type, a: Allocator, values: []const T, rows: anytype) ![]const T {
    const none: T = if (T == C.Text) "" else std.mem.zeroes(T);
    const out = try a.alloc(T, rows.len);
    if (std.meta.Elem(@TypeOf(rows)) == usize) {
        for (out, rows) |*value, row| value.* = values[row];
    } else for (out, rows) |*value, row| value.* = if (row) |there| values[there] else none;
    return out;
}

fn residualTrue(col: C.Column, row: usize) error{ExpectedBooleanColumn}!bool {
    if (R.columnType(col) != .boolean) return error.ExpectedBooleanColumn;
    const v = R.value(col, row) orelse return false;
    return v.boolean;
}

// ---------------------------------------------------------------------------
// Build step
// ---------------------------------------------------------------------------

const BuildStore = struct {
    const Reply = stage.Reply(@This());
    pub const can_run_ahead = true;
    alloc: Allocator,
    lease_bytes: usize,
    evaluator: C.Evaluator,
    schema: C.Schema,
    /// The columns of `schema` that are held. None if only the keys are wanted.
    holds: []const usize,
    keys: []const C.ProgramId,
    /// For each key the held column that it is.
    key_slots: []const ?usize,
    /// The keys that are no column of the rows, so they are kept beside them.
    computed: []const C.ProgramId,
    workers: []Worker,
    wants: KeyIndex.Wants,
    index: union(enum) { not_yet, keys: KeyIndex, matches: *JoinIndex } = .not_yet,
    /// Whether the index is filled, and whether it can be handed out.
    filled: bool = false,
    finished: bool = false,
    /// Whether it is of no use if a key is there twice.
    once: bool,
    /// Whether that is an error.
    unique: bool,
    /// Whether the keys are handed out as a list, and the list that they have to be.
    listed: bool,
    expects: ?[]const i64,
    /// See `BuildPlan.most`, and how many have come, of how many. Not in 64 bits everywhere: see `K.whole_words`. If more
    /// come than fit, another way of joining may be chosen, with the same rows.
    most: C.BuildPlan.Most,
    rows: std.atomic.Value(usize) = .init(0),
    passed: std.atomic.Value(usize) = .init(0),
    tile_arena: std.heap.ArenaAllocator,
    /// The columns of `holds`, and after them the keys of `computed`.
    held: HeldRows,
    /// See `Keys.fault`.
    fault: ?anyerror = null,
    payload_tile: C.Tile = .{ .columns = &.{}, .len = 0 },
    key_columns: []const C.Column = &.{},

    pub const Worker = struct {
        store: *BuildStore,
        n: usize,
        drains: usize = 0,
        /// How far it has come in which segment.
        at: struct { segment: u64 = 0, row: u64 = 0 } = .{},
        /// Of the rows it brought into one tile, if their only key is a whole number.
        bounds: K.Bounds = .{},
        tuple_bounds: K.TupleBounds = .{},
        /// The same if it may not fit into 64 bits with a sign.
        wide_bounds: K.BoundsOf(i128) = .{},
        eval_memory: Scratch,
        /// The first segment in which it couldn't work out a key.
        failed: ?struct { segment: u64, err: anyerror } = null,

        pub fn tile(w: *Worker, t: C.Tile) !Reply {
            const store = w.store;
            if (t.columns.len != store.schema.len) return error.SchemaMismatch;
            for (t.columns, store.schema) |col, field| {
                // One that nobody looks at may be left out. See `ReadPlan.unread`.
                if (col.data != .omitted and R.columnType(col) != field.lane()) return error.SchemaMismatch;
            }
            if (!hasKept(t) or w.failed != null) return .{};

            w.eval_memory.clear();
            const scratch: C.Lease = .{
                .allocator = w.eval_memory.allocator(),
                .bytes = store.lease_bytes,
            };
            const columns = try scratch.allocator.alloc(C.Column, store.holds.len + store.computed.len);
            for (store.holds, columns[0..store.holds.len]) |slot, *column| column.* = t.columns[slot];
            for (store.computed, columns[store.holds.len..]) |key, *column| {
                column.* = store.evaluator.eval(key, t, scratch) catch |err| {
                    if (!store.evaluator.row_error(err)) return err;
                    // Whether that matters is for the other side to say. The rest is read all the same, as what fails in
                    // the steps before this one is an error in any case.
                    w.failed = .{ .segment = t.segment, .err = err };
                    return .{};
                };
            }
            const part = &store.held.parts[w.n];
            const before = part.len;
            try part.append(t, columns);
            if (store.most.rows != null or store.most.share != null)
                if (w.areTooMany(part.len - before, t)) return .{ .flow = .{ .not_proven = .proof } };
            return .{};
        }

        /// Whether there are more rows than there may be, now that `new` ones of this tile are held.
        fn areTooMany(w: *Worker, new: usize, t: C.Tile) bool {
            const store = w.store;
            const rows = store.rows.fetchAdd(new, .monotonic) + new;
            if (rows > store.most.rows orelse std.math.maxInt(u64)) return true;
            const share = store.most.share orelse return false;
            // A tile that has lost all its rows may not come at all. The next one of its segment says how many they
            // were.
            const end = t.first + t.len;
            const from = if (w.at.segment != t.segment) 0 else if (w.at.row < end) w.at.row else t.first;
            w.at = .{ .segment = t.segment, .row = end };
            const more: usize = @truncate(end - from);
            const passed = store.passed.fetchAdd(more, .monotonic) +% more;
            return rows > share.shown and std.math.mulWide(u64, rows, share.of) > std.math.mulWide(u64, passed, share.part);
        }

        /// Each worker counts its own rounds. A shared count could move on while others are still in the round before.
        pub fn drain(w: *Worker) !C.Drained {
            const s = w.store;
            const round = w.drains;
            w.drains += 1;
            if (round > 0 and s.filled) return .done;
            const again = try s.oneRound(round, .{ .n = w.n, .of = s.workers.len });
            // How many rows there are only the first worker knows yet.
            if (round == 0 and w.n == 0 and s.workers.len > 1 and (!K.whole_words or s.held.len <= few_rows)) try s.fillAlone(1);
            return if (again) .again else .done;
        }
    };

    /// So few rows are done before other workers would have started.
    const few_rows = 1 << 14;

    /// All rows go into one tile, in the order of the input, and then into the index. True if there is another round.
    fn oneRound(s: *BuildStore, round: usize, share: K.Share) !bool {
        switch (round) {
            0 => if (share.n == 0) try s.unite(),
            1 => s.copy(share),
            2 => {
                var n = share.n;
                while (n < s.workers.len) : (n += share.of) s.held.release(n);
                if (share.n == 0) try s.makeIndex();
            },
            else => return switch (s.index) {
                .not_yet => unreachable,
                .keys => |*index| index.fill(round - 3, share),
                .matches => |index| index.fill(round - 3, share),
            },
        }
        return true;
    }

    /// All rounds from one on, by one worker.
    fn fillAlone(s: *BuildStore, from: usize) !void {
        var round = from;
        while (try s.oneRound(round, .{ .n = 0, .of = 1 })) round += 1;
        s.filled = true;
    }

    fn unite(s: *BuildStore) !void {
        var first: u64 = std.math.maxInt(u64);
        for (s.workers) |*w| {
            w.eval_memory.release();
            const failed = w.failed orelse continue;
            if (s.fault != null and failed.segment >= first) continue;
            first = failed.segment;
            s.fault = failed.err;
        }
        try s.held.unite();
        const a = s.tile_arena.allocator();
        if (s.held.len == 0) {
            s.payload_tile = try emptyTile(a, s.schema);
            return;
        }
        const columns = try a.alloc(C.Column, s.schema.len);
        @memset(columns, .{ .data = .omitted });
        for (s.holds, s.held.columns[0..s.holds.len]) |slot, column| columns[slot] = column;
        s.payload_tile = .{ .columns = columns, .len = s.held.len };
        const keys = try a.alloc(C.Column, s.keys.len);
        var computed = s.held.columns[s.holds.len..];
        for (s.key_slots, keys) |slot, *key| if (slot) |column| {
            key.* = columns[column];
        } else {
            key.* = computed[0];
            computed = computed[1..];
        };
        s.key_columns = keys;
    }

    fn copy(s: *BuildStore, share: K.Share) void {
        s.held.copy(share);
        const begin, const end = share.part(s.held.len);
        if (s.wholeKeys()) |key| {
            s.workers[share.n].bounds = .of(key.data.int, key.valid, begin, end);
        } else if (s.allIntKeys()) {
            s.workers[share.n].tuple_bounds = .of(s.key_columns, begin, end);
        } else if (s.wideKeys()) |key| {
            s.workers[share.n].wide_bounds = .of(key.data.wide, key.valid, begin, end);
        }
    }

    /// The key's column, if there is only one and it is a whole number.
    fn wholeKeys(s: *const BuildStore) ?C.Column {
        const keys = s.key_columns;
        return if (keys.len == 1 and keys[0].data == .int) keys[0] else null;
    }

    /// The same for one that may not fit into 64 bits with a sign.
    fn wideKeys(s: *const BuildStore) ?C.Column {
        const keys = s.key_columns;
        return if (keys.len == 1 and keys[0].data == .wide) keys[0] else null;
    }

    fn allIntKeys(s: *const BuildStore) bool {
        const keys = s.key_columns;
        if (keys.len < 2 or keys.len > K.Pack.max_cols) return false;
        for (keys) |key| if (key.data != .int) return false;
        return true;
    }

    fn makeIndex(s: *BuildStore) !void {
        var bounds: ?K.Bounds = null;
        var pack: ?K.Pack = null;
        if (s.wholeKeys() != null) {
            var all: K.Bounds = .{};
            for (s.workers) |*w| all = all.with(w.bounds);
            bounds = all;
        } else if (s.allIntKeys()) {
            var all: K.TupleBounds = .{};
            for (s.workers) |*w| all = all.with(w.tuple_bounds);
            if (all.rows == 0) {
                bounds = .{ .rows = 0, .nulls = all.nulls };
            } else if (K.Pack.init(all.ranges[0..all.len])) |p| {
                pack = p;
                bounds = p.bounds(all);
            }
        } else if (s.wideKeys() != null) {
            var all: K.BoundsOf(i128) = .{};
            for (s.workers) |*w| all = all.with(w.wide_bounds);
            if (all.rows == 0) {
                bounds = .{ .rows = 0, .nulls = all.nulls };
            } else if (K.Pack.ofWide(all.lo, all.hi)) |p| {
                pack = p;
                bounds = p.bounds(all);
            }
        }
        const keys = s.key_columns;
        // Each is made before `index` says that it is there. With `try` inside of the union it would say so first, and
        // `deinit` would release what memory had run out for.
        switch (s.wants) {
            .keys => {
                const index: KeyIndex = try .init(s.alloc, keys, s.held.len, bounds, pack, .keys, s.workers.len);
                s.index = .{ .keys = index };
            },
            .numbers => {
                const index: *JoinIndex = try .create(
                    s.alloc,
                    s.schema,
                    s.payload_tile,
                    keys,
                    bounds,
                    pack,
                    s.workers.len,
                );
                s.index = .{ .matches = index };
            },
        }
    }

    /// The only key of all rows that have it, ascending, each once.
    fn numbers(s: *BuildStore) ![]const i64 {
        if (s.held.len == 0) return &.{};
        const key = s.wholeKeys() orelse return error.InvalidPlan;
        const all = try s.tile_arena.allocator().alloc(i64, s.held.len);
        var n: usize = 0;
        for (key.data.int[0..s.held.len], 0..) |one, i| if (C.isSet(key.valid, i)) {
            all[n] = one;
            n += 1;
        };
        std.mem.sortUnstable(i64, all[0..n], {}, std.sort.asc(i64));
        var different: usize = 0;
        for (all[0..n]) |one| if (different == 0 or all[different - 1] != one) {
            all[different] = one;
            different += 1;
        };
        return all[0..different];
    }

    pub fn seal(s: *BuildStore) !C.Outcome {
        const first = !s.finished;
        if (first and s.workers[0].drains == 0) try s.fillAlone(0);
        s.finished = true;
        switch (s.index) {
            .not_yet => unreachable,
            .keys => |*index| {
                if (first) try index.finish(&.{});
                var sealed = index.sealed();
                if (s.fault) |err| {
                    if (s.listed) return err;
                    sealed.key_set = .all;
                    sealed.fault = err;
                }
                if (s.listed) sealed.key_set = .{ .keys = .{ .int = try s.numbers() } };
                return .{ .sealed = .{ .keys = sealed } };
            },
            .matches => |index| {
                if (first) try index.finish();
                var sealed = index.sealed();
                if (s.fault) |err| {
                    sealed.keys.key_set = .all;
                    sealed.keys.fault = err;
                    return .{ .sealed = .{ .matches = sealed } };
                }
                if (first) if (s.expects) |expected| {
                    // One more that is there twice, or one without a key, is one too many.
                    if (s.held.len != expected.len or !std.mem.eql(i64, try s.numbers(), expected)) return error.SourceChanged;
                };
                if (s.unique and !sealed.once) return error.DuplicateBuildKey;
                return if (s.once and !sealed.once) .{ .not_proven = .proof } else .{ .sealed = .{ .matches = sealed } };
            },
        }
    }

    pub fn deinit(s: *BuildStore) void {
        switch (s.index) {
            .not_yet => {},
            inline .keys, .matches => |*index| index.*.deinit(),
        }
        s.held.deinit();
        s.tile_arena.deinit();
        for (s.workers) |*w| w.eval_memory.deinit();
        if (s.workers.len > 0) s.alloc.free(s.workers);
        s.alloc.destroy(s);
    }
};

fn emptyTile(alloc: Allocator, schema: C.Schema) !C.Tile {
    const cols = try alloc.alloc(C.Column, schema.len);
    for (schema, cols) |field, *col| {
        col.* = .{
            .data = switch (field.lane()) {
                .boolean => .{ .boolean = &.{} },
                .int => .{ .int = &.{} },
                .wide => .{ .wide = &.{} },
                .double => .{ .double = &.{} },
                .bytes => .{ .bytes = &.{} },
            },
        };
    }
    return .{ .columns = cols, .len = 0 };
}

pub fn startBuild(
    step: C.Step,
    products: []const C.Product,
    lease: C.Lease,
    workers: usize,
    evaluator: C.Evaluator,
) anyerror!C.RunningStep {
    const wants: KeyIndex.Wants, const keys = switch (step.op) {
        .keys => |plan| .{ .keys, plan.keys },
        .build => |plan| .{ .numbers, plan.keys },
        else => return error.UnexpectedStepOp,
    };
    if (workers == 0) return error.ZeroWorkers;
    if (keys.len == 0) return error.EmptyJoinKeys;

    const alloc = lease.allocator;
    const store = try alloc.create(BuildStore);
    errdefer alloc.destroy(store);
    store.* = .{
        .alloc = alloc,
        .lease_bytes = lease.bytes,
        .evaluator = evaluator,
        .schema = step.schema,
        .holds = if (wants == .keys) &.{} else step.op.build.holds,
        .once = wants != .keys and step.op.build.once,
        .unique = wants != .keys and step.op.build.unique,
        .listed = wants == .keys and step.op.keys.listed,
        .expects = if (wants == .keys) null else if (step.op.build.expects) |sealed|
            try (try sealed.from(step, products)).key_set.numbers()
        else
            null,
        .most = if (wants == .keys) .{} else step.op.build.most,
        .keys = keys,
        .key_slots = &.{},
        .computed = &.{},
        .wants = wants,
        .workers = &.{},
        .tile_arena = .init(alloc),
        .held = undefined,
    };
    errdefer store.tile_arena.deinit();
    const arena = store.tile_arena.allocator();
    store.key_slots = if (wants == .numbers) step.op.build.key_slots else none: {
        const slots = try arena.alloc(?usize, keys.len);
        @memset(slots, null);
        break :none slots;
    };
    std.debug.assert(store.key_slots.len == keys.len);
    for (store.key_slots) |slot| std.debug.assert(slot == null or std.mem.indexOfScalar(usize, store.holds, slot.?) != null);
    var computed: std.ArrayList(C.ProgramId) = .empty;
    for (keys, store.key_slots) |key, slot| if (slot == null) try computed.append(arena, key);
    store.computed = computed.items;
    const is_key = try arena.alloc(bool, store.holds.len + computed.items.len);
    @memset(is_key[0..store.holds.len], false);
    for (store.holds, is_key[0..store.holds.len]) |column, *is| for (store.key_slots) |slot| {
        if (slot == column) is.* = true;
    };
    @memset(is_key[store.holds.len..], true);
    store.held = try .init(alloc, workers, is_key);
    errdefer store.held.deinit();
    store.workers = try alloc.alloc(BuildStore.Worker, workers);
    for (store.workers, 0..) |*w, n| w.* = .{ .store = store, .n = n, .eval_memory = .of(alloc, lease.bytes, workers) };
    return stage.running(BuildStore, store);
}

// ---------------------------------------------------------------------------
// Probe step
// ---------------------------------------------------------------------------

/// A tile with fewer matches than one in so many lanes is left behind, and its matches go on in one of their own.
const sparse = 3;

/// Some columns of a pair of rows, by the side that they come from, each once.
const Sides = struct {
    this: []const usize,
    held: []const usize,

    fn of(a: Allocator, lists: []const []const C.ProbePlan.From) !Sides {
        var this: std.ArrayList(usize) = .empty;
        var held: std.ArrayList(usize) = .empty;
        for (lists) |columns| for (columns) |column| {
            const side, const slot = switch (column) {
                .this => |slot| .{ &this, slot },
                .held => |slot| .{ &held, slot },
            };
            if (std.mem.indexOfScalar(usize, side.items, slot) == null) try side.append(a, slot);
        };
        return .{ .this = this.items, .held = held.items };
    }
};

/// How large a probe's tiles may be, apart from the memory. Tests have smaller ones.
pub const Sizes = struct {
    /// So many pairs of rows go on at once.
    out: usize = default_out_cap,
    /// Up to so many held rows, a held column goes on as it is, with the rows' numbers as its codes. Whoever takes it may
    /// remember something for each code, and forgets that with the segment. So there mustn't be more than a small
    /// segment is worth.
    coded: usize = 1 << 16,
};

/// The values of a column that isn't in codes.
fn plainOf(column: C.Column) C.Plain {
    return switch (column.data) {
        .dictionary, .omitted => unreachable,
        inline else => |values, tag| @unionInit(C.Plain, @tagName(tag), values),
    };
}

/// Which lanes have a value in a column of the other side, if row `rows[i]` stands in lane `lanes[i]` and `found` says the
/// same lanes. The others are NULL if `nulls`.
fn presentIn(a: Allocator, valid: []const u64, lanes: []const u32, rows: []const u32, found: Bits, nulls: bool) ![]u64 {
    if (!nulls and valid.len == 0) return &.{};
    const present = try a.dupe(u64, found.words);
    if (valid.len > 0) for (lanes, rows) |lane, row| if (!R.valid(valid, row)) {
        present[lane >> 6] &= ~(@as(u64, 1) << @truncate(lane));
    };
    return present;
}

/// A column of the other side for a tile of `len` lanes: row `rows[i]` stands in lane `lanes[i]`, and `found` says the
/// same lanes. The others are NULL if `nulls`, and otherwise nobody looks at them.
fn fetchBeside(
    a: Allocator,
    column: C.Column,
    len: usize,
    lanes: []const u32,
    rows: []const u32,
    found: Bits,
    nulls: bool,
) !C.Column {
    return .{ .valid = try presentIn(a, column.valid, lanes, rows, found, nulls), .data = switch (column.data) {
        .omitted => unreachable,
        .dictionary => |its| .{ .dictionary = .{
            .values = its.values,
            .codes = try inLanes(u32, a, its.codes, len, lanes, rows),
            .id = its.id,
            .whole = its.whole,
        } },
        inline else => |values, tag| @unionInit(
            @FieldType(C.Column, "data"),
            @tagName(tag),
            try inLanes(std.meta.Elem(@TypeOf(values)), a, values, len, lanes, rows),
        ),
    } };
}

fn inLanes(comptime T: type, a: Allocator, values: []const T, len: usize, lanes: []const u32, rows: []const u32) ![]const T {
    const own = try a.alloc(T, len);
    if (lanes.len < len) @memset(own, if (T == C.Text) "" else std.mem.zeroes(T));
    for (lanes, rows) |lane, row| own[lane] = values[row];
    return own;
}

const ProbeStore = struct {
    const Reply = stage.Reply(@This());
    alloc: Allocator,
    lease_bytes: usize,
    evaluator: C.Evaluator,
    keys: []const C.ProgramId,
    /// The rest of the ON condition.
    also: ?C.ProgramId,
    /// By what a row stays, or null if it goes out with each that it finds. Then `nulls` says whether one that finds
    /// none goes out too.
    keeps: ?C.ProbePlan.When,
    nulls: bool,
    index: *const JoinIndex,
    /// See `Keys.fault`.
    fault: ?anyerror,
    out: []const C.ProbePlan.From,
    out_schema: C.Schema,
    /// What a pair of rows is made for: to test it with `also`, and to do that or put it out.
    tests: Sides,
    pairs: Sides,
    arena: std.heap.ArenaAllocator,
    out_cap: usize,
    /// Whether held columns go on as they are, see `Sizes`.
    coded: bool,
    /// Whether no row can go out twice. Then the tile itself goes on, and none of its columns is copied unless only few
    /// of its rows are left.
    once: bool,
    workers: []Worker,

    /// The columns that a pair of rows is made for.
    fn wanted(store: *const ProbeStore) Sides {
        return if (store.keeps == null) store.pairs else store.tests;
    }

    /// How many rows the tile has.
    fn kept(t: C.Tile) usize {
        if (t.keep.len == 0) return t.len;
        var n: usize = 0;
        for (t.keep) |word| n += @popCount(word);
        return n;
    }

    /// The same rows in a tile without gaps, if it has many. Where none is left out behind a join, all that stands
    /// beside it has a value or a NULL in every lane.
    fn closeUp(a: Allocator, t: C.Tile) !C.Tile {
        const n = kept(t);
        if (n == 0 or n >= t.len / sparse) return t;
        const lanes = try a.alloc(u32, n);
        var from: usize = 0;
        _ = R.nextBlock(t, &from, lanes);
        const columns = try a.alloc(C.Column, t.columns.len);
        for (t.columns, columns) |column, *to| to.* = try R.pick(a, column, lanes);
        return shortened(t, columns, lanes);
    }

    /// A tile of only these rows, side by side in these columns. They keep their order among all of the segment's, also
    /// if another part of the same tile gets shortened too.
    fn shortened(t: C.Tile, columns: []const C.Column, lanes: []const u32) C.Tile {
        var out = t;
        out.columns = columns;
        out.len = lanes.len;
        if (lanes.len > 0) out.first += lanes[0];
        out.keep = &.{};
        out.asked = &.{};
        return out;
    }

    pub const Worker = struct {
        store: *ProbeStore,
        out_probe: []usize,
        out_build: []?usize,
        cand_probe: []usize,
        cand_build: []usize,
        key_memory: Scratch,
        eval_memory: Scratch,
        /// Owns the most recently emitted tile buffers; cleared at the start of
        /// `emit()`, never in `finishTile()`, so the reply stays valid downstream.
        out_memory: Scratch,
        probe_key_cols: []C.Column = &.{},
        finder: Finder,
        entries: Entries,
        /// The tile at hand, and how many of its rows are through or `borrowed`.
        input: C.Tile = .{ .columns = &.{}, .len = 0 },
        done: usize = 0,
        /// Says which rows of it the part at hand has, if that isn't all of it.
        part_memory: Scratch,
        /// The part that rows are looked up for.
        borrowed: ?C.Tile = null,
        /// The pairs of `out_probe` and `out_build` that haven't gone out, and the part that they are of.
        pairs_of: C.Tile = .{ .columns = &.{}, .len = 0 },
        pairs_from: usize = 0,
        pairs_len: usize = 0,
        current_segment: ?u64 = null,
        out_ordinal: u64 = 0,
        /// The kept rows of the tile that are at hand, and those that found something.
        lanes: []const u32 = &.{},
        lane_room: [R.block]u32 = undefined,
        hits: Hits = .{},
        /// Where the next ones begin in the tile.
        next_lane: usize = 0,
        /// Which of the hits it is the turn of, how many of the rows it found are through, and whether any fits.
        at: usize = 0,
        match_idx: usize = 0,
        matched_any: bool = false,
        /// Which of `lanes`, if those without a hit go out too.
        lane_at: usize = 0,

        fn init(store: *ProbeStore, workers: usize) !Worker {
            const alloc = store.alloc;
            const cap = store.out_cap;
            const has_res = store.also != null;

            const out_probe = try alloc.alloc(usize, cap);
            errdefer alloc.free(out_probe);
            const out_build: []?usize = if (store.pairs.held.len > 0) try alloc.alloc(?usize, cap) else &.{};
            errdefer if (out_build.len > 0) alloc.free(out_build);
            const cand_probe: []usize = if (has_res) try alloc.alloc(usize, cap) else &.{};
            errdefer if (cand_probe.len > 0) alloc.free(cand_probe);
            const cand_build: []usize = if (has_res) try alloc.alloc(usize, cap) else &.{};
            errdefer if (cand_build.len > 0) alloc.free(cand_build);

            return .{
                .store = store,
                .out_probe = out_probe,
                .out_build = out_build,
                .cand_probe = cand_probe,
                .cand_build = cand_build,
                .part_memory = .of(alloc, store.lease_bytes, workers),
                .key_memory = .of(alloc, store.lease_bytes, workers),
                .eval_memory = .of(alloc, store.lease_bytes, workers),
                .out_memory = .of(alloc, store.lease_bytes, workers),
                .finder = .init(alloc, &store.index.keys, workers, store.lease_bytes),
                .entries = .init(alloc, workers, store.lease_bytes),
            };
        }

        fn deinit(w: *Worker) void {
            const alloc = w.store.alloc;
            if (w.out_probe.len > 0) alloc.free(w.out_probe);
            if (w.out_build.len > 0) alloc.free(w.out_build);
            if (w.cand_probe.len > 0) alloc.free(w.cand_probe);
            if (w.cand_build.len > 0) alloc.free(w.cand_build);
            w.finder.deinit();
            w.entries.deinit();
            w.part_memory.deinit();
            w.key_memory.deinit();
            w.eval_memory.deinit();
            w.out_memory.deinit();
        }

        /// It asks with the worker's own `finder`, which then knows what the codes of the tile's keys have found.
        pub fn lookup(w: *Worker) C.Lookup {
            const Of = struct {
                fn ask(ctx: *anyopaque, keys: []const C.Column, len: usize, segment: u64, keep_: []u64) anyerror!void {
                    const own: *Worker = @ptrCast(@alignCast(ctx));
                    const from = own.store;
                    if (from.fault) |err| return if (std.mem.allEqual(u64, keep_, 0)) {} else err;
                    return own.finder.keepThere(keys, len, segment, keep_, &own.lane_room, &own.hits);
                }
            };
            return .{ .ctx = w, .ask = Of.ask };
        }

        pub fn tile(w: *Worker, input: C.Tile) !Reply {
            if (w.flow() == .more) return error.TileStillInProgress;
            const store = w.store;
            for (store.out, store.out_schema) |from, field| if (from == .this) {
                const columns = input.columns;
                if (from.this >= columns.len or R.columnType(columns[from.this]) != field.lane()) return error.SchemaMismatch;
            };
            if (w.current_segment == null or w.current_segment.? != input.segment) {
                w.current_segment = input.segment;
                w.out_ordinal = 0;
            }

            if (store.fault) |err| return if (hasKept(input)) err else .{};
            w.input = input;
            w.done = 0;
            return w.more();
        }

        /// The rest of the tile, or as much of that as there is room for and doesn't fail. A row fails the query only if
        /// it is wanted, and the rows before it can be enough. So they go out first.
        pub fn more(w: *Worker) !Reply {
            if (w.pairs_from < w.pairs_len) return w.somePairs();
            if (w.borrowed == null) {
                var n = w.input.len - w.done;
                if (n == 0) return .{};
                while (true) {
                    w.part_memory.clear();
                    const some = try R.part(w.part_memory.allocator(), w.input, w.done, n);
                    const reply = w.begin(some) catch |err| {
                        if (err == error.OutOfMemory or n <= 1) return err;
                        n /= 2;
                        continue;
                    };
                    w.done += n;
                    if (reply) |all| return .{ .output = all.output, .flow = w.flow() };
                    break;
                }
            }
            return w.step();
        }

        /// Whether something of the tile is left.
        fn flow(w: *const Worker) Reply.Flow {
            return if (w.pairs_from < w.pairs_len or w.borrowed != null or w.done < w.input.len) .more else .next;
        }

        /// Work out the keys of these rows. All that comes of them, if each goes out once at most, or else null, and then
        /// `step` has the pairs.
        fn begin(w: *Worker, input: C.Tile) !?Reply {
            const store = w.store;
            if (store.once) w.out_memory.clear();
            const t = if (store.once and store.nulls) try closeUp(w.out_memory.allocator(), input) else input;
            // With nothing to compare them with, nobody asks for the keys, and none of them can fail.
            if (store.index.row_count == 0) return try w.withPartners(w.out_memory.allocator(), t, &.{}, &.{});
            w.key_memory.clear();
            const key_scratch: C.Lease = .{
                .allocator = w.key_memory.allocator(),
                .bytes = store.lease_bytes,
            };
            const pkeys = try key_scratch.allocator.alloc(C.Column, store.keys.len);
            for (store.keys, pkeys) |kid, *dst| {
                dst.* = try store.evaluator.eval(kid, t, key_scratch);
            }

            w.probe_key_cols = pkeys;
            try w.finder.start(pkeys, t.len, t.segment);
            if (store.once) return try w.passOn(t);
            w.borrowed = t;
            w.next_lane = 0;
            w.lanes = &.{};
            w.lane_at = 0;
            w.hits.len = 0;
            w.at = 0;
            return null;
        }

        pub fn endSegment(w: *Worker, _: u64, _: ?C.Rest) !Reply {
            w.current_segment = null;
            w.out_ordinal = 0;
            return .{};
        }

        /// The rest of the ON condition for probe row `p_row` and the first of the `n` build rows in `cand_build` from
        /// `at` on: for all of them, or for as many as come before one that it fails for. Those can be enough.
        fn askPairs(w: *Worker, t: C.Tile, p_row: usize, at: usize, n: usize) !struct { passes: C.Column, len: usize } {
            var some = n;
            while (true) {
                const passes = w.evalResidualBatch(t, p_row, w.cand_build[at..][0..some]) catch |err| {
                    if (err == error.OutOfMemory or some <= 1) return err;
                    some /= 2;
                    continue;
                };
                return .{ .passes = passes, .len = some };
            }
        }

        /// The same for all of these build rows, or an error.
        fn evalResidualBatch(w: *Worker, t: C.Tile, p_row: usize, build: []const usize) !C.Column {
            const store = w.store;
            const n = build.len;
            @memset(w.cand_probe[0..n], p_row);
            w.eval_memory.clear();
            const a = w.eval_memory.allocator();
            const row = try w.pairOf(a, t);
            const held = store.index.payload_tile.columns;
            for (store.tests.this) |slot| row[slot] = try gather(a, t.columns[slot], w.cand_probe[0..n]);
            for (store.tests.held) |slot| row[t.columns.len + slot] = try gather(a, held[slot], build);
            const cand_tile: C.Tile = .{ .columns = row, .len = n, .segment = t.segment };
            return store.evaluator.eval(store.also.?, cand_tile, .{
                .allocator = a,
                .bytes = store.lease_bytes,
            });
        }

        /// The columns of a pair of rows: those of `t` and after them the held ones. Nothing is in them yet.
        fn pairOf(w: *const Worker, a: Allocator, t: C.Tile) ![]C.Column {
            const row = try a.alloc(C.Column, t.columns.len + w.store.index.payload_tile.columns.len);
            @memset(row, .{ .data = .omitted });
            return row;
        }

        /// Those of them that go on. The first `width` are this side's.
        fn goesOn(w: *const Worker, a: Allocator, row: []const C.Column, width: usize) ![]const C.Column {
            const out = try a.alloc(C.Column, w.store.out.len);
            for (out, w.store.out) |*column, from| column.* = switch (from) {
                .this => |slot| row[slot],
                .held => |slot| row[width + slot],
            };
            return out;
        }

        fn anyPasses(w: *Worker, t: C.Tile, p_row: usize, n: usize) !bool {
            var at: usize = 0;
            while (at < n) {
                const some = try w.askPairs(t, p_row, at, n - at);
                for (0..some.len) |i| if (try residualTrue(some.passes, i)) return true;
                at += some.len;
            }
            return false;
        }

        /// True if any candidate build row passes the optional residual predicate.
        fn hasPassingMatch(w: *Worker, t: C.Tile, p_row: usize, found: Found) !bool {
            if (w.store.also == null) return found.len > 0;
            var m: usize = 0;
            while (m < found.len) {
                const n = @min(w.store.out_cap, found.len - m);
                for (w.cand_build[0..n], found.first + m..) |*row, place| row.* = w.store.index.rows.at(place);
                if (try w.anyPasses(t, p_row, n)) return true;
                m += n;
            }
            return false;
        }

        /// SQL NOT IN semantics: empty build keeps all rows; non-NULL build and
        /// probe use hash lookup; otherwise any row matching non-NULL columns
        /// (with NULL treated as wildcard) and passing the residual eliminates it.
        fn notInEliminated(w: *Worker, t: C.Tile, p_row: usize, found: Found) !bool {
            const store = w.store;
            const index = store.index;
            if (index.row_count == 0) return false;
            const whole = for (w.probe_key_cols) |key| {
                if (!R.valid(key.valid, p_row)) break false;
            } else true;
            if (!index.keys.hasNull() and whole) return w.hasPassingMatch(t, p_row, found);
            if (store.also == null) {
                if (store.keys.len == 1 and index.keys.hasNull()) return true;
                for (0..index.row_count) |br| {
                    if (index.tupleMayEqual(w.probe_key_cols, p_row, br)) return true;
                }
                return false;
            }
            var b_idx: usize = 0;
            while (b_idx < index.row_count) {
                var bn: usize = 0;
                while (b_idx < index.row_count and bn < store.out_cap) : (b_idx += 1) {
                    if (index.tupleMayEqual(w.probe_key_cols, p_row, b_idx)) {
                        w.cand_build[bn] = b_idx;
                        bn += 1;
                    }
                }
                if (try w.anyPasses(t, p_row, bn)) return true;
            }
            return false;
        }

        fn emit(w: *Worker, t: C.Tile, out_len: usize) !Reply {
            w.pairs_of = t;
            w.pairs_from = 0;
            w.pairs_len = out_len;
            if (out_len == 0) return .{ .flow = w.flow() };
            return w.somePairs();
        }

        /// All pairs that are left, or the first of them if one fails.
        fn somePairs(w: *Worker) !Reply {
            var n = w.pairs_len - w.pairs_from;
            while (true) {
                const out = w.pairsOut(w.pairs_of, w.pairs_from, n) catch |err| {
                    if (err == error.OutOfMemory or n <= 1) return err;
                    n /= 2;
                    continue;
                };
                w.pairs_from += n;
                w.out_ordinal = try std.math.add(u64, w.out_ordinal, n);
                return .{ .output = if (out) |some| .{ .tile = some } else null, .flow = w.flow() };
            }
        }

        /// So many pairs as a tile. Null if none of them goes on.
        fn pairsOut(w: *Worker, t: C.Tile, from_pair: usize, out_len: usize) !?C.Tile {
            const store = w.store;
            const out_probe = w.out_probe[from_pair..][0..out_len];
            w.out_memory.clear();
            const a = w.out_memory.allocator();
            const width = t.columns.len;
            const row = try w.pairOf(a, t);
            for (store.pairs.this) |slot| row[slot] = try gather(a, t.columns[slot], out_probe);
            if (store.pairs.held.len > 0) {
                const out_build = w.out_build[from_pair..][0..out_len];
                const held = store.index.payload_tile.columns;
                const rows = try a.alloc(usize, out_len);
                const all = for (out_build, rows) |from, *to| {
                    to.* = from orelse break false;
                } else true;
                for (store.pairs.held) |slot| row[width + slot] = if (all)
                    try gather(a, held[slot], rows)
                else
                    try gather(a, held[slot], out_build);
            }
            var out: C.Tile = .{ .columns = row, .len = out_len, .segment = t.segment, .first = w.out_ordinal };
            mark(.join_pairs, out_len);
            if (!store.nulls) if (store.also) |condition| {
                const fits: Bits = try .init(a, out_len);
                fits.others(out);
                try w.onlyTrue(condition, out, fits);
                out.keep = fits.keep(out_len) orelse return null;
            };
            out.columns = try w.goesOn(a, row, width);
            return out;
        }

        fn finishTile(w: *Worker, t: C.Tile, out_len: usize) !Reply {
            w.borrowed = null;
            w.probe_key_cols = &.{};
            w.key_memory.clear();
            w.eval_memory.clear();
            return w.emit(t, out_len);
        }

        /// For a join in which no row goes out twice.
        fn passOn(w: *Worker, t: C.Tile) !Reply {
            defer {
                w.probe_key_cols = &.{};
                w.key_memory.clear();
            }
            const store = w.store;
            const a = w.out_memory.allocator();
            if (store.keeps == .not_in or !store.index.alone()) return w.askEach(a, t);

            const most = kept(t);
            const keys = w.probe_key_cols;
            const held = store.index.payload_tile.columns;
            const slots = store.wanted().held;
            if (keys.len == 1) if (try w.entries.of(keys[0], most, t.segment, &w.finder, &w.hits, held, slots)) |codes|
                return w.byEntry(a, t, codes);

            const fetches = store.pairs.held.len > 0;
            const lanes = try a.alloc(u32, most);
            const rows = try a.alloc(u32, if (fetches) most else 0);
            var n: usize = 0;
            var from: usize = 0;
            while (R.nextBlock(t, &from, &w.lane_room)) |some| {
                mark(.join_passes_on, some.each.len);
                w.finder.find(if (fetches) .numbers else .keys, some, &w.hits);
                const found = w.hits.len;
                @memcpy(lanes[n..][0..found], w.hits.lanes[0..found]);
                if (fetches) for (rows[n..][0..found], w.hits.numbers[0..found]) |*row, number| {
                    row.* = store.index.rows.firstOf(number);
                };
                n += found;
            }
            return w.withPartners(a, t, lanes[0..n], if (fetches) rows[0..n] else &.{});
        }

        /// The same if it is known what each entry of the key's dictionary has found.
        fn byEntry(w: *Worker, a: Allocator, t: C.Tile, codes: block.Codes) !Reply {
            mark(.join_by_entry, t.len);
            const store = w.store;
            const width = t.columns.len;
            const pairs = store.wanted();
            const found = try w.entries.rowsThatFound(a, codes, t);
            const row = try w.pairOf(a, t);
            @memcpy(row[0..width], t.columns);
            for (pairs.held) |slot| row[width + slot] = try w.entries.beside(a, slot, codes, found, store.nulls);

            var there = t;
            there.keep = found.words;
            const n = kept(there);
            if (n == 0 or pairs.held.len == 0 or store.nulls or n >= t.len / sparse) return w.paired(a, t, row, t, found, null);
            mark(.join_picks_few, n);
            const lanes = try a.alloc(u32, n);
            var from: usize = 0;
            _ = R.nextBlock(there, &from, lanes);
            for (pairs.this) |slot| row[slot] = try R.pick(a, row[slot], lanes);
            for (pairs.held) |slot| row[width + slot] = try R.pick(a, row[width + slot], lanes);
            const only = shortened(t, row, lanes);
            return w.paired(a, t, row, only, try .of(a, only), lanes);
        }

        /// Each row by itself, since it can find many or its key may be NULL.
        fn askEach(w: *Worker, a: Allocator, t: C.Tile) !Reply {
            const fits: Bits = try .init(a, t.len);
            var from: usize = 0;
            while (R.nextBlock(t, &from, &w.lane_room)) |some| {
                mark(.join_passes_on, some.each.len);
                w.finder.find(.numbers, some, &w.hits);
                w.at = 0;
                for (some.each) |lane| {
                    const found = w.foundBy(lane);
                    const yes = if (w.store.keeps == .not_in)
                        try w.notInEliminated(t, lane, found)
                    else
                        try w.hasPassingMatch(t, lane, found);
                    if (yes) fits.set(lane);
                }
            }
            return w.keep(a, t, fits);
        }

        /// The tile, but of its rows only those that found something, or only the others.
        fn keep(w: *Worker, a: Allocator, t: C.Tile, found: Bits) !Reply {
            if (w.store.keeps.? != .there) found.others(t);
            var out = t;
            out.passed_filter = null;
            out.keep = found.keep(t.len) orelse return .{};
            out.columns = try w.goesOn(a, t.columns, t.columns.len);
            return .{ .output = .{ .tile = out } };
        }

        /// Row `rows[i]` is what lane `lanes[i]` found, unless nobody reads anything of it. It stands beside it, in this
        /// tile or in one with only these.
        fn withPartners(w: *Worker, a: Allocator, t: C.Tile, lanes: []const u32, rows: []const u32) !Reply {
            const store = w.store;
            const width = t.columns.len;
            const held = store.index.payload_tile.columns;
            const pairs = store.wanted();
            const few = pairs.held.len > 0 and !store.nulls and lanes.len < t.len / sparse;

            const row = try w.pairOf(a, t);
            var out = t;
            if (few) {
                mark(.join_picks_few, lanes.len);
                for (pairs.this) |slot| row[slot] = try R.pick(a, t.columns[slot], lanes);
                out = shortened(t, row, lanes);
            } else @memcpy(row[0..width], t.columns);
            const fits: Bits = try .init(a, out.len);
            if (few) fits.others(out) else fits.setAll(lanes);
            const by_row = store.coded and for (pairs.held) |slot| {
                if (held[slot].data != .dictionary) break true;
            } else false;
            const codes = if (few or !by_row or lanes.len == t.len) rows else try rowsInLanes(a, t.len, lanes, rows);
            for (pairs.held) |slot| {
                const column = held[slot];
                if (!by_row or column.data == .dictionary) {
                    row[width + slot] = if (few)
                        try R.pick(a, column, rows)
                    else
                        try fetchBeside(a, column, t.len, lanes, rows, fits, store.nulls);
                    continue;
                }
                mark(.join_hands_on_codes, lanes.len);
                const present = if (few)
                    (try R.pick(a, .{ .valid = column.valid, .data = .omitted }, rows)).valid
                else
                    try presentIn(a, column.valid, lanes, rows, fits, store.nulls);
                // The rows that are held stay the same all the time, so any name will do.
                row[width + slot] = .{ .valid = present, .data = .{
                    .dictionary = .{ .values = plainOf(column), .codes = codes, .id = 0 },
                } };
            }
            return w.paired(a, t, row, out, fits, if (few) lanes else null);
        }

        /// The rows of `t` that found one, as `fits` says, each with what it found in `row`. They go on if the rest of
        /// the condition is true too. `lanes` is a tile with the lanes that `row` is for: those of `t`, or only the ones in
        /// `picked`.
        fn paired(w: *Worker, a: Allocator, t: C.Tile, row: []const C.Column, lanes: C.Tile, fits: Bits, picked: ?[]const u32) !Reply {
            const store = w.store;
            const width = t.columns.len;
            var out = lanes;
            out.passed_filter = null;
            if (store.also) |condition| {
                out.columns = row;
                out.keep = fits.words;
                try w.onlyTrue(condition, out, fits);
                if (store.nulls) for (store.wanted().held) |slot| {
                    for (@constCast(row[width + slot].valid[0..fits.words.len]), fits.words) |*valid, word| valid.* &= word;
                };
            }
            if (store.keeps != null) {
                const few = picked orelse return w.keep(a, t, fits);
                const stay: Bits = try .init(a, t.len);
                for (few, 0..) |lane, i| if (R.valid(fits.words, i)) stay.set(lane);
                return w.keep(a, t, stay);
            }
            out.keep = if (store.nulls) t.keep else fits.keep(out.len) orelse return .{};
            out.columns = try w.goesOn(a, row, width);
            return .{ .output = .{ .tile = out } };
        }

        fn rowsInLanes(a: Allocator, len: usize, lanes: []const u32, rows: []const u32) ![]const u32 {
            const codes = try a.alloc(u32, len);
            @memset(codes, 0);
            for (lanes, rows) |lane, row| codes[lane] = row;
            return codes;
        }

        /// Which rows of a tile of pairs the rest of the condition is true for. Only those keep their bit.
        fn onlyTrue(w: *Worker, condition: C.ProgramId, pairs: C.Tile, fits: Bits) !void {
            if (fits.none()) return;
            w.eval_memory.clear();
            const scratch: C.Lease = .{ .allocator = w.eval_memory.allocator(), .bytes = w.store.lease_bytes };
            const column = try w.store.evaluator.eval(condition, pairs, scratch);
            for (fits.words, 0..) |*word, at| {
                var left = word.*;
                while (left != 0) : (left &= left - 1) {
                    const bit = @ctz(left);
                    if (!try residualTrue(column, at * 64 + bit)) word.* &= ~(@as(u64, 1) << @intCast(bit));
                }
            }
        }

        /// What this row found, if rows are asked about in order. `at` goes on to the next hit.
        fn foundBy(w: *Worker, lane: u32) Found {
            if (w.at == w.hits.len or w.hits.lanes[w.at] != lane) return .{};
            defer w.at += 1;
            return w.store.index.rows.of(w.hits.numbers[w.at]);
        }

        fn step(w: *Worker) !Reply {
            const store = w.store;
            const t = w.borrowed.?;
            var out_len: usize = 0;
            while (true) {
                const through = if (store.nulls) w.lane_at == w.lanes.len else w.at == w.hits.len;
                if (through) {
                    const lanes = R.nextBlock(t, &w.next_lane, &w.lane_room) orelse return w.finishTile(t, out_len);
                    w.finder.find(.numbers, lanes, &w.hits);
                    w.lanes = lanes.each;
                    w.lane_at = 0;
                    w.at = 0;
                    w.match_idx = 0;
                    w.matched_any = false;
                }
                // If a row fails, those before it go out first. It is asked again when somebody wants more.
                const all = if (store.nulls) w.pairOrPad(t, &out_len) catch |err| all: {
                    if (err == error.OutOfMemory or out_len == 0) return err;
                    break :all false;
                } else w.pairAll(&out_len);
                if (!all) return w.emit(t, out_len);
            }
        }

        inline fn pair(w: *Worker, out_len: *usize, row: u32, build: ?u32) void {
            w.out_probe[out_len.*] = row;
            if (w.out_build.len > 0) w.out_build[out_len.*] = if (build) |held| held else null;
            out_len.* += 1;
        }

        /// Each hit at hand with each row that it found. False if there is no more room and some are left.
        fn pairAll(w: *Worker, out_len: *usize) bool {
            var n = out_len.*;
            defer out_len.* = n;
            var from = w.match_idx;
            const held = &w.store.index.rows;
            const numbers = w.hits.numbers[0..w.hits.len];
            for (w.at..numbers.len) |at| {
                if (at + ahead < numbers.len) held.fetch(numbers[at + ahead]);
                const found = held.of(numbers[at]);
                for (from..found.len) |match| {
                    if (n == w.out_probe.len) {
                        w.at = at;
                        w.match_idx = match;
                        return false;
                    }
                    w.pair(&n, w.hits.lanes[at], held.at(found.first + match));
                }
                from = 0;
            }
            w.at = numbers.len;
            w.match_idx = 0;
            return true;
        }

        /// Each row at hand with those that it found and that the rest of the condition is true for, or alone if there
        /// is none. False if there is no more room and some are left.
        fn pairOrPad(w: *Worker, t: C.Tile, out_len: *usize) !bool {
            while (w.lane_at < w.lanes.len) {
                const row = w.lanes[w.lane_at];
                const hit = w.at < w.hits.len and w.hits.lanes[w.at] == row;
                if (hit and !try w.pairSome(t, row, w.store.index.rows.of(w.hits.numbers[w.at]), out_len)) return false;
                if (!w.matched_any) {
                    if (out_len.* == w.store.out_cap) return false;
                    w.pair(out_len, row, null);
                }
                w.at += @intFromBool(hit);
                w.lane_at += 1;
                w.match_idx = 0;
                w.matched_any = false;
            }
            return true;
        }

        /// One row with what it found from `match_idx` on.
        fn pairSome(w: *Worker, t: C.Tile, row: u32, found: Found, out_len: *usize) !bool {
            const held = &w.store.index.rows;
            while (w.match_idx < found.len) {
                var n = @min(w.store.out_cap - out_len.*, found.len - w.match_idx);
                if (n == 0) return false;
                const first = found.first + w.match_idx;
                const passes: ?C.Column = if (w.store.also == null) null else column: {
                    for (w.cand_build[0..n], first..) |*build, place| build.* = held.at(place);
                    const some = try w.askPairs(t, row, 0, n);
                    n = some.len;
                    break :column some.passes;
                };
                for (first..first + n, 0..) |place, i| {
                    if (passes) |column| if (!try residualTrue(column, i)) continue;
                    w.matched_any = true;
                    w.pair(out_len, row, held.at(place));
                }
                w.match_idx += n;
            }
            return true;
        }
    };

    pub fn deinit(s: *ProbeStore) void {
        for (s.workers) |*w| w.deinit();
        if (s.workers.len > 0) s.alloc.free(s.workers);
        s.arena.deinit();
        s.alloc.destroy(s);
    }
};

pub fn startProbe(
    step: C.Step,
    products: []const C.Product,
    lease: C.Lease,
    workers: usize,
    evaluator: C.Evaluator,
) anyerror!C.RunningStep {
    return startProbeWith(step, products, lease, workers, evaluator, .{});
}

pub fn startProbeWith(
    step: C.Step,
    products: []const C.Product,
    lease: C.Lease,
    workers: usize,
    evaluator: C.Evaluator,
    sizes: Sizes,
) anyerror!C.RunningStep {
    const plan = switch (step.op) {
        .probe => |p| p,
        else => return error.UnexpectedStepOp,
    };
    if (workers == 0) return error.ZeroWorkers;
    if (sizes.out == 0) return error.ZeroOutputCap;

    const table = switch (plan.does) {
        .keep => return error.UnexpectedStepOp, // see join_keep.zig
        inline .keep_if, .pair => |does| does.table,
    };
    const matches = try table.from(step, products);
    const index: *const JoinIndex = .of(matches);
    if (plan.out.len != step.schema.len) return error.SchemaMismatch;
    for (plan.out, step.schema) |from, field| if (from == .held) {
        if (plan.does != .pair or from.held >= index.schema.len) return error.SchemaMismatch;
        if (index.schema[from.held].lane() != field.lane()) return error.SchemaMismatch;
    };

    const alloc = lease.allocator;
    const store = try alloc.create(ProbeStore);
    errdefer alloc.destroy(store);
    store.* = .{
        .alloc = alloc,
        .lease_bytes = lease.bytes,
        .evaluator = evaluator,
        .keys = plan.keys,
        .also = plan.also(),
        .keeps = if (plan.does == .keep_if) plan.does.keep_if.when else null,
        .nulls = plan.does == .pair and plan.does.pair.unmatched == .nulls,
        .index = index,
        .fault = matches.keys.fault,
        .out = plan.out,
        .out_schema = step.schema,
        .tests = undefined,
        .pairs = undefined,
        .arena = .init(alloc),
        .out_cap = sizes.out,
        .coded = index.row_count <= sizes.coded,
        .once = plan.does == .keep_if or index.alone(),
        .workers = &.{},
    };
    errdefer store.arena.deinit();
    store.tests = try .of(store.arena.allocator(), &.{plan.reads});
    store.pairs = try .of(store.arena.allocator(), &.{ plan.out, plan.reads });
    store.workers = try alloc.alloc(ProbeStore.Worker, workers);
    var built: usize = 0;
    errdefer {
        for (store.workers[0..built]) |*w| w.deinit();
        alloc.free(store.workers);
    }
    for (store.workers) |*w| {
        w.* = try ProbeStore.Worker.init(store, workers);
        built += 1;
    }
    return stage.running(ProbeStore, store);
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const test_io = std.Io.Threaded.global_single_threaded.io();

/// Thread-safe bounded allocator used only by multi-threaded tests here.
/// Real steps receive an already thread-safe lease allocator from the driver.
const BudgetLease = struct {
    backing: Allocator,
    mutex: std.Io.Mutex = .init,
    limit: usize,
    used: usize = 0,
    peak: usize = 0,

    fn lease(self: *BudgetLease) C.Lease {
        return .{ .allocator = .{ .ptr = self, .vtable = &vtable }, .bytes = self.limit };
    }

    const vtable: Allocator.VTable = .{
        .alloc = allocFn,
        .resize = resizeFn,
        .remap = remapFn,
        .free = freeFn,
    };

    fn allocFn(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(test_io);
        defer self.mutex.unlock(test_io);
        if (self.used > self.limit or len > self.limit - self.used) return null;
        const p = self.backing.rawAlloc(len, alignment, ret) orelse return null;
        self.used += len;
        self.peak = @max(self.peak, self.used);
        return p;
    }

    fn resizeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(test_io);
        defer self.mutex.unlock(test_io);
        if (new_len > buf.len and new_len - buf.len > self.limit - self.used) return false;
        if (!self.backing.rawResize(buf, alignment, new_len, ret)) return false;
        self.used = self.used - buf.len + new_len;
        self.peak = @max(self.peak, self.used);
        return true;
    }

    fn remapFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(test_io);
        defer self.mutex.unlock(test_io);
        if (new_len > buf.len and new_len - buf.len > self.limit - self.used) return null;
        const p = self.backing.rawRemap(buf, alignment, new_len, ret) orelse return null;
        self.used = self.used - buf.len + new_len;
        self.peak = @max(self.peak, self.used);
        return p;
    }

    fn freeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *BudgetLease = @ptrCast(@alignCast(ctx));
        self.mutex.lockUncancelable(test_io);
        defer self.mutex.unlock(test_io);
        self.backing.rawFree(buf, alignment, ret);
        self.used -= buf.len;
    }
};

/// Fresh and grown heap bytes are 0xFF, so a validity bitmap that forgets to
/// clear new words cannot pass by luck.
const FillAllocator = struct {
    backing: Allocator,

    fn allocator(self: *FillAllocator) Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable: Allocator.VTable = .{
        .alloc = allocFn,
        .resize = resizeFn,
        .remap = remapFn,
        .free = freeFn,
    };

    fn allocFn(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const self: *FillAllocator = @ptrCast(@alignCast(ctx));
        const p = self.backing.rawAlloc(len, alignment, ret) orelse return null;
        @memset(p[0..len], 0xFF);
        return p;
    }

    fn resizeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const self: *FillAllocator = @ptrCast(@alignCast(ctx));
        if (!self.backing.rawResize(buf, alignment, new_len, ret)) return false;
        if (new_len > buf.len) @memset(buf.ptr[buf.len..new_len], 0xFF);
        return true;
    }

    fn remapFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const self: *FillAllocator = @ptrCast(@alignCast(ctx));
        const p = self.backing.rawRemap(buf, alignment, new_len, ret) orelse return null;
        if (new_len > buf.len) @memset(p[buf.len..new_len], 0xFF);
        return p;
    }

    fn freeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const self: *FillAllocator = @ptrCast(@alignCast(ctx));
        @memset(buf, 0xFF);
        self.backing.rawFree(buf, alignment, ret);
    }
};

const TestEval = struct {
    /// Program ids:
    /// 0..99   -> direct column passthrough (`tile.columns[id]`)
    /// 100+c   -> `int(tile.columns[c]) + 1` (computed join key)
    /// 200     -> residual: `col[1] < col[3]`
    /// 201     -> residual: `col[1] == col[3]`
    /// 202     -> residual: `col[1] > 1000`
    /// 203     -> residual: `col[1] >= col[3]`
    fn evalFn(_: *const anyopaque, program: C.ProgramId, tile: C.Tile, scratch: C.Lease) anyerror!C.Column {
        const id = program.index();
        if (id < 100) return tile.columns[id];
        if (id < 200) {
            const ci = id - 100;
            const src = tile.columns[ci];
            const out = try scratch.allocator.alloc(i64, tile.len);
            const valid_bits = try scratch.allocator.alloc(u64, (tile.len + 63) / 64);
            @memset(valid_bits, 0);
            var has_null = false;
            for (0..tile.len) |r| {
                if (!R.valid(tile.keep, r)) continue;
                if (R.value(src, r)) |v| {
                    valid_bits[r >> 6] |= @as(u64, 1) << @truncate(r);
                    out[r] = v.int + 1;
                } else {
                    has_null = true;
                    out[r] = 0;
                }
            }
            return .{ .valid = if (has_null) valid_bits else &.{}, .data = .{ .int = out } };
        }
        const out = try scratch.allocator.alloc(bool, tile.len);
        for (0..tile.len) |r| {
            const a = R.value(tile.columns[1], r);
            const b = R.value(tile.columns[3], r);
            out[r] = switch (id) {
                200 => if (a != null and b != null) a.?.int < b.?.int else false,
                201 => if (a != null and b != null) a.?.int == b.?.int else false,
                202 => if (a != null) a.?.int > 1000 else false,
                203 => if (a != null and b != null) a.?.int >= b.?.int else false,
                else => return error.UnknownProgram,
            };
        }
        return .{ .data = .{ .boolean = out } };
    }

    fn evaluator() C.Evaluator {
        const S = struct {
            var tag: u8 = 0;
        };
        return .{ .ctx = &S.tag, .evaluate = evalFn };
    }
};

/// The probe of a join that has all rows of its other side, sealed by step 0. All columns of both go on.
fn probeOf(comptime this: usize, comptime held: usize, kind: C.Join.Kind, keys: []const C.ProgramId, also: ?C.ProgramId) C.Step.Op {
    const out = comptime out: {
        var all: [this + held]C.ProbePlan.From = undefined;
        for (0..this) |slot| all[slot] = .{ .this = slot };
        for (0..held) |slot| all[this + slot] = .{ .held = slot };
        break :out all;
    };
    const table: C.Sealed(C.Matches) = .{ .step = .of(0) };
    const does: C.ProbePlan.Does = switch (kind) {
        .inner => .{ .pair = .{ .table = table, .unmatched = .drop, .also = also } },
        .left => .{ .pair = .{ .table = table, .unmatched = .nulls, .also = also } },
        .semi => .{ .keep_if = .{ .table = table, .when = .there, .also = also } },
        .anti => .{ .keep_if = .{ .table = table, .when = .not_there, .also = also } },
        .not_in => .{ .keep_if = .{ .table = table, .when = .not_in, .also = also } },
    };
    // Those that the programs from 200 on read.
    const reads: []const C.ProbePlan.From = &.{ .{ .this = 1 }, .{ .held = 1 } };
    return .{ .probe = .{ .keys = keys, .does = does, .out = &out, .reads = if (also == null) &.{} else reads } };
}

fn driveWorkerTile(w: C.StepWorker, tile: C.Tile, out: *R.RowSet) !void {
    var reply = try w.tile(w.ctx, tile);
    if (reply.output) |o| _ = try out.append(o.tile);
    while (reply.flow == .more) {
        reply = try w.more(w.ctx);
        if (reply.output) |o| _ = try out.append(o.tile);
    }
    if (reply.flow == .not_proven) return error.UnexpectedNotProven;
}

fn sortedPerm(alloc: Allocator, set: *const R.RowSet) ![]usize {
    const perm = try alloc.alloc(usize, set.len);
    for (perm, 0..) |*slot, i| slot.* = i;
    const Ctx = struct {
        positions: []const C.Position,
        fn lt(ctx: @This(), a: usize, b: usize) bool {
            return ctx.positions[a].before(ctx.positions[b]);
        }
    };
    std.mem.sort(usize, perm, Ctx{ .positions = set.positions.items }, Ctx.lt);
    return perm;
}

fn expectRowSetsEqual(alloc: Allocator, a: *const R.RowSet, b: *const R.RowSet) !void {
    try std.testing.expectEqual(a.len, b.len);
    try std.testing.expectEqual(a.cols.len, b.cols.len);
    const pa = try sortedPerm(alloc, a);
    defer alloc.free(pa);
    const pb = try sortedPerm(alloc, b);
    defer alloc.free(pb);
    const sa: R.Source = .{ .set = a };
    const sb: R.Source = .{ .set = b };
    for (pa, pb) |ia, ib| {
        try std.testing.expectEqual(a.positions.items[ia].segment, b.positions.items[ib].segment);
        try std.testing.expectEqual(a.positions.items[ia].row, b.positions.items[ib].row);
        try std.testing.expect(R.equal(sa, ia, sb, ib, .equal));
    }
}

/// Programs below 100 are columns. 100 + c is COALESCE(c, -1), which hands back the column's own memory if no value is
/// missing in a tile.
const Filled = struct {
    const evaluator: C.Evaluator = .{ .ctx = undefined, .evaluate = eval };

    fn eval(_: *const anyopaque, program: C.ProgramId, tile: C.Tile, scratch: C.Lease) anyerror!C.Column {
        const column = tile.columns[program.index() % 100];
        if (program.index() < 100 or column.valid.len == 0) return column;
        const out = try scratch.allocator.dupe(i64, column.data.int);
        for (out, 0..) |*value, lane| if (!C.isSet(column.valid, lane)) {
            value.* = -1;
        };
        return .{ .data = .{ .int = out } };
    }
};

test "join: a key is a column if the plan says so, not if it looks like one in a worker's first tile" {
    const t = std.testing;
    const held: C.Schema = &.{
        .{ .name = "a", .meaning = .{ .int = .{} } },
        .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "n", .meaning = .{ .int = .{} } },
    };
    const sevens: C.Column = .{ .data = .{ .int = &.{ 7, 7, 7, 7 } } };
    const whole: C.Column = .{ .data = .{ .int = &.{ 1, 2, 3 } } };
    const gaps: C.Column = .{ .valid = &.{0b110}, .data = .{ .int = &.{ 0, 2, 5 } } };
    for ([_]bool{ false, true }) |gaps_first| for ([_]usize{ 1, 2 }) |workers| {
        const build = try startBuild(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = held,
            .op = .{ .build = .{ .keys = &.{ .of(0), .of(101) }, .holds = &.{ 0, 1, 2 }, .key_slots = &.{ 0, null } } },
        }, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, workers, Filled.evaluator);
        defer build.deinit(build.ctx);
        for (0..2) |segment| {
            const with_gaps = (segment == 0) == gaps_first;
            const w = build.worker(build.ctx, segment % workers);
            _ = try w.tile(w.ctx, .{ .segment = segment, .len = 3, .columns = &.{
                sevens,
                if (with_gaps) gaps else whole,
                .{ .data = .{ .int = if (with_gaps) &.{ 4, 5, 6 } else &.{ 1, 2, 3 } } },
            } });
        }
        const table = (try build.seal(build.ctx)).sealed;

        const probe = try startProbe(.{
            .relation = .of(1),
            .inputs = &.{.of(0)},
            .schema = &(held[0..2].* ++ held[0..3].*),
            .op = probeOf(2, 3, .inner, &.{ .of(0), .of(1) }, null),
        }, &.{table}, .{ .allocator = t.allocator, .bytes = 1 << 20 }, 1, Filled.evaluator);
        defer probe.deinit(probe.ctx);
        var out = try R.RowSet.initSchema(t.allocator, &(held[0..2].* ++ held[0..3].*));
        defer out.deinit();
        try driveWorkerTile(probe.worker(probe.ctx, 0), .{ .len = 4, .columns = &.{
            sevens,
            .{ .data = .{ .int = &.{ -1, 2, 3, 5 } } },
        } }, &out);
        const want: []const i64 = if (gaps_first) &.{ 4, 5, 2, 3, 6 } else &.{ 4, 2, 5, 3, 6 };
        try t.expectEqual(want.len, out.len);
        for (want, 0..) |n, row| try t.expectEqual(n, out.value(4, row).?.int);
    };
}

test "join: key set variants, 1/3/8-thread out-of-order parity, and tight budget rollback" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const dim_schema: C.Schema = &.{
        .{ .name = "dk", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "dv", .meaning = .{ .int = .{} }, .nullable = false },
    };
    const build_step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = dim_schema,
        .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{ 0, 1 }, .key_slots = &.{0} } },
    };

    const MemCase = struct { keys: []const i64, valid: []const u64, tag: ?std.meta.Tag(C.Membership) };
    const cases = [_]MemCase{
        .{ .keys = &.{ 10, 12, 11 }, .valid = &.{}, .tag = .range },
        .{ .keys = &.{ 100, 102, 105, 110 }, .valid = &.{}, .tag = .dense },
        .{ .keys = &.{ 10, 10, 12 }, .valid = &.{}, .tag = .dense },
        .{ .keys = &.{ -1_000_000, 0, 1_000_000 }, .valid = &.{}, .tag = .dense },
        .{ .keys = &.{ -10_000_000, 0, 10_000_000 }, .valid = &.{}, .tag = .sorted },
        .{ .keys = &.{ 99, 100 }, .valid = &.{0}, .tag = null },
    };
    for (cases) |mc| {
        var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
        const vals = [_]i64{ 1, 2, 3, 4 };
        const store = try startBuild(build_step, &.{}, bl.lease(), 1, eval);
        defer {
            store.deinit(store.ctx);
            t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
        }
        const w = store.worker(store.ctx, 0);
        _ = try w.tile(w.ctx, .{
            .len = mc.keys.len,
            .columns = &.{
                .{ .valid = mc.valid, .data = .{ .int = mc.keys } },
                .{ .data = .{ .int = vals[0..mc.keys.len] } },
            },
        });
        const jt = (try store.seal(store.ctx)).sealed.matches;
        const tag = mc.tag orelse {
            try t.expect(JoinIndex.of(jt).keys.hasNull());
            try t.expectEqual(.none, std.meta.activeTag(jt.keys.key_set));
            continue;
        };
        try t.expectEqual(tag, std.meta.activeTag(jt.keys.key_set.membership));
        try t.expect(jt.keys.key_set.membership.mayContain(mc.keys[0], mc.keys[0]));
        try t.expect(!jt.keys.key_set.membership.mayContain(999999, 999999));
    }

    {
        var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
        const bs = try startBuild(build_step, &.{}, bl.lease(), 1, eval);
        defer {
            bs.deinit(bs.ctx);
            t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
        }
        const jt = (try bs.seal(bs.ctx)).sealed.matches;
        try t.expectEqual(0, JoinIndex.of(jt).row_count);
        try t.expect(!JoinIndex.of(jt).keys.hasNull());
        try t.expectEqual(.none, std.meta.activeTag(jt.keys.key_set));
    }

    const out_schema: C.Schema = &.{
        .{ .name = "pk", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "pv", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "dk", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "dv", .meaning = .{ .int = .{} }, .nullable = false },
    };
    const probe_step: C.Step = .{
        .relation = .of(1),
        .inputs = &.{.of(0)},
        .schema = out_schema,
        .op = probeOf(2, 2, .inner, &.{.of(0)}, null),
    };
    const dim_tiles = [_]C.Tile{
        .{ .segment = 0, .len = 3, .columns = &.{ .{ .data = .{ .int = &.{ 1, 2, 3 } } }, .{ .data = .{ .int = &.{ 10, 20, 30 } } } } },
        .{ .segment = 1, .len = 3, .columns = &.{ .{ .data = .{ .int = &.{ 4, 5, 6 } } }, .{ .data = .{ .int = &.{ 40, 50, 60 } } } } },
        .{ .segment = 2, .len = 2, .columns = &.{ .{ .data = .{ .int = &.{ 7, 8 } } }, .{ .data = .{ .int = &.{ 70, 80 } } } } },
    };
    const probe_tiles = [_]C.Tile{
        .{ .segment = 0, .len = 4, .columns = &.{ .{ .data = .{ .int = &.{ 2, 99, 5, 1 } } }, .{ .data = .{ .int = &.{ 100, 101, 102, 103 } } } } },
        .{ .segment = 1, .len = 4, .columns = &.{ .{ .data = .{ .int = &.{ 8, 3, 4, 100 } } }, .{ .data = .{ .int = &.{ 200, 201, 202, 203 } } } } },
        .{ .segment = 2, .len = 3, .columns = &.{ .{ .data = .{ .int = &.{ 6, 7, 0 } } }, .{ .data = .{ .int = &.{ 300, 301, 302 } } } } },
        .{ .segment = 3, .len = 2, .columns = &.{ .{ .data = .{ .int = &.{ 2, 4 } } }, .{ .data = .{ .int = &.{ 400, 401 } } } } },
    };

    var ref: ?R.RowSet = null;
    defer if (ref) |*r| r.deinit();

    for ([_]usize{ 1, 3, 8 }) |nw| {
        var bl: BudgetLease = .{ .backing = t.allocator, .limit = 4 << 20 };
        const bs = try startBuild(build_step, &.{}, bl.lease(), nw, eval);
        defer {
            bs.deinit(bs.ctx);
            t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
        }
        {
            var next_idx: std.atomic.Value(usize) = .init(0);
            var err_slot: std.atomic.Value(bool) = .init(false);
            const Runner = struct {
                fn run(st: C.RunningStep, wi: usize, tiles: []const C.Tile, cursor: *std.atomic.Value(usize), bad: *std.atomic.Value(bool)) void {
                    const w = st.worker(st.ctx, wi);
                    while (true) {
                        const i = cursor.fetchAdd(1, .monotonic);
                        if (i >= tiles.len) return;
                        _ = w.tile(w.ctx, tiles[tiles.len - 1 - i]) catch {
                            bad.store(true, .release);
                            return;
                        };
                    }
                }
            };
            var threads: [8]?std.Thread = @splat(null);
            for (0..nw) |wi| threads[wi] = try std.Thread.spawn(.{}, Runner.run, .{ bs, wi, &dim_tiles, &next_idx, &err_slot });
            for (0..nw) |wi| threads[wi].?.join();
            try t.expect(!err_slot.load(.acquire));
        }
        {
            var again = true;
            while (again) {
                again = false;
                for (0..nw) |wi| {
                    const w = bs.worker(bs.ctx, wi);
                    if (try w.drain(w.ctx) == .again) again = true;
                }
            }
        }
        const jt = (try bs.seal(bs.ctx)).sealed.matches;
        const ps = try startProbeWith(probe_step, &.{.{ .matches = jt }}, bl.lease(), nw, eval, .{ .out = 2 });
        defer ps.deinit(ps.ctx);

        var cols: [8]R.RowSet = undefined;
        for (0..nw) |wi| cols[wi] = try R.RowSet.initSchema(t.allocator, out_schema);
        defer for (0..nw) |wi| cols[wi].deinit();
        {
            var next_idx: std.atomic.Value(usize) = .init(0);
            var err_slot: std.atomic.Value(bool) = .init(false);
            const Runner = struct {
                fn run(st: C.RunningStep, wi: usize, tiles: []const C.Tile, cursor: *std.atomic.Value(usize), out: *R.RowSet, bad: *std.atomic.Value(bool)) void {
                    const w = st.worker(st.ctx, wi);
                    while (true) {
                        const i = cursor.fetchAdd(1, .monotonic);
                        if (i >= tiles.len) return;
                        _ = driveWorkerTile(w, tiles[tiles.len - 1 - i], out) catch {
                            bad.store(true, .release);
                            return;
                        };
                    }
                }
            };
            var threads: [8]?std.Thread = @splat(null);
            for (0..nw) |wi| threads[wi] = try std.Thread.spawn(.{}, Runner.run, .{ ps, wi, &probe_tiles, &next_idx, &cols[wi], &err_slot });
            for (0..nw) |wi| threads[wi].?.join();
            try t.expect(!err_slot.load(.acquire));
        }

        var merged = try R.RowSet.initSchema(t.allocator, out_schema);
        errdefer merged.deinit();
        for (cols[0..nw]) |*of| for (0..of.len) |row| {
            try merged.appendFrom(.{ .set = of }, row);
            try merged.positions.append(t.allocator, of.positions.items[row]);
        };
        if (ref) |*want| {
            defer merged.deinit();
            try expectRowSetsEqual(t.allocator, want, &merged);
        } else {
            try t.expectEqual(@as(usize, 10), merged.len);
            ref = merged;
        }
    }

    for ([_]usize{ 0, 64, 256, 512 }) |lim| {
        var bl: BudgetLease = .{ .backing = t.allocator, .limit = lim };
        if (startBuild(build_step, &.{}, bl.lease(), 1, eval)) |bs| {
            const w = bs.worker(bs.ctx, 0);
            _ = w.tile(w.ctx, dim_tiles[0]) catch {};
            bs.deinit(bs.ctx);
        } else |_| {}
        try t.expectEqual(@as(usize, 0), bl.used);
    }
}

test "join: LEFT JOIN multi-match, NULLs, .more resume, consecutive ordinals, residual ON, and empty build" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const b_schema: C.Schema = &.{
        .{ .name = "bk", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "bv", .meaning = .{ .int = .{} }, .nullable = false },
    };
    const out_schema: C.Schema = &.{
        .{ .name = "pk", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "pv", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "bk", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "bv", .meaning = .{ .int = .{} }, .nullable = true },
    };
    const build_step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = b_schema,
        .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{ 0, 1 }, .key_slots = &.{0} } },
    };
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
    const bs = try startBuild(build_step, &.{}, bl.lease(), 2, eval);
    defer {
        bs.deinit(bs.ctx);
        t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
    }
    _ = try bs.worker(bs.ctx, 1).tile(bs.worker(bs.ctx, 1).ctx, .{
        .segment = 1,
        .len = 4,
        .columns = &.{
            .{ .valid = &.{0b0111}, .data = .{ .int = &.{ 2, 2, 3, 999 } } },
            .{ .data = .{ .int = &.{ 40, 50, 300, 999 } } },
        },
    });
    _ = try bs.worker(bs.ctx, 0).tile(bs.worker(bs.ctx, 0).ctx, .{
        .segment = 0,
        .len = 4,
        .columns = &.{
            .{ .data = .{ .int = &.{ 2, 2, 2, 9 } } },
            .{ .data = .{ .int = &.{ 10, 20, 30, 900 } } },
        },
    });
    const jt = (try bs.seal(bs.ctx)).sealed.matches;

    const probe_tile: C.Tile = .{
        .segment = 7,
        .len = 4,
        .columns = &.{
            .{ .valid = &.{0b0111}, .data = .{ .int = &.{ 2, 1, 3, 999 } } },
            .{ .data = .{ .int = &.{ 25, 5, 500, 0 } } },
        },
    };

    {
        const ps = try startProbeWith(.{
            .relation = .of(1),
            .inputs = &.{.of(0)},
            .schema = out_schema,
            .op = probeOf(2, 2, .left, &.{.of(0)}, null),
        }, &.{.{ .matches = jt }}, bl.lease(), 1, eval, .{ .out = 2 });
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_schema);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);

        const want_bv = [_]?i64{ 10, 20, 30, 40, 50, null, 300, null };
        try t.expectEqual(want_bv.len, out.len);
        for (want_bv, 0..) |wv, i| {
            try t.expectEqual(@as(u64, 7), out.positions.items[i].segment);
            try t.expectEqual(@as(u64, i), out.positions.items[i].row);
            if (wv) |v| {
                try t.expectEqual(v, out.value(3, i).?.int);
            } else {
                try t.expect(out.value(2, i) == null and out.value(3, i) == null);
            }
        }
    }

    {
        const ps = try startProbeWith(.{
            .relation = .of(2),
            .inputs = &.{.of(0)},
            .schema = out_schema,
            .op = probeOf(2, 2, .left, &.{.of(0)}, .of(200)),
        }, &.{.{ .matches = jt }}, bl.lease(), 1, eval, .{ .out = 2 });
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_schema);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);

        const want_bv = [_]?i64{ 30, 40, 50, null, null, null };
        try t.expectEqual(want_bv.len, out.len);
        for (want_bv, 0..) |wv, i| {
            try t.expectEqual(@as(u64, 7), out.positions.items[i].segment);
            try t.expectEqual(@as(u64, i), out.positions.items[i].row);
            if (wv) |v| try t.expectEqual(v, out.value(3, i).?.int) else try t.expect(out.value(3, i) == null);
        }
    }

    {
        const ps = try startProbeWith(.{
            .relation = .of(3),
            .inputs = &.{.of(0)},
            .schema = out_schema,
            .op = probeOf(2, 2, .left, &.{.of(0)}, .of(203)),
        }, &.{.{ .matches = jt }}, bl.lease(), 1, eval, .{ .out = 2 });
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_schema);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);

        const want_bv = [_]?i64{ 10, 20, null, 300, null };
        try t.expectEqual(want_bv.len, out.len);
        for (want_bv, 0..) |wv, i| {
            try t.expectEqual(@as(u64, i), out.positions.items[i].row);
            if (wv) |v| try t.expectEqual(v, out.value(3, i).?.int) else try t.expect(out.value(3, i) == null);
        }
    }

    {
        const eb = try startBuild(build_step, &.{}, bl.lease(), 1, eval);
        defer eb.deinit(eb.ctx);
        const ejt = (try eb.seal(eb.ctx)).sealed.matches;
        const ps = try startProbe(.{
            .relation = .of(4),
            .inputs = &.{.of(0)},
            .schema = out_schema,
            .op = probeOf(2, 2, .left, &.{.of(0)}, null),
        }, &.{.{ .matches = ejt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_schema);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);
        try t.expectEqual(@as(usize, 4), out.len);
        for (0..4) |i| {
            try t.expectEqual(@as(u64, i), out.positions.items[i].row);
            try t.expect(out.value(2, i) == null and out.value(3, i) == null);
        }
    }
}

test "join: several workers find where wide keys lie, whoever has the smallest and the largest" {
    const t = std.testing;
    // So many that one worker doesn't do it alone. They fall, so the first has the largest and the last the smallest.
    const n = BuildStore.few_rows + 4000;
    const keys = try t.allocator.alloc(i128, n);
    defer t.allocator.free(keys);
    const valid = try t.allocator.alloc(u64, n / 64 + 1);
    defer t.allocator.free(valid);
    @memset(valid, std.math.maxInt(u64));
    // Each comes twice, and the last row has none.
    for (keys, 0..) |*key, row| key.* = (1 << 63) + 3000 - @as(i128, row / 2);
    valid[(n - 1) / 64] &= ~(@as(u64, 1) << (n - 1) % 64);
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &.{.{ .name = "k", .meaning = .uint64, .nullable = true }},
        .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{0}, .key_slots = &.{0} } },
    };
    for ([_]usize{ 1, 3, 8 }) |workers| {
        const store = try startBuild(step, &.{}, .{ .allocator = t.allocator, .bytes = 1 << 30 }, workers, TestEval.evaluator());
        defer store.deinit(store.ctx);
        const first = store.worker(store.ctx, 0);
        _ = try first.tile(first.ctx, .{ .len = n, .columns = &.{.{ .valid = valid, .data = .{ .wide = keys } }} });
        var again = true;
        while (again) {
            again = false;
            for (0..workers) |w| {
                const worker = store.worker(store.ctx, w);
                again = try worker.drain(worker.ctx) == .again or again;
            }
        }
        const index: *const JoinIndex = .of((try store.seal(store.ctx)).sealed.matches);
        try t.expectEqual(n / 2, index.keys.different);
        try t.expectEqual(n - 1, index.keys.with_key);
        const bits = &index.keys.finder.bits;
        for (0..n - 1) |row| {
            const found = index.rows.of(bits.numberOf(@intCast(index.keys.pack.?.atBuild(index.keys.keys, row).?)));
            // The very last key is only there once, as its second row has none.
            try t.expectEqual(@as(usize, if (row == n - 2) 1 else 2), found.len);
            try t.expectEqual(row, index.rows.at(found.first + row % 2));
        }
    }
}

test "join: a table that has to have certain rows has each of them once, and no other" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const s: C.Schema = &.{
        .{ .name = "", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "v", .meaning = .{ .int = .{} } },
    };
    const lease: C.Lease = .{ .allocator = t.allocator, .bytes = 1 << 20 };
    // What an earlier read has found, some of it twice, and once a row that found nothing.
    const found = try startBuild(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = s[0..1],
        .op = .{ .keys = .{ .keys = &.{.of(0)}, .listed = true } },
    }, &.{}, lease, 1, eval);
    defer found.deinit(found.ctx);
    const asked: C.Column = .{ .valid = &.{0b11101}, .data = .{ .int = &.{ 90, 0, 7, 90, 8 } } };
    const w = found.worker(found.ctx, 0);
    _ = try w.tile(w.ctx, .{ .len = 5, .columns = &.{asked} });
    const keys = (try found.seal(found.ctx)).sealed;
    try t.expectEqualSlices(i64, &.{ 7, 8, 90 }, try keys.keys.key_set.numbers());

    for ([_]struct { []const i64, []const u64, bool }{
        .{ &.{ 90, 7, 8 }, &.{}, true },
        .{ &.{ 7, 8 }, &.{}, false },
        .{ &.{ 7, 8, 91 }, &.{}, false }, // as many, but one is missing and one is another
        .{ &.{ 7, 8, 8 }, &.{}, false },
        .{ &.{ 7, 8, 90, 90 }, &.{}, false },
        .{ &.{ 7, 8, 90, 91 }, &.{}, false },
        .{ &.{ 7, 8, 90, 0 }, &.{0b0111}, false },
        .{ &.{}, &.{}, false },
    }, 0..) |case, i| for ([_]usize{ 1, 3 }) |workers| {
        errdefer std.debug.print("case {d}, {d} workers\n", .{ i, workers });
        const rows, const valid, const complete = case;
        const build = try startBuild(.{
            .relation = .of(1),
            .inputs = &.{.of(5)},
            .schema = s,
            .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{ 0, 1 }, .key_slots = &.{0}, .expects = .{ .step = .of(5) } } },
        }, &.{keys}, lease, workers, eval);
        defer build.deinit(build.ctx);
        if (rows.len > 0) {
            const one = build.worker(build.ctx, workers - 1);
            const own: C.Column = .{ .valid = valid, .data = .{ .int = rows } };
            _ = try one.tile(one.ctx, .{ .len = rows.len, .columns = &.{ own, .{ .data = .{ .int = rows } } } });
        }
        if (!complete) {
            try t.expectError(error.SourceChanged, build.seal(build.ctx));
            continue;
        }
        const table = (try build.seal(build.ctx)).sealed;
        // Whoever has found a row twice gets it twice, in the order of the earlier read, and nothing for nothing.
        const both: C.Schema = &(s[0..1].* ++ s[0..2].*);
        const probe = try startProbe(.{
            .relation = .of(2),
            .inputs = &.{.of(0)},
            .schema = both,
            .op = probeOf(1, 2, .left, &.{.of(0)}, null),
        }, &.{table}, lease, 1, eval);
        defer probe.deinit(probe.ctx);
        var out = try R.RowSet.initSchema(t.allocator, both);
        defer out.deinit();
        try driveWorkerTile(probe.worker(probe.ctx, 0), .{ .len = 5, .columns = &.{asked} }, &out);
        try t.expectEqual(5, out.len);
        for ([_]?i64{ 90, null, 7, 90, 8 }, 0..) |want, row| {
            try t.expectEqual(want, if (out.value(2, row)) |v| v.int else null);
        }
    };
}

test "join: a shared UNION ALL build probed concurrently by two independent probes and self-join" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const s: C.Schema = &.{
        .{ .name = "k", .meaning = .text, .nullable = false },
        .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false },
    };
    const out_s: C.Schema = &.{
        .{ .name = "lk", .meaning = .text, .nullable = false },
        .{ .name = "lv", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "rk", .meaning = .text, .nullable = false },
        .{ .name = "rv", .meaning = .{ .int = .{} }, .nullable = false },
    };
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
    const bs = try startBuild(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = s,
        .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{ 0, 1 }, .key_slots = &.{0} } },
    }, &.{}, bl.lease(), 1, eval);
    defer {
        bs.deinit(bs.ctx);
        t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
    }
    const w = bs.worker(bs.ctx, 0);
    _ = try w.tile(w.ctx, .{
        .segment = 0,
        .len = 2,
        .columns = &.{ .{ .data = .{ .bytes = &.{ "alpha", "beta" } } }, .{ .data = .{ .int = &.{ 1, 2 } } } },
    });
    _ = try w.tile(w.ctx, .{
        .segment = 1,
        .len = 2,
        .columns = &.{ .{ .data = .{ .bytes = &.{ "alpha", "gamma" } } }, .{ .data = .{ .int = &.{ 3, 4 } } } },
    });
    const jt = (try bs.seal(bs.ctx)).sealed.matches;
    try t.expectEqual(@as(usize, 1), jt.rows.tiles.len);

    const p1 = try startProbe(.{
        .relation = .of(1),
        .inputs = &.{.of(0)},
        .schema = out_s,
        .op = probeOf(2, 2, .inner, &.{.of(0)}, null),
    }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
    defer p1.deinit(p1.ctx);
    const p2 = try startProbe(.{
        .relation = .of(2),
        .inputs = &.{.of(0)},
        .schema = out_s,
        .op = probeOf(2, 2, .inner, &.{.of(0)}, null),
    }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
    defer p2.deinit(p2.ctx);

    var out1 = try R.RowSet.initSchema(t.allocator, out_s);
    defer out1.deinit();
    var out2 = try R.RowSet.initSchema(t.allocator, out_s);
    defer out2.deinit();

    const ProbeCtx = struct {
        store: C.RunningStep,
        tile: C.Tile,
        out: *R.RowSet,
        ok: bool = false,
        fn run(ctx: *@This()) void {
            driveWorkerTile(ctx.store.worker(ctx.store.ctx, 0), ctx.tile, ctx.out) catch return;
            ctx.ok = true;
        }
    };
    var c1: ProbeCtx = .{ .store = p1, .tile = jt.rows.tiles[0], .out = &out1 };
    var c2: ProbeCtx = .{
        .store = p2,
        .tile = .{
            .segment = 0,
            .len = 1,
            .columns = &.{ .{ .data = .{ .bytes = &.{"beta"} } }, .{ .data = .{ .int = &.{99} } } },
        },
        .out = &out2,
    };
    const t1 = try std.Thread.spawn(.{}, ProbeCtx.run, .{&c1});
    const t2 = try std.Thread.spawn(.{}, ProbeCtx.run, .{&c2});
    t1.join();
    t2.join();

    try t.expect(c1.ok and c2.ok);
    const names = jt.keys.key_set.keys.bytes;
    try t.expectEqual(3, names.len);
    for (names[1..], names[0 .. names.len - 1]) |name, before| try t.expect(std.mem.lessThan(u8, before, name));
    try t.expectEqual(@as(usize, 6), out1.len);
    try t.expectEqual(@as(usize, 1), out2.len);
}

test "join edge cases: SEMI, ANTI, NOT IN, computed keys, dict/double/bool, keep/poison, frame" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };

    {
        const s: C.Schema = &.{
            .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
            .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false },
        };
        const bs = try startBuild(.{ .relation = .of(0), .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{ 0, 1 }, .key_slots = &.{0} } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        _ = try bs.worker(bs.ctx, 0).tile(bs.worker(bs.ctx, 0).ctx, .{
            .len = 3,
            .columns = &.{
                .{ .valid = &.{0b011}, .data = .{ .int = &.{ 1, 2, 777 } } },
                .{ .data = .{ .int = &.{ 10, 20, 30 } } },
            },
        });
        const jt = (try bs.seal(bs.ctx)).sealed.matches;
        try t.expect(JoinIndex.of(jt).keys.hasNull());
        const probe_tile: C.Tile = .{
            .len = 3,
            .columns = &.{
                .{ .valid = &.{0b011}, .data = .{ .int = &.{ 1, 3, 888 } } },
                .{ .data = .{ .int = &.{ 100, 200, 300 } } },
            },
        };
        for ([_]struct { kind: C.Join.Kind, want: []const i64 }{
            .{ .kind = .semi, .want = &.{100} },
            .{ .kind = .anti, .want = &.{ 200, 300 } },
            .{ .kind = .not_in, .want = &.{} },
        }) |tc| {
            const ps = try startProbe(.{
                .relation = .of(1),
                .inputs = &.{.of(0)},
                .schema = s,
                .op = probeOf(2, 0, tc.kind, &.{.of(0)}, null),
            }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
            defer ps.deinit(ps.ctx);
            var out = try R.RowSet.initSchema(t.allocator, s);
            defer out.deinit();
            try driveWorkerTile(ps.worker(ps.ctx, 0), probe_tile, &out);
            try t.expectEqual(tc.want.len, out.len);
            for (tc.want, 0..) |wv, i| try t.expectEqual(wv, out.value(1, i).?.int);
        }
        const ps_res = try startProbe(.{
            .relation = .of(2),
            .inputs = &.{.of(0)},
            .schema = s,
            .op = probeOf(2, 0, .not_in, &.{.of(0)}, .of(202)),
        }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
        defer ps_res.deinit(ps_res.ctx);
        var out_res = try R.RowSet.initSchema(t.allocator, s);
        defer out_res.deinit();
        try driveWorkerTile(ps_res.worker(ps_res.ctx, 0), probe_tile, &out_res);
        try t.expectEqual(@as(usize, 3), out_res.len);
    }

    {
        const s: C.Schema = &.{
            .{ .name = "a", .meaning = .{ .int = .{} }, .nullable = true },
            .{ .name = "b", .meaning = .text, .nullable = true },
        };
        const bs = try startBuild(.{ .relation = .of(0), .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{ .of(0), .of(1) }, .holds = &.{ 0, 1 }, .key_slots = &.{ 0, 1 } } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        _ = try bs.worker(bs.ctx, 0).tile(bs.worker(bs.ctx, 0).ctx, .{
            .len = 2,
            .columns = &.{
                .{ .valid = &.{0b01}, .data = .{ .int = &.{ 1, 999 } } },
                .{ .data = .{ .dictionary = .{ .values = .{ .bytes = &.{ "x", "y" } }, .codes = &.{ 0, 1 } } } },
            },
        });
        const jt = (try bs.seal(bs.ctx)).sealed.matches;
        const ps = try startProbe(.{
            .relation = .of(1),
            .inputs = &.{.of(0)},
            .schema = s,
            .op = probeOf(2, 0, .not_in, &.{ .of(0), .of(1) }, null),
        }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, s);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), .{
            .len = 3,
            .columns = &.{
                .{ .data = .{ .int = &.{ 1, 1, 1 } } },
                .{ .data = .{ .bytes = &.{ "x", "z", "y" } } },
            },
        }, &out);
        try t.expectEqual(@as(usize, 1), out.len);
        try t.expectEqualStrings("z", out.value(1, 0).?.bytes);
    }

    {
        const s: C.Schema = &.{
            .{ .name = "d", .meaning = .{ .float = .f64 }, .nullable = false },
            .{ .name = "b", .meaning = .boolean, .nullable = false },
            .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = false },
        };
        const bs = try startBuild(.{ .relation = .of(0), .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{ .of(0), .of(1), .of(102) }, .holds = &.{ 0, 1, 2 }, .key_slots = &.{ 0, 1, null } } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        const nan = std.math.nan(f64);
        _ = try bs.worker(bs.ctx, 0).tile(bs.worker(bs.ctx, 0).ctx, .{
            .len = 2,
            .columns = &.{
                .{ .data = .{ .dictionary = .{ .values = .{ .double = &.{ -0.0, nan } }, .codes = &.{ 0, 1 } } } },
                .{ .data = .{ .dictionary = .{ .values = .{ .boolean = &.{ true, false } }, .codes = &.{ 0, 1 } } } },
                .{ .data = .{ .dictionary = .{ .values = .{ .int = &.{ 10, 20 } }, .codes = &.{ 0, 1 } } } },
            },
        });
        const jt = (try bs.seal(bs.ctx)).sealed.matches;
        const out_s: C.Schema = &.{ s[0], s[1], s[2], s[0], s[1], s[2] };
        const ps = try startProbe(.{
            .relation = .of(1),
            .inputs = &.{.of(0)},
            .schema = out_s,
            .op = probeOf(3, 3, .inner, &.{ .of(0), .of(1), .of(2) }, null),
        }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, out_s);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), .{
            .len = 2,
            .columns = &.{
                .{ .data = .{ .double = &.{ 0.0, nan } } },
                .{ .data = .{ .boolean = &.{ true, false } } },
                .{ .data = .{ .int = &.{ 11, 21 } } },
            },
        }, &out);
        try t.expectEqual(@as(usize, 2), out.len);
    }

    {
        const s: C.Schema = &.{.{ .name = "s", .meaning = .text, .nullable = true }};
        const bs = try startBuild(.{ .relation = .of(0), .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{0}, .key_slots = &.{0} } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        _ = try bs.worker(bs.ctx, 0).tile(bs.worker(bs.ctx, 0).ctx, .{
            .len = 3,
            .keep = &.{0b101},
            .columns = &.{.{
                .valid = &.{0b001},
                .data = .{ .dictionary = .{ .values = .{ .bytes = &.{"ok"} }, .codes = &.{ 0, 9999, 9999 } } },
            }},
        });
        const jt = (try bs.seal(bs.ctx)).sealed.matches;
        try t.expectEqual(@as(usize, 2), jt.rows.tiles[0].len);
        const ps = try startProbe(.{
            .relation = .of(1),
            .inputs = &.{.of(0)},
            .schema = s,
            .op = probeOf(1, 0, .semi, &.{.of(0)}, null),
        }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, s);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), .{
            .len = 3,
            .keep = &.{0b101},
            .columns = &.{.{
                .valid = &.{0b001},
                .data = .{ .dictionary = .{ .values = .{ .bytes = &.{"ok"} }, .codes = &.{ 0, 8888, 8888 } } },
            }},
        }, &out);
        try t.expectEqual(@as(usize, 1), out.len);
        try t.expectEqualStrings("ok", out.value(0, 0).?.bytes);
    }

    {
        const s: C.Schema = &.{.{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true }};
        const step: C.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{0}, .key_slots = &.{0} } } };
        const bs1 = try startBuild(step, &.{}, bl.lease(), 1, eval);
        defer bs1.deinit(bs1.ctx);
        _ = try bs1.worker(bs1.ctx, 0).tile(bs1.worker(bs1.ctx, 0).ctx, .{
            .len = 3,
            .columns = &.{.{ .valid = &.{0b001}, .data = .{ .int = &.{ 7, 1, 1 } } }},
        });
        try t.expect((try bs1.seal(bs1.ctx)) == .sealed);
    }

    {
        const s: C.Schema = &.{.{ .name = "k", .meaning = .{ .int = .{} } }};
        const bs = try startBuild(.{ .relation = .of(0), .inputs = &.{}, .schema = s, .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{0}, .key_slots = &.{0} } } }, &.{}, bl.lease(), 1, eval);
        defer bs.deinit(bs.ctx);
        try t.expectError(error.UnexpectedFrame, bs.worker(bs.ctx, 0).frame(bs.worker(bs.ctx, 0).ctx, .{ .rows = 0, .format = "", .retain = undefined }));
    }
}

test "join: nullable keys stay null past 64 rows, 1 and 3 workers, dirty allocator" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const schema: C.Schema = &.{
        .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false },
    };
    const n: usize = 80;
    const tile_len: usize = 16;
    var keys: [n]i64 = undefined;
    var vals: [n]i64 = undefined;
    var valid_words: [(n + 63) / 64]u64 = @splat(0);
    var present: usize = 0;
    for (0..n) |i| {
        vals[i] = @intCast(i);
        if (i % 3 == 0) {
            keys[i] = 0;
        } else {
            keys[i] = @intCast(i + 100);
            valid_words[i >> 6] |= @as(u64, 1) << @truncate(i);
            present += 1;
        }
    }

    var tiles: [n / tile_len]C.Tile = undefined;
    var tile_cols: [n / tile_len][2]C.Column = undefined;
    var tile_valid: [n / tile_len][1]u64 = undefined;
    for (0..tiles.len) |ti| {
        tile_valid[ti][0] = 0;
        const start = ti * tile_len;
        for (0..tile_len) |r| {
            if (R.valid(valid_words[0..], start + r)) {
                tile_valid[ti][0] |= @as(u64, 1) << @truncate(r);
            }
        }
        tile_cols[ti] = .{
            .{ .valid = tile_valid[ti][0..], .data = .{ .int = keys[start..][0..tile_len] } },
            .{ .data = .{ .int = vals[start..][0..tile_len] } },
        };
        tiles[ti] = .{
            .segment = ti,
            .len = tile_len,
            .columns = tile_cols[ti][0..],
        };
    }

    for ([_]usize{ 1, 3 }) |nw| {
        var fill: FillAllocator = .{ .backing = t.allocator };
        var bl: BudgetLease = .{ .backing = fill.allocator(), .limit = 1 << 20 };
        const bs = try startBuild(.{
            .relation = .of(0),
            .inputs = &.{},
            .schema = schema,
            .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{ 0, 1 }, .key_slots = &.{0} } },
        }, &.{}, bl.lease(), nw, eval);
        defer {
            bs.deinit(bs.ctx);
            t.expectEqual(@as(usize, 0), bl.used) catch unreachable;
        }
        for (tiles, 0..) |tile, ti| {
            const wi = ti % nw;
            _ = try bs.worker(bs.ctx, wi).tile(bs.worker(bs.ctx, wi).ctx, tile);
        }
        var again = true;
        while (again) {
            again = false;
            for (0..nw) |wi| {
                const w = bs.worker(bs.ctx, wi);
                if (try w.drain(w.ctx) == .again) again = true;
            }
        }
        const jt = (try bs.seal(bs.ctx)).sealed.matches;
        const idx: *const JoinIndex = .of(jt);
        try t.expect(idx.keys.hasNull());
        try t.expectEqual(n, idx.row_count);
        var seen_present: usize = 0;
        // Rows are concatenated in Position order, which is segment then row.
        for (0..n) |i| {
            const got = R.value(idx.payload_tile.columns[0], i);
            if (i % 3 == 0) {
                try t.expect(got == null);
            } else {
                try t.expect(got != null);
                try t.expectEqual(@as(i64, @intCast(i + 100)), got.?.int);
                seen_present += 1;
            }
        }
        try t.expectEqual(present, seen_present);
        try t.expectEqual(present, idx.keys.with_key);
    }
}

test "join: a dictionary key is looked up once per entry and reused while its id stays" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const schema: C.Schema = &.{
        .{ .name = "k", .meaning = .text, .nullable = true },
        .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false },
    };
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
    const bs = try startBuild(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = schema,
        .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{ 0, 1 }, .key_slots = &.{0} } },
    }, &.{}, bl.lease(), 1, eval);
    defer bs.deinit(bs.ctx);
    _ = try bs.worker(bs.ctx, 0).tile(bs.worker(bs.ctx, 0).ctx, .{
        .len = 3,
        .columns = &.{
            .{ .data = .{ .bytes = &.{ "aa", "bb", "cc" } } },
            .{ .data = .{ .int = &.{ 1, 2, 3 } } },
        },
    });
    const jt = (try bs.seal(bs.ctx)).sealed.matches;

    const probe_schema: C.Schema = &.{
        .{ .name = "k", .meaning = .text, .nullable = true },
        .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false },
        .{ .name = "k", .meaning = .text, .nullable = true },
        .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = false },
    };
    const ps = try startProbe(.{
        .relation = .of(1),
        .inputs = &.{.of(0)},
        .schema = probe_schema,
        .op = probeOf(2, 2, .inner, &.{.of(0)}, null),
    }, &.{.{ .matches = jt }}, bl.lease(), 1, eval);
    defer ps.deinit(ps.ctx);

    const values: []const C.Text = &.{ "aa", "zz", "cc" };
    const codes_a: []const u32 = &.{ 0, 1, 2, 0 };
    const codes_b: []const u32 = &.{ 2, 0, 1 };
    var out = try R.RowSet.initSchema(t.allocator, probe_schema);
    defer out.deinit();
    try driveWorkerTile(ps.worker(ps.ctx, 0), .{
        .segment = 0,
        .len = 4,
        .columns = &.{
            .{ .valid = &.{0b1101}, .data = .{ .dictionary = .{ .values = .{ .bytes = values }, .codes = codes_a, .id = 7 } } },
            .{ .data = .{ .int = &.{ 10, 20, 30, 40 } } },
        },
    }, &out);
    try driveWorkerTile(ps.worker(ps.ctx, 0), .{
        .segment = 0,
        .len = 3,
        .columns = &.{
            .{ .data = .{ .dictionary = .{ .values = .{ .bytes = values }, .codes = codes_b, .id = 7 } } },
            .{ .data = .{ .int = &.{ 50, 60, 70 } } },
        },
    }, &out);
    // First tile: aa, cc, aa (NULL skipped, zz misses). Second: cc, aa (zz misses).
    try t.expectEqual(@as(usize, 5), out.len);
    const want_v: []const i64 = &.{ 10, 30, 40, 50, 60 };
    const want_b: []const i64 = &.{ 1, 3, 1, 3, 1 };
    for (want_v, want_b, 0..) |v, b, row| {
        try t.expectEqual(v, out.value(1, row).?.int);
        try t.expectEqual(b, out.value(3, row).?.int);
    }
}

test "join: held columns go on in the key's codes once those are worth it, and never by a name that another dictionary has" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    const schema: C.Schema = &.{
        .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = true },
    };
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
    const bs = try startBuild(.{
        .relation = .of(0),
        .inputs = &.{},
        .schema = schema,
        .op = .{ .build = .{ .keys = &.{.of(0)}, .holds = &.{ 0, 1 }, .key_slots = &.{0} } },
    }, &.{}, bl.lease(), 1, eval);
    defer bs.deinit(bs.ctx);
    // 20 has no value.
    _ = try bs.worker(bs.ctx, 0).tile(bs.worker(bs.ctx, 0).ctx, .{ .len = 4, .columns = &.{
        .{ .data = .{ .int = &.{ 10, 20, 30, 40 } } },
        .{ .valid = &.{0b1101}, .data = .{ .int = &.{ 1, 99, 3, 4 } } },
    } });
    const table: C.Product = .{ .matches = (try bs.seal(bs.ctx)).sealed.matches };

    // The first segment's dictionary has the name 0, as the held rows themselves have. 50 isn't there.
    const some: C.Dictionary = .{ .values = .{ .int = &.{ 40, 50, 20, 10, 30 } }, .codes = &.{ 3, 0, 1, 2 }, .id = 0 };
    const all: C.Dictionary = .{ .values = .{ .int = &.{ 30, 10 } }, .codes = &.{ 0, 1, 1, 0 }, .id = 0 };
    const first: C.Tile = .{ .len = 4, .keep = &.{0b0111}, .columns = &.{
        .{ .data = .{ .dictionary = some } },
        .{ .data = .{ .int = &.{ 5, 6, 7, 8 } } },
    } };
    var second = first;
    second.keep = &.{};
    second.first = 4;
    const other: C.Tile = .{ .len = 4, .segment = 2, .columns = &.{
        .{ .valid = &.{0b1011}, .data = .{ .dictionary = all } },
        .{ .data = .{ .int = &.{ 5, 6, 7, 8 } } },
    } };
    for ([_]C.Join.Kind{ .inner, .left }) |kind| {
        errdefer std.debug.print("{t}\n", .{kind});
        const ps = try startProbe(.{
            .relation = .of(1),
            .inputs = &.{.of(0)},
            .schema = schema ++ schema,
            .op = switch (kind) {
                .left => probeOf(2, 2, .left, &.{.of(0)}, null),
                else => probeOf(2, 2, .inner, &.{.of(0)}, null),
            },
        }, &.{table}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        const worker = ps.worker(ps.ctx, 0);
        const none: ?i64 = null;
        var names: [3]?u64 = undefined;
        for (
            [_]C.Tile{ first, second, other },
            [_][]const ?i64{ &.{ 1, 4, none, none }, &.{ 1, 4, none, none }, &.{ 3, 1, none, 3 } },
            [_]u64{ 0b0011, 0b1011, 0b1011 },
            &names,
            0..,
        ) |tile, want, found, *name, n| {
            errdefer std.debug.print("tile {d}\n", .{n});
            const got = (try worker.tile(worker.ctx, tile)).output.?.tile;
            const held = got.columns[3];
            for (want, 0..) |value, lane| {
                const goes_on = R.valid(tile.keep, lane) and (kind == .left or found >> @intCast(lane) & 1 != 0);
                try t.expectEqual(goes_on, R.valid(got.keep, lane));
                if (goes_on) try t.expectEqual(value, if (R.value(held, lane)) |one| one.int else null);
            }
            name.* = held.data.dictionary.id;
            // Three rows aren't worth five entries. From then on nothing is copied for a row.
            try t.expectEqual(n > 0, held.data.dictionary.codes.ptr == tile.columns[0].data.dictionary.codes.ptr);
        }
        try t.expect(names[0].? != names[1].?);
        try t.expect(names[1].? != tileName(second));
    }
}

fn tileName(tile: C.Tile) u64 {
    return tile.columns[0].data.dictionary.id.?;
}

test "join: packed two-int edges (1 row, 0 rows, all-NULL, BIGINT bounds, NOT IN with NULLs)" {
    const t = std.testing;
    const eval = TestEval.evaluator();
    var bl: BudgetLease = .{ .backing = t.allocator, .limit = 1 << 20 };
    const s: C.Schema = &.{
        .{ .name = "k0", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "k1", .meaning = .{ .int = .{} }, .nullable = true },
    };
    const buildTwo = struct {
        fn run(b: *BudgetLease, schema: C.Schema, ev: C.Evaluator, tile: C.Tile) !struct { C.RunningStep, C.Matches } {
            const bs = try startBuild(.{
                .relation = .of(0),
                .inputs = &.{},
                .schema = schema,
                .op = .{ .build = .{ .keys = &.{ .of(0), .of(1) }, .holds = &.{ 0, 1 }, .key_slots = &.{ 0, 1 } } },
            }, &.{}, b.lease(), 1, ev);
            errdefer bs.deinit(bs.ctx);
            if (tile.len > 0) _ = try bs.worker(bs.ctx, 0).tile(bs.worker(bs.ctx, 0).ctx, tile);
            return .{ bs, (try bs.seal(bs.ctx)).sealed.matches };
        }
    }.run;
    const probeMask = struct {
        fn run(
            b: *BudgetLease,
            schema: C.Schema,
            ev: C.Evaluator,
            jt: C.Matches,
            kind: C.Join.Kind,
            probe: C.Tile,
        ) !usize {
            const out_cols: usize = if (kind == .inner or kind == .left) 4 else 2;
            const out_both = [4]C.Field{ schema[0], schema[1], schema[0], schema[1] };
            const out_s: C.Schema = out_both[0..out_cols];
            const ps = try startProbe(.{
                .relation = .of(1),
                .inputs = &.{.of(0)},
                .schema = out_s,
                .op = if (out_cols == 4)
                    probeOf(2, 2, kind, &.{ .of(0), .of(1) }, null)
                else
                    probeOf(2, 0, kind, &.{ .of(0), .of(1) }, null),
            }, &.{.{ .matches = jt }}, b.lease(), 1, ev);
            defer ps.deinit(ps.ctx);
            var out = try R.RowSet.initSchema(t.allocator, out_s);
            defer out.deinit();
            try driveWorkerTile(ps.worker(ps.ctx, 0), probe, &out);
            return out.len;
        }
    }.run;

    const p0 = [_]i64{ 42, 42, 42, 41, 43, 999, 42 };
    const p1 = [_]i64{ -7, -8, -6, -7, -7, -7, 999 };
    const pv0 = [_]u64{0b1011111};
    const pv1 = [_]u64{0b0111111};
    const one_probe: C.Tile = .{
        .len = p0.len,
        .columns = &.{
            .{ .valid = &pv0, .data = .{ .int = &p0 } },
            .{ .valid = &pv1, .data = .{ .int = &p1 } },
        },
    };

    // 1-row build `[(42, -7)]`: packed `.bits` with zero weights; only row 0 matches.
    const one_step, const one_build = try buildTwo(&bl, s, eval, .{
        .len = 1,
        .columns = &.{
            .{ .data = .{ .int = &.{42} } },
            .{ .data = .{ .int = &.{-7} } },
        },
    });
    defer one_step.deinit(one_step.ctx);
    const one_idx: *const JoinIndex = .of(one_build);
    try t.expect(one_idx.keys.finder == .bits);
    try t.expect(one_idx.keys.pack != null);
    try t.expectEqual(@as(usize, 1), try probeMask(&bl, s, eval, one_build, .inner, one_probe));
    try t.expectEqual(@as(usize, 7), try probeMask(&bl, s, eval, one_build, .left, one_probe));
    try t.expectEqual(@as(usize, 1), try probeMask(&bl, s, eval, one_build, .semi, one_probe));
    try t.expectEqual(@as(usize, 6), try probeMask(&bl, s, eval, one_build, .anti, one_probe));
    try t.expectEqual(@as(usize, 4), try probeMask(&bl, s, eval, one_build, .not_in, one_probe));

    // 0-row build: INNER/SEMI drop all, LEFT/ANTI/NOT IN keep all (including NULLs).
    const empty_step, const empty_build = try buildTwo(&bl, s, eval, .{
        .len = 0,
        .columns = &.{ .{ .data = .{ .int = &.{} } }, .{ .data = .{ .int = &.{} } } },
    });
    defer empty_step.deinit(empty_step.ctx);
    try t.expectEqual(@as(usize, 0), try probeMask(&bl, s, eval, empty_build, .inner, one_probe));
    try t.expectEqual(@as(usize, 7), try probeMask(&bl, s, eval, empty_build, .left, one_probe));
    try t.expectEqual(@as(usize, 0), try probeMask(&bl, s, eval, empty_build, .semi, one_probe));
    try t.expectEqual(@as(usize, 7), try probeMask(&bl, s, eval, empty_build, .anti, one_probe));
    try t.expectEqual(@as(usize, 7), try probeMask(&bl, s, eval, empty_build, .not_in, one_probe));

    // All-NULL in one key column (tested for both col 0 and col 1).
    const zero_bits = [_]u64{0};
    for ([_]usize{ 0, 1 }) |null_col| {
        const cols = [_]C.Column{
            .{ .valid = if (null_col == 0) &zero_bits else &.{}, .data = .{ .int = &.{ 1, 2 } } },
            .{ .valid = if (null_col == 1) &zero_bits else &.{}, .data = .{ .int = &.{ 10, 20 } } },
        };
        const nstep, const nb = try buildTwo(&bl, s, eval, .{ .len = 2, .columns = &cols });
        defer nstep.deinit(nstep.ctx);
        const nidx: *const JoinIndex = .of(nb);
        try t.expect(nidx.keys.finder == .nothing);
        try t.expect(nidx.keys.key_set == .none);
        try t.expect(nidx.keys.hasNull());
        try t.expectEqual(@as(usize, 0), try probeMask(&bl, s, eval, nb, .inner, one_probe));
        try t.expectEqual(@as(usize, 7), try probeMask(&bl, s, eval, nb, .left, one_probe));
        try t.expectEqual(@as(usize, 0), try probeMask(&bl, s, eval, nb, .semi, one_probe));
        try t.expectEqual(@as(usize, 7), try probeMask(&bl, s, eval, nb, .anti, one_probe));
        try t.expectEqual(@as(usize, 6), try probeMask(&bl, s, eval, nb, .not_in, one_probe));
    }

    // NOT IN with NULLs on either side: build with a NULL row and build without NULLs.
    const ni_p0 = [_]i64{ 1, 2, 3, 1, 3, 99, 99, 99, 1 };
    const ni_p1 = [_]i64{ 10, 99, 99, 88, 88, 10, 99, 88, 20 };
    const ni_pv0 = [_]u64{0b1_0001_1111};
    const ni_pv1 = [_]u64{0b1_0110_0111};
    const ni_probe: C.Tile = .{
        .len = ni_p0.len,
        .columns = &.{
            .{ .valid = &ni_pv0, .data = .{ .int = &ni_p0 } },
            .{ .valid = &ni_pv1, .data = .{ .int = &ni_p1 } },
        },
    };
    const ni_with_null_step, const ni_with_null = try buildTwo(&bl, s, eval, .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &.{ 1, 2 } } },
            .{ .valid = &.{0b01}, .data = .{ .int = &.{ 10, 999 } } },
        },
    });
    defer ni_with_null_step.deinit(ni_with_null_step.ctx);
    const ni_no_null_step, const ni_no_null = try buildTwo(&bl, s, eval, .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &.{ 1, 2 } } },
            .{ .data = .{ .int = &.{ 10, 20 } } },
        },
    });
    defer ni_no_null_step.deinit(ni_no_null_step.ctx);
    for ([_]struct { jt: C.Matches, want: []const usize }{
        // Build `[(1, 10), (2, NULL)]`: keep (3, 99), (3, NULL), (1, 20).
        .{ .jt = ni_with_null, .want = &.{ 2, 4, 8 } },
        // Build `[(1, 10), (2, 20)]`: keep (2, 99), (3, 99), (3, NULL), (NULL, 99), (1, 20).
        .{ .jt = ni_no_null, .want = &.{ 1, 2, 4, 6, 8 } },
    }) |case| {
        const idx: *const JoinIndex = .of(case.jt);
        try t.expect(idx.keys.finder == .bits);
        try t.expect(idx.keys.pack != null);
        const ps = try startProbe(.{
            .relation = .of(1),
            .inputs = &.{.of(0)},
            .schema = s,
            .op = probeOf(2, 0, .not_in, &.{ .of(0), .of(1) }, null),
        }, &.{.{ .matches = case.jt }}, bl.lease(), 1, eval);
        defer ps.deinit(ps.ctx);
        var out = try R.RowSet.initSchema(t.allocator, s);
        defer out.deinit();
        try driveWorkerTile(ps.worker(ps.ctx, 0), ni_probe, &out);
        try t.expectEqual(case.want.len, out.len);
        for (case.want, 0..) |src_row, out_row| {
            try t.expectEqual(@as(u64, src_row), out.positions.items[out_row].row);
        }
    }

    // Smallest and largest BIGINT as keys: packed Table (2^64 * 1) and unpacked Table (overflow).
    const min_i64 = std.math.minInt(i64);
    const max_i64 = std.math.maxInt(i64);
    const ext_probe: C.Tile = .{
        .len = 4,
        .columns = &.{
            .{ .data = .{ .int = &.{ min_i64, max_i64, min_i64, max_i64 } } },
            .{ .data = .{ .int = &.{ 7, 7, 8, 6 } } },
        },
    };
    const pe_step, const packed_ext = try buildTwo(&bl, s, eval, .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &.{ min_i64, max_i64 } } },
            .{ .data = .{ .int = &.{ 7, 7 } } },
        },
    });
    defer pe_step.deinit(pe_step.ctx);
    const pe_idx: *const JoinIndex = .of(packed_ext);
    try t.expect(pe_idx.keys.finder == .table);
    try t.expectEqual(std.math.maxInt(u64), pe_idx.keys.pack.?.last);
    try t.expectEqual(@as(usize, 2), try probeMask(&bl, s, eval, packed_ext, .inner, ext_probe));

    const ue_step, const unpacked_ext = try buildTwo(&bl, s, eval, .{
        .len = 2,
        .columns = &.{
            .{ .data = .{ .int = &.{ min_i64, max_i64 } } },
            .{ .data = .{ .int = &.{ min_i64, max_i64 } } },
        },
    });
    defer ue_step.deinit(ue_step.ctx);
    const ue_idx: *const JoinIndex = .of(unpacked_ext);
    try t.expect(ue_idx.keys.finder == .table);
    try t.expectEqual(null, ue_idx.keys.pack);
    try t.expectEqual(@as(usize, 2), try probeMask(&bl, s, eval, unpacked_ext, .inner, .{
        .len = 3,
        .columns = &.{
            .{ .data = .{ .int = &.{ min_i64, max_i64, min_i64 } } },
            .{ .data = .{ .int = &.{ min_i64, max_i64, max_i64 } } },
        },
    }));
}
