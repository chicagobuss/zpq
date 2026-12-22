//! Keys one loaded table of a hash join holds, as conditions on the scan of the next: rows with another key have no
//! match, so they needn't be copied. Each set is a SEMI lookup (`core/join/lookup.zig`), so it skips row groups too.

const std = @import("std");
const schema = @import("../core/schema.zig");
const metadata = @import("../core/parquet/metadata.zig");
const prune = @import("../core/filter/prune.zig");
const SelectionVector = @import("../core/filter/selection.zig").SelectionVector;
const lookup = @import("../core/join/lookup.zig");
const core_memory = @import("../core/memory.zig");
const Diag = @import("../core/diag.zig").Diag;
const plans = @import("bound_plan.zig");
const env_mod = @import("env.zig");
const join = @import("join.zig");
const join_input = @import("join_input.zig");

/// A table as it is in its files.
pub const Table = struct {
    rows: usize,
    files: []const *const schema.FileMetaData,

    /// The domain column `name` has in every file, or null.
    fn domain(t: Table, name: []const u8) ?lookup.KeyDomain {
        var out: ?lookup.KeyDomain = null;
        for (t.files) |f| {
            const leaf = metadata.resolveColumn(f, name) catch return null;
            const d = lookup.KeyDomain.of(metadata.leafSchemaElement(f, leaf) orelse return null) orelse return null;
            if (out) |o| if (!std.meta.eql(o, d)) return null;
            out = d;
        }
        return out;
    }

    /// Of the values a column can have, how many there are per step of its range: 1 where it skips none.
    fn density(t: Table, name: []const u8) f64 {
        var lo: i64 = std.math.maxInt(i64);
        var hi: i64 = std.math.minInt(i64);
        for (t.files) |f| {
            const r = prune.columnRange(f, metadata.resolveColumn(f, name) catch return 1) orelse return 1;
            lo = @min(lo, r[0]);
            hi = @max(hi, r[1]);
        }
        return @min(1, float(t.rows) / (float(hi) - float(lo) + 1));
    }
};

/// A loaded table that a condition or other keys cut down, joined to the one to load.
pub const Source = struct {
    /// As its files are.
    table: Table,
    /// As it was loaded, with the places and names of its key columns.
    input: join_input.Input,
    rows: usize,
    columns: []const usize,
    names: []const []const u8,
    /// The other table's key columns, in the same order.
    fks: []const []const u8,
};

/// Copying a row that stays, and joining it, costs about what decoding and testing a set's columns does for this many
/// rows (TPC-DS 17, 25 and 29 at 10 GB: 38 ns against 1). A set is worth having when it removes one row in this many of
/// those in the row groups it reads, and one more for each of its keys.
const tests_per_copy = 30;
/// A table without a condition is read straight into the join. Its rows are copied only where at most this share stays.
const copied_share = 0.25;
/// How many row groups say what share stays, spread over the file.
const sampled_groups = 4;
/// A smaller table is copied before any set is built.
const least_rows = 1 << 16;

/// `ZPQ_JOIN_KEYS=1` takes every set that can be built and `=0` none, for tests of either path.
pub const Use = enum {
    auto,
    always,
    never,

    pub fn fromEnv(env: std.process.Environ) Use {
        if (env_mod.envFlag(env, "ZPQ_JOIN_KEYS")) return .always;
        return if (env_mod.envDisables(env, "ZPQ_JOIN_KEYS")) .never else .auto;
    }
};

/// A scan's conditions on the keys of the tables loaded before it.
pub const Keys = struct {
    /// The sets draw from the query's ledger. Not moved once `choose` ran.
    charged: core_memory.Charged,
    use: Use,
    arena: std.heap.ArenaAllocator = undefined,
    leaves: []const join.Leaf = &.{},
    inner: plans.Source = undefined,

    pub fn deinit(k: *Keys) void {
        if (k.leaves.len != 0) k.arena.deinit();
        k.leaves = &.{};
    }

    /// `inner` with the conditions after its own.
    pub fn source(k: *Keys, inner: plans.Source) plans.Source {
        k.inner = inner;
        return .{ .context = k, .kind = inner.kind, .bind_fn = bind, .order = inner.order };
    }

    fn bind(raw: *const anyopaque, arena: std.mem.Allocator, meta: *const schema.FileMetaData, diag: ?*Diag, options: plans.Options) anyerror!plans.Query {
        const k: *const Keys = @ptrCast(@alignCast(raw));
        var q = try k.inner.bind_fn(k.inner.context, arena, meta, diag, options);
        for (k.leaves) |leaf| q.projection.filter = try join.withLookup(arena, q.projection.filter, try join.leafOf(arena, meta, leaf, diag));
        return q;
    }

    /// Takes the key sets of `sources` that are worth their cost on the scan of `t`, and says whether any is. A set
    /// changes no answer, so one whose columns a lookup doesn't compare, or that is more than a small part of the
    /// ledger, is left out. A table the join can read itself, its `file`, is also sampled, as the busiest of its keys
    /// may be the ones that stay. The choice depends on the tables and the budget alone, never on the thread count.
    pub fn choose(k: *Keys, a: std.mem.Allocator, t: Table, file: ?*const join_input.ParquetSource, sources: []const Source, threads: usize) !bool {
        const forced = k.use == .always;
        if (k.use == .never or sources.len == 0 or (t.rows < least_rows and !forced)) return false;
        k.arena = .init(k.charged.allocator());
        errdefer k.arena.deinit();
        var sets: std.ArrayList(Set) = .empty;
        for (sources) |s| if (try Set.of(a, t, s)) |found| {
            var set = found;
            // One integer key is a bitmap or close to it, and what it leaves is read from it; more are judged first.
            if (set.fks.len > 1 or try set.build(k, threads)) try sets.append(a, set);
        };
        // By row group, how many rows are expected to stay.
        var left: std.ArrayList(f64) = .empty;
        for (t.files) |f| for (f.row_groups.items) |*rg| try left.append(a, float(@max(0, rg.num_rows)));
        var leaves: std.ArrayList(join.Leaf) = .empty;
        // Each time the one that reads the fewest row groups' rows, or leaves the fewest; those of one column first.
        while (sets.items.len != 0) {
            var best: usize = 0;
            var least = sets.items[0].keep(t, left.items, null);
            for (sets.items[1..], 1..) |*set, i| {
                const stays = set.keep(t, left.items, null);
                if (stays.before(least, set.fks.len == 1, sets.items[best].fks.len == 1)) {
                    best = i;
                    least = stays;
                }
            }
            var set = sets.swapRemove(best);
            if (!forced and sum(left.items) - least.rows < least.read / tests_per_copy + set.distinct) continue;
            if (set.join == null and !try set.build(k, threads)) continue;
            _ = set.keep(t, left.items, left.items);
            try leaves.append(a, .{ .fk = set.fks[0], .fk_more = set.fks[1..], .join = set.join.? });
        }
        const few = leaves.items.len != 0 and (forced or file == null or
            (k.sampled(file.?, leaves.items, left.items, threads) catch |err|
                if (k.charged.refusal(err) == error.ExceededMemoryBudget) 1 else return err) <= copied_share);
        if (!few) {
            k.arena.deinit();
            return false;
        }
        k.leaves = leaves.items;
        return true;
    }

    /// The share of a file's rows that `leaves` keep, going by a few of the row groups where some are expected to stay.
    fn sampled(k: *const Keys, file: *const join_input.ParquetSource, leaves: []const join.Leaf, left: []const f64, threads: usize) !f64 {
        var charged: core_memory.Charged = .{ .child = k.charged.child, .budget = k.charged.budget };
        var arena: std.heap.ArenaAllocator = .init(charged.allocator());
        defer arena.deinit();
        const a = arena.allocator();
        return sampleShare(a, &charged, file, leaves, left, threads) catch |err| charged.refusal(err);
    }
};

fn sampleShare(a: std.mem.Allocator, charged: *core_memory.Charged, file: *const join_input.ParquetSource, leaves: []const join.Leaf, left: []const f64, threads: usize) !f64 {
    var read: std.ArrayList(usize) = .empty;
    var rows: usize = 0;
    for (file.rg_spans, left, 0..) |span, stays, i| if (stays > 0) {
        try read.append(a, i);
        rows += span.num_rows;
    };
    if (rows == 0) return 0;
    const need = try a.alloc(bool, file.leaf_elems.len);
    @memset(need, false);
    const filters = try a.alloc(@import("../core/filter/ast.zig").Filter, leaves.len);
    for (leaves, filters) |leaf, *f| {
        f.* = try join.leafOf(a, &file.metas[0], leaf, null);
        need[f.lookup.col_idx] = true;
        for (f.lookup.more) |col| need[col] = true;
    }
    const n: usize = @min(sampled_groups, read.items.len);
    const spans = try a.alloc(join_input.RgSpan, n);
    var total: usize = 0;
    for (spans, 0..) |*span, i| {
        span.* = file.rg_spans[read.items[(2 * i + 1) * read.items.len / (2 * n)]];
        span.row_start = total;
        total += span.num_rows;
    }
    const cols = try a.alloc(join_input.Column, need.len);
    var decoded: std.heap.ArenaAllocator = .init(charged.allocator());
    defer decoded.deinit();
    try file.decodeRgs(charged.child, charged.budget, &decoded, spans, 0, total, need, cols, null, threads);
    var tested: usize = 0;
    var kept: usize = 0;
    for (spans) |span| {
        // From the middle, as a group's first rows may be unlike the others.
        const few: usize = @min(span.num_rows, join_input.CHUNK_ROWS);
        const window = try a.alloc(join_input.Column, need.len);
        for (need, cols, window) |is, col, *w| if (is) {
            w.* = try col.sliceRows(span.row_start + (span.num_rows - few) / 2, few);
        };
        var sel: SelectionVector = try .init(a, few);
        for (filters) |f| {
            const more = try a.alloc(join_input.Column, f.lookup.more.len);
            for (more, f.lookup.more) |*m, col| m.* = window[col];
            try lookup.narrow(f.lookup.join, window[f.lookup.col_idx], more, &sel, a, null);
        }
        tested += few;
        kept += sel.count();
    }
    return float(kept) / float(tested) * float(rows) / float(file.total_rows);
}

/// One table's keys for another, over the column pairs a lookup compares.
const Set = struct {
    from: Source,
    columns: []const usize,
    domains: []const lookup.KeyDomain,
    fks: []const []const u8,
    /// Of one integer column: whether its range says what its values are (`Table.density`).
    density: ?f64,
    join: ?*lookup.Join = null,
    /// How many keys it holds; before it is built, at most how many.
    distinct: f64,

    fn of(a: std.mem.Allocator, t: Table, s: Source) !?Set {
        var columns: std.ArrayList(usize) = .empty;
        var domains: std.ArrayList(lookup.KeyDomain) = .empty;
        var fks: std.ArrayList([]const u8) = .empty;
        var density: ?f64 = null;
        for (s.columns, s.names, s.fks) |col, name, fk| {
            const key = lookup.KeyDomain.of(switch (s.input) {
                .mem => |m| m.elems[col],
                .parquet => |p| p.leaf_elems[col],
            }) orelse continue;
            const own = t.domain(fk) orelse continue;
            if (own.reads(key) == null) continue;
            density = if (fks.items.len == 0 and std.meta.eql(own, key) and (key == .signed or key == .date)) s.table.density(name) else null;
            try columns.append(a, col);
            try domains.append(a, key);
            try fks.append(a, fk);
        }
        if (fks.items.len == 0) return null;
        return .{ .from = s, .columns = columns.items, .domains = domains.items, .fks = fks.items, .density = density, .distinct = float(s.rows) };
    }

    /// False for a set too large for a condition's part of the ledger, or whose columns don't pack into one key.
    fn build(s: *Set, k: *Keys, threads: usize) !bool {
        // By key: itself, its columns until they pack, and up to four positions of a hash.
        var bytes: usize = 60;
        for (s.domains) |d| bytes += if (d == .string or d == .bytes) 128 else 8;
        if (s.from.rows *| bytes > k.charged.budget.available() / 8) return false;
        const a = k.arena.allocator();
        const gpa = k.charged.allocator();
        const join_or = switch (s.from.input) {
            .mem => |m| blk: {
                const cols = try a.alloc(join_input.Column, s.columns.len);
                for (s.columns, cols) |at, *col| col.* = m.cols[at];
                break :blk lookup.keysOf(a, gpa, cols, s.domains, m.rows, threads);
            },
            .parquet => |p| lookup.build(a, gpa, p.mmaps[0].bytes, &p.metas[0], .{
                .kind = .semi,
                .build_name = "",
                .key_name = "",
                .key = s.columns[0],
                .key_more = s.columns[1..],
                .payload = &.{},
                .filter = null,
                .threads = threads,
                .budget = null,
            }),
        };
        s.join = join_or catch |err|
            return if (err == error.JoinKeyRange or k.charged.refusal(err) == error.ExceededMemoryBudget) false else err;
        s.distinct = float(s.join.?.distinct());
        return true;
    }

    const Stays = struct {
        rows: f64 = 0,
        /// All rows of the row groups that keep any: the others aren't read.
        read: f64 = 0,

        fn before(x: Stays, y: Stays, x_single: bool, y_single: bool) bool {
            if (x_single != y_single) return x_single;
            return if (x.read != y.read) x.read < y.read else x.rows < y.rows;
        }
    };

    /// What is expected to stay of the rows `left` of `t`, by row group; `out` gets each group's.
    fn keep(s: *const Set, t: Table, left: []const f64, out: ?[]f64) Stays {
        // Without a range to go by, as many of the keys as of the table they come from.
        const plain = @min(1, s.distinct / @max(1, float(s.from.table.rows)));
        var total: Stays = .{};
        var i: usize = 0;
        for (t.files) |f| {
            const leaf = metadata.resolveColumn(f, s.fks[0]) catch unreachable;
            for (f.row_groups.items) |*rg| {
                const share = share: {
                    const density = s.density orelse break :share plain;
                    const r = prune.integerRange(rg, leaf, f) orelse break :share plain;
                    break :share @min(1, s.join.?.within(s.distinct, r[0], r[1]) / @max(1, (float(r[1]) - float(r[0]) + 1) * density));
                };
                const stays = left[i] * share;
                if (out) |o| o[i] = stays;
                total.rows += stays;
                if (stays > 0) total.read += float(@max(0, rg.num_rows));
                i += 1;
            }
        }
        return total;
    }
};

fn sum(v: []const f64) f64 {
    var n: f64 = 0;
    for (v) |x| n += x;
    return n;
}

fn float(v: anytype) f64 {
    return @floatFromInt(v);
}

const testing = std.testing;

test "which key sets a scan takes" {
    var arena_state: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    // The table to load: `k` 0 to 999 evenly, `g` nine times in ten one of 0 to 99, else of 0 to 999.
    const n = 100_000;
    const k = try a.alloc(i64, n);
    const g = try a.alloc(i64, n);
    for (k, g, 0..) |*kv, *gv, i| {
        kv.* = @intCast(i * 7 % 1000);
        gv.* = @intCast(if (i % 10 == 0) i / 10 % 1000 else i % 100);
    }
    const path = try std.fmt.allocPrint(a, "{s}/t.parquet", .{tmp.path});
    try @import("join_fold.zig").writeTestFile(a, path, .{ k, g });
    // Six of its files, so more row groups than a sample reads.
    var file: join_input.ParquetSource = try .open(testing.allocator, &@as([6][]const u8, @splat(path)));
    defer file.deinit();
    var files: [6]*const schema.FileMetaData = undefined;
    for (&files, file.metas) |*f, *meta| f.* = meta;
    const t: Table = .{ .rows = 6 * n, .files = &files };
    // Another, of 1,000 rows with every key once, loaded down to its first so many.
    const ids = try a.alloc(i64, 1000);
    for (ids, 0..) |*id, i| id.* = @intCast(i);
    const ids_path = try std.fmt.allocPrint(a, "{s}/ids.parquet", .{tmp.path});
    try @import("join_fold.zig").writeTestFile(a, ids_path, .{ids});
    var budget: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    for ([_]struct { fk: []const u8, stay: usize, direct: bool, use: Use = .auto, taken: bool }{
        .{ .fk = "k", .stay = 100, .direct = true, .taken = true },
        .{ .fk = "k", .stay = 400, .direct = true, .taken = false },
        .{ .fk = "k", .stay = 400, .direct = false, .taken = true },
        .{ .fk = "k", .stay = 990, .direct = false, .taken = false },
        .{ .fk = "k", .stay = 990, .direct = true, .use = .always, .taken = true },
        .{ .fk = "k", .stay = 100, .direct = true, .use = .never, .taken = false },
        // A tenth of the keys, in nine tenths of the rows.
        .{ .fk = "g", .stay = 100, .direct = true, .taken = false },
        .{ .fk = "g", .stay = 100, .direct = false, .taken = true },
    }) |case| for ([_]usize{ 1, 4 }) |threads| {
        var loaded: join_input.ParquetSource = try .open(testing.allocator, &.{ids_path});
        defer loaded.deinit();
        var cols = [_]join_input.Column{.{ .i64 = .{ .values = ids[0..case.stay] } }};
        const mem: @import("mem_stage.zig").MemTable = .{ .gpa = undefined, .rows = case.stay, .cols = &cols, .elems = loaded.leaf_elems, .decs = loaded.leaf_decs, .names = &.{}, .owners = &.{}, .meta_arena = undefined };
        var keys: Keys = .{ .charged = .{ .child = testing.allocator, .budget = &budget }, .use = case.use };
        defer keys.deinit();
        try testing.expectEqual(case.taken, try keys.choose(a, t, if (case.direct) &file else null, &.{.{
            .table = .{ .rows = ids.len, .files = &.{&loaded.metas[0]} },
            .input = .{ .mem = &mem },
            .rows = case.stay,
            .columns = &.{0},
            .names = &.{"k"},
            .fks = &.{case.fk},
        }}, threads));
        try testing.expectEqual(case.taken, keys.leaves.len == 1);
    };
    try testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic));
}
