//! The rebuild's first vertical slice: SQL text -> typed plan -> Parquet row groups -> `KeyProbe` -> grouped rows.
//!
//!   bind.zig     the parser's tree into names (relations, arms, keys, items); declines by reason
//!   bindSide     each name gets its leaf and SQL type from the footers, once; arms must agree
//!   probeSide    the documented order rule on exact filtered row counts
//!   exec         existing decode and filter evaluation feed `key_probe.KeyProbe`; pairs fold into first-seen groups
//!
//! Not wired to the CLI or the shipping planner: `run` is the whole entry. One footer is opened per file path however
//! many arms read it. The only place a key is evaluated is `bound_key.Reader`, inside `KeyProbe`.
//!
//! Stand-ins, to be replaced by existing mechanisms as the rebuild reaches them: whole files are read through
//! `local_fs.readFile` (no mapping, S3 or snapshot identity), and the fold is a minimal first-seen group table that
//! reads values a row at a time.

const std = @import("std");
const binder = @import("bind.zig");
const local_fs = @import("../../local_fs.zig");
const lane_load = @import("../lane_load.zig");
const schema = @import("../../core/schema.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const column_mod = @import("../../core/parquet/column.zig");
const agg_column = @import("../../core/consumer/agg_column.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const filter_parser = @import("../../core/filter/parser.zig");
const filter_eval = @import("../../core/filter/eval.zig");
const selection = @import("../../core/filter/selection.zig");
const ast = @import("../../core/expr/ast.zig");
const core_memory = @import("../../core/memory.zig");
const hash_join = @import("../../core/join/hash_join.zig");
const bound_key = @import("../../core/join/bound_key.zig");
const key_probe = @import("../../core/join/key_probe.zig");
const Batch = filter_eval.Batch;

pub const Decline = binder.Decline;
pub const Side = binder.Side;

/// One group: the grouped column's value, SUM over the non-NULL values (NULL when there were none) and COUNT(*).
pub const Row = struct { key: ?i64, sum: ?i128 = null, count: u64 = 0 };

pub const Stats = struct {
    /// The relation that was streamed; its row order is the output's.
    probe: Side = .left,
    /// Each side's filtered row count, which chose `probe`.
    rows: [2]u64 = .{ 0, 0 },
    /// From `KeyProbe`: probe rows its WHERE kept, those that reached the hash probe, and the pairs matched.
    kept: u64 = 0,
    probed: u64 = 0,
    pairs: u64 = 0,
};

pub const Answer = struct {
    gpa: std.mem.Allocator,
    rows: []Row,
    /// The select list as written: what each output column is.
    items: []const std.meta.Tag(binder.Item),
    stats: Stats,

    pub fn deinit(a: *Answer) void {
        a.gpa.free(a.rows);
        a.gpa.free(a.items);
        a.* = undefined;
    }

    /// The rows as JSON arrays in select-list order, spaced as Python's `json.dumps` spaces them.
    pub fn json(a: *const Answer, gpa: std.mem.Allocator) error{OutOfMemory}![]u8 {
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(gpa);
        try out.append(gpa, '[');
        for (a.rows, 0..) |row, r| {
            try out.appendSlice(gpa, if (r == 0) "[" else ", [");
            for (a.items, 0..) |item, i| {
                if (i != 0) try out.appendSlice(gpa, ", ");
                const value: ?i128 = switch (item) {
                    .group => if (row.key) |k| k else null,
                    .sum => row.sum,
                    .count_star => row.count,
                };
                var buf: [48]u8 = undefined;
                const text = if (value) |v| std.fmt.bufPrint(&buf, "{d}", .{v}) catch unreachable else "null";
                try out.appendSlice(gpa, text);
            }
            try out.append(gpa, ']');
        }
        try out.append(gpa, ']');
        return out.toOwnedSlice(gpa);
    }
};

/// Where a path's bytes come from. The default reads the local file; tests hand in embedded files.
pub const Opener = struct {
    ctx: ?*const anyopaque = null,
    /// Returns bytes allocated from `gpa`: the query's arena, which draws from its ledger.
    read: *const fn (ctx: ?*const anyopaque, gpa: std.mem.Allocator, path: []const u8) anyerror![]u8 = local,

    fn local(_: ?*const anyopaque, gpa: std.mem.Allocator, path: []const u8) anyerror![]u8 {
        return local_fs.readFile(gpa, path);
    }
};

const File = struct { path: []const u8, bytes: []u8, meta: schema.FileMetaData };

/// The files a query reads: one read and one footer per path, shared by every arm that names it. All of it is the
/// query arena's, which draws from the ledger: a footer parse that fails part-way leaves nothing behind to free.
const Files = struct {
    arena: std.mem.Allocator,
    opener: Opener,
    list: std.ArrayList(*const File) = .empty,

    fn get(f: *Files, path: []const u8) !*const File {
        for (f.list.items) |file| if (std.mem.eql(u8, file.path, path)) return file;
        const bytes = try f.opener.read(f.opener.ctx, f.arena, path);
        const file = try f.arena.create(File);
        file.* = .{ .path = path, .bytes = bytes, .meta = try metadata.open(f.arena, bytes) };
        try f.list.append(f.arena, file);
        return file;
    }
};

/// A relation's output positions. Every arm lays its batch out this way, so one `Binding` reads them all.
const Slot = enum { key, group, sum };
const slots = std.enums.values(Slot);

const Arm = struct {
    file: *const File,
    filter: ?filter_ast.Filter,
    /// The leaves to decode: the relation's slots, then what only the filter reads. `lookup`: leaf -> place in it.
    leaves: []const usize,
    lookup: []const ?usize,
    /// The filter's leaves alone, for the pass that only counts.
    filter_leaves: []const usize,
    filter_lookup: []const ?usize,
    slot_leaf: [slots.len]?usize,
};

const SidePlan = struct {
    id: bound_key.BindingId,
    arms: []Arm,
    /// The SQL type of each slot this side has, the same in every arm.
    types: [slots.len]?ast.IntType = @splat(null),
    /// Where each slot sits in the relation's batch.
    place: [slots.len]?u32 = @splat(null),
    key: binder.Key,

    fn keyBinding(s: *const SidePlan) bound_key.Binding {
        const slot = @backingInt(Slot.key);
        return .{ .producer = s.id, .col_idx = s.place[slot].?, .sql = s.types[slot].?, .op = s.key.op };
    }

    fn width(s: *const SidePlan) Width {
        return .of(s.types[@backingInt(Slot.key)].?);
    }
};

/// The decoded integer a signed SQL integer type is stored in.
const Width = enum {
    i32,
    i64,

    fn of(t: ast.IntType) Width {
        return switch (t) {
            .i8, .i16, .i32 => .i32,
            .i64 => .i64,
            else => unreachable,
        };
    }

    fn Int(comptime w: Width) type {
        return if (w == .i32) i32 else i64;
    }
};

const Run = struct {
    gpa: std.mem.Allocator,
    ledger: *core_memory.SharedBudget,
    /// Decoded row groups, selections and groups draw from the ledger through this.
    charged: core_memory.Charged,
    decline: *?Decline,
    options: Options,
    stats: Stats = .{},

    fn no(r: *Run, why: Decline) error{RebuildDeclined} {
        r.decline.* = why;
        return error.RebuildDeclined;
    }

    fn lookupOf(a: std.mem.Allocator, n_leaves: usize, leaves: []const usize) ![]const ?usize {
        const lookup = try a.alloc(?usize, n_leaves);
        @memset(lookup, null);
        for (leaves, 0..) |leaf, i| lookup[leaf] = i;
        return lookup;
    }

    /// Each name of one relation to its leaf and SQL type, in every arm, and each arm's WHERE to a bound filter.
    fn bindSide(r: *Run, a: std.mem.Allocator, q: *const binder.Query, side: Side, files: *Files) !SidePlan {
        const rel = q.relation(side);
        var names: [slots.len]?[]const u8 = @splat(null);
        names[@backingInt(Slot.key)] = q.keys[@backingInt(side)].column;
        if (q.group.side == side) names[@backingInt(Slot.group)] = q.group.name;
        for (q.items) |item| switch (item) {
            .sum => |col| if (col.side == side) {
                if (names[@backingInt(Slot.sum)] != null) return r.no(.select_item);
                names[@backingInt(Slot.sum)] = col.name;
            },
            else => {},
        };
        var plan: SidePlan = .{
            .id = @fromBackingInt(@intCast(@backingInt(side))),
            .arms = try a.alloc(Arm, rel.arms.len),
            .key = q.keys[@backingInt(side)],
        };
        var next: u32 = 0;
        for (slots) |slot| if (names[@backingInt(slot)] != null) {
            plan.place[@backingInt(slot)] = next;
            next += 1;
        };
        for (plan.arms, rel.arms) |*arm, written| {
            const file = try files.get(written.path);
            // UNION ALL joins `SELECT *` arms by position, and names here resolve per file: two files could give one
            // name two positions. One file has one layout.
            if (arm != &plan.arms[0] and file != plan.arms[0].file) return r.no(.arm_layout);
            var leaves: std.ArrayList(usize) = .empty;
            var slot_leaf: [slots.len]?usize = @splat(null);
            for (slots) |slot| {
                const name = names[@backingInt(slot)] orelse continue;
                const leaf = metadata.resolveColumn(&file.meta, name) catch return r.no(.unknown_column);
                const elem = metadata.leafSchemaElement(&file.meta, leaf) orelse return r.no(.column_type);
                const sql_type = ast.IntType.ofElement(elem) orelse return r.no(.column_type);
                switch (sql_type) {
                    .i8, .i16, .i32, .i64 => {},
                    else => return r.no(.column_type),
                }
                const settled = &plan.types[@backingInt(slot)];
                if (settled.*) |t| if (t != sql_type) return r.no(.column_type);
                settled.* = sql_type;
                slot_leaf[@backingInt(slot)] = leaf;
                try leaves.append(a, leaf);
            }
            var filter_leaves: std.ArrayList(usize) = .empty;
            const filter: ?filter_ast.Filter = if (written.filter) |p|
                filter_parser.bindSyntax(a, p, &file.meta, null) catch |err| switch (err) {
                    error.OutOfMemory => return error.OutOfMemory,
                    else => return r.no(.predicate),
                }
            else
                null;
            if (filter) |f| {
                var read: std.ArrayList(usize) = .empty;
                try f.collectColumns(&read, a);
                for (read.items) |leaf| {
                    const seen = std.mem.indexOfScalar(usize, filter_leaves.items, leaf) != null;
                    if (!seen) try filter_leaves.append(a, leaf);
                    if (std.mem.indexOfScalar(usize, leaves.items, leaf) == null) try leaves.append(a, leaf);
                }
            }
            const n_leaves = metadata.leafCount(&file.meta);
            arm.* = .{
                .file = file,
                .filter = filter,
                .leaves = leaves.items,
                .lookup = try lookupOf(a, n_leaves, leaves.items),
                .filter_leaves = filter_leaves.items,
                .filter_lookup = try lookupOf(a, n_leaves, filter_leaves.items),
                .slot_leaf = slot_leaf,
            };
        }
        return plan;
    }

    const Decoded = struct { batch: Batch, selected: ?selection.SelectionVector };

    /// One row group through the existing decode and filter evaluation: `leaves` as batch columns, and the rows the
    /// arm's WHERE keeps (null: all of them).
    fn decode(
        a: std.mem.Allocator,
        arm: *const Arm,
        rg_idx: usize,
        leaves: []const usize,
        lookup: []const ?usize,
    ) !Decoded {
        const file = arm.file;
        const rg = &file.meta.row_groups.items[rg_idx];
        const n: usize = @intCast(rg.num_rows);
        const cols = try a.alloc(Batch.Column, leaves.len);
        var scratch = column_mod.DecodeScratch.init(a);
        for (cols, leaves) |*col, leaf| {
            if (leaf >= rg.columns.items.len) return error.BadColumn;
            const cm = rg.columns.items[leaf].meta_data orelse return error.BadColumn;
            const chunk = try lane_load.chunkOf(file.bytes, cm);
            const opts = column_mod.chunkOptions(.{}, &file.meta, cm);
            col.* = try agg_column.decodeAggColumn(a, chunk, cm, &file.meta, null, opts, &scratch);
        }
        var out: Decoded = .{ .batch = .{ .cols = cols, .num_rows = n }, .selected = null };
        if (arm.filter) |f| {
            out.selected = try selection.SelectionVector.init(a, n);
            try filter_eval.evaluate(f, &out.batch, &out.selected.?, lookup, a);
        }
        return out;
    }

    /// How many rows a relation gives the join: the footers' counts, less what each arm's WHERE drops. A filtered arm
    /// costs one pass over its predicate columns; nothing else is decoded for the count.
    fn filteredRows(r: *Run, side: *const SidePlan) !u64 {
        var arena = std.heap.ArenaAllocator.init(r.charged.allocator());
        defer arena.deinit();
        var total: u64 = 0;
        for (side.arms) |*arm| for (arm.file.meta.row_groups.items, 0..) |rg, rg_idx| {
            if (arm.filter == null) {
                total += @intCast(rg.num_rows);
                continue;
            }
            _ = arena.reset(.free_all);
            const got = try decode(arena.allocator(), arm, rg_idx, arm.filter_leaves, arm.filter_lookup);
            total += got.selected.?.count();
        };
        return total;
    }

    /// A relation's batch for one row group: its slots in `place` order, checked flat and of the settled width.
    fn relationBatch(
        r: *Run,
        a: std.mem.Allocator,
        side: *const SidePlan,
        arm: *const Arm,
        got: *const Decoded,
    ) !Batch {
        var n_slots: usize = 0;
        for (side.place) |p| n_slots += @intFromBool(p != null);
        const cols = try a.alloc(Batch.Column, n_slots);
        for (slots) |slot| {
            const place = side.place[@backingInt(slot)] orelse continue;
            const col = got.batch.cols[arm.lookup[arm.slot_leaf[@backingInt(slot)].?].?];
            const want: Width = .of(side.types[@backingInt(slot)].?);
            const flat = switch (col) {
                .i32 => |c| want == .i32 and c.max_rep == 0 and c.hist == null and c.levels_only_rows == null,
                .i64 => |c| want == .i64 and c.max_rep == 0 and c.hist == null and c.levels_only_rows == null,
                else => false,
            };
            if (!flat) return r.no(.column_shape);
            cols[place] = col;
        }
        return .{ .cols = cols, .num_rows = got.batch.num_rows };
    }

    /// First-seen groups. Stand-in for the existing grouping kernels.
    const Groups = struct {
        gpa: std.mem.Allocator,
        index: std.AutoHashMapUnmanaged(i64, u32) = .empty,
        null_group: ?u32 = null,
        rows: std.ArrayList(Row) = .empty,

        fn deinit(g: *Groups) void {
            g.index.deinit(g.gpa);
            g.rows.deinit(g.gpa);
        }

        fn fold(g: *Groups, key: ?i64, amount: ?i64) !void {
            const at: u32 = if (key) |k| at: {
                const slot = try g.index.getOrPut(g.gpa, k);
                if (!slot.found_existing) slot.value_ptr.* = try g.add(key);
                break :at slot.value_ptr.*;
            } else g.null_group orelse at: {
                g.null_group = try g.add(null);
                break :at g.null_group.?;
            };
            const row = &g.rows.items[at];
            row.count += 1;
            if (amount) |v| row.sum = try std.math.add(i128, row.sum orelse 0, v);
        }

        fn add(g: *Groups, key: ?i64) !u32 {
            try g.rows.append(g.gpa, .{ .key = key });
            return @intCast(g.rows.items.len - 1);
        }
    };

    /// Row `i` of a flat signed integer column, plain or dictionary-coded.
    fn intAt(col: Batch.Column, i: usize) ?i64 {
        switch (col) {
            inline .i32, .i64 => |c| {
                if (c.def_levels) |dl| if (dl[i] < c.max_def) return null;
                return if (c.codesOnly()) c.dict[c.codes.?[i]] else c.values[i];
            },
            else => unreachable,
        }
    }

    /// Where a select item's value is read: which side's batch, which column of it.
    const Source = struct { side: Side, col: u32 };

    fn go(r: *Run, sql: []const u8) !Answer {
        const charged = r.charged.allocator();
        var plan_arena = std.heap.ArenaAllocator.init(charged);
        defer plan_arena.deinit();
        const a = plan_arena.allocator();
        const q = try binder.bind(a, sql, r.decline);
        // One SUM in the whole select list: each side has one slot for it, and the fold reads one.
        var sums: usize = 0;
        for (q.items) |item| sums += @intFromBool(item == .sum);
        if (sums > 1) return r.no(.select_item);

        // File bytes and footers are the query's too, so they draw from the ledger like everything decoded from them.
        var files: Files = .{ .arena = a, .opener = r.options.opener };
        const sides: [2]SidePlan = .{ try r.bindSide(a, &q, .left, &files), try r.bindSide(a, &q, .right, &files) };

        // docs/output-format.md, "Join order": the larger filtered table is the probe, the earlier in FROM on a tie.
        r.stats.rows = .{ try r.filteredRows(&sides[0]), try r.filteredRows(&sides[1]) };
        const probe_side: Side = if (r.stats.rows[1] > r.stats.rows[0]) .right else .left;
        r.stats.probe = probe_side;
        // The build is handed to the hash table as one compacted batch, which only an unfiltered one-row-group file is.
        const build = &sides[1 - @backingInt(probe_side)];
        if (build.arms.len != 1 or build.arms[0].filter != null) return r.no(.build_needs_compaction);
        if (build.arms[0].file.meta.row_groups.items.len != 1) return r.no(.build_needs_compaction);

        var groups: Groups = .{ .gpa = charged };
        defer groups.deinit();
        switch (sides[@backingInt(probe_side)].width()) {
            inline else => |pw| switch (build.width()) {
                inline else => |bw| try r.exec(pw.Int(), bw.Int(), &q, &sides, probe_side, &groups),
            },
        }

        const items = try r.gpa.alloc(std.meta.Tag(binder.Item), q.items.len);
        errdefer r.gpa.free(items);
        for (items, q.items) |*tag, item| tag.* = item;
        return .{ .gpa = r.gpa, .rows = try r.gpa.dupe(Row, groups.rows.items), .items = items, .stats = r.stats };
    }

    fn exec(
        r: *Run,
        comptime P: type,
        comptime B: type,
        q: *const binder.Query,
        sides: *const [2]SidePlan,
        probe_side: Side,
        groups: *Groups,
    ) !void {
        const probe = &sides[@backingInt(probe_side)];
        const build = &sides[1 - @backingInt(probe_side)];
        const charged = r.charged.allocator();

        var build_arena = std.heap.ArenaAllocator.init(charged);
        defer build_arena.deinit();
        const build_arm = &build.arms[0];
        const build_rows = try decode(build_arena.allocator(), build_arm, 0, build_arm.leaves, build_arm.lookup);
        const build_batch = try r.relationBatch(build_arena.allocator(), build, build_arm, &build_rows);

        const plan: key_probe.Plan = .{
            .probe = probe.keyBinding(),
            .build = build.keyBinding(),
            .selective = r.options.selective,
        };
        var op: key_probe.KeyProbe(P, B) = undefined;
        const build_source: bound_key.Source = .{ .producer = build.id, .rows = .{ .batch = &build_batch } };
        op.init(r.gpa, r.ledger, plan, build_source, 1) catch |err| switch (err) {
            error.JoinKeyType => return r.no(.key_type),
            else => |e| return e,
        };
        defer op.deinit();

        const group_from: Source = .{
            .side = q.group.side,
            .col = sides[@backingInt(q.group.side)].place[@backingInt(Slot.group)].?,
        };
        var sum_from: ?Source = null;
        for (sides, 0..) |s, i| if (s.place[@backingInt(Slot.sum)]) |col| {
            sum_from = .{ .side = @fromBackingInt(@intCast(i)), .col = col };
        };

        var arena = std.heap.ArenaAllocator.init(charged);
        defer arena.deinit();
        for (probe.arms) |*arm| for (0..arm.file.meta.row_groups.items.len) |rg_idx| {
            _ = arena.reset(.free_all);
            const a = arena.allocator();
            const got = try decode(a, arm, rg_idx, arm.leaves, arm.lookup);
            const batch = try r.relationBatch(a, probe, arm, &got);
            const selected: ?*const selection.SelectionVector = if (got.selected) |*s| s else null;
            const rows: @FieldType(bound_key.Source, "rows") = .{ .batch = &batch, .selected = selected };
            const prepared = try op.begin(.{ .producer = probe.id, .rows = rows });
            var cursor: hash_join.Cursor = .{};
            var done = false;
            while (!done) {
                var probe_rows: [256]u32 = undefined;
                var build_rows_at: [256]u32 = undefined;
                var pairs: hash_join.Pairs = .{ .probe = &probe_rows, .build = &build_rows_at };
                done = try op.drain(&prepared, &cursor, &pairs);
                r.stats.pairs += pairs.len;
                for (probe_rows[0..pairs.len], build_rows_at[0..pairs.len]) |p, b| {
                    const key = if (group_from.side == probe_side)
                        intAt(batch.cols[group_from.col], p)
                    else
                        intAt(build_batch.cols[group_from.col], b);
                    const amount: ?i64 = if (sum_from) |s|
                        (if (s.side == probe_side) intAt(batch.cols[s.col], p) else intAt(build_batch.cols[s.col], b))
                    else
                        null;
                    try groups.fold(key, amount);
                }
            }
        };
        r.stats.kept = op.stats.kept;
        r.stats.probed = op.stats.probed;
    }
};

/// Runs `sql` and returns its groups in first-seen order of the probe's rows. `error.RebuildDeclined` leaves the
/// reason in `decline`: the query is outside this slice and was not run.
pub fn run(gpa: std.mem.Allocator, ledger: *core_memory.SharedBudget, sql: []const u8, decline: *?Decline) !Answer {
    return runWith(gpa, ledger, sql, decline, .{});
}

pub const Options = struct {
    /// `KeyProbe`'s optional key filter. Off: measured on 1M-row pairs it costs 26-29% when every probe row matches
    /// and still 2-5% when one in 64 does. Tests turn it on to run that path; the answer is the same either way.
    selective: bool = false,
    opener: Opener = .{},
};

pub fn runWith(
    gpa: std.mem.Allocator,
    ledger: *core_memory.SharedBudget,
    sql: []const u8,
    decline: *?Decline,
    options: Options,
) !Answer {
    decline.* = null;
    var r: Run = .{
        .gpa = gpa,
        .ledger = ledger,
        .charged = .{ .child = gpa, .budget = ledger },
        .decline = decline,
        .options = options,
    };
    return r.go(sql) catch |err| {
        // The parser reports a tree it could not allocate as no statement at all: a refusal, not a decline.
        if (err == error.RebuildDeclined and r.charged.refused.load(.monotonic)) {
            decline.* = null;
            return error.ExceededMemoryBudget;
        }
        return r.charged.refusal(err);
    };
}

const testing = std.testing;

/// Fixtures written by DuckDB 2.0.1 (testdata/): probe 8 rows (idx INT32, k INT32, amount INT64) with a NULL key, a
/// maximum key and a NULL amount; build 5 rows (idx INT32, k INT64, bucket INT32, name VARCHAR) with duplicate keys, a
/// NULL key and a NULL bucket; big 5000 rows in three row groups; build_two_groups 4100 rows in three.
const fixtures: Opener = .{ .read = struct {
    fn read(_: ?*const anyopaque, gpa: std.mem.Allocator, path: []const u8) anyerror![]u8 {
        inline for (.{ "probe", "probe_swapped", "build", "big", "build_two_groups" }) |name| {
            if (std.mem.eql(u8, path, name)) return gpa.dupe(u8, @embedFile("testdata/" ++ name ++ ".parquet"));
        }
        return error.FileNotFound;
    }
}.read };

const Ran = struct { text: []u8, stats: Stats };

fn runText(sql: []const u8, limit: usize, selective: bool, why: *?Decline) !Ran {
    var ledger: core_memory.SharedBudget = .{ .limit = limit };
    // Whatever the outcome, the query gives back everything it drew.
    defer testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic)) catch @panic("ledger not returned");
    var answer = try runWith(testing.allocator, &ledger, sql, why, .{ .selective = selective, .opener = fixtures });
    defer answer.deinit();
    return .{ .text = try answer.json(testing.allocator), .stats = answer.stats };
}

fn expectAnswer(want: []const u8, probe: Side, sql: []const u8) !Stats {
    var why: ?Decline = null;
    const plain = try runText(sql, 64 << 20, false, &why);
    defer testing.allocator.free(plain.text);
    try testing.expectEqualStrings(want, plain.text);
    try testing.expectEqual(probe, plain.stats.probe);
    // The filter is off unless asked for: every kept row reaches the hash probe.
    try testing.expectEqual(plain.stats.kept, plain.stats.probed);
    const filtered = try runText(sql, 64 << 20, true, &why);
    defer testing.allocator.free(filtered.text);
    try testing.expectEqualStrings(want, filtered.text);
    try testing.expectEqual(plain.stats.pairs, filtered.stats.pairs);
    try testing.expectEqual(plain.stats.kept, filtered.stats.kept);
    try testing.expect(filtered.stats.probed <= filtered.stats.kept);
    return filtered.stats;
}

fn expectDeclined(want: Decline, sql: []const u8) !void {
    var why: ?Decline = null;
    try testing.expectError(error.RebuildDeclined, runText(sql, 64 << 20, false, &why));
    try testing.expectEqual(@as(?Decline, want), why);
}

const union_arms = "with s as (select * from 'probe' where idx < 2 union all select * from 'probe' where idx > 2) ";

test "rebuild query: union arms in order, a computed key, duplicate builds and a NULL group, through KeyProbe" {
    const stats = try expectAnswer(
        "[[30, 27, 3], [20, 14, 2], [null, 19, 2]]",
        .left,
        union_arms ++ "select b.bucket, sum(s.amount), count(*) from s join 'build' b on s.k + 3 = b.k " ++
            "group by b.bucket",
    );
    try testing.expectEqual([2]u64{ 7, 5 }, stats.rows);
    // Seven rows pass the arms' WHERE; the NULL key and the key with no build row never reach the hash probe.
    try testing.expectEqual(@as(u64, 7), stats.kept);
    try testing.expectEqual(@as(u64, 5), stats.probed);
    try testing.expectEqual(@as(u64, 7), stats.pairs);
}

test "rebuild query: the larger filtered side probes wherever FROM puts it, and the select list keeps its order" {
    _ = try expectAnswer(
        "[[4, 4, 4], [2, 9, 2], [1, -3, 4]]",
        .right,
        union_arms ++ "select count(*), s.k, sum(b.idx) from 'build' b join s on s.k + 3 = b.k group by s.k",
    );
}

test "rebuild query: row groups stream in order and a SUM past 64 bits is exact" {
    const stats = try expectAnswer(
        "[[30, 239807672958224299734, 52], [20, 239807672958224299734, 52], [null, 239807672958224299994, 52]]",
        .left,
        "select b.bucket, sum(s.amount), count(*) from 'big' s join 'build' b on s.k = b.k - 5 group by b.bucket",
    );
    try testing.expectEqual(@as(u64, 5000), stats.kept);
    try testing.expectEqual(@as(u64, 104), stats.probed);
    const none = "select b.bucket, count(*) from 'big' s join 'build' b on s.k = b.k + 500 group by b.bucket";
    _ = try expectAnswer("[]", .left, none);
}

test "rebuild query: a key that overflows in a kept row is the query's error, and a dropped row's is not" {
    var why: ?Decline = null;
    const sql = "select b.bucket, count(*) from 'probe' s join 'build' b on s.k + 3 = b.k group by b.bucket";
    try testing.expectError(error.IntegerOverflowAdd, runText(sql, 64 << 20, false, &why));
    try testing.expectError(error.IntegerOverflowAdd, runText(sql, 64 << 20, true, &why));
    try testing.expectEqual(@as(?Decline, null), why);
}

test "rebuild query: the ledger holds the files and refuses cleanly" {
    var why: ?Decline = null;
    const sql = "select b.bucket, sum(s.amount), count(*) from 'big' s join 'build' b " ++
        "on s.k = b.k - 5 group by b.bucket";
    // Less than big.parquet's own bytes: the read itself is refused.
    try testing.expectError(error.ExceededMemoryBudget, runText(sql, 40_000, false, &why));
    // Every limit from nothing to enough: a refusal or the answer, never a decline, and nothing left drawn.
    var limit: usize = 0;
    var refused: usize = 0;
    while (limit < 400_000) : (limit += 997) {
        if (runText(sql, limit, limit % 2 == 0, &why)) |ran| {
            defer testing.allocator.free(ran.text);
            try testing.expect(std.mem.startsWith(u8, ran.text, "[[30, 239807672958224299734, 52], "));
        } else |err| {
            try testing.expectEqual(error.ExceededMemoryBudget, err);
            refused += 1;
        }
        try testing.expectEqual(@as(?Decline, null), why);
    }
    try testing.expect(refused > 40 and refused < 400);
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var answer = try runWith(testing.allocator, &ledger, sql, &why, .{ .opener = fixtures });
    defer answer.deinit();
    try testing.expect(ledger.peak.load(.monotonic) > @embedFile("testdata/big.parquet").len);
}

test "rebuild query: what would be answered incorrectly or not at all is declined by name" {
    const tail = " group by b.bucket";
    const from = "from 'probe' s join 'build' b on ";
    // The documented order makes the larger side probe; a build that is a filtered union or spans row groups waits.
    try expectDeclined(.build_needs_compaction, "with s as (select * from 'probe' where idx < 2 union all " ++
        "select * from 'probe' where idx > 6) " ++
        "select b.bucket, count(*) from s join 'build' b on s.k + 3 = b.k" ++ tail);
    try expectDeclined(.build_needs_compaction, "select b.bucket, count(*) " ++
        "from 'big' s join 'build_two_groups' b on s.k = b.k" ++ tail);
    try expectDeclined(.arm_layout, "with s as (select * from 'probe' where idx < 2 " ++
        "union all select * from 'probe_swapped') " ++
        "select b.bucket, count(*) from s join 'build' b on s.k = b.k" ++ tail);
    try expectDeclined(.select_item, "select b.bucket, sum(s.amount), sum(b.idx) " ++ from ++ "s.k = b.k" ++ tail);
    try expectDeclined(.select_item, "select b.bucket, sum(s.amount), sum(s.idx) " ++ from ++ "s.k = b.k" ++ tail);
    try expectDeclined(.unknown_column, "select b.bucket, sum(s.nope) " ++ from ++ "s.k = b.k" ++ tail);
    try expectDeclined(.column_type, "select b.name, count(*) " ++ from ++ "s.k = b.k group by b.name");
    try expectDeclined(.key_type, "select b.bucket, count(*) " ++ from ++ "s.k + 3000000000 = b.k" ++ tail);
}

test "rebuild query: `run` reads the files the SQL names" {
    var tmp = @import("../../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    inline for (.{ "probe", "build" }) |name| {
        const fd = try local_fs.createFile(try std.fmt.allocPrint(a, "{s}/{s}.parquet", .{ tmp.path, name }));
        defer local_fs.close(fd);
        try local_fs.writeAll(fd, @embedFile("testdata/" ++ name ++ ".parquet"));
    }
    const sql = try std.fmt.allocPrint(a, "with s as (select * from '{0s}/probe.parquet' where idx <> 2) " ++
        "select b.bucket, sum(s.amount), count(*) from s join '{0s}/build.parquet' b " ++
        "on s.k + 3 = b.k group by b.bucket", .{tmp.path});
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var why: ?Decline = null;
    var answer = try run(testing.allocator, &ledger, sql, &why);
    defer answer.deinit();
    const text = try answer.json(a);
    try testing.expectEqualStrings("[[30, 27, 3], [20, 14, 2], [null, 19, 2]]", text);
    try testing.expectEqual(answer.stats.kept, answer.stats.probed);
    try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
}
