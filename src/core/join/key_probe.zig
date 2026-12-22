//! One equi-join probe operation: plan -> bound key batch -> selective key filter -> lookup or hash probe.
//!
//! The plan names each side's key once (`bound_key.Binding`: signed `ast.IntType`, or `null` for a bare string/bytes
//! column with `.column` only and no `NumSet` filter). The operation evaluates the probe key once per batch
//! (`bound_key.Reader`) and every consumer reads that one evaluated column: the selective filter (`in_set.NumSet`),
//! the N:1 lookup loop (`lookup.Join`, dense-rank or open-addressing), and the general hash probe
//! (`hash_join.Table`). None sees the raw column or the plan's operation, so they cannot disagree about the offset,
//! the overflow rule or the type, and none can run before the check.
//!
//! Loop choice lives in one place (`init`). During the private build, `KeyProbe` builds `lookup.Join` directly via
//! `lookup.rowsOf` (sharing `keepKeys`/`layKeys`, no uniqueness prescan). If every non-NULL build key is unique, the
//! lookup loop runs; on `DuplicateBuildKey`, the lookup arena is freed and `hash_join.Table` is built before any
//! pair leaves the operation.
//!
//! The filter only narrows the selection handed to the probe. It changes no pair and no order: a row it drops has no
//! build match. It is legal only where an unmatched probe row may vanish, which the planner states in
//! `Plan.selective`. Rows keep their batch positions; the caller maps them to input ordinals from its own batch.
//!
//! Optional state (selective filter, lookup Bloom filter, coded-probe lookup cache) draws through `optional`, never
//! costing the join an answer. When the ledger refuses required work while optional state holds bytes, `yield` gives
//! all optional bytes back for good and that one in-hand step runs again, once.

const std = @import("std");
const builtin = @import("builtin");
const eval = @import("../filter/eval.zig");
const selection = @import("../filter/selection.zig");
const in_set = @import("../filter/in_set.zig");
const core_memory = @import("../memory.zig");
const hash_join = @import("hash_join.zig");
const lookup = @import("lookup.zig");
const bound_key = @import("bound_key.zig");

pub const Plan = struct {
    probe: bound_key.Binding,
    build: bound_key.Binding,
    /// An unmatched probe row is not in the answer (INNER, SEMI), so it may be dropped before the probe. False for a
    /// preserved probe side (LEFT, ANTI), where dropping it would lose a row.
    selective: bool,
};

pub const Loop = enum { lookup, hash };
pub const LookupKind = enum { empty, dense, hash };

/// Test-only overrides for forcing a specific execution loop. Rejected at compile time outside tests.
pub const TestControl = struct {
    loop: enum { auto, lookup, hash } = .auto,
    lookup_hash: bool = false,
    bloom: lookup.BloomMode = .auto,
};

/// `P` and `B`: the probe and build key columns' decoded types (`i32`, `i64` or `[]const u8`). Physical layout only.
pub fn KeyProbe(comptime P: type, comptime B: type) type {
    const is_str = P == []const u8;
    comptime {
        if (is_str != (B == []const u8)) @compileError("KeyProbe: string keys must match on both sides");
    }
    const col_field = if (is_str) "string" else @typeName(P);
    return struct {
        const Self = @This();
        const A = std.mem.Allocator;
        const Budget = core_memory.SharedBudget;
        const Src = bound_key.Source;
        const ProbeReader = bound_key.Reader(P);
        const BuildReader = bound_key.Reader(B);
        const Set = if (is_str) void else in_set.NumSet(P);

        /// What the join cannot run without draws from the ledger through this: build index and key scratch.
        charged: core_memory.Charged,
        /// What it can run without: selective filter, masks, Bloom filter, coded-probe `by_code` cache.
        optional: core_memory.Charged,
        reader: ProbeReader,
        scratch: ProbeReader.Scratch = undefined,
        lookup_arena: std.heap.ArenaAllocator = undefined,
        index: Index = undefined,
        filter: Filter = .off,
        arena: std.heap.ArenaAllocator = undefined,
        mask: []u64 = &.{},
        match: []u8 = &.{},
        by_code: []u32 = &.{},
        /// The decoded row group whose key dictionary `by_code` holds, entry by entry, as build rows
        /// (`probeAligned`). Its caller names the group: a dictionary's address or length says nothing of whose it is.
        mapped: ?u64 = null,
        /// The index and the filter's set are another operation's (`share`): read, never changed or freed here.
        borrowed: bool = false,
        narrowed: selection.SelectionVector = undefined,
        stats: Stats = .{},

        const Index = union(enum) {
            lookup: *lookup.Join,
            hash: struct { table: hash_join.Table, probe_scratch: hash_join.ProbeScratch },
        };

        /// `none`: the build holds no key, so no probe row matches.
        const Filter = if (is_str) enum { off } else union(enum) { off, none, set: Set };

        /// Rows WHERE kept, and rows that went on to the probe. Equal with the filter off.
        pub const Stats = struct { kept: u64 = 0, probed: u64 = 0 };

        /// One probe batch, ready to drain. Expires at the next `begin`.
        pub const Prepared = struct {
            state: union(enum) { hash: hash_join.ProbeChunk, lookup: lookup.Join.ProbeBatch(P) },
            selected: ?*const selection.SelectionVector,
        };

        pub const InitError = bound_key.OpenError || bound_key.Error || hash_join.BuildError;
        pub const TestInitError = InitError || error{DuplicateBuildKey};
        pub const Error = bound_key.Error || hash_join.ProbeError;
        const Selection = selection.SelectionVector;

        /// Reads the whole build side once. `op` must not move afterwards: its allocators and the chunks it hands out
        /// point into it. `build` must be compacted (no selection): the index records build rows by position.
        pub fn init(op: *Self, gpa: A, ledger: *Budget, plan: Plan, build: Src, threads: usize) InitError!void {
            if (!builtin.is_test) return op.initWith(gpa, ledger, plan, build, threads, {});
            return op.initWith(gpa, ledger, plan, build, threads, .{}) catch |err| switch (err) {
                error.DuplicateBuildKey => unreachable,
                else => |e| return e,
            };
        }

        /// Test-only initializer forcing a specific loop (`lookup`, `hash`, `lookup_hash`, `bloom`).
        pub fn initForTest(
            op: *Self,
            gpa: A,
            ledger: *Budget,
            plan: Plan,
            build: Src,
            threads: usize,
            ctrl: TestControl,
        ) TestInitError!void {
            if (!builtin.is_test) @compileError("KeyProbe.initForTest is test-only");
            return op.initWith(gpa, ledger, plan, build, threads, ctrl);
        }

        const Ctrl = if (builtin.is_test) TestControl else void;
        const InitRet = if (builtin.is_test) TestInitError else InitError;

        fn initWith(op: *Self, gpa: A, ledger: *Budget, plan: Plan, build: Src, n: usize, control: Ctrl) InitRet!void {
            const reader = try ProbeReader.open(plan.probe);
            const build_reader = try BuildReader.open(plan.build);
            op.* = .{
                .charged = .{ .child = gpa, .budget = ledger },
                .optional = .{ .child = gpa, .budget = ledger },
                .reader = reader,
            };
            const a = op.charged.allocator();
            op.lookup_arena = .init(a);
            errdefer op.lookup_arena.deinit();
            op.arena = .init(op.optional.allocator());
            errdefer op.arena.deinit();
            var build_scratch: BuildReader.Scratch = .{ .gpa = a };
            defer build_scratch.deinit();
            const keys = build_reader.next(&build_scratch, build) catch |err| {
                const refused = err == error.OutOfMemory and op.charged.refused.load(.monotonic);
                return if (refused) error.JoinBuildExceedsBudget else err;
            };
            if (keys.selected != null) return error.BadColumn;

            // INTEGER against INTEGER compares in 32 bits; any wider integer widens both; strings compare by bytes.
            const spec: hash_join.KeySpec = .{ .domain = if (is_str) .string else if (P == i32 and B == i32) .i32 else .i64 };
            const mode: @FieldType(TestControl, "loop") = if (builtin.is_test) control.loop else .auto;
            const force_hash = if (builtin.is_test) control.lookup_hash else false;
            const kslice: []const eval.Batch.Column = &.{keys.key};
            op.index = if (mode == .hash)
                .{ .hash = .{
                    .table = try hash_join.Table.build(gpa, ledger, &.{spec}, kslice, keys.rows, n),
                    .probe_scratch = .init(gpa, ledger),
                } }
            else blk: {
                const la = op.lookup_arena.allocator();
                const got = if (builtin.is_test)
                    lookup.rowsOfForTest(la, a, keys.key, keys.rows, n, force_hash)
                else
                    lookup.rowsOf(la, a, keys.key, keys.rows, n);
                break :blk if (got) |j| .{ .lookup = j } else |err| switch (err) {
                    error.DuplicateBuildKey => dup: {
                        _ = op.lookup_arena.reset(.free_all);
                        if (mode == .lookup) return error.DuplicateBuildKey;
                        const table = try hash_join.Table.build(gpa, ledger, &.{spec}, kslice, keys.rows, n);
                        break :dup .{ .hash = .{ .table = table, .probe_scratch = .init(gpa, ledger) } };
                    },
                    error.OutOfMemory => return if (op.charged.refused.load(.monotonic))
                        error.JoinBuildExceedsBudget
                    else
                        error.OutOfMemory,
                    error.JoinBuildExceedsBudget, error.JoinKeyType, error.BadColumn => |e| return e,
                    else => unreachable,
                };
            };
            errdefer op.deinitIndex();

            // Optional state draws only after the required build index has its bytes.
            if (comptime !is_str) {
                if (op.index == .lookup) {
                    const bloom_mode = if (builtin.is_test) control.bloom else .auto;
                    op.index.lookup.attachBloom(op.optional.allocator(), bloom_mode) catch |err| {
                        if (!op.optional.refused.load(.monotonic)) return err;
                        op.optional.refused.store(false, .monotonic);
                    };
                }
                if (plan.selective) op.filter = setOf(op.arena.allocator(), keys) catch |err| off: {
                    if (!op.optional.refused.load(.monotonic)) return err;
                    op.yield();
                    break :off .off;
                };
            }
            op.scratch = .{ .gpa = a };
        }

        fn deinitIndex(op: *Self) void {
            switch (op.index) {
                .lookup => |j| if (!op.borrowed) j.dropBloom(op.optional.allocator()),
                .hash => |*h| {
                    h.probe_scratch.deinit();
                    if (!op.borrowed) h.table.deinit();
                },
            }
        }

        /// A further operation over `of`'s build, for another worker, so the build is read and indexed once however
        /// many workers probe it. `of` outlives it, and is not probed, given a filter set or made to yield once it
        /// is shared.
        ///
        /// A borrower only reads what it shares: the index (its keys, rows and Bloom filter) and the filter set.
        /// Probing either takes a const pointer and writes nowhere inside it. All a borrower writes is its own: the
        /// probe scratch, the masks, the code map, the counts in `stats`, and the `refused` flags of its two
        /// allocators. So `yield` on a borrower gives back its masks and code map only, and the shared optional parts
        /// stay charged to `of` until `of` is closed; whether they are built at all is settled before it is shared.
        pub fn share(op: *Self, gpa: A, ledger: *Budget, of: *const Self) void {
            op.* = .{
                .charged = .{ .child = gpa, .budget = ledger },
                .optional = .{ .child = gpa, .budget = ledger },
                .reader = of.reader,
                .borrowed = true,
            };
            op.lookup_arena = .init(op.charged.allocator());
            op.arena = .init(op.optional.allocator());
            op.index = switch (of.index) {
                .lookup => |j| .{ .lookup = j },
                .hash => |h| .{ .hash = .{ .table = h.table, .probe_scratch = .init(gpa, ledger) } },
            };
            op.filter = of.filter;
            op.scratch = .{ .gpa = op.charged.allocator() };
        }

        /// The selective filter's set for an operation opened without one (`Plan.selective` false), from the same
        /// build: for a plan that finds only after its indexes are built that a step will want it.
        pub fn attachFilter(op: *Self, plan: Plan, build: Src) InitError!void {
            if (comptime is_str) return;
            if (op.filter != .off) return;
            const build_reader = try BuildReader.open(plan.build);
            var build_scratch: BuildReader.Scratch = .{ .gpa = op.charged.allocator() };
            defer build_scratch.deinit();
            const keys = build_reader.next(&build_scratch, build) catch |err| {
                const refused = err == error.OutOfMemory and op.charged.refused.load(.monotonic);
                return if (refused) error.JoinBuildExceedsBudget else err;
            };
            op.filter = setOf(op.arena.allocator(), keys) catch |err| off: {
                if (!op.optional.refused.load(.monotonic)) return err;
                op.optional.refused.store(false, .monotonic);
                _ = op.arena.reset(.free_all);
                break :off .off;
            };
        }

        fn hasOptional(op: *const Self) bool {
            const bloomed = op.index == .lookup and op.index.lookup.keys == .hash and
                op.index.lookup.keys.hash.bloom.len != 0;
            // A borrowed set or Bloom filter holds no byte of this operation's to give back.
            const held = !op.borrowed and (op.filter != .off or bloomed);
            return held or op.mask.len != 0 or op.match.len != 0 or op.by_code.len != 0;
        }

        fn clearFilterScratch(op: *Self) void {
            const a = op.optional.allocator();
            a.free(op.mask);
            a.free(op.match);
            op.mask = &.{};
            op.match = &.{};
            op.optional.refused.store(false, .monotonic);
        }

        /// Gives back every byte held by optional state and disables the selective filter for this operation.
        fn yield(op: *Self) void {
            const a = op.optional.allocator();
            op.clearFilterScratch();
            a.free(op.by_code);
            op.by_code = &.{};
            op.mapped = null;
            _ = op.arena.reset(.free_all);
            op.filter = .off;
            if (op.index == .lookup and !op.borrowed) op.index.lookup.dropBloom(a);
        }

        pub fn deinit(op: *Self) void {
            const a = op.optional.allocator();
            op.deinitIndex();
            op.lookup_arena.deinit();
            op.scratch.deinit();
            a.free(op.mask);
            a.free(op.match);
            a.free(op.by_code);
            op.arena.deinit();
            op.* = undefined;
        }

        /// Which loop `init` chose for this operation.
        pub fn activeLoop(op: *const Self) Loop {
            return if (op.index == .lookup) .lookup else .hash;
        }

        /// The underlying lookup representation when `activeLoop() == .lookup`.
        pub fn lookupKind(op: *const Self) ?LookupKind {
            if (op.index != .lookup) return null;
            const j = op.index.lookup;
            return if (j.n == 0) .empty else if (j.keys == .dense) .dense else .hash;
        }

        /// The build's keys as the probe's type. A NULL key, or one the probe's type cannot hold, matches nothing.
        fn setOf(arena: std.mem.Allocator, keys: bound_key.Keys) error{OutOfMemory}!Filter {
            const c = @field(keys.key, @typeName(B));
            const vals = try arena.alloc(P, keys.rows);
            var n: usize = 0;
            for (0..keys.rows) |i| {
                if (c.def_levels) |dl| if (dl[i] < c.max_def) continue;
                const v: B = if (c.codesOnly()) c.dict[c.codes.?[i]] else c.values[i];
                vals[n] = std.math.cast(P, v) orelse continue;
                n += 1;
            }
            return if (n == 0) .none else .{ .set = try Set.init(arena, vals[0..n]) };
        }

        fn grown(op: *Self, comptime E: type, buf: *[]E, n: usize) error{OutOfMemory}![]E {
            if (buf.len < n) {
                const a = op.optional.allocator();
                a.free(buf.*);
                buf.* = &.{};
                buf.* = try a.alloc(E, n);
            }
            return buf.*[0..n];
        }

        /// Evaluates the batch's key once, prepares the active probe loop over that evaluated column, and narrows the
        /// selection to rows whose key the build holds where the ledger has room for it.
        pub fn begin(op: *Self, src: bound_key.Source) Error!Prepared {
            op.charged.refused.store(false, .monotonic);
            const keys = op.reader.next(&op.scratch, src) catch |err| again: {
                // Only the ledger's own refusal, and only while optional state holds bytes it can give back.
                if (err != error.OutOfMemory or !op.charged.refused.load(.monotonic)) return err;
                if (!op.hasOptional()) return error.ExceededMemoryBudget;
                op.yield();
                break :again op.reader.next(&op.scratch, src) catch |e| return op.charged.refusal(e);
            };
            const n = keys.rows;
            op.stats.kept += if (keys.selected) |s| s.count() else n;
            const state: @FieldType(Prepared, "state") = switch (op.index) {
                .hash => |*h| .{ .hash = h.table.prepareProbe(&h.probe_scratch, &.{keys.key}, n) catch |err| again: {
                    if (err != error.ExceededMemoryBudget or !op.hasOptional()) return err;
                    op.yield();
                    h.probe_scratch.deinit();
                    h.probe_scratch = .init(op.charged.child, op.charged.budget);
                    break :again try h.table.prepareProbe(&h.probe_scratch, &.{keys.key}, n);
                } },
                .lookup => |j| blk: {
                    const c = @field(keys.key, col_field);
                    op.mapped = null;
                    const by_code: []const u32 = if (n != 0 and j.n != 0 and c.codesOnly()) bc: {
                        const buf = op.grown(u32, &op.by_code, c.dict.len) catch |err| {
                            if (!op.optional.refused.load(.monotonic)) return err;
                            op.optional.allocator().free(op.by_code);
                            op.by_code = &.{};
                            op.optional.refused.store(false, .monotonic);
                            break :bc &.{};
                        };
                        j.fillCodeMap(P, true, c.dict, buf);
                        break :bc buf;
                    } else &.{};
                    break :blk .{ .lookup = .{ .col = c, .rows = n, .by_code = by_code } };
                },
            };
            const selected = op.narrow(keys) catch |err| unfiltered: {
                if (!op.optional.refused.load(.monotonic)) return err;
                // No room for this batch's mask: it goes unfiltered. The set stays for a batch that fits.
                op.clearFilterScratch();
                break :unfiltered keys.selected;
            };
            op.stats.probed += if (selected) |s| s.count() else n;
            var prep: Prepared = .{ .state = state, .selected = selected };
            if (prep.state == .lookup) prep.state.lookup.sel = selected;
            return prep;
        }

        /// Whether the build holds each key once: a probe row then has one build row or none, and `probeAligned`
        /// names it without pairs.
        pub fn unique(op: *const Self) bool {
            return op.index == .lookup;
        }

        /// Whether the build holds no non-null key: an inner join keeps no row without reading the probe key.
        pub fn empty(op: *const Self) bool {
            return op.index == .lookup and op.index.lookup.n == 0;
        }

        /// For a `unique` build, the batch's join in place: the key is evaluated once, each row `sel` keeps gets its
        /// build row in `rows` when that is wanted (`hash_join.EMPTY` without a match), and unless `keep` a row
        /// without a match leaves `sel`. `src.rows.selected` is `sel` or null. No pairs. `group` names the decoded
        /// row group the batch is a window of: a key that arrives as codes is looked up once per entry of its
        /// dictionary for the whole group, not once per window, and the rows read the answer by code. With
        /// `narrow_first`, never beside `keep`, and no such map, the selective filter drops the rows whose key the
        /// build does not hold before any is looked up, as `begin` does: worth its pass where the build holds few of
        /// the keys. The map already answers that for every row it serves.
        pub fn probeAligned(
            op: *Self,
            src: bound_key.Source,
            group: u64,
            sel: *selection.SelectionVector,
            keep: bool,
            rows: ?[]u32,
            narrow_first: bool,
        ) Error!void {
            const j = op.index.lookup;
            // A build that holds no key keeps no row in an inner join, stored or computed key (matching the CLI).
            // An outer join (`keep`) still evaluates a computed key, for the error a kept row's may raise.
            if (j.n == 0 and !keep) {
                op.stats.kept += sel.count();
                sel.clearAll();
                return;
            }
            op.charged.refused.store(false, .monotonic);
            const keys = op.reader.next(&op.scratch, src) catch |err| again: {
                if (err != error.OutOfMemory or !op.charged.refused.load(.monotonic)) return err;
                if (!op.hasOptional()) return error.ExceededMemoryBudget;
                op.yield();
                break :again op.reader.next(&op.scratch, src) catch |e| return op.charged.refusal(e);
            };
            const c = @field(keys.key, col_field);
            // One lookup per dictionary entry where the ledger has room for the map; per row without it.
            const by_code: []const u32 = if (keys.rows != 0 and j.n != 0 and c.codesOnly()) map: {
                if (op.mapped == group and op.by_code.len >= c.dict.len) break :map op.by_code[0..c.dict.len];
                op.mapped = null;
                const buf = op.grown(u32, &op.by_code, c.dict.len) catch |err| {
                    if (!op.optional.refused.load(.monotonic)) return err;
                    op.optional.allocator().free(op.by_code);
                    op.by_code = &.{};
                    op.optional.refused.store(false, .monotonic);
                    break :map &.{};
                };
                j.fillCodeMap(P, true, c.dict, buf);
                op.mapped = group;
                break :map buf;
            } else &.{};
            op.stats.kept += sel.count();
            if (narrow_first and !keep and by_code.len == 0) {
                var all = keys;
                all.selected = sel;
                // No room for the mask: the rows go to the lookup unfiltered, as in `begin`.
                if (op.narrow(all)) |kept| {
                    if (kept) |s| if (s != @as(*const Selection, sel)) @memcpy(sel.mask, s.mask);
                } else |err| {
                    if (!op.optional.refused.load(.monotonic)) return err;
                    op.clearFilterScratch();
                }
            }
            op.stats.probed += j.scanRows(P, .{ .col = c, .rows = keys.rows, .by_code = by_code }, sel, keep, rows);
        }

        /// `keys.selected` less the rows whose key the build does not hold, or `keys.selected` itself with no filter.
        fn narrow(op: *Self, keys: bound_key.Keys) error{OutOfMemory}!?*const Selection {
            if (comptime is_str) return keys.selected;
            const n = keys.rows;
            if (op.filter == .off or n == 0) return keys.selected;
            const c = @field(keys.key, @typeName(P));
            // Both buffers before either is written: a refusal leaves no half-made selection behind.
            const mask = try op.grown(u64, &op.mask, (n + 63) / 64);
            const coded = op.filter == .set and c.codesOnly();
            const match: []u8 = if (coded) try op.grown(u8, &op.match, c.dict.len) else &.{};
            if (keys.selected) |s| {
                @memcpy(mask, s.mask);
                op.narrowed = .{ .allocator = undefined, .len = n, .mask = mask, .owned = false };
            } else op.narrowed = .borrowed(mask, n);
            switch (op.filter) {
                .off => unreachable,
                .none => op.narrowed.clearAll(),
                .set => |*set| {
                    const dl: ?[]const u32 = if (c.def_levels) |d| d[0..n] else null;
                    if (c.codesOnly()) {
                        // One test per dictionary entry; the rows read the answer by code.
                        for (match, c.dict) |*m, v| m.* = @intFromBool(set.contains(v));
                        eval.applyCodeMatch(c.codes.?[0..n], match, dl, c.max_def, &op.narrowed);
                    } else in_set.filterWords(P, set, false, c.values[0..n], dl, c.max_def, mask);
                },
            }
            return &op.narrowed;
        }

        /// Exact match count for the prepared batch across either loop.
        pub fn countMatches(op: *const Self, prepared: *const Prepared) Error!u64 {
            return switch (op.index) {
                .hash => |*h| h.table.countMatches(&prepared.state.hash, prepared.selected),
                .lookup => |j| blk: {
                    var pos: usize = 0;
                    break :blk j.scanPairs(false, P, prepared.state.lookup, &pos, {});
                },
            };
        }

        /// Fills `out` with `(probe row, build row)` pairs in probe order, a probe row's matches in build order. True
        /// when the batch is spent; otherwise call again with the same cursor.
        pub fn drain(
            op: *const Self,
            prepared: *const Prepared,
            cursor: *hash_join.Cursor,
            out: *hash_join.Pairs,
        ) Error!bool {
            return switch (op.index) {
                .hash => |*h| h.table.probe(&prepared.state.hash, prepared.selected, cursor, out),
                .lookup => |j| blk: {
                    const done = j.scanPairs(true, P, prepared.state.lookup, &cursor.probe_pos, out);
                    if (done) cursor.* = .{ .probe_pos = prepared.state.lookup.rows };
                    break :blk done;
                },
            };
        }
    };
}

const testing = std.testing;
const Batch = eval.Batch;
const dim: bound_key.BindingId = @fromBackingInt(@intCast(0));
const fact: bound_key.BindingId = @fromBackingInt(@intCast(1));
const max32 = std.math.maxInt(i32);

const Pair = [2]u32;
const Ran = struct { pairs: [64]Pair = undefined, len: usize = 0, kept: u64 = 0, probed: u64 = 0, peak: usize = 0 };

fn planOf(selective: bool, probe_op: bound_key.Op) Plan {
    return .{
        .probe = .{ .producer = fact, .col_idx = 0, .sql = .i32, .op = probe_op },
        .build = .{ .producer = dim, .col_idx = 0, .sql = .i32 },
        .selective = selective,
    };
}

/// Runs every probe batch through one operation, draining `refill` pairs at a time so matches cross refills.
fn run(
    comptime P: type,
    comptime B: type,
    gpa: std.mem.Allocator,
    p: Plan,
    build: *const Batch,
    probes: []const bound_key.Source,
    refill: usize,
) !Ran {
    return runAt(P, B, gpa, p, build, probes, refill, 64 << 20);
}

fn runAt(
    comptime P: type,
    comptime B: type,
    gpa: std.mem.Allocator,
    p: Plan,
    build: *const Batch,
    probes: []const bound_key.Source,
    refill: usize,
    limit: usize,
) !Ran {
    var ledger: core_memory.SharedBudget = .{ .limit = limit };
    var out: Ran = .{};
    {
        var op: KeyProbe(P, B) = undefined;
        try op.init(gpa, &ledger, p, .{ .producer = dim, .rows = .{ .batch = build } }, 1);
        defer op.deinit();
        var base: u32 = 0;
        for (probes) |src| {
            const prepared = try op.begin(src);
            var cursor: hash_join.Cursor = .{};
            var done = false;
            while (!done) {
                var probe_rows: [8]u32 = undefined;
                var build_rows: [8]u32 = undefined;
                var pairs: hash_join.Pairs = .{ .probe = probe_rows[0..refill], .build = build_rows[0..refill] };
                done = try op.drain(&prepared, &cursor, &pairs);
                for (probe_rows[0..pairs.len], build_rows[0..pairs.len]) |pr, br| {
                    out.pairs[out.len] = .{ base + pr, br };
                    out.len += 1;
                }
            }
            base += @intCast(src.rows.batch.num_rows);
        }
        out.kept = op.stats.kept;
        out.probed = op.stats.probed;
    }
    // Scratch, set, masks and table are all back.
    try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
    out.peak = ledger.peak.load(.monotonic);
    return out;
}

fn nullable(values: []const i32, defs: []const u32) Batch.Column {
    return .{ .i32 = .{ .values = values, .def_levels = defs, .max_def = 1, .has_nulls = true } };
}

test "key probe: selective on and off give the same ordered pairs, repeated keys included, and on probes fewer rows" {
    // dim.key = 5, 7, 5, NULL, 9. Probe key + 1 over two batches, one plain and one coded, with WHERE and a NULL.
    const build: Batch = .{ .cols = &.{nullable(&.{ 5, 7, 5, 0, 9 }, &.{ 1, 1, 1, 0, 1 })}, .num_rows = 5 };
    // Row:      0  1   2     3  4  5      key + 1: 5, 100, NULL, 7, 5 (WHERE dropped, would overflow), 3
    const first = [_]Batch.Column{nullable(&.{ 4, 99, max32, 6, max32, 2 }, &.{ 1, 1, 0, 1, 1, 1 })};
    const plain: Batch = .{ .cols = &first, .num_rows = 6 };
    var bits = [_]u64{0};
    var where = selection.SelectionVector.borrowed(&bits, 6);
    where.set(4, false);
    // Row:      6  7  8  9      key + 1: 9, 5, 42, 7. The dictionary's last entry would overflow; no row holds it.
    var coded: eval.ColumnT(i32) = .{ .values = &.{}, .codes = &.{ 0, 1, 2, 3 }, .dict = &.{ 8, 4, 41, 6, max32 } };
    coded.max_def = 0;
    const second: Batch = .{ .cols = &.{.{ .i32 = coded }}, .num_rows = 4 };
    const probes = [_]bound_key.Source{
        .{ .producer = fact, .rows = .{ .batch = &plain, .selected = &where } },
        .{ .producer = fact, .rows = .{ .batch = &second } },
    };
    const want = [_]Pair{ .{ 0, 0 }, .{ 0, 2 }, .{ 3, 1 }, .{ 6, 4 }, .{ 7, 0 }, .{ 7, 2 }, .{ 9, 1 } };
    for ([_]usize{ 1, 3, 8 }) |refill| {
        const off = try run(i32, i32, testing.allocator, planOf(false, .{ .add = 1 }), &build, &probes, refill);
        const on = try run(i32, i32, testing.allocator, planOf(true, .{ .add = 1 }), &build, &probes, refill);
        try testing.expectEqualSlices(Pair, &want, off.pairs[0..off.len]);
        try testing.expectEqualSlices(Pair, &want, on.pairs[0..on.len]);
        // 9 rows survive WHERE. Off, all reach the probe (the NULL too). On, only the 5 whose key the build holds.
        try testing.expectEqual(@as(u64, 9), off.kept);
        try testing.expectEqual(@as(u64, 9), off.probed);
        try testing.expectEqual(@as(u64, 9), on.kept);
        try testing.expectEqual(@as(u64, 5), on.probed);
    }
}

test "key probe: the filter never hides an overflow, and an empty build still checks every kept key" {
    const build: Batch = .{ .cols = &.{nullable(&.{ 5, 7 }, &.{ 1, 1 })}, .num_rows = 2 };
    const empty: Batch = .{ .cols = &.{nullable(&.{0}, &.{0})}, .num_rows = 1 };
    // max32 + 1 has no build match under any wrap the filter could be handed; it must fail, not be filtered.
    const bad: Batch = .{ .cols = &.{nullable(&.{ 4, max32 }, &.{ 1, 1 })}, .num_rows = 2 };
    const good: Batch = .{ .cols = &.{nullable(&.{ 4, 1 }, &.{ 1, 1 })}, .num_rows = 2 };
    for ([_]bool{ false, true }) |selective| {
        const p = planOf(selective, .{ .add = 1 });
        for ([_]*const Batch{ &build, &empty }) |b| {
            const src = [_]bound_key.Source{.{ .producer = fact, .rows = .{ .batch = &bad } }};
            try testing.expectError(error.IntegerOverflowAdd, run(i32, i32, testing.allocator, p, b, &src, 8));
        }
        const src = [_]bound_key.Source{.{ .producer = fact, .rows = .{ .batch = &good } }};
        const none = try run(i32, i32, testing.allocator, p, &empty, &src, 8);
        try testing.expectEqual(@as(usize, 0), none.len);
        try testing.expectEqual(@as(u64, if (selective) 0 else 2), none.probed);
        // A batch of another producer is refused before anything is read.
        const stranger = [_]bound_key.Source{.{ .producer = dim, .rows = .{ .batch = &good } }};
        try testing.expectError(error.WrongProducer, run(i32, i32, testing.allocator, p, &build, &stranger, 8));
    }
}

test "key probe: every set shape and mixed widths agree with the unfiltered probe" {
    // 40 build keys: dense (a bitmap), then spread over the whole range (a hash table); each with repeats.
    var dense: [40]i32 = undefined;
    var spread: [40]i32 = undefined;
    for (&dense, &spread, 0..) |*d, *s, i| {
        const k: i32 = @intCast(i % 30);
        d.* = k * 3;
        s.* = (k - 15) * 100_000_007 +% 5;
    }
    var probe_vals: [200]i32 = undefined;
    for (&probe_vals, 0..) |*v, i| v.* = if (i % 2 == 0) dense[i % 40] - 2 else spread[(i * 7) % 40] -% 2;
    probe_vals[17] = -1_000_000;
    for ([_][]const i32{ &dense, &spread }) |keys| {
        const build: Batch = .{ .cols = &.{.{ .i32 = .{ .values = keys } }}, .num_rows = keys.len };
        // 64 pairs fit `Ran`, so eight probe rows at a time; every slice's pairs are compared, in order.
        var matched: usize = 0;
        var dropped: u64 = 0;
        var at: usize = 0;
        while (at < 200) : (at += 8) {
            const slice: Batch = .{ .cols = &.{.{ .i32 = .{ .values = probe_vals[at..][0..8] } }}, .num_rows = 8 };
            const src = [_]bound_key.Source{.{ .producer = fact, .rows = .{ .batch = &slice } }};
            const off = try run(i32, i32, testing.allocator, planOf(false, .{ .add = 2 }), &build, &src, 5);
            const on = try run(i32, i32, testing.allocator, planOf(true, .{ .add = 2 }), &build, &src, 5);
            try testing.expectEqualSlices(Pair, off.pairs[0..off.len], on.pairs[0..on.len]);
            try testing.expectEqual(off.kept, off.probed);
            try testing.expect(on.probed <= on.kept);
            matched += on.len;
            dropped += on.kept - on.probed;
        }
        try testing.expect(matched != 0 and dropped != 0);
    }

    // A BIGINT build under an INTEGER probe: the key no INTEGER holds matches nothing, filtered or not.
    const wide: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &.{ 5, @as(i64, max32) + 1, 5 } } }}, .num_rows = 3 };
    const narrow: Batch = .{ .cols = &.{.{ .i32 = .{ .values = &.{ max32, 5, 6 } } }}, .num_rows = 3 };
    const src = [_]bound_key.Source{.{ .producer = fact, .rows = .{ .batch = &narrow } }};
    for ([_]bool{ false, true }) |selective| {
        var p = planOf(selective, .column);
        p.build.sql = .i64;
        const got = try run(i32, i64, testing.allocator, p, &wide, &src, 8);
        try testing.expectEqualSlices(Pair, &.{ .{ 1, 0 }, .{ 1, 2 } }, got.pairs[0..got.len]);
        try testing.expectEqual(@as(u64, if (selective) 1 else 3), got.probed);
    }
}

test "key probe: operations that share one build probe as their owner would, and give back only their own" {
    // A build of single keys takes the lookup; one that repeats a key, the hash table. Either is read and indexed
    // once, with its set from the start or attached later, and two more operations probe it.
    const single: Batch = .{ .cols = &.{nullable(&.{ 5, 7, 9, 0 }, &.{ 1, 1, 1, 0 })}, .num_rows = 4 };
    const repeated: Batch = .{ .cols = &.{nullable(&.{ 5, 7, 5, 0 }, &.{ 1, 1, 1, 0 })}, .num_rows = 4 };
    const probe: Batch = .{ .cols = &.{nullable(&.{ 4, 6, 8, 4, 1, 6 }, &.{ 1, 1, 1, 1, 0, 1 })}, .num_rows = 6 };
    const src = [_]bound_key.Source{.{ .producer = fact, .rows = .{ .batch = &probe } }};
    for ([_]*const Batch{ &single, &repeated }) |build| for ([_]bool{ true, false }) |from_start| {
        const p = planOf(true, .{ .add = 1 });
        const want = try run(i32, i32, testing.allocator, p, build, &src, 3);
        try testing.expect(want.len != 0 and want.probed < want.kept);
        var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
        var owner: KeyProbe(i32, i32) = undefined;
        const built: bound_key.Source = .{ .producer = dim, .rows = .{ .batch = build } };
        try owner.init(testing.allocator, &ledger, planOf(from_start, .{ .add = 1 }), built, 2);
        try owner.attachFilter(p, built);
        try testing.expectEqual(build == &single, owner.unique());
        const owned = ledger.used.load(.monotonic);
        var ops: [2]KeyProbe(i32, i32) = undefined;
        for (&ops) |*op| op.share(testing.allocator, &ledger, &owner);
        for (&ops) |*op| {
            try testing.expectEqual(owner.unique(), op.unique());
            var got: Ran = .{};
            const prepared = try op.begin(src[0]);
            var cursor: hash_join.Cursor = .{};
            var done = false;
            while (!done) {
                var probe_rows: [3]u32 = undefined;
                var build_rows: [3]u32 = undefined;
                var pairs: hash_join.Pairs = .{ .probe = &probe_rows, .build = &build_rows };
                done = try op.drain(&prepared, &cursor, &pairs);
                for (probe_rows[0..pairs.len], build_rows[0..pairs.len]) |pr, br| {
                    got.pairs[got.len] = .{ pr, br };
                    got.len += 1;
                }
            }
            try testing.expectEqualSlices(Pair, want.pairs[0..want.len], got.pairs[0..got.len]);
            try testing.expectEqual(want.kept, op.stats.kept);
            try testing.expectEqual(want.probed, op.stats.probed);
            // What it can run without is not its own to give: the owner's set and index stay whole.
            op.yield();
        }
        try testing.expect(ledger.used.load(.monotonic) >= owned);
        for (&ops) |*op| op.deinit();
        try testing.expectEqual(owned, ledger.used.load(.monotonic));
        try testing.expect(owner.filter != .off);
        owner.deinit();
        try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));
    };
}

test "key probe: a build with a selection is refused, and no allocation failure leaks or changes the pairs" {
    const build: Batch = .{ .cols = &.{nullable(&.{ 5, 7, 5 }, &.{ 1, 1, 1 })}, .num_rows = 3 };
    var bits = [_]u64{0};
    const some = selection.SelectionVector.borrowed(&bits, 3);
    var ledger: core_memory.SharedBudget = .{ .limit = 1 << 20 };
    var op: KeyProbe(i32, i32) = undefined;
    const selected: bound_key.Source = .{ .producer = dim, .rows = .{ .batch = &build, .selected = &some } };
    try testing.expectError(error.BadColumn, op.init(testing.allocator, &ledger, planOf(true, .column), selected, 1));
    try testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic));

    var coded: eval.ColumnT(i32) = .{ .values = &.{}, .codes = &.{ 0, 1, 0, 2 }, .dict = &.{ 4, 6, 1 } };
    coded.max_def = 0;
    const probe: Batch = .{ .cols = &.{.{ .i32 = coded }}, .num_rows = 4 };
    const src = [_]bound_key.Source{.{ .producer = fact, .rows = .{ .batch = &probe } }};
    const want = [_]Pair{ .{ 0, 0 }, .{ 0, 2 }, .{ 1, 1 }, .{ 2, 0 }, .{ 2, 2 } };
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        var failing = std.testing.FailingAllocator.init(testing.allocator, .{ .fail_index = fail_index });
        const got = run(i32, i32, failing.allocator(), planOf(true, .{ .add = 1 }), &build, &src, 2) catch |err| {
            try testing.expect(err == error.OutOfMemory or err == error.ExceededMemoryBudget);
            try testing.expect(failing.has_induced_failure);
            continue;
        };
        try testing.expectEqualSlices(Pair, &want, got.pairs[0..got.len]);
        if (!failing.has_induced_failure) break;
    }
    try testing.expect(fail_index > 3);
}

test "key probe: at any ledger the unfiltered join fits, the filter yields instead of failing or changing a pair" {
    // A BIGINT build, repeated keys, and three batches that grow, so the filter's bytes meet a later batch's.
    var build_vals: [300]i64 = undefined;
    for (&build_vals, 0..) |*v, i| v.* = @intCast((i % 150) * 7);
    const build: Batch = .{ .cols = &.{.{ .i64 = .{ .values = &build_vals } }}, .num_rows = 300 };
    var vals: [8]i32 = undefined;
    for (&vals, 0..) |*v, i| {
        const k: i32 = @intCast(i);
        v.* = k * 7 - 1 - 7 * @rem(k, 3);
    }
    var big: [1024]i32 = @splat(-5);
    big[1000] = 20;
    var coded: eval.ColumnT(i32) = .{ .values = &.{}, .codes = &.{ 0, 1, 2, 1 }, .dict = &.{ 6, 2, 13 } };
    coded.max_def = 0;
    const batches = [_]Batch{
        .{ .cols = &.{.{ .i32 = .{ .values = &vals } }}, .num_rows = 8 },
        .{ .cols = &.{.{ .i32 = coded }}, .num_rows = 4 },
        .{ .cols = &.{.{ .i32 = .{ .values = &big } }}, .num_rows = 1024 },
    };
    var probes: [3]bound_key.Source = undefined;
    for (&probes, &batches) |*s, *b| s.* = .{ .producer = fact, .rows = .{ .batch = b } };
    var p = planOf(false, .{ .add = 1 });
    p.build.sql = .i64;
    const off = try runAt(i32, i64, testing.allocator, p, &build, &probes, 8, 64 << 20);
    try testing.expect(off.len > 4);
    p.selective = true;
    const roomy = try runAt(i32, i64, testing.allocator, p, &build, &probes, 8, 64 << 20);
    try testing.expectEqualSlices(Pair, off.pairs[0..off.len], roomy.pairs[0..roomy.len]);
    try testing.expect(roomy.probed < roomy.kept);
    try testing.expect(roomy.peak > off.peak);

    // Every ledger from the unfiltered peak up to where the filter fits whole: the same pairs, never a refusal.
    var filtered_some = false;
    var yielded_some = false;
    var limit = off.peak;
    while (limit <= roomy.peak + 64) : (limit += 8) {
        const got = try runAt(i32, i64, testing.allocator, p, &build, &probes, 8, limit);
        try testing.expectEqualSlices(Pair, off.pairs[0..off.len], got.pairs[0..got.len]);
        try testing.expect(got.peak <= limit and got.probed <= got.kept and got.probed >= roomy.probed);
        if (got.probed < got.kept) filtered_some = true;
        if (got.probed > roomy.probed) yielded_some = true;
    }
    try testing.expect(filtered_some and yielded_some);

    // A ledger the hash table itself cannot fit is still the join's own refusal: the filter hides no failure. (Just
    // under the unfiltered peak the filtered run may fit, since a yield also restarts the probe scratch.)
    if (runAt(i32, i64, testing.allocator, p, &build, &probes, 8, 64)) |_| {
        return error.TestUnexpectedResult;
    } else |err| try testing.expectEqual(error.JoinBuildExceedsBudget, err);
}

test "key probe: probeAligned skips an empty build on inner joins and still checks overflow on outer joins" {
    const empty: Batch = .{ .cols = &.{nullable(&.{0}, &.{0})}, .num_rows = 1 };
    const bad: Batch = .{ .cols = &.{nullable(&.{ 4, max32 }, &.{ 1, 1 })}, .num_rows = 2 };
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var op: KeyProbe(i32, i32) = undefined;
    try op.init(testing.allocator, &ledger, planOf(false, .{ .add = 1 }), .{ .producer = dim, .rows = .{ .batch = &empty } }, 1);
    defer op.deinit();
    const src: bound_key.Source = .{ .producer = fact, .rows = .{ .batch = &bad } };
    var sel = try selection.SelectionVector.init(testing.allocator, 2);
    defer sel.deinit();
    try op.probeAligned(src, 0, &sel, false, null, false);
    try testing.expectEqual(@as(usize, 0), sel.count());
    try testing.expectEqual(@as(u64, 2), op.stats.kept);
    var outer_sel = try selection.SelectionVector.init(testing.allocator, 2);
    defer outer_sel.deinit();
    try testing.expectError(error.IntegerOverflowAdd, op.probeAligned(src, 0, &outer_sel, true, null, false));
}

test "key probe: string keys reuse lookup, fall back on duplicates, rebuild by_code per group, and yield on tight memory" {
    const str_plan: Plan = .{
        .probe = .{ .producer = fact, .col_idx = 0, .sql = null },
        .build = .{ .producer = dim, .col_idx = 0, .sql = null },
        .selective = false,
    };
    const str_null = struct {
        fn col(vals: []const []const u8, defs: []const u32) Batch.Column {
            return .{ .string = .{ .values = vals, .def_levels = defs, .max_def = 1, .has_nulls = true } };
        }
    }.col;

    // 1. Unique build (including empty string "" and NULL) vs duplicate build fallback.
    const uniq_build: Batch = .{ .cols = &.{str_null(&.{ "alpha", "", "ignored", "gamma" }, &.{ 1, 1, 0, 1 })}, .num_rows = 4 };
    const dup_build: Batch = .{ .cols = &.{str_null(&.{ "alpha", "beta", "alpha", "ignored" }, &.{ 1, 1, 1, 0 })}, .num_rows = 4 };
    const empty_build: Batch = .{ .cols = &.{str_null(&.{"ignored"}, &.{0})}, .num_rows = 1 };

    // Two coded groups whose dictionaries assign the same codes (0, 1, 2) to different strings.
    const g0_defs = [_]u32{ 1, 1, 1, 0, 1 };
    const g0_col: eval.ColumnT([]const u8) = .{
        .values = &.{},
        .codes = &.{ 0, 1, 2, 0, 0 },
        .dict = &.{ "alpha", "", "miss" },
        .def_levels = &g0_defs,
        .max_def = 1,
        .has_nulls = true,
    };
    const g1_defs = [_]u32{ 1, 1, 1, 1, 0 };
    const g1_col: eval.ColumnT([]const u8) = .{
        .values = &.{},
        .codes = &.{ 0, 1, 2, 1, 2 },
        .dict = &.{ "gamma", "alpha", "beta" },
        .def_levels = &g1_defs,
        .max_def = 1,
        .has_nulls = true,
    };
    const plain_col = str_null(&.{ "gamma", "miss", "", "alpha", "ignored" }, &.{ 1, 1, 1, 1, 0 });
    const g0_batch: Batch = .{ .cols = &.{.{ .string = g0_col }}, .num_rows = 5 };
    const g1_batch: Batch = .{ .cols = &.{.{ .string = g1_col }}, .num_rows = 5 };
    const plain_batch: Batch = .{ .cols = &.{plain_col}, .num_rows = 5 };

    {
        var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
        var op: KeyProbe([]const u8, []const u8) = undefined;
        try op.init(testing.allocator, &ledger, str_plan, .{ .producer = dim, .rows = .{ .batch = &uniq_build } }, 2);
        defer op.deinit();
        try testing.expectEqual(Loop.lookup, op.activeLoop());
        try testing.expect(op.unique());
        // share() across a second worker.
        var shared: KeyProbe([]const u8, []const u8) = undefined;
        shared.share(testing.allocator, &ledger, &op);
        defer shared.deinit();

        const want_rows = [3][5]u32{
            .{ 0, 1, hash_join.EMPTY, hash_join.EMPTY, 0 }, // g0: alpha, "", miss, NULL, alpha
            .{ 3, 0, hash_join.EMPTY, 0, hash_join.EMPTY }, // g1: gamma, alpha, beta, alpha, NULL
            .{ 3, hash_join.EMPTY, 1, 0, hash_join.EMPTY }, // plain: gamma, miss, "", alpha, NULL
        };
        const batches = [_]*const Batch{ &g0_batch, &g1_batch, &plain_batch };
        for ([_]*KeyProbe([]const u8, []const u8){ &op, &shared }) |p| {
            // Re-probing g0 -> g1 -> g0 -> plain forces by_code rebuilds per group id.
            for ([_]usize{ 0, 1, 0, 2 }, [_]u64{ 10, 11, 12, 13 }) |bi, gid| {
                var rows_buf: [5]u32 = undefined;
                var sel = try selection.SelectionVector.init(testing.allocator, 5);
                defer sel.deinit();
                try p.probeAligned(.{ .producer = fact, .rows = .{ .batch = batches[bi] } }, gid, &sel, true, &rows_buf, false);
                try testing.expectEqualSlices(u32, &want_rows[bi], &rows_buf);
                var inner_sel = try selection.SelectionVector.init(testing.allocator, 5);
                defer inner_sel.deinit();
                try p.probeAligned(.{ .producer = fact, .rows = .{ .batch = batches[bi] } }, gid, &inner_sel, false, &rows_buf, false);
                for (want_rows[bi], 0..) |wr, r| try testing.expectEqual(wr != hash_join.EMPTY, inner_sel.isActive(r));
            }
        }
        // Tight memory: refuse by_code allocation on optional ledger; must match cached output identically.
        const saved = ledger.limit;
        ledger.limit = ledger.used.load(.monotonic) + 4;
        var tight_op: KeyProbe([]const u8, []const u8) = undefined;
        tight_op.share(testing.allocator, &ledger, &op);
        defer tight_op.deinit();
        for ([_]usize{ 0, 1 }, [_]u64{ 20, 21 }) |bi, gid| {
            var rows_buf: [5]u32 = undefined;
            var sel = try selection.SelectionVector.init(testing.allocator, 5);
            defer sel.deinit();
            try tight_op.probeAligned(.{ .producer = fact, .rows = .{ .batch = batches[bi] } }, gid, &sel, true, &rows_buf, false);
            try testing.expectEqual(@as(usize, 0), tight_op.by_code.len);
            try testing.expectEqualSlices(u32, &want_rows[bi], &rows_buf);
            // begin/drain also works without by_code.
            const prep = try tight_op.begin(.{ .producer = fact, .rows = .{ .batch = batches[bi] } });
            try testing.expectEqual(@as(usize, 0), tight_op.by_code.len);
            var pr: [8]u32 = undefined;
            var br: [8]u32 = undefined;
            var pairs: hash_join.Pairs = .{ .probe = &pr, .build = &br };
            var cursor: hash_join.Cursor = .{};
            try testing.expect(try tight_op.drain(&prep, &cursor, &pairs));
            var k: usize = 0;
            for (want_rows[bi], 0..) |wr, r| if (wr != hash_join.EMPTY) {
                try testing.expectEqual(@as(u32, @intCast(r)), pr[k]);
                try testing.expectEqual(wr, br[k]);
                k += 1;
            };
            try testing.expectEqual(k, pairs.len);
        }
        ledger.limit = saved;
    }

    // 2. Duplicate build key falls back to hash table; empty build returns 0 pairs.
    {
        var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
        var dup_op: KeyProbe([]const u8, []const u8) = undefined;
        try dup_op.init(testing.allocator, &ledger, str_plan, .{ .producer = dim, .rows = .{ .batch = &dup_build } }, 1);
        defer dup_op.deinit();
        try testing.expectEqual(Loop.hash, dup_op.activeLoop());
        try testing.expect(!dup_op.unique());
        const prep = try dup_op.begin(.{ .producer = fact, .rows = .{ .batch = &g0_batch } });
        var pr: [8]u32 = undefined;
        var br: [8]u32 = undefined;
        var pairs: hash_join.Pairs = .{ .probe = &pr, .build = &br };
        var cursor: hash_join.Cursor = .{};
        try testing.expect(try dup_op.drain(&prep, &cursor, &pairs));
        try testing.expectEqualSlices(Pair, &.{ .{ 0, 0 }, .{ 0, 2 }, .{ 4, 0 }, .{ 4, 2 } }, blk: {
            var out: [4]Pair = undefined;
            try testing.expectEqual(@as(usize, 4), pairs.len);
            for (0..4) |i| out[i] = .{ pr[i], br[i] };
            break :blk &out;
        });

        var empty_op: KeyProbe([]const u8, []const u8) = undefined;
        try empty_op.init(testing.allocator, &ledger, str_plan, .{ .producer = dim, .rows = .{ .batch = &empty_build } }, 1);
        defer empty_op.deinit();
        try testing.expect(empty_op.empty());
        var sel = try selection.SelectionVector.init(testing.allocator, 5);
        defer sel.deinit();
        try empty_op.probeAligned(.{ .producer = fact, .rows = .{ .batch = &g0_batch } }, 0, &sel, false, null, false);
        try testing.expectEqual(@as(usize, 0), sel.count());
    }

    // 3. Multi-part (> 65,536 rows) unique string build exercises lookup.rowsOf across parts.
    {
        var arena: std.heap.ArenaAllocator = .init(testing.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const big_n = 70_000;
        const big_keys = try a.alloc([]const u8, big_n);
        for (big_keys, 0..) |*k, i| k.* = try std.fmt.allocPrint(a, "k{d:0>6}", .{i});
        const big_build: Batch = .{ .cols = &.{.{ .string = .{ .values = big_keys } }}, .num_rows = big_n };
        var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
        var big_op: KeyProbe([]const u8, []const u8) = undefined;
        try big_op.init(testing.allocator, &ledger, str_plan, .{ .producer = dim, .rows = .{ .batch = &big_build } }, 4);
        defer big_op.deinit();
        try testing.expectEqual(Loop.lookup, big_op.activeLoop());
        const probe_big: Batch = .{
            .cols = &.{.{ .string = .{ .values = &.{ "k000000", "k065536", "k069999", "missing" } } }},
            .num_rows = 4,
        };
        var rows_buf: [4]u32 = undefined;
        var sel = try selection.SelectionVector.init(testing.allocator, 4);
        defer sel.deinit();
        try big_op.probeAligned(.{ .producer = fact, .rows = .{ .batch = &probe_big } }, 0, &sel, true, &rows_buf, false);
        try testing.expectEqualSlices(u32, &.{ 0, 65_536, 69_999, hash_join.EMPTY }, &rows_buf);
    }
}

test "key probe: codes-only string build reaches lookup.localDict and matches plain build" {
    const str_plan: Plan = .{
        .probe = .{ .producer = fact, .col_idx = 0, .sql = null },
        .build = .{ .producer = dim, .col_idx = 0, .sql = null },
        .selective = false,
    };
    const Probe = KeyProbe([]const u8, []const u8);
    const drainAll = struct {
        fn run(op: *Probe, batch: *const Batch, out: []Pair) ![]Pair {
            const prep = try op.begin(.{ .producer = fact, .rows = .{ .batch = batch } });
            var pr: [16]u32 = undefined;
            var br: [16]u32 = undefined;
            var cursor: hash_join.Cursor = .{};
            var len: usize = 0;
            while (true) {
                var pairs: hash_join.Pairs = .{ .probe = &pr, .build = &br };
                const done = try op.drain(&prep, &cursor, &pairs);
                for (pr[0..pairs.len], br[0..pairs.len]) |p_row, b_row| {
                    out[len] = .{ p_row, b_row };
                    len += 1;
                }
                if (done) break;
            }
            return out[0..len];
        }
    }.run;
    const compare = struct {
        fn run(
            coded_build: *const Batch,
            plain_build: *const Batch,
            probes: []const *const Batch,
            want_loop: Loop,
            want_unique: bool,
            threads: usize,
        ) !void {
            var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
            var op_c: Probe = undefined;
            try op_c.init(testing.allocator, &ledger, str_plan, .{ .producer = dim, .rows = .{ .batch = coded_build } }, threads);
            defer op_c.deinit();
            var op_p: Probe = undefined;
            try op_p.init(testing.allocator, &ledger, str_plan, .{ .producer = dim, .rows = .{ .batch = plain_build } }, threads);
            defer op_p.deinit();
            try testing.expectEqual(want_loop, op_c.activeLoop());
            try testing.expectEqual(want_loop, op_p.activeLoop());
            try testing.expectEqual(want_unique, op_c.unique());
            try testing.expectEqual(want_unique, op_p.unique());
            for (probes, 0..) |pb, bi| {
                var pc_buf: [16]Pair = undefined;
                var pp_buf: [16]Pair = undefined;
                const got_c = try drainAll(&op_c, pb, &pc_buf);
                const got_p = try drainAll(&op_p, pb, &pp_buf);
                try testing.expectEqualSlices(Pair, got_p, got_c);
                if (want_unique) {
                    var rows_c: [5]u32 = undefined;
                    var rows_p: [5]u32 = undefined;
                    for ([_]bool{ true, false }) |keep| {
                        var sel_c = try selection.SelectionVector.init(testing.allocator, pb.num_rows);
                        defer sel_c.deinit();
                        var sel_p = try selection.SelectionVector.init(testing.allocator, pb.num_rows);
                        defer sel_p.deinit();
                        try op_c.probeAligned(.{ .producer = fact, .rows = .{ .batch = pb } }, bi, &sel_c, keep, rows_c[0..pb.num_rows], false);
                        try op_p.probeAligned(.{ .producer = fact, .rows = .{ .batch = pb } }, bi, &sel_p, keep, rows_p[0..pb.num_rows], false);
                        try testing.expectEqualSlices(u32, rows_p[0..pb.num_rows], rows_c[0..pb.num_rows]);
                        for (0..pb.num_rows) |r| try testing.expectEqual(sel_p.isActive(r), sel_c.isActive(r));
                    }
                }
            }
        }
    }.run;

    const p_defs = [_]u32{ 1, 1, 1, 0, 1 };
    const coded_probe: Batch = .{
        .cols = &.{.{ .string = .{
            .values = &.{},
            .codes = &.{ 2, 0, 1, 0, 3 },
            .dict = &.{ "alpha", "miss", "", "gamma" },
            .def_levels = &p_defs,
            .max_def = 1,
            .has_nulls = true,
        } }},
        .num_rows = 5,
    };
    const plain_probe: Batch = .{
        .cols = &.{.{ .string = .{
            .values = &.{ "", "alpha", "miss", "ignored", "gamma" },
            .def_levels = &p_defs,
            .max_def = 1,
            .has_nulls = true,
        } }},
        .num_rows = 5,
    };
    const probes = [_]*const Batch{ &coded_probe, &plain_probe };

    // 1. Unique codes-only string build with non-identity codes (including empty string "").
    const u_dict = [_][]const u8{ "beta", "", "alpha", "gamma" };
    const u_codes = [_]u32{ 2, 1, 0, 3 };
    const u_coded: Batch = .{ .cols = &.{.{ .string = .{ .values = &.{}, .codes = &u_codes, .dict = &u_dict } }}, .num_rows = 4 };
    const u_plain: Batch = .{ .cols = &.{.{ .string = .{ .values = &.{ "alpha", "", "beta", "gamma" } } }}, .num_rows = 4 };
    try compare(&u_coded, &u_plain, &probes, .lookup, true, 2);

    // 2. Nullable codes-only build with rows > dict.len (bypasses pigeonhole at lookup.zig:2524, hits localDict).
    const n_dict = [_][]const u8{ "gamma", "", "alpha" };
    const n_codes = [_]u32{ 2, 0, 1, 2, 0 };
    const n_defs = [_]u32{ 1, 0, 1, 0, 1 };
    const n_coded: Batch = .{
        .cols = &.{.{ .string = .{
            .values = &.{},
            .codes = &n_codes,
            .dict = &n_dict,
            .def_levels = &n_defs,
            .max_def = 1,
            .has_nulls = true,
        } }},
        .num_rows = 5,
    };
    const n_plain: Batch = .{
        .cols = &.{.{ .string = .{
            .values = &.{ "alpha", "ignored1", "", "ignored2", "gamma" },
            .def_levels = &n_defs,
            .max_def = 1,
            .has_nulls = true,
        } }},
        .num_rows = 5,
    };
    try compare(&n_coded, &n_plain, &probes, .lookup, true, 2);

    // 3. Duplicate codes-only builds (rows > dict.len pigeonhole and rows <= dict.len repeated code) -> hash fallback.
    const dup_pigeon_c: Batch = .{ .cols = &.{.{ .string = .{ .values = &.{}, .codes = &.{ 2, 1, 0, 3, 2 }, .dict = &u_dict } }}, .num_rows = 5 };
    const dup_pigeon_p: Batch = .{ .cols = &.{.{ .string = .{ .values = &.{ "alpha", "", "beta", "gamma", "alpha" } } }}, .num_rows = 5 };
    try compare(&dup_pigeon_c, &dup_pigeon_p, &probes, .hash, false, 1);

    const dup_same_c: Batch = .{ .cols = &.{.{ .string = .{ .values = &.{}, .codes = &.{ 2, 1, 2 }, .dict = &u_dict } }}, .num_rows = 3 };
    const dup_same_p: Batch = .{ .cols = &.{.{ .string = .{ .values = &.{ "alpha", "", "alpha" } } }}, .num_rows = 3 };
    try compare(&dup_same_c, &dup_same_p, &probes, .hash, false, 1);

    // 4. Multi-part (> 65,536 rows) unique codes-only string build across parallel parts.
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const big_n = 70_000;
    const big_dict = try a.alloc([]const u8, big_n);
    const big_codes = try a.alloc(u32, big_n);
    for (0..big_n) |i| {
        const rev = big_n - 1 - i;
        big_dict[rev] = try std.fmt.allocPrint(a, "k{d:0>6}", .{i});
        big_codes[i] = @intCast(rev);
    }
    const big_build: Batch = .{ .cols = &.{.{ .string = .{ .values = &.{}, .codes = big_codes, .dict = big_dict } }}, .num_rows = big_n };
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var big_op: Probe = undefined;
    try big_op.init(testing.allocator, &ledger, str_plan, .{ .producer = dim, .rows = .{ .batch = &big_build } }, 4);
    defer big_op.deinit();
    try testing.expectEqual(Loop.lookup, big_op.activeLoop());
    try testing.expect(big_op.unique());
    const probe_big: Batch = .{
        .cols = &.{.{ .string = .{ .values = &.{ "k000000", "k065535", "k065536", "k069999", "missing" } } }},
        .num_rows = 5,
    };
    var rows_buf: [5]u32 = undefined;
    var sel = try selection.SelectionVector.init(testing.allocator, 5);
    defer sel.deinit();
    try big_op.probeAligned(.{ .producer = fact, .rows = .{ .batch = &probe_big } }, 0, &sel, true, &rows_buf, false);
    try testing.expectEqualSlices(u32, &.{ 0, 65_535, 65_536, 69_999, hash_join.EMPTY }, &rows_buf);
}
