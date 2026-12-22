//! The rebuild's SQL route: SQL text -> `bind.bindPlan`'s typed plan -> Parquet row groups -> `KeyProbe` joins ->
//! the shipping fold and result program. A join key `KeyProbe` does not take is hash_op.zig's.
//!
//!   bind.zig     the parser's tree into a typed plan (relations, arms, joins, the aggregate); declines by reason
//!   joinFold     the dimensions built once, then the fact's row groups streamed through them on workers
//!   goPlan       the folded groups finished by the shipping answer builders and `ResultProgram`
//!
//! Private SQL entry. The query retains one local snapshot per file identity. The only place a key is evaluated is
//! `bound_key.Reader`, inside `KeyProbe` or under hash_op.zig.

const std = @import("std");
const builtin = @import("builtin");
const linux = builtin.os.tag == .linux;
const spawn = @import("../../core/spawn.zig");
const binder = @import("bind.zig");
const sql_join_stage = @import("../../core/expr/sql_join_stage.zig");
const hash_op = @import("hash_op.zig");
const plan_mod = @import("plan.zig");
const row_out = @import("row_out.zig");
const sources = @import("sources.zig");
const stage_mod = @import("stage.zig");
const File = sources.File;
const local_reader = @import("../../io/local_reader.zig");
const agg = @import("../../core/expr/agg.zig");
const agg_dense = @import("../../core/expr/agg_dense.zig");
const grouped = @import("../../core/consumer/scan.zig");
const key_decode = @import("../../core/scan/key_decode.zig");
const lane_load = @import("../lane_load.zig");
const schema = @import("../../core/schema.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const statistics = @import("../../core/parquet/statistics.zig");
const column_mod = @import("../../core/parquet/column.zig");
const agg_column = @import("../../core/consumer/agg_column.zig");
const agg_coded = @import("../../core/expr/agg_coded.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const filter_eval = @import("../../core/filter/eval.zig");
const filter_prune = @import("../../core/filter/prune.zig");
const selection = @import("../../core/filter/selection.zig");
const ast = @import("../../core/expr/ast.zig");
const core_memory = @import("../../core/memory.zig");
const hash_join = @import("../../core/join/hash_join.zig");
const bound_key = @import("../../core/join/bound_key.zig");
const key_probe = @import("../../core/join/key_probe.zig");
const agg_plan = @import("../../core/agg_plan.zig");
const decimal_mod = @import("../../core/parquet/decimal.zig");
const expr_eval = @import("../../core/expr/eval.zig");
const result_program = @import("../../core/result_program.zig");
const scan = @import("../../core/scan.zig");
const owned_merge = @import("../../core/scan/owned_merge.zig");
const scan_plan = @import("../../core/scan/plan.zig");
const orderSensitive = scan_plan.orderSensitive;
const BlockMerge = @import("../../core/scan/block_merge.zig").BlockMerge;
const BoundQuery = @import("../../core/scan/execute.zig").BoundQueryPhase;
const folded_answer = @import("../folded_answer.zig");
const mem_stage = @import("../mem_stage.zig");
const engine_aggregate = @import("../aggregate.zig");
const engine_text = @import("../text.zig");
const Batch = filter_eval.Batch;

pub const Decline = binder.Decline;

pub const Stats = struct {
    /// From `KeyProbe`: probe rows its WHERE kept, those that reached the hash probe, and the pairs matched.
    kept: u64 = 0,
    probed: u64 = 0,
    pairs: u64 = 0,
    /// One open and one footer per file identity, however many paths and bindings name it.
    file_opens: usize = 0,
    footer_reads: usize = 0,
    /// SQL parses.
    parses: usize = 0,
    /// Settled worker count in `joinFold`.
    workers: usize = 0,
    /// Row groups a pass did not read because their statistics rule out its arm's filter. A relation that is
    /// counted and then read is passed twice.
    row_groups_pruned: usize = 0,
    /// Built columns held by value for the fold to read by code (`Run.codeDim`).
    coded: usize = 0,
    /// Windows joined in place, without pairs (`Run.joinAligned`).
    windows: u64 = 0,
    /// The ledger's peak when a GROUP BY's merge began: what the scan, the joins and the fold held at once.
    fold_peak: usize = 0,
    /// Passes that read through a reader of their own; the others decoded from the mapping (`Run.chooseReads`).
    readers: usize = 0,
    /// Row groups' join keys that arrived as the codes of their dictionary (`Run.codedKeys`).
    keys_coded: usize = 0,
    /// Joined rows that took their group from their key's code (`Run.foldByCode`).
    by_code: u64 = 0,
};

/// Whether the footer's statistics alone say no row of row group `rg` passes `filter`: the shipping scan's rule
/// (`row_auto.zig`), under which such a row group is never read.
fn pruned(file: *const File, filter: ?filter_ast.Filter, rg: usize) bool {
    const f = filter orelse return false;
    return filter_prune.pruneRowGroup(&file.meta.row_groups.items[rg], f, &file.meta) == .skip;
}

/// One declared pass over a replayable local snapshot, through the shipping row-group gate.
const Pass = struct {
    arena: std.heap.ArenaAllocator,
    /// Null when the pass decodes from the mapping (`Run.chooseReads`).
    reader: ?*local_reader.Reader,
    file: *local_reader.File,
    mapped: []const u8,
    ledger: *core_memory.SharedBudget,
    read_charge: usize,

    fn init(
        p: *Pass,
        a: std.mem.Allocator,
        ledger: *core_memory.SharedBudget,
        file: *const File,
        leaves: []const usize,
        /// The arm's filter: a row group it rules out (`pruned`) is not read.
        filter: ?filter_ast.Filter,
        /// A worker's job: only this row group is read, and its bytes are the caller's to have drawn.
        only: ?usize,
        /// The file's pages are in the page cache (`ArmScan.direct`): no reader copies them.
        direct: bool,
    ) !void {
        p.arena = .init(a);
        errdefer p.arena.deinit();
        const scratch = p.arena.allocator();
        const mapped = file.mapped;
        try mapped.intact(file.path);
        p.mapped = mapped.bytes;
        const ranges = try scratch.alloc(?[]local_reader.Range, file.meta.row_groups.items.len);
        var largest: usize = 0;
        for (ranges, 0..) |*out, rg| {
            out.* = null;
            if ((only != null and only.? != rg) or pruned(file, filter, rg)) continue;
            out.* = try scratch.alloc(local_reader.Range, leaves.len);
            largest = @max(largest, try window(file, leaves, rg, out.*.?));
        }
        // One budget rule on every platform: a pass holds one row group's chunks at a time, so it draws the largest
        // such window, page-rounded, before any read. The shipping reader would admit one oversized row group to
        // guarantee progress; this private route refuses instead. Where the pass decodes from the mapping the same
        // draw stands for the pages it touches, so the same SQL answers or refuses at the same limit everywhere.
        p.ledger = ledger;
        p.read_charge = if (only != null) 0 else ledger.drawExact(largest) orelse return error.ExceededMemoryBudget;
        errdefer ledger.release(p.read_charge);
        // The shipping scan maps local inputs on platforms without the Linux row-group reader.
        p.reader = null;
        if (comptime !linux) return;
        if (direct) return;
        // Only one row group is resident at a time. Counting and probing each have their own gates.
        const reader: *local_reader.Reader = try .create(scratch, .{ .threads = 1, .window = 0 });
        errdefer reader.destroy();
        p.file = try reader.borrowFile(mapped.fd.?, mapped.bytes.len);
        p.file.name = file.path;
        try reader.planFile(p.file, ranges, 0);
        try reader.start();
        p.reader = reader;
    }

    /// Row group `rg`'s chunks of `leaves` into `out`, and the bytes a reader holds for them, page-rounded.
    fn window(file: *const File, leaves: []const usize, rg: usize, out: []local_reader.Range) !usize {
        const page = local_reader.pageLen();
        const cols = file.meta.row_groups.items[rg].columns.items;
        var held: usize = 0;
        for (out, leaves) |*range, leaf| {
            if (leaf >= cols.len) return error.BadColumn;
            const cm = cols[leaf].meta_data orelse return error.BadColumn;
            const chunk = try lane_load.chunkOf(file.mapped.bytes, cm);
            const start = @intFromPtr(chunk.ptr) - @intFromPtr(file.mapped.bytes.ptr);
            range.* = .{ .start = start, .end = start + chunk.len };
            const lo = std.mem.alignBackward(u64, range.start, page);
            const hi = std.mem.alignForward(u64, range.end, page);
            held +|= @intCast(hi - lo);
        }
        return held;
    }

    fn bytes(p: *const Pass) []const u8 {
        return if (p.reader != null) p.file.bytes() else p.mapped;
    }

    fn wait(p: *Pass, rg: usize) !void {
        if (p.reader != null) {
            const gate = p.file.gate();
            try gate.wait(gate.ctx, rg);
        }
    }

    fn done(p: *Pass, rg: usize) void {
        if (p.reader != null) {
            const gate = p.file.gate();
            gate.done(gate.ctx, rg, 1);
        }
    }

    fn deinit(p: *Pass) void {
        if (p.reader) |reader| reader.destroy();
        p.ledger.release(p.read_charge);
        p.arena.deinit();
    }
};

/// The decoded integer a signed SQL integer type is stored in.
const Width = enum {
    i32,
    i64,

    fn of(t: ast.IntType) Width {
        return switch (bound_key.storedBits(t).?) {
            32 => .i32,
            64 => .i64,
            else => unreachable,
        };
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

    const Decoded = struct { batch: Batch, selected: ?selection.SelectionVector };

    /// One row group through the existing decode and filter evaluation: `leaves` as batch columns, and the rows the
    /// arm's WHERE keeps (null: all of them). When `filter` is present, its columns decode and narrow first so the
    /// remaining columns pass through `DecodeOptions.row_gate`, matching shipping (`consumer/plan.zig`).
    fn decode(
        a: std.mem.Allocator,
        file: *const File,
        filter: ?filter_ast.Filter,
        rg_idx: usize,
        leaves: []const usize,
        lookup: []const ?usize,
        filter_lookup: []const ?usize,
        coded: []const bool,
        pass: *Pass,
    ) !Decoded {
        try pass.wait(rg_idx);
        const rg = &file.meta.row_groups.items[rg_idx];
        const n: usize = @intCast(rg.num_rows);
        const cols = try a.alloc(Batch.Column, leaves.len);
        var scratch = column_mod.DecodeScratch.init(a);
        var out: Decoded = .{ .batch = .{ .cols = cols, .num_rows = n }, .selected = null };
        if (filter) |f| {
            for (cols, leaves, 0..) |*col, leaf, at| {
                if (filter_lookup[leaf] == null) continue;
                const as_codes = at < coded.len and coded[at];
                col.* = try decodeLeaf(a, file, rg, leaf, pass, .{}, as_codes, &scratch);
            }
            out.selected = try selection.SelectionVector.init(a, n);
            try filter_eval.evaluate(f, &out.batch, &out.selected.?, lookup, a);
        }
        const gate: ?*const selection.SelectionVector = if (out.selected) |*sel| sel else null;
        for (cols, leaves, 0..) |*col, leaf, at| {
            if (gate != null and filter_lookup[leaf] != null) continue;
            const as_codes = at < coded.len and coded[at];
            col.* = try decodeLeaf(a, file, rg, leaf, pass, .{ .row_gate = gate }, as_codes, &scratch);
        }
        return out;
    }

    fn decodeLeaf(
        a: std.mem.Allocator,
        file: *const File,
        rg: *const schema.RowGroup,
        leaf: usize,
        pass: *const Pass,
        base_opts: column_mod.DecodeOptions,
        as_codes: bool,
        scratch: *column_mod.DecodeScratch,
    ) !Batch.Column {
        if (leaf >= rg.columns.items.len) return error.BadColumn;
        const cm = rg.columns.items[leaf].meta_data orelse return error.BadColumn;
        const chunk = try lane_load.chunkOf(pass.bytes(), cm);
        const opts = column_mod.chunkOptions(base_opts, &file.meta, cm);
        // A join key read by code is looked up once per dictionary entry (`KeyProbe.probeAligned`). The shipping
        // decode decides which dictionary is worth that (`column.dictionary_rows_per_entry`); any other chunk, and
        // any type with no coded form, is read by value.
        if (as_codes) {
            if (try agg_column.decodeAggColumnCoded(a, chunk, cm, &file.meta, opts, scratch)) |col| return col;
        }
        return agg_column.decodeAggColumn(a, chunk, cm, &file.meta, null, opts, scratch);
    }

    /// Marks the streamed relation's leaves that are a `KeyProbe` key as they are stored: those decode as codes
    /// (`decodeLeaf`). Every reader of a joined row already takes a coded key, as a build's columns arrive.
    fn codedKeys(fact: *Rel, steps: []const Step, stream: usize) void {
        for (steps) |step| {
            const key = (step.fast orelse continue).probe;
            if (@backingInt(key.producer) != stream) continue;
            for (fact.arms) |*arm| switch (arm.of.values[key.col_idx]) {
                .leaf => |leaf| arm.coded[arm.lookup[leaf].?] = true,
                .cast, .constant => {},
            };
        }
    }

    /// Whether `col` is one decoded key column of the layout `sql` expects (`null` for string/bytes).
    fn flat(col: Batch.Column, sql: ?ast.IntType) bool {
        const t = sql orelse return col == .string and col.string.max_rep == 0 and col.string.hist == null and col.string.levels_only_rows == null;
        const want = Width.of(t);
        return switch (col) {
            .i32 => |c| want == .i32 and c.max_rep == 0 and c.hist == null and c.levels_only_rows == null,
            .i64 => |c| want == .i64 and c.max_rep == 0 and c.hist == null and c.levels_only_rows == null,
            else => false,
        };
    }

    /// The lane a relation's type holds in the joined row, as the shipping join's rows hold it.
    fn laneOf(r: *Run, ty: plan_mod.Type) !lane_load.LaneTag {
        return switch (ty) {
            .int => |t| switch (t) {
                .i8, .i16, .i32 => .i32,
                .i64, .u8, .u16, .u32, .u64 => .i64,
                .i128 => r.no(.column_type),
            },
            .decimal => .i128,
            .text => .string,
            .float => .f32,
            .double => .f64,
            .temporal, .binary, .boolean => |src| lane_load.laneOf(src.type.?),
        };
    }

    /// Rows `rows` of `src` as a flat column of the relation's type `ty`, in `a`. A narrower integer widens and a
    /// DECIMAL of a smaller scale is multiplied up by `mul`; nothing narrows. `own` copies text out of `src`'s memory.
    /// With `padded`, the relation is an outer join's and a row of `hash_join.EMPTY` is one it padded: NULL. Only
    /// then is a row compared with it: every other column is read as it was before there were outer joins.
    fn lane(
        r: *Run,
        a: std.mem.Allocator,
        src: Batch.Column,
        ty: plan_mod.Type,
        mul: i128,
        u64_src: bool,
        rows: []const u32,
        padded: bool,
        own: bool,
    ) !Batch.Column {
        const info = src.nullInfo();
        if (info.max_rep != 0) return r.no(.column_shape);
        const defs = try a.alloc(u32, rows.len);
        var nulls = false;
        if (padded) {
            for (rows, defs) |row, *d| {
                const there = row != hash_join.EMPTY;
                d.* = @intFromBool(there and if (info.def_levels) |dl| dl[row] >= info.max_def else true);
                nulls = nulls or d.* == 0;
            }
        } else for (rows, defs) |row, *d| {
            d.* = @intFromBool(if (info.def_levels) |dl| dl[row] >= info.max_def else true);
            nulls = nulls or d.* == 0;
        }
        // A decoded DECIMAL carries its exact integers beside an approximate view: only those are read.
        const exact = if (ty == .decimal) expr_eval.exactColumn(src) catch src else src;
        switch (try r.laneOf(ty)) {
            inline else => |tag| {
                const T = lane_load.LaneType(tag);
                const out = try a.alloc(T, rows.len);
                switch (exact) {
                    inline else => |c| {
                        const S = @TypeOf(c.dict[0]);
                        if (comptime S == T or
                            (S == i32 and (T == i64 or T == i128 or T == f64)) or
                            (S == i64 and (T == i32 or T == i128 or T == f64)) or
                            (S == f32 and T == f64))
                        {
                            if (c.hist != null or c.levels_only_rows != null) return r.no(.column_shape);
                            if (comptime S == i64 and (T == f64 or T == i32)) {
                                if (u64_src) return r.no(.column_type);
                            }
                            for (rows, defs, out) |row, d, *o| {
                                if (d == 0) {
                                    o.* = if (T == []const u8) "" else if (T == bool) false else 0;
                                    continue;
                                }
                                const v = if (c.codesOnly()) c.dict[c.codes.?[row]] else c.values[row];
                                o.* = if (T == []const u8)
                                    (if (own) try a.dupe(u8, v) else v)
                                else if (T == i128) blk: {
                                    const wide: i128 = if (S == i64 and u64_src) @as(u64, @bitCast(v)) else v;
                                    break :blk try std.math.mul(i128, wide, mul);
                                } else if (T == f64)
                                    (if (S == f64) v else if (S == f32) @as(f64, v) else @as(f64, @floatFromInt(v)))
                                else if (S == i64 and T == i32)
                                    std.math.cast(i32, v) orelse return r.no(.column_type)
                                else
                                    v;
                            }
                        } else return r.no(.column_type);
                    },
                }
                return @unionInit(Batch.Column, @tagName(tag), .{
                    .values = out,
                    .def_levels = if (nulls) defs else null,
                    .max_def = @intFromBool(nulls),
                    .has_nulls = nulls,
                });
            },
        }
    }

    /// `n` rows of an arm's constant, as a column of the relation's type.
    fn constant(r: *Run, a: std.mem.Allocator, c: plan_mod.Const, ty: plan_mod.Type, n: usize) !Batch.Column {
        const defs: ?[]u32 = if (c == .null) try a.alloc(u32, n) else null;
        if (defs) |d| @memset(d, 0);
        switch (try r.laneOf(ty)) {
            inline else => |tag| {
                const T = lane_load.LaneType(tag);
                const out = try a.alloc(T, n);
                const v: T = if (T == []const u8) switch (c) {
                    .text => |t| t,
                    .null => "",
                    else => return r.no(.column_type),
                } else if (T == bool) switch (c) {
                    .boolean => |b| b,
                    .null => false,
                    else => return r.no(.column_type),
                } else if (T == f32) switch (c) {
                    .null => 0,
                    else => return r.no(.column_type),
                } else if (T == f64) switch (c) {
                    .double => |d| d,
                    .null => 0,
                    else => return r.no(.column_type),
                } else blk: {
                    const from: u8 = if (c == .decimal) c.decimal.spec.scale else 0;
                    const to: u8 = if (ty == .decimal) ty.decimal.scale else 0;
                    if (from > to) return r.no(.column_type);
                    const unscaled: i128 = switch (c) {
                        .int => |i| i,
                        .decimal => |d| d.unscaled,
                        .null => 0,
                        .text, .double, .boolean => return r.no(.column_type),
                    };
                    const at_scale = try std.math.mul(i128, unscaled, ast.pow10(to - from));
                    if (c != .null and ty == .int and !ty.int.holds(at_scale)) return r.no(.column_type);
                    break :blk std.math.cast(T, at_scale) orelse return r.no(.column_type);
                };
                @memset(out, v);
                return @unionInit(Batch.Column, @tagName(tag), .{
                    .values = out,
                    .def_levels = defs,
                    .max_def = @intFromBool(defs != null),
                    .has_nulls = defs != null,
                });
            },
        }
    }

    /// Position `pos` of a relation at `rows` of one arm's decoded row group.
    fn column(
        r: *Run,
        a: std.mem.Allocator,
        rel: *const Rel,
        arm: *const ArmScan,
        decoded: []const Batch.Column,
        pos: usize,
        rows: []const u32,
        own: bool,
    ) !Batch.Column {
        const ty = rel.of.types[pos];
        const leaf = switch (arm.of.values[pos]) {
            .constant => |c| return r.constant(a, c, ty, rows.len),
            .leaf => |l| l,
            .cast => |c| c.leaf,
        };
        return r.lane(a, decoded[arm.lookup[leaf].?], ty, arm.mul[pos], arm.u64_src[pos], rows, false, own);
    }

    fn isU64(ty: plan_mod.Type) bool {
        return ty == .int and ty.int == .u64;
    }

    /// Position `pos` of the streamed fact at `rows`, whether backed by a stage chunk or a decoded Parquet arm.
    fn factColumn(
        r: *Run,
        a: std.mem.Allocator,
        fact: *const Rel,
        arm: ?*const ArmScan,
        decoded: []const Batch.Column,
        pos: usize,
        rows: []const u32,
    ) !Batch.Column {
        if (fact.staged != null) {
            const ty = fact.of.types[pos];
            return r.lane(a, decoded[pos], ty, 1, isU64(ty), rows, false, false);
        }
        return r.column(a, fact, arm.?, decoded, pos, rows, false);
    }

    /// Rows `lo .. lo + len` of each of `cols`, borrowed; `cols` itself when that is all `n` of them.
    fn windowOf(
        a: std.mem.Allocator,
        cols: []const Batch.Column,
        lo: usize,
        len: usize,
        n: usize,
    ) ![]const Batch.Column {
        if (len == n) return cols;
        const out = try a.alloc(Batch.Column, cols.len);
        for (out, cols) |*to, col| {
            const held = switch (col) {
                inline else => |c| c.rowCount() != 0 or c.hist != null,
            };
            // A column nothing reads (`unread`) holds no rows to take.
            to.* = if (held) try col.sliceRows(lo, len) else col;
        }
        return out;
    }

    /// The rows a decoded row group keeps, as indices.
    fn keptRows(a: std.mem.Allocator, got: *const Decoded) ![]u32 {
        const rows = try a.alloc(u32, if (got.selected) |s| s.count() else got.batch.num_rows);
        if (got.selected) |s| {
            var it = s.iterator();
            for (rows) |*row| row.* = @intCast(it.next().?);
        } else for (rows, 0..) |*row, i| row.* = @intCast(i);
        return rows;
    }

    /// What each arm of a relation decodes for the positions in `need`, and each arm's filter columns.
    fn bindRel(
        r: *Run,
        a: std.mem.Allocator,
        of: *const plan_mod.Relation,
        row: usize,
        need: []bool,
        files: *const sources.Sources,
        cache: ?*const stage_mod.Cache,
    ) !Rel {
        if (of.stage) |sr| {
            const mat = cache.?.get(sr.id);
            for (of.types, need) |ty, wanted| if (wanted) {
                _ = try r.laneOf(ty);
            };
            const sel = try stage_mod.selectBinding(a, mat, sr.filter);
            return .{ .of = of, .row = row, .need = need, .arms = &.{}, .staged = mat, .stage_sel = sel };
        }
        const arms = try a.alloc(ArmScan, of.arms.len);
        for (arms, of.arms) |*arm, *written| {
            const held = files.file(written.source);
            // The pass borrows the one mapping. Pruning and decodeAggColumn see the same
            // settled schema as the bound filter, including the stored types for widening.
            const file: *const File = if (written.settled) |meta| view: {
                const f = try a.create(File);
                f.* = .{ .path = written.path, .mapped = held.mapped, .meta = meta.* };
                break :view f;
            } else held;
            var leaves: std.ArrayList(usize) = .empty;
            const mul = try a.alloc(i128, need.len);
            @memset(mul, 1);
            const u64_src = try a.alloc(bool, need.len);
            @memset(u64_src, false);
            for (written.values, of.types, need, mul, u64_src) |value, ty, wanted, *m, *u64_flag| {
                if (!wanted) continue;
                _ = try r.laneOf(ty);
                const leaf: usize = switch (value) {
                    .leaf => |l| l,
                    .cast => |c| c.leaf,
                    .constant => continue,
                };
                // Glob values arrive at the settled scale. Only a CTE can still need a scale change.
                const elem = metadata.leafSchemaElement(&file.meta, leaf) orelse return r.no(.column_type);
                u64_flag.* = schema.isUnsignedInt64(elem);
                if (ty == .decimal) {
                    const from: i32 = if (decimal_mod.kindFromSchema(&elem)) |k| k.scale else 0;
                    std.debug.assert(from >= 0 and from <= ty.decimal.scale);
                    m.* = ast.pow10(ty.decimal.scale - @as(u8, @intCast(from)));
                }
                if (std.mem.indexOfScalar(usize, leaves.items, leaf) == null) try leaves.append(a, leaf);
            }
            var filter_leaves: std.ArrayList(usize) = .empty;
            if (written.filter) |f| {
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
                .of = written,
                .file = file,
                .leaves = leaves.items,
                .lookup = try lookupOf(a, n_leaves, leaves.items),
                .filter_leaves = filter_leaves.items,
                .filter_lookup = try lookupOf(a, n_leaves, filter_leaves.items),
                .mul = mul,
                .u64_src = u64_src,
                .coded = try a.alloc(bool, leaves.items.len),
            };
            @memset(arm.coded, false);
        }
        return .{ .of = of, .row = row, .need = need, .arms = arms };
    }

    /// How each file's bytes arrive, asked once of the shipping policy (`local_reader.Policy.choose`) over the chunks
    /// this plan reads of it: a file the page cache holds is decoded from its mapping, as the shipping scan does, and
    /// any other keeps a reader per pass. What a pass draws from the ledger is the same either way (`Pass.init`).
    fn chooseReads(r: *Run, a: std.mem.Allocator, rels: []Rel) !void {
        if (comptime !linux) return;
        const policy: local_reader.Policy = .{ .profile = if (builtin.is_test) r.options.read else .auto };
        var asked: std.ArrayList(struct { at: [*]const u8, direct: bool }) = .empty;
        for (rels) |*rel| for (rel.arms) |*arm| {
            if (arm.of.empty) continue;
            const mapped = arm.file.mapped.bytes;
            arm.direct = for (asked.items) |known| {
                if (known.at == mapped.ptr) break known.direct;
            } else first: {
                var ranges: std.ArrayList(local_reader.Range) = .empty;
                var planned: u64 = 0;
                for (rels) |other| for (other.arms) |same| {
                    if (same.of.empty or same.file.mapped.bytes.ptr != mapped.ptr) continue;
                    for (0..same.file.meta.row_groups.items.len) |rg| {
                        if (pruned(same.file, same.of.filter, rg)) continue;
                        const chunks = try ranges.addManyAsSlice(a, same.leaves.len);
                        planned += try Pass.window(same.file, same.leaves, rg, chunks);
                    }
                };
                const resident = local_reader.sampleRanges(a, mapped, arm.file.mapped.fd, ranges.items);
                const coverage = @as(f64, @floatFromInt(planned)) / @as(f64, @floatFromInt(@max(1, mapped.len)));
                const direct = policy.choose(resident.share, @min(1, coverage)).mode == .mmap;
                try asked.append(a, .{ .at = mapped.ptr, .direct = direct });
                break :first direct;
            };
        };
    }

    /// Iterate decoded row groups of one arm (skipping pruned row groups).
    fn forEachDecodedRg(
        r: *Run,
        arm: *const ArmScan,
        leaves: []const usize,
        lookup: []const ?usize,
        filter_lookup: []const ?usize,
        ctx: anytype,
        comptime body: fn (@TypeOf(ctx), std.mem.Allocator, *const ArmScan, *const Decoded) anyerror!void,
    ) !void {
        var rg_arena = std.heap.ArenaAllocator.init(r.charged.allocator());
        defer rg_arena.deinit();
        var pass: Pass = undefined;
        try pass.init(r.charged.allocator(), r.ledger, arm.file, leaves, arm.of.filter, null, arm.direct);
        r.stats.readers += @intFromBool(pass.reader != null);
        defer pass.deinit();
        for (0..arm.file.meta.row_groups.items.len) |rg_idx| {
            if (pruned(arm.file, arm.of.filter, rg_idx)) {
                r.stats.row_groups_pruned += 1;
                continue;
            }
            _ = rg_arena.reset(.free_all);
            const ra = rg_arena.allocator();
            const got = try decode(ra, arm.file, arm.of.filter, rg_idx, leaves, lookup, filter_lookup, &.{}, &pass);
            try body(ctx, ra, arm, &got);
            pass.done(rg_idx);
        }
    }

    /// A dimension as the one flat batch a join's index takes: every arm's kept rows, in arm, row-group and row
    /// order, compacted into `a` in the joined row's lanes, one row group resident at a time.
    fn buildDim(r: *Run, a: std.mem.Allocator, rel: *Rel) !void {
        if (rel.staged) |mat| {
            const cols = try a.alloc(Batch.Column, rel.need.len);
            if (rel.stage_sel) |sel| {
                const rows = try keptRows(a, &.{ .batch = mat.batch, .selected = sel });
                for (cols, rel.need, rel.of.types, mat.batch.cols) |*col, wanted, ty, src| {
                    col.* = if (wanted) try r.lane(a, src, ty, 1, isU64(ty), rows, false, false) else unread;
                }
                rel.built = .{ .cols = cols, .num_rows = rows.len };
            } else {
                for (cols, rel.need, mat.batch.cols) |*col, wanted, src| col.* = if (wanted) src else unread;
                rel.built = .{ .cols = cols, .num_rows = mat.rows };
            }
            return;
        }
        const Ctx = struct {
            r: *Run,
            a: std.mem.Allocator,
            rel: *const Rel,
            parts: std.ArrayList(Batch) = .empty,
            total: usize = 0,
            fn step(self: *@This(), ra: std.mem.Allocator, arm: *const ArmScan, got: *const Decoded) anyerror!void {
                const rows = try keptRows(ra, got);
                if (rows.len == 0) return;
                const cols = try self.a.alloc(Batch.Column, self.rel.need.len);
                for (cols, self.rel.need, 0..) |*col, wanted, pos| {
                    col.* = if (wanted) try self.r.column(self.a, self.rel, arm, got.batch.cols, pos, rows, true) else unread;
                }
                try self.parts.append(self.a, .{ .cols = cols, .num_rows = rows.len });
                self.total += rows.len;
            }
        };
        var ctx: Ctx = .{ .r = r, .a = a, .rel = rel };
        for (rel.arms) |*arm| {
            if (arm.of.empty) continue;
            try r.forEachDecodedRg(arm, arm.leaves, arm.lookup, arm.filter_lookup, &ctx, Ctx.step);
        }
        rel.built = if (ctx.parts.items.len == 1) ctx.parts.items[0] else .{ .cols = &.{}, .num_rows = ctx.total };
        if (ctx.parts.items.len == 1) return;
        const cols = try a.alloc(Batch.Column, rel.need.len);
        for (cols, rel.need, rel.of.types, 0..) |*col, wanted, ty, pos| {
            col.* = unread;
            if (wanted) switch (try r.laneOf(ty)) {
                inline else => |tag| {
                    const values = try a.alloc(lane_load.LaneType(tag), ctx.total);
                    const defs = try a.alloc(u32, ctx.total);
                    var at: usize = 0;
                    var nulls = false;
                    for (ctx.parts.items) |part| {
                        const c = @field(part.cols[pos], @tagName(tag));
                        @memcpy(values[at..][0..part.num_rows], c.values);
                        const to = defs[at..][0..part.num_rows];
                        if (c.def_levels) |dl| @memcpy(to, dl) else @memset(to, 1);
                        nulls = nulls or c.def_levels != null;
                        at += part.num_rows;
                    }
                    col.* = @unionInit(Batch.Column, @tagName(tag), .{
                        .values = values,
                        .def_levels = if (nulls) defs else null,
                        .max_def = @intFromBool(nulls),
                        .has_nulls = nulls,
                    });
                },
            };
        }
        rel.built.cols = cols;
    }

    /// Each text or integer column of a dimension the joined row's readers take (`Rel.read`) by value (`Coded`),
    /// for the fold to read by code. A column of more values than the fold groups by code (`dict_cap`) stays as it
    /// is, and so does one that is all NULL. A key only its probe reads is left alone: nothing would read its codes.
    fn codeDim(r: *Run, a: std.mem.Allocator, rel: *Rel) !void {
        const coded = try a.alloc(?Coded, rel.need.len);
        @memset(coded, null);
        rel.coded = coded;
        const n = rel.built.num_rows;
        var scratch = std.heap.ArenaAllocator.init(r.charged.allocator());
        defer scratch.deinit();
        const sa = scratch.allocator();
        for (coded, rel.read, rel.of.types, 0..) |*out, wanted, ty, pos| {
            // A DECIMAL's lane is the exact i128, which nothing folds by code.
            if (!wanted or ty == .decimal) continue;
            switch (rel.built.cols[pos]) {
                inline .string, .i32, .i64 => |c, tag| {
                    if (c.values.len != n or c.max_rep != 0) continue;
                    _ = scratch.reset(.retain_capacity);
                    const T = @TypeOf(c.values[0]);
                    const text = T == []const u8;
                    var seen: if (text) std.StringHashMapUnmanaged(u32) else std.AutoHashMapUnmanaged(T, u32) = .empty;
                    var dict: std.ArrayList(T) = .empty;
                    const of_row = try sa.alloc(u32, n);
                    const past = for (c.values, of_row, 0..) |v, *code, row| {
                        code.* = hash_join.EMPTY;
                        if (c.def_levels) |dl| if (dl[row] < c.max_def) continue;
                        const got = try seen.getOrPut(sa, v);
                        if (!got.found_existing) {
                            if (dict.items.len == dict_cap) break true;
                            got.value_ptr.* = @intCast(dict.items.len);
                            try dict.append(sa, v);
                        }
                        code.* = got.value_ptr.*;
                    } else false;
                    if (past or dict.items.len == 0) continue;
                    r.stats.coded += 1;
                    out.* = .{
                        .dict = @unionInit(Batch.Column, @tagName(tag), .{ .values = try a.dupe(T, dict.items) }),
                        .of_row = try a.dupe(u32, of_row),
                    };
                },
                else => {},
            }
        }
    }

    /// A relation's rows by its footers alone: those of its unfiltered arms, and those of every arm.
    fn footerRows(rel: *const Rel) struct { known: u64, bound: u64 } {
        if (rel.staged) |mat| {
            const exact: u64 = if (rel.stage_sel) |sv| sv.count() else mat.rows;
            return .{ .known = exact, .bound = exact };
        }
        var known: u64 = 0;
        var bound: u64 = 0;
        for (rel.arms) |arm| {
            if (arm.of.empty) continue;
            for (arm.file.meta.row_groups.items) |rg| {
                bound += @intCast(rg.num_rows);
                if (arm.of.filter == null) known += @intCast(rg.num_rows);
            }
        }
        return .{ .known = known, .bound = bound };
    }

    /// The relation to stream, by docs/output-format.md ("Join order") and ledger v2022: of the eligible relations
    /// (table 0's INNER-only component, which relation 0 always belongs to), the one with the most footer rows
    /// (for a materialized stage, its kept rows), ties broken by earlier FROM position. A LEFT join's
    /// null-supplying side is never eligible. Holds whether or not row order shows in the answer.
    fn streamed(rels: []const Rel, eligible: []const bool) usize {
        var best: ?usize = null;
        var most: u64 = 0;
        for (rels, eligible, 0..) |*rel, may, i| {
            if (!may) continue;
            const rows = footerRows(rel).bound;
            if (best == null or rows > most) {
                best = i;
                most = rows;
            }
        }
        return best.?;
    }

    /// The plan's joins as the steps that run, each adding one relation to the tuple, in the shipping order
    /// (`sql_join_stage.nextMember`): every step takes, of the relations an equality ties to one already placed and
    /// that wait for none still to come, the one with the fewest filtered rows, the earlier equality on a tie. Its
    /// key is then every equality between it and the relations placed before it, which is where a second equality
    /// between two tables or one closing a cycle goes. A row's matches nest in step order, which first-seen groups
    /// show. Every relation but the streamed one is built by now, which gives their rows.
    fn joinOrder(
        r: *Run,
        a: std.mem.Allocator,
        p: *const plan_mod.Plan,
        rels: []const Rel,
        stream: usize,
    ) ![]Step {
        const links = try binder.linksOf(a, p.joins);
        const deps = try a.alloc(u64, rels.len);
        const rows = try a.alloc(usize, rels.len);
        for (rels, deps, rows) |*rel, *waits, *n| {
            waits.* = rel.of.deps;
            n.* = rel.built.num_rows;
        }
        var placed = @as(u64, 1) << @intCast(stream);
        const steps = try a.alloc(Step, rels.len - 1);
        for (steps) |*step| {
            const build = sql_join_stage.nextMember(placed, deps, rows, links) orelse return r.no(.join_shape);
            var pairs: std.ArrayList(hash_op.Pair) = .empty;
            for (p.joins) |j| for ([_]plan_mod.Key{ j.left, j.right }, [_]plan_mod.Key{ j.right, j.left }) |mine, other| {
                const from: usize = @backingInt(other.producer);
                if (@backingInt(mine.producer) != build or placed >> @intCast(from) & 1 == 0) continue;
                try pairs.append(a, .{ .probe = other, .build = mine });
            };
            // A relation no equality reaches is a product with the rest.
            if (pairs.items.len == 0) return r.no(.join_shape);
            placed |= @as(u64, 1) << @intCast(build);
            step.* = .{ .build = build, .pairs = pairs.items };
            if (pairs.items.len != 1) continue;
            if (fastPlan(pairs.items[0])) |fast| step.fast = fast;
            // A build its WHERE cut holds few of the keys the probe brings; one that kept every row, most of them.
            const cut = footerRows(&rels[build]);
            step.narrows = !rels[build].of.outer and (cut.known != cut.bound or rels[build].stage_sel != null);
        }
        return steps;
    }

    /// One equality as a `KeyProbe` plan: signed integers up to BIGINT, or a bare string/bytes/UUID pair admitted by
    /// `hash_join.KeySpec.resolvePair`. Any other key is the hash step's.
    fn fastPlan(only: hash_op.Pair) ?key_probe.Plan {
        if (readerBinding(only.probe)) |probe| if (readerBinding(only.build)) |built| {
            // No probe row without a match makes a pair: an INNER JOIN has none for it, and an outer join pads
            // it from the rows that made none (`probeOuter`).
            return .{ .probe = probe, .build = built, .selective = true };
        };
        if (only.probe.op == .column and only.build.op == .column) {
            const spec = hash_join.KeySpec.resolvePair(
                plan_mod.elemOf("", only.probe.sql),
                plan_mod.elemOf("", only.build.sql),
            ) catch return null;
            if (spec.domain == .string) return .{
                .probe = .{ .producer = only.probe.producer, .col_idx = only.probe.col_idx, .sql = null },
                .build = .{ .producer = only.build.producer, .col_idx = only.build.col_idx, .sql = null },
                .selective = false,
            };
        }
        return null;
    }

    /// A key as the integer probe's reader binds it: a signed integer up to BIGINT. Any other is the hash step's.
    fn readerBinding(key: plan_mod.Key) ?bound_key.Binding {
        if (key.sql != .int or bound_key.storedBits(key.sql.int) == null) return null;
        return .{ .producer = key.producer, .col_idx = key.col_idx, .sql = key.sql.int, .op = key.op };
    }

    /// Opens step `step`'s operator in `op`. A `KeyProbe` reads and indexes its build here, on `threads` threads,
    /// unless `of` holds one already opened over it, whose index it then shares (`KeyProbe.share`). It builds the
    /// selective filter's set only for a step that narrows; `openOps` adds the others' where pairs are made.
    fn openOp(r: *Run, op: *Op, step: Step, built: *const Batch, threads: usize, of: ?*const Op) !void {
        var join = step.fast orelse {
            op.* = .{ .hash = .init(r.gpa, r.ledger, r.charged.allocator(), step.index.?) };
            return;
        };
        join.selective = step.narrows;
        if (join.probe.sql == null) {
            op.* = .{ .str_str = undefined };
            if (of) |owner| return op.str_str.share(r.gpa, r.ledger, &owner.str_str);
            const src: bound_key.Source = .{ .producer = join.build.producer, .rows = .{ .batch = built } };
            op.str_str.init(r.gpa, r.ledger, join, src, threads) catch |err| switch (err) {
                error.JoinKeyType => return r.no(.key_type),
                else => |e| return e,
            };
            return;
        }
        switch (Width.of(join.probe.sql.?)) {
            inline else => |pw| switch (Width.of(join.build.sql.?)) {
                inline else => |bw| {
                    const name = @tagName(pw) ++ "_" ++ @tagName(bw);
                    op.* = @unionInit(Op, name, undefined);
                    if (of) |owner| return @field(op.*, name).share(r.gpa, r.ledger, &@field(owner.*, name));
                    const src: bound_key.Source = .{ .producer = join.build.producer, .rows = .{ .batch = built } };
                    @field(op.*, name).init(r.gpa, r.ledger, join, src, threads) catch |err| switch (err) {
                        error.JoinKeyType => return r.no(.key_type),
                        else => |e| return e,
                    };
                },
            },
        }
    }

    /// Whether every step's build holds each key once, so the joins are made in place (`joinAligned`).
    fn inPlace(ops: []const Op) bool {
        return for (ops) |*op| switch (op.*) {
            .hash => break false,
            inline else => |*o| if (!o.unique()) break false,
        } else true;
    }

    /// Opens every step's operator from its build, and returns how many it opened when it fails. A join made in
    /// place tests keys against a build's set only where its step narrows, and no other set is built: a set over a
    /// large build nothing cut costs as much as its index. Where pairs are made every integer probe drops the keys
    /// its build lacks before it probes, as before, so each gets its set.
    fn openOps(r: *Run, ops: []Op, opened: *usize, steps: []const Step, rels: []const Rel, threads: usize) !void {
        for (steps, ops) |step, *op| {
            try r.openOp(op, step, &rels[step.build].built, threads, null);
            opened.* += 1;
        }
        if (inPlace(ops)) return;
        for (steps, ops) |step, *op| {
            const join = step.fast orelse continue;
            const src: bound_key.Source = .{
                .producer = join.build.producer,
                .rows = .{ .batch = &rels[step.build].built },
            };
            switch (op.*) {
                .hash => unreachable,
                inline else => |*o| try o.attachFilter(join, src),
            }
        }
    }

    /// Step `k` over `reached`, the tuples that got to it: the fact's row group for the first step, and after it the
    /// step's keys at each tuple's rows. An integer probe reads its key at the key's place in its relation; a hash
    /// step reads its keys in pair order. Each drain's pairs go on to the next step as a batch of their own, so a
    /// tuple keeps probe order, then each build's order in turn. `prev`: step `k - 1`'s tuples.
    fn stage(
        r: *Run,
        x: *Exec,
        k: usize,
        reached: *const Batch,
        selected: Selected,
        prev: ?[]const []u32,
    ) anyerror!void {
        const step = x.steps[k];
        if (x.rels[step.build].of.outer) return r.probeOuter(x, k, reached, selected, prev);
        const probed: @FieldType(bound_key.Source, "rows") = .{ .batch = reached, .selected = selected };
        switch (x.ops[k]) {
            inline else => |*op, tag| {
                // An inner join against an empty build keeps no row, whatever its key (matching the CLI).
                if (if (tag == .hash) x.rels[step.build].built.num_rows == 0 else op.empty()) {
                    op.stats.kept += if (selected) |s| s.count() else reached.num_rows;
                    return;
                }
                const prepared = if (tag == .hash)
                    try op.begin(reached.cols, reached.num_rows, selected)
                else
                    try op.begin(.{ .producer = step.fast.?.probe.producer, .rows = probed });
                const out = x.out[k];
                var cursor: hash_join.Cursor = .{};
                var done = false;
                while (!done) {
                    var pairs: hash_join.Pairs = .{ .probe = x.probe[k], .build = out[step.build] };
                    done = try op.drain(&prepared, &cursor, &pairs);
                    const n = pairs.len;
                    if (n == 0) continue;
                    carry(x, k, prev, pairs.probe[0..n]);
                    try r.forward(x, k, n);
                }
            },
        }
    }

    /// Step `k`'s tuples for the probe rows `probe`, but for its build's rows: the fact's row and each earlier
    /// build's, which a tuple of `prev` holds, or the probe row itself in the first step.
    inline fn carry(x: *Exec, k: usize, prev: ?[]const []u32, probe: []const u32) void {
        const out = x.out[k];
        const n = probe.len;
        if (prev) |rows| {
            for (out[x.fact][0..n], probe) |*to, i| to.* = rows[x.fact][i];
            for (x.steps[0..k]) |before| {
                for (out[before.build][0..n], probe) |*to, i| to.* = rows[before.build][i];
            }
        } else @memcpy(out[x.fact][0..n], probe);
    }

    /// Step `k` when it is an outer join's: every probe row goes on, with each build row its key matches and its
    /// ON's other conjuncts (`Relation.on_residual`) accept, or once with no build row (`hash_join.EMPTY`) when
    /// there is none. As the shipping `join_stage.probeLeftOrResidual`, but that only the rows `selected` keeps are
    /// probe rows: a row WHERE dropped must not come back padded.
    fn probeOuter(
        r: *Run,
        x: *Exec,
        k: usize,
        reached: *const Batch,
        selected: Selected,
        prev: ?[]const []u32,
    ) anyerror!void {
        const step = x.steps[k];
        const probed: @FieldType(bound_key.Source, "rows") = .{ .batch = reached, .selected = selected };
        var probe_rows: ProbeRows = .{ .selected = if (selected) |s| s.iterator() else null, .len = reached.num_rows };
        // The probe row whose matches are being read, and whether one has gone on.
        var open: ?u32 = null;
        var matched = false;
        var n: usize = 0;
        switch (x.ops[k]) {
            // Either operator gives a batch's pairs in probe order, which is all the padding goes by.
            inline else => |*op, tag| {
                const prepared = if (tag == .hash)
                    try op.begin(reached.cols, reached.num_rows, selected)
                else
                    try op.begin(.{ .producer = step.fast.?.probe.producer, .rows = probed });
                var cursor: hash_join.Cursor = .{};
                var done = false;
                while (!done) {
                    var pairs: hash_join.Pairs = .{ .probe = x.probe[k], .build = x.matches[k][step.build] };
                    done = try op.drain(&prepared, &cursor, &pairs);
                    const accepted = try r.onResidual(x, k, &pairs, prev);
                    for (pairs.probe[0..pairs.len], pairs.build[0..pairs.len], 0..) |row, match, i| {
                        // The rows before this one that had no pair are passed on the way.
                        while (open == null or open.? != row) {
                            if (open != null and !matched) try r.push(x, k, prev, &n, open.?, hash_join.EMPTY);
                            open = probe_rows.next();
                            matched = false;
                        }
                        if (accepted) |sel| if (!sel.isActive(i)) continue;
                        matched = true;
                        try r.push(x, k, prev, &n, row, match);
                    }
                }
            },
        }
        // The last row read, then the rows after it, which had no pair.
        while (true) {
            if (open != null and !matched) try r.push(x, k, prev, &n, open.?, hash_join.EMPTY);
            open = probe_rows.next() orelse break;
            matched = false;
        }
        if (n == 0) return;
        carry(x, k, prev, x.padded[k][0..n]);
        try r.forward(x, k, n);
    }

    /// The pairs of one drain that the step's other ON conjuncts accept, evaluated over the joined row as far as it
    /// is joined; null when the key is all the ON has.
    fn onResidual(
        r: *Run,
        x: *Exec,
        k: usize,
        pairs: *const hash_join.Pairs,
        prev: ?[]const []u32,
    ) !?selection.SelectionVector {
        const step = x.steps[k];
        const on = x.rels[step.build].of.on_residual orelse return null;
        if (pairs.len == 0) return null;
        _ = x.on_arenas[k].reset(.retain_capacity);
        const a = x.on_arenas[k].allocator();
        const rows = x.matches[k];
        for (x.rels, rows, 0..) |*rel, to, i| {
            const read = std.mem.indexOfScalar(bool, step.on_reads[rel.row..][0..rel.need.len], true) != null;
            if (i == step.build or !read) continue;
            for (to[0..pairs.len], pairs.probe[0..pairs.len]) |*row, at| {
                row.* = if (prev) |tuples| tuples[i][at] else at;
            }
        }
        const named = try a.alloc(?[]const u32, rows.len);
        for (named, rows) |*to, from| to.* = from;
        const cols = try r.present(a, x, step.on_reads, named, pairs.len);
        var sel = try selection.SelectionVector.init(a, pairs.len);
        try filter_eval.evaluate(on, &.{ .cols = cols, .num_rows = pairs.len }, &sel, x.lookup, a);
        return sel;
    }

    /// Adds probe row `row` of outer step `k` with build row `match` to the pairs that go on, which they do as one
    /// batch when full: as an inner step's drain does.
    inline fn push(r: *Run, x: *Exec, k: usize, prev: ?[]const []u32, n: *usize, row: u32, match: u32) !void {
        x.padded[k][n.*] = row;
        x.out[k][x.steps[k].build][n.*] = match;
        n.* += 1;
        if (n.* < pair_rows) return;
        carry(x, k, prev, x.padded[k]);
        try r.forward(x, k, pair_rows);
        n.* = 0;
    }

    /// The first `n` of step `k`'s tuples go to the next step, or to the fold after the last.
    fn forward(r: *Run, x: *Exec, k: usize, n: usize) anyerror!void {
        const out = x.out[k];
        if (k + 1 == x.ops.len) return r.emit(x, out, n);
        const next = x.steps[k + 1];
        _ = x.keys[k].reset(.retain_capacity);
        // The next step's keys are columns of the streamed row group or of earlier builds, each read at the row a
        // tuple holds of its relation.
        const cols = x.key_cols[k];
        for (next.pairs, 0..) |pair, i| {
            const from: usize = @backingInt(pair.probe.producer);
            const pos = pair.probe.col_idx;
            const held = if (from == x.fact) x.batch.cols else x.rels[from].built.cols;
            const ty = x.rels[from].of.types[pos];
            const at = if (next.fast == null) i else pos;
            const padded = x.rels[from].of.outer;
            cols[at] = try r.lane(x.keys[k].allocator(), held[pos], ty, 1, false, out[from][0..n], padded, false);
        }
        try r.stage(x, k + 1, &.{ .cols = cols, .num_rows = n }, null, out);
    }

    /// The joined row's columns `want` for `n` joined rows, however they are named (`JoinedBatch.rows`): the one
    /// place a column is made for the fold, a join's ON or WHERE. The streamed relation's come from its decoded row
    /// group, a built one's from its build, NULL where it was padded.
    fn present(
        r: *Run,
        a: std.mem.Allocator,
        x: *const Exec,
        want: []const bool,
        rows: []const ?[]const u32,
        n: usize,
    ) ![]Batch.Column {
        const cols = try a.alloc(Batch.Column, want.len);
        @memset(cols, unread);
        for (x.rels, rows, 0..) |*rel, named, i| for (0..rel.need.len) |pos| {
            if (!want[rel.row + pos]) continue;
            cols[rel.row + pos] = if (i != x.fact)
                // An aligned batch holds `hash_join.EMPTY` for a row its selection never kept, whatever the join.
                try r.builtColumn(a, rel, pos, named.?[0..n], rel.of.outer or x.aligned)
            else if (named) |at|
                try r.factColumn(a, rel, x.arm, x.decoded, pos, at[0..n])
            else
                try r.factWindow(a, x, pos, n);
        };
        return cols;
    }

    /// Position `pos` of the streamed relation for every row of the window, in row order. The decoded column itself
    /// where it already is what the joined row holds: one leaf, nothing to widen or rescale, a DECIMAL beside its
    /// exact integers. The shipping fold reads that as it reads a scan's, in the lane it was stored in. Any other
    /// is made as a pair's is.
    fn factWindow(r: *Run, a: std.mem.Allocator, x: *const Exec, pos: usize, n: usize) !Batch.Column {
        const rel = &x.rels[x.fact];
        if (rel.staged != null) return x.decoded[pos];
        const arm = x.arm.?;
        borrow: {
            if (arm.of.values[pos] != .leaf or arm.mul[pos] != 1) break :borrow;
            const src = x.decoded[arm.lookup[arm.of.values[pos].leaf].?];
            const ty = rel.of.types[pos];
            const lane_tag = @tagName(try r.laneOf(ty));
            const same = switch (src) {
                inline else => |c, tag| c.max_rep == 0 and c.hist == null and c.levels_only_rows == null and
                    if (ty == .decimal)
                        c.unscaled != null and !c.codesOnly()
                    else
                        std.mem.eql(u8, @tagName(tag), lane_tag),
            };
            if (same) return src;
        }
        return r.column(a, rel, arm, x.decoded, pos, x.iota[0..n], false);
    }

    /// Position `pos` of a built relation at `rows` of its build, NULL at a row of `hash_join.EMPTY` when `padded`.
    /// A column held by value goes as codes into its values, which the fold groups and filters by as it does a
    /// dictionary-encoded column of a file: no text is copied or hashed for a row. A NULL holds code 0 under its
    /// level, as a decoded column's does. A batch of fewer rows than values is read plain: the fold's work by code
    /// grows with the values.
    fn builtColumn(
        r: *Run,
        a: std.mem.Allocator,
        rel: *const Rel,
        pos: usize,
        rows: []const u32,
        padded: bool,
    ) !Batch.Column {
        const ty = rel.of.types[pos];
        const plain = rel.built.cols[pos];
        const coded = rel.coded[pos] orelse return r.lane(a, plain, ty, 1, isU64(ty), rows, padded, false);
        switch (coded.dict) {
            inline else => |dict, tag| {
                if (dict.values.len > rows.len) return r.lane(a, plain, ty, 1, isU64(ty), rows, padded, false);
                const codes = try a.alloc(u32, rows.len);
                const defs = try a.alloc(u32, rows.len);
                var nulls = false;
                for (rows, codes, defs) |row, *code, *d| {
                    const c = if (padded and row == hash_join.EMPTY) hash_join.EMPTY else coded.of_row[row];
                    d.* = @intFromBool(c != hash_join.EMPTY);
                    code.* = if (c == hash_join.EMPTY) 0 else c;
                    nulls = nulls or c == hash_join.EMPTY;
                }
                return @unionInit(Batch.Column, @tagName(tag), .{
                    .values = &.{},
                    .codes = codes,
                    .dict = dict.values,
                    .def_levels = if (nulls) defs else null,
                    .max_def = @intFromBool(nulls),
                    .has_nulls = nulls,
                });
            },
        }
    }

    fn emit(r: *Run, x: *Exec, rows: []const []u32, n: usize) !void {
        var at: usize = 0;
        while (at < n) {
            const take = @min(n - at, fold_rows - x.len);
            for (x.tuples, rows) |to, from| @memcpy(to[x.len..][0..take], from[at..][0..take]);
            x.len += take;
            at += take;
            if (x.len == fold_rows) try r.flush(x);
        }
    }

    /// Folds the joined rows waiting in `x.tuples`, as one batch named by pairs.
    fn flush(r: *Run, x: *Exec) !void {
        const n = x.len;
        if (n == 0) return;
        x.len = 0;
        _ = x.fold_arena.reset(.retain_capacity);
        var sel = try selection.SelectionVector.init(x.fold_arena.allocator(), n);
        try r.fold(x, .{ .num_rows = n, .sel = &sel, .rows = x.named, .first = (x.job << 40) + x.folded });
        x.folded += n;
    }

    /// One row group, or one chunk of a stage, when every build's keys are unique: a fact row then joins to one
    /// row or none, so the joined rows are the fact's own, in place, and no pair is made. A window at a time
    /// (`window_rows`), each step looks the window's keys up once: it drops the rows without a match from the
    /// selection, or for an outer join keeps them, and names each row's build row where something reads it. With
    /// no step at all this is the fold of a plain scan.
    fn joinAligned(r: *Run, x: *Exec, got: *const Decoded) !void {
        const whole = got.batch.cols;
        const whole_keys = x.batch.cols;
        const n = got.batch.num_rows;
        var lo: usize = 0;
        while (lo < n) : (lo += window_rows) {
            const len = @min(window_rows, n - lo);
            _ = x.fold_arena.reset(.retain_capacity);
            const a = x.fold_arena.allocator();
            // Narrowed where it lies: a row group's selection is this job's alone, and a stage's is one binding's
            // (`bindRel`), counted before the scan and windowed by whole words, each by the one worker that claims it.
            var sel: selection.SelectionVector = if (got.selected) |kept|
                try kept.alignedWindow(lo, len)
            else
                try .init(a, len);
            if (!sel.any()) continue;
            r.stats.windows += 1;
            x.decoded = try windowOf(a, whole, lo, len, n);
            x.batch = .{ .cols = try windowOf(a, whole_keys, lo, len, n), .num_rows = len };
            for (x.steps, 0..) |step, k| {
                const key = step.fast.?.probe;
                const from: usize = @backingInt(key.producer);
                const build = &x.rels[step.build];
                var keys = x.batch;
                if (from != x.fact) {
                    // A key of an earlier build, at each row's row of it: NULL where that build has none.
                    const ty = x.rels[from].of.types[key.col_idx];
                    const held = x.rels[from].built.cols[key.col_idx];
                    const cols = x.key_cols[k - 1];
                    cols[key.col_idx] = try r.lane(a, held, ty, 1, false, x.rows[from][0..len], true, false);
                    keys = .{ .cols = cols, .num_rows = len };
                }
                const rows: ?[]u32 = if (x.rows[step.build].len != 0) x.rows[step.build][0..len] else null;
                const probed: @FieldType(bound_key.Source, "rows") = .{ .batch = &keys, .selected = &sel };
                const src: bound_key.Source = .{ .producer = key.producer, .rows = probed };
                switch (x.ops[k]) {
                    .hash => unreachable,
                    inline else => |*op| try op.probeAligned(src, x.job, &sel, build.of.outer, rows, step.narrows),
                }
                if (build.of.on_residual) |on| try r.residualAligned(x, k, on, &sel, len);
                if (!sel.any()) break;
            } else {
                const first = (x.job << 40) + lo;
                const kept = sel.count();
                if (kept * sparse_share >= len) {
                    try r.fold(x, .{ .num_rows = len, .sel = &sel, .rows = x.named, .first = first });
                    continue;
                }
                // Few rows of the window are left: they are named as pairs are, each by its row of every relation
                // something reads, and only they are presented. The batch stands at its first row's place, and
                // its rows rise no faster than the window's, so no later batch starts before it ends.
                const named = try a.alloc(?[]const u32, x.rels.len);
                for (named, 0..) |*to, i| {
                    to.* = null;
                    if (i != x.fact and x.rows[i].len == 0) continue;
                    const of = try a.alloc(u32, kept);
                    var it = sel.iterator();
                    for (of) |*row| {
                        const kept_row = it.next().?;
                        row.* = if (i == x.fact) @intCast(kept_row) else x.rows[i][kept_row];
                    }
                    to.* = of;
                }
                var all = try selection.SelectionVector.init(a, kept);
                const at = first + named[x.fact].?[0];
                try r.fold(x, .{ .num_rows = kept, .sel = &all, .rows = named, .first = at });
            }
        }
    }

    /// The rows of an outer step's window that have a match its ON's other conjuncts refuse lose the match and
    /// stay, padded: those conjuncts never see a row without one.
    fn residualAligned(
        r: *Run,
        x: *Exec,
        k: usize,
        on: filter_ast.Filter,
        sel: *const selection.SelectionVector,
        n: usize,
    ) !void {
        const a = x.fold_arena.allocator();
        const rows = x.rows[x.steps[k].build][0..n];
        var matched = try sel.cloneAlloc(a);
        var it = sel.iterator();
        while (it.next()) |row| {
            if (rows[row] == hash_join.EMPTY) matched.mask[row / 64] &= ~(@as(u64, 1) << @intCast(row % 64));
        }
        if (!matched.any()) return;
        var accepted = try matched.cloneAlloc(a);
        const cols = try r.present(a, x, x.steps[k].on_reads, x.named, n);
        try filter_eval.evaluate(on, &.{ .cols = cols, .num_rows = n }, &accepted, x.lookup, a);
        for (matched.mask, accepted.mask, 0..) |had, has, word| {
            var refused = had & ~has;
            while (refused != 0) : (refused &= refused - 1) rows[word * 64 + @ctz(refused)] = hash_join.EMPTY;
        }
    }

    /// GROUP BY one column that maps each row to a small code: either a build's value code (`Coded`), which
    /// `builtColumn` would hand over plain when there are more values than rows, or `value - lo` for a lone signed
    /// integer (`INT8`–`INT64`) of the scanned table bounded by its footers (`IntRange`). A row's group is its slot's,
    /// asked of the table once for each value this worker meets and kept in `x.group_of`. The last slot is NULL's: a
    /// padded row and a NULL value read it, and need no path of their own. A range key outside the footers' bounds
    /// asks the table directly, so correctness never depends on statistics.
    ///
    /// A kept id is as good as asking the table again, for two reasons. Every slot stands for one fixed key value
    /// distinct from every other slot and from every out-of-range value; a table numbers its groups in the order it
    /// makes them and renumbers none while it grows, and no worker's is cleared before the merge. And a table keeps
    /// the least position a group was asked from (`GroupTable.getOrInsert`), which here is the position of the one
    /// row that asks: a worker's positions only rise, row by row in a batch, batch by batch in a job
    /// (`JoinedBatch.first`) and job by job (`Worker.claim`), so the first row to hold a value is the least.
    ///
    /// False leaves the batch to the path every other key takes: this batch when it has rows enough (`values <=
    /// batch.num_rows`), and every later one too when the ledger has no room for the map or the table's ids are not
    /// groups (a sketch, a discovery).
    fn foldByCode(r: *Run, x: *Exec, by: GroupCode, batch: *const JoinedBatch) !bool {
        const none = std.math.maxInt(u32);
        const table = x.table;
        const values: usize = switch (by.source) {
            .coded => switch (x.rels[by.rel].coded[by.pos].?.dict) {
                inline else => |d| d.values.len,
            },
            .range => |rg| rg.values,
        };
        if (table.sketch != null or table.discovery != null) x.group_code = null;
        // With no more values than rows the shipping fold groups the window by code itself (`builtColumn`,
        // `codePlainKeys`) and folds its calls by entry too, which measured faster than per-row folding for a small
        // dictionary or small integer range.
        if (values <= batch.num_rows) return false;
        if (x.group_code != null and x.group_of.len == 0) {
            if (x.optional.allocator().alloc(u32, values + 1)) |map| {
                @memset(map, none);
                x.group_of = map;
            } else |_| x.group_code = null;
        }
        if (x.group_code == null) return false;

        const a = x.fold_arena.allocator();
        const n = batch.num_rows;
        const ids = try a.alloc(u32, n);
        @memset(ids, 0);
        switch (by.source) {
            .coded => {
                const coded = x.rels[by.rel].coded[by.pos].?;
                const at = batch.rows[by.rel].?[0..n];
                var resolver = agg.GroupKeyResolver.init(&.{coded.dict});
                defer resolver.deinit(a);
                // The resolver's own memo is by a text's address, which this map already stands in for.
                resolver.memo_on = false;
                var it = batch.sel.iterator();
                while (it.next()) |row| {
                    const code = if (at[row] == hash_join.EMPTY) hash_join.EMPTY else coded.of_row[at[row]];
                    const slot = @min(code, values);
                    if (x.group_of[slot] == none) {
                        const pos = batch.first + row;
                        x.group_of[slot] = if (slot < values)
                            try resolver.resolveAt(a, table, &.{coded.dict}, slot, x.q.calls, pos)
                        else
                            try resolver.resolveAt(a, table, &.{try nullOf(a, coded.dict)}, 0, x.q.calls, pos);
                    }
                    ids[row] = x.group_of[slot];
                }
            },
            .range => |rg| {
                const key_col = if (batch.rows[by.rel]) |at|
                    try r.factColumn(a, &x.rels[by.rel], x.arm, x.decoded, by.pos, at[0..n])
                else
                    try r.factWindow(a, x, by.pos, n);
                var resolver = agg.GroupKeyResolver.init(&.{key_col});
                defer resolver.deinit(a);
                resolver.memo_on = false;
                const null_def = [_]u32{0};
                switch (key_col) {
                    inline .i32, .i64 => |c, tag| {
                        const T = @TypeOf(c.dict[0]);
                        const is_coded = c.codesOnly();
                        var one = [1]T{0};
                        const val_col: Batch.Column = @unionInit(Batch.Column, @tagName(tag), .{ .values = &one });
                        const null_col: Batch.Column = @unionInit(Batch.Column, @tagName(tag), .{
                            .values = &one,
                            .def_levels = &null_def,
                            .max_def = 1,
                            .has_nulls = true,
                        });
                        var it = batch.sel.iterator();
                        while (it.next()) |row| {
                            const pos = batch.first + row;
                            if (c.def_levels) |dl| if (dl[row] < c.max_def) {
                                if (x.group_of[values] == none) {
                                    one[0] = 0;
                                    x.group_of[values] = try resolver.resolveAt(a, table, &.{null_col}, 0, x.q.calls, pos);
                                }
                                ids[row] = x.group_of[values];
                                continue;
                            };
                            const v: T = if (is_coded) c.dict[c.codes.?[row]] else c.values[row];
                            const diff: u64 = @as(u64, @bitCast(@as(i64, v))) -% @as(u64, @bitCast(rg.lo));
                            if (diff < values) {
                                const slot: usize = @intCast(diff);
                                if (x.group_of[slot] == none) {
                                    one[0] = v;
                                    x.group_of[slot] = try resolver.resolveAt(a, table, &.{val_col}, 0, x.q.calls, pos);
                                }
                                ids[row] = x.group_of[slot];
                            } else {
                                one[0] = v;
                                ids[row] = try resolver.resolveAt(a, table, &.{val_col}, 0, x.q.calls, pos);
                            }
                        }
                    },
                    else => unreachable,
                }
            },
        }
        r.stats.by_code += batch.sel.count();
        // The calls fold by row here, which reads a column's values: one that came as codes is given them, as the
        // shipping fold gives them (`ChunkFold.fold`) wherever it does not group by code.
        const cols = try r.present(a, x, by.reads, batch.rows, n);
        for (cols, by.reads) |*col, read| if (read) {
            col.* = try agg_coded.materialize(a, col.*);
        };
        const joined: Batch = .{ .cols = cols, .num_rows = n };
        for (0..x.q.calls.len) |k| {
            try agg.updateTableGroupedWithContext(a, r.gpa, table, ids, k, x.q.calls, &joined, x.lookup, batch.sel, .{
                .winner_charge = x.winner,
            });
        }
        return true;
    }

    /// One NULL row of `dict`'s type.
    fn nullOf(a: std.mem.Allocator, dict: Batch.Column) !Batch.Column {
        const absent = try a.alloc(u32, 1);
        absent[0] = 0;
        return switch (dict) {
            inline else => |d, tag| @unionInit(Batch.Column, @tagName(tag), .{
                .values = d.values[0..1],
                .def_levels = absent,
                .max_def = 1,
                .has_nulls = true,
            }),
        };
    }

    /// Folds one batch of joined rows: those of its selection the joined-row predicate keeps, the columns the keys
    /// and calls read presented in the joined row's layout, through the shipping grouped or scalar fold or to the
    /// rows. Everything it allocates is `x.fold_arena`'s, which its caller reset before it made the batch.
    fn fold(r: *Run, x: *Exec, batch: JoinedBatch) !void {
        const a = x.fold_arena.allocator();
        const n = batch.num_rows;
        const sel = batch.sel;
        if (x.filter) |filter| {
            const read = try r.present(a, x, x.filter_reads, batch.rows, n);
            try filter_eval.evaluate(filter, &.{ .cols = read, .num_rows = n }, sel, x.lookup, a);
        }
        const kept = sel.count();
        if (kept == 0) return;
        r.stats.pairs += kept;
        if (x.group_code) |by| if (try r.foldByCode(x, by, &batch)) return;
        const cols = try r.present(a, x, x.reads, batch.rows, n);
        if (x.row_sink) |sink| {
            try sink.append(r.gpa, r.ledger, cols, x.q.outputs.?, x.q.keys.?, sel, batch.first);
            return;
        }
        if (x.q.keys) |keys| {
            const chunk: grouped.ChunkFold = .{
                .gpa = r.gpa,
                .table = x.table,
                .calls = x.q.calls,
                .keys = keys,
                .lookup = x.lookup,
                .consumed = x.reads,
                .budget = null,
                .context = .{ .winner_charge = x.winner },
                .try_coded = true,
            };
            // A row's position is its batch's first and its place in it: the groups of every worker's table merge
            // in the order one worker would have first seen them.
            _ = try chunk.fold(a, cols, n, sel, batch.first);
            return;
        }
        const joined: Batch = .{ .cols = cols, .num_rows = n };
        const states = x.states;
        const handled = try a.alloc(bool, states.len);
        @memset(handled, false);
        if (try agg.updateSharedInteger(a, x.q.calls, states, handled, &joined, x.lookup, sel)) return;
        for (x.q.calls, states) |call, *state| {
            try agg.updateOneWithCharge(a, r.gpa, state, call, &joined, x.lookup, sel, x.winner);
        }
    }

    fn goPlan(r: *Run, keep: *Keep, sql: []const u8) !folded_answer.Answer {
        const charged = r.charged.allocator();
        const a = keep.arena.allocator();
        // The footers last until the answer is finished and no longer: nothing the answer keeps may point into them.
        var footers = std.heap.ArenaAllocator.init(charged);
        defer footers.deinit();
        var files: sources.Sources = .{ .arena = footers.allocator() };
        defer files.deinit();
        var counts: binder.Counts = .{};
        const p = binder.bindPlan(a, sql, files.interface(), r.decline, &counts) catch |err| switch (err) {
            error.NotOneLocalFile => return r.no(.from),
            else => return err,
        };
        r.stats.parses = counts.parses;
        var stage_cache: ?stage_mod.Cache = if (p.stages.len > 0)
            try stage_mod.Cache.init(r.gpa, r.ledger, &files, r.options, p.stages.len)
        else
            null;
        defer if (stage_cache) |*sc| sc.deinit();
        if (stage_cache) |*sc| try sc.materializeAll(p.stages, r.decline);
        const answer = try r.execPlan(a, &p, &files, if (stage_cache) |*sc| sc else null, false);
        r.stats.file_opens = files.file_opens;
        r.stats.footer_reads = files.footer_reads;
        return answer;
    }

    fn execPlan(r: *Run, a: std.mem.Allocator, p: *const plan_mod.Plan, files: *const sources.Sources, cache: ?*const stage_mod.Cache, as_rows: bool) !folded_answer.Answer {
        const charged = r.charged.allocator();
        // A tuple holds one row of every relation: each one but the fact is one step's build (`joinOrder`).
        if (p.joins.len == 0 and p.relations.len != 1) return r.no(.from);
        const agg_sources = try a.alloc(?schema.SchemaElement, p.agg_sources.len);
        for (agg_sources, p.agg_sources) |*to, from| {
            to.* = if (from) |elem| try mem_stage.cloneSchemaElem(a, elem, null) else null;
        }
        const q: BoundQuery = .{
            .calls = try a.dupe(agg.AggCall, p.aggregate.calls),
            .filter = null,
            .keys = p.aggregate.keys,
            .outputs = p.aggregate.outputs,
            .error_keys = p.aggregate.keys,
            .error_outputs = p.aggregate.outputs,
            .sources = agg_sources,
        };
        // As `join_fold.takes`: without GROUP BY nothing charges a set of distinct values (the states' sets have no
        // budget, and the shipping merge of them none either), so the shape is refused before any of it folds.
        if (q.keys == null) for (q.calls) |call| if (call.func == .count_distinct) return r.no(.select_item);
        var f: Folded = .{ .winners = .{ .ledger = r.ledger } };
        defer f.deinit(r.gpa);
        // The workers' tables share the limit in smaller blocks until the answer is built.
        const block = r.ledger.block;
        defer r.ledger.block = block;

        // Everything the scan, the joins and the fold held is given back before the answer's rows are drawn.
        try r.joinFold(a, p, &q, files, cache, &f);
        try files.intact();

        for (f.charges) |*charge| charge.releaseSlack();
        var scratch = std.heap.ArenaAllocator.init(charged);
        defer scratch.deinit();
        const o = p.result_order;
        const typed_stage = as_rows and p.mode == .aggregate and q.keys != null and
            !o.post and o.having == null and o.keys.len == 0 and o.limit == null and
            o.offset == 0 and o.hidden.len == 0 and o.repeat == null;
        var answer = if (p.mode == .rows)
            try row_out.finish(r.gpa, a, scratch.allocator(), r.ledger, f.rows, &q, p.row, r.stats.pairs)
        else if (q.keys == null) scalar: {
            f.winners.settle(0);
            break :scalar try folded_answer.ofAccumulators(r.gpa, a, r.ledger, f.states, &q, r.stats.pairs);
        } else grouped: {
            r.stats.fold_peak = r.ledger.peak.load(.monotonic);
            break :grouped try folded_answer.ofTables(
                r.gpa,
                a,
                scratch.allocator(),
                charged,
                r.ledger,
                f.resultTables(),
                &q,
                p.row,
                f.threads,
                r.stats.pairs,
                .{},
                typed_stage,
            );
        };
        errdefer answer.deinit(r.gpa, r.ledger);
        if (typed_stage) return answer;
        // From here on as `engine/aggregate.zig` finishes a folded answer: hidden terms, computed columns, HAVING,
        // ORDER BY and LIMIT are the shipping result program's.
        const res = &answer.result;
        const post = p.result_order.post;
        if (p.result_order.hidden.len > 0) res.visible_cols = scan.scan_binding.scanColumns(p.select);
        if ((post or as_rows) and res.output.group_rows == null) try engine_aggregate.scalarAsRows(r.gpa, res);
        const program: result_program.ResultProgram = .{
            .order = p.result_order,
            .visible = res.visible_cols,
            .select = if (post) p.select else &.{},
            .calls = res.state.agg_calls,
            .sources = res.state.agg_sources,
            .budget = r.ledger,
        };
        try program.finish(r.gpa, &res.output, &res.state.group_col_types);
        return answer;
    }

    /// Streams the fact through its dimensions and folds the joined rows into `f`, whose tables or states are drawn
    /// from `keep`. All else it allocates is its own and gone when it returns: the builds, and each worker's join
    /// indexes, decoded row groups and fold scratch.
    fn joinFold(
        r: *Run,
        keep: std.mem.Allocator,
        p: *const plan_mod.Plan,
        q: *const BoundQuery,
        files: *const sources.Sources,
        cache: ?*const stage_mod.Cache,
        f: *Folded,
    ) !void {
        const charged = r.charged.allocator();
        var own = std.heap.ArenaAllocator.init(charged);
        defer own.deinit();
        const a = own.allocator();
        const reads = try agg_plan.consumedColumns(a, q.calls, q.keys, metadata.leafCount(p.row));

        // What a predicate over the joined row reads is read as the fold's columns are, and no further.
        const filter_reads = try rowReads(a, p.aggregate.filter, reads.len);
        const on_reads = try a.alloc([]const bool, p.relations.len);
        const rels = try a.alloc(Rel, p.relations.len);
        const plain = try a.alloc(bool, rels.len);
        for (p.relations, on_reads, plain) |of, *on, *is_plain| {
            on.* = try rowReads(a, of.on_residual, reads.len);
            is_plain.* = !of.outer and of.deps == 0 and of.on_residual == null;
        }
        var row: usize = 0;
        for (rels, p.relations, 0..) |*rel, *of, i| {
            const need = try a.dupe(bool, reads[row..][0..of.names.len]);
            for (need, row..) |*wanted, col| {
                wanted.* = wanted.* or filter_reads[col];
                for (on_reads) |on| wanted.* = wanted.* or on[col];
            }
            const read = try a.dupe(bool, need);
            for (p.joins) |j| for ([_]plan_mod.Key{ j.left, j.right }) |key| {
                if (@backingInt(key.producer) == i) need[key.col_idx] = true;
            };
            rel.* = try r.bindRel(a, of, row, need, files, cache);
            rel.read = read;
            row += of.names.len;
        }
        try r.chooseReads(a, rels);

        const ordered = p.mode == .aggregate and orderSensitive(q.calls);
        const eligible = try sql_join_stage.probeEligible(a, plain, try binder.linksOf(a, p.joins));
        const stream = streamed(rels, eligible);
        var build_arena = std.heap.ArenaAllocator.init(charged);
        defer build_arena.deinit();
        for (rels, 0..) |*rel, i| if (i != stream) {
            try r.buildDim(build_arena.allocator(), rel);
            try r.codeDim(build_arena.allocator(), rel);
        };
        const steps = try r.joinOrder(a, p, rels, stream);
        codedKeys(&rels[stream], steps, stream);
        for (steps) |*step| step.on_reads = on_reads[step.build];
        // A hash step's index is built once and probed by every worker.
        const indexes = try a.alloc(hash_op.Index, steps.len);
        var indexed: usize = 0;
        defer for (indexes[0..indexed]) |*index| index.deinit();
        for (steps) |*step| {
            if (step.fast != null) continue;
            const built = &rels[step.build].built;
            indexes[indexed] = hash_op.Index.build(r.gpa, r.ledger, a, step.pairs, built, r.options.threads) catch |err|
                switch (err) {
                    error.JoinKeyType => return r.no(.key_type),
                    else => |e| return e,
                };
            step.index = &indexes[indexed];
            indexed += 1;
        }

        // A job is one row group of the streamed relation, numbered in arm then row-group order: the order one
        // worker reads them.
        var jobs: std.ArrayList(Job) = .empty;
        var largest: usize = 0;
        var job_rows: u64 = 0;
        if (rels[stream].staged) |mat| {
            job_rows = footerRows(&rels[stream]).bound;
            var lo: usize = 0;
            while (lo < mat.rows) : (lo += mem_stage.CHUNK_ROWS) {
                try jobs.append(a, .{ .stage_chunk = .{ .lo = lo, .hi = @min(mat.rows, lo + mem_stage.CHUNK_ROWS) } });
            }
        } else for (rels[stream].arms) |*arm| {
            if (arm.of.empty) continue;
            const ranges = try a.alloc(local_reader.Range, arm.leaves.len);
            for (0..arm.file.meta.row_groups.items.len) |rg| {
                if (pruned(arm.file, arm.of.filter, rg)) {
                    r.stats.row_groups_pruned += 1;
                    continue;
                }
                try jobs.append(a, .{ .rg = .{ .arm = arm, .rg = rg } });
                job_rows +|= @intCast(@max(0, arm.file.meta.row_groups.items[rg].num_rows));
                largest = @max(largest, try Pass.window(arm.file, arm.leaves, rg, ranges));
            }
        }
        // The worker count is settled here and never retried: as many of the asked-for threads as have a block (or
        // job) and a row group's read bytes to hold, plus for ordered block merges each worker's `group_of` map,
        // in-flight block table at the capped block size, and once the parts' fixed cost and merged answer table.
        // Each draw is exact so any worker may take any job; transient sizing draws are released before the scan
        // starts so worker 0's `-j1` floor cannot rise.
        // Order-sensitive grouped queries cut fixed blocks (`scan_plan.blockCount`) merged in block order via
        // `BlockMerge`, and scalar ones keep a state slice per job, so the bits match at every thread count.
        const blocks = if (ordered and q.keys != null) scan_plan.blockCount(jobs.items.len) else 0;
        const use_merge = ordered and q.keys != null and blocks > 1;
        const units = if (use_merge) blocks else jobs.items.len;
        const want = @max(1, @min(r.options.threads, units));
        const code_hint = if (p.mode == .aggregate) try groupCode(a, q, rels, stream, want, reads.len) else null;
        const group_values: ?usize = if (code_hint) |by| switch (by.source) {
            .coded => switch (rels[by.rel].coded[by.pos].?.dict) {
                inline else => |d| d.values.len,
            },
            .range => |rg| rg.values,
        } else null;
        const group_of_bytes: usize = if (group_values) |v| (v + 1) * @sizeOf(u32) else 0;
        const block_table_bytes: usize = if (use_merge) blk: {
            const block_rows: usize = @intCast((job_rows + blocks - 1) / blocks);
            const cap_groups = if (group_values) |v| @min(block_rows, v + 1) else block_rows;
            break :blk agg.GroupTable.tableBytes(q.keys.?, q.calls.len, cap_groups);
        } else 0;
        const worker_extra = group_of_bytes +| block_table_bytes;
        const parts_fixed: usize = if (use_merge and want > 1)
            BlockMerge.partsFor(want, r.ledger.limit) * (2 * agg.KeyArena.chunk_size) +| block_table_bytes
        else
            0;
        var reserved: usize = 0;
        defer r.ledger.release(reserved);
        var sizing: usize = 0;
        defer r.ledger.release(sizing);
        var n: usize = 0;
        // Draw worker 0's read window first so `-jN` never refuses at a limit where `-j1` answers by construction.
        // Only when going past one worker do we draw `parts_fixed` (plus the merged answer table) and worker 0's
        // `worker_extra`, then admit workers 1..want-1 with `largest + worker_extra` each.
        if (r.ledger.drawExact(largest)) |read0| {
            reserved += read0;
            n = 1;
            const more_fit = want > 1 and blk: {
                if (parts_fixed != 0) {
                    const got = r.ledger.drawExact(parts_fixed) orelse break :blk false;
                    sizing += got;
                }
                if (worker_extra != 0) {
                    const got = r.ledger.drawExact(worker_extra) orelse break :blk false;
                    sizing += got;
                }
                break :blk true;
            };
            if (more_fit) while (n < want) {
                const read_got = r.ledger.drawExact(largest) orelse break;
                const extra_got = if (worker_extra == 0) 0 else r.ledger.drawExact(worker_extra) orelse {
                    r.ledger.release(read_got);
                    break;
                };
                reserved += read_got;
                sizing += extra_got;
                n += 1;
            };
        }
        r.ledger.release(sizing);
        sizing = 0;
        if (n == 0) return error.ExceededMemoryBudget;
        r.stats.workers = n;
        const parts_n = if (use_merge) BlockMerge.partsFor(n, r.ledger.limit) else 0;
        const live_tables = if (use_merge) @min(blocks, n) + parts_n else n;
        r.ledger.block = @min(r.ledger.block, core_memory.SharedBudget.blockFor(r.ledger.limit, live_tables));
        // Mirror `scan/execute.zig:1917`: when tight memory constrained worker count, draw exact bytes for per-group
        // DISTINCT sets instead of stranding speculative 4 KiB slack per group.
        const prev_exact = r.ledger.exact_sets;
        if (n < want) r.ledger.exact_sets = true;
        defer r.ledger.exact_sets = prev_exact;
        const owners = try a.alloc(Op, if (n > 1) steps.len else 0);
        var owned: usize = 0;
        defer for (owners[0..owned]) |*op| switch (op.*) {
            inline else => |*o| o.deinit(),
        };
        if (n > 1) try r.openOps(owners, &owned, steps, rels, r.options.threads);
        try f.init(r.gpa, keep, q, p.mode, n, blocks, jobs.items.len, ordered);

        var shared: Shared = .{
            .steps = steps,
            .q = q,
            .rels = rels,
            .fact = stream,
            .reads = reads,
            .filter = p.aggregate.filter,
            .filter_reads = filter_reads,
            .group_code = if (n == want) code_hint else if (p.mode == .aggregate) try groupCode(a, q, rels, stream, n, reads.len) else null,
            .jobs = jobs.items,
            .ordered = ordered,
            .blocks = blocks,
            .tables = f.tables,
            .all_states = f.states,
            .merge = if (f.merge) |*m| m else null,
            .owners = owners,
            .stripes = if (comptime builtin.is_test) r.options.claim == .reverse else false,
        };
        const ws = try a.alloc(Worker, n);
        for (ws, 0..) |*w, i| {
            w.* = .{
                .run = .{
                    .gpa = r.gpa,
                    .ledger = r.ledger,
                    .charged = .{ .child = r.gpa, .budget = r.ledger },
                    .decline = &w.decline,
                    .options = r.options,
                },
                .shared = &shared,
                .index = i,
                .of = ws.len,
                .table = if (p.mode == .aggregate and q.keys != null and !use_merge) &f.tables[i] else undefined,
                .states = if (p.mode == .aggregate and q.keys == null and !ordered) f.states[i * q.calls.len ..][0..q.calls.len] else &.{},
                .winner = &f.charges[i],
                .row_sink = if (p.mode == .rows) &f.rows[i] else null,
            };
        }
        // A pool that starts no thread leaves the cursor untouched, and this thread takes every job.
        if (n == 1 or !spawn.runTree(Worker, ws, .{ .stack_size = 1 << 20 }, Worker.go)) ws[0].go();
        var failed: ?*const Worker = null;
        var refused = false;
        for (ws) |*w| {
            refused = refused or w.run.charged.refused.load(.monotonic);
            r.stats.pairs += w.run.stats.pairs;
            r.stats.windows += w.run.stats.windows;
            r.stats.readers += w.run.stats.readers;
            r.stats.keys_coded += w.run.stats.keys_coded;
            r.stats.by_code += w.run.stats.by_code;
            r.stats.kept += w.run.stats.kept;
            r.stats.probed += w.run.stats.probed;
            // Which worker met which error is a race, so timing must not pick the one reported: it is the earliest
            // job's, a failure before any claim only when no job failed, and the lower worker's on a tie.
            if (w.err == null) continue;
            const earlier = if (failed) |f0| (w.job orelse jobs.items.len) < (f0.job orelse jobs.items.len) else true;
            if (earlier) failed = w;
        }
        if (failed) |w| {
            // Only its own refusal is this error's cause: another worker's must not turn a decline into a refusal.
            if (w.run.charged.refused.load(.monotonic)) r.charged.refused.store(true, .monotonic);
            r.decline.* = w.decline;
            return w.err.?;
        }
        if (refused) r.charged.refused.store(true, .monotonic);
        std.debug.assert(shared.done.load(.monotonic) == jobs.items.len);
    }
};

/// The joined row's columns `filter` reads, of `n`; none for no filter.
fn rowReads(a: std.mem.Allocator, filter: ?filter_ast.Filter, n: usize) ![]const bool {
    const reads = try a.alloc(bool, n);
    @memset(reads, false);
    var cols: std.ArrayList(usize) = .empty;
    if (filter) |f| try f.collectColumns(&cols, a);
    for (cols.items) |col| reads[col] = true;
    return reads;
}

/// The probe rows of one batch, in order: those its selection keeps, or all of them.
const ProbeRows = struct {
    selected: ?selection.SelectionVector.Iterator,
    len: usize,
    at: usize = 0,

    fn next(rows: *ProbeRows) ?u32 {
        if (rows.selected) |*it| return if (it.next()) |row| @intCast(row) else null;
        if (rows.at == rows.len) return null;
        defer rows.at += 1;
        return @intCast(rows.at);
    }
};

/// One row group of a file fact, or one chunk of a materialized stage.
const Job = union(enum) {
    rg: struct { arm: *const ArmScan, rg: usize },
    stage_chunk: struct { lo: usize, hi: usize },
};

/// What every worker reads and none writes, but for the cursor and the flags.
const Shared = struct {
    /// The plan's joins as they run (`joinOrder`).
    steps: []const Step,
    q: *const BoundQuery,
    rels: []const Rel,
    /// The streamed relation (`streamed`).
    fact: usize,
    /// The joined row's columns the keys and calls read.
    reads: []const bool,
    /// The predicate over joined rows (`Plan.aggregate.filter`), and the columns it reads.
    filter: ?filter_ast.Filter,
    filter_reads: []const bool,
    group_code: ?GroupCode = null,
    jobs: []const Job,
    ordered: bool = false,
    blocks: usize = 0,
    tables: []agg.GroupTable = &.{},
    all_states: []agg.Accumulator = &.{},
    merge: ?*BlockMerge = null,
    /// With several workers: every step's operator, opened once over its build. A worker's integer probes share
    /// their indexes and sets and never write to them; a hash step's entry only keeps the steps' places.
    owners: []const Op = &.{},
    next: std.atomic.Value(usize) = .init(0),
    done: std.atomic.Value(usize) = .init(0),
    /// Earliest job that failed; workers stop before claiming or running later jobs.
    failed_job: std.atomic.Value(usize) = .init(std.math.maxInt(usize)),
    /// Tests only (`Options.claim`).
    stripes: bool,
};

/// A thread of the fold. It owns its join operators over the shared builds (`begin` writes to its operator),
/// its buffers, and one table or set of states; a job's reader is its own too, since the row-group reader admits row
/// groups in plan order and jobs are claimed in no order it knows.
const Worker = struct {
    run: Run,
    shared: *Shared,
    index: usize,
    of: usize,
    table: *agg.GroupTable,
    states: []agg.Accumulator,
    winner: *agg.WinnerCharge,
    row_sink: ?*row_out.Collector = null,
    decline: ?Decline = null,
    err: ?anyerror = null,
    /// The job it last claimed, where `err` was met; none before its first claim.
    job: ?usize = null,
    block: ?usize = null,
    claimed: usize = 0,

    fn go(w: *Worker) void {
        w.work() catch |err| {
            w.err = err;
            _ = w.shared.failed_job.fetchMin(w.job orelse 0, .acq_rel);
            if (w.shared.merge) |m| {
                if (w.block) |b| m.failFrom(b) else m.fail();
            }
        };
    }

    /// The next job or block, always a later one than its last: a table keeps the position a group was first inserted
    /// at, so a worker's jobs must rise. Under the test's stripes the highest worker has the earliest items, which
    /// shows a merge that goes by worker and not by job.
    fn claim(w: *Worker, total: usize) ?usize {
        const s = w.shared;
        const job = if (s.stripes) w.claimed * w.of + (w.of - 1 - w.index) else s.next.fetchAdd(1, .monotonic);
        w.claimed += 1;
        return if (job < total) job else null;
    }

    fn work(w: *Worker) !void {
        const s = w.shared;
        const r = &w.run;
        const charged = r.charged.allocator();
        var own = std.heap.ArenaAllocator.init(charged);
        defer own.deinit();
        const a = own.allocator();
        const ops = try a.alloc(Op, s.steps.len);
        var opened: usize = 0;
        defer for (ops[0..opened]) |*op| switch (op.*) {
            inline else => |*o| o.deinit(),
        };
        // One worker opens its own: nobody else reads them, so a step short of memory can still take back what the
        // probes can run without. Several share what the plan opened once (`Shared.owners`).
        if (s.owners.len == 0) try r.openOps(ops, &opened, s.steps, s.rels, 1) else {
            for (s.steps, ops, s.owners) |step, *op, *owner| {
                try r.openOp(op, step, &s.rels[step.build].built, 1, if (step.fast != null) owner else null);
                opened += 1;
            }
        }
        const fact = &s.rels[s.fact];
        var x: Exec = .{
            .steps = s.steps,
            .q = s.q,
            .table = w.table,
            .states = w.states,
            .winner = w.winner,
            .row_sink = w.row_sink,
            .rels = s.rels,
            .fact = s.fact,
            .ops = ops,
            .out = try a.alloc([][]u32, ops.len),
            .probe = try a.alloc([]u32, ops.len),
            .keys = try a.alloc(std.heap.ArenaAllocator, ops.len),
            .key_cols = try a.alloc([]Batch.Column, ops.len),
            .matches = try a.alloc([][]u32, ops.len),
            .padded = try a.alloc([]u32, ops.len),
            .on_arenas = try a.alloc(std.heap.ArenaAllocator, ops.len),
            .tuples = try a.alloc([]u32, s.rels.len),
            .named = try a.alloc(?[]const u32, s.rels.len),
            .rows = try a.alloc([]u32, s.rels.len),
            .reads = s.reads,
            .filter = s.filter,
            .filter_reads = s.filter_reads,
            .lookup = try a.alloc(?usize, s.reads.len),
            .group_code = if (w.row_sink == null) s.group_code else null,
            .optional = .{ .child = r.gpa, .budget = r.ledger },
            .fold_arena = .init(charged),
        };
        defer x.fold_arena.deinit();
        defer x.optional.allocator().free(x.group_of);
        for (x.keys) |*arena| arena.* = .init(charged);
        defer for (x.keys) |*arena| arena.deinit();
        for (x.on_arenas) |*arena| arena.* = .init(charged);
        defer for (x.on_arenas) |*arena| arena.deinit();
        for (x.matches, x.padded, s.steps) |*rows, *padded, step| {
            // Only an outer join's step reads candidates before it passes them on.
            const outer = s.rels[step.build].of.outer;
            rows.* = try a.alloc([]u32, s.rels.len);
            for (rows.*) |*row| row.* = if (outer) try a.alloc(u32, pair_rows) else &.{};
            padded.* = if (outer) try a.alloc(u32, pair_rows) else &.{};
        }
        for (x.lookup, 0..) |*l, i| l.* = i;
        // With no step there is no pair to make either.
        x.aligned = Run.inPlace(ops);
        for (x.named, x.rows, x.tuples, 0..) |*named, *rows, *t, i| {
            if (!x.aligned) {
                t.* = try a.alloc(u32, fold_rows);
                named.* = t.*;
                rows.* = &.{};
                continue;
            }
            // A window's row of each build something reads after its probe. A row no window has kept yet reads as
            // padded; one an earlier window kept and this one did not holds that window's row, which nothing reads.
            var read = false;
            for ([_][]const bool{ s.reads, s.filter_reads }) |want| {
                read = read or std.mem.indexOfScalar(bool, want[s.rels[i].row..][0..s.rels[i].need.len], true) != null;
            }
            for (s.steps) |step| {
                const on = step.on_reads[s.rels[i].row..][0..s.rels[i].need.len];
                read = read or std.mem.indexOfScalar(bool, on, true) != null;
                read = read or (step.build == i and s.rels[i].of.on_residual != null);
                for (step.pairs) |pair| read = read or @backingInt(pair.probe.producer) == i;
            }
            rows.* = if (read and i != s.fact) try a.alloc(u32, window_rows) else &.{};
            @memset(rows.*, hash_join.EMPTY);
            named.* = if (rows.*.len != 0) rows.* else null;
            t.* = &.{};
        }
        if (x.aligned) {
            const iota = try a.alloc(u32, window_rows);
            for (iota, 0..) |*to, i| to.* = @intCast(i);
            x.iota = iota;
        }
        for (x.out, x.probe, x.key_cols, 1..) |*out, *probe, *cols, next| {
            out.* = try a.alloc([]u32, s.rels.len);
            for (out.*) |*o| o.* = try a.alloc(u32, pair_rows);
            probe.* = try a.alloc(u32, pair_rows);
            // The batch step `next` probes: an integer probe's one key at its place in the relation that produces it,
            // a hash step's keys in pair order.
            const width = if (next == s.steps.len)
                0
            else if (s.steps[next].fast) |fast|
                s.rels[@backingInt(fast.probe.producer)].need.len
            else
                s.steps[next].pairs.len;
            cols.* = try a.alloc(Batch.Column, width);
            @memset(cols.*, unread);
        }

        var rg_arena = std.heap.ArenaAllocator.init(charged);
        defer rg_arena.deinit();
        if (s.merge) |m| {
            blocks_loop: while (true) {
                const b = w.claim(s.blocks) orelse break;
                const lo = scan_plan.blockStart(b, s.jobs.len, s.blocks);
                const hi = scan_plan.blockStart(b + 1, s.jobs.len, s.blocks);
                if (lo >= s.failed_job.load(.acquire)) break;
                if (!m.awaitTurn(b)) break;
                w.block = b;
                x.table = &s.tables[b];
                if (x.group_of.len != 0) @memset(x.group_of, std.math.maxInt(u32));
                for (lo..hi) |job| {
                    if (job >= s.failed_job.load(.acquire)) {
                        m.failFrom(b);
                        w.block = null;
                        break :blocks_loop;
                    }
                    w.job = job;
                    try w.runJob(&x, &rg_arena, fact, job);
                }
                w.block = null;
                m.finish(b) catch |err| {
                    m.fail();
                    return err;
                };
            }
        } else {
            while (true) {
                const job = w.claim(s.jobs.len) orelse break;
                if (job >= s.failed_job.load(.acquire)) break;
                w.job = job;
                if (s.ordered and s.q.keys == null) x.states = s.all_states[job * s.q.calls.len ..][0..s.q.calls.len];
                try w.runJob(&x, &rg_arena, fact, job);
            }
        }
        if (ops.len > 0) switch (ops[0]) {
            inline else => |*o| {
                r.stats.kept = o.stats.kept;
                r.stats.probed = o.stats.probed;
            },
        };
    }

    fn runJob(w: *Worker, x: *Exec, rg_arena: *std.heap.ArenaAllocator, fact: *const Rel, job: usize) !void {
        const s = w.shared;
        const r = &w.run;
        const charged = r.charged.allocator();
        var pass: Pass = undefined;
        var active_rg: ?usize = null;
        defer if (active_rg != null) pass.deinit();
        const got: Run.Decoded = switch (s.jobs[job]) {
            .rg => |rg_job| blk: {
                // Start the reader's background thread first, so the next row group's I/O overlaps the reset.
                const read = rg_job.arm;
                try pass.init(charged, r.ledger, read.file, read.leaves, null, rg_job.rg, read.direct);
                r.stats.readers += @intFromBool(pass.reader != null);
                active_rg = rg_job.rg;
                // The last row group's memory decodes this one: given back, the allocator returns it to the
                // system and every page of the next row group's columns faults in again.
                _ = rg_arena.reset(.retain_capacity);
                x.arm = rg_job.arm;
                break :blk try Run.decode(rg_arena.allocator(), rg_job.arm.file, rg_job.arm.of.filter, rg_job.rg, rg_job.arm.leaves, rg_job.arm.lookup, rg_job.arm.filter_lookup, rg_job.arm.coded, &pass);
            },
            .stage_chunk => |ch| blk: {
                _ = rg_arena.reset(.free_all);
                const ra = rg_arena.allocator();
                const mat = fact.staged.?;
                const chunk_len = ch.hi - ch.lo;
                const sliced = try ra.alloc(Batch.Column, fact.need.len);
                for (sliced, fact.need, mat.batch.cols) |*dst, wanted, src| {
                    dst.* = if (wanted) mem_stage.sliceColumn(src, ch.lo, ch.hi) else unread;
                }
                const chunk_sel: ?selection.SelectionVector = if (fact.stage_sel) |full|
                    try full.alignedWindow(ch.lo, chunk_len)
                else
                    null;
                x.arm = null;
                break :blk .{ .batch = .{ .cols = sliced, .num_rows = chunk_len }, .selected = chunk_sel };
            },
        };
        const ra = rg_arena.allocator();
        if (x.arm) |arm| for (arm.coded, got.batch.cols) |asked, col| {
            r.stats.keys_coded += @intFromBool(asked and col.codes() != null);
        };
        x.decoded = got.batch.cols;
        x.job = job;
        x.folded = 0;
        // The fact's keys by position. A hash step reads every key in its relation's lane; the integer probe's
        // reader also takes one as decoded when that is the key's own integer, so a hash step's need goes first.
        const cols = try ra.alloc(Batch.Column, fact.need.len);
        @memset(cols, unread);
        const filled = try ra.alloc(bool, cols.len);
        @memset(filled, false);
        var all: ?[]u32 = null;
        for ([_]bool{ false, true }) |fast| for (s.steps) |step| {
            if ((step.fast != null) != fast) continue;
            for (step.pairs) |pair| {
                // A key of an earlier build is read there (`stage`, `joinAligned`).
                if (@backingInt(pair.probe.producer) != s.fact) continue;
                const pos = pair.probe.col_idx;
                if (filled[pos]) continue;
                filled[pos] = true;
                const as_decoded: ?Batch.Column = if (!fast) null else if (x.arm) |arm| switch (arm.of.values[pos]) {
                    .constant => null,
                    .leaf => |l| got.batch.cols[arm.lookup[l].?],
                    .cast => |c| got.batch.cols[arm.lookup[c.leaf].?],
                } else got.batch.cols[pos];
                if (as_decoded) |col| if (Run.flat(col, step.fast.?.probe.sql)) {
                    cols[pos] = col;
                    continue;
                };
                if (all == null) all = try Run.keptRows(ra, &.{ .batch = got.batch, .selected = null });
                cols[pos] = try r.factColumn(ra, fact, x.arm, got.batch.cols, pos, all.?);
            }
        };
        x.batch = .{ .cols = cols, .num_rows = got.batch.num_rows };
        // Text a batch reads points into the row group: its last rows fold before it goes.
        if (x.aligned) try r.joinAligned(x, &got) else {
            const first = s.steps[0];
            const selected: Selected = if (got.selected) |*sel| sel else null;
            // The first step's keys are all the fact's.
            var reached = x.batch;
            if (first.fast == null) {
                const keys = try ra.alloc(Batch.Column, first.pairs.len);
                for (first.pairs, keys) |pair, *key| key.* = cols[pair.probe.col_idx];
                reached.cols = keys;
            }
            try r.stage(x, 0, &reached, selected, null);
            try r.flush(x);
        }
        if (active_rg) |rg_idx| pass.done(rg_idx);
        _ = s.done.fetchAdd(1, .monotonic);
    }
};

/// Pairs one drain of a join makes, and joined rows gathered before they fold (a multiple of 64). Neither is measured
/// here: the old slice drained 256, and the shipping join folds 16,384 on hosts this route has not been timed on.
const pair_rows = 256;
const fold_rows = 4096;

/// Rows of a row group joined and folded at once where no pair is made (`Run.joinAligned`), a multiple of 64 so a
/// window borrows whole words of the row group's selection. A row group whole would hold a build row and a code for
/// each of its rows at once, in every worker; this many stay in a core's cache with every worker running, where
/// four times as many made the grouped joins half as slow again. One size on every host, not one taken from its
/// cache: a window with few rows left packs them before they fold (`sparse_share`), so the size decides which rows
/// share a block of a float sum, and hardware may not change that (`hw.l2BytesPerWorker`). Fewer under test, where
/// a fixture's row group is a few of these.
const window_rows: usize = if (builtin.is_test) 1 << 10 else 1 << 14;

/// A window of a join made in place is folded whole while at least one row in this many is left, and by its
/// remaining rows alone below that: a column is then made for the rows that count, not for every row of the window.
/// Measured on joins to a filtered dimension: at 8 two of seven still folded their windows whole and ran about a
/// quarter slower than at 4; 2 and 4 ran alike, and the joins that keep most rows never come near either.
const sparse_share = 4;

/// Joined rows for the fold. From pairs, `rows[i]` holds each joined row's row of relation `i`. Aligned, joined row
/// `r` is the window's fact row `r`: the streamed relation's entry is null, and a build's holds each row's row of it
/// (`hash_join.EMPTY` for none), or is null where nothing reads that build.
const JoinedBatch = struct {
    num_rows: usize,
    /// The joined rows that count. The fold narrows it by the joined-row predicate.
    sel: *selection.SelectionVector,
    rows: []const ?[]const u32,
    /// Where its first row stands among its job's joined rows: rising and never overlapping from batch to batch.
    first: u64,
};

/// A column nothing reads.
const unread: Batch.Column = .{ .i32 = .{ .values = &.{} } };

const ArmScan = struct {
    of: *const plan_mod.Arm,
    file: *const File,
    /// The leaves to decode: the positions something reads, then what only the filter reads. `lookup`: leaf -> place.
    leaves: []const usize,
    lookup: []const ?usize,
    /// The filter's leaves alone, for a pass that only counts.
    filter_leaves: []const usize,
    filter_lookup: []const ?usize,
    /// By position: what a leaf's unscaled DECIMAL is multiplied by to reach the relation's scale; 1 elsewhere.
    mul: []const i128,
    /// By position: true when the leaf is a UINT64 stored as raw bits in an i64 lane.
    u64_src: []const bool,
    /// Every pass over the file decodes from its mapping (`Run.chooseReads`).
    direct: bool = false,
    /// By place in `leaves`: a `KeyProbe` key of the streamed relation (`Run.codedKeys`), which decodes as the
    /// codes of its dictionary where the chunk has one worth keeping.
    coded: []bool = &.{},
};

const Rel = struct {
    of: *const plan_mod.Relation,
    /// Where its first position sits in the joined row (`Plan.row`).
    row: usize,
    /// The positions something reads: a join key, a group key or an aggregate's argument.
    need: []const bool,
    /// Those of `need` a fold, a predicate over the joined row or the row output reads: a key only its probe reads
    /// is not among them.
    read: []const bool = &.{},
    arms: []ArmScan,
    /// A dimension's kept rows, flat, by position, in the joined row's lanes.
    built: Batch = .{ .cols = &.{}, .num_rows = 0 },
    /// By position: the column by value, where the fold reads it by code (`codeDim`).
    coded: []const ?Coded = &.{},
    /// Materialized immutable batch and this binding's selection when `of.stage != null`.
    staged: ?*const stage_mod.Materialized = null,
    stage_sel: ?selection.SelectionVector = null,
};

/// A built column by value: its distinct values in the order its rows first hold them, and each row's place among
/// them, `hash_join.EMPTY` for a NULL.
const Coded = struct {
    dict: Batch.Column,
    of_row: []const u32,
};

const IntRange = struct { lo: i64, values: usize };

/// GROUP BY one column that maps each row to a small code: either a build's value code (`Coded`) or `value - lo`
/// for a lone signed integer (`INT8`–`INT64`) of the scanned table bounded by its footers (`range`). `reads` are
/// the joined row's columns the calls read, which the key is among only if a call reads it too (`Run.foldByCode`).
const GroupCode = struct {
    rel: usize,
    pos: usize,
    source: union(enum) { coded, range: IntRange },
    reads: []const bool,
};

fn factIntRange(rel: *const Rel, pos: usize, workers: usize) ?IntRange {
    if (rel.staged != null or rel.arms.len == 0) return null;
    // Taken: signed integers (INT8–INT64). Not taken: unsigned integers (UINT8–UINT64) and temporal keys (DATE, TIME, TIMESTAMP).
    const ty = rel.of.types[pos];
    if (ty != .int or bound_key.storedBits(ty.int) == null) return null;
    var lo: i64 = std.math.maxInt(i64);
    var hi: i64 = std.math.minInt(i64);
    var rows: u64 = 0;
    var have = false;
    for (rel.arms) |arm| {
        if (arm.of.empty) continue;
        const leaf = switch (arm.of.values[pos]) {
            .leaf => |l| l,
            .cast, .constant => return null,
        };
        const elem = metadata.leafSchemaElement(&arm.file.meta, leaf) orelse return null;
        if (!statistics.signedIntOrder(elem)) return null;
        for (arm.file.meta.row_groups.items, 0..) |*rg, rg_idx| {
            if (pruned(arm.file, arm.of.filter, rg_idx) or rg.num_rows <= 0) continue;
            if (leaf >= rg.columns.items.len) return null;
            rows +|= @intCast(rg.num_rows);
            const cm = rg.columns.items[leaf].meta_data orelse return null;
            if (elem.type == null or cm.type != elem.type.?) return null;
            const cs = statistics.chunkStats(rg, leaf, &arm.file.meta, .corroborated);
            if (cs.bounds) |b| {
                const r_lo: i64, const r_hi: i64 = switch (cm.type) {
                    .INT32 => if (b.min.len == 4 and b.max.len == 4)
                        .{ std.mem.readInt(i32, b.min[0..4], .little), std.mem.readInt(i32, b.max[0..4], .little) }
                    else
                        return null,
                    .INT64 => if (b.min.len == 8 and b.max.len == 8)
                        .{ std.mem.readInt(i64, b.min[0..8], .little), std.mem.readInt(i64, b.max[0..8], .little) }
                    else
                        return null,
                    else => return null,
                };
                lo = @min(lo, r_lo);
                hi = @max(hi, r_hi);
                have = true;
            } else if (cs.null_count != null and cs.null_count.? == rg.num_rows) {
                continue;
            } else {
                return null;
            }
        }
    }
    if (!have) return null;
    const span: u128 = @intCast(@as(i128, hi) - @as(i128, lo) + 1);
    if (span >= agg_dense.max_ids) return null;
    var axes = [_]agg_dense.Axis{.{
        .values = .{ .int_range = .{ .lo = lo, .len = @intCast(span) } },
        .trans = &.{},
        .file_base = &.{},
        .bytes = 0,
    }};
    // Reuses shipping's sweep-verified range gate (`agg_dense.Domain.globalFits`), priced at one u32 slot per worker map.
    const domain: agg_dense.Domain = .{
        .axes = &axes,
        .bytes = 0,
        .range_rows = rows,
        .range_slot_bytes = @sizeOf(u32),
    };
    if (!domain.globalFits(workers)) return null;
    return .{ .lo = lo, .values = @intCast(span) };
}

fn groupCode(a: std.mem.Allocator, q: *const BoundQuery, rels: []const Rel, stream: usize, workers: usize, leaves: usize) !?GroupCode {
    const keys = q.keys orelse return null;
    if (keys.len != 1 or keys[0] != .col_ref) return null;
    const col = keys[0].col_ref.col_idx;
    for (rels, 0..) |*rel, i| {
        if (col < rel.row or col >= rel.row + rel.need.len) continue;
        const pos = col - rel.row;
        const source: @FieldType(GroupCode, "source") = if (i != stream) blk: {
            if (rel.coded[pos] == null) return null;
            break :blk .coded;
        } else .{ .range = factIntRange(rel, pos, workers) orelse return null };
        return .{ .rel = i, .pos = pos, .source = source, .reads = try agg_plan.consumedColumns(a, q.calls, null, leaves) };
    }
    return null;
}

/// The most values a built column is held by: past these the shipping fold no longer groups by code alone
/// (`agg_coded.MAX_COMPOSITE`). Fewer under test, where no fixture holds that many.
const dict_cap: usize = if (builtin.is_test) 1 << 8 else 1 << 16;

const Selected = ?*const selection.SelectionVector;

/// One relation joined to the tuple (`joinOrder`).
const Step = struct {
    build: usize,
    /// Its key: every written equality between `build` and a relation placed before it, in written order.
    pairs: []const hash_op.Pair,
    /// One equality of signed integers or string/bytes/UUID is `KeyProbe`'s; any other key is `index`'s, built before
    /// the workers.
    fast: ?key_probe.Plan = null,
    index: ?*const hash_op.Index = null,
    /// The joined row's columns its build's `Relation.on_residual` reads.
    on_reads: []const bool = &.{},
    /// A join made in place tests a window's keys against the build's key set before it looks any up
    /// (`KeyProbe.probeAligned`): an inner step whose build its WHERE cut.
    narrows: bool = false,
};

/// One step's operator: `KeyProbe` by key layout (signed integer widths or string/bytes), or the hash step.
const Op = union(enum) {
    hash: hash_op.Op,
    i32_i32: key_probe.KeyProbe(i32, i32),
    i32_i64: key_probe.KeyProbe(i32, i64),
    i64_i32: key_probe.KeyProbe(i64, i32),
    i64_i64: key_probe.KeyProbe(i64, i64),
    str_str: key_probe.KeyProbe([]const u8, []const u8),
};

/// What the fold leaves for the finisher, and all that is live when the answer's rows are drawn.
const Folded = struct {
    /// One a worker, or one a fixed block when `merge != null`.
    tables: []agg.GroupTable = &.{},
    /// Ordered merged partitions (`BlockMerge.parts`); empty when unordered or single-block.
    parts: []agg.GroupTable = &.{},
    merge: ?BlockMerge = null,
    threads: usize = 1,
    /// Without GROUP BY, instead of `tables`: the states of all calls for one worker (or one job when ordered), then the next.
    states: []agg.Accumulator = &.{},
    /// Direct row-returning joins (`plan.Mode.rows`), one collector a worker.
    rows: []row_out.Collector = &.{},
    winners: agg.WinnerCharge,
    /// Each worker's share of `winners`.
    charges: []agg.WinnerCharge = &.{},

    fn resultTables(f: *const Folded) []agg.GroupTable {
        return if (f.parts.len != 0) f.parts else f.tables;
    }

    fn init(
        f: *Folded,
        gpa: std.mem.Allocator,
        a: std.mem.Allocator,
        q: *const BoundQuery,
        mode: plan_mod.Mode,
        workers: usize,
        blocks: usize,
        jobs_len: usize,
        ordered: bool,
    ) !void {
        f.threads = workers;
        f.charges = try f.winners.initWorkers(a, workers);
        if (mode == .rows) {
            const rows = try a.alloc(row_out.Collector, workers);
            @memset(rows, .{});
            f.rows = rows;
            return;
        }
        if (q.keys) |keys| {
            if (ordered and blocks > 1) {
                const tables = try a.alloc(agg.GroupTable, blocks);
                const parts = try a.alloc(agg.GroupTable, BlockMerge.partsFor(workers, f.winners.ledger.?.limit));
                for ([_][]agg.GroupTable{ tables, parts }) |set| for (set) |*t| {
                    t.* = .init(gpa, 0);
                    t.shared = f.winners.ledger;
                    t.fixed_stride = agg.fixedGroupStride(keys) orelse 0;
                };
                f.tables = tables;
                f.parts = parts;
                f.merge = try BlockMerge.init(a, gpa, tables, parts, q.calls, workers, f.winners.ledger);
                return;
            }
            const tables = try a.alloc(agg.GroupTable, workers);
            for (tables) |*t| {
                t.* = .init(gpa, 0);
                t.shared = f.winners.ledger;
                t.fixed_stride = agg.fixedGroupStride(keys) orelse 0;
                if (!ordered) t.compact.configure(q.calls);
            }
            f.tables = tables;
            return;
        }
        const state_sets = if (ordered) @max(1, jobs_len) else workers;
        f.states = try a.alloc(agg.Accumulator, state_sets * q.calls.len);
        for (f.states, 0..) |*state, i| state.* = .init(q.calls[i % q.calls.len]);
    }

    fn deinitTables(tables: []agg.GroupTable) void {
        if (tables.len > 1) {
            const Task = struct {
                tables: []agg.GroupTable,
                cursor: *std.atomic.Value(usize),
                fn run(t: *@This()) void {
                    while (true) {
                        const i = t.cursor.fetchAdd(1, .monotonic);
                        if (i >= t.tables.len) return;
                        t.tables[i].deinit();
                    }
                }
            };
            var cursor: std.atomic.Value(usize) = .init(0);
            var storage: [64]Task = undefined;
            const tasks = storage[0..@min(storage.len, tables.len)];
            for (tasks) |*t| t.* = .{ .tables = tables, .cursor = &cursor };
            if (!spawn.runTree(Task, tasks, .{ .stack_size = 1 << 20 }, Task.run)) Task.run(&tasks[0]);
        } else {
            for (tables) |*t| t.deinit();
        }
    }

    fn deinit(f: *Folded, gpa: std.mem.Allocator) void {
        if (f.merge) |*m| m.deinit();
        owned_merge.freeOwnedAccumulatorStrings(gpa, f.states);
        deinitTables(f.tables);
        deinitTables(f.parts);
        for (f.rows) |*c| c.deinit(gpa, f.winners.ledger.?);
        f.winners.settle(0);
    }
};

/// One worker's run: nothing here outlives a row group but its join indexes.
const Exec = struct {
    /// The plan's joins in the order they run.
    steps: []const Step,
    q: *const BoundQuery,
    /// Where this worker folds (`Folded`).
    table: *agg.GroupTable,
    states: []agg.Accumulator,
    winner: *agg.WinnerCharge,
    row_sink: ?*row_out.Collector = null,
    rels: []const Rel,
    fact: usize,
    /// By step: its operator.
    ops: []Op,
    /// By step: the tuples one drain makes (a row index for each relation joined so far), the probe half of its
    /// pairs, and the next step's keys at those rows.
    out: [][][]u32,
    probe: [][]u32,
    keys: []std.heap.ArenaAllocator,
    key_cols: [][]Batch.Column,
    /// By outer step: one drain's candidates, a row index for each relation its ON reads, and what evaluating that
    /// ON over them allocates.
    matches: [][][]u32,
    /// By outer step: the probe half of the pairs waiting to go on, its padded rows among them.
    padded: [][]u32,
    on_arenas: []std.heap.ArenaAllocator,
    /// Joined rows waiting to fold: a row index for each relation.
    tuples: [][]u32,
    len: usize = 0,
    /// Whether every build's keys are unique, so a job's joined rows are the fact's own in place (`joinAligned`).
    aligned: bool = false,
    /// A batch's rows as the fold reads them (`JoinedBatch.rows`): `tuples` from pairs; aligned, `rows`, by
    /// relation a window's row of each build something reads.
    named: []?[]const u32,
    rows: [][]u32,
    /// Aligned: a window's rows in order, for a fact column that is made and not borrowed.
    iota: []const u32 = &.{},
    /// The joined row's columns the keys and calls read; `lookup` is the identity over them.
    reads: []const bool,
    filter: ?filter_ast.Filter,
    filter_reads: []const bool,
    lookup: []?usize,
    /// `Run.foldByCode`: the key it groups by, until it has to give the way up; this worker's group of each of the
    /// key's values and, last, of NULL; and what charges that map, which the query can answer without.
    group_code: ?GroupCode = null,
    group_of: []u32 = &.{},
    optional: core_memory.Charged,
    fold_arena: std.heap.ArenaAllocator,
    /// The fact row group being probed: its arm, decoded columns and key batch.
    arm: ?*const ArmScan = null,
    decoded: []const Batch.Column = &.{},
    batch: Batch = .{ .cols = &.{}, .num_rows = 0 },
    /// The job being probed and its joined rows folded so far: the order groups first appear.
    job: u64 = 0,
    folded: u64 = 0,
};

/// What a finished answer still borrows: the plan, its bound calls and column types.
const Keep = struct {
    charged: core_memory.Charged,
    arena: std.heap.ArenaAllocator,
    charge: usize,
};

/// A plan-route answer, finished by the shipping result program. Its ledger must outlive it.
pub const Result = struct {
    keep: *Keep,
    answer: folded_answer.Answer,
    stats: Stats,

    pub fn deinit(res: *Result) void {
        const keep = res.keep;
        const gpa = keep.charged.child;
        const ledger = keep.charged.budget;
        res.answer.deinit(gpa, ledger);
        keep.arena.deinit();
        ledger.release(keep.charge);
        gpa.destroy(keep);
        res.* = undefined;
    }

    /// One JSON object a row, as the CLI prints an aggregate answer.
    pub fn writeJsonl(res: *const Result, out: *std.Io.Writer) !void {
        const gpa = res.keep.charged.child;
        const r = &res.answer.result;
        const kinds = try engine_text.answerTextKinds(gpa, r.output, r.state, true, null);
        defer gpa.free(kinds);
        const types = try engine_text.answerTypes(gpa, r.output, r.state);
        defer gpa.free(types);
        try engine_text.writeAggregateText(out, r.output, kinds, types, r.output.rowCount(), .jsonl);
    }
};

/// Runs `sql` through `bind.bindPlan` and returns its finished rows. `error.RebuildDeclined` leaves the reason in
/// `decline`: the query is outside this route and was not run.
pub fn runPlan(gpa: std.mem.Allocator, ledger: *core_memory.SharedBudget, sql: []const u8, decline: *?Decline) !Result {
    return runPlanWith(gpa, ledger, sql, decline, .{});
}

pub fn runPlanWith(
    gpa: std.mem.Allocator,
    ledger: *core_memory.SharedBudget,
    sql: []const u8,
    decline: *?Decline,
    options: Options,
) !Result {
    decline.* = null;
    const charge = ledger.drawExact(@sizeOf(Keep)) orelse return error.ExceededMemoryBudget;
    errdefer ledger.release(charge);
    const keep = try gpa.create(Keep);
    errdefer gpa.destroy(keep);
    keep.* = .{ .charged = .{ .child = gpa, .budget = ledger }, .arena = undefined, .charge = charge };
    keep.arena = .init(keep.charged.allocator());
    errdefer keep.arena.deinit();
    var r: Run = .{
        .gpa = gpa,
        .ledger = ledger,
        .charged = .{ .child = gpa, .budget = ledger },
        .decline = decline,
        .options = options,
    };
    const answer = r.goPlan(keep, sql) catch |err| return mapRunError(&r, keep, decline, err);
    return .{ .keep = keep, .answer = answer, .stats = r.stats };
}

fn mapRunError(r: *const Run, keep: ?*const Keep, decline: *?Decline, err: anyerror) anyerror {
    const refused = r.charged.refused.load(.monotonic) or if (keep) |k| k.charged.refused.load(.monotonic) else false;
    if (refused and (err == error.RebuildDeclined or err == error.OutOfMemory)) {
        decline.* = null;
        return error.ExceededMemoryBudget;
    }
    // As the shipping join's `failure()` (`sql_join_run.zig`): a build that doesn't fit is no table of the
    // query's to name, so a join index the ledger refused is the query's refusal like any other.
    return if (err == error.JoinBuildExceedsBudget) error.ExceededMemoryBudget else err;
}

/// Execute an already bound plan against `files` under `ledger`.
pub fn execBoundPlan(gpa: std.mem.Allocator, ledger: *core_memory.SharedBudget, a: std.mem.Allocator, p: *const plan_mod.Plan, files: *const sources.Sources, cache: ?*const stage_mod.Cache, decline: *?Decline, options: Options, as_rows: bool) !folded_answer.Answer {
    decline.* = null;
    var r: Run = .{ .gpa = gpa, .ledger = ledger, .charged = .{ .child = gpa, .budget = ledger }, .decline = decline, .options = options };
    return r.execPlan(a, p, files, cache, as_rows) catch |err| return mapRunError(&r, null, decline, err);
}

pub const Options = struct {
    /// The most workers the fact's row groups are folded on. The rows are the same at any count.
    threads: usize = 1,
    /// Tests only, and no field at all in a release build: `.reverse` deals the jobs out in fixed stripes with the
    /// earliest to the last worker, so a merge in worker order would show.
    claim: Claim = if (builtin.is_test) .forward else {},

    /// Tests only: `.mmap` or `.pread` settles how every file is read whatever the page cache holds, so both ways are
    /// run on files that are always warm.
    read: Read = if (builtin.is_test) .auto else {},

    pub const Claim = if (builtin.is_test) enum { forward, reverse } else void;
    pub const Read = if (builtin.is_test) local_reader.Policy.Profile else void;
};
