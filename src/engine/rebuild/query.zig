//! The rebuild's first vertical slice: SQL text -> typed plan -> Parquet row groups -> `KeyProbe` -> grouped rows.
//!
//!   bind.zig     the parser's tree into names (relations, arms, keys, items); declines by reason
//!   bindSide     each name gets its leaf and SQL type from the footers, once; arms must agree
//!   probeSide    the documented order rule on exact filtered row counts
//!   exec         existing decode and filter evaluation feed `key_probe.KeyProbe`; pairs fold into first-seen groups
//!
//! Private SQL entry. The query retains one local snapshot per file identity, and the answer owns its grouped state.
//! The only place a key is evaluated is `bound_key.Reader`, inside `KeyProbe`.

const std = @import("std");
const linux = @import("builtin").os.tag == .linux;
const binder = @import("bind.zig");
const plan_mod = @import("plan.zig");
const sources = @import("sources.zig");
const File = sources.File;
const local_reader = @import("../../io/local_reader.zig");
const agg = @import("../../core/expr/agg.zig");
const grouped = @import("../../core/consumer/scan.zig");
const key_decode = @import("../../core/scan/key_decode.zig");
const lane_load = @import("../lane_load.zig");
const schema = @import("../../core/schema.zig");
const metadata = @import("../../core/parquet/metadata.zig");
const column_mod = @import("../../core/parquet/column.zig");
const agg_column = @import("../../core/consumer/agg_column.zig");
const agg_coded = @import("../../core/expr/agg_coded.zig");
const filter_ast = @import("../../core/filter/ast.zig");
const filter_parser = @import("../../core/filter/parser.zig");
const filter_eval = @import("../../core/filter/eval.zig");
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
const orderSensitive = @import("../../core/scan/plan.zig").orderSensitive;
const BoundQuery = @import("../../core/scan/execute.zig").BoundQueryPhase;
const folded_answer = @import("../folded_answer.zig");
const mem_stage = @import("../mem_stage.zig");
const engine_aggregate = @import("../aggregate.zig");
const engine_text = @import("../text.zig");
const Batch = filter_eval.Batch;

pub const Decline = binder.Decline;
pub const Side = binder.Side;

pub const Stats = struct {
    /// The relation that was streamed; its row order is the output's.
    probe: Side = .left,
    /// Each side's filtered row count, which chose `probe`.
    rows: [2]u64 = .{ 0, 0 },
    /// From `KeyProbe`: probe rows its WHERE kept, those that reached the hash probe, and the pairs matched.
    kept: u64 = 0,
    probed: u64 = 0,
    pairs: u64 = 0,
    /// One open and one footer per file identity, however many paths and bindings name it.
    file_opens: usize = 0,
    footer_reads: usize = 0,
    /// The plan route: SQL parses, and passes that only counted the fact's filtered rows to settle the join order.
    parses: usize = 0,
    count_passes: usize = 0,
};

/// The owner of the completed table and select list. Its ledger must outlive it. Publication is a caller decision.
pub const Answer = struct {
    gpa: std.mem.Allocator,
    groups: agg.GroupTable,
    items: []const std.meta.Tag(binder.Item),
    stats: Stats,
    charge: usize,

    /// A group key that is not the layout this answer wrote is reported, never assumed away.
    pub const JsonError = error{ BadGroupKey, OutOfMemory };

    pub fn deinit(a: *Answer) void {
        a.gpa.free(a.items);
        a.groups.shared.?.release(a.charge);
        a.groups.deinit();
        a.* = undefined;
    }

    /// Publish once, in first-seen and select-list order. Writer failure is terminal for this publication.
    pub fn writeJson(a: *const Answer, out: *std.Io.Writer) (std.Io.Writer.Error || JsonError)!void {
        try out.writeByte('[');
        for (0..a.groups.groupCount()) |g| {
            // Before the group's bracket: a key that cannot be read leaves no half-written row.
            const key = try key_decode.deserializeKeyColumn(a.gpa, a.groups.keyAt(g), 0, &.{.i64});
            try out.writeAll(if (g == 0) "[" else ", [");
            for (a.items, 0..) |item, i| {
                if (i != 0) try out.writeAll(", ");
                const value: ?i128 = switch (item) {
                    .group => if (key == .i) key.i else null,
                    .sum => a.groups.compact.integer(g, 1),
                    .count_star => a.groups.compact.integer(g, 0),
                };
                if (value) |v| try out.print("{d}", .{v}) else try out.writeAll("null");
            }
            try out.writeByte(']');
        }
        try out.writeByte(']');
    }

    pub fn json(a: *const Answer, gpa: std.mem.Allocator) JsonError![]u8 {
        var out: std.Io.Writer.Allocating = .init(gpa);
        defer out.deinit();
        a.writeJson(&out.writer) catch |err| return switch (err) {
            error.WriteFailed => error.OutOfMemory,
            else => |e| e,
        };
        return out.toOwnedSlice();
    }
};

/// One declared pass over a replayable local snapshot, through the shipping row-group gate.
const Pass = struct {
    arena: std.heap.ArenaAllocator,
    reader: *local_reader.Reader,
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
    ) !void {
        p.arena = .init(a);
        errdefer p.arena.deinit();
        const scratch = p.arena.allocator();
        const mapped = file.mapped;
        try mapped.intact(file.path);
        p.mapped = mapped.bytes;
        const ranges = try scratch.alloc(?[]local_reader.Range, file.meta.row_groups.items.len);
        var largest: usize = 0;
        const page = local_reader.pageLen();
        for (ranges, file.meta.row_groups.items) |*out, rg| {
            var rg_bytes: usize = 0;
            const rs = try scratch.alloc(local_reader.Range, leaves.len);
            for (rs, leaves) |*range, leaf| {
                if (leaf >= rg.columns.items.len) return error.BadColumn;
                const cm = rg.columns.items[leaf].meta_data orelse return error.BadColumn;
                const chunk = try lane_load.chunkOf(mapped.bytes, cm);
                const start = @intFromPtr(chunk.ptr) - @intFromPtr(mapped.bytes.ptr);
                range.* = .{ .start = start, .end = start + chunk.len };
                const lo = std.mem.alignBackward(u64, range.start, page);
                const hi = std.mem.alignForward(u64, range.end, page);
                rg_bytes +|= @intCast(hi - lo);
            }
            out.* = rs;
            largest = @max(largest, rg_bytes);
        }
        // One budget rule on every platform: a pass holds one row group's chunks at a time, so it draws the largest
        // such window, page-rounded, before any read. The shipping reader would admit one oversized row group to
        // guarantee progress; this private route refuses instead. Where the pass decodes from the mapping the same
        // draw stands for the pages it touches, so the same SQL answers or refuses at the same limit everywhere.
        p.ledger = ledger;
        p.read_charge = ledger.drawExact(largest) orelse return error.ExceededMemoryBudget;
        errdefer ledger.release(p.read_charge);
        // The shipping scan maps local inputs on platforms without the Linux row-group reader.
        if (comptime !linux) return;
        // Only one row group is resident at a time. Counting and probing each have their own gates.
        p.reader = try .create(scratch, .{ .threads = 1, .window = 0 });
        errdefer p.reader.destroy();
        p.file = try p.reader.borrowFile(mapped.fd.?, mapped.bytes.len);
        p.file.name = file.path;
        try p.reader.planFile(p.file, ranges, 0);
        try p.reader.start();
    }

    fn bytes(p: *const Pass) []const u8 {
        return if (comptime linux) p.file.bytes() else p.mapped;
    }

    fn wait(p: *Pass, rg: usize) !void {
        if (comptime linux) {
            const gate = p.file.gate();
            try gate.wait(gate.ctx, rg);
        }
    }

    fn done(p: *Pass, rg: usize) void {
        if (comptime linux) {
            const gate = p.file.gate();
            gate.done(gate.ctx, rg, 1);
        }
    }

    fn deinit(p: *Pass) void {
        if (comptime linux) p.reader.destroy();
        p.ledger.release(p.read_charge);
        p.arena.deinit();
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
        return switch (bound_key.storedBits(t).?) {
            32 => .i32,
            64 => .i64,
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
    fn bindSide(r: *Run, a: std.mem.Allocator, q: *const binder.Query, side: Side, files: *sources.Sources) !SidePlan {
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
            const file = files.file(try files.identity(written.path));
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
        file: *const File,
        filter: ?filter_ast.Filter,
        rg_idx: usize,
        leaves: []const usize,
        lookup: []const ?usize,
        pass: *Pass,
    ) !Decoded {
        try pass.wait(rg_idx);
        const rg = &file.meta.row_groups.items[rg_idx];
        const n: usize = @intCast(rg.num_rows);
        const cols = try a.alloc(Batch.Column, leaves.len);
        var scratch = column_mod.DecodeScratch.init(a);
        for (cols, leaves) |*col, leaf| {
            if (leaf >= rg.columns.items.len) return error.BadColumn;
            const cm = rg.columns.items[leaf].meta_data orelse return error.BadColumn;
            const chunk = try lane_load.chunkOf(pass.bytes(), cm);
            const opts = column_mod.chunkOptions(.{}, &file.meta, cm);
            col.* = try agg_column.decodeAggColumn(a, chunk, cm, &file.meta, null, opts, &scratch);
        }
        var out: Decoded = .{ .batch = .{ .cols = cols, .num_rows = n }, .selected = null };
        if (filter) |f| {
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
        for (side.arms) |*arm| {
            if (arm.filter == null) {
                for (arm.file.meta.row_groups.items) |rg| total += @intCast(rg.num_rows);
                continue;
            }
            var pass: Pass = undefined;
            try pass.init(r.charged.allocator(), r.ledger, arm.file, arm.filter_leaves);
            defer pass.deinit();
            for (0..arm.file.meta.row_groups.items.len) |rg_idx| {
                _ = arena.reset(.free_all);
                const a = arena.allocator();
                const got = try decode(a, arm.file, arm.filter, rg_idx, arm.filter_leaves, arm.filter_lookup, &pass);
                total += got.selected.?.count();
                pass.done(rg_idx);
            }
        }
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
            if (!flat(col, .of(side.types[@backingInt(slot)].?))) return r.no(.column_shape);
            cols[place] = col;
        }
        return .{ .cols = cols, .num_rows = got.batch.num_rows };
    }

    /// Whether `col` is one decoded integer a row, of the width a key reader of `want` takes.
    fn flat(col: Batch.Column, want: Width) bool {
        return switch (col) {
            .i32 => |c| want == .i32 and c.max_rep == 0 and c.hist == null and c.levels_only_rows == null,
            .i64 => |c| want == .i64 and c.max_rep == 0 and c.hist == null and c.levels_only_rows == null,
            else => false,
        };
    }

    const int_ref: ast.Expr = .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } };
    const calls = [_]agg.AggCall{
        .{ .func = .count, .arg = null, .where = null, .alias = "", .result = .i64 },
        .{ .func = .sum, .arg = int_ref, .where = null, .alias = "", .result = .i64 },
    };

    /// A column at matched pair positions. Every shared gather takes a selection, each row once and ascending; pairs
    /// repeat rows, and the build side's are in probe order.
    const PairColumn = struct {
        values: [256]i64 = undefined,
        defs: [256]u32 = undefined,

        fn gather(buf: *PairColumn, col: Batch.Column, rows: []const u32) Batch.Column {
            switch (col) {
                inline .i32, .i64 => |c| for (rows, 0..) |row, i| {
                    const present = if (c.def_levels) |dl| dl[row] >= c.max_def else true;
                    buf.defs[i] = @intFromBool(present);
                    buf.values[i] = if (!present) 0 else if (c.codesOnly()) c.dict[c.codes.?[row]] else c.values[row];
                },
                else => unreachable,
            }
            return .{ .i64 = .{
                .values = buf.values[0..rows.len],
                .def_levels = buf.defs[0..rows.len],
                .max_def = 1,
                .has_nulls = true,
            } };
        }
    };

    /// The build relation as the one flat batch the join's index takes: every arm's kept rows, in arm, row-group and
    /// row order, so a build row's position here is its ordinal in the filtered relation. A single unfiltered row
    /// group is handed over as decoded; anything else is compacted into `a`, one row group resident at a time.
    fn buildBatch(r: *Run, a: std.mem.Allocator, side: *const SidePlan) !Batch {
        var parts: std.ArrayList(Batch) = .empty;
        var rg_arena = std.heap.ArenaAllocator.init(r.charged.allocator());
        defer rg_arena.deinit();
        var total: usize = 0;
        for (side.arms) |*arm| {
            const n_rgs = arm.file.meta.row_groups.items.len;
            const whole = side.arms.len == 1 and n_rgs == 1 and arm.filter == null;
            var pass: Pass = undefined;
            try pass.init(r.charged.allocator(), r.ledger, arm.file, arm.leaves);
            defer pass.deinit();
            for (0..n_rgs) |rg_idx| {
                _ = rg_arena.reset(.free_all);
                // The integer decoder owns its values and definition levels in the arena it is given.
                const into = if (whole) a else rg_arena.allocator();
                const got = try decode(into, arm.file, arm.filter, rg_idx, arm.leaves, arm.lookup, &pass);
                pass.done(rg_idx);
                const batch = try r.relationBatch(into, side, arm, &got);
                if (whole) return batch;
                var all: selection.SelectionVector = undefined;
                const kept: *const selection.SelectionVector = if (got.selected) |*s| s else blk: {
                    all = try selection.SelectionVector.init(rg_arena.allocator(), batch.num_rows);
                    break :blk &all;
                };
                const n = kept.count();
                if (n == 0) continue;
                const cols = try a.alloc(Batch.Column, batch.cols.len);
                for (cols, batch.cols) |*out, col| out.* = try agg_coded.gatherSelected(a, col, kept, n);
                try parts.append(a, .{ .cols = cols, .num_rows = n });
                total += n;
            }
        }
        if (parts.items.len == 1) return parts.items[0];
        var n_slots: usize = 0;
        for (side.place) |p| n_slots += @intFromBool(p != null);
        const cols = try a.alloc(Batch.Column, n_slots);
        for (slots) |slot| {
            const place = side.place[@backingInt(slot)] orelse continue;
            switch (Width.of(side.types[@backingInt(slot)].?)) {
                inline else => |w| {
                    const values = try a.alloc(w.Int(), total);
                    const defs = try a.alloc(u32, total);
                    var at: usize = 0;
                    for (parts.items) |part| {
                        const c = @field(part.cols[place], @tagName(w));
                        @memcpy(values[at..][0..part.num_rows], c.values[0..part.num_rows]);
                        // Arms may come with different definition depths: present or not is all a flat column says.
                        for (defs[at..][0..part.num_rows], 0..) |*d, i| {
                            d.* = @intFromBool(if (c.def_levels) |dl| dl[i] >= c.max_def else true);
                        }
                        at += part.num_rows;
                    }
                    cols[place] = @unionInit(Batch.Column, @tagName(w), .{
                        .values = values,
                        .def_levels = defs,
                        .max_def = 1,
                        .has_nulls = true,
                    });
                },
            }
        }
        return .{ .cols = cols, .num_rows = total };
    }

    /// Where a select item's value is read: which side's batch, which column of it.
    const Source = struct { side: Side, col: u32 };

    fn go(r: *Run, sql: []const u8) !Answer {
        const charged = r.charged.allocator();
        var plan_arena = std.heap.ArenaAllocator.init(charged);
        defer plan_arena.deinit();
        const a = plan_arena.allocator();
        const q = try binder.bind(a, sql, r.decline);
        // One SUM in the whole select list: the fold has one slot for it.
        var sums: usize = 0;
        for (q.items) |item| sums += @intFromBool(item == .sum);
        if (sums > 1) return r.no(.select_item);

        // File identities and footers belong to the query; each pass borrows its descriptor.
        var files: sources.Sources = .{ .arena = a };
        defer files.deinit();
        const sides: [2]SidePlan = .{ try r.bindSide(a, &q, .left, &files), try r.bindSide(a, &q, .right, &files) };

        // docs/output-format.md, "Join order": the larger filtered table is the probe, the earlier in FROM on a tie.
        r.stats.rows = .{ try r.filteredRows(&sides[0]), try r.filteredRows(&sides[1]) };
        const probe_side: Side = if (r.stats.rows[1] > r.stats.rows[0]) .right else .left;
        r.stats.probe = probe_side;
        const build = &sides[1 - @backingInt(probe_side)];

        var groups: agg.GroupTable = .init(r.gpa, 0);
        errdefer groups.deinit();
        groups.shared = r.ledger;
        const key_expr: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
        groups.fixed_stride = agg.fixedGroupStride(&.{key_expr}).?;
        groups.compact.configure(calls[0 .. 1 + sums]);
        switch (sides[@backingInt(probe_side)].width()) {
            inline else => |pw| switch (build.width()) {
                inline else => |bw| try r.exec(pw.Int(), bw.Int(), &q, &sides, probe_side, &groups),
            },
        }

        try files.intact();
        r.stats.file_opens = files.file_opens;
        r.stats.footer_reads = files.footer_reads;
        const charge = r.ledger.drawExact(q.items.len * @sizeOf(std.meta.Tag(binder.Item))) orelse
            return error.ExceededMemoryBudget;
        errdefer r.ledger.release(charge);
        const items = try r.gpa.alloc(std.meta.Tag(binder.Item), q.items.len);
        for (items, q.items) |*tag, item| tag.* = item;
        return .{ .gpa = r.gpa, .groups = groups, .items = items, .stats = r.stats, .charge = charge };
    }

    fn exec(
        r: *Run,
        comptime P: type,
        comptime B: type,
        q: *const binder.Query,
        sides: *const [2]SidePlan,
        probe_side: Side,
        groups: *agg.GroupTable,
    ) !void {
        const probe = &sides[@backingInt(probe_side)];
        const build = &sides[1 - @backingInt(probe_side)];
        const charged = r.charged.allocator();

        var build_arena = std.heap.ArenaAllocator.init(charged);
        defer build_arena.deinit();
        const build_batch = try r.buildBatch(build_arena.allocator(), build);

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
        var fold_arena: std.heap.ArenaAllocator = .init(charged);
        defer fold_arena.deinit();
        for (probe.arms) |*arm| {
            var pass: Pass = undefined;
            try pass.init(charged, r.ledger, arm.file, arm.leaves);
            defer pass.deinit();
            for (0..arm.file.meta.row_groups.items.len) |rg_idx| {
                _ = arena.reset(.free_all);
                const a = arena.allocator();
                const got = try decode(a, arm.file, arm.filter, rg_idx, arm.leaves, arm.lookup, &pass);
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
                    if (pairs.len == 0) continue;
                    var group_buf: PairColumn = .{};
                    var sum_buf: PairColumn = .{};
                    const key = if (group_from.side == probe_side)
                        group_buf.gather(batch.cols[group_from.col], probe_rows[0..pairs.len])
                    else
                        group_buf.gather(build_batch.cols[group_from.col], build_rows_at[0..pairs.len]);
                    var cols: [2]Batch.Column = undefined;
                    cols[0] = key;
                    if (sum_from) |s| cols[1] = if (s.side == probe_side)
                        sum_buf.gather(batch.cols[s.col], probe_rows[0..pairs.len])
                    else
                        sum_buf.gather(build_batch.cols[s.col], build_rows_at[0..pairs.len]);
                    const n_cols: usize = if (sum_from != null) 2 else 1;
                    const joined: Batch = .{ .cols = cols[0..n_cols], .num_rows = pairs.len };
                    var resolver: agg.GroupKeyResolver = .init(joined.cols[0..1]);
                    _ = fold_arena.reset(.retain_capacity);
                    const scratch = fold_arena.allocator();
                    defer resolver.deinit(scratch);
                    var mask: [4]u64 = undefined;
                    var sel = selection.SelectionVector.borrowed(mask[0 .. (pairs.len + 63) / 64], pairs.len);
                    var ids: [256]u32 = undefined;
                    try grouped.foldGroupedBatch(
                        scratch,
                        r.gpa,
                        &resolver,
                        groups,
                        calls[0..n_cols],
                        joined.cols[0..1],
                        &joined,
                        &.{ 0, 1 },
                        &sel,
                        ids[0..pairs.len],
                        r.stats.pairs,
                        .{},
                        false,
                    );
                    r.stats.pairs += pairs.len;
                }
                pass.done(rg_idx);
            }
        }
        r.stats.kept = op.stats.kept;
        r.stats.probed = op.stats.probed;
    }

    // The plan route: `bind.bindPlan`'s typed plan, a fact streamed through its dimensions, the shipping finisher.

    /// The lane a relation's type holds in the joined row, as the shipping join's rows hold it.
    fn laneOf(r: *Run, ty: plan_mod.Type) !lane_load.LaneTag {
        return switch (ty) {
            .int => |t| switch (bound_key.storedBits(t) orelse return r.no(.column_type)) {
                32 => .i32,
                else => .i64,
            },
            .decimal => .i128,
            .text => .string,
            .double => r.no(.column_type),
        };
    }

    /// Rows `rows` of `src` as a flat column of the relation's type `ty`, in `a`. A narrower integer widens and a
    /// DECIMAL of a smaller scale is multiplied up by `mul`; nothing narrows. `own` copies text out of `src`'s memory.
    fn lane(
        r: *Run,
        a: std.mem.Allocator,
        src: Batch.Column,
        ty: plan_mod.Type,
        mul: i128,
        rows: []const u32,
        own: bool,
    ) !Batch.Column {
        const info = src.nullInfo();
        if (info.max_rep != 0) return r.no(.column_shape);
        const defs = try a.alloc(u32, rows.len);
        var nulls = false;
        for (rows, defs) |row, *d| {
            d.* = @intFromBool(if (info.def_levels) |dl| dl[row] >= info.max_def else true);
            nulls = nulls or d.* == 0;
        }
        // A decoded DECIMAL carries its exact integers beside an approximate view: only those are read.
        const exact = if (ty == .decimal) expr_eval.exactColumn(src) catch src else src;
        switch (try r.laneOf(ty)) {
            inline .i32, .i64, .i128, .string => |tag| {
                const T = lane_load.LaneType(tag);
                const out = try a.alloc(T, rows.len);
                switch (exact) {
                    inline else => |c| {
                        const S = @TypeOf(c.dict[0]);
                        if (comptime S == T or (S == i32 and T != []const u8) or (S == i64 and T == i128)) {
                            if (c.hist != null or c.levels_only_rows != null) return r.no(.column_shape);
                            for (rows, defs, out) |row, d, *o| {
                                if (d == 0) {
                                    o.* = if (T == []const u8) "" else 0;
                                    continue;
                                }
                                const v = if (c.codesOnly()) c.dict[c.codes.?[row]] else c.values[row];
                                o.* = if (T == []const u8)
                                    (if (own) try a.dupe(u8, v) else v)
                                else if (T == i128)
                                    try std.math.mul(i128, v, mul)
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
            else => unreachable,
        }
    }

    /// `n` rows of an arm's constant, as a column of the relation's type.
    fn constant(r: *Run, a: std.mem.Allocator, c: plan_mod.Const, ty: plan_mod.Type, n: usize) !Batch.Column {
        const defs: ?[]u32 = if (c == .null) try a.alloc(u32, n) else null;
        if (defs) |d| @memset(d, 0);
        switch (try r.laneOf(ty)) {
            inline .i32, .i64, .i128, .string => |tag| {
                const T = lane_load.LaneType(tag);
                const out = try a.alloc(T, n);
                const v: T = if (T == []const u8) switch (c) {
                    .text => |t| t,
                    .null => "",
                    else => return r.no(.column_type),
                } else blk: {
                    const from: u8 = if (c == .decimal) c.decimal.spec.scale else 0;
                    const to: u8 = if (ty == .decimal) ty.decimal.scale else 0;
                    if (from > to) return r.no(.column_type);
                    const unscaled: i128 = switch (c) {
                        .int => |i| i,
                        .decimal => |d| d.unscaled,
                        .null => 0,
                        .text => return r.no(.column_type),
                    };
                    const at_scale = try std.math.mul(i128, unscaled, ast.pow10(to - from));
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
            else => unreachable,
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
        return r.lane(a, decoded[arm.lookup[leaf].?], ty, arm.mul[pos], rows, own);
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

    /// The decimal digits a signed SQL integer type can hold, or null for one this route does not read.
    fn intDigits(t: ast.IntType) ?u8 {
        return switch (t) {
            .i8 => 3,
            .i16 => 5,
            .i32 => 10,
            .i64 => 19,
            else => null,
        };
    }

    /// Whether every value of the stored column `elem` is a value of `ty`: an integer of no more digits, a DECIMAL
    /// of no smaller scale with room for the digits before the point, text for text.
    fn widens(elem: schema.SchemaElement, ty: plan_mod.Type) bool {
        const dec = decimal_mod.kindFromSchema(&elem);
        const digits: ?u8 = if (dec != null) null else if (ast.IntType.ofElement(elem)) |t| intDigits(t) else null;
        switch (ty) {
            .int => |t| return digits != null and digits.? <= (intDigits(t) orelse return false),
            .decimal => |d| {
                if (d.scale > d.precision) return false;
                const whole: i32 = d.precision - d.scale;
                if (dec) |k| return k.scale >= 0 and k.scale <= d.scale and k.precision - k.scale <= whole;
                return digits != null and digits.? <= whole;
            },
            .text => return dec == null and elem.type == .BYTE_ARRAY,
            .double => return false,
        }
    }

    /// What each arm of a relation decodes for the positions in `need`, and each arm's filter columns.
    fn bindRel(
        r: *Run,
        a: std.mem.Allocator,
        of: *const plan_mod.Relation,
        row: usize,
        need: []bool,
        files: *const sources.Sources,
    ) !Rel {
        const arms = try a.alloc(ArmScan, of.arms.len);
        for (arms, of.arms) |*arm, *written| {
            const file = files.file(written.source);
            var leaves: std.ArrayList(usize) = .empty;
            const mul = try a.alloc(i128, need.len);
            @memset(mul, 1);
            for (written.values, of.types, need, mul) |value, ty, wanted, *m| {
                if (!wanted) continue;
                _ = try r.laneOf(ty);
                const leaf: usize = switch (value) {
                    .leaf => |l| l,
                    .cast => |c| c.leaf,
                    .constant => continue,
                };
                // Whatever binding wrote (a bare leaf, a CAST), the stored column must widen into the relation's type:
                // `lane` and the key readers convert no value that could fail to fit, so none is ever skipped.
                const elem = metadata.leafSchemaElement(&file.meta, leaf) orelse return r.no(.column_type);
                if (!widens(elem, ty)) return r.no(.column_type);
                if (ty == .decimal) {
                    const from: i32 = if (decimal_mod.kindFromSchema(&elem)) |k| k.scale else 0;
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
            };
        }
        return .{ .of = of, .row = row, .need = need, .arms = arms };
    }

    /// A dimension as the one flat batch a join's index takes: every arm's kept rows, in arm, row-group and row
    /// order, compacted into `a` in the joined row's lanes, one row group resident at a time.
    fn buildDim(r: *Run, a: std.mem.Allocator, rel: *Rel) !void {
        var parts: std.ArrayList(Batch) = .empty;
        var rg_arena = std.heap.ArenaAllocator.init(r.charged.allocator());
        defer rg_arena.deinit();
        var total: usize = 0;
        for (rel.arms) |*arm| {
            if (arm.of.empty) continue;
            var pass: Pass = undefined;
            try pass.init(r.charged.allocator(), r.ledger, arm.file, arm.leaves);
            defer pass.deinit();
            for (0..arm.file.meta.row_groups.items.len) |rg_idx| {
                _ = rg_arena.reset(.free_all);
                const ra = rg_arena.allocator();
                const got = try decode(ra, arm.file, arm.of.filter, rg_idx, arm.leaves, arm.lookup, &pass);
                const rows = try keptRows(ra, &got);
                if (rows.len != 0) {
                    const cols = try a.alloc(Batch.Column, rel.need.len);
                    for (cols, rel.need, 0..) |*col, wanted, pos| {
                        col.* = if (wanted) try r.column(a, rel, arm, got.batch.cols, pos, rows, true) else unread;
                    }
                    try parts.append(a, .{ .cols = cols, .num_rows = rows.len });
                    total += rows.len;
                }
                // Text is copied out before the row group's bytes go.
                pass.done(rg_idx);
            }
        }
        rel.built = if (parts.items.len == 1) parts.items[0] else .{ .cols = &.{}, .num_rows = total };
        if (parts.items.len == 1) return;
        const cols = try a.alloc(Batch.Column, rel.need.len);
        for (cols, rel.need, rel.of.types, 0..) |*col, wanted, ty, pos| {
            col.* = unread;
            if (wanted) switch (try r.laneOf(ty)) {
                inline .i32, .i64, .i128, .string => |tag| {
                    const values = try a.alloc(lane_load.LaneType(tag), total);
                    const defs = try a.alloc(u32, total);
                    var at: usize = 0;
                    for (parts.items) |part| {
                        const c = @field(part.cols[pos], @tagName(tag));
                        @memcpy(values[at..][0..part.num_rows], c.values);
                        const to = defs[at..][0..part.num_rows];
                        if (c.def_levels) |dl| @memcpy(to, dl) else @memset(to, 1);
                        at += part.num_rows;
                    }
                    col.* = @unionInit(Batch.Column, @tagName(tag), .{
                        .values = values,
                        .def_levels = defs,
                        .max_def = 1,
                        .has_nulls = true,
                    });
                },
                else => unreachable,
            };
        }
        rel.built.cols = cols;
    }

    /// docs/output-format.md, "Join order": the largest filtered table is the probe, the earlier in FROM on a tie.
    /// This route streams the fact, so where that order shows the fact must be that table. The footers settle it when
    /// the fact's unfiltered arms alone are large enough; only otherwise is the fact counted through its filters.
    fn factIsLargest(r: *Run, rels: []const Rel, fact: usize) !void {
        var most: u64 = 0;
        for (rels, 0..) |rel, i| if (i != fact) {
            most = @max(most, rel.built.num_rows + @intFromBool(i < fact));
        };
        var rows: u64 = 0;
        var filtered = false;
        for (rels[fact].arms) |arm| {
            if (arm.of.empty) continue;
            if (arm.of.filter != null) filtered = true else for (arm.file.meta.row_groups.items) |rg| {
                rows += @intCast(rg.num_rows);
            }
        }
        if (rows >= most) return;
        if (filtered) {
            r.stats.count_passes += 1;
            var arena = std.heap.ArenaAllocator.init(r.charged.allocator());
            defer arena.deinit();
            for (rels[fact].arms) |*arm| {
                if (arm.of.empty or arm.of.filter == null) continue;
                var pass: Pass = undefined;
                try pass.init(r.charged.allocator(), r.ledger, arm.file, arm.filter_leaves);
                defer pass.deinit();
                for (0..arm.file.meta.row_groups.items.len) |rg_idx| {
                    _ = arena.reset(.free_all);
                    const a = arena.allocator();
                    const f = arm.of.filter;
                    const got = try decode(a, arm.file, f, rg_idx, arm.filter_leaves, arm.filter_lookup, &pass);
                    rows += got.selected.?.count();
                    pass.done(rg_idx);
                }
            }
        }
        if (rows < most) return r.no(.join_shape);
    }

    fn openOp(r: *Run, op: *Op, join: plan_mod.Join, built: *const Batch) !void {
        if (bound_key.storedBits(join.probe.sql) == null or bound_key.storedBits(join.build.sql) == null)
            return r.no(.key_type);
        switch (Width.of(join.probe.sql)) {
            inline else => |pw| switch (Width.of(join.build.sql)) {
                inline else => |bw| {
                    const name = @tagName(pw) ++ "_" ++ @tagName(bw);
                    op.* = @unionInit(Op, name, undefined);
                    const plan: key_probe.Plan = .{
                        .probe = join.probe,
                        .build = join.build,
                        .selective = join.selective,
                    };
                    const src: bound_key.Source = .{ .producer = join.build.producer, .rows = .{ .batch = built } };
                    @field(op.*, name).init(r.gpa, r.ledger, plan, src, 1) catch |err| switch (err) {
                        error.JoinKeyType => return r.no(.key_type),
                        else => |e| return e,
                    };
                },
            },
        }
    }

    /// Join `k` over `src`, the fact's rows that reached it. Each drain's pairs go on to the next join as a batch of
    /// their own, so a tuple keeps probe order, then each build's order in turn. `prev`: join `k - 1`'s tuples.
    fn stage(r: *Run, x: *Exec, k: usize, src: bound_key.Source, prev: ?[]const []u32) anyerror!void {
        switch (x.ops[k]) {
            inline else => |*op| {
                const prepared = try op.begin(src);
                const out = x.out[k];
                var cursor: hash_join.Cursor = .{};
                var done = false;
                while (!done) {
                    var pairs: hash_join.Pairs = .{ .probe = x.probe[k], .build = out[x.dims[k]] };
                    done = try op.drain(&prepared, &cursor, &pairs);
                    const n = pairs.len;
                    if (n == 0) continue;
                    if (prev) |rows| {
                        for (out[x.fact][0..n], pairs.probe[0..n]) |*to, i| to.* = rows[x.fact][i];
                        for (x.dims[0..k]) |dim| {
                            for (out[dim][0..n], pairs.probe[0..n]) |*to, i| to.* = rows[dim][i];
                        }
                    } else @memcpy(out[x.fact][0..n], pairs.probe[0..n]);
                    if (k + 1 == x.ops.len) {
                        try r.emit(x, out, n);
                        continue;
                    }
                    const next = x.joins[k + 1].probe;
                    _ = x.keys[k].reset(.retain_capacity);
                    const ty = x.rels[x.fact].of.types[next.col_idx];
                    const cols = x.key_cols[k];
                    const key = x.batch.cols[next.col_idx];
                    cols[next.col_idx] = try r.lane(x.keys[k].allocator(), key, ty, 1, out[x.fact][0..n], false);
                    const reached: Batch = .{ .cols = cols, .num_rows = n };
                    try r.stage(x, k + 1, .{ .producer = next.producer, .rows = .{ .batch = &reached } }, out);
                }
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
            if (x.len == fold_rows) try r.fold(x);
        }
    }

    /// Folds the joined rows waiting in `x.tuples`: the columns the keys and calls read, gathered in the joined
    /// row's layout, through the shipping grouped or scalar fold.
    fn fold(r: *Run, x: *Exec) !void {
        const n = x.len;
        if (n == 0) return;
        x.len = 0;
        _ = x.fold_arena.reset(.retain_capacity);
        const a = x.fold_arena.allocator();
        const cols = try a.alloc(Batch.Column, x.reads.len);
        @memset(cols, unread);
        for (x.rels, 0..) |*rel, i| for (0..rel.need.len) |pos| {
            if (!x.reads[rel.row + pos]) continue;
            const rows = x.tuples[i][0..n];
            cols[rel.row + pos] = if (i == x.fact)
                try r.column(a, rel, x.arm, x.decoded, pos, rows, false)
            else
                try r.lane(a, rel.built.cols[pos], rel.of.types[pos], 1, rows, false);
        };
        var sel = try selection.SelectionVector.init(a, n);
        defer {
            x.folded += n;
            r.stats.pairs += n;
        }
        if (x.q.keys) |keys| {
            const chunk: grouped.ChunkFold = .{
                .gpa = r.gpa,
                .table = &x.f.table,
                .calls = x.q.calls,
                .keys = keys,
                .lookup = x.lookup,
                .consumed = x.reads,
                .budget = null,
                .context = .{ .winner_charge = x.f.winner },
                .try_coded = true,
            };
            // A row group may join to more rows than it holds: positions rise by joined row within its chunk.
            _ = try chunk.fold(a, cols, n, &sel, (x.chunk << 40) + x.folded);
            return;
        }
        const batch: Batch = .{ .cols = cols, .num_rows = n };
        const states = x.f.states;
        const handled = try a.alloc(bool, states.len);
        @memset(handled, false);
        if (try agg.updateSharedInteger(a, x.q.calls, states, handled, &batch, x.lookup, &sel)) return;
        for (x.q.calls, states) |call, *state| {
            try agg.updateOneWithCharge(a, r.gpa, state, call, &batch, x.lookup, &sel, x.f.winner);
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
        const p = try binder.bindPlan(a, sql, files.interface(), r.decline, &counts);
        r.stats.parses = counts.parses;
        // Binding pushes every WHERE into an arm; nothing here evaluates one over joined rows.
        if (p.aggregate.filter != null) return r.no(.where_scope);
        // A tuple holds one row of every relation: each one but the fact is exactly one join's build (checked below).
        if (p.joins.len == 0 or p.joins.len + 1 != p.relations.len) return r.no(.from);
        const q: BoundQuery = .{
            .calls = try a.dupe(agg.AggCall, p.aggregate.calls),
            .filter = null,
            .keys = p.aggregate.keys,
            .outputs = p.aggregate.outputs,
            .error_keys = p.aggregate.keys,
            .error_outputs = p.aggregate.outputs,
            .sources = try a.alloc(?schema.SchemaElement, p.agg_sources.len),
        };
        for (q.sources, p.agg_sources) |*to, from| {
            to.* = if (from) |elem| try mem_stage.cloneSchemaElem(a, elem, null) else null;
        }
        var f: Folded = .{
            .table = .init(r.gpa, 0),
            .states = try a.alloc(agg.Accumulator, if (q.keys == null) q.calls.len else 0),
            .winners = .{ .ledger = r.ledger },
        };
        defer f.table.deinit();
        defer f.winners.settle(0);
        defer owned_merge.freeOwnedAccumulatorStrings(r.gpa, f.states);
        for (f.states, 0..) |*state, i| state.* = .init(q.calls[i]);
        f.winner = &(try f.winners.initWorkers(a, 1))[0];
        f.table.shared = r.ledger;
        f.table.fixed_stride = agg.fixedGroupStride(q.keys orelse &.{}) orelse 0;
        if (!orderSensitive(q.calls)) f.table.compact.configure(q.calls);

        // Everything the scan, the joins and the fold held is given back before the answer's rows are drawn.
        try r.joinFold(&p, &q, &files, &f);
        try files.intact();
        r.stats.file_opens = files.file_opens;
        r.stats.footer_reads = files.footer_reads;

        f.winner.releaseSlack();
        var scratch = std.heap.ArenaAllocator.init(charged);
        defer scratch.deinit();
        var answer = if (q.keys == null) scalar: {
            f.winners.settle(0);
            break :scalar try folded_answer.ofAccumulators(r.gpa, a, r.ledger, f.states, &q, r.stats.pairs);
        } else try folded_answer.ofTables(
            r.gpa,
            a,
            scratch.allocator(),
            charged,
            r.ledger,
            (&f.table)[0..1],
            &q,
            p.row,
            1,
            r.stats.pairs,
            .{},
        );
        errdefer answer.deinit(r.gpa, r.ledger);
        // From here on as `engine/aggregate.zig` finishes a folded answer: hidden terms, computed columns, HAVING,
        // ORDER BY and LIMIT are the shipping result program's.
        const res = &answer.result;
        const post = p.result_order.post;
        if (p.result_order.hidden.len > 0) res.visible_cols = scan.scan_binding.scanColumns(p.select);
        if (post and res.output.group_rows == null) try engine_aggregate.scalarAsRows(r.gpa, res);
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

    /// Streams the fact through its dimensions and folds the joined rows into `f`. All it allocates is its own and
    /// gone when it returns: the builds, the join indexes, the decoded row groups and the fold's scratch.
    fn joinFold(
        r: *Run,
        p: *const plan_mod.Plan,
        q: *const BoundQuery,
        files: *const sources.Sources,
        f: *Folded,
    ) !void {
        const charged = r.charged.allocator();
        var own = std.heap.ArenaAllocator.init(charged);
        defer own.deinit();
        const a = own.allocator();
        const reads = try agg_plan.consumedColumns(a, q.calls, q.keys, metadata.leafCount(p.row));

        const fact = plan_mod.relIndex(p.fact);
        const rels = try a.alloc(Rel, p.relations.len);
        var row: usize = p.relations[fact].names.len;
        for (rels, p.relations, 0..) |*rel, *of, i| {
            const at = if (i == fact) 0 else row;
            if (i != fact) row += of.names.len;
            const need = try a.dupe(bool, reads[at..][0..of.names.len]);
            for (p.joins) |j| for ([_]bound_key.Binding{ j.probe, j.build }) |key| {
                if (@backingInt(key.producer) == i) need[key.col_idx] = true;
            };
            rel.* = try r.bindRel(a, of, at, need, files);
        }

        var build_arena = std.heap.ArenaAllocator.init(charged);
        defer build_arena.deinit();
        const joins = try a.dupe(plan_mod.Join, p.joins);
        const ops = try a.alloc(Op, joins.len);
        const dims = try a.alloc(usize, joins.len);
        for (joins, dims, 0..) |j, *dim, k| {
            dim.* = @backingInt(j.build.producer);
            // Every join probes from the fact, and a dimension is one join's build: a tuple holds one row of each.
            if (@backingInt(j.probe.producer) != fact or dim.* == fact) return r.no(.join_shape);
            if (std.mem.indexOfScalar(usize, dims[0..k], dim.*) != null) return r.no(.join_shape);
            try r.buildDim(build_arena.allocator(), &rels[dim.*]);
        }
        // The shipping order of builds (`sql_join_run.zig`, where each step takes the joinable table with the fewest
        // filtered rows, the earlier ON on a tie): a fact row's matches nest in that order, which first-seen groups
        // show when dimension keys repeat. Every dimension here joins the fact, so all are joinable from the start.
        const Fewest = struct {
            rels: []const Rel,
            fn before(c: @This(), l: plan_mod.Join, g: plan_mod.Join) bool {
                return c.rels[@backingInt(l.build.producer)].built.num_rows <
                    c.rels[@backingInt(g.build.producer)].built.num_rows;
            }
        };
        std.sort.insertion(plan_mod.Join, joins, Fewest{ .rels = rels }, Fewest.before);
        var opened: usize = 0;
        defer for (ops[0..opened]) |*op| switch (op.*) {
            inline else => |*o| o.deinit(),
        };
        for (joins, ops, dims) |j, *op, *dim| {
            dim.* = @backingInt(j.build.producer);
            try r.openOp(op, j, &rels[dim.*].built);
            opened += 1;
        }
        if (orderSensitive(q.calls) or (q.keys != null and !p.order_total)) try r.factIsLargest(rels, fact);

        var x: Exec = .{
            .joins = joins,
            .q = q,
            .f = f,
            .rels = rels,
            .fact = fact,
            .ops = ops,
            .dims = dims,
            .out = try a.alloc([][]u32, ops.len),
            .probe = try a.alloc([]u32, ops.len),
            .keys = try a.alloc(std.heap.ArenaAllocator, ops.len),
            .key_cols = try a.alloc([]Batch.Column, ops.len),
            .tuples = try a.alloc([]u32, rels.len),
            .reads = reads,
            .lookup = try a.alloc(?usize, reads.len),
            .fold_arena = .init(charged),
        };
        defer x.fold_arena.deinit();
        for (x.keys) |*arena| arena.* = .init(charged);
        defer for (x.keys) |*arena| arena.deinit();
        for (x.lookup, 0..) |*l, i| l.* = i;
        for (x.tuples) |*t| t.* = try a.alloc(u32, fold_rows);
        for (x.out, x.probe, x.key_cols) |*out, *probe, *cols| {
            out.* = try a.alloc([]u32, rels.len);
            for (out.*) |*o| o.* = try a.alloc(u32, pair_rows);
            probe.* = try a.alloc(u32, pair_rows);
            cols.* = try a.alloc(Batch.Column, rels[fact].need.len);
            @memset(cols.*, unread);
        }

        var rg_arena = std.heap.ArenaAllocator.init(charged);
        defer rg_arena.deinit();
        const first = joins[0].probe;
        for (rels[fact].arms) |*arm| {
            if (arm.of.empty) continue;
            var pass: Pass = undefined;
            try pass.init(charged, r.ledger, arm.file, arm.leaves);
            defer pass.deinit();
            for (0..arm.file.meta.row_groups.items.len) |rg_idx| {
                _ = rg_arena.reset(.free_all);
                const ra = rg_arena.allocator();
                const got = try decode(ra, arm.file, arm.of.filter, rg_idx, arm.leaves, arm.lookup, &pass);
                // The fact's keys where each join's reader looks for them: as decoded when that is the key's own
                // integer, and otherwise in the relation's type (a constant, a widened arm).
                const cols = try ra.alloc(Batch.Column, rels[fact].need.len);
                @memset(cols, unread);
                var all: ?[]u32 = null;
                for (joins) |j| {
                    const pos = j.probe.col_idx;
                    const as_decoded: ?Batch.Column = switch (arm.of.values[pos]) {
                        .constant => null,
                        .leaf => |l| got.batch.cols[arm.lookup[l].?],
                        .cast => |c| got.batch.cols[arm.lookup[c.leaf].?],
                    };
                    if (as_decoded) |col| if (flat(col, .of(j.probe.sql))) {
                        cols[pos] = col;
                        continue;
                    };
                    if (all == null) all = try keptRows(ra, &.{ .batch = got.batch, .selected = null });
                    cols[pos] = try r.column(ra, &rels[fact], arm, got.batch.cols, pos, all.?, false);
                }
                x.arm = arm;
                x.decoded = got.batch.cols;
                x.batch = .{ .cols = cols, .num_rows = got.batch.num_rows };
                x.folded = 0;
                const selected: ?*const selection.SelectionVector = if (got.selected) |*s| s else null;
                const rows: @FieldType(bound_key.Source, "rows") = .{ .batch = &x.batch, .selected = selected };
                try r.stage(&x, 0, .{ .producer = first.producer, .rows = rows }, null);
                // Gathered text points into the row group: its last rows fold before it goes.
                try r.fold(&x);
                pass.done(rg_idx);
                x.chunk += 1;
            }
        }
        switch (ops[0]) {
            inline else => |*o| {
                r.stats.kept = o.stats.kept;
                r.stats.probed = o.stats.probed;
            },
        }
    }
};

/// Pairs one drain of a join makes, and joined rows gathered before they fold (a multiple of 64). Neither is measured
/// here: the old slice drained 256, and the shipping join folds 16,384 on hosts this route has not been timed on.
const pair_rows = 256;
const fold_rows = 4096;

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
};

const Rel = struct {
    of: *const plan_mod.Relation,
    /// Where its first position sits in the joined row (`Plan.row`).
    row: usize,
    /// The positions something reads: a join key, a group key or an aggregate's argument.
    need: []const bool,
    arms: []ArmScan,
    /// A dimension's kept rows, flat, by position, in the joined row's lanes.
    built: Batch = .{ .cols = &.{}, .num_rows = 0 },
};

/// One join's operator, by the stored widths of its probe and build keys.
const Op = union(enum) {
    i32_i32: key_probe.KeyProbe(i32, i32),
    i32_i64: key_probe.KeyProbe(i32, i64),
    i64_i32: key_probe.KeyProbe(i64, i32),
    i64_i64: key_probe.KeyProbe(i64, i64),
};

/// What the fold leaves for the finisher, and all that is live when the answer's rows are drawn.
const Folded = struct {
    table: agg.GroupTable,
    /// Without GROUP BY, instead of `table`.
    states: []agg.Accumulator,
    winners: agg.WinnerCharge,
    winner: *agg.WinnerCharge = undefined,
};

/// One plan's run: nothing here outlives a row group but the dimensions.
const Exec = struct {
    /// The plan's joins in the order they run.
    joins: []const plan_mod.Join,
    q: *const BoundQuery,
    f: *Folded,
    rels: []Rel,
    fact: usize,
    /// By join: its operator and its build relation.
    ops: []Op,
    dims: []const usize,
    /// By join: the tuples one drain makes (a row index for each relation joined so far), the probe half of its
    /// pairs, and the next join's key at those rows.
    out: [][][]u32,
    probe: [][]u32,
    keys: []std.heap.ArenaAllocator,
    key_cols: [][]Batch.Column,
    /// Joined rows waiting to fold: a row index for each relation.
    tuples: [][]u32,
    len: usize = 0,
    /// The joined row's columns the keys and calls read; `lookup` is the identity over them.
    reads: []const bool,
    lookup: []?usize,
    fold_arena: std.heap.ArenaAllocator,
    /// The fact row group being probed: its arm, decoded columns and key batch.
    arm: *const ArmScan = undefined,
    decoded: []const Batch.Column = &.{},
    batch: Batch = .{ .cols = &.{}, .num_rows = 0 },
    /// Row groups probed so far, across arms, and this one's joined rows folded so far: the order groups first appear.
    chunk: u64 = 0,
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
        .options = .{},
    };
    const answer = r.goPlan(keep, sql) catch |err| {
        const refused = r.charged.refused.load(.monotonic) or keep.charged.refused.load(.monotonic);
        if (refused and (err == error.RebuildDeclined or err == error.OutOfMemory)) {
            decline.* = null;
            return error.ExceededMemoryBudget;
        }
        return err;
    };
    return .{ .keep = keep, .answer = answer, .stats = r.stats };
}

/// Runs `sql` and returns its groups in first-seen order of the probe's rows. `error.RebuildDeclined` leaves the
/// reason in `decline`: the query is outside this slice and was not run.
pub fn run(gpa: std.mem.Allocator, ledger: *core_memory.SharedBudget, sql: []const u8, decline: *?Decline) !Answer {
    return runWith(gpa, ledger, sql, decline, .{});
}

pub const Options = struct {
    /// `KeyProbe`'s optional key filter. Off: measured on 1M-row pairs it costs 26-29% when every probe row matches
    /// and still 2-5% when one in 64 does. Tests turn it on to run that path; the answer is the same either way.
    selective: bool = false,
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
