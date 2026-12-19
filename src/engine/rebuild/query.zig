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
        arm: *const Arm,
        leaves: []const usize,
    ) !void {
        p.arena = .init(a);
        errdefer p.arena.deinit();
        const scratch = p.arena.allocator();
        const mapped = arm.file.mapped;
        try mapped.intact(arm.file.path);
        p.mapped = mapped.bytes;
        const ranges = try scratch.alloc(?[]local_reader.Range, arm.file.meta.row_groups.items.len);
        var largest: usize = 0;
        const page = local_reader.pageLen();
        for (ranges, arm.file.meta.row_groups.items) |*out, rg| {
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
        p.file.name = arm.file.path;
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
        arm: *const Arm,
        rg_idx: usize,
        leaves: []const usize,
        lookup: []const ?usize,
        pass: *Pass,
    ) !Decoded {
        const file = arm.file;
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
        for (side.arms) |*arm| {
            if (arm.filter == null) {
                for (arm.file.meta.row_groups.items) |rg| total += @intCast(rg.num_rows);
                continue;
            }
            var pass: Pass = undefined;
            try pass.init(r.charged.allocator(), r.ledger, arm, arm.filter_leaves);
            defer pass.deinit();
            for (0..arm.file.meta.row_groups.items.len) |rg_idx| {
                _ = arena.reset(.free_all);
                const got = try decode(arena.allocator(), arm, rg_idx, arm.filter_leaves, arm.filter_lookup, &pass);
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
            try pass.init(r.charged.allocator(), r.ledger, arm, arm.leaves);
            defer pass.deinit();
            for (0..n_rgs) |rg_idx| {
                _ = rg_arena.reset(.free_all);
                // The integer decoder owns its values and definition levels in the arena it is given.
                const into = if (whole) a else rg_arena.allocator();
                const got = try decode(into, arm, rg_idx, arm.leaves, arm.lookup, &pass);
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
            try pass.init(charged, r.ledger, arm, arm.leaves);
            defer pass.deinit();
            for (0..arm.file.meta.row_groups.items.len) |rg_idx| {
                _ = arena.reset(.free_all);
                const a = arena.allocator();
                const got = try decode(a, arm, rg_idx, arm.leaves, arm.lookup, &pass);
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
