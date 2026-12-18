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
const local_fs = @import("../../local_fs.zig");
const local_reader = @import("../../io/local_reader.zig");
const nowNs = @import("../../clock.zig").monoNs;
const agg = @import("../../core/expr/agg.zig");
const grouped = @import("../../core/consumer/scan.zig");
const key_decode = @import("../../core/scan/key_decode.zig");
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

pub const Stats = struct {
    /// The relation that was streamed; its row order is the output's.
    probe: Side = .left,
    /// Each side's filtered row count, which chose `probe`.
    rows: [2]u64 = .{ 0, 0 },
    /// From `KeyProbe`: probe rows its WHERE kept, those that reached the hash probe, and the pairs matched.
    kept: u64 = 0,
    probed: u64 = 0,
    pairs: u64 = 0,
    file_opens: usize = 0,
    footer_reads: usize = 0,
    count_decodes: usize = 0,
    count_filters: usize = 0,
    count_filter_rows: u64 = 0,
    count_ns: i64 = 0,
};

/// The owner of the completed table and select list. Its ledger must outlive it. Publication is a caller decision.
pub const Answer = struct {
    gpa: std.mem.Allocator,
    groups: agg.GroupTable,
    items: []const std.meta.Tag(binder.Item),
    stats: Stats,
    charge: usize,

    pub fn deinit(a: *Answer) void {
        a.gpa.free(a.items);
        a.groups.shared.?.release(a.charge);
        a.groups.deinit();
        a.* = undefined;
    }

    pub fn groupCount(a: *const Answer) usize {
        return a.groups.groupCount();
    }

    /// Publish once, in first-seen and select-list order. Writer failure is terminal for this publication.
    pub fn writeJson(a: *const Answer, out: *std.Io.Writer) std.Io.Writer.Error!void {
        try out.writeByte('[');
        for (0..a.groupCount()) |g| {
            try out.writeAll(if (g == 0) "[" else ", [");
            const key = key_decode.deserializeKeyColumn(a.gpa, a.groups.keyAt(g), 0, &.{.i64}) catch unreachable;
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

    pub fn json(a: *const Answer, gpa: std.mem.Allocator) error{OutOfMemory}![]u8 {
        var out: std.Io.Writer.Allocating = .init(gpa);
        defer out.deinit();
        a.writeJson(&out.writer) catch return error.OutOfMemory;
        return out.toOwnedSlice();
    }
};

const File = struct { path: []const u8, mapped: local_fs.Mapped, meta: schema.FileMetaData };

/// A descriptor and footer survive every binding and pass over the same immutable local snapshot.
const Files = struct {
    arena: std.mem.Allocator,
    stats: *Stats,
    list: std.ArrayList(*const File) = .empty,
    paths: std.StringHashMapUnmanaged(*const File) = .empty,

    fn deinit(f: *Files) void {
        for (f.list.items) |file| file.mapped.unmap();
    }

    fn get(f: *Files, path: []const u8) !*const File {
        if (f.paths.get(path)) |file| return file;
        const stamp = try local_fs.pathStamp(path);
        for (f.list.items) |file| if (std.meta.eql(file.mapped.stamp, stamp)) {
            try f.paths.put(f.arena, path, file);
            return file;
        };
        const mapped = try local_fs.mapFile(path);
        errdefer mapped.unmap();
        f.stats.file_opens += 1;
        if (!std.meta.eql(mapped.stamp, stamp) or mapped.fd == null) return error.InputChanged;
        const file = try f.arena.create(File);
        file.* = .{ .path = path, .mapped = mapped, .meta = try metadata.open(f.arena, mapped.bytes) };
        f.stats.footer_reads += 1;
        try f.paths.put(f.arena, path, file);
        try f.list.append(f.arena, file);
        return file;
    }

    fn intact(f: *const Files) !void {
        for (f.list.items) |file| try file.mapped.intact(file.path);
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
        try arm.file.mapped.intact(arm.file.path);
        p.mapped = arm.file.mapped.bytes;
        // The shipping scan maps local inputs on platforms without the Linux row-group reader.
        if (comptime !linux) return;
        // Only one row group is resident at a time. Counting and probing each have their own gates.
        p.reader = try .create(scratch, .{ .threads = 1, .window = 0 });
        errdefer p.reader.destroy();
        const mapped = arm.file.mapped;
        p.file = try p.reader.borrowFile(mapped.fd.?, mapped.bytes.len);
        p.file.name = arm.file.path;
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
        try p.reader.planFile(p.file, ranges, 0);
        // The shipping reader admits one oversized row group to guarantee progress. Reserve its entire window here
        // so this private route refuses before any such read. Page-rounded ranges bound the coalesced bytes.
        p.ledger = ledger;
        p.read_charge = ledger.drawExact(largest) orelse return error.ExceededMemoryBudget;
        errdefer ledger.release(p.read_charge);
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
        if (comptime linux) {
            p.reader.destroy();
            p.ledger.release(p.read_charge);
        }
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
            for (arm.file.meta.row_groups.items, 0..) |rg, rg_idx| {
                _ = arena.reset(.free_all);
                const got = try decode(arena.allocator(), arm, rg_idx, arm.filter_leaves, arm.filter_lookup, &pass);
                total += got.selected.?.count();
                pass.done(rg_idx);
                r.stats.count_decodes += arm.filter_leaves.len;
                r.stats.count_filters += 1;
                r.stats.count_filter_rows += @intCast(rg.num_rows);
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
            return buf.view(rows.len);
        }

        fn view(buf: *PairColumn, n: usize) Batch.Column {
            return .{ .i64 = .{
                .values = buf.values[0..n],
                .def_levels = buf.defs[0..n],
                .max_def = 1,
                .has_nulls = true,
            } };
        }
    };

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
        var files: Files = .{ .arena = a, .stats = &r.stats };
        defer files.deinit();
        const sides: [2]SidePlan = .{ try r.bindSide(a, &q, .left, &files), try r.bindSide(a, &q, .right, &files) };

        // docs/output-format.md, "Join order": the larger filtered table is the probe, the earlier in FROM on a tie.
        const count_start = if (r.options.measurement != null) nowNs() else 0;
        r.stats.rows = .{ try r.filteredRows(&sides[0]), try r.filteredRows(&sides[1]) };
        if (r.options.measurement != null) r.stats.count_ns = nowNs() - count_start;
        const probe_side: Side = if (r.stats.rows[1] > r.stats.rows[0]) .right else .left;
        r.stats.probe = probe_side;
        // The build is handed to the hash table as one compacted batch, which only an unfiltered one-row-group file is.
        const build = &sides[1 - @backingInt(probe_side)];
        if (build.arms.len != 1 or build.arms[0].filter != null) return r.no(.build_needs_compaction);
        if (build.arms[0].file.meta.row_groups.items.len != 1) return r.no(.build_needs_compaction);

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
        const build_arm = &build.arms[0];
        const build_rows = decoded: {
            var pass: Pass = undefined;
            try pass.init(charged, r.ledger, build_arm, build_arm.leaves);
            defer pass.deinit();
            // The integer decoder owns its values and definition levels in build_arena.
            break :decoded try decode(build_arena.allocator(), build_arm, 0, build_arm.leaves, build_arm.lookup, &pass);
        };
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
    /// Optional count-pass observation, including named declines after the pass.
    measurement: ?*Stats = null,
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
    defer if (options.measurement) |stats| {
        stats.* = r.stats;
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

/// Fixture paths in the repository root (the core test runner's working directory).
fn fixtureSql(a: std.mem.Allocator, sql: []const u8) ![]const u8 {
    var resolved = sql;
    inline for (.{ "probe", "probe_swapped", "build", "big", "build_two_groups" }) |name| {
        resolved = try std.mem.replaceOwned(u8, a, resolved, "'" ++ name ++ "'", "'src/engine/rebuild/testdata/" ++ name ++ ".parquet'");
    }
    return resolved;
}

const Ran = struct { text: []u8, stats: Stats };

fn runText(sql: []const u8, limit: usize, selective: bool, why: *?Decline) !Ran {
    var ledger: core_memory.SharedBudget = .{ .limit = limit };
    // Whatever the outcome, the query gives back everything it drew.
    defer testing.expectEqual(@as(usize, 0), ledger.used.load(.monotonic)) catch @panic("ledger not returned");
    defer testing.expect(ledger.peak.load(.monotonic) <= limit) catch @panic("ledger overdrawn");
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var answer = try runWith(testing.allocator, &ledger, try fixtureSql(arena.allocator(), sql), why, .{ .selective = selective });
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

fn openFdCount() !usize {
    if (comptime !linux) return 0;
    var dir = try std.Io.Dir.openDirAbsolute(testing.io, "/proc/self/fd", .{ .iterate = true });
    defer dir.close(testing.io);
    var iter = dir.iterate();
    var n: usize = 0;
    while (try iter.next(testing.io) != null) n += 1;
    return n;
}

test "rebuild query: the ledger holds the files and refuses cleanly" {
    var why: ?Decline = null;
    const sql = "select b.bucket, sum(s.amount), count(*) from 'big' s join 'build' b " ++
        "on s.k = b.k - 5 group by b.bucket";
    const fds = try openFdCount();
    // Required metadata, bounded input and decoded state are charged.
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
    try testing.expectEqual(fds, try openFdCount());
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var arena: std.heap.ArenaAllocator = .init(testing.allocator);
    defer arena.deinit();
    var answer = try run(testing.allocator, &ledger, try fixtureSql(arena.allocator(), sql), &why);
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
    try tmp.dir.hardLink("probe.parquet", tmp.dir, "alias.parquet", testing.io, .{});
    const sql = try std.fmt.allocPrint(a, "with s as (select * from '{0s}/probe.parquet' where idx < 2 " ++
        "union all select * from '{0s}/alias.parquet' where idx > 2) " ++
        "select b.bucket, sum(s.amount), count(*) from s join '{0s}/build.parquet' b " ++
        "on s.k + 3 = b.k group by b.bucket", .{tmp.path});
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    var why: ?Decline = null;
    var answer = try run(testing.allocator, &ledger, sql, &why);
    defer answer.deinit();
    const text = try answer.json(a);
    try testing.expectEqualStrings("[[30, 27, 3], [20, 14, 2], [null, 19, 2]]", text);
    try testing.expectEqual(answer.stats.kept, answer.stats.probed);
    try testing.expectEqual(@as(usize, 2), answer.stats.file_opens);
    try testing.expectEqual(@as(usize, 2), answer.stats.footer_reads);
    try testing.expect(ledger.used.load(.monotonic) > 0);
    var prefix: [12]u8 = undefined;
    var failed = std.Io.Writer.fixed(&prefix);
    try testing.expectError(error.WriteFailed, answer.writeJson(&failed));
    try testing.expect(std.mem.startsWith(u8, text, failed.buffered()));
    try testing.expect(failed.buffered().len > 0);
}

test "rebuild query: two sides of one file share one snapshot" {
    const stats = try expectAnswer("[[30, 6, 3], [20, 2, 2], [null, 1, 1]]", .left, "select b.bucket, sum(s.idx), count(*) from 'build' s join 'build' b on s.k=b.k group by b.bucket");
    try testing.expectEqual(@as(usize, 1), stats.file_opens);
    try testing.expectEqual(@as(usize, 1), stats.footer_reads);
}
