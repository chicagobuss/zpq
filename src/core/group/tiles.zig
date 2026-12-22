//! What a scan's batches become in a plan whose keys are numbered: the numbers of a tile's rows, for `coded.zig` to add
//! up.
//!
//! The union of the dictionaries, made before the scan, gave every value of every key a number (`agg_dense.Domain`). A
//! batch offers its rows in one of a few forms; each form has one loop, and `Wire` refuses to compile a form without
//! one. A key may also come as values (`values.zig`). One that is none of those the union read, though the file's
//! footer said it would be, ends the attempt: `NotProven`.
const std = @import("std");
const R = @import("record.zig");
const Table = @import("coded.zig").Table;
const Wire = @import("../wire.zig").Wire;
const agg_dense = @import("../expr/agg_dense.zig");
const expr_ast = @import("../expr/ast.zig");
const filter_eval = @import("../filter/eval.zig");
const filter_selection = @import("../filter/selection.zig");
const Found = @import("values.zig").Found;
const Values = @import("values.zig").Values;

pub const max_keys = 2;

/// One worker's side of the scan.
pub const Tiles = struct {
    domain: *const agg_dense.Domain,
    /// Each work item's first row, counted over the whole input.
    starts: []const u32,
    /// The leaf that each of the plan's inputs is.
    leaves: []const usize,
    gpa: std.mem.Allocator,
    storage: *const R.Layout,
    /// Whether the tables are worth huge pages here.
    huge: bool = false,
    /// One for each key, shared by the workers. None without a filter: then no row group comes as values.
    values: []Values = &.{},
    /// Made by the worker that fills it, once it has a row group, so its pages are near that worker.
    table: ?Table = null,

    pub const Reply = enum { taken };
    const Send = Wire(Offer, Tiles, .{ lone, nullable, pair });

    /// The rows of a batch that `sel` keeps. `pos_base` is `expr_agg.firstPosition` of its first row.
    pub fn take(
        g: *Tiles,
        ra: std.mem.Allocator,
        keys: []const expr_ast.Expr,
        file: usize,
        rg: usize,
        pos_base: u64,
        batch: *const filter_eval.Batch,
        lookup: []const ?usize,
        sel: *const filter_selection.SelectionVector,
    ) !void {
        var bound: [max_keys]agg_dense.CountAxis = undefined;
        const axes = bound[0..keys.len];
        if (sel.len != batch.num_rows) return error.BadColumn;
        if (!try g.domain.bind(keys, file, rg, batch, lookup, axes))
            try g.bindEach(ra, keys, file, rg, batch, lookup, sel, axes);
        var in: [R.Layout.max_sums]R.Input = undefined;
        for (g.leaves, in[0..g.leaves.len]) |leaf, *x| x.* = try input(batch, lookup, leaf);
        const rows: Rows = .{
            .n = batch.num_rows,
            .mask = sel.mask,
            .in = in[0..g.leaves.len],
            .start = @as(u64, g.starts[@intCast(pos_base >> 32)]) + @as(u32, @truncate(pos_base)),
        };
        const a: Key = .of(&axes[0], axes[0].trans);
        const offer: Offer = if (axes.len == 2) .{ .pair = .{
            .rows = rows,
            .a = a,
            .b = .of(&axes[1], try scaled(ra, &axes[1])),
        } } else if (a.levels == null)
            .{ .lone = .{ .rows = rows, .key = a } }
        else
            .{ .nullable = .{ .rows = rows, .key = a } };
        if (g.table == null) g.table = try .init(g.gpa, g.storage, g.domain.ids(), g.huge);
        switch (try Send.send(g, offer)) {
            .taken => {},
        }
    }
    pub fn deinit(g: *Tiles) void {
        if (g.table) |*t| t.deinit();
        g.table = null;
    }

    /// What it holds, for `huge_pages.giveBack`.
    pub fn blocks(g: *const Tiles) [1][]const u8 {
        return .{if (g.table) |*t| t.mem else &.{}};
    }

    /// `Domain.bind`, where a key came as values. That breaks no promise: the reader gives them for the few rows a
    /// filter leaves of a row group, for one of whose pages it skips some, and where the key is NULL throughout.
    fn bindEach(
        g: *const Tiles,
        ra: std.mem.Allocator,
        keys: []const expr_ast.Expr,
        file: usize,
        rg: usize,
        batch: *const filter_eval.Batch,
        lookup: []const ?usize,
        sel: *const filter_selection.SelectionVector,
        axes: []agg_dense.CountAxis,
    ) !void {
        var stride: usize = 1;
        for (keys, axes, 0..) |key, *bound, i| {
            const own: agg_dense.Domain = .{ .axes = g.domain.axes[i..][0..1], .bytes = 0 };
            if (!try own.bind(keys[i..][0..1], file, rg, batch, lookup, axes[i..][0..1])) {
                const leaf = key.col_ref.col_idx;
                const at = (if (leaf < lookup.len) lookup[leaf] else null) orelse return error.BadColumn;
                bound.* = try g.numbered(ra, i, own.forRowGroup(file, rg), &batch.cols[at], batch.num_rows, sel);
            }
            bound.stride = stride;
            stride = std.math.mul(usize, stride, own.ids()) catch return error.NotProven;
        }
    }

    /// A key's rows by their values' numbers, which stand for codes. `trans` is of the row group's dictionary.
    fn numbered(
        g: *const Tiles,
        ra: std.mem.Allocator,
        key: usize,
        trans: ?[]const u32,
        col: *const filter_eval.Batch.Column,
        n: usize,
        sel: *const filter_selection.SelectionVector,
    ) !agg_dense.CountAxis {
        const ni = col.nullInfo();
        if (col.codes() != null or ni.max_rep != 0) return error.NotProven;
        if (ni.def_levels) |l| if (l.len < n) return error.BadColumn;
        const codes = try ra.alloc(u32, n);
        @memset(codes, 0);
        var found: ?Found = null;
        switch (col.*) {
            inline .i32, .i64 => |c| {
                if (c.values.len < n) return error.BadColumn;
                for (sel.mask[0 .. (n + 63) / 64], 0..) |word, w| {
                    var bits = word;
                    while (bits != 0) : (bits &= bits - 1) {
                        const r = w * 64 + @ctz(bits);
                        if (ni.def_levels) |l| if (l[r] < ni.max_def) continue;
                        if (found == null) found = try g.find(key);
                        codes[r] = found.?.number(g.image(key, c.values[r])) orelse return error.NotProven;
                    }
                }
            },
            else => return error.NotProven,
        }
        // Without a value, no code but 0 occurs, and a NULL's number is at the end of either translation.
        return .{
            .codes = codes,
            .trans = if (found) |f| f.same else trans orelse return error.NotProven,
            .ni = ni,
            .stride = 1,
        };
    }
    fn find(g: *const Tiles, key: usize) !Found {
        if (g.values.len == 0) return error.NotProven;
        return g.values[key].find(g.gpa, switch (g.domain.axes[key].values) {
            .int32, .int64 => |v| v,
            else => return error.NotProven,
        });
    }
    /// A value as the domain has it: a UINT32 comes without its sign.
    inline fn image(g: *const Tiles, key: usize, v: i64) u64 {
        return @bitCast(if (g.domain.axes[key].values == .int32) @as(i64, @as(i32, @truncate(v))) else v);
    }

    fn lone(g: *Tiles, x: Lone) anyerror!Reply {
        try g.table.?.batch(x.key.codes, x.key.numbers, x.rows.mask, x.rows.in, x.rows.start);
        return .taken;
    }
    fn nullable(g: *Tiles, x: Nullable) anyerror!Reply {
        return g.inParts(x);
    }
    fn pair(g: *Tiles, x: Pair) anyerror!Reply {
        return g.inParts(x);
    }

    /// Rows whose numbers have to be worked out first, so few at a time that they are still near when they are read.
    fn inParts(g: *Tiles, x: anytype) !Reply {
        var numbers: [part]u32 align(64) = undefined;
        var in: [R.Layout.max_sums]R.Input = undefined;
        var at: usize = 0;
        while (at < x.rows.n) : (at += part) {
            const n = @min(part, x.rows.n - at);
            const mask = x.rows.mask[at / 64 ..][0 .. (n + 63) / 64];
            var kept: usize = 0;
            for (mask) |bits| kept += @popCount(bits);
            if (kept == 0) continue;
            for (x.rows.in, in[0..x.rows.in.len]) |*i, *o| o.* = i.past(at);
            if (kept * 2 <= n) {
                // A filter that drops most rows leaves a few in each word, and a loop over those ends where nobody can
                // guess. So the rows are listed once, and all that follows are loops over the list.
                var room: [part / 2 + Table.list_room]u32 = undefined;
                const listed = Table.list(mask, kept, &room);
                x.number(at, listed, numbers[0..kept]);
                try g.table.?.picks(numbers[0..kept], listed, in[0..x.rows.in.len], x.rows.start + at, n);
                continue;
            }
            for (mask, 0..) |bits, w| if (bits != 0) x.word(at + w * 64, bits, numbers[w * 64 ..][0..@min(64, n - w * 64)]);
            try g.table.?.batch(numbers[0..n], null, mask, in[0..x.rows.in.len], x.rows.start + at);
        }
        return .taken;
    }
};

/// Whole words of the mask, and as many tiles.
const part = 1 << 12;

const Offer = union(enum) {
    /// One key without a NULL here: its codes are looked up as they are.
    lone: Lone,
    /// One key, some of whose rows may be NULL.
    nullable: Nullable,
    /// Two keys: a pair has one number, the sum of what each of its values adds to it.
    pair: Pair,
};

const Rows = struct {
    n: usize,
    mask: []const u64,
    in: []const R.Input,
    /// The first one's place in the whole input.
    start: u64,
};

const Key = struct {
    codes: []const u32,
    /// By code, what a value adds to its row's number; at the end, what NULL does.
    numbers: []const u32,
    levels: ?[]const u32,
    present: u32,

    fn of(axis: *const agg_dense.CountAxis, numbers: []const u32) Key {
        return .{ .codes = axis.codes, .numbers = numbers, .levels = axis.ni.def_levels, .present = axis.ni.max_def };
    }
    /// `kept` is all ones, or 0 for a row the filter dropped. Such a row's page may not have been read, so its code may
    /// be anything; code 0 is always there.
    inline fn number(k: *const Key, comptime some_null: bool, r: usize, kept: u32) u32 {
        const code = k.codes[r] & kept;
        return k.numbers[if (some_null and k.levels.?[r] < k.present) k.numbers.len - 1 else code];
    }
};

const Lone = struct { rows: Rows, key: Key };

const Nullable = struct {
    rows: Rows,
    key: Key,

    inline fn word(x: *const Nullable, at: usize, bits: u64, out: []u32) void {
        ofWord(x, true, at, bits, out);
    }
    inline fn number(x: *const Nullable, at: usize, listed: []const u32, out: []u32) void {
        ofList(x, true, at, listed, out);
    }
    inline fn one(x: *const Nullable, comptime some_null: bool, r: usize, kept: u32) u32 {
        return x.key.number(some_null, r, kept);
    }
};

const Pair = struct {
    rows: Rows,
    a: Key,
    b: Key,

    inline fn word(x: *const Pair, at: usize, bits: u64, out: []u32) void {
        x.each(ofWord, .{ at, bits, out });
    }
    inline fn number(x: *const Pair, at: usize, listed: []const u32, out: []u32) void {
        x.each(ofList, .{ at, listed, out });
    }
    /// A key without a NULL has no levels to look at: `loop` reads both keys' or neither's, and else asks which.
    inline fn each(x: *const Pair, loop: anytype, args: anytype) void {
        const a, const b = .{ x.a.levels != null, x.b.levels != null };
        if (a != b) return @call(.auto, loop, .{ &Mixed{ .x = x }, true } ++ args);
        if (a) @call(.auto, loop, .{ x, true } ++ args) else @call(.auto, loop, .{ x, false } ++ args);
    }
    inline fn one(x: *const Pair, comptime some_null: bool, r: usize, kept: u32) u32 {
        return x.a.number(some_null, r, kept) + x.b.number(some_null, r, kept);
    }
    const Mixed = struct {
        x: *const Pair,
        inline fn one(m: *const Mixed, comptime _: bool, r: usize, kept: u32) u32 {
            const a = if (m.x.a.levels != null) m.x.a.number(true, r, kept) else m.x.a.number(false, r, kept);
            return a + if (m.x.b.levels != null) m.x.b.number(true, r, kept) else m.x.b.number(false, r, kept);
        }
    };
};

/// The numbers of a word's rows, from row `at` on. Those of rows that `bits` drops are of no use, but in range.
inline fn ofWord(x: anytype, comptime some_null: bool, at: usize, bits: u64, out: []u32) void {
    if (bits == std.math.maxInt(u64)) {
        for (out, at..) |*o, r| o.* = x.one(some_null, r, std.math.maxInt(u32));
    } else for (out, 0..) |*o, i| {
        o.* = x.one(some_null, at + i, 0 -% @as(u32, @truncate(bits >> @intCast(i) & 1)));
    }
}
inline fn ofList(x: anytype, comptime some_null: bool, at: usize, listed: []const u32, out: []u32) void {
    for (out, listed) |*o, r| o.* = x.one(some_null, at + r, std.math.maxInt(u32));
}

/// What each of a second key's values adds to a pair's number.
fn scaled(ra: std.mem.Allocator, axis: *const agg_dense.CountAxis) ![]const u32 {
    const out = try ra.alloc(u32, axis.trans.len);
    // The planner saw to it that all pairs have 32-bit numbers.
    const times = std.math.cast(u32, axis.stride) orelse return error.NotProven;
    for (out, axis.trans) |*o, n| o.* = n * times;
    return out;
}

const zero: i64 = 0;

/// A batch's column as an input of a SUM.
fn input(batch: *const filter_eval.Batch, lookup: []const ?usize, leaf: usize) !R.Input {
    const at = (if (leaf < lookup.len) lookup[leaf] else null) orelse return error.BadColumn;
    switch (batch.cols[at]) {
        inline .i32, .i64 => |c, tag| {
            const T = if (tag == .i32) i32 else i64;
            if (c.max_rep != 0) return error.BadColumn;
            if (c.def_levels) |l| if (l.len < batch.num_rows) return error.BadColumn;
            var x: R.Input = .{
                .at = @ptrCast(c.values.ptr),
                .bytes = @sizeOf(T),
                .levels = if (c.def_levels) |l| l.ptr else null,
                .present = c.max_def,
            };
            if (c.values.len >= batch.num_rows) return x;
            const codes = c.codes orelse return error.BadColumn;
            if (codes.len < batch.num_rows) return error.BadColumn;
            x.pick = codes.ptr;
            // A chunk with nothing but NULLs has no dictionary, and every row's code is 0.
            x.at = if (c.dict.len > 0) @ptrCast(c.dict.ptr) else @ptrCast(&zero);
            return x;
        },
        else => return error.NotProven,
    }
}

const testing = std.testing;

test "numbered tiles say what a sum a row at a time says" {
    const a = testing.allocator;
    var seed: u64 = 0;
    while (seed < 150) : (seed += 1) {
        errdefer std.debug.print("seed {d}\n", .{seed});
        var arena_state = std.heap.ArenaAllocator.init(a);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        var prng = std.Random.DefaultPrng.init(seed);
        const r = prng.random();
        const n_keys = r.intRangeAtMost(usize, 1, max_keys);
        const groups = 3;

        // Each key has its values, and each row group a dictionary of some of them, in its own order, some twice. One
        // without any is of a row group where the key is NULL throughout.
        var axes: [max_keys]agg_dense.Axis = undefined;
        var dicts: [max_keys][groups][]i64 = undefined;
        for (axes[0..n_keys], dicts[0..n_keys]) |*axis, *of_key| {
            const values = try arena.alloc(u64, r.intRangeAtMost(usize, 1, 40));
            for (values, 0..) |*v, i| v.* = @bitCast(@as(i64, @intCast(i)) * 7 - 100);
            const trans = try arena.alloc([]u32, groups);
            for (trans, of_key) |*t, *d| {
                d.* = try arena.alloc(i64, if (r.uintLessThan(u32, 6) == 0) 0 else r.intRangeAtMost(usize, 1, values.len + 3));
                t.* = try arena.alloc(u32, d.len + 1);
                for (d.*, t.*[0..d.len]) |*v, *id| {
                    id.* = r.uintLessThan(u32, @intCast(values.len));
                    v.* = @bitCast(values[id.*]);
                }
                t.*[d.len] = @intCast(values.len);
            }
            const bases = try arena.dupe(usize, &.{0});
            axis.* = .{ .values = .{ .int64 = values }, .trans = trans, .file_base = bases, .bytes = 0 };
        }
        const domain: agg_dense.Domain = .{ .axes = axes[0..n_keys], .bytes = 0 };
        const col = struct {
            fn f(i: usize) expr_ast.Expr {
                return .{ .col_ref = .{ .col_idx = i, .physical_type = .INT64, .expr_type = .i64 } };
            }
        }.f;
        const keys = [_]expr_ast.Expr{ col(0), col(1) };
        // One plan in three only counts.
        const sums: usize = if (r.uintLessThan(u32, 3) == 0) 0 else 2;
        var l: R.Layout = .init(sums > 0);
        l.add(.sum64, ([_]u8{ 0, 1 })[0..sums]);
        const rows: u32 = 5000;
        var by_value: [max_keys]Values = @splat(.{});
        defer for (&by_value) |*v| v.deinit(a);
        var side: Tiles = .{
            .domain = &domain,
            .starts = &.{ 0, rows, 2 * rows },
            .leaves = ([_]usize{ 2, 3 })[0..sums],
            .gpa = a,
            .storage = &l,
            .values = &by_value,
        };
        defer side.deinit();

        const Want = struct { first: u64 = std.math.maxInt(u64), n: u64 = 0, sum: [2]i128 = @splat(0), there: [2]u64 = @splat(0) };
        const want = try arena.alloc(Want, domain.ids());
        @memset(want, .{});
        var order = [_]usize{ 0, 1, 2 };
        r.shuffle(usize, &order);
        for (order) |rg| {
            // A row group comes whole or in windows, which start at some multiple of 64 rows.
            const done: usize = 64 * r.uintLessThan(usize, 5);
            const n = r.intRangeAtMost(usize, 1, rows - done);
            var cols: [4]filter_eval.Batch.Column = undefined;
            const ids = try arena.alloc(usize, n);
            @memset(ids, 0);
            var stride: usize = 1;
            for (cols[0..2], 0..) |*c, k| {
                if (k >= n_keys) {
                    c.* = .{ .i64 = .{ .values = &.{} } };
                    continue;
                }
                const dict = dicts[k][rg];
                const codes = try arena.alloc(u32, n);
                const levels: ?[]u32 = if (dict.len == 0 or r.boolean()) try arena.alloc(u32, n) else null;
                for (codes, ids, 0..) |*code, *id, i| {
                    const null_here = dict.len == 0 or levels != null and r.uintLessThan(u32, 5) == 0;
                    code.* = if (null_here) 0 else r.uintLessThan(u32, @intCast(dict.len));
                    if (levels) |x| x[i] = @intFromBool(!null_here);
                    id.* += stride * axes[k].trans[rg][if (null_here) dict.len else code.*];
                }
                stride *= axes[k].ids();
                c.* = .{ .i64 = .{ .values = &.{}, .codes = codes, .dict = dict, .def_levels = levels, .max_def = 1 } };
                // As the reader gives a chunk whose dictionary is empty, or of which it leaves out pages.
                if (dict.len == 0 or r.uintLessThan(u32, 4) == 0) {
                    const values = try arena.alloc(i64, n);
                    for (values, codes, 0..) |*v, code, i|
                        v.* = if (dict.len > 0 and (levels == null or levels.?[i] == 1)) dict[code] else r.int(i64);
                    c.* = .{ .i64 = .{ .values = values, .def_levels = levels, .max_def = 1 } };
                }
            }
            const wide = try arena.alloc(i64, n);
            const codes = try arena.alloc(u32, n);
            const narrow = [_]i32{ 5, -9, 1 << 30 };
            const levels = try arena.alloc(u32, n);
            for (wide, codes, levels) |*w, *c, *d| {
                w.* = r.intRangeAtMost(i64, -1 << 40, 1 << 40);
                c.* = r.uintLessThan(u32, narrow.len);
                d.* = @intFromBool(r.uintLessThan(u32, 9) != 0);
            }
            cols[2] = .{ .i64 = .{ .values = wide } };
            cols[3] = .{ .i32 = .{ .values = &.{}, .codes = codes, .dict = &narrow, .def_levels = levels, .max_def = 1 } };
            const mask = try arena.alloc(u64, (n + 63) / 64);
            @memset(mask, 0);
            // In a thousand; the last leaves most words of the mask empty.
            const kept = [_]u32{ 1000, 950, 400, 30, 3 };
            const share = kept[r.uintLessThan(usize, kept.len)];
            // Each row by itself, or whole runs of them.
            const run: usize = if (r.boolean()) 1 else r.intRangeAtMost(usize, 2, 200);
            var on = false;
            for (0..n) |i| {
                if (i % run == 0) on = r.uintLessThan(u32, 1000) < share;
                if (!on) {
                    // Its page may not have been read.
                    for (cols[0..n_keys]) |*c| if (c.i64.codes) |x| {
                        @constCast(x)[i] = r.int(u32);
                    } else {
                        @constCast(c.i64.values)[i] = r.int(i64);
                    };
                    continue;
                }
                mask[i / 64] |= @as(u64, 1) << @intCast(i % 64);
                const w = &want[ids[i]];
                w.first = @min(w.first, rg * rows + done + i);
                w.n += 1;
                w.sum[0] += wide[i];
                w.there[0] += 1;
                if (levels[i] == 0) continue;
                w.sum[1] += narrow[codes[i]];
                w.there[1] += 1;
            }
            const sel: filter_selection.SelectionVector = .{ .allocator = a, .len = n, .mask = mask, .owned = false };
            const batch: filter_eval.Batch = .{ .cols = &cols, .num_rows = n };
            const lookup = [_]?usize{ 0, 1, 2, 3 };
            const at = @as(u64, rg) << 32 | done;
            try side.take(arena, keys[0..n_keys], 0, rg, at, &batch, &lookup, &sel);
            // The dictionary of another row group is not the one this one's codes were numbered by.
            const other = dicts[0][rg].len != dicts[0][(rg + 1) % groups].len;
            if (other and cols[0].i64.codes != null) try testing.expectError(
                error.NotProven,
                side.take(arena, keys[0..n_keys], 0, (rg + 1) % groups, at, &batch, &lookup, &sel),
            );
        }
        const table = &side.table.?;
        try table.finish();
        for (want, 0..) |w, id| {
            const g = table.group(id) orelse {
                try testing.expectEqual(0, w.n);
                continue;
            };
            try testing.expectEqual(w.first, g.first());
            try testing.expectEqual(w.n, g.rows());
            for (w.sum[0..sums], w.there[0..sums], 0..) |s, there, j| try testing.expectEqual(if (there == 0) null else s, g.sum(j));
        }
    }
}
