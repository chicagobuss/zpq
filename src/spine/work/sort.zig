//! ORDER BY with a small LIMIT, and a LIMIT without ORDER BY for rows that are read more than once. All rows in order
//! and large LIMITs are in `order.zig`.
//!
//! A worker never holds much more than the first `offset + limit` rows it has seen: now and then it drops the rest, and
//! from then on it compares every row with the last one it kept. Sealing sorts references to all workers' rows, not the
//! rows. Rows that are equal in every key come out in the order of the input.
//!
//! Where the read goes best first, a point comes after which nothing better can follow, and the rest need not be read.
//! What a footer promises need not be true, so where that point is must not depend on which worker was quick. Hence
//! each segment's rows stay by themselves until all segments before it are in, and only those before it have a say.
const builtin = @import("builtin");
const std = @import("std");
const C = @import("../contract.zig");
const shapes = @import("../shapes.zig");
const stage = @import("../stage.zig");
const cmp = @import("../../core/cmp.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const rows = @import("rows.zig");
const Allocator = std.mem.Allocator;

pub const tile_rows: usize = 256;
/// How many rows more than are wanted come together, at the least, before the worst of them are dropped.
const min_slack: usize = 64;
/// Word-aligned chunk size for bulk top-k cutoff filtering and choose-before-copy selection (16 x 64 lanes).
pub const chunk_rows: usize = 1024;
const chunk_words: usize = chunk_rows / 64;
const futex_io = std.Io.Threaded.global_single_threaded.io();

comptime {
    _ = @as(C.Start, start);
}

/// Rows with their keys and their places in the input.
const Held = struct {
    rows: rows.RowSet,
    /// By key. Null until a tile has shown which types they have, and if there are none.
    keys: ?rows.RowSet = null,
    /// The first `cap` rows are the best of all so far, in order. Whatever comes after the last of them can go.
    best: bool = false,
    /// Bumped each time `keepBest` compacts this set, so workers know when the settled floor changed.
    gen: u32 = 0,

    fn init(s: *const SortStore) !Held {
        return .{ .rows = try .initSchema(s.allocator, s.schema) };
    }

    fn deinit(h: *Held) void {
        h.rows.deinit();
        if (h.keys) |*keys| keys.deinit();
    }

    /// Give everything back. What is left can still be given back once more.
    fn clear(h: *Held) void {
        const a = h.rows.allocator;
        h.deinit();
        h.* = .{ .rows = .{ .allocator = a, .cols = &.{} } };
    }

    fn keySource(h: *const Held) rows.Source {
        return if (h.keys) |*keys| .{ .set = keys } else .{ .columns = &.{} };
    }

    /// Take row `r` of `from`, which stands at `at` in the input, unless `cap` better ones are here.
    fn offer(h: *Held, s: *const SortStore, from: rows.Source, keys: rows.Source, r: usize, at: C.Position) !void {
        const cap = s.cap;
        if (h.best) switch (order(s.plan.keys, keys, r, h.keySource(), cap - 1)) {
            .lt => {},
            .eq => if (!at.before(h.rows.positions.items[cap - 1])) return,
            .gt => return,
        };
        try h.rows.appendFrom(from, r);
        try h.rows.positions.append(s.allocator, at);
        if (h.keys) |*all| try all.appendFrom(keys, r);
        if (h.rows.len >= cap +| @max(cap, min_slack)) try h.keepBest(s);
    }

    /// Drop all but the best `cap`, and put those in order.
    fn keepBest(h: *Held, s: *const SortStore) !void {
        const a = s.allocator;
        const cap = s.cap;
        const refs = try a.alloc(Ref, h.rows.len);
        defer a.free(refs);
        for (refs, 0..) |*ref, r| ref.* = .{ .held = h, .row = r };
        std.mem.sortUnstable(Ref, refs, s, Ref.before);

        var kept: Held = try .init(s);
        errdefer kept.deinit();
        if (h.keys) |*keys| kept.keys = try .initLike(a, keys);
        for (refs[0..@min(cap, refs.len)]) |ref| {
            try kept.rows.appendFrom(.{ .set = &h.rows }, ref.row);
            try kept.rows.positions.append(a, h.rows.positions.items[ref.row]);
            if (kept.keys) |*keys| try keys.appendFrom(h.keySource(), ref.row);
        }
        kept.best = kept.rows.len == cap;
        const next_gen = h.gen +% 1;
        kept.gen = if (next_gen == 0) 1 else next_gen;
        h.deinit();
        h.* = kept;
    }
};

/// One row, wherever it is held.
const Ref = struct {
    held: *const Held,
    row: usize,

    fn before(s: *const SortStore, a: Ref, b: Ref) bool {
        return switch (order(s.plan.keys, a.held.keySource(), a.row, b.held.keySource(), b.row)) {
            .lt => true,
            .gt => false,
            .eq => a.held.rows.positions.items[a.row].before(b.held.rows.positions.items[b.row]),
        };
    }
};

fn order(by: []const C.SortKey, a: rows.Source, a_row: usize, b: rows.Source, b_row: usize) std.math.Order {
    for (by, 0..) |key, i| {
        const found = orderBy(key, a.value(i, a_row), b.value(i, b_row));
        if (found != .eq) return found;
    }
    return .eq;
}

fn orderBy(key: C.SortKey, a: ?rows.Value, b: ?rows.Value) std.math.Order {
    return rows.order(a, b, key.direction == .desc, key.nulls == .first);
}

fn countBits(mask: []const u64) usize {
    var total: usize = 0;
    for (mask) |w| total += @popCount(w);
    return total;
}

/// Filter a word-aligned chunk `[chunk_start .. chunk_start + chunk_len)` against the current `cap`-th best row
/// across all sort keys: `lt1 | (eq1 & (lt2 | (eq2 & ...)))`. Key `ki` is skipped whenever no lane stays tied on
/// earlier keys. On the final key, ties stay in iff `strict_pos` is false (some lane may precede `cutoff_pos`).
pub fn filterChunk(
    plan_keys: []const C.SortKey,
    key_cols: []const C.Column,
    /// A `RowSet`, or anything else that has a `value(key, row)`.
    cutoff_keys: anytype,
    cutoff_row: usize,
    chunk_start: usize,
    chunk_len: usize,
    chunk_keep: []const u64,
    strict_pos: bool,
    out_win: []u64,
) void {
    const words = chunk_keep.len;
    const word_start = chunk_start / 64;
    @memset(out_win, 0);

    var ties: [chunk_words]u64 = undefined;
    @memcpy(ties[0..words], chunk_keep);

    for (plan_keys, key_cols, 0..) |key, col, ki| {
        const is_last = (ki + 1 == plan_keys.len);
        const cutoff_val = cutoff_keys.value(ki, cutoff_row);
        const nulls_first = (key.nulls == .first);
        const desc = (key.direction == .desc);

        if (cutoff_val == null) {
            if (col.valid.len == 0) {
                // Every lane in `ties` is non-null: wins under NULLS LAST, loses under NULLS FIRST, zero ties remain.
                if (!nulls_first) {
                    for (0..words) |w| out_win[w] |= ties[w];
                }
                break;
            }
            var any_ties: u64 = 0;
            for (0..words) |w| {
                const t = ties[w];
                const v = col.valid[word_start + w];
                const non_null = t & v;
                const is_null = t & ~v;
                if (!nulls_first) out_win[w] |= non_null;
                if (is_last) {
                    if (!strict_pos) out_win[w] |= is_null;
                } else {
                    ties[w] = is_null;
                    any_ties |= is_null;
                }
            }
            if (is_last or any_ties == 0) break;
        } else {
            const rhs = cutoff_val.?;
            var non_null: [chunk_words]u64 = undefined;
            var any_non_null: u64 = 0;
            if (col.valid.len == 0) {
                for (0..words) |w| {
                    non_null[w] = ties[w];
                    any_non_null |= ties[w];
                }
            } else {
                for (0..words) |w| {
                    const t = ties[w];
                    const v = col.valid[word_start + w];
                    const nn = t & v;
                    non_null[w] = nn;
                    any_non_null |= nn;
                    if (nulls_first) out_win[w] |= t & ~v;
                }
            }
            if (any_non_null == 0) break;

            if (is_last) {
                evalKeyMask(col, rhs, chunk_start, chunk_len, non_null[0..words], desc, strict_pos, out_win);
                break;
            } else {
                if (!evalKeySplit(col, rhs, chunk_start, chunk_len, non_null[0..words], desc, out_win, ties[0..words])) break;
            }
        }
    }
}

fn evalKeyMask(
    col: C.Column,
    rhs: rows.Value,
    chunk_start: usize,
    chunk_len: usize,
    non_null: []const u64,
    desc: bool,
    strict_pos: bool,
    out_win: []u64,
) void {
    switch (rhs) {
        inline else => |rhs_v, lane_tag| {
            const T = @TypeOf(rhs_v);
            const name = @tagName(lane_tag);
            switch (col.data) {
                .dictionary => |d| {
                    const d_vals = @field(d.values, name);
                    evalDictMask(T, d_vals, d.codes[chunk_start..][0..chunk_len], rhs_v, non_null, chunk_len, desc, strict_pos, out_win);
                },
                .omitted => unreachable,
                else => {
                    const p_vals = @field(col.data, name)[chunk_start..][0..chunk_len];
                    var tmp: [chunk_words]u64 = undefined;
                    @memcpy(tmp[0..non_null.len], non_null);
                    if (desc) {
                        if (strict_pos)
                            cmp.evalPlainMask(.gt, T, p_vals, rhs_v, &.{}, tmp[0..non_null.len], chunk_len)
                        else
                            cmp.evalPlainMask(.ge, T, p_vals, rhs_v, &.{}, tmp[0..non_null.len], chunk_len);
                    } else {
                        if (strict_pos)
                            cmp.evalPlainMask(.lt, T, p_vals, rhs_v, &.{}, tmp[0..non_null.len], chunk_len)
                        else
                            cmp.evalPlainMask(.le, T, p_vals, rhs_v, &.{}, tmp[0..non_null.len], chunk_len);
                    }
                    for (0..non_null.len) |w| out_win[w] |= tmp[w];
                },
            }
        },
    }
}

fn evalKeySplit(
    col: C.Column,
    rhs: rows.Value,
    chunk_start: usize,
    chunk_len: usize,
    non_null: []const u64,
    desc: bool,
    out_win: []u64,
    out_eq: []u64,
) bool {
    switch (rhs) {
        inline else => |rhs_v, lane_tag| {
            const T = @TypeOf(rhs_v);
            const name = @tagName(lane_tag);
            switch (col.data) {
                .dictionary => |d| {
                    const d_vals = @field(d.values, name);
                    return evalDictSplit(T, d_vals, d.codes[chunk_start..][0..chunk_len], rhs_v, non_null, chunk_len, desc, out_win, out_eq);
                },
                .omitted => unreachable,
                else => {
                    const p_vals = @field(col.data, name)[chunk_start..][0..chunk_len];
                    var lt_buf: [chunk_words]u64 = undefined;
                    if (desc)
                        cmp.evalPlainSplit(.gt, T, p_vals, rhs_v, non_null, lt_buf[0..non_null.len], out_eq, chunk_len)
                    else
                        cmp.evalPlainSplit(.lt, T, p_vals, rhs_v, non_null, lt_buf[0..non_null.len], out_eq, chunk_len);
                    var any_eq: u64 = 0;
                    for (0..non_null.len) |w| {
                        out_win[w] |= lt_buf[w];
                        any_eq |= out_eq[w];
                    }
                    return any_eq != 0;
                },
            }
        },
    }
}

fn mapCodeEq(codes: []const u32, needle: u32, invert: bool, active: []const u64, chunk_len: usize, out_or: []u64) void {
    const V = @Vector(64, u32);
    const nv: V = @splat(needle);
    const full_words = chunk_len / 64;
    for (0..full_words) |w| {
        const act = active[w];
        if (act == 0) continue;
        const v: V = codes[w * 64 ..][0..64].*;
        const eq_bits: u64 = @bitCast(v == nv);
        out_or[w] |= act & (if (invert) ~eq_bits else eq_bits);
    }
    if (full_words * 64 < chunk_len) {
        const base = full_words * 64;
        var bits = active[full_words];
        var hit_w: u64 = 0;
        while (bits != 0) : (bits &= bits - 1) {
            const i: u6 = @intCast(@ctz(bits));
            const eq = codes[base + i] == needle;
            hit_w |= @as(u64, @intFromBool(if (invert) !eq else eq)) << i;
        }
        out_or[full_words] |= hit_w;
    }
}

fn evalDictMask(
    comptime T: type,
    d_vals: []const T,
    codes: []const u32,
    rhs_v: T,
    non_null: []const u64,
    chunk_len: usize,
    desc: bool,
    strict_pos: bool,
    out_win: []u64,
) void {
    const active_count = countBits(non_null);
    if (d_vals.len <= active_count) {
        shapes.mark(.sort_topk_dict, active_count);
        const n_dict = d_vals.len;
        const d_words = cmp.wordCount(n_dict);
        var dict_mask: [chunk_words]u64 = undefined;
        for (0..d_words) |w| dict_mask[w] = cmp.fullMask(@min(64, n_dict - w * 64));
        if (desc) {
            if (strict_pos)
                cmp.evalPlainMask(.gt, T, d_vals, rhs_v, &.{}, dict_mask[0..d_words], n_dict)
            else
                cmp.evalPlainMask(.ge, T, d_vals, rhs_v, &.{}, dict_mask[0..d_words], n_dict);
        } else {
            if (strict_pos)
                cmp.evalPlainMask(.lt, T, d_vals, rhs_v, &.{}, dict_mask[0..d_words], n_dict)
            else
                cmp.evalPlainMask(.le, T, d_vals, rhs_v, &.{}, dict_mask[0..d_words], n_dict);
        }

        var hits: usize = 0;
        var last_hit: u32 = 0;
        var last_miss: u32 = 0;
        for (0..d_words) |w| {
            const base = w * 64;
            const rem = @min(64, n_dict - base);
            const valid_w = dict_mask[w] & cmp.fullMask(rem);
            const c_hit = @popCount(valid_w);
            hits += c_hit;
            if (c_hit != 0) last_hit = @intCast(base + @ctz(valid_w));
            const inv = (~valid_w) & cmp.fullMask(rem);
            if (inv != 0) last_miss = @intCast(base + @ctz(inv));
        }
        if (hits == 0) return;
        if (hits == n_dict) {
            for (0..non_null.len) |w| out_win[w] |= non_null[w];
            return;
        }
        if (hits == 1) {
            mapCodeEq(codes, last_hit, false, non_null, chunk_len, out_win);
            return;
        }
        if (hits + 1 == n_dict) {
            mapCodeEq(codes, last_miss, true, non_null, chunk_len, out_win);
            return;
        }
        for (0..non_null.len) |w| {
            var bits = non_null[w];
            if (bits == 0) continue;
            const base = w * 64;
            var hit_w: u64 = 0;
            while (bits != 0) : (bits &= bits - 1) {
                const i: u6 = @intCast(@ctz(bits));
                const code = codes[base + i];
                const bit: u64 = (dict_mask[code >> 6] >> @as(u6, @truncate(code))) & 1;
                hit_w |= bit << i;
            }
            out_win[w] |= hit_w;
        }
        return;
    }

    // Sparse dictionary: evaluate only on active non-null lanes.
    for (0..non_null.len) |w| {
        var bits = non_null[w];
        if (bits == 0) continue;
        const base = w * 64;
        var hit_w: u64 = 0;
        while (bits != 0) : (bits &= bits - 1) {
            const i: u6 = @intCast(@ctz(bits));
            const v = d_vals[codes[base + i]];
            const pass = if (desc)
                (if (strict_pos) cmp.evalOp(.gt, T, v, rhs_v) else cmp.evalOp(.ge, T, v, rhs_v))
            else
                (if (strict_pos) cmp.evalOp(.lt, T, v, rhs_v) else cmp.evalOp(.le, T, v, rhs_v));
            hit_w |= @as(u64, @intFromBool(pass)) << i;
        }
        out_win[w] |= hit_w;
    }
}

fn evalDictSplit(
    comptime T: type,
    d_vals: []const T,
    codes: []const u32,
    rhs_v: T,
    non_null: []const u64,
    chunk_len: usize,
    desc: bool,
    out_win: []u64,
    out_eq: []u64,
) bool {
    const active_count = countBits(non_null);
    if (d_vals.len <= active_count) {
        shapes.mark(.sort_topk_dict, active_count);
        const n_dict = d_vals.len;
        const d_words = cmp.wordCount(n_dict);
        var dict_all: [chunk_words]u64 = undefined;
        var dict_lt: [chunk_words]u64 = undefined;
        var dict_eq: [chunk_words]u64 = undefined;
        for (0..d_words) |w| dict_all[w] = cmp.fullMask(@min(64, n_dict - w * 64));
        if (desc)
            cmp.evalPlainSplit(.gt, T, d_vals, rhs_v, dict_all[0..d_words], dict_lt[0..d_words], dict_eq[0..d_words], n_dict)
        else
            cmp.evalPlainSplit(.lt, T, d_vals, rhs_v, dict_all[0..d_words], dict_lt[0..d_words], dict_eq[0..d_words], n_dict);

        var lt_hits: usize = 0;
        var eq_hits: usize = 0;
        var last_eq: u32 = 0;
        for (0..d_words) |w| {
            const base = w * 64;
            const rem = @min(64, n_dict - base);
            const m = cmp.fullMask(rem);
            const lw = dict_lt[w] & m;
            const ew = dict_eq[w] & m;
            lt_hits += @popCount(lw);
            const c_eq = @popCount(ew);
            eq_hits += c_eq;
            if (c_eq != 0) last_eq = @intCast(base + @ctz(ew));
        }
        if (lt_hits == 0 and eq_hits == 0) {
            @memset(out_eq, 0);
            return false;
        }
        if (lt_hits == n_dict) {
            for (0..non_null.len) |w| {
                out_win[w] |= non_null[w];
                out_eq[w] = 0;
            }
            return false;
        }
        if (eq_hits == n_dict) {
            @memcpy(out_eq, non_null);
            return true;
        }
        if (lt_hits == 0 and eq_hits == 1) {
            @memset(out_eq, 0);
            mapCodeEq(codes, last_eq, false, non_null, chunk_len, out_eq);
            var any: u64 = 0;
            for (out_eq) |w| any |= w;
            return any != 0;
        }
        var any_eq: u64 = 0;
        for (0..non_null.len) |w| {
            var bits = non_null[w];
            if (bits == 0) {
                out_eq[w] = 0;
                continue;
            }
            const base = w * 64;
            var lt_w: u64 = 0;
            var eq_w: u64 = 0;
            while (bits != 0) : (bits &= bits - 1) {
                const i: u6 = @intCast(@ctz(bits));
                const code = codes[base + i];
                const cw = code >> 6;
                const cb: u6 = @truncate(code);
                lt_w |= ((dict_lt[cw] >> cb) & 1) << i;
                eq_w |= ((dict_eq[cw] >> cb) & 1) << i;
            }
            out_win[w] |= lt_w;
            out_eq[w] = eq_w;
            any_eq |= eq_w;
        }
        return any_eq != 0;
    }

    const want_ord: std.math.Order = if (desc) .gt else .lt;
    var any_eq: u64 = 0;
    for (0..non_null.len) |w| {
        var bits = non_null[w];
        if (bits == 0) {
            out_eq[w] = 0;
            continue;
        }
        const base = w * 64;
        var lt_w: u64 = 0;
        var eq_w: u64 = 0;
        while (bits != 0) : (bits &= bits - 1) {
            const i: u6 = @intCast(@ctz(bits));
            const ord = cmp.orderScalar(T, d_vals[codes[base + i]], rhs_v);
            lt_w |= @as(u64, @intFromBool(ord == want_ord)) << i;
            eq_w |= @as(u64, @intFromBool(ord == .eq)) << i;
        }
        out_win[w] |= lt_w;
        out_eq[w] = eq_w;
        any_eq |= eq_w;
    }
    return any_eq != 0;
}

fn FastKeyCmp(comptime T: type) type {
    return struct {
        k0: []const T,
        desc0: bool,
        rest_keys: []const C.SortKey,
        rest_cols: []const C.Column,
        start: usize,
        told: []const C.Position,

        inline fn before(self: @This(), a: u16, b: u16) bool {
            const ord = cmp.orderScalar(T, self.k0[a], self.k0[b]);
            if (ord != .eq) return if (self.desc0) ord == .gt else ord == .lt;
            if (self.rest_keys.len > 0) {
                const rest_ord = order(
                    self.rest_keys,
                    .{ .columns = self.rest_cols },
                    self.start + a,
                    .{ .columns = self.rest_cols },
                    self.start + b,
                );
                if (rest_ord != .eq) return rest_ord == .lt;
            }
            return earlier(self.told, a, b);
        }
    };
}

const GenericCandCmp = struct {
    plan_keys: []const C.SortKey,
    key_cols: []const C.Column,
    start: usize,
    told: []const C.Position,

    fn before(self: @This(), a: u16, b: u16) bool {
        const ord = order(
            self.plan_keys,
            .{ .columns = self.key_cols },
            self.start + a,
            .{ .columns = self.key_cols },
            self.start + b,
        );
        if (ord != .eq) return ord == .lt;
        return earlier(self.told, a, b);
    }
};

/// Which of two lanes in a chunk stands first. `told`: `Tile.positions` from the chunk on.
inline fn earlier(told: []const C.Position, a: u16, b: u16) bool {
    return if (told.len == 0) a < b else told[a].before(told[b]);
}

/// Partition `cands` in place so `cands[0..cap]` holds the exact best `cap` chunk-relative lanes by
/// `(keys, position)` without copying any row data. Because all `cands` are distinct rows of one tile, `c.before` is a
/// strict total order.
fn selectTopK(slice: []u16, cap: usize, c: anytype) void {
    std.debug.assert(cap > 0 and cap < slice.len);
    var lo: usize = 0;
    var hi: usize = slice.len;
    var depth: usize = 20;
    while (hi - lo > 1) {
        if (depth == 0) {
            const SortCtx = struct {
                inner: @TypeOf(c),
                fn lt(ctx: @This(), x: u16, y: u16) bool {
                    return ctx.inner.before(x, y);
                }
            };
            std.mem.sortUnstable(u16, slice[lo..hi], SortCtx{ .inner = c }, SortCtx.lt);
            return;
        }
        depth -= 1;

        const mid = lo + (hi - lo) / 2;
        const last = hi - 1;
        if (c.before(slice[mid], slice[lo])) std.mem.swap(u16, &slice[lo], &slice[mid]);
        if (c.before(slice[last], slice[lo])) std.mem.swap(u16, &slice[lo], &slice[last]);
        if (c.before(slice[last], slice[mid])) std.mem.swap(u16, &slice[mid], &slice[last]);
        if (hi - lo <= 3) return;

        const pivot = slice[mid];
        std.mem.swap(u16, &slice[mid], &slice[last - 1]);
        var i = lo;
        var j = last - 1;
        while (true) {
            i += 1;
            while (c.before(slice[i], pivot)) : (i += 1) {}
            j -= 1;
            while (c.before(pivot, slice[j])) : (j -= 1) {}
            if (i >= j) break;
            std.mem.swap(u16, &slice[i], &slice[j]);
        }
        std.mem.swap(u16, &slice[i], &slice[last - 1]);
        if (i == cap or i + 1 == cap) return;
        if (i < cap) {
            lo = i + 1;
        } else {
            hi = i;
        }
    }
}

fn chooseBest(
    plan_keys: []const C.SortKey,
    key_cols: []const C.Column,
    chunk_start: usize,
    chunk_len: usize,
    cands: []u16,
    cap: usize,
    told: []const C.Position,
) void {
    const col0 = key_cols[0];
    if (col0.valid.len == 0) {
        switch (col0.data) {
            .int => |vals| {
                selectTopK(cands, cap, FastKeyCmp(i64){
                    .k0 = vals[chunk_start..][0..chunk_len],
                    .desc0 = plan_keys[0].direction == .desc,
                    .rest_keys = plan_keys[1..],
                    .rest_cols = key_cols[1..],
                    .start = chunk_start,
                    .told = told,
                });
                return;
            },
            .double => |vals| {
                selectTopK(cands, cap, FastKeyCmp(f64){
                    .k0 = vals[chunk_start..][0..chunk_len],
                    .desc0 = plan_keys[0].direction == .desc,
                    .rest_keys = plan_keys[1..],
                    .rest_cols = key_cols[1..],
                    .start = chunk_start,
                    .told = told,
                });
                return;
            },
            else => {},
        }
    }
    selectTopK(cands, cap, GenericCandCmp{
        .plan_keys = plan_keys,
        .key_cols = key_cols,
        .start = chunk_start,
        .told = told,
    });
}

fn checkSchema(schema: C.Schema, cols: []const C.Column) error{SchemaMismatch}!void {
    if (cols.len != schema.len) return error.SchemaMismatch;
    for (schema, cols) |f, col| {
        if (f.lane() != rows.columnType(col)) return error.SchemaMismatch;
    }
}

pub const SortStore = struct {
    const Reply = stage.Reply(@This());
    allocator: Allocator,
    schema: C.Schema,
    plan: C.SortPlan,
    /// How many rows are wanted, those that OFFSET skips included.
    cap: usize,
    evaluator: C.Evaluator,
    workers: []Worker,
    /// The product: one block for each column of a tile.
    sorted: Scratch,

    // For a read that goes best first, under the lock:
    lock: std.Io.Mutex = .init,
    /// The visits before this one are all in, and `first` holds the best rows of them together.
    next: u64 = 0,
    first: Held,
    /// What visit `next` and those after it brought, as far as they have ended.
    waiting: std.ArrayList(?Visit) = .empty,
    /// Nothing more counts: there was enough, or putting visits together failed halfway. Doing that again could count
    /// rows twice.
    enough: bool = false,
    broken: bool = false,
    /// Latest `first.gen` visible to workers so out-of-order workers can pick up a settled floor on their next tile.
    cutoff_gen: std.atomic.Value(u32) = .init(0),
    /// Rows offered from settled visits into `first`, counted in tests only.
    test_settled_rows: if (builtin.is_test) usize else void = if (builtin.is_test) 0 else {},

    const Visit = struct { held: Held, rest: C.Rest };

    pub const Worker = struct {
        shared: *SortStore,
        held: Held,
        scratch: Scratch,
        /// Settled `cap`-th best key and position from `shared.first` as of `floor_gen`, used until `held.best` fills.
        floor_keys: ?rows.RowSet = null,
        floor_pos: C.Position = .{ .segment = 0, .row = 0 },
        floor_gen: u32 = 0,

        fn dropFloor(w: *Worker) void {
            if (w.floor_keys) |*keys| keys.deinit();
            w.floor_keys = null;
            w.floor_gen = 0;
        }

        fn refreshFloor(w: *Worker) void {
            const s = w.shared;
            const cap = s.cap;
            if (cap == 0 or !s.first.best or s.first.gen == w.floor_gen) return;
            const first_keys = &(s.first.keys orelse return);
            var next_keys = rows.RowSet.initLike(s.allocator, first_keys) catch return;
            next_keys.appendFrom(.{ .set = first_keys }, cap - 1) catch {
                next_keys.deinit();
                return;
            };
            w.dropFloor();
            w.floor_keys = next_keys;
            w.floor_pos = s.first.rows.positions.items[cap - 1];
            w.floor_gen = s.first.gen;
        }

        pub fn tile(w: *Worker, input: C.Tile) !Reply {
            const s = w.shared;
            if (input.len == 0 or s.cap == 0) return .{};
            try checkSchema(s.schema, input.columns);

            w.scratch.clear();
            const lease: C.Lease = .{ .allocator = w.scratch.allocator(), .bytes = 0 };
            const keys = try lease.allocator.alloc(C.Column, s.plan.keys.len);
            for (s.plan.keys, keys) |key, *column| column.* = try s.evaluator.eval(key.expr, input, lease);
            const held = &w.held;
            if (held.keys == null and keys.len > 0) held.keys = try .initColumns(s.allocator, keys);

            const cap = s.cap;
            if (keys.len == 0) {
                for (0..input.len) |r| if (C.isSet(input.keep, r)) {
                    try held.offer(s, .{ .columns = input.columns }, .{ .columns = keys }, r, try input.position(r));
                };
                if (!held.best and held.rows.len >= cap) try held.keepBest(s);
                return .{};
            }

            if (!held.best and w.floor_gen != s.cutoff_gen.load(.acquire)) {
                s.lock.lockUncancelable(futex_io);
                defer s.lock.unlock(futex_io);
                if (!s.enough and !s.broken) w.refreshFloor();
            }

            var chunk_start: usize = 0;
            while (chunk_start < input.len) : (chunk_start += chunk_rows) {
                const chunk_len = @min(chunk_rows, input.len - chunk_start);
                const words = cmp.wordCount(chunk_len);
                const word_start = chunk_start / 64;

                var chunk_keep: [chunk_words]u64 = undefined;
                var any_kept: u64 = 0;
                if (input.keep.len == 0) {
                    for (0..words) |w_idx| {
                        const m = cmp.fullMask(@min(64, chunk_len - w_idx * 64));
                        chunk_keep[w_idx] = m;
                        any_kept |= m;
                    }
                } else {
                    for (0..words) |w_idx| {
                        const m = input.keep[word_start + w_idx];
                        chunk_keep[w_idx] = m;
                        any_kept |= m;
                    }
                }
                if (any_kept == 0) continue;

                // Match per-kept-lane u64 overflow checking before pruning any lane.
                if (input.first > std.math.maxInt(u64) - @as(u64, chunk_start + chunk_len - 1)) {
                    var wi = words;
                    while (wi > 0) {
                        wi -= 1;
                        if (chunk_keep[wi] != 0) {
                            const last_bit: usize = 63 - @clz(chunk_keep[wi]);
                            _ = try std.math.add(u64, input.first, chunk_start + wi * 64 + last_bit);
                            break;
                        }
                    }
                }

                var win: [chunk_words]u64 = undefined;
                if (held.best) {
                    shapes.mark(.sort_topk_bulk, chunk_len);
                    const cutoff_pos = held.rows.positions.items[cap - 1];
                    const chunk_first_pos: C.Position = .{ .segment = input.segment, .row = input.first + chunk_start };
                    // Rows that say themselves where they stand can come from before the first one of their chunk.
                    const strict_pos = input.positions.len == 0 and cutoff_pos.before(chunk_first_pos);
                    filterChunk(
                        s.plan.keys,
                        keys,
                        &held.keys.?,
                        cap - 1,
                        chunk_start,
                        chunk_len,
                        chunk_keep[0..words],
                        strict_pos,
                        win[0..words],
                    );
                } else if (w.floor_keys) |*floor| {
                    shapes.mark(.sort_topk_bulk, chunk_len);
                    const chunk_first_pos: C.Position = .{ .segment = input.segment, .row = input.first + chunk_start };
                    const strict_pos = input.positions.len == 0 and w.floor_pos.before(chunk_first_pos);
                    filterChunk(
                        s.plan.keys,
                        keys,
                        floor,
                        0,
                        chunk_start,
                        chunk_len,
                        chunk_keep[0..words],
                        strict_pos,
                        win[0..words],
                    );
                } else {
                    @memcpy(win[0..words], chunk_keep[0..words]);
                }

                var any_win: u64 = 0;
                for (0..words) |wi| any_win |= win[wi];
                if (any_win == 0) continue;

                try @call(.never_inline, offerChunkWinners, .{
                    held,
                    s,
                    input,
                    keys,
                    chunk_start,
                    chunk_len,
                    win[0..words],
                    cap,
                });
            }
            return .{};
        }

        fn offerChunkWinners(
            held: *Held,
            s: *const SortStore,
            input: C.Tile,
            keys: []const C.Column,
            chunk_start: usize,
            chunk_len: usize,
            win: []const u64,
            cap: usize,
        ) !void {
            const win_count = countBits(win);
            if (win_count > cap) {
                shapes.mark(.sort_topk_choose, win_count);
                var cands: [chunk_rows]u16 = undefined;
                var n_cands: usize = 0;
                for (win, 0..) |w_bits, wi| {
                    var bits = w_bits;
                    const base: u16 = @intCast(wi * 64);
                    while (bits != 0) : (bits &= bits - 1) {
                        cands[n_cands] = base + @as(u16, @intCast(@ctz(bits)));
                        n_cands += 1;
                    }
                }
                const told = if (input.positions.len > 0) input.positions[chunk_start..] else input.positions;
                chooseBest(s.plan.keys, keys, chunk_start, chunk_len, cands[0..n_cands], cap, told);
                for (cands[0..cap]) |off| {
                    const r = chunk_start + off;
                    try held.offer(s, .{ .columns = input.columns }, .{ .columns = keys }, r, try input.position(r));
                }
            } else {
                for (win, 0..) |w_bits, wi| {
                    var bits = w_bits;
                    const base = chunk_start + wi * 64;
                    while (bits != 0) : (bits &= bits - 1) {
                        const r = base + @as(usize, @intCast(@ctz(bits)));
                        try held.offer(s, .{ .columns = input.columns }, .{ .columns = keys }, r, try input.position(r));
                    }
                }
            }
            if (!held.best and held.rows.len >= cap) try held.keepBest(s);
        }

        pub fn endSegment(w: *Worker, segment: u64, rest: ?C.Rest) !Reply {
            const s = w.shared;
            const r = rest orelse return .{};
            s.lock.lockUncancelable(futex_io);
            defer s.lock.unlock(futex_io);
            if (s.enough or s.broken) return .{};
            const n: usize = @intCast(segment - s.next);
            while (s.waiting.items.len <= n) try s.waiting.append(s.allocator, null);
            if (w.held.rows.len == 0) {
                s.waiting.items[n] = .{ .held = .{ .rows = .{ .allocator = s.allocator, .cols = &.{} } }, .rest = r };
            } else {
                const fresh: Held = try .init(s);
                s.waiting.items[n] = .{ .held = w.held, .rest = r };
                w.held = fresh;
            }
            // A visit that found no room to wait here fails alone. Those before it may still be enough.
            errdefer s.broken = true;
            const enough = try s.settle();
            if (enough == null) w.refreshFloor();
            return .{ .enough = enough };
        }
    };

    /// Put together what is in without a gap. The answer is the last visit that matters, once that is certain.
    fn settle(s: *SortStore) !?u64 {
        defer if (s.first.best and !s.enough) s.cutoff_gen.store(s.first.gen, .release);
        const cap = s.cap;
        while (s.waiting.items.len > 0) {
            const visit = if (s.waiting.items[0]) |*visit| visit else return null;
            const first = &s.first;
            const more = &visit.held;
            if (comptime builtin.is_test) s.test_settled_rows += more.rows.len;
            if (first.keys == null) if (more.keys) |*keys| {
                first.keys = try .initLike(s.allocator, keys);
            };
            for (0..more.rows.len) |r|
                try first.offer(s, .{ .set = &more.rows }, more.keySource(), r, more.rows.positions.items[r]);
            if (cap > 0 and !first.best and first.rows.len >= cap) try first.keepBest(s);
            const best = visit.rest.best;
            visit.held.deinit();
            _ = s.waiting.orderedRemove(0);
            s.next += 1;
            // A row that is equal in the first key could still come first by another key, or by its place in the file.
            if (best) |column| if (cap > 0 and first.best and s.plan.keys.len > 0) {
                const b = rows.value(column, 0);
                if (orderBy(s.plan.keys[0], first.keys.?.value(0, cap - 1), b) != .lt) {
                    if (first.rows.len <= cap) continue;
                    const extra = first.rows.len - cap;
                    // At most `extra` uncompacted rows can beat `b`; `cap` total rows can beat `b` only if
                    // `first[cap - extra - 1] < b` (or `extra >= cap`, possible when `cap < min_slack`).
                    if (extra < cap and orderBy(s.plan.keys[0], first.keys.?.value(0, cap - extra - 1), b) != .lt) continue;
                    try first.keepBest(s);
                    if (orderBy(s.plan.keys[0], first.keys.?.value(0, cap - 1), b) != .lt) continue;
                }
                s.enough = true;
                s.freeWaiting();
                return s.next - 1;
            };
        }
        return null;
    }

    fn freeWaiting(s: *SortStore) void {
        for (s.waiting.items) |*visit| if (visit.*) |*one| one.held.deinit();
        s.waiting.clearAndFree(s.allocator);
    }

    pub fn seal(s: *SortStore) !C.Outcome {
        const a = s.allocator;
        // Once there was enough, what the workers still hold comes from segments that don't count.
        if (s.enough) for (s.workers) |*w| w.held.clear();
        var total = s.first.rows.len;
        for (s.workers) |*w| total += w.held.rows.len;
        const refs = try a.alloc(Ref, total);
        defer a.free(refs);
        var n: usize = 0;
        for (0..s.workers.len + 1) |i| {
            const held = if (i < s.workers.len) &s.workers[i].held else &s.first;
            for (0..held.rows.len) |r| {
                refs[n] = .{ .held = held, .row = r };
                n += 1;
            }
        }
        std.mem.sortUnstable(Ref, refs, @as(*const SortStore, s), Ref.before);
        const from = @min(s.plan.offset, refs.len);
        const wanted = refs[from..@min(refs.len, s.cap)];

        // The keys have done their work, and the tiles need the room.
        for (s.workers) |*w| {
            dropKeys(&w.held);
            w.dropFloor();
            w.scratch.release();
        }
        dropKeys(&s.first);

        const arena = s.sorted.allocator();
        const tiles = try arena.alloc(C.Tile, std.math.divCeil(usize, wanted.len, tile_rows) catch unreachable);
        for (tiles, 0..) |*tile, i| {
            const at = i * tile_rows;
            const slice = wanted[at..@min(at + tile_rows, wanted.len)];
            const columns = try arena.alloc(C.Column, s.schema.len);
            for (s.schema, columns, 0..) |field, *column, slot| {
                column.* = try rows.columnFrom(arena, field.lane(), slice.len, Picked{ .refs = slice, .slot = slot }, true);
            }
            tile.* = .{ .columns = columns, .len = slice.len, .first = at };
        }
        for (s.workers) |*w| w.held.clear();
        s.first.clear();
        return .{ .sealed = .{ .rows = .{ .tiles = tiles } } };
    }

    const Picked = struct {
        refs: []const Ref,
        slot: usize,

        pub fn at(p: Picked, i: usize) ?rows.Value {
            return p.refs[i].held.rows.value(p.slot, p.refs[i].row);
        }
    };

    fn dropKeys(held: *Held) void {
        if (held.keys) |*keys| keys.deinit();
        held.keys = null;
    }

    pub fn deinit(s: *SortStore) void {
        const a = s.allocator;
        for (s.workers) |*w| {
            w.held.deinit();
            w.dropFloor();
            w.scratch.deinit();
        }
        s.freeWaiting();
        s.first.deinit();
        a.free(s.workers);
        s.sorted.deinit();
        a.destroy(s);
    }
};

pub fn start(
    step: C.Step,
    _: []const C.Product,
    lease: C.Lease,
    workers: usize,
    evaluator: C.Evaluator,
) anyerror!C.RunningStep {
    const plan = switch (step.op) {
        .sort => |s| s,
        else => return error.InvalidStepOp,
    };
    if (workers == 0) return error.InvalidWorkers;
    const a = lease.allocator;
    const s = try a.create(SortStore);
    errdefer a.destroy(s);
    s.* = .{
        .allocator = a,
        .schema = step.schema,
        .plan = plan,
        .cap = plan.offset +| (plan.limit orelse return error.InvalidStepOp),
        .evaluator = evaluator,
        .workers = &.{},
        .sorted = .init(a, 0),
        .first = undefined,
    };
    s.first = try .init(s);
    errdefer s.first.deinit();
    const list = try a.alloc(SortStore.Worker, workers);
    errdefer a.free(list);
    var made: usize = 0;
    errdefer for (list[0..made]) |*w| w.held.deinit();
    for (list) |*w| {
        w.* = .{ .shared = s, .held = try .init(s), .scratch = .of(a, lease.bytes, workers) };
        made += 1;
    }
    s.workers = list;
    return stage.running(SortStore, s);
}

// ---------------------------------------------------------------------------
// Tests: ordered sort (multi-tile, out-of-order segments, NULLs, ties, dicts,
// computed key, limit/offset), bounded top-N memory & compaction under tight
// budget, key-less CTE materialization in Position order, empty input, and OOM.
// ---------------------------------------------------------------------------

const ColEval = struct {
    fn eval(_: *const anyopaque, id: C.ProgramId, tile: C.Tile, scratch: C.Lease) anyerror!C.Column {
        if (id == C.ProgramId.of(99)) {
            const src = tile.columns[0];
            const out = try scratch.allocator.alloc(i64, tile.len);
            for (src.data.int, out) |v, *o| o.* = -v;
            return .{ .valid = src.valid, .data = .{ .int = out } };
        }
        return tile.columns[id.index()];
    }
};
const col_eval: C.Evaluator = .{ .ctx = &col_eval, .evaluate = ColEval.eval };

fn runSortScenario(a: Allocator) !void {
    const schema = [_]C.Field{
        .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "tag", .meaning = .text, .nullable = true },
        .{ .name = "v", .meaning = .{ .float = .f64 }, .nullable = true },
    };
    const keys = [_]C.SortKey{
        .{ .expr = .of(0), .direction = .desc, .nulls = .last },
        .{ .expr = .of(1), .direction = .asc, .nulls = .first },
    };
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = 5, .offset = 1 } },
    };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 3, col_eval);
    defer st.deinit(st.ctx);

    // Feed segment 2 BEFORE segment 0 to prove tie-breaking uses tile.segment, not arrival order.
    const t2_k = [_]i64{ 10, 5 };
    const t2_tag = [_]C.Text{ "beta", "delta" };
    const t2_v = [_]f64{ 5.0, 6.0 };
    const t2_cols = [_]C.Column{
        .{ .data = .{ .int = &t2_k } },
        .{ .data = .{ .bytes = &t2_tag } },
        .{ .data = .{ .double = &t2_v } },
    };
    const w2 = st.worker(st.ctx, 2);
    _ = try w2.tile(w2.ctx, .{ .columns = &t2_cols, .len = 2, .segment = 2, .first = 0 });

    const dict1 = [_]C.Text{ "alpha", "gamma" };
    const t1_k = [_]i64{ 20, 10, 20 };
    const t1_tag_codes = [_]u32{ 1, 0, 0 };
    const t1_v = [_]f64{ 2.0, 3.0, 4.0 };
    const t1_cols = [_]C.Column{
        .{ .data = .{ .int = &t1_k } },
        .{ .data = .{ .dictionary = .{ .values = .{ .bytes = &dict1 }, .codes = &t1_tag_codes } } },
        .{ .data = .{ .double = &t1_v } },
    };
    const w1 = st.worker(st.ctx, 1);
    _ = try w1.tile(w1.ctx, .{ .columns = &t1_cols, .len = 3, .segment = 1, .first = 0 });

    const dict0 = [_]C.Text{ "beta", "alpha" };
    const t0_k = [_]i64{ 10, 999, 10, 0 };
    const t0_k_valid = [_]u64{0b0111};
    const t0_tag_codes = [_]u32{ 0, 1, 1, 0 };
    const t0_tag_valid = [_]u64{0b1011};
    const t0_v = [_]f64{ 1.5, 9.9, -0.0, std.math.nan(f64) };
    const t0_keep = [_]u64{0b1101};
    const t0_cols = [_]C.Column{
        .{ .valid = &t0_k_valid, .data = .{ .int = &t0_k } },
        .{ .valid = &t0_tag_valid, .data = .{ .dictionary = .{ .values = .{ .bytes = &dict0 }, .codes = &t0_tag_codes } } },
        .{ .data = .{ .double = &t0_v } },
    };
    const w0 = st.worker(st.ctx, 0);
    _ = try w0.tile(w0.ctx, .{ .columns = &t0_cols, .len = 4, .segment = 0, .first = 0, .keep = &t0_keep });

    const out = try st.seal(st.ctx);
    const tiles = out.sealed.rows.tiles;
    try std.testing.expectEqual(@as(usize, 1), tiles.len);
    const t = tiles[0];
    try std.testing.expectEqual(@as(usize, 5), t.len);
    try std.testing.expectEqualSlices(i64, &.{ 20, 10, 10, 10, 10 }, t.columns[0].data.int);
    try std.testing.expectEqualStrings("gamma", t.columns[1].data.bytes[0]);
    try std.testing.expect(!rows.valid(t.columns[1].valid, 1));
    try std.testing.expectEqualStrings("alpha", t.columns[1].data.bytes[2]);
    try std.testing.expectEqualStrings("beta", t.columns[1].data.bytes[3]);
    try std.testing.expectEqualStrings("beta", t.columns[1].data.bytes[4]);
    try std.testing.expectEqual(@as(f64, 1.5), t.columns[2].data.double[3]);
    try std.testing.expectEqual(@as(f64, 5.0), t.columns[2].data.double[4]);
}

test "sort: ordered multi-tile, out-of-order segments, NULLs, ties, dicts, limit/offset, and OOM" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runSortScenario, .{});
}

fn runBoundedCompactionScenario(a: Allocator) !void {
    const schema = [_]C.Field{
        .{ .name = "k", .meaning = .{ .int = .{} } },
        .{ .name = "s", .meaning = .text },
    };
    const keys = [_]C.SortKey{.{ .expr = .of(0), .direction = .desc, .nulls = .last }};
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = 5, .offset = 2 } },
    };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, 1, col_eval);
    defer st.deinit(st.ctx);
    const w = st.worker(st.ctx, 0);

    // Feed 200 ascending rows (adversarial for DESC) across 4 tiles so compaction runs multiple times.
    var ks: [50]i64 = undefined;
    var ss: [50]C.Text = undefined;
    var bufs: [50][16]u8 = undefined;
    for (0..4) |ti| {
        for (0..50) |j| {
            const u: usize = ti * 50 + j;
            const v: i64 = @intCast(u);
            ks[j] = v;
            ss[j] = std.fmt.bufPrint(&bufs[j], "row_{d:0>4}", .{u}) catch unreachable;
        }
        const cols = [_]C.Column{
            .{ .data = .{ .int = &ks } },
            .{ .data = .{ .bytes = &ss } },
        };
        _ = try w.tile(w.ctx, .{ .columns = &cols, .len = 50, .segment = @intCast(ti), .first = 0 });
    }
    const out = try st.seal(st.ctx);
    const t = out.sealed.rows.tiles[0];
    try std.testing.expectEqual(@as(usize, 5), t.len);
    try std.testing.expectEqualSlices(i64, &.{ 197, 196, 195, 194, 193 }, t.columns[0].data.int);
    try std.testing.expectEqualStrings("row_0197", t.columns[1].data.bytes[0]);
    try std.testing.expectEqualStrings("row_0193", t.columns[1].data.bytes[4]);
}

test "sort: bounded top-N compaction OOM safety" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runBoundedCompactionScenario, .{});
}

/// Counts what is out, and the most that ever was.
const Tracked = struct {
    inner: Allocator,
    live: usize = 0,
    peak: usize = 0,

    fn allocator(self: *@This()) Allocator {
        return .{ .ptr = self, .vtable = &.{
            .alloc = allocFn,
            .resize = resizeFn,
            .remap = remapFn,
            .free = freeFn,
        } };
    }
    fn allocFn(ctx: *anyopaque, n: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        const p = self.inner.rawAlloc(n, alignment, ra) orelse return null;
        self.live += n;
        if (self.live > self.peak) self.peak = self.live;
        return p;
    }
    fn resizeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) bool {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        if (!self.inner.rawResize(buf, alignment, new_len, ra)) return false;
        self.live = self.live - buf.len + new_len;
        if (self.live > self.peak) self.peak = self.live;
        return true;
    }
    fn remapFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        const p = self.inner.rawRemap(buf, alignment, new_len, ra) orelse return null;
        self.live = self.live - buf.len + new_len;
        if (self.live > self.peak) self.peak = self.live;
        return p;
    }
    fn freeFn(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *@This() = @ptrCast(@alignCast(ctx));
        self.live -= buf.len;
        self.inner.rawFree(buf, alignment, ra);
    }
};

test "sort: bounded top-N keeps memory tiny over 100k rows with ties across segments" {
    var tracked: Tracked = .{ .inner = std.testing.allocator };
    const schema = [_]C.Field{
        .{ .name = "k", .meaning = .{ .int = .{} } },
        .{ .name = "id", .meaning = .{ .int = .{} } },
        .{ .name = "payload", .meaning = .text },
    };
    const keys = [_]C.SortKey{.{ .expr = .of(0), .direction = .desc, .nulls = .last }};
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = 5, .offset = 0 } },
    };
    const st = try start(step, &.{}, .{ .allocator = tracked.allocator(), .bytes = 1 << 20 }, 2, col_eval);
    defer st.deinit(st.ctx);

    // 100,000 rows (400 tiles x 250) with 64-byte text payloads (~8 MB raw if kept whole).
    // Equal top keys (k = 99999) appear in segments 10, 50, 200 (fed out of order).
    var ks: [250]i64 = undefined;
    var ids: [250]i64 = undefined;
    var ps: [250]C.Text = undefined;
    const blob: [64]u8 = @splat('x');
    for (0..400) |ti| {
        const seg = 399 - ti; // reverse segment arrival order
        for (0..250) |j| {
            const id: i64 = @intCast(seg * 250 + j);
            ks[j] = if ((seg == 10 and j == 3) or (seg == 50 and j == 7) or (seg == 200 and j == 1))
                99999
            else
                @mod(id * 2654435761, 90000);
            ids[j] = id;
            ps[j] = &blob;
        }
        const cols = [_]C.Column{
            .{ .data = .{ .int = &ks } },
            .{ .data = .{ .int = &ids } },
            .{ .data = .{ .bytes = &ps } },
        };
        const w = st.worker(st.ctx, ti % 2);
        _ = try w.tile(w.ctx, .{ .columns = &cols, .len = 250, .segment = @intCast(seg), .first = 0 });
    }

    const out = try st.seal(st.ctx);
    const t = out.sealed.rows.tiles[0];
    try std.testing.expectEqual(@as(usize, 5), t.len);
    // Top 3 must be the 3 tied k=99999 rows in ascending Position order (seg 10, 50, 200).
    try std.testing.expectEqualSlices(i64, &.{ 99999, 99999, 99999 }, t.columns[0].data.int[0..3]);
    try std.testing.expectEqualSlices(i64, &.{ 10 * 250 + 3, 50 * 250 + 7, 200 * 250 + 1 }, t.columns[1].data.int[0..3]);
    // Peak memory across 100k rows (~8 MB raw) must stay well under 256 KB.
    try std.testing.expect(tracked.peak < 256 * 1024);
}

test "sort: computed key via Evaluator, limit 0, offset past end, and empty input" {
    const schema = [_]C.Field{.{ .name = "k", .meaning = .{ .int = .{} } }};
    const keys = [_]C.SortKey{.{ .expr = .of(99), .direction = .asc, .nulls = .last }};
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = 10 } },
    };

    // Empty input
    {
        const st = try start(step, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 2, col_eval);
        defer st.deinit(st.ctx);
        try std.testing.expectEqual(@as(usize, 0), (try st.seal(st.ctx)).sealed.rows.tiles.len);
    }

    // Computed key (-k ASC == k DESC)
    {
        const st = try start(step, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 1, col_eval);
        defer st.deinit(st.ctx);
        const w = st.worker(st.ctx, 0);
        const ks = [_]i64{ 3, 1, 9, 2 };
        _ = try w.tile(w.ctx, .{ .columns = &.{.{ .data = .{ .int = &ks } }}, .len = 4 });
        const out = try st.seal(st.ctx);
        try std.testing.expectEqualSlices(i64, &.{ 9, 3, 2, 1 }, out.sealed.rows.tiles[0].columns[0].data.int);
    }

    // Offset past end seals empty rows
    {
        const s_off: C.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = &schema, .op = .{ .sort = .{ .keys = &keys, .limit = 5, .offset = 10 } } };
        const st = try start(s_off, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 1, col_eval);
        defer st.deinit(st.ctx);
        const ks = [_]i64{ 1, 2, 3 };
        _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{ .columns = &.{.{ .data = .{ .int = &ks } }}, .len = 3 });
        try std.testing.expectEqual(@as(usize, 0), (try st.seal(st.ctx)).sealed.rows.tiles.len);
    }

    // Ordered sort with limit = 0 seals empty rows
    {
        const s0: C.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = &schema, .op = .{ .sort = .{ .keys = &keys, .limit = 0 } } };
        const st = try start(s0, &.{}, .{ .allocator = std.testing.allocator, .bytes = 4096 }, 2, col_eval);
        defer st.deinit(st.ctx);
        const ks = [_]i64{ 1, 2 };
        _ = try st.worker(st.ctx, 0).tile(st.worker(st.ctx, 0).ctx, .{ .columns = &.{.{ .data = .{ .int = &ks } }}, .len = 2 });
        try std.testing.expectEqual(@as(usize, 0), (try st.seal(st.ctx)).sealed.rows.tiles.len);
    }
}

// ---- reading best first ----

/// A segment as a reader that goes best first hands it over: `place` is where it stands in the file, `rest` the best
/// value that its footers promise for all segments after it.
const Stop = struct { place: u64, values: []const ?i64, rest: ?i64 };

const Early = struct { rows: []const i64, enough: ?u64 };

/// The first rows by value, and by place where that is equal. The segments end in the order `ends`, each at the worker
/// that comes with it. A row's second column says where it was in the file: its segment times 100, and its row.
fn firstOf(a: Allocator, plan: C.SortPlan, visits: []const Stop, ends: []const usize, workers: usize) !Early {
    const schema: C.Schema = &.{ .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = true }, .{ .name = "at", .meaning = .{ .int = .{} } } };
    const step: C.Step = .{ .relation = .of(0), .inputs = &.{}, .schema = schema, .op = .{ .sort = plan } };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, workers, col_eval);
    defer st.deinit(st.ctx);
    var enough: ?u64 = null;
    for (ends) |n| {
        const reply = try give(st, &visits[n], n, n % workers);
        if (reply.enough) |last| {
            try std.testing.expectEqual(null, enough);
            enough = last;
        }
    }
    const tiles = (try st.seal(st.ctx)).sealed.rows.tiles;
    const found = if (tiles.len == 0) &.{} else tiles[0].columns[1].data.int;
    return .{ .rows = try std.testing.allocator.dupe(i64, found), .enough = enough };
}

/// The rows of visit `n`, a tile for each, and its end.
fn give(st: C.RunningStep, visit: *const Stop, n: usize, worker: usize) !C.Reply {
    const w = st.worker(st.ctx, worker);
    for (visit.values, 0..) |value, r| {
        const v = [1]i64{value orelse 0};
        const at = [1]i64{@intCast(visit.place * 100 + r)};
        const columns = [_]C.Column{
            .{ .valid = if (value == null) &.{0} else &.{}, .data = .{ .int = &v } },
            .{ .data = .{ .int = &at } },
        };
        _ = try w.tile(w.ctx, .{ .columns = &columns, .len = 1, .segment = visit.place, .first = r });
    }
    const best: ?C.Column = if (visit.rest) |*rest| .{ .data = .{ .int = rest[0..1] } } else null;
    return w.endSegment(w.ctx, n, .{ .best = best });
}

const smallest: []const C.SortKey = &.{.{ .expr = .of(0), .direction = .asc, .nulls = .last }};

fn expectFirst(plan: C.SortPlan, visits: []const Stop, ends: []const usize, want: []const i64, enough: ?u64) !void {
    for ([_]usize{ 1, 2, 3 }) |workers| {
        const got = try firstOf(std.testing.allocator, plan, visits, ends, workers);
        defer std.testing.allocator.free(got.rows);
        try std.testing.expectEqualSlices(i64, want, got.rows);
        try std.testing.expectEqual(enough, got.enough);
    }
}

test "sort: a footer that promises too little gives the same rows whichever worker was quick" {
    // The second segment holds a 1, though its footer says that nothing is under 10.
    const visits = [_]Stop{ .{ .place = 0, .values = &.{5}, .rest = 10 }, .{ .place = 1, .values = &.{1}, .rest = null } };
    const one: C.SortPlan = .{ .keys = smallest, .limit = 1 };
    try expectFirst(one, &visits, &.{ 0, 1 }, &.{0}, 0);
    try expectFirst(one, &visits, &.{ 1, 0 }, &.{0}, 0);
    // Two rows are wanted, so both count, and then what is there is what is true.
    const two: C.SortPlan = .{ .keys = smallest, .limit = 1, .offset = 1 };
    try expectFirst(two, &visits, &.{ 0, 1 }, &.{0}, null);
    try expectFirst(two, &visits, &.{ 1, 0 }, &.{0}, null);
}

test "sort: an equal value further on in the visits but earlier in the file comes first" {
    const visits = [_]Stop{
        .{ .place = 3, .values = &.{ 1, 7 }, .rest = 1 },
        .{ .place = 0, .values = &.{ 4, 1 }, .rest = 2 },
        .{ .place = 1, .values = &.{ 2, null }, .rest = null },
    };
    for ([_][3]usize{ .{ 0, 1, 2 }, .{ 0, 2, 1 }, .{ 1, 0, 2 }, .{ 1, 2, 0 }, .{ 2, 0, 1 }, .{ 2, 1, 0 } }) |ends| {
        try expectFirst(.{ .keys = smallest, .limit = 1 }, &visits, &ends, &.{1}, 1);
        try expectFirst(.{ .keys = smallest, .limit = 2 }, &visits, &ends, &.{ 1, 300 }, 1);
        try expectFirst(.{ .keys = smallest, .limit = 9 }, &visits, &ends, &.{ 1, 300, 100, 0, 301, 101 }, null);
    }
}

test "sort: with true footers, reading best first gives the rows that reading everything gives" {
    var prng: std.Random.DefaultPrng = .init(7);
    const random = prng.random();
    for (0..400) |_| {
        const key: C.SortKey = .{
            .expr = .of(0),
            .direction = if (random.boolean()) .asc else .desc,
            .nulls = if (random.boolean()) .first else .last,
        };
        const plan: C.SortPlan = .{
            .keys = &.{key},
            .limit = random.intRangeAtMost(usize, 1, 6),
            .offset = random.uintLessThan(usize, 3),
        };
        var values: [8][5]?i64 = undefined;
        var visits: [8]Stop = undefined;
        const n = random.intRangeAtMost(usize, 1, visits.len);
        for (visits[0..n], values[0..n], 0..) |*visit, *some, place| {
            for (some) |*v| v.* = if (random.uintLessThan(u8, 6) == 0) null else random.intRangeAtMost(i64, 0, 12);
            visit.* = .{ .place = place, .values = some[0..random.uintAtMost(usize, some.len)], .rest = null };
        }
        random.shuffle(Stop, visits[0..n]);
        // The best value after each, where the footers say. A NULL there is as good as not knowing.
        var best: ?rows.Value = null;
        var known = false;
        var i = n;
        while (i > 0) {
            i -= 1;
            visits[i].rest = if (known and best != null) best.?.int else null;
            for (visits[i].values) |v| {
                const one: ?rows.Value = if (v) |x| .{ .int = x } else null;
                if (!known or orderBy(key, one, best) == .lt) best = one;
                known = true;
            }
        }
        var ends: [8]usize = undefined;
        for (ends[0..n], 0..) |*end, at| end.* = at;
        const serial = try firstOf(std.testing.allocator, plan, visits[0..n], ends[0..n], 1);
        defer std.testing.allocator.free(serial.rows);
        random.shuffle(usize, ends[0..n]);
        try expectFirst(plan, visits[0..n], ends[0..n], serial.rows, serial.enough);
        for (visits[0..n]) |*visit| visit.rest = null;
        try expectFirst(plan, visits[0..n], ends[0..n], serial.rows, null);
    }
}

fn runEarly(a: Allocator) !void {
    const visits = [_]Stop{
        .{ .place = 1, .values = &.{ 3, 1, null }, .rest = 2 },
        .{ .place = 0, .values = &.{ 2, 5 }, .rest = 6 },
        .{ .place = 2, .values = &.{ 6, 7 }, .rest = null },
    };
    const got = try firstOf(a, .{ .keys = smallest, .limit = 2 }, &visits, &.{ 1, 2, 0 }, 2);
    std.testing.allocator.free(got.rows);
}

test "sort: running out of memory while segments wait for those before them leaves nothing behind" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runEarly, .{});
}

test "sort: what failed while visits were put together is not taken up again" {
    // Doing the first visit twice would find 1 and 1, and that nothing under 3 is left.
    const visits = [_]Stop{
        .{ .place = 0, .values = &.{ 1, 2 }, .rest = 3 },
        .{ .place = 1, .values = &.{4}, .rest = 5 },
        .{ .place = 2, .values = &.{6}, .rest = null },
    };
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &.{ .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = true }, .{ .name = "at", .meaning = .{ .int = .{} } } },
        .op = .{ .sort = .{ .keys = smallest, .limit = 2 } },
    };
    var fails: usize = 0;
    while (true) : (fails += 1) {
        var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{});
        const st = try start(step, &.{}, .{ .allocator = failing.allocator(), .bytes = 1 << 20 }, 2, col_eval);
        defer st.deinit(st.ctx);
        _ = try give(st, &visits[1], 1, 1);
        failing.fail_index = failing.alloc_index + fails;
        const failed = if (give(st, &visits[0], 0, 0)) |_| false else |_| true;
        if (!failed) break;
        failing.fail_index = std.math.maxInt(usize);
        try std.testing.expectEqual(null, (try give(st, &visits[2], 2, 1)).enough);
    }
    try std.testing.expect(fails > 5);
}

test "sort: a visit that finds no room to wait doesn't keep those before it from being enough" {
    const visits = [_]Stop{
        .{ .place = 0, .values = &.{ 1, 2 }, .rest = 3 },
        .{ .place = 1, .values = &.{4}, .rest = 5 },
        .{ .place = 2, .values = &.{6}, .rest = null },
    };
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &.{ .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = true }, .{ .name = "at", .meaning = .{ .int = .{} } } },
        .op = .{ .sort = .{ .keys = smallest, .limit = 1 } },
    };
    var fails: usize = 0;
    while (true) : (fails += 1) {
        var failing: std.testing.FailingAllocator = .init(std.testing.allocator, .{});
        const st = try start(step, &.{}, .{ .allocator = failing.allocator(), .bytes = 1 << 20 }, 2, col_eval);
        defer st.deinit(st.ctx);
        failing.fail_index = failing.alloc_index + fails;
        const failed = if (give(st, &visits[2], 2, 1)) |_| false else |_| true;
        failing.fail_index = std.math.maxInt(usize);
        try std.testing.expectEqual(0, (try give(st, &visits[0], 0, 0)).enough);
        if (!failed) break;
    }
    try std.testing.expect(fails > 2);
}

test "sort: visits that never settle the matter take no memory once they are in" {
    var tracked: Tracked = .{ .inner = std.heap.smp_allocator };
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &.{ .{ .name = "v", .meaning = .{ .int = .{} }, .nullable = true }, .{ .name = "at", .meaning = .{ .int = .{} } } },
        .op = .{ .sort = .{ .keys = smallest, .limit = 1 } },
    };
    const st = try start(step, &.{}, .{ .allocator = tracked.allocator(), .bytes = 1 << 20 }, 1, col_eval);
    defer st.deinit(st.ctx);
    for (0..100_000) |n| {
        const visit: Stop = .{ .place = 100_000 - n, .values = &.{7}, .rest = 7 };
        try std.testing.expectEqual(null, (try give(st, &visit, n, 0)).enough);
    }
    const found = (try st.seal(st.ctx)).sealed.rows.tiles[0];
    try std.testing.expectEqualSlices(i64, &.{100}, found.columns[1].data.int);
    try std.testing.expect(tracked.peak < 32 * 1024);
}

test "sort: only a row that is kept can be too far on to have a position" {
    const schema = [_]C.Field{.{ .name = "k", .meaning = .{ .int = .{} } }};
    const keys = [_]C.SortKey{.{ .expr = .of(0), .direction = .asc, .nulls = .last }};
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = 1 } },
    };
    const st = try start(step, &.{}, .{ .allocator = std.testing.allocator, .bytes = 1 << 20 }, 1, col_eval);
    defer st.deinit(st.ctx);
    const w = st.worker(st.ctx, 0);

    const ks = [_]i64{ 5, 1, 2 };
    const cols = [_]C.Column{.{ .data = .{ .int = &ks } }};
    // Lane 2 would overflow u64, but only lane 0 is kept -> must succeed.
    const keep0 = [_]u64{0b001};
    _ = try w.tile(w.ctx, .{ .columns = &cols, .len = 3, .first = std.math.maxInt(u64) - 1, .keep = &keep0 });
    // Lane 2 is kept and overflows -> must return error.Overflow.
    const keep2 = [_]u64{0b100};
    try std.testing.expectError(error.Overflow, w.tile(w.ctx, .{
        .columns = &cols,
        .len = 3,
        .first = std.math.maxInt(u64) - 1,
        .keep = &keep2,
    }));
}

fn runFloorWorkload(a: Allocator, workers: usize, segs: usize, per_seg: usize, cap: usize, seed: u64, best_first: bool, out_ids: []i64) !struct { gen: u32, settled: usize } {
    const schema = [_]C.Field{
        .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "tag", .meaning = .text, .nullable = true },
        .{ .name = "id", .meaning = .{ .int = .{} } },
    };
    const keys = [_]C.SortKey{
        .{ .expr = .of(0), .direction = .desc, .nulls = .last },
        .{ .expr = .of(1), .direction = .asc, .nulls = .first },
    };
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = cap } },
    };
    const tags = [_]C.Text{ "alpha", "beta", "gamma", "delta", "eps", "zeta", "eta", "theta", "iota", "kappa" };
    var arena: std.heap.ArenaAllocator = .init(a);
    defer arena.deinit();
    const ta = arena.allocator();

    const seg_k = try ta.alloc([]i64, segs);
    const seg_kv = try ta.alloc([]u64, segs);
    const seg_t = try ta.alloc([]C.Text, segs);
    const seg_tv = try ta.alloc([]u64, segs);
    const seg_id = try ta.alloc([]i64, segs);
    var prng: std.Random.DefaultPrng = .init(seed);
    const rng = prng.random();
    const words = (per_seg + 63) / 64;
    for (0..segs) |si| {
        seg_k[si] = try ta.alloc(i64, per_seg);
        seg_kv[si] = try ta.alloc(u64, words);
        seg_t[si] = try ta.alloc(C.Text, per_seg);
        seg_tv[si] = try ta.alloc(u64, words);
        seg_id[si] = try ta.alloc(i64, per_seg);
        @memset(seg_kv[si], std.math.maxInt(u64));
        @memset(seg_tv[si], std.math.maxInt(u64));
        for (0..per_seg) |ri| {
            seg_k[si][ri] = rng.intRangeAtMost(i64, 0, 100_000);
            if (rng.uintLessThan(u8, 25) == 0) seg_kv[si][ri >> 6] &= ~(@as(u64, 1) << @truncate(ri));
            seg_t[si][ri] = tags[rng.uintLessThan(usize, tags.len)];
            if (rng.uintLessThan(u8, 20) == 0) seg_tv[si][ri >> 6] &= ~(@as(u64, 1) << @truncate(ri));
            seg_id[si][ri] = @intCast(si * per_seg + ri);
        }
    }

    const order_idx = try ta.alloc(usize, segs);
    for (order_idx, 0..) |*slot, i| slot.* = i;
    var at: usize = 0;
    while (at < segs) : (at += workers) {
        const end = @min(at + workers, segs);
        rng.shuffle(usize, order_idx[at..end]);
    }

    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, workers, col_eval);
    defer st.deinit(st.ctx);
    const store: *SortStore = @ptrCast(@alignCast(st.ctx));
    for (order_idx) |si| {
        const w = st.worker(st.ctx, si % workers);
        const cols = [_]C.Column{
            .{ .valid = seg_kv[si], .data = .{ .int = seg_k[si] } },
            .{ .valid = seg_tv[si], .data = .{ .bytes = seg_t[si] } },
            .{ .data = .{ .int = seg_id[si] } },
        };
        _ = try w.tile(w.ctx, .{ .columns = &cols, .len = per_seg, .segment = si, .first = 0 });
        if (best_first) _ = try w.endSegment(w.ctx, si, .{ .best = null });
    }
    const gen = store.first.gen;
    const settled = store.test_settled_rows;
    const tiles = (try st.seal(st.ctx)).sealed.rows.tiles;
    var n: usize = 0;
    for (tiles) |tile| {
        @memcpy(out_ids[n..][0..tile.len], tile.columns[2].data.int);
        n += tile.len;
    }
    try std.testing.expectEqual(out_ids.len, n);
    return .{ .gen = gen, .settled = settled };
}

test "sort: worker floor and lazy settle stay bounded with exact multi-worker parity" {
    const cap = 1_000;
    const segs = 60;
    const per_seg = 2_000;
    const ref = try std.testing.allocator.alloc(i64, cap);
    defer std.testing.allocator.free(ref);
    const want = try std.testing.allocator.alloc(i64, cap);
    defer std.testing.allocator.free(want);
    const got = try std.testing.allocator.alloc(i64, cap);
    defer std.testing.allocator.free(got);

    _ = try runFloorWorkload(std.testing.allocator, 1, segs, per_seg, cap, 17, false, ref);
    const single = try runFloorWorkload(std.testing.allocator, 1, segs, per_seg, cap, 17, true, want);
    try std.testing.expectEqualSlices(i64, ref, want);
    try std.testing.expect(single.gen <= 12);
    try std.testing.expect(single.settled < 10_000);
    for ([_]usize{ 3, 8 }) |workers| {
        const stats = try runFloorWorkload(std.testing.allocator, workers, segs, per_seg, cap, 17, true, got);
        try std.testing.expectEqualSlices(i64, want, got);
        try std.testing.expect(stats.gen <= 12);
        try std.testing.expect(stats.settled < 20_000);
    }
}

fn runTieAndFooterScenario(a: Allocator, workers: usize, lying: bool, explicit_pos: bool, end_order: []const usize, cap: usize, out_ids: []i64) !?u64 {
    const schema = [_]C.Field{
        .{ .name = "k", .meaning = .{ .int = .{} }, .nullable = true },
        .{ .name = "tag", .meaning = .text, .nullable = true },
        .{ .name = "id", .meaning = .{ .int = .{} } },
    };
    const keys = [_]C.SortKey{
        .{ .expr = .of(0), .direction = .asc, .nulls = .last },
        .{ .expr = .of(1), .direction = .asc, .nulls = .last },
    };
    const step: C.Step = .{
        .relation = .of(0),
        .inputs = &.{},
        .schema = &schema,
        .op = .{ .sort = .{ .keys = &keys, .limit = cap } },
    };
    const Seg = struct { place: u64, ks: []const i64, kv: []const u64, ts: []const C.Text, rest: ?i64 };
    const segs = [_]Seg{
        .{ .place = 5, .ks = &.{ 5, 2, 2, 7, 2, 9 }, .kv = &.{0b111111}, .ts = &.{ "b", "a", "a", "a", "b", "a" }, .rest = if (lying) 6 else 1 },
        .{ .place = 4, .ks = &.{ 2, 2, 4, 2, 8, 2 }, .kv = &.{0b111111}, .ts = &.{ "a", "b", "a", "a", "a", "a" }, .rest = if (lying) 6 else 1 },
        .{ .place = 3, .ks = &.{ 3, 2, 1, 2, 2, 1 }, .kv = &.{0b110111}, .ts = &.{ "a", "a", "c", "a", "a", "z" }, .rest = if (lying) 6 else 1 },
        .{ .place = 2, .ks = &.{ 2, 2, 2, 6, 1, 2 }, .kv = &.{0b111111}, .ts = &.{ "a", "a", "b", "a", "a", "a" }, .rest = if (lying) 6 else 2 },
        .{ .place = 1, .ks = &.{ 2, 2, 2, 2, 5, 4 }, .kv = &.{0b111111}, .ts = &.{ "b", "a", "a", "a", "a", "a" }, .rest = if (lying) 6 else 2 },
        .{ .place = 0, .ks = &.{ 2, 2, 2, 2, 2, 3 }, .kv = &.{0b111111}, .ts = &.{ "a", "a", "b", "a", "a", "a" }, .rest = null },
    };
    var id_bufs: [segs.len][6]i64 = undefined;
    var pos_bufs: [segs.len][6]C.Position = undefined;
    for (segs, 0..) |seg, si| for (0..seg.ks.len) |ri| {
        id_bufs[si][ri] = @intCast(seg.place * 10 + ri);
        pos_bufs[si][ri] = .{ .segment = if (si % 2 == 0) seg.place else 10 + seg.place, .row = ri };
    };
    const st = try start(step, &.{}, .{ .allocator = a, .bytes = 1 << 20 }, workers, col_eval);
    defer st.deinit(st.ctx);
    var enough: ?u64 = null;
    for (end_order) |si| {
        const seg = &segs[si];
        const w = st.worker(st.ctx, si % workers);
        const cols = [_]C.Column{
            .{ .valid = seg.kv, .data = .{ .int = seg.ks } },
            .{ .data = .{ .bytes = seg.ts } },
            .{ .data = .{ .int = &id_bufs[si] } },
        };
        const tile: C.Tile = .{
            .columns = &cols,
            .len = seg.ks.len,
            .segment = if (explicit_pos) 0 else seg.place,
            .first = 0,
            .positions = if (explicit_pos) &pos_bufs[si] else &.{},
        };
        _ = try w.tile(w.ctx, tile);
        const best: ?C.Column = if (seg.rest) |*rv| .{ .data = .{ .int = rv[0..1] } } else null;
        const reply = try w.endSegment(w.ctx, si, .{ .best = best });
        if (reply.enough) |last| {
            try std.testing.expectEqual(null, enough);
            enough = last;
        }
    }
    const tiles = (try st.seal(st.ctx)).sealed.rows.tiles;
    var n: usize = 0;
    for (tiles) |tile| {
        @memcpy(out_ids[n..][0..tile.len], tile.columns[2].data.int);
        n += tile.len;
    }
    try std.testing.expectEqual(out_ids.len, n);
    return enough;
}

test "sort: worker floor preserves ties, reverse physical segments, explicit positions, and footers" {
    const orders = [_][6]usize{
        .{ 0, 1, 2, 3, 4, 5 },
        .{ 5, 4, 3, 2, 1, 0 },
        .{ 2, 0, 4, 1, 5, 3 },
        .{ 1, 3, 0, 5, 2, 4 },
    };
    for ([_]usize{ 2, 4, 6 }) |cap| {
        const want = try std.testing.allocator.alloc(i64, cap);
        defer std.testing.allocator.free(want);
        const got = try std.testing.allocator.alloc(i64, cap);
        defer std.testing.allocator.free(got);
        for ([_]bool{ false, true }) |lying| for ([_]bool{ false, true }) |explicit_pos| {
            const want_enough = try runTieAndFooterScenario(std.testing.allocator, 1, lying, explicit_pos, &orders[0], cap, want);
            for (orders) |ord| for ([_]usize{ 1, 3, 8 }) |workers| {
                const got_enough = try runTieAndFooterScenario(std.testing.allocator, workers, lying, explicit_pos, &ord, cap, got);
                try std.testing.expectEqualSlices(i64, want, got);
                try std.testing.expectEqual(want_enough, got_enough);
            };
        };
    }
}

fn runFloorOom(a: Allocator) !void {
    const ord = [_]usize{ 0, 2, 1, 4, 3, 5 };
    var out: [2]i64 = undefined;
    _ = try runTieAndFooterScenario(a, 2, false, false, &ord, 2, &out);
}

test "sort: worker floor and lazy settle leak nothing under allocation failures" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, runFloorOom, .{});
}
