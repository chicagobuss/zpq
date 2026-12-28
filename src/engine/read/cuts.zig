//! What is known about a segment's rows and the plan's cuts before reading them, and the lanes a cut keeps after. The
//! trust, NULL and NaN rules are `prune.zig`'s: each cut becomes the comparisons it stands for, so a rule fixed there
//! holds here too.
const std = @import("std");
const C = @import("../contract.zig");
const schema = @import("../../core/schema.zig");
const stats = @import("../../core/parquet/statistics.zig");
const prune = @import("../../core/filter/prune.zig");
const ast = @import("../../core/filter/ast.zig");
const facts = @import("facts.zig");
const counts = @import("counts.zig");
const A = std.mem.Allocator;

/// `none`: no row passes. `every`: all rows do. `some`: only the rows can tell.
pub const Verdict = enum {
    none,
    some,
    every,

    pub fn both(a: Verdict, b: Verdict) Verdict {
        return @fromBackingInt(@min(@backingInt(a), @backingInt(b)));
    }
    fn either(a: Verdict, b: Verdict) Verdict {
        return @fromBackingInt(@max(@backingInt(a), @backingInt(b)));
    }
};

/// Counts the rows of a source, group by group.
pub const Places = struct {
    next: ?i64 = 0,

    /// The position of the first of `rows` more. Null if not all of them have one, and then nobody behind them has.
    pub fn take(p: *Places, rows: i64) ?i64 {
        const first = p.next orelse return null;
        p.next = std.math.add(i64, first, rows) catch null;
        return if (p.next == null) null else first;
    }
};

/// One segment before it is read. CSV has no footer, so there only empty sets decide.
pub const Segment = struct {
    n: usize,
    rows: usize,
    footer: ?Footer = null,
    /// Its first row's `ReadSlot.position`, if anybody has counted (`Places`).
    first: ?i64 = null,

    /// All cuts together. Until the driver knows the keys of a `keys_of`, it restricts nothing.
    pub fn judge(s: Segment, cuts: []const C.Cut) Verdict {
        return s.judgeDepth(cuts, 0);
    }

    /// Whether the rows that are wanted are known by their places, and it has none of them.
    pub fn isElsewhere(s: Segment, cuts: []const C.Cut) bool {
        return for (cuts) |cut| {
            if (cut == .positions and s.judge(&.{cut}) == .none) break true;
        } else false;
    }

    fn judgeDepth(s: Segment, cuts: []const C.Cut, depth: usize) Verdict {
        var out: Verdict = .every;
        for (cuts) |cut| {
            out = out.both(switch (cut) {
                .column => |c| if (c.set == .none and !c.keep_null)
                    .none
                else if (c.seen or s.footer == null) .some else s.footer.?.column(c),
                .positions => |all| if (s.first) |first|
                    if (theirs(all, first, s.rows).len > 0) .some else .none
                else
                    .some,
                .any => |branches| blk: {
                    if (branches.len == 0) break :blk .none;
                    if (depth >= 16) break :blk .some;
                    var any_out: Verdict = .none;
                    for (branches) |branch| {
                        any_out = any_out.either(s.judgeDepth(branch, depth + 1));
                        if (any_out == .every) break;
                    }
                    break :blk any_out;
                },
                .keys_of, .scalar_cmp => .some,
            });
            if (out == .none) return .none;
        }
        return out;
    }

    /// The plan's filter, if the footer proves that every row passes it. Its own cuts say all that it does; those on
    /// keys still to come are no part of it.
    pub fn passes(s: Segment, plan: C.ReadPlan) ?C.ProgramId {
        const filter = plan.filter orelse return null;
        if (!filter.implied) return null;
        for (plan.cuts) |cut| {
            if (cut != .keys_of and s.judge(&.{cut}) != .every) return null;
        }
        return filter.program;
    }
};

/// Worker `id` gets a row group of which its footer says this: `none` if the cuts leave none of its rows, and `every`
/// if all of them pass the WHERE. `by_bloom`: it was a Bloom filter that left none.
pub fn count(footer_says: Verdict, by_bloom: bool, lent: C.Lent, id: usize) void {
    if (id >= lent.seen.len) return;
    lent.seen[id].groups_pruned += @intFromBool(footer_says == .none);
    lent.seen[id].bloom_pruned += @intFromBool(by_bloom);
    lent.seen[id].groups_full += @intFromBool(footer_says == .every);
}

/// Those of the ascending `all` that `n` rows from position `first` on have.
pub fn theirs(all: []const i64, first: i64, n: usize) []const i64 {
    const sides = struct {
        fn before(at: i64, one: i64) std.math.Order {
            return std.math.order(at, one);
        }
    }.before;
    const from = all[std.sort.lowerBound(i64, all, first, sides)..];
    const end = std.math.add(i64, first, std.math.cast(i64, n) orelse return from) catch return from;
    return from[0..std.sort.lowerBound(i64, from, end, sides)];
}

/// Which of `len` lanes the cuts keep; empty for all. `first` is the position of the first one, if anybody has counted.
/// Keys the plan waited for (a second read's candidates) are applied here, since no filter after the reader knows them.
/// Any other cut repeats a predicate evaluated later. `known` is for a reader whose tiles share their dictionaries.
pub fn lanesKept(
    a: A,
    plan: C.ReadPlan,
    cols: []const C.Column,
    len: usize,
    cuts: []const C.Cut,
    first: ?i64,
    known: ?Hits,
) ![]const u64 {
    var keep: []u64 = &.{};
    for (cuts, 0..) |cut, n| switch (cut) {
        .column => |c| if (c.set == .keys and awaited(plan, c.id)) {
            const col = for (plan.columns, cols) |slot, col| {
                if (slot.reads(c.id)) break col;
            } else continue;
            if (col.data == .omitted) continue;
            // The probe of a join asks for all rows anyway. Keys that were `seen` are candidates, and only asked here.
            if (!c.seen and someStay(c.set.keys, col, len)) continue;
            keep = both(keep, try among(a, col, len, c.set.keys, c.keep_null, known, n));
        },
        .positions => |all| {
            const from = first orelse return error.UnsupportedColumn;
            const bits = try a.alloc(u64, (len + 63) / 64);
            @memset(bits, 0);
            for (theirs(all, from, len)) |at| set(bits, @intCast(at - from));
            keep = both(keep, bits);
        },
        .any, .keys_of, .scalar_cmp => {},
    };
    return keep;
}

/// Whether the plan names column `id` only for its filter. Keys to come for it are matched here, so it is read then.
pub fn forFilterOnly(plan: C.ReadPlan, id: C.ColumnId) bool {
    const filter = plan.filter orelse return false;
    return std.mem.indexOfScalar(C.ColumnId, filter.only, id) != null and !awaited(plan, id);
}

/// Whether it takes column `id` to say which rows are wanted. If all rows of the row group have `passed` the filter,
/// that needs no column any more.
pub fn decides(plan: C.ReadPlan, id: C.ColumnId, passed: bool) bool {
    if (awaited(plan, id)) return true;
    const filter = plan.filter orelse return false;
    return !passed and std.mem.indexOfScalar(C.ColumnId, filter.reads, id) != null;
}

/// The same, or one of the plan's tests asks with it.
pub fn decidesOrTests(plan: C.ReadPlan, id: C.ColumnId, passed: bool) bool {
    if (decides(plan, id, passed)) return true;
    for (plan.tests) |one| if (std.mem.indexOfScalar(C.ColumnId, one.columns, id) != null) return true;
    return false;
}

/// Whether keys of column `id` that the plan waited for are matched here.
fn awaited(plan: C.ReadPlan, id: C.ColumnId) bool {
    for (plan.cuts) |cut| if (cut == .keys_of and cut.keys_of.at == .column and cut.keys_of.at.column == id) {
        // Whoever makes that test looks at the same keys, and at each row that the filter leaves.
        for (plan.tests) |one| {
            if (one.held == cut.keys_of.producer and one.columns.len == 1 and one.columns[0] == id) break;
        } else return true;
    };
    return false;
}

fn set(bits: []u64, i: usize) void {
    bits[i / 64] |= @as(u64, 1) << @intCast(i % 64);
}
fn both(keep: []u64, more: []u64) []u64 {
    if (keep.len == 0) return more;
    for (keep, more) |*k, m| k.* &= m;
    return keep;
}

/// What each cut says of the entries of its column's dictionary, once a tile has asked: a byte for each entry, and one
/// for the codes that aren't in it. Nothing here names the dictionary, so both have to live in `a` and go together.
pub const Hits = struct {
    a: A,
    of: [][]const u8,

    pub fn init(a: A, cuts: usize) !Hits {
        const of = try a.alloc([]const u8, cuts);
        @memset(of, &.{});
        return .{ .a = a, .of = of };
    }
};

/// A dictionary is compared with a join's keys once for all its rows, so with keys for no more than a quarter of its
/// entries the rows without one are always left out early. Everywhere else zpq looks at 64 rows of a tile and leaves it
/// to the join if more than a few of them have a key; the more keys, the fewer are enough.
///
/// This goes by the tile alone and not by what a worker knows, so that whoever comes to it hands out the same rows.
fn someStay(keys: C.Plain, col: C.Column, len: usize) bool {
    const looks = 64;
    // To look at every row would be the lookup itself.
    if (len <= looks) return false;
    const n = countOf(keys);
    if (col.data == .dictionary and n <= countOf(col.data.dictionary.values) / 4) return false;
    const step = std.math.divCeil(usize, len, looks) catch unreachable;
    // Measured on joins of 2 to 4 million rows on a Zen 5: to leave rows out early was faster up to 25 rows of 100 with
    // 10 keys, 15 with 100, 5 with 1,000 and 2 with 10,000.
    const enough = @as(usize, 16) >> @intCast(std.math.log2_int(usize, @max(1, n)) / 4);
    var hits: usize = 0;
    var row: usize = 0;
    while (row < len) : (row += step) {
        if (C.isSet(col.valid, row)) hits += @intFromBool(hasKey(keys, col, row));
        if (hits >= enough) return true;
    }
    return false;
}

fn countOf(values: C.Plain) usize {
    return switch (values) {
        inline else => |all| all.len,
    };
}

fn hasKey(keys: C.Plain, col: C.Column, row: usize) bool {
    const wanted: C.KeySet = .{ .keys = keys };
    return switch (col.data) {
        .omitted => false,
        .dictionary => |d| switch (d.values) {
            inline else => |entries, lane| d.codes[row] < entries.len and mayHave(wanted, lane, entries[d.codes[row]]),
        },
        inline else => |values, tag| mayHave(wanted, @field(C.Lane, @tagName(tag)), values[row]),
    };
}

/// Which of a dictionary's entries are among the keys. To ask for each tile again can take longer than to read it.
fn hitsOf(a: A, entries: C.Plain, keys: C.Plain, known: ?Hits, cut: usize) ![]const u8 {
    const n = countOf(entries);
    if (known) |k| if (k.of[cut].len > 0) {
        std.debug.assert(k.of[cut].len == n + 1);
        return k.of[cut];
    };
    counts.add(.dictionary_matched);
    const bits = try match(a, entries, &.{}, keys);
    // Without room to keep them they are for this tile.
    const kept: ?[]u8 = if (known) |k| k.a.alloc(u8, n + 1) catch null else null;
    const hits = kept orelse try a.alloc(u8, n + 1);
    for (hits[0..n], 0..) |*hit, i| hit.* = @intFromBool(C.isSet(bits, i));
    hits[n] = 0;
    if (kept != null) known.?.of[cut] = hits;
    return hits;
}

/// A NULL's lane can hold anything, a code too that no dictionary has.
fn among(a: A, col: C.Column, len: usize, keys: C.Plain, keep_null: bool, known: ?Hits, cut: usize) ![]u64 {
    const bits = try a.alloc(u64, (len + 63) / 64);
    switch (col.data) {
        // A dictionary's entries are tested once each, not once per row.
        .dictionary => |d| {
            const hit = try hitsOf(a, d.values, keys, known, cut);
            const entries: u32 = @intCast(hit.len - 1);
            for (bits, 0..) |*word, k| {
                word.* = 0;
                for (d.codes[k * 64 .. @min(len, (k + 1) * 64)], 0..) |code, i|
                    word.* |= @as(u64, hit[@min(code, entries)]) << @intCast(i);
            }
        },
        inline .boolean, .int, .wide, .double, .bytes => |v, tag| {
            const hits = try match(a, @unionInit(C.Plain, @tagName(tag), v), col.valid, keys);
            @memcpy(bits, hits[0..bits.len]);
        },
        .omitted => return error.BadColumn,
    }
    if (col.valid.len > 0) for (bits, col.valid[0..bits.len]) |*word, valid| {
        word.* = (word.* & valid) | if (keep_null) ~valid else 0;
    };
    if (len % 64 > 0) bits[bits.len - 1] &= (@as(u64, 1) << @intCast(len % 64)) - 1;
    return bits;
}

/// Whether any of a dictionary's entries passes all of a column's cuts. It stops at the first, so asking costs little
/// where there is one.
pub fn leavesAny(sets: []const C.KeySet, entries: C.Plain) bool {
    switch (entries) {
        inline else => |list, lane| {
            const some = 64;
            const within = if (lane == .int) hull(sets) else {};
            var from: usize = 0;
            while (from < list.len) : (from += some) {
                const here = list[from..@min(list.len, from + some)];
                // Most dictionaries that are asked have nothing near what is wanted, and that is quick to see.
                if (lane == .int and here.len == some) {
                    const V = @Vector(some, i64);
                    const values: V = here[0..some].*;
                    const near = @intFromBool(values >= @as(V, @splat(within.least))) &
                        @intFromBool(values <= @as(V, @splat(within.most)));
                    if (@reduce(.Or, near) == 0) continue;
                }
                for (here) |v| {
                    for (sets) |one| {
                        if (!mayHave(one, lane, v)) break;
                    } else return true;
                }
            }
        },
    }
    return false;
}

/// No integer outside of these two passes all of `sets`. One between them may not pass either.
fn hull(sets: []const C.KeySet) struct { least: i64, most: i64 } {
    var least: i64 = std.math.minInt(i64);
    var most: i64 = std.math.maxInt(i64);
    for (sets) |one| switch (one) {
        .range => |range| if (range == .int) {
            if (range.int.lower) |lower| least = @max(least, lower);
            if (range.int.upper) |upper| most = @min(most, upper);
        },
        .keys => |keys| if (keys == .int and keys.int.len > 0) {
            least = @max(least, keys.int[0]);
            most = @min(most, keys.int[keys.int.len - 1]);
        },
        .all, .none, .membership => {},
    };
    return .{ .least = least, .most = most };
}

/// Whether `v` is one of `keys`. True as well where the two can't be compared.
fn mayHave(keys: C.KeySet, comptime lane: C.Lane, v: anytype) bool {
    const T = @TypeOf(v);
    switch (keys) {
        .all => return true,
        .none => return false,
        .range => |range| switch (range) {
            inline else => |span, tag| {
                if (lane != @field(C.Lane, @tagName(tag))) return true;
                if (T == f64 and std.math.isNan(v)) return true;
                if (span.lower) |lower| {
                    const o = order(T)(v, lower);
                    if (o == .lt or o == .eq and !span.lower_inclusive) return false;
                }
                if (span.upper) |upper| {
                    const o = order(T)(v, upper);
                    if (o == .gt or o == .eq and !span.upper_inclusive) return false;
                }
                return true;
            },
        },
        .keys => |list| {
            if (list != lane) return true;
            return std.sort.binarySearch(T, @field(list, @tagName(lane)), v, order(T)) != null;
        },
        .membership => |m| return if (lane == .int) m.mayContain(v, v) else true,
    }
}

fn match(a: A, values: C.Plain, valid: []const u64, keys: C.Plain) ![]const u64 {
    if (std.meta.activeTag(values) != std.meta.activeTag(keys)) return error.BadColumn;
    switch (values) {
        inline else => |list, tag| {
            const wanted = @field(keys, @tagName(tag));
            // At least one word: no words at all read as all set.
            const bits = try a.alloc(u64, @max(1, (list.len + 63) / 64));
            @memset(bits, 0);
            const T = @TypeOf(list[0]);
            const sieve: Sieve = try .init(a, T, wanted, list.len);
            for (bits[0 .. (list.len + 63) / 64], 0..) |*word, k| {
                var maybe: u64 = 0;
                const some = list[k * 64 .. @min(list.len, (k + 1) * 64)];
                for (some, 0..) |v, i| {
                    // Where there is a NULL this can be anything, and so no text to look at.
                    if (T == C.Text and !C.isSet(valid, k * 64 + i)) continue;
                    maybe |= sieve.mayHave(T, v) << @intCast(i);
                }
                if (valid.len > 0) maybe &= valid[k];
                while (maybe != 0) : (maybe &= maybe - 1) {
                    const i: u6 = @intCast(@ctz(maybe));
                    if (std.sort.binarySearch(T, wanted, some[i], order(T)) != null) word.* |= @as(u64, 1) << i;
                }
            }
            return bits;
        },
    }
}

/// Says of most values that aren't among some keys that they aren't, with a look at one bit. To search the keys takes
/// a branch for every bit of their number, and about half of those are guessed incorrectly.
const Sieve = struct {
    bits: []u64,
    shift: u6,

    /// Of so many bits each key has one. More of them let fewer values through.
    const bits_a_key = 32;
    /// It has to stay in the smallest cache. With more keys it lets more through, up to all.
    const most_bits = 16 << 13;

    /// For so many values. With more keys than that, making it is more work than it saves, and it lets all pass.
    fn init(a: A, comptime T: type, keys: []const T, values: usize) !Sieve {
        const use = keys.len <= values;
        const n = if (use) std.math.clamp(keys.len * bits_a_key, 64, most_bits) else 64;
        const log: u7 = std.math.log2_int_ceil(usize, n);
        const bits = try a.alloc(u64, @as(usize, 1) << @intCast(log - 6));
        @memset(bits, if (use) 0 else ~@as(u64, 0));
        const sieve: Sieve = .{ .bits = bits, .shift = @intCast(64 - log) };
        if (use) for (keys) |key| {
            const at = sieve.place(T, key);
            sieve.bits[at >> 6] |= @as(u64, 1) << @truncate(at);
        };
        return sieve;
    }

    /// One if it may be a key, or zero.
    inline fn mayHave(sieve: Sieve, comptime T: type, v: T) u64 {
        const at = sieve.place(T, v);
        return sieve.bits[at >> 6] >> @truncate(at) & 1;
    }

    inline fn place(sieve: Sieve, comptime T: type, v: T) usize {
        // What is equal by `order` is the same number here.
        const number: u64 = switch (T) {
            C.Text => endsOf(v) +% v.len,
            bool => @intFromBool(v),
            f64 => if (std.math.isNan(v)) 1 else if (v == 0) 0 else @bitCast(v),
            i64 => @bitCast(v),
            else => @truncate(@as(u128, @bitCast(v))),
        };
        return @intCast((number *% 0x9e37_79b9_7f4a_7c15) >> sieve.shift);
    }

    /// The first bytes and the last ones, as far as there are any.
    inline fn endsOf(v: []const u8) u64 {
        if (v.len >= 8) return std.mem.readInt(u64, v[0..8], .little) ^
            std.math.rotl(u64, std.mem.readInt(u64, v[v.len - 8 ..][0..8], .little), 23);
        var all: u64 = 0;
        for (v) |byte| all = all << 8 | byte;
        return all;
    }
};

/// The order keys come in: the filter's own. Text goes byte by byte, NaN is one value above every number, and the two
/// zeros are equal.
fn order(comptime T: type) fn (T, T) std.math.Order {
    return struct {
        fn f(x: T, y: T) std.math.Order {
            return switch (T) {
                C.Text => std.mem.order(u8, x, y),
                bool => std.math.order(@intFromBool(x), @intFromBool(y)),
                f64 => if (std.math.isNan(x) or std.math.isNan(y))
                    std.math.order(@intFromBool(std.math.isNan(x)), @intFromBool(std.math.isNan(y)))
                else
                    std.math.order(x, y),
                else => std.math.order(x, y),
            };
        }
    }.f;
}

test "of many values those are found that are among some keys, as by a search for each" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    var random: std.Random.DefaultPrng = .init(41);
    const r = random.random();
    const nan = std.math.nan(f64);
    inline for (.{ i64, i128, f64, C.Text, bool }) |T| for ([_]usize{ 0, 1, 2, 40, 900, 5000 }) |n| {
        for ([_]usize{ 1, 63, 64, 1000 }) |len| {
            _ = arena.reset(.retain_capacity);
            const a = arena.allocator();
            const Make = struct {
                fn one(from: A, by: std.Random) !T {
                    const i = by.intRangeLessThan(i64, -1500, 1500);
                    return switch (T) {
                        C.Text => if (@mod(i, 3) == 0)
                            try std.fmt.allocPrint(from, "a longer one {d}", .{i})
                        else
                            try std.fmt.allocPrint(from, "{d}", .{i}),
                        bool => @mod(i, 2) == 0,
                        f64 => switch (@mod(i, 9)) {
                            0 => if (i > 0) nan else -nan,
                            1 => if (i > 0) 0.0 else -0.0,
                            else => @as(f64, @floatFromInt(i)) / 8,
                        },
                        i128 => @as(i128, i) << 64 | 5,
                        else => i * 1_000_003,
                    };
                }
            };
            const keys = try a.alloc(T, n);
            for (keys) |*key| key.* = try Make.one(a, r);
            std.mem.sort(T, keys, {}, struct {
                fn before(_: void, x: T, y: T) bool {
                    return order(T)(x, y) == .lt;
                }
            }.before);
            const values = try a.alloc(T, len);
            const valid = try a.alloc(u64, (len + 63) / 64);
            for (valid) |*word| word.* = r.int(u64) | r.int(u64);
            for (values, 0..) |*v, i| {
                v.* = try Make.one(a, r);
                // Nobody may look there.
                if (T == C.Text and !C.isSet(valid, i)) v.* = @as([*]const u8, @ptrFromInt(8))[0..100];
            }
            const tag = switch (T) {
                i64 => "int",
                i128 => "wide",
                f64 => "double",
                C.Text => "bytes",
                else => "boolean",
            };
            const got = try match(a, @unionInit(C.Plain, tag, values), valid, @unionInit(C.Plain, tag, keys));
            for (values, 0..) |v, i| {
                const want = C.isSet(valid, i) and for (keys) |key| {
                    if (order(T)(key, v) == .eq) break true;
                } else false;
                try std.testing.expectEqual(want, C.isSet(got, i));
            }
        }
    };
}

pub const Footer = struct {
    meta: *const schema.FileMetaData,
    rg: *const schema.RowGroup,

    fn column(g: Footer, c: @FieldType(C.Cut, "column")) Verdict {
        const id = c.id.index();
        const values: Verdict = switch (c.set) {
            .all => g.present(id),
            .none => .none,
            .range => |r| switch (r) {
                inline else => |span| g.end(id, if (span.lower_inclusive) .GtEq else .Gt, span.lower)
                    .both(g.end(id, if (span.upper_inclusive) .LtEq else .Lt, span.upper)),
            },
            .keys => |keys| switch (keys) {
                inline else => |list| g.oneOf(id, list),
            },
            .membership => |m| g.member(id, m),
        };
        // A chunk of nothing but NULLs has no bounds to compare. `every` already rules NULLs out.
        if (!c.keep_null) return if (g.present(id) == .none) .none else values;
        if (c.set == .all) return .every;
        // The values' verdict covers the row group only when it is known to hold no NULL.
        return switch (g.ask(.{ .null_check = .{ .col_idx = id, .is_not = false } })) {
            .every => .every,
            .none => values,
            .some => .some,
        };
    }

    /// Keys come sorted and there can be very many, so this asks about a few of them: the first that isn't below the
    /// whole chunk decides, since a later one is further away.
    fn oneOf(g: Footer, id: usize, keys: anytype) Verdict {
        const T = @TypeOf(keys[0]);
        if (T == bool) {
            var any: Verdict = .none;
            for (keys) |key| any = any.either(g.compare(id, .Eq, key));
            return any;
        }
        if (keys.len == 0) return .none;
        // NaN sorts last, and no bound says that a chunk has it.
        if (T == f64 and std.math.isNan(keys[keys.len - 1])) {
            if (g.compare(id, .Eq, keys[keys.len - 1]) != .none) return .some;
            return g.oneOf(id, keys[0 .. keys.len - 1]);
        }
        var lo: usize = 0;
        var hi = keys.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            if (g.compare(id, .LtEq, keys[mid]) == .none) lo = mid + 1 else hi = mid;
        }
        if (lo == keys.len) return .none;
        const first = g.compare(id, .Eq, keys[lo]);
        // No FLOAT equals this one, but the next key may still be inside the bounds.
        if (T == f64 and first == .none and lo + 1 < keys.len and g.physical(id) == .FLOAT and
            @as(f32, @floatCast(keys[lo])) != keys[lo])
            return if (g.compare(id, .GtEq, keys[lo]) == .none) .none else .some;
        return first;
    }

    fn present(g: Footer, id: usize) Verdict {
        return g.ask(.{ .null_check = .{ .col_idx = id, .is_not = true } });
    }

    fn end(g: Footer, id: usize, op: ast.Operator, value: anytype) Verdict {
        return if (value) |v| g.compare(id, op, v) else g.present(id);
    }

    fn compare(g: Footer, id: usize, op: ast.Operator, value: anytype) Verdict {
        const ty = g.physical(id) orelse return .some;
        return switch (@TypeOf(value)) {
            bool => if (ty != .BOOLEAN) .some else g.ask(.{ .boolean = .{ .col_idx = id, .op = op, .value = value } }),
            C.Text => if (ty != .BYTE_ARRAY and ty != .FIXED_LEN_BYTE_ARRAY)
                .some
            else
                g.ask(.{ .string = .{ .col_idx = id, .op = op, .value = value } }),
            i64, i128 => blk: {
                const st = stats.chunkStats(g.rg, id, g.meta, .corroborated);
                const r = facts.exactRange(g.rg, id, g.meta, st) orelse break :blk .some;
                break :blk g.compareExactRange(id, r[0], r[1], op, @as(i128, value));
            },
            f64 => switch (ty) {
                .DOUBLE => g.ask(.{ .double = .{ .col_idx = id, .op = op, .value = value } }),
                .FLOAT => g.single(id, op, value),
                .FIXED_LEN_BYTE_ARRAY => if (g.isFloat16(id))
                    g.ask(.{ .double = .{ .col_idx = id, .op = op, .value = value } })
                else
                    .some,
                else => .some,
            },
            else => comptime unreachable,
        };
    }

    fn compareExactRange(g: Footer, id: usize, lo: i128, hi: i128, op: ast.Operator, v: i128) Verdict {
        return switch (op) {
            .Eq => if (v < lo or v > hi) .none else if (lo == v and hi == v) g.present(id) else .some,
            .NotEq => if (lo == v and hi == v) .none else if (v < lo or v > hi) g.present(id) else .some,
            .Gt => if (hi <= v) .none else if (lo > v) g.present(id) else .some,
            .GtEq => if (hi < v) .none else if (lo >= v) g.present(id) else .some,
            .Lt => if (lo >= v) .none else if (hi < v) g.present(id) else .some,
            .LtEq => if (lo > v) .none else if (hi <= v) g.present(id) else .some,
        };
    }

    /// A tile holds a FLOAT widened, and compares it with the DOUBLE as it is. One that no FLOAT equals lies between
    /// two, so comparing with the nearer one takes in or leaves out that one by the side it is on.
    fn single(g: Footer, id: usize, op: ast.Operator, value: f64) Verdict {
        const near: f32 = @floatCast(value);
        const o: ast.Operator = if (near == value or std.math.isNan(value)) op else switch (op) {
            .Eq => return .none,
            .NotEq => return .some,
            .Gt, .GtEq => if (near > value) .GtEq else .Gt,
            .Lt, .LtEq => if (near < value) .LtEq else .Lt,
        };
        return g.ask(.{ .float = .{ .col_idx = id, .op = o, .value = near } });
    }

    fn member(g: Footer, id: usize, m: C.Membership) Verdict {
        const st = stats.chunkStats(g.rg, id, g.meta, .corroborated);
        const r = facts.exactRange(g.rg, id, g.meta, st) orelse return .some;
        const lo = std.math.cast(i64, r[0]) orelse return .some;
        const hi = std.math.cast(i64, r[1]) orelse return .some;
        return if (m.mayContain(lo, hi)) .some else .none;
    }

    fn physical(g: Footer, id: usize) ?schema.Type {
        if (id >= g.rg.columns.items.len) return null;
        return (g.rg.columns.items[id].meta_data orelse return null).type;
    }

    fn isFloat16(g: Footer, id: usize) bool {
        if (id >= g.rg.columns.items.len) return false;
        const cm = g.rg.columns.items[id].meta_data orelse return false;
        const stored = g.meta.storedSchema(cm.leaf) orelse return false;
        return schema.isFloat16(stored.element);
    }

    fn ask(g: Footer, leaf: ast.Filter) Verdict {
        return switch (prune.pruneRowGroup(g.rg, leaf, g.meta)) {
            .skip => .none,
            .always_match => .every,
            .keep, .unknown => .some,
        };
    }
};
