//! A group's record: [first row, rows][one block of totals per run of like SUMs][how many values were absent]. Its size
//! is a run-time number of 4-byte units, so a query pays for what it asks and nothing else.
//!
//! Two halves meet here and know nothing else of each other. The key step (`coded.zig`) turns a tile of rows into
//! `Rows`: which record each row goes to. A `Step` is one block's loops: it takes a tile of `Rows` and that block's
//! inputs. Only `Loops` knows an operation and its state together, so no other code can read one total as another.
const std = @import("std");

/// Rows per tile: the records a tile touches stay in the first-level cache while its blocks run.
pub const tile = 256;
pub const Bytes = [*]align(4) u8;
pub const ConstBytes = [*]align(4) const u8;
const V = @Vector(8, u32);

/// A record's place in its table, in 4-byte units. `nowhere` is the record no group owns: a row the filter dropped goes
/// there, so no loop has a case for it and a group's totals meet its own values only.
pub const Place = enum(u32) {
    nowhere = 0,
    _,
    pub inline fn at(units: u32) Place {
        return @fromBackingInt(units);
    }
    pub inline fn in(p: Place, base: Bytes) Bytes {
        return @alignCast(base + @as(usize, @backingInt(p)) * 4);
    }
};

pub const Head = extern struct {
    /// The group's first row, counted over the whole input.
    first: u32 = none,
    n: u32 = 0,
    pub const none = std.math.maxInt(u32);
};
/// The most rows an input may have: each one's number is below `Head.none`, and a count of all fits.
pub const max_rows = Head.none;

/// One of a query's inputs in a batch: its integers, 4 or 8 bytes each, or a dictionary of them and each row's code;
/// and each row's level if it may be NULL (it is, below `present`).
pub const Input = struct {
    at: [*]const u8,
    bytes: u8,
    pick: ?[*]const u32 = null,
    levels: ?[*]const u32 = null,
    present: u32 = 1,

    /// The same input from its row `n` on.
    pub fn past(x: Input, n: usize) Input {
        var y = x;
        if (x.pick) |p| y.pick = p + n else y.at = x.at + n * x.bytes;
        if (x.levels) |l| y.levels = l + n;
        return y;
    }
};

/// Where a tile's 8-byte values lie: one after another, or through an index into a dictionary or a column.
const From = struct {
    at: [*]const i64,
    pick: ?[*]const u32 = null,

    fn of(x: *const Input, n: usize, room: *[tile]i64) From {
        // The loops know only 8 bytes: a narrow column costs one loop here and none there.
        if (x.bytes == 4) {
            const v: [*]const i32 = @ptrCast(@alignCast(x.at));
            if (x.pick) |p| {
                for (room[0..n], p[0..n]) |*o, i| o.* = v[i];
            } else for (room[0..n], v[0..n]) |*o, y| o.* = y;
            return .{ .at = room };
        }
        return .{ .at = @ptrCast(@alignCast(x.at)), .pick = x.pick };
    }
};
/// A list of every row, as long as a tile.
const identity: [tile]u32 = blk: {
    var x: [tile]u32 = undefined;
    for (&x, 0..) |*o, i| o.* = i;
    break :blk x;
};

/// A tile of rows and their records, as a key step hands them over. What a tile does not have cannot be asked for: rows
/// of one group have no list of places, and a list some rows are missing from is not one that every row is in.
pub const Rows = struct {
    n: usize,
    to: union(enum) {
        /// All one group's.
        one: Place,
        /// The same, but for those that go nowhere.
        some: struct { it: Place, to: *const [tile]Place },
        /// Each row's record, or another copy of it, so neighbouring rows of a group need not wait on each other's
        /// store.
        each: *const [tile]Place,
    },
};

/// Which of a block's lanes have a value in each row of a tile: bit j of a row's word is lane j's, and bit `gone + j`
/// says that lane j's is NULL. NULL is a matter between a value and its total. It moves no row, so columns that may be
/// NULL share a loop like any others.
///
/// In vectors by hand: left to the compiler, one NULL in ten became a branch that guesses wrong.
const There = struct {
    word: [tile]u32 align(32),
    const gone = 8;
    const all: V = @splat((1 << 4) - 1);

    /// From the batch's levels. Null if every value is there, as in most tiles of most files.
    fn ofLevels(t: *There, s: *const Step, in: []const Input, start: usize, n: usize) ?*const There {
        const any = for (s.in[0..s.w]) |k| {
            if (in[k].levels != null) break true;
        } else false;
        if (!any) return null;
        t.fill(n);
        var some: V = @splat(0);
        for (s.in[0..s.w], 0..) |k, j| {
            const levels = (in[k].levels orelse continue)[start..][0..n];
            const present: V = @splat(in[k].present);
            const flip: V = @splat((@as(u32, 1) | 1 << gone) << @intCast(j));
            var i: usize = 0;
            while (i < n) : (i += 8) {
                var l: [8]u32 = undefined;
                if (i + 8 <= n) l = levels[i..][0..8].* else {
                    l = present;
                    @memcpy(l[0 .. n - i], levels[i..]);
                }
                const x = @select(u32, @as(V, l) < present, flip, @as(V, @splat(0)));
                some |= x;
                t.word[i..][0..8].* = @as(V, t.word[i..][0..8].*) ^ x;
            }
        }
        return if (@reduce(.Or, some) == 0) null else t;
    }
    /// And nothing of a row that goes nowhere: neither a value nor a NULL.
    fn less(t: *There, from: ?*const There, to: *const [tile]Place, n: usize) *const There {
        if (from == null) t.fill(n);
        var i: usize = 0;
        while (i < n) : (i += 8) {
            const p: V = @bitCast(to[i..][0..8].*);
            const x: V = if (from) |f| f.word[i..][0..8].* else t.word[i..][0..8].*;
            t.word[i..][0..8].* = @select(u32, p == @as(V, @splat(0)), @as(V, @splat(0)), x);
        }
        return t;
    }
    fn fill(t: *There, n: usize) void {
        var i: usize = 0;
        while (i < n) : (i += 8) t.word[i..][0..8].* = all;
    }
};

pub const Op = enum {
    /// In 64 bits, checked: a total that leaves them ends the attempt, whatever the file's statistics said.
    sum64,
    /// Of up to `max_rows` 64-bit values, which 128 bits always hold.
    sum128,

    fn Total(comptime op: Op) type {
        return switch (op) {
            .sum64 => i64,
            .sum128 => i128,
        };
    }
};

/// One block's loops, for `w` neighbouring totals of one operation.
const Step = struct {
    /// True, from this and from `mergeFn`: a total left its type. The state is spent, and the attempt ends `NotProven`.
    addFn: *const fn (*const Step, Bytes, *const Rows, *const [4]From, ?*const There, bool) bool,
    mergeFn: *const fn (*const Step, Bytes, ConstBytes, usize, usize) bool,
    totalFn: *const fn (ConstBytes, usize) i128,
    op: Op,
    w: u8,
    /// Each lane's input, by the query's numbering.
    in: [4]u8,
    /// Bytes from a record's start to the totals, and to the counts of absent values if some input may be NULL.
    byte: u16,
    absent: ?u16,

    fn of(op: Op, w: usize) Step {
        return switch (op) {
            inline else => |o| switch (w) {
                inline 1, 2, 4 => |n| Loops(o, n).step,
                else => unreachable,
            },
        };
    }
    fn counts(s: *const Step, rec: Bytes) []align(4) u32 {
        const at = s.absent orelse return &.{};
        return @as([*]align(4) u32, @ptrCast(@alignCast(rec + at)))[0..s.w];
    }
};

fn Loops(comptime op: Op, comptime w: usize) type {
    return struct {
        const T = op.Total();
        const Block = [w]T;
        const step: Step = .{
            .addFn = add,
            .mergeFn = merge,
            .totalFn = total,
            .op = op,
            .w = w,
            .in = undefined,
            .byte = undefined,
            .absent = null,
        };
        /// A row's values. `picks`: through an index.
        fn Reader(comptime picks: bool) type {
            return struct {
                at: [w][*]const i64,
                pick: if (picks) [w][*]const u32 else void,

                inline fn of(from: *const [4]From) @This() {
                    var r: @This() = undefined;
                    inline for (&r.at, from[0..w]) |*a, f| a.* = f.at;
                    if (picks) inline for (&r.pick, from[0..w]) |*p, f| {
                        p.* = f.pick orelse &identity;
                    };
                    return r;
                }
                inline fn row(r: *const @This(), i: usize) [w]i64 {
                    var x: [w]i64 = undefined;
                    inline for (&x, 0..) |*o, j| o.* = r.at[j][if (picks) r.pick[j][i] else i];
                    return x;
                }
            };
        }
        inline fn plus(b: *align(4) Block, x: [w]i64) bool {
            var out: u1 = 0;
            inline for (b, x) |*s, v| {
                if (op == .sum64) {
                    const r = @addWithOverflow(s.*, v);
                    s.* = r[0];
                    out |= r[1];
                } else s.* += v;
            }
            return out != 0;
        }
        /// `plus`, where a value may be absent: without a branch, it adds 0.
        inline fn plusSome(b: *align(4) Block, x: [w]i64, word: u32) bool {
            var y: [w]i64 = undefined;
            inline for (&y, x, 0..) |*o, v, j| o.* = v & -@as(i64, word >> j & 1);
            return plus(b, y);
        }
        inline fn blockAt(rec: Bytes, byte: u16) *align(4) Block {
            return @ptrCast(@alignCast(rec + byte));
        }

        fn add(
            s: *const Step,
            base: Bytes,
            rows: *const Rows,
            from: *const [4]From,
            there: ?*const There,
            counting: bool,
        ) bool {
            const picks = for (from[0..w]) |f| {
                if (f.pick != null) break true;
            } else false;
            switch (picks) {
                inline else => |p| switch (rows.to) {
                    .one => |g| return if (there) |t| some(p, s, g.in(base), t, rows.n, from) else one(p, s, g.in(base), rows.n, from),
                    .some => |x| {
                        var both: There = undefined;
                        return some(p, s, x.it.in(base), both.less(there, x.to, rows.n), rows.n, from);
                    },
                    .each => |to| switch (counting) {
                        inline else => |c| return if (there) |t|
                            eachSome(p, c, s, base, to[0..rows.n], t, from)
                        else
                            each(p, c, base, s.byte, to[0..rows.n], from),
                    },
                },
            }
        }
        noinline fn each(
            comptime picks: bool,
            comptime counting: bool,
            base: Bytes,
            byte: u16,
            to: []const Place,
            from: *const [4]From,
        ) bool {
            const v: Reader(picks) = .of(from);
            var out = false;
            for (to, 0..) |p, i| {
                const rec = p.in(base);
                if (counting) @as(*align(4) Head, @ptrCast(rec)).n += 1;
                if (plus(blockAt(rec, byte), v.row(i))) out = true;
            }
            return out;
        }
        noinline fn eachSome(
            comptime picks: bool,
            comptime counting: bool,
            s: *const Step,
            base: Bytes,
            to: []const Place,
            there: *const There,
            from: *const [4]From,
        ) bool {
            const v: Reader(picks) = .of(from);
            const absent = s.absent.?;
            var out = false;
            for (to, there.word[0..to.len], 0..) |p, word, i| {
                const rec = p.in(base);
                if (counting) @as(*align(4) Head, @ptrCast(rec)).n += 1;
                if (plusSome(blockAt(rec, s.byte), v.row(i), word)) out = true;
                const gone: *align(4) [w]u32 = @ptrCast(@alignCast(rec + absent));
                inline for (gone, 0..) |*g, j| g.* += word >> (There.gone + j) & 1;
            }
            return out;
        }
        /// All one group's: its totals stay in registers, so no row waits for the last one's store.
        noinline fn one(comptime picks: bool, s: *const Step, rec: Bytes, n: usize, from: *const [4]From) bool {
            const v: Reader(picks) = .of(from);
            var b = blockAt(rec, s.byte).*;
            var out = false;
            for (0..n) |i| {
                if (plus(&b, v.row(i))) out = true;
            }
            blockAt(rec, s.byte).* = b;
            return out;
        }
        /// One group's, less what is not there.
        noinline fn some(
            comptime picks: bool,
            s: *const Step,
            rec: Bytes,
            there: *const There,
            n: usize,
            from: *const [4]From,
        ) bool {
            const v: Reader(picks) = .of(from);
            var b = blockAt(rec, s.byte).*;
            var gone: [w]u32 = @splat(0);
            var out = false;
            for (there.word[0..n], 0..) |word, i| {
                if (plusSome(&b, v.row(i), word)) out = true;
                inline for (&gone, 0..) |*g, j| g.* += word >> (There.gone + j) & 1;
            }
            blockAt(rec, s.byte).* = b;
            // Without NULLs in the plan there are none here: every row that is not there went nowhere.
            if (s.absent != null) for (s.counts(rec), gone) |*c, g| {
                c.* += g;
            };
            return out;
        }
        /// `n` records, `stride` bytes apart, into as many others.
        fn merge(s: *const Step, to: Bytes, from: ConstBytes, n: usize, stride: usize) bool {
            var out = false;
            for (0..n) |i| {
                const x: *align(4) const Block = @ptrCast(@alignCast(from + i * stride + s.byte));
                const b = blockAt(@alignCast(to + i * stride), s.byte);
                for (b, x) |*d, v| {
                    const r = @addWithOverflow(d.*, v);
                    d.* = r[0];
                    if (r[1] != 0) out = true;
                }
                if (s.absent) |at| {
                    const c: *align(4) const [w]u32 = @ptrCast(@alignCast(from + i * stride + at));
                    for (s.counts(@alignCast(to + i * stride)), c) |*d, v| d.* += v;
                }
            }
            return out;
        }
        fn total(block: ConstBytes, lane: usize) i128 {
            return @as(*align(4) const Block, @ptrCast(block))[lane];
        }
    };
}

pub const Layout = struct {
    pub const max_sums = 16;

    bytes: u16 = @sizeOf(Head),
    buf: [max_sums]Step = undefined,
    len: u8 = 0,
    /// Each SUM's step and lane, by the order they were added in.
    where: [max_sums]struct { step: u8, lane: u8 } = undefined,
    sums: u8 = 0,
    /// Some inputs may be NULL, which every step then allows for.
    nullable: bool,

    pub fn init(nullable: bool) Layout {
        return .{ .nullable = nullable };
    }
    /// A SUM of each of `in`, in blocks of 4, 2 and 1.
    pub fn add(l: *Layout, op: Op, in: []const u8) void {
        var at: usize = 0;
        while (at < in.len) {
            const left = in.len - at;
            const w: u8 = if (left >= 4) 4 else if (left >= 2) 2 else 1;
            var s: Step = .of(op, w);
            s.in = @splat(0);
            @memcpy(s.in[0..w], in[at..][0..w]);
            s.byte = l.bytes;
            l.bytes += w * @as(u16, if (op == .sum64) 8 else 16);
            if (l.nullable) {
                s.absent = l.bytes;
                l.bytes += w * 4;
            }
            for (l.where[l.sums..][0..w], 0..) |*x, lane| x.* = .{ .step = l.len, .lane = @intCast(lane) };
            l.sums += w;
            l.buf[l.len] = s;
            l.len += 1;
            at += w;
        }
    }
    pub fn steps(l: *const Layout) []const Step {
        return l.buf[0..l.len];
    }
    pub inline fn head(_: *const Layout, rec: Bytes) *align(4) Head {
        return @ptrCast(rec);
    }
    /// Whether a batch's inputs are those the plan knows of.
    pub fn check(l: *const Layout, in: []const Input) error{BadColumn}!void {
        for (l.steps()) |*s| for (s.in[0..s.w]) |i| {
            if (i >= in.len or in[i].bytes != 4 and in[i].bytes != 8) return error.BadColumn;
            if (in[i].levels != null and s.absent == null) return error.BadColumn;
        };
    }
    /// A record without a row.
    pub fn clear(l: *const Layout, rec: Bytes) void {
        @memset(rec[0..l.bytes], 0);
        l.head(rec).first = Head.none;
    }
    /// Adds a tile whose values start at row `start` of the inputs, and counts its rows.
    pub fn fold(l: *const Layout, base: Bytes, rows: *const Rows, in: []const Input, start: usize) error{NotProven}!void {
        var counting = false;
        switch (rows.to) {
            .one => |g| l.head(g.in(base)).n += @intCast(rows.n),
            .some => |x| {
                var n: u32 = 0;
                for (x.to[0..rows.n]) |p| n += @intFromBool(p != .nowhere);
                l.head(x.it.in(base)).n += n;
            },
            // The first step does it on its way.
            .each => counting = true,
        }
        var wide: [4][tile]i64 = undefined;
        var there: There = undefined;
        for (l.steps()) |*s| {
            var from: [4]From = undefined;
            for (from[0..s.w], s.in[0..s.w], wide[0..s.w]) |*f, k, *room| f.* = .of(&in[k].past(start), rows.n, room);
            if (s.addFn(s, base, rows, &from, there.ofLevels(s, in, start, rows.n), counting)) return error.NotProven;
            counting = false;
        }
        std.debug.assert(!counting);
    }
    /// The totals of `n` neighbouring records into as many others. Heads are the caller's.
    pub fn merge(l: *const Layout, to: Bytes, from: ConstBytes, n: usize) error{NotProven}!void {
        for (l.steps()) |*s| if (s.mergeFn(s, to, from, n, l.bytes)) return error.NotProven;
    }
    /// How SUM number `k` is kept.
    pub fn opOf(l: *const Layout, k: usize) Op {
        return l.buf[l.where[k].step].op;
    }
    /// SUM number `k` of a group; null if none of its rows had a value.
    pub fn sum(l: *const Layout, rec: Bytes, k: usize) ?i128 {
        const at = l.where[k];
        const s = &l.buf[at.step];
        if (s.absent != null and s.counts(rec)[at.lane] == l.head(rec).n) return null;
        return s.totalFn(@alignCast(rec + s.byte), at.lane);
    }
};

/// A query's inputs through a list of a tile's rows.
pub const Picked = struct {
    in: [Layout.max_sums]Input,
    pick: [Layout.max_sums][tile]u32,
    levels: [Layout.max_sums][tile]u32,

    pub fn of(p: *Picked, all: []const Input, rows: []const u32) []const Input {
        for (all, p.in[0..all.len], p.pick[0..all.len], p.levels[0..all.len]) |*x, *o, *pick, *levels| {
            o.* = x.*;
            o.pick = if (x.pick) |codes| list: {
                for (pick[0..rows.len], rows) |*d, r| d.* = codes[r];
                break :list pick;
            } else rows.ptr;
            if (x.levels) |l| {
                for (levels[0..rows.len], rows) |*d, r| d.* = l[r];
                o.levels = levels;
            }
        }
        return p.in[0..all.len];
    }
};
