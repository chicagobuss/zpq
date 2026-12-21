//! Fixed-width group records for integer, count, and exact DECIMAL states.
//! Storage is indexed in aligned `u64` words so 128/192-bit updates compile to `add`/`adc` rather than byte shuffles.
const std = @import("std");
const agg = @import("agg.zig");
const ast = @import("ast.zig");
const filter = @import("../filter/ast.zig");
const filter_eval = @import("../filter/eval.zig");
const filter_selection = @import("../filter/selection.zig");

pub const max_calls = 16;
const Kind = enum { count, sum, avg, min, max, sum_d128, avg_d128, sum_d192, avg_d192, min_d, max_d };
const Field = struct {
    kind: Kind,
    /// Offset in `u64` words within each group record.
    off: u16,
    unsigned: bool = false,
    shared_sum: bool = false,
};

/// Hardware-backed INT32/INT64 DECIMAL columns satisfy |v| <= 2^63, so |sum| <= (2^63 - 1) * 2^63 < 2^127.
fn narrowDec(arg: ast.Expr) bool {
    return arg == .col_ref and (arg.col_ref.physical_type == .INT32 or arg.col_ref.physical_type == .INT64);
}

fn avgKindForSum(kind: Kind) ?Kind {
    return switch (kind) {
        .sum => .avg,
        .sum_d128 => .avg_d128,
        .sum_d192 => .avg_d192,
        else => null,
    };
}

pub const State = struct {
    fields: [max_calls]Field = undefined,
    /// Words (`u64`) per group record.
    stride: usize = 0,
    words: std.ArrayList(u64) = .empty,

    /// No float representation or merge order changes. Unsupported tuples keep the established union path.
    pub fn configure(self: *State, calls: []const agg.AggCall) void {
        std.debug.assert(self.words.items.len == 0);
        self.stride = 0;
        if (calls.len == 0 or calls.len > max_calls) return;
        var nullable = false;
        for (calls, 0..) |c, i| {
            const kind: Kind = switch (c.func) {
                .count => .count,
                .sum => if (c.result == .i64)
                    .sum
                else if (c.result == .dec and c.arg != null and c.offset == 0)
                    (if (narrowDec(c.arg.?)) .sum_d128 else .sum_d192)
                else
                    return,
                .avg => if (c.arg != null and c.arg.?.typeOf() == .i64)
                    .avg
                else if (c.arg != null and c.arg.?.typeOf() == .dec)
                    (if (narrowDec(c.arg.?)) .avg_d128 else .avg_d192)
                else
                    return,
                .min => if (c.result == .i64) .min else if (c.result == .dec) .min_d else return,
                .max => if (c.result == .i64) .max else if (c.result == .dec) .max_d else return,
                .count_distinct, .var_samp, .var_pop, .stddev_samp, .stddev_pop, .approx_count_distinct, .quantile_cont, .string_agg, .arg_max, .arg_min => return,
            };
            // COUNT may evaluate arbitrary expressions; its state is still only a counter.
            self.fields[i] = .{ .kind = kind, .off = 0, .unsigned = if (c.arg) |a|
                a == .col_ref and a.col_ref.unsigned_64
            else
                false };
            nullable = nullable or switch (kind) {
                .sum, .min, .max, .sum_d128, .sum_d192, .min_d, .max_d => true,
                .count, .avg, .avg_d128, .avg_d192 => false,
            };
        }
        // Sharing must not delay the first argument evaluation past another call's possible error.
        // A preceding AVG, or the immediately following call, preserves that evaluation order.
        var off: u16 = if (nullable) 1 else 0;
        for (calls, 0..) |c, i| {
            const f = &self.fields[i];
            if (c.offset == 0) if (avgKindForSum(f.kind)) |ak| for (calls, 0..) |other, j| {
                if (self.fields[j].kind == ak and (j < i or j == i + 1) and sameInput(c, other)) {
                    f.shared_sum = true;
                    break;
                }
            };
            if (f.shared_sum) continue;
            f.off = off;
            off += switch (f.kind) {
                .count, .min, .max => 1,
                .sum, .sum_d128, .min_d, .max_d => 2,
                .avg, .avg_d128, .sum_d192 => 3,
                .avg_d192 => 4,
            };
        }
        for (calls, 0..) |c, i| if (self.fields[i].shared_sum) {
            const ak = avgKindForSum(self.fields[i].kind).?;
            for (calls, 0..) |other, j| {
                if (self.fields[j].kind == ak and (j < i or j == i + 1) and sameInput(c, other)) {
                    self.fields[i].off = self.fields[j].off;
                    break;
                }
            }
        };
        self.stride = off;
    }

    fn sameInput(a: agg.AggCall, b: agg.AggCall) bool {
        if (a.arg == null or b.arg == null or !ast.Expr.eql(a.arg.?, b.arg.?)) return false;
        if (a.where == null or b.where == null) return a.where == null and b.where == null;
        return filter.eql(a.where.?, b.where.?);
    }

    pub inline fn held(self: *const State) usize {
        return self.words.capacity * 8;
    }
    pub fn projected(self: *const State, groups: usize) usize {
        const need = groups * self.stride;
        return 8 * if (need <= self.words.capacity) self.words.capacity else std.ArrayList(u64).growCapacity(need);
    }
    pub fn reserve(self: *State, gpa: std.mem.Allocator, groups: usize) !void {
        try self.words.ensureTotalCapacity(gpa, groups * self.stride);
    }
    pub fn append(self: *State) void {
        const at = self.words.items.len;
        self.words.items.len += self.stride;
        @memset(self.words.items[at..], 0);
    }

    inline fn readI128(w: [*]const u64) i128 {
        return @bitCast((@as(u128, w[1]) << 64) | w[0]);
    }
    inline fn writeI128(w: [*]u64, v: i128) void {
        const u: u128 = @bitCast(v);
        w[0] = @truncate(u);
        w[1] = @truncate(u >> 64);
    }
    inline fn readI192(w: [*]const u64) i192 {
        const hi: i192 = @as(i64, @bitCast(w[2]));
        const lo: i192 = (@as(u128, w[1]) << 64) | w[0];
        return (hi << 128) | lo;
    }
    inline fn writeI192(w: [*]u64, v: i192) void {
        const u: u192 = @bitCast(v);
        w[0] = @truncate(u);
        w[1] = @truncate(u >> 64);
        w[2] = @truncate(u >> 128);
    }
    inline fn decFromI128(x: i128, n: u64) agg.DecSum {
        return .{ .lo = @bitCast(x), .hi = if (x < 0) -1 else 0, .n = n };
    }
    inline fn extreme(word: u64, unsigned: bool) i128 {
        return if (unsigned) word else @as(i64, @bitCast(word));
    }

    pub inline fn count(self: *const State, g: usize, i: usize) u64 {
        return self.words.items[g * self.stride + self.fields[i].off];
    }

    pub inline fn addCount(self: *const State, g: usize, i: usize, n: u64) void {
        self.words.items[g * self.stride + self.fields[i].off] += n;
    }

    pub fn foldRows(
        self: *const State,
        i: usize,
        values: ?filter_eval.Batch.Column,
        sel: *const filter_selection.SelectionVector,
        ids: []const u32,
        rows: ?[]const u32,
        offset: i64,
    ) void {
        const f = self.fields[i];
        if (f.shared_sum) return;
        const words = self.words.items.ptr;
        const stride = self.stride;
        const off: usize = f.off;
        if (f.kind == .count) {
            if (rows) |rs| {
                for (rs) |r| if (sel.isActive(r)) {
                    words[@as(usize, ids[r]) * stride + off] += 1;
                };
            } else {
                const full = sel.len / 64;
                for (sel.mask[0..full], 0..) |m, wi| {
                    const base_r = wi * 64;
                    if (m == std.math.maxInt(u64)) {
                        for (0..64) |bit| words[@as(usize, ids[base_r + bit]) * stride + off] += 1;
                    } else {
                        var bits = m;
                        while (bits != 0) : (bits &= bits - 1) {
                            words[@as(usize, ids[base_r + @ctz(bits)]) * stride + off] += 1;
                        }
                    }
                }
                const tail = sel.len - full * 64;
                if (tail != 0) {
                    var bits = sel.mask[full] & ((@as(u64, 1) << @intCast(tail)) - 1);
                    const base_r = full * 64;
                    while (bits != 0) : (bits &= bits - 1) {
                        words[@as(usize, ids[base_r + @ctz(bits)]) * stride + off] += 1;
                    }
                }
            }
            return;
        }
        const mask = @as(u64, 1) << @intCast(i);
        switch (f.kind) {
            .count => unreachable,
            inline else => |kind| switch (values.?) {
                inline .i32, .i64, .i128 => |c| foldTyped(
                    kind,
                    @TypeOf(c.values[0]),
                    words,
                    stride,
                    off,
                    mask,
                    f.unsigned,
                    c.values.ptr,
                    sel,
                    ids,
                    rows,
                    offset,
                ),
                else => unreachable,
            },
        }
    }

    fn foldTyped(
        comptime kind: Kind,
        comptime T: type,
        words: [*]u64,
        stride: usize,
        off: usize,
        mask: u64,
        unsigned: bool,
        vals: [*]const T,
        sel: *const filter_selection.SelectionVector,
        ids: []const u32,
        rows: ?[]const u32,
        offset: i64,
    ) void {
        if (rows) |rs| {
            for (rs) |r| if (sel.isActive(r)) {
                foldStep(kind, T, words, stride, off, mask, unsigned, vals[r], ids[r], offset);
            };
            return;
        }
        const full = sel.len / 64;
        for (sel.mask[0..full], 0..) |m, wi| {
            const base_r = wi * 64;
            if (m == std.math.maxInt(u64)) {
                for (0..64) |bit| {
                    foldStep(kind, T, words, stride, off, mask, unsigned, vals[base_r + bit], ids[base_r + bit], offset);
                }
            } else {
                var bits = m;
                while (bits != 0) : (bits &= bits - 1) {
                    const r = base_r + @ctz(bits);
                    foldStep(kind, T, words, stride, off, mask, unsigned, vals[r], ids[r], offset);
                }
            }
        }
        const tail = sel.len - full * 64;
        if (tail != 0) {
            var bits = sel.mask[full] & ((@as(u64, 1) << @intCast(tail)) - 1);
            const base_r = full * 64;
            while (bits != 0) : (bits &= bits - 1) {
                const r = base_r + @ctz(bits);
                foldStep(kind, T, words, stride, off, mask, unsigned, vals[r], ids[r], offset);
            }
        }
    }

    inline fn foldStep(
        comptime kind: Kind,
        comptime T: type,
        words: [*]u64,
        stride: usize,
        off: usize,
        mask: u64,
        unsigned: bool,
        raw: T,
        g: u32,
        offset: i64,
    ) void {
        const v: i128 = switch (T) {
            i32 => raw,
            i64 => if ((kind == .sum or kind == .avg or kind == .min or kind == .max) and unsigned)
                @as(u64, @bitCast(raw))
            else
                raw,
            i128 => raw,
            else => unreachable,
        };
        const base = @as(usize, g) * stride;
        const w = words + base + off;
        switch (kind) {
            .count => unreachable,
            .avg, .avg_d128 => {
                writeI128(w, readI128(w) + v);
                w[2] += 1;
            },
            .avg_d192 => {
                writeI192(w, readI192(w) + v);
                w[3] += 1;
            },
            .sum => {
                const fl = &words[base];
                writeI128(w, readI128(w) + v + offset);
                if (fl.* & mask == 0) fl.* |= mask;
            },
            .sum_d128 => {
                const fl = &words[base];
                writeI128(w, readI128(w) + v);
                if (fl.* & mask == 0) fl.* |= mask;
            },
            .sum_d192 => {
                const fl = &words[base];
                writeI192(w, readI192(w) + v);
                if (fl.* & mask == 0) fl.* |= mask;
            },
            .min, .max => {
                const fl = &words[base];
                const present = fl.* & mask != 0;
                const old = extreme(w[0], unsigned);
                const x = if (!present) v else if (kind == .min) @min(old, v) else @max(old, v);
                w[0] = @truncate(@as(u128, @bitCast(x)));
                if (!present) fl.* |= mask;
            },
            .min_d, .max_d => {
                const fl = &words[base];
                const present = fl.* & mask != 0;
                const old = readI128(w);
                const x = if (!present) v else if (kind == .min_d) @min(old, v) else @max(old, v);
                writeI128(w, x);
                if (!present) fl.* |= mask;
            },
        }
    }

    pub fn addDecPartials(self: *const State, i: usize, partials: []const agg.DecSum, gid_of: []const u32) void {
        const f = self.fields[i];
        if (f.shared_sum) return;
        const words = self.words.items.ptr;
        const stride = self.stride;
        const off: usize = f.off;
        const mask = @as(u64, 1) << @intCast(i);
        switch (f.kind) {
            inline .sum_d128, .avg_d128, .sum_d192, .avg_d192 => |kind| {
                for (partials, gid_of) |delta, gid| {
                    if (delta.n == 0) continue;
                    const base = @as(usize, gid) * stride;
                    const w = words + base + off;
                    switch (kind) {
                        .sum_d128 => {
                            writeI128(w, readI128(w) + @as(i128, @intCast(delta.get())));
                            words[base] |= mask;
                        },
                        .avg_d128 => {
                            writeI128(w, readI128(w) + @as(i128, @intCast(delta.get())));
                            w[2] += delta.n;
                        },
                        .sum_d192 => {
                            writeI192(w, readI192(w) + delta.get());
                            words[base] |= mask;
                        },
                        .avg_d192 => {
                            writeI192(w, readI192(w) + delta.get());
                            w[3] += delta.n;
                        },
                        else => unreachable,
                    }
                }
            },
            else => unreachable,
        }
    }

    pub fn mergePartials(
        self: *const State,
        i: usize,
        comptime T: type,
        vals: []const T,
        seen: []const u64,
        gid_of: []const u32,
        offset: i64,
    ) void {
        const f = self.fields[i];
        if (f.shared_sum) return;
        const words = self.words.items.ptr;
        const stride = self.stride;
        const off: usize = f.off;
        const mask = @as(u64, 1) << @intCast(i);
        switch (f.kind) {
            .count => unreachable,
            inline else => |kind| {
                for (vals, seen, gid_of) |val, n, gid| {
                    if (n == 0) continue;
                    const base = @as(usize, gid) * stride;
                    const w = words + base + off;
                    switch (kind) {
                        .count => unreachable,
                        .sum => if (T == i128) {
                            writeI128(w, readI128(w) + val + @as(i128, offset) * n);
                            words[base] |= mask;
                        } else unreachable,
                        .avg => if (T == i128) {
                            writeI128(w, readI128(w) + val);
                            w[2] += n;
                        } else unreachable,
                        .sum_d128 => {
                            writeI128(w, readI128(w) + @as(i128, @intCast(val)));
                            words[base] |= mask;
                        },
                        .avg_d128 => {
                            writeI128(w, readI128(w) + @as(i128, @intCast(val)));
                            w[2] += n;
                        },
                        .sum_d192 => {
                            writeI192(w, readI192(w) + val);
                            words[base] |= mask;
                        },
                        .avg_d192 => {
                            writeI192(w, readI192(w) + val);
                            w[3] += n;
                        },
                        .min, .max => if (T == i128) {
                            const fl = &words[base];
                            const present = fl.* & mask != 0;
                            const old = extreme(w[0], f.unsigned);
                            const x = if (!present) val else if (kind == .min) @min(old, val) else @max(old, val);
                            w[0] = @truncate(@as(u128, @bitCast(x)));
                            if (!present) fl.* |= mask;
                        } else unreachable,
                        .min_d, .max_d => if (T == i128) {
                            const fl = &words[base];
                            const present = fl.* & mask != 0;
                            const old = readI128(w);
                            const x = if (!present) val else if (kind == .min_d) @min(old, val) else @max(old, val);
                            writeI128(w, x);
                            if (!present) fl.* |= mask;
                        } else unreachable,
                    }
                }
            },
        }
    }

    pub inline fn read(self: *const State, g: usize, i: usize) agg.Accumulator {
        const f = self.fields[i];
        const base = g * self.stride;
        const w = self.words.items.ptr + base + f.off;
        const count_w: usize = if (f.kind == .sum_d192) 3 else 2;
        const present = if (f.shared_sum)
            w[count_w] != 0
        else
            self.words.items[base] & (@as(u64, 1) << @intCast(i)) != 0;
        return switch (f.kind) {
            .count => .{ .count = w[0] },
            .sum => .{ .sum_i = if (present) readI128(w) else null },
            .avg => .{ .avg = agg.AvgState.fromInt(readI128(w), w[2]) },
            .min => .{ .min_i = if (present) extreme(w[0], f.unsigned) else null },
            .max => .{ .max_i = if (present) extreme(w[0], f.unsigned) else null },
            .sum_d128 => .{ .sum_d = if (present) decFromI128(readI128(w), if (f.shared_sum) w[2] else 1) else .{} },
            .avg_d128 => .{ .avg_d = decFromI128(readI128(w), w[2]) },
            .sum_d192 => .{ .sum_d = if (present) .{
                .lo = (@as(u128, w[1]) << 64) | w[0],
                .hi = @bitCast(w[2]),
                .n = if (f.shared_sum) w[3] else 1,
            } else .{} },
            .avg_d192 => .{ .avg_d = .{
                .lo = (@as(u128, w[1]) << 64) | w[0],
                .hi = @bitCast(w[2]),
                .n = w[3],
            } },
            .min_d => .{ .min_d = if (present) readI128(w) else null },
            .max_d => .{ .max_d = if (present) readI128(w) else null },
        };
    }

    /// Integer output without expanding the record into the scalar accumulator union.
    pub inline fn integer(self: *const State, g: usize, i: usize) ?i128 {
        const f = self.fields[i];
        const base = g * self.stride;
        const w = self.words.items.ptr + base + f.off;
        if (f.kind == .count) return w[0];
        const present = if (f.shared_sum)
            w[2] != 0
        else
            self.words.items[base] & (@as(u64, 1) << @intCast(i)) != 0;
        if (!present) return null;
        return switch (f.kind) {
            .sum => readI128(w),
            .min, .max => extreme(w[0], f.unsigned),
            .count, .avg, .sum_d128, .avg_d128, .sum_d192, .avg_d192, .min_d, .max_d => unreachable,
        };
    }

    pub fn write(self: *const State, g: usize, i: usize, a: agg.Accumulator) void {
        const f = self.fields[i];
        const base = g * self.stride;
        const w = self.words.items.ptr + base + f.off;
        const present: ?bool = switch (f.kind) {
            .sum => a.sum_i != null,
            .min => a.min_i != null,
            .max => a.max_i != null,
            .sum_d128, .sum_d192 => a.sum_d.n != 0,
            .min_d => a.min_d != null,
            .max_d => a.max_d != null,
            .count, .avg, .avg_d128, .avg_d192 => null,
        };
        if (present) |p| if (!f.shared_sum) {
            const bit = @as(u64, 1) << @intCast(i);
            const flags = &self.words.items[base];
            flags.* = if (p) flags.* | bit else flags.* & ~bit;
        };
        switch (f.kind) {
            .count => w[0] = a.count,
            .sum => writeI128(w, a.sum_i orelse 0),
            .avg => {
                writeI128(w, a.avg.intSum());
                w[2] = a.avg.count;
            },
            .min => w[0] = @truncate(@as(u128, @bitCast(a.min_i orelse 0))),
            .max => w[0] = @truncate(@as(u128, @bitCast(a.max_i orelse 0))),
            .sum_d128 => writeI128(w, if (a.sum_d.n != 0) @intCast(a.sum_d.get()) else 0),
            .avg_d128 => {
                writeI128(w, @intCast(a.avg_d.get()));
                w[2] = a.avg_d.n;
            },
            .sum_d192 => writeI192(w, if (a.sum_d.n != 0) a.sum_d.get() else 0),
            .avg_d192 => {
                writeI192(w, a.avg_d.get());
                w[3] = a.avg_d.n;
            },
            .min_d => writeI128(w, a.min_d orelse 0),
            .max_d => writeI128(w, a.max_d orelse 0),
        }
    }
};
