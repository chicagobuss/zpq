//! `median` and `quantile_cont`: DuckDB 2.0's continuous quantile of a list of doubles. NaNs order last (as DuckDB
//! orders doubles), the position is `(n - 1) * q`, and a position between two values interpolates them as its compiled
//! `lo * (1 - d) + hi * d` does, with the fused multiply-add the x86-64 build contracts it to.
const std = @import("std");
const testing = std.testing;

const Pair = struct { lo: f64, hi: f64 };
const Scan = struct { m: usize, sorted: bool };

/// The quantile `q` (0 to 1) of `values`, partitioned in place; null over none.
pub fn cont(values: []f64, q: f64) ?f64 {
    if (values.len == 0) return null;
    const scan = partitionNans(values);
    const rn = @as(f64, @floatFromInt(values.len - 1)) * q;
    const frn: usize = @intFromFloat(@floor(rn));
    const crn: usize = @intFromFloat(@ceil(rn));
    std.debug.assert(crn == frn or crn == frn + 1);
    if (scan.sorted) {
        if (frn == crn) return values[frn];
        const d = rn - @as(f64, @floatFromInt(frn));
        return @mulAdd(f64, values[frn], 1.0 - d, values[crn] * d);
    }
    const m = scan.m;
    if (crn >= m) {
        if (frn == crn) return values[frn];
        const d = rn - @as(f64, @floatFromInt(frn));
        // `values[crn]` is NaN, so the interpolated result is NaN without needing `values[frn]`.
        return @mulAdd(f64, 0.0, 1.0 - d, values[crn] * d);
    }
    const xs = values[0..m];
    if (frn == crn) {
        if (frn == 0) return minSlice(xs);
        if (frn == m - 1) return maxSlice(xs);
        return selectPair(xs, frn, false).lo;
    }
    const pair = selectPair(xs, frn, true);
    const d = rn - @as(f64, @floatFromInt(frn));
    return @mulAdd(f64, pair.lo, 1.0 - d, pair.hi * d);
}

/// Moves every non-NaN to `values[0..m]` and leaves NaNs in `values[m..]`. Read-only when no NaNs exist, and detects
/// already non-decreasing NaN-free inputs in one pass so sorted columns need no partitioning.
fn partitionNans(values: []f64) Scan {
    var m: usize = 0;
    var prev = -std.math.inf(f64);
    while (m < values.len) : (m += 1) {
        const x = values[m];
        if (std.math.isNan(x) or x < prev) break;
        prev = x;
    }
    if (m == values.len) return .{ .m = m, .sorted = true };
    while (m < values.len and !std.math.isNan(values[m])) : (m += 1) {}
    if (m == values.len) return .{ .m = m, .sorted = false };
    var i = m + 1;
    while (i < values.len) : (i += 1) {
        const x = values[i];
        if (!std.math.isNan(x)) {
            values[i] = values[m];
            values[m] = x;
            m += 1;
        }
    }
    return .{ .m = m, .sorted = false };
}

fn minSlice(xs: []const f64) f64 {
    var best = xs[0];
    for (xs[1..]) |x| {
        if (x < best) best = x;
    }
    return best;
}

fn maxSlice(xs: []const f64) f64 {
    var best = xs[0];
    for (xs[1..]) |x| {
        if (x > best) best = x;
    }
    return best;
}

/// Deterministic introselect over NaN-free `xs`. Returns the `k`-th least value and, when `want_next` is true
/// (`k + 1 < xs.len`), the `(k + 1)`-th least value without scanning outside the active partition.
/// Loop invariants:
/// - `lo <= k < hi <= xs.len`
/// - if `lo > 0`: `xs[lo - 1] <= x` for every `x` in `xs[lo..hi]`
/// - if `hi < xs.len`: `xs[hi]` is `min(xs[hi..])` and `x <= xs[hi]` for every `x` in `xs[lo..hi]`
fn selectPair(xs: []f64, k: usize, want_next: bool) Pair {
    std.debug.assert(k < xs.len);
    std.debug.assert(!want_next or k + 1 < xs.len);

    var lo: usize = 0;
    var hi: usize = xs.len;
    var bad_allowed: usize = std.math.log2_int(usize, @max(xs.len, 2)) + 1;
    var balanced = true;

    while (hi - lo > 24) {
        const len = hi - lo;
        if (!balanced) {
            if (bad_allowed == 0) {
                std.sort.pdq(f64, xs[lo..hi], {}, std.sort.asc(f64));
                return .{ .lo = xs[k], .hi = if (want_next) xs[k + 1] else 0 };
            }
            bad_allowed -= 1;
            breakPatterns(xs, lo, hi);
        }

        const pivot_idx = choosePivot(xs, lo, hi);

        // When the pivot equals `xs[lo - 1]`, it is the minimum of `xs[lo..hi]`; group equal values in one pass.
        if (lo > 0 and !(xs[lo - 1] < xs[pivot_idx])) {
            const eq_end = partitionEqual(xs, lo, hi, pivot_idx);
            if (k < eq_end) {
                const hi_val = if (!want_next)
                    0
                else if (k + 1 < eq_end)
                    xs[k + 1]
                else if (eq_end < hi)
                    minSlice(xs[eq_end..hi])
                else
                    xs[hi];
                return .{ .lo = xs[k], .hi = hi_val };
            }
            lo = eq_end;
            balanced = true;
            continue;
        }

        const mid = partition(xs, lo, hi, pivot_idx);
        if (k == mid) {
            const hi_val = if (!want_next)
                0
            else if (mid + 1 < hi)
                minSlice(xs[mid + 1 .. hi])
            else
                xs[hi];
            return .{ .lo = xs[mid], .hi = hi_val };
        }
        if (k < mid) {
            hi = mid;
        } else {
            lo = mid + 1;
        }
        balanced = (hi - lo) <= len - len / 8;
    }

    std.sort.insertion(f64, xs[lo..hi], {}, std.sort.asc(f64));
    return .{ .lo = xs[k], .hi = if (want_next) xs[k + 1] else 0 };
}

fn sort3(xs: []f64, a: usize, b: usize, c: usize) void {
    if (xs[b] < xs[a]) std.mem.swap(f64, &xs[b], &xs[a]);
    if (xs[c] < xs[b]) std.mem.swap(f64, &xs[c], &xs[b]);
    if (xs[b] < xs[a]) std.mem.swap(f64, &xs[b], &xs[a]);
}

/// Deterministic median-of-three, or Tukey's ninther when `hi - lo >= 50`.
fn choosePivot(xs: []f64, lo: usize, hi: usize) usize {
    const len = hi - lo;
    const q1 = lo + len / 4;
    const mid = lo + (len / 4) * 2;
    const q3 = lo + (len / 4) * 3;
    if (len >= 50) {
        sort3(xs, q1 - 1, q1, q1 + 1);
        sort3(xs, mid - 1, mid, mid + 1);
        sort3(xs, q3 - 1, q3, q3 + 1);
    }
    sort3(xs, q1, mid, q3);
    return mid;
}

/// Deterministic xorshift swaps inside `xs[lo..hi]` after an imbalanced split to defeat adversarial layouts.
fn breakPatterns(xs: []f64, lo: usize, hi: usize) void {
    @branchHint(.cold);
    const len = hi - lo;
    if (len < 8) return;
    var rand: u64 = @intCast(len);
    const modulus = std.math.ceilPowerOfTwoAssert(u64, len);
    const mid = lo + (len / 4) * 2;
    var i = mid - 1;
    while (i <= mid + 1) : (i += 1) {
        rand ^= rand << 13;
        rand ^= rand >> 7;
        rand ^= rand << 17;
        var other: usize = @intCast(rand & (modulus - 1));
        if (other >= len) other -= len;
        std.mem.swap(f64, &xs[i], &xs[lo + other]);
    }
}

/// Branchless BlockQuicksort partition of `xs[lo..hi]` around `xs[pivot_idx]`:
/// `xs[lo..mid]` < pivot, `xs[mid]` == pivot, `xs[mid + 1..hi]` >= pivot.
fn partition(xs: []f64, lo: usize, hi: usize, pivot_idx: usize) usize {
    std.mem.swap(f64, &xs[lo], &xs[pivot_idx]);
    const pivot = xs[lo];

    var i = lo + 1;
    var j = hi - 1;

    while (i <= j and xs[i] < pivot) i += 1;
    while (i <= j and !(xs[j] < pivot)) j -= 1;

    if (i > j) {
        std.mem.swap(f64, &xs[j], &xs[lo]);
        return j;
    }

    std.mem.swap(f64, &xs[i], &xs[j]);
    i += 1;
    j -= 1;

    const block_size = 64;
    var offsets_l: [block_size]u8 align(std.atomic.cache_line) = undefined;
    var offsets_r: [block_size]u8 align(std.atomic.cache_line) = undefined;

    var offsets_l_base = i;
    var offsets_r_base = j;
    var num_l: usize = 0;
    var num_r: usize = 0;
    var start_l: usize = 0;
    var start_r: usize = 0;

    while (i <= j) {
        const num_unknown = j + 1 - i;
        const left_split = if (num_l == 0)
            @min(block_size, if (num_r == 0) num_unknown / 2 else num_unknown)
        else
            0;
        const right_split = if (num_r == 0)
            @min(block_size, num_unknown - left_split)
        else
            0;

        for (0..left_split) |off| {
            offsets_l[num_l] = @intCast(off);
            num_l += @intFromBool(!(xs[i + off] < pivot));
        }
        i += left_split;

        for (0..right_split) |off| {
            offsets_r[num_r] = @intCast(off);
            num_r += @intFromBool(xs[j - off] < pivot);
        }
        j -= right_split;

        const num = @min(num_l, num_r);
        for (0..num) |m| {
            std.mem.swap(
                f64,
                &xs[offsets_l_base + offsets_l[start_l + m]],
                &xs[offsets_r_base - offsets_r[start_r + m]],
            );
        }
        num_l -= num;
        num_r -= num;
        start_l += num;
        start_r += num;

        if (num_l == 0) {
            start_l = 0;
            offsets_l_base = i;
        }
        if (num_r == 0) {
            start_r = 0;
            offsets_r_base = j;
        }
    }

    if (num_l > 0) {
        while (num_l > 0) {
            num_l -= 1;
            std.mem.swap(f64, &xs[offsets_l_base + offsets_l[start_l + num_l]], &xs[j]);
            j -= 1;
        }
    } else if (num_r > 0) {
        while (num_r > 0) {
            num_r -= 1;
            std.mem.swap(f64, &xs[offsets_r_base - offsets_r[start_r + num_r]], &xs[i]);
            i += 1;
        }
        j = i - 1;
    }

    std.mem.swap(f64, &xs[j], &xs[lo]);
    return j;
}

/// Partitions `xs[lo..hi]` (all >= `xs[pivot_idx]`) into `xs[lo..eq_end]` == pivot and `xs[eq_end..hi]` > pivot.
fn partitionEqual(xs: []f64, lo: usize, hi: usize, pivot_idx: usize) usize {
    std.mem.swap(f64, &xs[lo], &xs[pivot_idx]);
    const pivot = xs[lo];
    var i = lo + 1;
    var j = hi - 1;
    while (true) {
        while (i <= j and !(pivot < xs[i])) i += 1;
        while (i <= j and pivot < xs[j]) j -= 1;
        if (i > j) break;
        std.mem.swap(f64, &xs[i], &xs[j]);
        i += 1;
        j -= 1;
    }
    return i;
}

fn refLessNanLast(_: void, a: f64, b: f64) bool {
    if (std.math.isNan(a)) return false;
    if (std.math.isNan(b)) return true;
    return a < b;
}

fn refCont(values: []f64, q: f64) ?f64 {
    if (values.len == 0) return null;
    std.sort.pdq(f64, values, {}, refLessNanLast);
    const rn = @as(f64, @floatFromInt(values.len - 1)) * q;
    const frn: usize = @intFromFloat(@floor(rn));
    const crn: usize = @intFromFloat(@ceil(rn));
    if (frn == crn) return values[frn];
    const d = rn - @as(f64, @floatFromInt(frn));
    return @mulAdd(f64, values[frn], 1.0 - d, values[crn] * d);
}

fn expectSameResult(want: ?f64, got: ?f64) !void {
    if (want == null) {
        try testing.expectEqual(@as(?f64, null), got);
        return;
    }
    const w = want.?;
    const g = got.?;
    if (std.math.isNan(w)) {
        try testing.expect(std.math.isNan(g));
    } else if (w == 0.0 and g == 0.0) {
        // Both pdq and quickselect treat -0.0 and +0.0 as equal; sign matches when only one sign is present.
        return;
    } else {
        try testing.expectEqual(@as(u64, @bitCast(w)), @as(u64, @bitCast(g)));
    }
}

test "quantile_cont is DuckDB 2.0.0's" {
    const T = testing;
    var odd = [_]f64{ 7, 1, 3, 9, 5 };
    try T.expectEqual(@as(?f64, 5), cont(&odd, 0.5));
    try T.expectEqual(@as(?f64, 1), cont(&odd, 0));
    try T.expectEqual(@as(?f64, 9), cont(&odd, 1));
    var even = [_]f64{ 1.1, 2.2, 7.3, 9.9 };
    try T.expectEqual(@as(?f64, 4.75), cont(&even, 0.5));
    // A quantile between two values, and NaN and infinity: NaN sorts last, infinity interpolates to itself.
    var spread = [_]f64{ 1.5, std.math.nan(f64), 2.5, std.math.inf(f64) };
    try T.expectEqual(@as(?f64, std.math.inf(f64)), cont(&spread, 0.5));
    try T.expect(std.math.isNan(cont(&spread, 1).?));
    var none = [_]f64{};
    try T.expectEqual(@as(?f64, null), cont(&none, 0.5));
}

test "quantile_cont quickselect matches full sort across randomized and boundary inputs" {
    var prng = std.Random.DefaultPrng.init(7);
    const r = prng.random();
    var buf: [2048]f64 = undefined;
    var ref_buf: [2048]f64 = undefined;
    var det_buf: [2048]f64 = undefined;

    for (0..400) |round| {
        const n: usize = switch (round % 5) {
            0 => 1 + r.uintLessThan(usize, 32),
            1 => 25 + r.uintLessThan(usize, 64),
            else => 1 + r.uintLessThan(usize, buf.len),
        };
        const mode = round % 8;
        for (buf[0..n], 0..) |*x, idx| {
            x.* = switch (mode) {
                0 => switch (r.uintLessThan(u8, 10)) {
                    0 => std.math.nan(f64),
                    1 => @floatFromInt(r.uintLessThan(u8, 4)),
                    else => r.float(f64) * 100 - 50,
                },
                1 => r.float(f64) * 1000 - 500, // NaN-free continuous
                2 => @floatFromInt(r.uintLessThan(u8, 3)), // heavy duplicates
                3 => 42.5, // all equal
                4 => @floatFromInt(idx), // sorted ascending
                5 => @floatFromInt(n - idx), // sorted descending
                6 => @floatFromInt(@min(idx, n - 1 - idx)), // organ-pipe
                else => switch (r.uintLessThan(u8, 8)) { // infinities, zeros, NaNs
                    0 => std.math.nan(f64),
                    1 => -std.math.inf(f64),
                    2 => std.math.inf(f64),
                    3 => -0.0,
                    4 => 0.0,
                    else => r.float(f64) * 10 - 5,
                },
            };
        }
        @memcpy(ref_buf[0..n], buf[0..n]);
        @memcpy(det_buf[0..n], buf[0..n]);

        const q: f64 = switch (round % 6) {
            0 => 0.5,
            1 => 0.0,
            2 => 1.0,
            3 => 0.95,
            4 => 0.05,
            else => r.float(f64),
        };
        const want = refCont(ref_buf[0..n], q);
        const got = cont(buf[0..n], q);
        const det = cont(det_buf[0..n], q);
        try expectSameResult(want, got);
        // Determinism: identical inputs yield bit-identical outputs.
        try testing.expectEqual(@as(u64, @bitCast(got.?)), @as(u64, @bitCast(det.?)));

        // Permutation invariant: partitioning never drops or corrupts elements.
        std.sort.pdq(f64, buf[0..n], {}, refLessNanLast);
        for (ref_buf[0..n], buf[0..n]) |a, b| {
            if (std.math.isNan(a)) {
                try testing.expect(std.math.isNan(b));
            } else if (a == 0.0) {
                try testing.expectEqual(@as(f64, 0.0), b);
            } else {
                try testing.expectEqual(@as(u64, @bitCast(a)), @as(u64, @bitCast(b)));
            }
        }
    }
}

test "quantile_cont NaN boundaries, all-NaN, signed zero, and adversarial patterns" {
    // All NaN.
    var all_nan = [_]f64{ std.math.nan(f64), std.math.nan(f64), std.math.nan(f64) };
    for ([_]f64{ 0.0, 0.25, 0.5, 0.75, 1.0 }) |q| {
        try testing.expect(std.math.isNan(cont(&all_nan, q).?));
    }

    // Interpolation straddling the last non-NaN and first NaN (`frn = 1 < m = 2 <= crn = 2`), plus trailing NaN.
    var boundary = [_]f64{ std.math.nan(f64), 10.0, 20.0 };
    try testing.expectEqual(@as(?f64, 20.0), cont(&boundary, 0.5));
    try testing.expect(std.math.isNan(cont(&boundary, 0.75).?));
    var trailing_nan = [_]f64{ 1.0, 2.0, 3.0, std.math.nan(f64) };
    try testing.expectEqual(@as(?f64, 2.5), cont(&trailing_nan, 0.5));
    try testing.expect(std.math.isNan(cont(&trailing_nan, 0.75).?));
    try testing.expect(std.math.isNan(cont(&trailing_nan, 1.0).?));

    // Only -0.0 preserves its sign.
    var neg_zeros = [_]f64{ -0.0, -0.0, -0.0, -0.0 };
    for ([_]f64{ 0.0, 0.5, 1.0 }) |q| {
        try testing.expectEqual(@as(u64, @bitCast(@as(f64, -0.0))), @as(u64, @bitCast(cont(&neg_zeros, q).?)));
    }

    // Unsorted two-value split right at the median boundary (`hi` invariant across partitionEqual).
    var split: [4096]f64 = undefined;
    var split_ref: [4096]f64 = undefined;
    for (&split, 0..) |*x, i| x.* = if (i % 2 == 0) 5.0 else 1.0;
    @memcpy(&split_ref, &split);
    try expectSameResult(refCont(&split_ref, 0.5), cont(&split, 0.5));

    // Sawtooth + duplicate mix at large size exercising multi-block partitioning.
    var saw: [4096]f64 = undefined;
    var saw_ref: [4096]f64 = undefined;
    for (&saw, 0..) |*x, i| x.* = @floatFromInt((i * 37) % 13);
    @memcpy(&saw_ref, &saw);
    for ([_]f64{ 0.0, 0.1, 0.5, 0.9, 0.99, 1.0 }) |q| {
        var a = saw;
        var b = saw_ref;
        try expectSameResult(refCont(&b, q), cont(&a, q));
    }
}
