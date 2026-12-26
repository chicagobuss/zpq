//! `median` and `quantile_cont`: DuckDB 2.0's continuous quantile of a list of doubles. NaNs order last (as DuckDB
//! orders doubles), the position is `(n - 1) * q`, and a position between two values interpolates them as its compiled
//! `lo * (1 - d) + hi * d` does, with the fused multiply-add the x86-64 build contracts it to.
const std = @import("std");
const testing = std.testing;

const Pair = struct { lo: f64, hi: f64 };
const Scan = struct { m: usize, sorted: bool, fallback: bool };

fn lessNanLast(_: void, a: f64, b: f64) bool {
    if (std.math.isNan(a)) return false;
    if (std.math.isNan(b)) return true;
    return a < b;
}

/// Strict total order (finite ascending, -0.0 before +0.0, NaNs last by bit pattern), used when mixed zero signs or
/// distinct NaN bit patterns require deterministic ordering across workers.
fn lessTotal(_: void, a: f64, b: f64) bool {
    const na = std.math.isNan(a);
    const nb = std.math.isNan(b);
    if (na or nb) {
        if (na != nb) return nb; // NaNs order last
        return @as(u64, @bitCast(a)) < @as(u64, @bitCast(b));
    }
    if (a < b) return true;
    if (b < a) return false;
    return std.math.signbit(a) and !std.math.signbit(b);
}

fn interpolate(lo: f64, hi: f64, rn: f64, frn: usize) f64 {
    // NaNs sort last; return either NaN endpoint directly so FMA NaN propagation
    // doesn't pick different bit patterns on x86 vs ARM.
    if (std.math.isNan(lo)) return lo;
    if (std.math.isNan(hi)) return hi;
    if (std.math.isInf(lo) and std.math.isInf(hi) and lo != hi) {
        return std.math.nan(f64);
    }
    const d = rn - @as(f64, @floatFromInt(frn));
    return @mulAdd(f64, lo, 1.0 - d, hi * d);
}

/// Multiple continuous quantiles `qs` (0 to 1) of `values`, partitioned in place once for all requested `q` values.
/// Mixed zero signs (`+0.0` and `-0.0`) or distinct NaN bit patterns fall back to `lessTotal` so results are
/// bit-identical across worker counts; NaN endpoints and `(-Inf, +Inf)` are handled identically on x86 and ARM.
pub fn selectMany(values: []f64, qs: []const f64, out: []?f64) void {
    std.debug.assert(qs.len == out.len);
    if (values.len == 0) {
        @memset(out, null);
        return;
    }
    if (qs.len == 0) return;

    const scan = partitionNans(values);
    if (scan.fallback) {
        std.sort.pdq(f64, values, {}, lessTotal);
        fillQuantiles(values, qs, out);
        return;
    }
    if (scan.sorted) {
        fillQuantiles(values, qs, out);
        return;
    }

    const m = scan.m;
    if (qs.len == 1) {
        const rn = @as(f64, @floatFromInt(values.len - 1)) * qs[0];
        const frn: usize = @intFromFloat(@floor(rn));
        const crn: usize = @intFromFloat(@ceil(rn));
        std.debug.assert(crn == frn or crn == frn + 1);
        if (frn >= m) {
            out[0] = if (frn == crn) values[frn] else interpolate(values[frn], values[crn], rn, frn);
            return;
        }
        const xs = values[0..m];
        if (crn >= m) {
            out[0] = interpolate(maxSlice(xs), values[crn], rn, frn);
            return;
        }
        if (frn == crn) {
            out[0] = if (frn == 0)
                minSlice(xs)
            else if (frn == m - 1)
                maxSlice(xs)
            else
                selectPair(xs, frn, false).lo;
            return;
        }
        const pair = selectPair(xs, frn, true);
        out[0] = interpolate(pair.lo, pair.hi, rn, frn);
        return;
    }

    if (m > 0) {
        const xs = values[0..m];
        if (qs.len <= 32) {
            var raw: [64]usize = undefined;
            var n_raw: usize = 0;
            for (qs) |q| {
                const rn = @as(f64, @floatFromInt(values.len - 1)) * q;
                const frn: usize = @intFromFloat(@floor(rn));
                const crn: usize = @intFromFloat(@ceil(rn));
                if (frn < m) {
                    raw[n_raw] = frn;
                    n_raw += 1;
                }
                if (crn != frn and crn < m) {
                    raw[n_raw] = crn;
                    n_raw += 1;
                }
            }
            if (n_raw > 0) {
                std.sort.insertion(usize, raw[0..n_raw], {}, std.sort.asc(usize));
                var u: usize = 1;
                for (raw[1..n_raw]) |idx| {
                    if (idx != raw[u - 1]) {
                        raw[u] = idx;
                        u += 1;
                    }
                }
                selectRange(xs, 0, m, raw[0..u], std.math.log2_int(usize, @max(m, 2)) + 1);
            }
        } else {
            std.sort.pdq(f64, xs, {}, std.sort.asc(f64));
        }
    }
    fillQuantiles(values, qs, out);
}

fn fillQuantiles(values: []const f64, qs: []const f64, out: []?f64) void {
    const last = @as(f64, @floatFromInt(values.len - 1));
    for (qs, out) |q, *slot| {
        const rn = last * q;
        const frn: usize = @intFromFloat(@floor(rn));
        const crn: usize = @intFromFloat(@ceil(rn));
        slot.* = if (frn == crn) values[frn] else interpolate(values[frn], values[crn], rn, frn);
    }
}

/// Deterministic introselect placing every strictly increasing index in `targets_in` (within `lo_in..hi_in`) at its
/// sorted position inside NaN-free `xs`. Recurses on the smaller subrange and loops on the larger (`O(log n)` stack).
fn selectRange(xs: []f64, lo_in: usize, hi_in: usize, targets_in: []const usize, bad_in: usize) void {
    var lo = lo_in;
    var hi = hi_in;
    var targets = targets_in;
    var bad_allowed = bad_in;
    var balanced = true;

    while (targets.len > 0) {
        const len = hi - lo;
        if (len <= 24) {
            std.sort.insertion(f64, xs[lo..hi], {}, std.sort.asc(f64));
            return;
        }
        if (targets.len == 1) {
            const k = targets[0];
            if (k == lo) {
                var best = lo;
                for (lo + 1..hi) |i| {
                    if (xs[i] < xs[best]) best = i;
                }
                std.mem.swap(f64, &xs[lo], &xs[best]);
                return;
            }
            if (k == hi - 1) {
                var best = lo;
                for (lo + 1..hi) |i| {
                    if (xs[i] > xs[best]) best = i;
                }
                std.mem.swap(f64, &xs[hi - 1], &xs[best]);
                return;
            }
        }
        if (!balanced) {
            if (bad_allowed == 0) {
                std.sort.pdq(f64, xs[lo..hi], {}, std.sort.asc(f64));
                return;
            }
            bad_allowed -= 1;
            breakPatterns(xs, lo, hi);
        }

        const pivot_idx = choosePivot(xs, lo, hi);
        if (lo > 0 and !(xs[lo - 1] < xs[pivot_idx])) {
            const eq_end = partitionEqual(xs, lo, hi, pivot_idx);
            var skip: usize = 0;
            while (skip < targets.len and targets[skip] < eq_end) skip += 1;
            targets = targets[skip..];
            lo = eq_end;
            balanced = true;
            continue;
        }

        const mid = partition(xs, lo, hi, pivot_idx);
        var split: usize = 0;
        while (split < targets.len and targets[split] < mid) split += 1;
        const left = targets[0..split];
        const right_start = if (split < targets.len and targets[split] == mid) split + 1 else split;
        const right = targets[right_start..];

        if (left.len == 0 and right.len == 0) return;
        if (left.len == 0) {
            lo = mid + 1;
            targets = right;
            balanced = (hi - lo) <= len - len / 8;
            continue;
        }
        if (right.len == 0) {
            hi = mid;
            targets = left;
            balanced = (hi - lo) <= len - len / 8;
            continue;
        }

        if (mid - lo < hi - (mid + 1)) {
            selectRange(xs, lo, mid, left, bad_allowed);
            lo = mid + 1;
            targets = right;
            balanced = (hi - lo) <= len - len / 8;
        } else {
            selectRange(xs, mid + 1, hi, right, bad_allowed);
            hi = mid;
            targets = left;
            balanced = (hi - lo) <= len - len / 8;
        }
    }
}

/// Original full-sort path, kept as the bit-exact fallback when `values` mixes `+0.0` and `-0.0` or distinct NaN
/// bit patterns (where unstable ordering chooses which equal-comparing bit pattern lands at `frn`/`crn`).
fn contPdq(values: []f64, q: f64) f64 {
    std.sort.pdq(f64, values, {}, lessNanLast);
    const rn = @as(f64, @floatFromInt(values.len - 1)) * q;
    const frn: usize = @intFromFloat(@floor(rn));
    const crn: usize = @intFromFloat(@ceil(rn));
    if (frn == crn) return values[frn];
    const d = rn - @as(f64, @floatFromInt(frn));
    return @mulAdd(f64, values[frn], 1.0 - d, values[crn] * d);
}

/// The quantile `q` (0 to 1) of `values`, partitioned in place; null over none.
pub fn cont(values: []f64, q: f64) ?f64 {
    if (values.len == 0) return null;
    const scan = partitionNans(values);
    if (scan.fallback) return contPdq(values, q);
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
    if (frn >= m) {
        if (frn == crn) return values[frn];
        const d = rn - @as(f64, @floatFromInt(frn));
        return @mulAdd(f64, values[frn], 1.0 - d, values[crn] * d);
    }
    const xs = values[0..m];
    if (crn >= m) {
        // `frn == m - 1` and `crn == m` (all NaNs share one bit pattern); interpolate with the exact max non-NaN.
        const lo = maxSlice(xs);
        const d = rn - @as(f64, @floatFromInt(frn));
        return @mulAdd(f64, lo, 1.0 - d, values[crn] * d);
    }
    if (frn == crn) {
        if (frn == 0) return minSlice(xs);
        if (frn == m - 1) return maxSlice(xs);
        return selectPair(xs, frn, false).lo;
    }
    const pair = selectPair(xs, frn, true);
    const d = rn - @as(f64, @floatFromInt(frn));
    return @mulAdd(f64, pair.lo, 1.0 - d, pair.hi * d);
}

/// Scans `values` read-only first to detect mixed zero signs (`+0.0` and `-0.0`) or distinct NaN bit patterns; if
/// either occurs, returns `.fallback = true` leaving `values` untouched for `contPdq`. Otherwise detects already
/// non-decreasing NaN-free inputs in one pass, or compacts non-NaNs to `values[0..m]` with NaNs in `values[m..]`.
fn partitionNans(values: []f64) Scan {
    var m: usize = 0;
    var prev = -std.math.inf(f64);
    var zero_mask: u2 = 0;
    while (m < values.len) : (m += 1) {
        const x = values[m];
        const bits: u64 = @bitCast(x);
        if ((bits << 1) == 0) {
            zero_mask |= @as(u2, 1) << @intCast(bits >> 63);
            if (zero_mask == 3) return .{ .m = 0, .sorted = false, .fallback = true };
        }
        if (std.math.isNan(x) or x < prev) break;
        prev = x;
    }
    if (m == values.len) return .{ .m = m, .sorted = true, .fallback = false };

    while (m < values.len) : (m += 1) {
        const x = values[m];
        if (std.math.isNan(x)) break;
        const bits: u64 = @bitCast(x);
        if ((bits << 1) == 0) {
            zero_mask |= @as(u2, 1) << @intCast(bits >> 63);
            if (zero_mask == 3) return .{ .m = 0, .sorted = false, .fallback = true };
        }
    }
    if (m == values.len) return .{ .m = m, .sorted = false, .fallback = false };

    // Finish scanning read-only before mutating `values` so a fallback sees the original input order.
    const first_nan_bits: u64 = @bitCast(values[m]);
    for (values[m + 1 ..]) |x| {
        const bits: u64 = @bitCast(x);
        if (std.math.isNan(x)) {
            if (bits != first_nan_bits) return .{ .m = 0, .sorted = false, .fallback = true };
        } else if ((bits << 1) == 0) {
            zero_mask |= @as(u2, 1) << @intCast(bits >> 63);
            if (zero_mask == 3) return .{ .m = 0, .sorted = false, .fallback = true };
        }
    }

    var dst = m;
    for (values[m + 1 ..], m + 1..) |x, i| {
        if (!std.math.isNan(x)) {
            values[i] = values[dst];
            values[dst] = x;
            dst += 1;
        }
    }
    return .{ .m = dst, .sorted = false, .fallback = false };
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

fn expectBitEqual(want: ?f64, got: ?f64) !void {
    if (want == null) {
        try testing.expectEqual(@as(?f64, null), got);
        return;
    }
    try testing.expect(got != null);
    try testing.expectEqual(@as(u64, @bitCast(want.?)), @as(u64, @bitCast(got.?)));
}

test "quantile_cont is DuckDB 2.0.0's" {
    const T = testing;
    const one = struct {
        fn f(xs: []f64, q: f64) ?f64 {
            var out: [1]?f64 = undefined;
            selectMany(xs, &.{q}, &out);
            return out[0];
        }
    }.f;
    var odd = [_]f64{ 7, 1, 3, 9, 5 };
    try T.expectEqual(@as(?f64, 5), one(&odd, 0.5));
    try T.expectEqual(@as(?f64, 1), one(&odd, 0));
    try T.expectEqual(@as(?f64, 9), one(&odd, 1));
    var even = [_]f64{ 1.1, 2.2, 7.3, 9.9 };
    try T.expectEqual(@as(?f64, 4.75), one(&even, 0.5));
    // A quantile between two values, and NaN and infinity: NaN sorts last, infinity interpolates to itself.
    var spread = [_]f64{ 1.5, std.math.nan(f64), 2.5, std.math.inf(f64) };
    try T.expectEqual(@as(?f64, std.math.inf(f64)), one(&spread, 0.5));
    try T.expect(std.math.isNan(one(&spread, 1).?));
    var none = [_]f64{};
    try T.expectEqual(@as(?f64, null), one(&none, 0.5));
}

test "quantile_cont quickselect is bit-identical to full sort across randomized and boundary inputs" {
    var prng = std.Random.DefaultPrng.init(7);
    const r = prng.random();
    const pos_nan: f64 = @bitCast(@as(u64, 0x7ff8_0000_0000_0000));
    const neg_nan: f64 = @bitCast(@as(u64, 0xfff8_0000_0000_0000));
    const payload_nan: f64 = @bitCast(@as(u64, 0x7ff8_0000_0000_0001));
    var buf: [2048]f64 = undefined;
    var ref_buf: [2048]f64 = undefined;
    var det_buf: [2048]f64 = undefined;

    for (0..600) |round| {
        const n: usize = switch (round % 5) {
            0 => 1 + r.uintLessThan(usize, 32),
            1 => 25 + r.uintLessThan(usize, 64),
            else => 1 + r.uintLessThan(usize, buf.len),
        };
        const mode = round % 10;
        for (buf[0..n], 0..) |*x, idx| {
            x.* = switch (mode) {
                0 => switch (r.uintLessThan(u8, 10)) {
                    0 => pos_nan,
                    1 => @floatFromInt(r.uintLessThan(u8, 4)),
                    else => r.float(f64) * 100 - 50,
                },
                1 => r.float(f64) * 1000 - 500, // NaN-free continuous
                2 => @floatFromInt(r.uintLessThan(u8, 3)), // heavy duplicates
                3 => 42.5, // all equal
                4 => @floatFromInt(idx), // sorted ascending
                5 => @floatFromInt(n - idx), // sorted descending
                6 => @floatFromInt(@min(idx, n - 1 - idx)), // organ-pipe
                7 => switch (r.uintLessThan(u8, 5)) { // mixed ±0.0 with ±1 and ±NaN
                    0 => -0.0,
                    1 => 0.0,
                    2 => -1.0,
                    3 => 1.0,
                    else => neg_nan,
                },
                8 => switch (r.uintLessThan(u8, 6)) { // distinct NaN bit patterns
                    0 => pos_nan,
                    1 => neg_nan,
                    2 => payload_nan,
                    else => r.float(f64) * 10 - 5,
                },
                else => switch (r.uintLessThan(u8, 8)) { // infinities, zeros, NaNs
                    0 => pos_nan,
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

        const q: f64 = switch (round % 8) {
            0 => 0.5,
            1 => 0.0,
            2 => 1.0,
            3 => 0.95,
            4 => 0.05,
            5 => 0.0001,
            6 => 1.0 / 3.0,
            else => r.float(f64),
        };
        const want = contPdq(ref_buf[0..n], q);
        const got = cont(buf[0..n], q);
        const det = cont(det_buf[0..n], q);
        try expectBitEqual(want, got);
        try expectBitEqual(got, det);

        // Permutation invariant: exact multiset of 64-bit patterns is preserved.
        const got_bits: []u64 = @ptrCast(buf[0..n]);
        const ref_bits: []u64 = @ptrCast(ref_buf[0..n]);
        std.sort.pdq(u64, got_bits, {}, std.sort.asc(u64));
        std.sort.pdq(u64, ref_bits, {}, std.sort.asc(u64));
        try testing.expectEqualSlices(u64, ref_bits, got_bits);
    }
}

test "quantile_cont NaN boundaries, mixed zero signs, distinct NaNs, and adversarial patterns" {
    const pos_nan: f64 = @bitCast(@as(u64, 0x7ff8_0000_0000_0000));
    const neg_nan: f64 = @bitCast(@as(u64, 0xfff8_0000_0000_0000));
    const payload_nan: f64 = @bitCast(@as(u64, 0x7ff8_0000_0000_0001));

    // All NaN (same pattern and mixed patterns).
    for ([_][4]f64{
        .{ pos_nan, pos_nan, pos_nan, pos_nan },
        .{ neg_nan, pos_nan, payload_nan, neg_nan },
    }) |case| {
        for ([_]f64{ 0.0, 0.25, 0.5, 0.75, 1.0 }) |q| {
            var a = case;
            var b = case;
            try expectBitEqual(contPdq(&b, q), cont(&a, q));
        }
    }

    // Interpolation straddling `frn = m - 1, crn = m` with single-sign `-NaN` and trailing NaN.
    for ([_][4]f64{
        .{ neg_nan, 10.0, 20.0, 30.0 },
        .{ 1.0, 2.0, 3.0, neg_nan },
        .{ -std.math.inf(f64), 0.0, std.math.inf(f64), neg_nan },
    }) |case| {
        for ([_]f64{ 0.0, 0.5, 0.75, 0.9, 1.0 }) |q| {
            var a = case;
            var b = case;
            try expectBitEqual(contPdq(&b, q), cont(&a, q));
        }
    }

    // Mixed `+0.0` and `-0.0` (sorted, reverse, unsorted, and combined with `-NaN`) stay bit-identical to pdq.
    const zero_cases = [_][]const f64{
        &.{ -0.0, 0.0 },
        &.{ 0.0, -0.0 },
        &.{ -1.0, -0.0, 0.0, 1.0 },
        &.{ 0.0, -0.0, 0.0, -0.0, 1.0, 2.0, neg_nan },
        &.{ neg_nan, 0.0, -0.0, 1.0 },
        &.{ 0.0, neg_nan, -0.0, 1.0 },
    };
    var tmp_a: [16]f64 = undefined;
    var tmp_b: [16]f64 = undefined;
    for (zero_cases) |src| {
        for ([_]f64{ 0.0, 0.0001, 0.17, 1.0 / 3.0, 0.5, 0.75, 1.0 }) |q| {
            @memcpy(tmp_a[0..src.len], src);
            @memcpy(tmp_b[0..src.len], src);
            try expectBitEqual(contPdq(tmp_b[0..src.len], q), cont(tmp_a[0..src.len], q));
        }
    }

    // Only -0.0 stays on the fast path and preserves its sign.
    var neg_zeros = [_]f64{ -0.0, -0.0, -0.0, -0.0 };
    for ([_]f64{ 0.0, 0.5, 1.0 }) |q| {
        try expectBitEqual(-0.0, cont(&neg_zeros, q));
    }

    // Unsorted two-value split right at the median boundary (`hi` invariant across partitionEqual).
    var split: [4096]f64 = undefined;
    var split_ref: [4096]f64 = undefined;
    for (&split, 0..) |*x, i| x.* = if (i % 2 == 0) 5.0 else 1.0;
    @memcpy(&split_ref, &split);
    try expectBitEqual(contPdq(&split_ref, 0.5), cont(&split, 0.5));

    // Sawtooth + duplicate mix at large size exercising multi-block partitioning.
    var saw: [4096]f64 = undefined;
    var saw_ref: [4096]f64 = undefined;
    for (&saw, 0..) |*x, i| x.* = @floatFromInt((i * 37) % 13);
    @memcpy(&saw_ref, &saw);
    for ([_]f64{ 0.0, 0.1, 0.5, 0.9, 0.99, 1.0 }) |q| {
        var a = saw;
        var b = saw_ref;
        try expectBitEqual(contPdq(b[0..], q), cont(a[0..], q));
    }
}

test "selectMany matches full lessTotal sort bit-for-bit across randomized and boundary cases" {
    var prng = std.Random.DefaultPrng.init(19);
    const r = prng.random();
    const pos_nan: f64 = @bitCast(@as(u64, 0x7ff8_0000_0000_0000));
    const neg_nan: f64 = @bitCast(@as(u64, 0xfff8_0000_0000_0000));
    const payload_nan: f64 = @bitCast(@as(u64, 0xfff8_0000_0000_0123));

    var buf: [2048]f64 = undefined;
    var ref: [2048]f64 = undefined;
    var qs_buf: [40]f64 = undefined;
    var got_buf: [40]?f64 = undefined;
    var want_buf: [40]?f64 = undefined;

    for (0..600) |round| {
        const n: usize = switch (round % 5) {
            0 => 1 + r.uintLessThan(usize, 32),
            1 => 25 + r.uintLessThan(usize, 64),
            else => 1 + r.uintLessThan(usize, buf.len),
        };
        const mode = round % 10;
        for (buf[0..n], 0..) |*x, idx| {
            x.* = switch (mode) {
                0 => switch (r.uintLessThan(u8, 10)) {
                    0 => pos_nan,
                    1 => @floatFromInt(r.uintLessThan(u8, 4)),
                    else => r.float(f64) * 100 - 50,
                },
                1 => r.float(f64) * 1000 - 500,
                2 => @floatFromInt(r.uintLessThan(u8, 3)),
                3 => 42.5,
                4 => @floatFromInt(idx),
                5 => @floatFromInt(n - idx),
                6 => @floatFromInt(@min(idx, n - 1 - idx)),
                7 => switch (r.uintLessThan(u8, 5)) {
                    0 => -0.0,
                    1 => 0.0,
                    2 => -1.0,
                    3 => 1.0,
                    else => neg_nan,
                },
                8 => switch (r.uintLessThan(u8, 6)) {
                    0 => pos_nan,
                    1 => neg_nan,
                    2 => payload_nan,
                    else => r.float(f64) * 10 - 5,
                },
                else => switch (r.uintLessThan(u8, 8)) {
                    0 => pos_nan,
                    1 => -std.math.inf(f64),
                    2 => std.math.inf(f64),
                    3 => -0.0,
                    4 => 0.0,
                    else => r.float(f64) * 10 - 5,
                },
            };
        }
        @memcpy(ref[0..n], buf[0..n]);

        const k: usize = switch (round % 5) {
            0 => 1,
            1 => 2,
            2 => 5,
            3 => 11,
            else => 40,
        };
        for (qs_buf[0..k], 0..) |*q, i| {
            q.* = if (i == 0 and k == 1) switch (round % 6) {
                0 => 0.0,
                1 => 0.5,
                2 => 1.0,
                3 => 0.95,
                4 => 1.0 / 3.0,
                else => r.float(f64),
            } else r.float(f64);
        }

        std.sort.pdq(f64, ref[0..n], {}, lessTotal);
        fillQuantiles(ref[0..n], qs_buf[0..k], want_buf[0..k]);
        selectMany(buf[0..n], qs_buf[0..k], got_buf[0..k]);
        for (want_buf[0..k], got_buf[0..k]) |w, g| try expectBitEqual(w, g);

        const got_bits: []u64 = @ptrCast(buf[0..n]);
        const ref_bits: []u64 = @ptrCast(ref[0..n]);
        std.sort.pdq(u64, got_bits, {}, std.sort.asc(u64));
        std.sort.pdq(u64, ref_bits, {}, std.sort.asc(u64));
        try testing.expectEqualSlices(u64, ref_bits, got_bits);
    }

    // Empty returns nulls; crn-only payload NaN and (-Inf, +Inf) match across k=1 and k=3.
    var empty: [0]f64 = .{};
    var eo: [2]?f64 = .{ 1.0, 2.0 };
    selectMany(&empty, &.{ 0.25, 0.75 }, &eo);
    try testing.expectEqual(@as(?f64, null), eo[0]);
    try testing.expectEqual(@as(?f64, null), eo[1]);

    const qs3 = [_]f64{ 0.0, 0.5, 1.0 };
    var o3: [3]?f64 = undefined;
    var cn = [_]f64{ 1.0, payload_nan };
    selectMany(&cn, &qs3, &o3);
    try expectBitEqual(payload_nan, o3[1]);
    var cn1 = [_]f64{ 1.0, payload_nan };
    var o1: [1]?f64 = undefined;
    selectMany(&cn1, &.{0.5}, &o1);
    try expectBitEqual(payload_nan, o1[0]);

    var infs = [_]f64{ -std.math.inf(f64), std.math.inf(f64) };
    selectMany(&infs, &qs3, &o3);
    try expectBitEqual(std.math.nan(f64), o3[1]);
    var infs1 = [_]f64{ -std.math.inf(f64), std.math.inf(f64) };
    selectMany(&infs1, &.{0.5}, &o1);
    try expectBitEqual(std.math.nan(f64), o1[0]);
}
