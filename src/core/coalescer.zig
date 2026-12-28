const std = @import("std");
const Allocator = std.mem.Allocator;

/// Unmeasured S3 latency uses this gap: wide enough to join nearby column chunks, under the cap below.
pub const s3_gap_default: u64 = 1 << 20;
/// Cap on `bandwidth × first-byte latency`.
pub const s3_gap_max: u64 = 2 << 20;

/// What the link moves while a request waits for its first byte: 80 MB/s x 25 ms. On S3 a Lambda beside the bucket took
/// as long for 16 requests more as for 37 MiB, and for 20 more as for 33 MiB: about 2 MB for each.
/// It is the same everywhere, so that the same query sends the same requests on any line.
const round_trip_bytes: u64 = 2_000_000;

/// The longest gap that is worth reading along while `in_flight` requests are under way all the time. One request less
/// then spares the query that part of a round trip, since the others wait beside it. But the bytes of the gap take
/// their time on the link that all of them share.
pub fn gapWorthARequest(in_flight: usize) u64 {
    return round_trip_bytes / @max(1, in_flight);
}

/// One range in a dispatch. `object` is the file: a merge never crosses it. `group` is the row group that will hold
/// the bytes. `gap_cap` is that object's latency limit.
pub const Piece = struct {
    object: u32,
    group: u32,
    start: u64,
    end: u64,
    gap_cap: u64,
};

/// A span the dispatch will fetch and hold. `group` is the row group whose buffer contains it.
pub const PlannedSpan = struct {
    object: u32,
    group: u32,
    start: u64,
    end: u64,

    pub fn len(self: PlannedSpan) u64 {
        return self.end - self.start;
    }
};

/// One plan for every range fetched together. The wave target is `ceil(spans / in_flight)`, counted across objects.
/// Touching ranges in one object (and, for a window, one row group) join first. The remaining gaps are sorted once
/// by size, then object, then offset, and walked in that order: a merge deletes one gap and does not change any
/// other gap's size. A gap is kept only while it fits the latency cap, `amp_cap` (twice the original selected bytes
/// of this dispatch), and `window_cap` when this dispatch is a window. A window also refuses a merge that would
/// cross row groups, so each group's buffer is exactly the spans it is charged for. Call this once. Planning the
/// resulting spans again would treat gap bytes as selected and read more than `amp_cap`.
pub fn coalesceDispatch(
    allocator: Allocator,
    pieces: []const Piece,
    in_flight: usize,
    amp_cap: u64,
    window_cap: ?u64,
) ![]const PlannedSpan {
    return coalesceDispatchInner(allocator, pieces, in_flight, amp_cap, window_cap, null);
}

fn coalesceDispatchInner(
    allocator: Allocator,
    pieces: []const Piece,
    in_flight: usize,
    amp_cap: u64,
    window_cap: ?u64,
    visits: ?*usize,
) ![]const PlannedSpan {
    if (pieces.len == 0) return &.{};

    const Node = struct {
        object: u32,
        group: u32,
        start: u64,
        end: u64,
        gap_cap: u64,
    };
    var live: std.ArrayList(Node) = .empty;
    defer live.deinit(allocator);
    try live.ensureTotalCapacity(allocator, pieces.len);
    const order = try allocator.alloc(usize, pieces.len);
    defer allocator.free(order);
    for (order, 0..) |*slot, i| slot.* = i;
    std.mem.sort(usize, order, pieces, struct {
        fn lessThan(p: []const Piece, a: usize, b: usize) bool {
            if (p[a].object != p[b].object) return p[a].object < p[b].object;
            return p[a].start < p[b].start;
        }
    }.lessThan);

    var max_group: u32 = 0;
    for (pieces) |p| max_group = @max(max_group, p.group);
    const charge = try allocator.alloc(u64, @as(usize, max_group) + 1);
    defer allocator.free(charge);
    @memset(charge, 0);

    for (order) |idx| {
        const p = pieces[idx];
        if (live.items.len != 0) {
            const cur = &live.items[live.items.len - 1];
            const same = cur.object == p.object and (window_cap == null or cur.group == p.group);
            if (same and p.start <= cur.end) {
                if (p.end > cur.end) {
                    charge[cur.group] +|= p.end - cur.end;
                    cur.end = p.end;
                }
                cur.gap_cap = @min(cur.gap_cap, p.gap_cap);
                continue;
            }
        }
        // Saturating here and below: each piece lies in a chunk footer open checked, but a footer can claim many huge
        // ones, and a sum past u64 must read as over every cap rather than wrap under one.
        charge[p.group] +|= p.end - p.start;
        live.appendAssumeCapacity(.{
            .object = p.object,
            .group = p.group,
            .start = p.start,
            .end = p.end,
            .gap_cap = p.gap_cap,
        });
    }

    const Gap = struct {
        size: u64,
        object: u32,
        offset: u64,
        left: u32,
    };
    var gaps: std.ArrayList(Gap) = .empty;
    defer gaps.deinit(allocator);
    try gaps.ensureTotalCapacity(allocator, live.items.len);
    for (live.items[0..live.items.len -| 1], 0..) |s, i| {
        const nxt = live.items[i + 1];
        if (s.object != nxt.object) continue;
        if (window_cap != null and s.group != nxt.group) continue;
        if (nxt.start < s.end) continue;
        gaps.appendAssumeCapacity(.{
            .size = nxt.start - s.end,
            .object = s.object,
            .offset = s.start,
            .left = @intCast(i),
        });
    }
    std.mem.sort(Gap, gaps.items, {}, struct {
        fn lessThan(_: void, a: Gap, b: Gap) bool {
            if (a.size != b.size) return a.size < b.size;
            if (a.object != b.object) return a.object < b.object;
            return a.offset < b.offset;
        }
    }.lessThan);

    const n = live.items.len;
    const parent = try allocator.alloc(u32, n);
    defer allocator.free(parent);
    const span_len = try allocator.alloc(u64, n);
    defer allocator.free(span_len);
    const cap = try allocator.alloc(u64, n);
    defer allocator.free(cap);
    const root_group = try allocator.alloc(u32, n);
    defer allocator.free(root_group);
    const accepted = try allocator.alloc(bool, n);
    defer allocator.free(accepted);
    @memset(accepted, false);
    var total: u64 = 0;
    for (live.items, 0..) |s, i| {
        parent[i] = @intCast(i);
        span_len[i] = s.end - s.start;
        cap[i] = s.gap_cap;
        root_group[i] = s.group;
        total +|= span_len[i];
    }

    const flight = @max(in_flight, 1);
    var count = n;
    for (gaps.items) |g| {
        if ((std.math.divCeil(usize, count, flight) catch unreachable) <= 1) break;
        if (visits) |v| v.* += 1;
        const left = findRoot(parent, g.left);
        const right = findRoot(parent, g.left + 1);
        const here = @min(cap[left], cap[right]);
        if (g.size > here) continue;
        if (total +| g.size > amp_cap) continue;
        if (window_cap) |limit| {
            const span = span_len[left] +| g.size +| span_len[right];
            if (span > limit or charge[root_group[left]] +| g.size > limit) continue;
        }
        accepted[g.left] = true;
        span_len[left] = span_len[left] +| g.size +| span_len[right];
        cap[left] = here;
        charge[root_group[left]] +|= g.size;
        total +|= g.size;
        parent[right] = left;
        count -= 1;
    }

    var out: std.ArrayList(PlannedSpan) = .empty;
    errdefer out.deinit(allocator);
    var i: usize = 0;
    while (i < n) {
        const first = live.items[i];
        var end = first.end;
        var j = i;
        while (j + 1 < n and accepted[j]) {
            j += 1;
            end = live.items[j].end;
        }
        try out.append(allocator, .{
            .object = first.object,
            .group = first.group,
            .start = first.start,
            .end = end,
        });
        i = j + 1;
    }
    return out.toOwnedSlice(allocator);
}

fn findRoot(parent: []u32, start: u32) u32 {
    var i = start;
    while (parent[i] != i) {
        const p = parent[i];
        parent[i] = parent[p];
        i = p;
    }
    return i;
}

test "a dispatch over pieces whose lengths sum past 2^64 plans them without overflow" {
    // Three files, each claiming a chunk of 2^62.8 bytes: each lies within u64, their sum does not. Disjoint pieces of
    // one file cannot get there; the files' totals add up in the same counters.
    const big: u64 = 7 << 60;
    var pieces: [6]Piece = undefined;
    for (0..3) |f| {
        const obj: u32 = @intCast(f);
        pieces[2 * f] = .{ .object = obj, .group = obj, .start = 0, .end = big / 2, .gap_cap = 1 << 20 };
        pieces[2 * f + 1] = .{ .object = obj, .group = obj, .start = big / 2 + 10, .end = big, .gap_cap = 1 << 20 };
    }
    for ([_]?u64{ null, 1 << 30 }) |window| {
        const planned = try coalesceDispatch(std.testing.allocator, &pieces, 1, std.math.maxInt(u64), window);
        defer std.testing.allocator.free(planned);
        // Every byte still planned, each span within its file; a window keeps each piece apart.
        var covered: [3]u64 = @splat(0);
        for (planned) |sp| covered[sp.object] += sp.end - sp.start;
        for (covered) |c| try std.testing.expect(c >= big - 10);
        if (window != null) try std.testing.expectEqual(@as(usize, 6), planned.len);
    }
}

test "a gap is worth reading along if it takes no longer than its share of a round trip" {
    // At 80 MB/s: 0.39 ms, a 64th of 25 ms, and 3.1 ms, an eighth.
    try std.testing.expectEqual(31_250, gapWorthARequest(64));
    try std.testing.expectEqual(250_000, gapWorthARequest(8));
    // Nobody waits beside a single one.
    try std.testing.expectEqual(2_000_000, gapWorthARequest(1));
    try std.testing.expectEqual(2_000_000, gapWorthARequest(0));
}

test "s3 coalesce at the 64-connection gap keeps a wanted column's far neighbour out, and the 2x budget still caps" {
    const allocator = std.testing.allocator;
    // Two row groups of two wanted chunks (540 KB and 272 KB) 1.2 MB apart, as in a fact table's item_sk and sales_price.
    const cap: u64 = 87_500;
    var pieces: [4]Piece = undefined;
    for (0..2) |g| {
        const base: u64 = g * 6_000_000;
        pieces[g * 2] = .{ .object = 0, .group = @intCast(g), .start = base, .end = base + 540_000, .gap_cap = cap };
        pieces[g * 2 + 1] = .{ .object = 0, .group = @intCast(g), .start = base + 1_740_000, .end = base + 2_012_000, .gap_cap = cap };
    }
    const selected: u64 = 2 * (540_000 + 272_000);
    const apart = try coalesceDispatch(allocator, &pieces, 1, selected * 2, null);
    defer allocator.free(apart);
    try std.testing.expectEqual(@as(usize, 4), apart.len);
    try std.testing.expectEqual(selected, spanBytes(apart));
    // With a gap cap of `s3_gap_max` the same chunks are bridged, and the 2x budget still stops the second.
    var wide = pieces;
    for (&wide) |*p| p.gap_cap = s3_gap_max;
    const bridged = try coalesceDispatch(allocator, &wide, 1, selected * 2, null);
    defer allocator.free(bridged);
    try std.testing.expect(bridged.len < 4);
    try std.testing.expect(spanBytes(bridged) <= selected * 2);
}

fn spanBytes(spans: []const PlannedSpan) u64 {
    var n: u64 = 0;
    for (spans) |s| n += s.len();
    return n;
}

test "a dispatch of eight objects merges each row group's gap and not the hole between objects" {
    const allocator = std.testing.allocator;
    // Eight files, two row groups, two selected columns. Each file's four ranges already fit in one wave, so a
    // per-file plan merges nothing. Together they are two waves. The 262,210-byte gap inside each row group merges;
    // the hole between row groups is past the latency cap.
    const objects = 8;
    const col: u64 = 262210;
    const intra: u64 = 262210;
    const inter: u64 = 8 << 20;
    var pieces: [objects * 4]Piece = undefined;
    for (0..objects) |o| {
        var at: u64 = 4;
        for (0..2) |g| {
            const base = o * 4 + g * 2;
            pieces[base] = .{
                .object = @intCast(o),
                .group = @intCast(g),
                .start = at,
                .end = at + col,
                .gap_cap = 2_000_000,
            };
            at += col + intra;
            pieces[base + 1] = .{
                .object = @intCast(o),
                .group = @intCast(g),
                .start = at,
                .end = at + col,
                .gap_cap = 2_000_000,
            };
            at += col + inter;
        }
    }
    const selected: u64 = objects * 4 * col;
    const planned = try coalesceDispatch(allocator, &pieces, 16, selected * 2, null);
    defer allocator.free(planned);
    try std.testing.expectEqual(@as(usize, 16), planned.len);
    try std.testing.expectEqual(selected + 16 * intra, spanBytes(planned));
    // One file on its own is already a single wave.
    const alone = try coalesceDispatch(allocator, pieces[0..4], 16, 4 * col * 2, null);
    defer allocator.free(alone);
    try std.testing.expectEqual(@as(usize, 4), alone.len);
}

test "a window accepts a funded gap only while the row group's charge still fits" {
    const allocator = std.testing.allocator;
    // Seventeen selected columns, each pair split by the same 1,572,994-byte pad. One merge costs that pad and makes
    // the group's charge 10,488,100. A 9 MiB window refuses it; an 11 MiB window takes exactly one.
    const col: u64 = 524418;
    const pad: u64 = 1_572_994;
    const n = 17;
    var pieces: [n]Piece = undefined;
    var at: u64 = 4;
    for (0..n) |i| {
        pieces[i] = .{ .object = 0, .group = 0, .start = at, .end = at + col, .gap_cap = 2 << 20 };
        at += col + pad;
    }
    const selected: u64 = n * col;
    const amp = selected * 2;
    const tight = try coalesceDispatch(allocator, &pieces, 16, amp, 9216 * 1024);
    defer allocator.free(tight);
    try std.testing.expectEqual(n, tight.len);
    try std.testing.expectEqual(selected, spanBytes(tight));
    for (tight) |s| try std.testing.expect(s.len() <= 9216 * 1024);

    const open = try coalesceDispatch(allocator, &pieces, 16, amp, 11264 * 1024);
    defer allocator.free(open);
    try std.testing.expectEqual(@as(usize, 16), open.len);
    try std.testing.expectEqual(selected + pad, spanBytes(open));
    for (open) |s| try std.testing.expect(s.len() <= 11264 * 1024);
}

test "one plan charges gap bytes once, so a second pass would read past twice the selected bytes" {
    const allocator = std.testing.allocator;
    // Ten columns of 100 bytes. Six gaps of 50, then three of 400. In flight of 2 still wants merges after the small
    // gaps are gone. Twice the original 1,000 bytes stops before the second large gap. Planning again from the spans,
    // as if those gap bytes were selected, would take it.
    var pieces: [10]Piece = undefined;
    var at: u64 = 0;
    for (0..10) |i| {
        pieces[i] = .{ .object = 0, .group = 0, .start = at, .end = at + 100, .gap_cap = 10_000 };
        const gap: u64 = if (i < 6) 50 else 400;
        at += 100 + gap;
    }
    const selected: u64 = 1000;
    const once = try coalesceDispatch(allocator, &pieces, 2, selected * 2, null);
    defer allocator.free(once);
    try std.testing.expectEqual(@as(usize, 3), once.len);
    try std.testing.expectEqual(@as(u64, 1700), spanBytes(once));

    var again_src: [3]Piece = undefined;
    for (once, &again_src) |s, *p| {
        p.* = .{ .object = 0, .group = 0, .start = s.start, .end = s.end, .gap_cap = 10_000 };
    }
    const twice = try coalesceDispatch(allocator, &again_src, 2, spanBytes(once) * 2, null);
    defer allocator.free(twice);
    try std.testing.expect(spanBytes(twice) > selected * 2);
}

/// The rescan planner, kept so a faster walk can be checked against the same spans. Not used on the fetch path.
fn coalesceDispatchOracle(
    allocator: Allocator,
    pieces: []const Piece,
    in_flight: usize,
    amp_cap: u64,
    window_cap: ?u64,
) ![]const PlannedSpan {
    if (pieces.len == 0) return &.{};
    const Live = struct {
        object: u32,
        group: u32,
        start: u64,
        end: u64,
        gap_cap: u64,
    };
    var live: std.ArrayList(Live) = .empty;
    defer live.deinit(allocator);
    try live.ensureTotalCapacity(allocator, pieces.len);
    const order = try allocator.alloc(usize, pieces.len);
    defer allocator.free(order);
    for (order, 0..) |*slot, i| slot.* = i;
    std.mem.sort(usize, order, pieces, struct {
        fn lessThan(p: []const Piece, a: usize, b: usize) bool {
            if (p[a].object != p[b].object) return p[a].object < p[b].object;
            return p[a].start < p[b].start;
        }
    }.lessThan);
    var max_group: u32 = 0;
    for (pieces) |p| max_group = @max(max_group, p.group);
    const charge = try allocator.alloc(u64, @as(usize, max_group) + 1);
    defer allocator.free(charge);
    @memset(charge, 0);
    for (order) |idx| {
        const p = pieces[idx];
        if (live.items.len != 0) {
            const cur = &live.items[live.items.len - 1];
            const same = cur.object == p.object and (window_cap == null or cur.group == p.group);
            if (same and p.start <= cur.end) {
                if (p.end > cur.end) {
                    charge[cur.group] +|= p.end - cur.end;
                    cur.end = p.end;
                }
                cur.gap_cap = @min(cur.gap_cap, p.gap_cap);
                continue;
            }
        }
        charge[p.group] +|= p.end - p.start;
        live.appendAssumeCapacity(.{
            .object = p.object,
            .group = p.group,
            .start = p.start,
            .end = p.end,
            .gap_cap = p.gap_cap,
        });
    }
    var total: u64 = 0;
    for (live.items) |s| total +|= s.end - s.start;
    while (true) {
        const wave_target = std.math.divCeil(usize, live.items.len, @max(in_flight, 1)) catch unreachable;
        if (wave_target <= 1) break;
        var best_i: ?usize = null;
        var best_gap: u64 = std.math.maxInt(u64);
        for (live.items[0 .. live.items.len - 1], 0..) |s, i| {
            const nxt = live.items[i + 1];
            if (s.object != nxt.object) continue;
            if (window_cap != null and s.group != nxt.group) continue;
            if (nxt.start < s.end) continue;
            const gap = nxt.start - s.end;
            if (gap > @min(s.gap_cap, nxt.gap_cap)) continue;
            if (total +| gap > amp_cap) continue;
            if (window_cap) |limit| {
                const span = (s.end - s.start) +| gap +| (nxt.end - nxt.start);
                if (span > limit or charge[s.group] +| gap > limit) continue;
            }
            if (gap < best_gap) {
                best_gap = gap;
                best_i = i;
            }
        }
        const i = best_i orelse break;
        const here = live.items[i];
        live.items[i].end = live.items[i + 1].end;
        live.items[i].gap_cap = @min(here.gap_cap, live.items[i + 1].gap_cap);
        _ = live.orderedRemove(i + 1);
        total +|= best_gap;
        charge[here.group] +|= best_gap;
    }
    const out = try allocator.alloc(PlannedSpan, live.items.len);
    for (live.items, out) |s, *dst| {
        dst.* = .{ .object = s.object, .group = s.group, .start = s.start, .end = s.end };
    }
    return out;
}

fn expectSameSpans(got: []const PlannedSpan, want: []const PlannedSpan) !void {
    try std.testing.expectEqual(want.len, got.len);
    for (got, want) |g, w| {
        try std.testing.expectEqual(w.object, g.object);
        try std.testing.expectEqual(w.group, g.group);
        try std.testing.expectEqual(w.start, g.start);
        try std.testing.expectEqual(w.end, g.end);
    }
}

test "a sorted gap walk matches the rescan planner" {
    const allocator = std.testing.allocator;
    var rng = std.Random.DefaultPrng.init(0x9c5828e);
    const random = rng.random();
    for (0..48) |_| {
        const objects = random.intRangeAtMost(u32, 1, 4);
        const per = random.intRangeAtMost(usize, 1, 24);
        const pieces = try allocator.alloc(Piece, objects * per);
        defer allocator.free(pieces);
        var n: usize = 0;
        var selected: u64 = 0;
        for (0..objects) |o| {
            var at: u64 = random.intRangeAtMost(u64, 0, 20);
            for (0..per) |_| {
                const len = random.intRangeAtMost(u64, 1, 40);
                const group = random.intRangeAtMost(u32, 0, 3);
                pieces[n] = .{
                    .object = @intCast(o),
                    .group = group,
                    .start = at,
                    .end = at + len,
                    .gap_cap = random.intRangeAtMost(u64, 0, 50),
                };
                selected += len;
                n += 1;
                const hole = random.intRangeAtMost(u64, 0, 30);
                if (random.boolean()) at += len + hole else at += hole;
            }
        }
        const window: ?u64 = switch (random.intRangeAtMost(u8, 0, 3)) {
            0 => null,
            1 => random.intRangeAtMost(u64, 1, 80),
            2 => random.intRangeAtMost(u64, 81, 4_000),
            else => 1 << 20,
        };
        const amp = switch (random.intRangeAtMost(u8, 0, 2)) {
            0 => selected / 2,
            1 => selected * 2,
            else => selected * 8,
        };
        const flight = random.intRangeAtMost(usize, 1, 8);
        const got = try coalesceDispatch(allocator, pieces, flight, amp, window);
        defer allocator.free(got);
        const want = try coalesceDispatchOracle(allocator, pieces, flight, amp, window);
        defer allocator.free(want);
        try expectSameSpans(got, want);
    }
}

test "a span longer than an S3 range split still merges by span count" {
    const allocator = std.testing.allocator;
    // Three exact 8 MiB ranges, one byte apart. Touching ranges would already be one span. Two in flight
    // stops after one merge, leaving two spans.
    const span: u64 = 8 << 20;
    const pieces = [_]Piece{
        .{ .object = 0, .group = 0, .start = 0, .end = span, .gap_cap = span },
        .{ .object = 0, .group = 0, .start = span + 1, .end = span * 2 + 1, .gap_cap = span },
        .{ .object = 0, .group = 0, .start = span * 2 + 2, .end = span * 3 + 2, .gap_cap = span },
    };
    const got = try coalesceDispatch(allocator, &pieces, 2, span * 6, null);
    defer allocator.free(got);
    const want = try coalesceDispatchOracle(allocator, &pieces, 2, span * 6, null);
    defer allocator.free(want);
    try expectSameSpans(got, want);
    try std.testing.expectEqual(@as(usize, 2), got.len);
}

test "planning eight objects of 128 row groups inspects each gap once" {
    const allocator = std.testing.allocator;
    const objects = 8;
    const groups = 128;
    const cols = 32;
    const col: u64 = 2048;
    const hole: u64 = 256;
    const n: usize = objects * groups * cols;
    const pieces = try allocator.alloc(Piece, n);
    defer allocator.free(pieces);
    var k: usize = 0;
    for (0..objects) |o| {
        var at: u64 = 0;
        for (0..groups) |g| {
            for (0..cols) |_| {
                pieces[k] = .{
                    .object = @intCast(o),
                    .group = @intCast(g),
                    .start = at,
                    .end = at + col,
                    .gap_cap = 2 << 20,
                };
                k += 1;
                at += col + hole;
            }
        }
    }
    var visits: usize = 0;
    const selected: u64 = n * col;
    const planned = try coalesceDispatchInner(allocator, pieces, 16, selected * 2, null, &visits);
    defer allocator.free(planned);
    const bound: usize = 4 * n * @as(usize, std.math.log2_int_ceil(usize, n));
    try std.testing.expect(visits <= bound);
    try std.testing.expectEqual(@as(usize, 16), planned.len);
    try std.testing.expectEqual(selected + (n - 16) * hole, spanBytes(planned));
}
