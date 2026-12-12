//! DISTINCT is two reductions in the existing owner framework: exact (group,value), then group COUNT.
//! NULL arguments never enter the pair table. Presence records preserve their groups, first ordinals and count(*).
const std = @import("std");
const owners = @import("owner_packed.zig");
const Plan = @import("expr/key_plan.zig").Plan;
const SelectedBatch = @import("selected_batch.zig").SelectedBatch;

pub fn Pipeline(comptime Bits: type) type {
    return struct {
        pub const Pairs = owners.Owner(Bits, &.{}, u32);
        pub const Groups = owners.Framework(GroupLayout(Bits), u32, GroupLayout(Bits).hashRecord);

        /// Keys occupy the low prefix of the exact pair image. Mixed radix and raw fields share KeyPlan's unpack.
        pub const Prefix = union(enum) {
            modulus: Bits,
            mask: Bits,

            pub fn init(plan: *const Plan) !Prefix {
                const n = plan.keys.len - 1;
                if (plan.encoding.source == .dictionary) {
                    var product: u128 = 1;
                    for (plan.radices[0..n]) |r| product = try std.math.mul(u128, product, r);
                    if (Bits == u64 and product == @as(u128, 1) << 64)
                        return .{ .mask = std.math.maxInt(Bits) };
                    return .{ .modulus = std.math.cast(Bits, product) orelse return error.BadKey };
                }
                var width: usize = 0;
                for (plan.fields[0..n]) |f| width += f.bits + 1;
                if (width >= @bitSizeOf(Bits)) return error.BadKey;
                return .{ .mask = (@as(Bits, 1) << @intCast(width)) - 1 };
            }

            pub inline fn group(p: Prefix, pair: Bits) Bits {
                return switch (p) {
                    .modulus => |m| pair % m,
                    .mask => |m| pair & m,
                };
            }
        };

        pub const Sink = struct {
            pub const Source = struct { file: usize, rg: usize };
            pairs: *Pairs.Local,
            groups: *Groups.Local,
            identity: *const Plan,
            prefix: Prefix,
            sources: []const Source,
            bindings: []Plan.Binding,
            pack_buffer: []Bits = &.{},
            item: ?usize = null,
            input_base: u64 = 0,
            refused: *std.atomic.Value(bool),

            pub fn startErased(ctx: *anyopaque, base: u64, item: usize) void {
                const s: *@This() = @ptrCast(@alignCast(ctx));
                s.item = item;
                s.input_base = base;
                s.pairs.start();
                s.groups.start();
            }

            pub fn batchErased(ctx: *anyopaque, source: SelectedBatch, lookup: []const ?usize) anyerror!void {
                const s: *@This() = @ptrCast(@alignCast(ctx));
                return s.batch(source, lookup);
            }

            pub fn batch(s: *@This(), source: SelectedBatch, lookup: []const ?usize) !void {
                const item = s.item orelse return error.BadColumn;
                if (item >= s.sources.len or source.input_base < s.input_base) return error.BadColumn;
                const at = s.sources[item];
                const bound = (try s.identity.bindInto(s.bindings, source, lookup, at.file, at.rg)) orelse {
                    s.refused.store(true, .monotonic);
                    return error.ExceededMemoryBudget;
                };
                const Callback = struct {
                    sink: *Sink,
                    nulls: @import("filter/eval.zig").Batch.Column,
                    fn append(c: *@This(), row: usize, pair: Bits, ordinal: u64) !void {
                        const pos = std.math.cast(u32, ordinal) orelse return error.BadColumn;
                        const ni = c.nulls.nullInfo();
                        if (ni.def_levels != null and ni.def_levels.?[row] < ni.max_def) {
                            try c.sink.groups.append(.{
                                .key = c.sink.prefix.group(pair),
                                .ordinal = pos,
                                .weight = 1,
                                .present = 0,
                            });
                        } else try c.sink.pairs.append(.{ .key = pair, .ordinal = pos, .weight = 1 });
                    }
                };
                var callback: Callback = .{ .sink = s, .nulls = bound.bindings[bound.bindings.len - 1].col };
                if (s.pack_buffer.len == 0) {
                    try bound.forEachSelected(Bits, &callback, Callback.append);
                } else {
                    var start: usize = 0;
                    while (start < source.batch.num_rows) {
                        const n = @min(s.pack_buffer.len, source.batch.num_rows - start);
                        const images = s.pack_buffer[0..n];
                        bound.packWindow(Bits, start, images) catch |err| {
                            if (err != error.BadKey and err != error.KeyTooWide) return err;
                            s.refused.store(true, .monotonic);
                            return error.ExceededMemoryBudget;
                        };
                        for (images, 0..) |pair, i| {
                            const row = start + i;
                            if (source.selected) |selected| if (!selected.isActive(row)) continue;
                            try callback.append(row, pair, try source.ordinal(row));
                        }
                        start += n;
                    }
                }
            }
        };

        /// Only for a single COUNT(DISTINCT). The pair fold owns equality and the sink already sent
        /// NULL argument presence to the group owner. Counts and ordinals fit the <2^31 input bound.
        pub const Dense = struct {
            const Cell = struct { count: u32 = 0, first: u32 = std.math.maxInt(u32) };

            fn receive(cells: *[]Cell, _: usize, pairs: []const Pairs.Group) !void {
                for (pairs) |p| {
                    const cell = &cells.*[@intCast(p.key & (cells.len - 1))];
                    cell.count += 1;
                    cell.first = @min(cell.first, p.first);
                }
            }

            pub fn finish(pairs: *Pairs.State, reducers: []Reducer, width: usize, allowance: usize) !void {
                const scratch = try pairs.reserveFinish();
                defer pairs.ledger.release(scratch);
                const n = width *| reducers.len;
                const bytes = n *| @sizeOf(Cell);
                if (bytes <= allowance -| scratch) if (pairs.ledger.drawExact(bytes)) |credit| {
                    defer pairs.ledger.release(credit);
                    const cells = pairs.gpa.alloc(Cell, n) catch return pairs.fold(reducers, Reducer.receive);
                    defer pairs.gpa.free(cells);
                    @memset(cells, .{});
                    var slices: [@import("owner_groups.zig").max_workers][]Cell = undefined;
                    const workers = slices[0..reducers.len];
                    for (workers, 0..) |*w, i| w.* = cells[i * width ..][0..width];
                    try pairs.fold(workers, receive);
                    for (workers, reducers) |w, r| for (w, 0..) |c, key| if (c.count != 0) {
                        try r.local.append(.{ .key = key, .ordinal = c.first, .weight = c.count, .present = c.count });
                    };
                    return;
                };
                try pairs.fold(reducers, Reducer.receive);
            }
        };

        pub const Reducer = struct {
            local: *Groups.Local,
            prefix: Prefix,
            count_rows: bool = true,
            pub fn receive(r: *@This(), _: usize, pairs: []const Pairs.Group) !void {
                // Every exact pair is complete in this partition. Its duplicate weight supplies count(*), while
                // one supplies DISTINCT; the second owner reunites groups split across pair partitions.
                for (pairs) |p| try r.local.append(.{
                    .key = r.prefix.group(p.key),
                    .ordinal = p.first,
                    .weight = if (r.count_rows) p.weight else 1,
                    .present = 1,
                });
            }
        };
    };
}

test "owner DISTINCT pair routing preserves NULL presence duplicate weights skew and minimum ordinals" {
    const a = std.testing.allocator;
    const P = Pipeline(u64);
    for ([_]usize{ 1, 16 }) |workers| {
        var ledger: @import("memory.zig").SharedBudget = .{ .limit = 512 << 20 };
        defer std.debug.assert(ledger.used.load(.monotonic) == 0);
        const pairs = (try P.Pairs.State.init(a, &ledger, 4096, 4096, workers, 64)).?;
        defer pairs.deinit();
        const groups = (try P.Groups.State.init(a, &ledger, 4096, 4096, workers, 64)).?;
        defer groups.deinit();
        const prefix: P.Prefix = .{ .modulus = 4 };
        for (0..4096) |i| {
            const key: u64 = if (i % 8 == 0) 1 else 0;
            const pos: u32 = @intCast(4095 - i);
            if (key == 1) {
                try groups.locals[i % workers].append(.{ .key = key, .ordinal = pos, .weight = 1, .present = 0 });
            } else try pairs.locals[i % workers].append(.{
                .key = key + (i % 7) * 4,
                .ordinal = pos,
                .weight = 1,
            });
        }
        const reducers = try a.alloc(P.Reducer, workers);
        defer a.free(reducers);
        for (reducers, groups.locals) |*r, *l| r.* = .{ .local = l, .prefix = prefix };
        try pairs.finish(reducers, P.Reducer.receive);
        const F = @import("owner_result.zig").Full(P.Groups.Group);
        const full = try F.init(a, &ledger, workers, 64);
        defer full.deinit();
        try groups.finish(full.receivers, F.Receiver.receive);
        try std.testing.expectEqual(@as(usize, 2), full.count());
        for (full.pieces) |piece| for (piece.groups) |g| {
            try std.testing.expectEqual(@as(?i128, if (g.key == 0) 7 else 0), g.integer(0));
            try std.testing.expectEqual(@as(u32, if (g.key == 0) 3584 else 512), g.weight);
            try std.testing.expectEqual(@as(u32, if (g.key == 0) 0 else 7), g.first);
        };
    }
}

test "owner DISTINCT completed-pair records fund physical contributions independently of duplicate weights" {
    const a = std.testing.allocator;
    const P = Pipeline(u64);
    var ledger: @import("memory.zig").SharedBudget = .{ .limit = 128 << 20 };
    defer std.debug.assert(ledger.used.load(.monotonic) == 0);
    const state = (try P.Groups.State.initWeighted(a, &ledger, 1000000, 1000000, 2, 1, 64)).?;
    defer state.deinit();
    try state.locals[0].append(.{ .key = 9, .ordinal = 17, .weight = 900000, .present = 1 });
    try state.locals[0].append(.{ .key = 9, .ordinal = 2, .weight = 100000, .present = 1 });
    const Receiver = struct {
        result: ?P.Groups.Group = null,
        fn receive(r: *@This(), _: usize, groups: []const P.Groups.Group) !void {
            for (groups) |g| {
                try std.testing.expect(r.result == null);
                r.result = g;
            }
        }
    };
    var receivers: [1]Receiver = .{.{}};
    try state.finish(&receivers, Receiver.receive);
    const g = receivers[0].result.?;
    try std.testing.expectEqual(@as(?i128, 2), g.integer(0));
    try std.testing.expectEqual(@as(u32, 1000000), g.weight);
    try std.testing.expectEqual(@as(u32, 2), g.first);
}

test "owner DISTINCT empty argument axis preserves the full 2^64 group-prefix domain" {
    const ast = @import("expr/ast.zig");
    var keys = [_]ast.ColRef{
        .{ .col_idx = 0, .physical_type = .INT32, .expr_type = .i64 },
        .{ .col_idx = 1, .physical_type = .INT32, .expr_type = .i64 },
        .{ .col_idx = 2, .physical_type = .INT32, .expr_type = .i64 },
    };
    var radices = [_]u64{ 1 << 32, 1 << 32, 1 };
    const plan: Plan = .{
        .keys = &keys,
        .radices = &radices,
        .fields = &.{},
        .domain = null,
        .encoding = .{ .width = .word, .source = .{ .dictionary = &radices } },
    };
    const prefix = try Pipeline(u64).Prefix.init(&plan);
    for ([_]u64{ 0, 1, 1 << 32, std.math.maxInt(u64) }) |id|
        try std.testing.expectEqual(id, prefix.group(id));
}

/// The pair owner's group stage: one record per completed pair (present, its duplicate weight for count(*)) or per
/// NULL-argument row (absent), as many as the input has rows at worst. The general layout's count lane adds an i64 and
/// a NULL mask (32 bytes a record); this one is 24, with the same cache, scatter and fold.
pub fn GroupLayout(comptime Bits: type) type {
    return struct {
        const Self = @This();
        pub const sharedEligible = false;
        pub const Record = extern struct { key: Bits align(8), ordinal: u32, weight: u32, present: u32 = 0 };

        pub const Group = struct {
            key: Bits align(8),
            first: u32 = std.math.maxInt(u32),
            weight: u32 = 0,
            present: u32 = 0,

            pub fn init(r: Record) error{BadPartial}!Group {
                var g: Group = .{ .key = r.key };
                try g.add(r);
                return g;
            }

            pub fn add(g: *Group, r: Record) error{BadPartial}!void {
                try validate(r);
                if (g.key != r.key) return error.BadPartial;
                g.weight = std.math.add(u32, g.weight, r.weight) catch return error.BadPartial;
                g.present = std.math.add(u32, g.present, r.present) catch return error.BadPartial;
                g.first = @min(g.first, r.ordinal);
            }

            /// The distinct count, where the general layout keeps its count lane.
            pub fn integer(g: *const Group, comptime i: usize) ?i128 {
                comptime std.debug.assert(i == 0);
                return g.present;
            }

            pub fn distinctCount(g: *const Group, _: usize) u32 {
                return g.present;
            }
        };

        pub fn validate(r: Record) error{BadPartial}!void {
            if (r.weight == 0 or r.present > r.weight) return error.BadPartial;
        }

        /// A refused merge leaves the cache entry unchanged so it can flush before retrying this contribution.
        pub fn coalesce(into: *Record, from: Record) error{BadPartial}!bool {
            try validate(from);
            if (into.weight == 0) {
                into.* = from;
                return true;
            }
            if (into.key != from.key) return false;
            into.* = .{
                .key = into.key,
                .ordinal = @min(into.ordinal, from.ordinal),
                .weight = std.math.add(u32, into.weight, from.weight) catch return false,
                .present = into.present + from.present,
            };
            return true;
        }

        pub fn hashRecord(r: Record) u64 {
            return @import("owner_lanes.zig").hashBits(r.key);
        }
        pub fn hashGroup(g: Group) u64 {
            return @import("owner_lanes.zig").hashBits(g.key);
        }
        pub fn same(r: Record, g: Group) bool {
            return r.key == g.key;
        }
        pub fn ordinal(r: Record) u32 {
            return r.ordinal;
        }
        pub fn admitsRows(rows: usize) bool {
            return rows < @as(usize, 1) << 31;
        }

        pub const CachePolicy = struct {
            pub const Entry = Record;
            pub fn validate(r: Record) error{BadPartial}!void {
                return Self.validate(r);
            }
            pub fn active(r: Record) bool {
                return r.weight != 0;
            }
            pub fn same(a: Record, b: Record) bool {
                return a.key == b.key;
            }
            pub fn hash(r: Record) u64 {
                return hashRecord(r);
            }
            pub fn clear(r: *Record) void {
                r.weight = 0;
            }
            pub fn coalesce(a: *Record, b: Record) error{BadPartial}!bool {
                return Self.coalesce(a, b);
            }
        };
    };
}

pub const max_multi_distinct = 4;

/// A group carrying 2..4 distinct counts filled across sequential per-argument passes.
pub fn MultiGroup(comptime Bits: type) type {
    return struct {
        key: Bits align(8),
        first: u32 = std.math.maxInt(u32),
        weight: u32 = 0,
        counts: [max_multi_distinct]u32 = .{ 0, 0, 0, 0 },
        pub fn distinctCount(g: *const @This(), i: usize) u32 {
            return g.counts[i];
        }
    };
}

comptime {
    std.debug.assert(@sizeOf(MultiGroup(u64)) == 32 and @sizeOf(MultiGroup(u128)) == 40);
}

/// Retains per-partition groups from pass 0 sorted by key, then zips each later pass in place
/// while checking exact group set, weight, and non-skipped partition parity across passes.
pub fn MultiCount(comptime Bits: type) type {
    const Group = MultiGroup(Bits);
    const InGroup = GroupLayout(Bits).Group;
    const F = @import("owner_result.zig").Full(Group);
    return struct {
        const Self = @This();
        const max_workers = @import("owner_groups.zig").max_workers;
        full: *F,
        workers: usize,
        recs: [max_workers]Receiver = undefined,
        pass: usize = 0,
        matched: std.atomic.Value(usize) = .init(0),

        fn keyLess(_: void, a: InGroup, b: InGroup) bool {
            return a.key < b.key;
        }

        pub const Receiver = struct {
            state: *Self,
            pub fn receive(r: *Receiver, p: usize, incoming: []InGroup) !void {
                const m = r.state;
                const f = m.full;
                if (m.pass >= max_multi_distinct or p >= f.pieces.len) return error.BadPartial;
                std.mem.sortUnstable(InGroup, incoming, {}, keyLess);
                if (m.pass == 0) {
                    if (f.pieces[p].groups.len != 0) return error.BadPartial;
                    const charge = incoming.len *| @sizeOf(Group);
                    if (charge == std.math.maxInt(usize)) return error.ExceededMemoryBudget;
                    _ = f.ledger.drawExact(charge) orelse return error.ExceededMemoryBudget;
                    const owned = f.gpa.alloc(Group, incoming.len) catch |err| {
                        f.ledger.release(charge);
                        return err;
                    };
                    for (incoming, owned) |in, *out|
                        out.* = .{ .key = in.key, .first = in.first, .weight = in.weight, .counts = .{ in.present, 0, 0, 0 } };
                    f.pieces[p].groups = owned;
                    _ = f.retained.fetchAdd(charge, .monotonic);
                    return;
                }
                const existing = f.pieces[p].groups;
                if (incoming.len != existing.len) return error.BadPartial;
                for (incoming, existing) |in, *out| {
                    if (in.key != out.key or in.weight != out.weight) return error.BadPartial;
                    out.counts[m.pass] = in.present;
                }
                _ = m.matched.fetchAdd(incoming.len, .monotonic);
            }
        };

        pub fn init(a: std.mem.Allocator, ledger: *@import("memory.zig").SharedBudget, workers: usize, parts: usize) !Self {
            std.debug.assert(workers <= max_workers);
            return .{ .full = try F.init(a, ledger, workers, parts), .workers = workers };
        }

        pub fn deinit(s: *Self) void {
            s.full.deinit();
        }

        pub fn beginPass(s: *Self, pass: usize) []Receiver {
            s.pass = pass;
            s.matched.store(0, .monotonic);
            for (s.recs[0..s.workers]) |*r| r.* = .{ .state = s };
            return s.recs[0..s.workers];
        }

        pub fn finishPass(s: *const Self) error{BadPartial}!void {
            if (s.pass > 0 and s.matched.load(.monotonic) != s.full.count()) return error.BadPartial;
        }
    };
}

/// The range certificate is checked by KeyPlan on every produced batch, including PLAIN fallback pages.
pub const CompactGeometry = struct {
    group_bits: u7,
    value_null: u7,
    bits: usize,
    pub fn plan(identity: *const Plan) ?CompactGeometry {
        if (identity.encoding.source != .raw or identity.fields.len != 2 or identity.coded != 0) return null;
        const g: usize = @as(usize, identity.fields[0].bits) + 1;
        const v: usize = @as(usize, identity.fields[1].bits) + 1;
        if (g > 64 or v > 65 or @min(g, v) > 32 or g + v > 96) return null;
        return .{ .group_bits = @intCast(g), .value_null = @intCast(g + v - 1), .bits = g + v };
    }
    pub inline fn group(s: CompactGeometry, image: u128) u64 {
        return @truncate(image & ((@as(u128, 1) << s.group_bits) - 1));
    }
    pub inline fn present(s: CompactGeometry, image: u128) bool {
        return image & (@as(u128, 1) << s.value_null) == 0;
    }
};

/// The two physical image widths share the scatter, exact fold and group-count reduction.
pub fn Compact(comptime words: usize) type {
    const L = @import("owner_lanes.zig").PairImage(words);
    const records = @import("owner_records.zig");
    const W = records.Writer(L.Record, u32);
    const Fold = @import("owner_fold.zig").Table(L);
    return struct {
        const Self = @This();
        pub const Groups = owners.Owner(u64, &.{.present_count}, u32);
        pub const Local = struct {
            state: *Self,
            frontier: W.Frontier = .{},
            accepted: usize = 0,
            recent: []L.Record = &.{},
            valid: []u64 = &.{},
            seen: usize = 0,
            hits: usize = 0,
            bypass: bool = false,
            pub fn append(l: *Local, image: u128) !void {
                if (l.accepted >= l.state.rows) return error.BadPartial;
                l.accepted += 1;
                const r = L.Record.fromBits(image);
                const hash = L.hashRecord(r);
                const p: usize = @intCast(hash >> l.state.shift);
                if (l.bypass or l.recent.len == 0) return W.append(&l.frontier, l.state.blocks, &l.state.cursor, p, r);
                const at: usize = @as(usize, @truncate(hash)) & (l.recent.len - 1);
                const bit = @as(u64, 1) << @as(u6, @intCast(at % 64));
                const hit = l.valid[at / 64] & bit != 0 and L.same(r, l.recent[at]);
                if (!hit) {
                    try W.append(&l.frontier, l.state.blocks, &l.state.cursor, p, r);
                    // A cache hit can only suppress a pair this worker has already scattered.
                    l.recent[at] = r;
                    l.valid[at / 64] |= bit;
                }
                if (l.seen < l.recent.len * 4) {
                    l.seen += 1;
                    l.hits += @intFromBool(hit);
                    // Stop paying random lookups when the sample saves little scatter and fold traffic.
                    if (l.seen == l.recent.len * 4 and l.hits * 3 < l.seen / 3) l.bypass = true;
                }
            }
        };
        a: std.mem.Allocator,
        ledger: *@import("memory.zig").SharedBudget,
        rows: usize,
        parts: usize,
        shift: u6,
        locals: []Local = &.{},
        blocks: []W.Block = &.{},
        cursor: std.atomic.Value(u32) = .init(0),

        fn repeatSlots() usize {
            const l2 = @import("hw.zig").l2BytesPerWorkerOrDefault();
            return std.math.floorPowerOfTwo(usize, @max(1, l2 / (2 * @sizeOf(L.Record))));
        }
        pub fn repeatBytes(workers: usize) usize {
            const slots = repeatSlots();
            return workers *| (slots *| @sizeOf(L.Record) +| ((slots + 63) / 64) *| @sizeOf(u64));
        }
        pub fn finishBytes(rows: usize, workers: usize) usize {
            return rows *| (@max(@sizeOf(L.Group), @sizeOf(Groups.Group)) +| 4 * @sizeOf(u32)) +|
                workers *| (1 << 20);
        }
        pub fn bytes(rows: usize, workers: usize, parts: usize) usize {
            return W.blockCount(rows, workers, parts) *| @sizeOf(W.Block) +|
                W.frontierBytes(workers, parts) +| workers *| @sizeOf(Local) +| @sizeOf(Self) +| repeatBytes(workers);
        }
        pub fn init(a: std.mem.Allocator, ledger: *@import("memory.zig").SharedBudget, rows: usize, workers: usize, parts: usize, repeat: bool) !*Self {
            const s = try a.create(Self);
            s.* = .{ .a = a, .ledger = ledger, .rows = rows, .parts = parts, .shift = @intCast(@as(usize, 64) - std.math.log2_int(usize, parts)) };
            errdefer s.deinit();
            s.locals = try a.alloc(Local, workers);
            for (s.locals) |*l| l.* = .{ .state = s };
            for (s.locals) |*l| l.frontier = try W.Frontier.init(a, parts);
            if (repeat) {
                const slots = repeatSlots();
                for (s.locals) |*local| {
                    local.recent = try a.alloc(L.Record, slots);
                    local.valid = try a.alloc(u64, (slots + 63) / 64);
                    @memset(local.valid, 0);
                }
            }
            s.blocks = try a.alloc(W.Block, W.blockCount(rows, workers, parts));
            return s;
        }
        pub fn deinit(s: *Self) void {
            for (s.locals) |l| {
                l.frontier.deinit(s.a);
                s.a.free(l.recent);
                s.a.free(l.valid);
            }
            s.a.free(s.locals);
            s.a.free(s.blocks);
            s.a.destroy(s);
        }
        pub const Reducer = struct {
            local: *Groups.Local,
            geometry: CompactGeometry,
            fn receive(r: *Reducer, pairs: []const L.Group) !void {
                for (pairs) |pair| try r.local.append(.{
                    .key = r.geometry.group(pair.bits()),
                    .ordinal = 0,
                    .weight = 1,
                    .values = .{@intFromBool(r.geometry.present(pair.bits()))},
                });
            }
        };
        pub fn finish(s: *Self, reducers: []Reducer) !void {
            const stacks = reducers.len *| (1 << 20);
            _ = s.ledger.drawExact(stacks) orelse return error.ExceededMemoryBudget;
            defer s.ledger.release(stacks);
            const Task = struct {
                state: *Self,
                cursor: *std.atomic.Value(usize),
                reducer: *Reducer,
                err: ?anyerror = null,
                fn run(t: *@This()) void {
                    var table: Fold = .{};
                    defer table.deinit(t.state.a);
                    while (true) {
                        const p = t.cursor.fetchAdd(1, .monotonic);
                        if (p >= t.state.parts) return;
                        t.fold(&table, p) catch |e| {
                            t.err = e;
                            return;
                        };
                    }
                }
                fn fold(t: *@This(), table: *Fold, p: usize) !void {
                    var n: usize = 0;
                    for (t.state.locals) |l| n += l.frontier.histogram[p];
                    if (n == 0) return;
                    const l2 = @import("hw.zig").l2BytesPerWorkerOrDefault();
                    try table.reset(t.state.a, n, @max(1, l2 / (@sizeOf(L.Group) + 8)));
                    for (t.state.locals) |l| {
                        var id = l.frontier.heads[p];
                        while (id != records.none) {
                            const b = &t.state.blocks[id];
                            if (b.next != records.none) @prefetch(&t.state.blocks[b.next], .{ .rw = .read, .locality = 1 });
                            for (b.rows[0..b.len]) |r| try table.append(t.state.a, r);
                            id = b.next;
                        }
                    }
                    try t.reducer.receive(table.items());
                }
            };
            var cursor: std.atomic.Value(usize) = .init(0);
            var tasks: [64]Task = undefined;
            for (tasks[0..reducers.len], reducers) |*t, *r| t.* = .{ .state = s, .cursor = &cursor, .reducer = r };
            if (reducers.len == 1 or !@import("spawn.zig").runTree(Task, tasks[0..reducers.len], .{ .stack_size = 1 << 20 }, Task.run))
                tasks[0].run();
            for (tasks[0..reducers.len]) |t| if (t.err) |e| return e;
        }
        pub const Sink = struct {
            local: *Local,
            identity: *const Plan,
            sources: []const Pipeline(u128).Sink.Source,
            bindings: [2]Plan.Binding = undefined,
            images: []u128,
            item: usize = 0,
            input_rows: usize,
            refused: *std.atomic.Value(bool),
            pub fn start(ctx: *anyopaque, _: u64, item: usize) void {
                const s: *Sink = @ptrCast(@alignCast(ctx));
                s.item = item;
            }
            pub fn batch(ctx: *anyopaque, source: SelectedBatch, lookup: []const ?usize) anyerror!void {
                const s: *Sink = @ptrCast(@alignCast(ctx));
                s.produce(source, lookup) catch |e| {
                    if (e != error.BadKey and e != error.KeyTooWide) return e;
                    s.refused.store(true, .monotonic);
                    return error.ExceededMemoryBudget;
                };
            }
            fn produce(s: *Sink, source: SelectedBatch, lookup: []const ?usize) !void {
                const at = s.sources[s.item];
                const bound = (try s.identity.bindInto(&s.bindings, source, lookup, at.file, at.rg)) orelse
                    return error.ExceededMemoryBudget;
                var start_row: usize = 0;
                while (start_row < source.batch.num_rows) {
                    const n = @min(s.images.len, source.batch.num_rows - start_row);
                    const images = s.images[0..n];
                    try bound.packWindow(u128, start_row, images);
                    for (images, 0..) |image, i| {
                        const row = start_row + i;
                        if (source.selected) |selected| if (!selected.isActive(row)) continue;
                        if (try source.ordinal(row) >= s.input_rows) return error.BadColumn;
                        try s.local.append(image);
                    }
                    start_row += n;
                }
            }
        };
    };
}

test "compact DISTINCT owners match weighted owners on random uniform skew empty and NULL data" {
    const a = std.testing.allocator;
    inline for (.{ 2, 3 }) |words| for (0..5) |mode| for ([_]usize{ 1, 4 }) |workers| {
        var budget: @import("memory.zig").SharedBudget = .{ .limit = 512 << 20 };
        defer std.debug.assert(budget.used.load(.monotonic) == 0);
        var charge: @import("memory.zig").Charged = .{ .child = a, .budget = &budget };
        const C = Compact(words);
        const P = Pipeline(u128);
        const n: usize = if (mode == 2) 0 else 4096;
        const geometry: CompactGeometry = .{ .group_bits = if (words == 2) 12 else 49, .value_null = if (words == 2) 24 else 66, .bits = if (words == 2) 25 else 67 };
        const compact = try C.init(charge.allocator(), &budget, n, workers, 64, true);
        defer compact.deinit();
        const groups = (try C.Groups.State.init(a, &budget, n, n, workers, 64)).?;
        defer groups.deinit();
        const pairs = (try P.Pairs.State.init(a, &budget, n, n, workers, 64)).?;
        defer pairs.deinit();
        const reference = (try P.Groups.State.init(a, &budget, n, n, workers, 64)).?;
        defer reference.deinit();
        const mask = (@as(u128, 1) << geometry.group_bits) - 1;
        const prefix: P.Prefix = .{ .mask = mask };
        for (0..n) |i| {
            const random = @import("expr/aggregate/census.zig").splitMix64(i + 91);
            const g: u128 = if (mode == 3 or i % 19 == 0) @as(u128, 1) << (geometry.group_bits - 1) else if (mode == 0 and i % 4 != 0) 7 else random % 127;
            const absent = mode == 4 or i % 11 == 0;
            const v: u128 = if (absent) @as(u128, 1) << geometry.value_null else @as(u128, (random >> 32) % 73) << geometry.group_bits;
            const image = g | v;
            try compact.locals[i % workers].append(image);
            if (absent) try reference.locals[i % workers].append(.{
                .key = g,
                .ordinal = @intCast(i),
                .weight = 1,
                .present = 0,
            }) else try pairs.locals[i % workers].append(.{ .key = image, .ordinal = @intCast(i), .weight = 1 });
        }
        var compact_reducers: [4]C.Reducer = undefined;
        var reference_reducers: [4]P.Reducer = undefined;
        for (compact_reducers[0..workers], groups.locals) |*r, *local| r.* = .{ .local = local, .geometry = geometry };
        for (reference_reducers[0..workers], reference.locals) |*r, *local| r.* = .{ .local = local, .prefix = prefix };
        try compact.finish(compact_reducers[0..workers]);
        try pairs.finish(reference_reducers[0..workers], P.Reducer.receive);
        const F = @import("owner_result.zig").Full(C.Groups.Group);
        const R = @import("owner_result.zig").Full(P.Groups.Group);
        const actual = try F.init(a, &budget, workers, 64);
        defer actual.deinit();
        const expected = try R.init(a, &budget, workers, 64);
        defer expected.deinit();
        try groups.finish(actual.receivers, F.Receiver.receive);
        try reference.finish(expected.receivers, R.Receiver.receive);
        try std.testing.expectEqual(expected.count(), actual.count());
        for (actual.pieces) |piece| for (piece.groups) |g| {
            var found = false;
            for (expected.pieces) |rp| for (rp.groups) |want| if (want.key == g.key) {
                try std.testing.expectEqual(want.integer(0), g.integer(0));
                found = true;
            };
            try std.testing.expect(found);
        };
    };
}

test "compact DISTINCT geometry declines a range whose two axes just exceed 32 bits" {
    const ast = @import("expr/ast.zig");
    const key: ast.Expr = .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } };
    var plan = (try Plan.initFields(std.testing.allocator, &.{ key, key }, null, &.{
        .{ .bits = 32, .signed = true }, .{ .bits = 32, .signed = true },
    })).?;
    defer plan.deinit(std.testing.allocator);
    try std.testing.expectEqual(null, CompactGeometry.plan(&plan));
    plan.fields[0].bits = 31;
    try std.testing.expect(CompactGeometry.plan(&plan) != null);
}

test "compact pair geometry keeps full i64 extrema and the NULL tag beside a narrow group" {
    const ast = @import("expr/ast.zig");
    const a = std.testing.allocator;
    const axes = [_]ast.Expr{
        .{ .col_ref = .{ .col_idx = 0, .physical_type = .INT64, .expr_type = .i64 } },
        .{ .col_ref = .{ .col_idx = 1, .physical_type = .INT64, .expr_type = .i64 } },
    };
    var plan = (try Plan.initFields(a, &axes, null, &.{
        .{ .bits = 18, .signed = true }, .{ .bits = 64, .signed = true },
    })).?;
    defer plan.deinit(a);
    const geometry = CompactGeometry.plan(&plan).?;
    try std.testing.expectEqual(@as(usize, 84), geometry.bits);
    const batch: @import("filter/eval.zig").Batch = .{ .num_rows = 3, .cols = &.{
        .{ .i64 = .{ .values = &.{ 7, undefined, -1 }, .def_levels = &.{ 1, 0, 1 }, .max_def = 1 } },
        .{ .i64 = .{ .values = &.{ std.math.minInt(i64), std.math.maxInt(i64), undefined }, .def_levels = &.{ 1, 1, 0 }, .max_def = 1 } },
    } };
    var bindings: [2]Plan.Binding = undefined;
    const bound = (try plan.bindInto(&bindings, .{ .batch = &batch }, &.{ 0, 1 }, 0, 0)).?;
    var images: [3]u128 = undefined;
    try bound.packWindow(u128, 0, &images);
    const R = @import("owner_lanes.zig").PairImage(3).Record;
    for (images, 0..) |image, row| {
        try std.testing.expectEqual(image, R.fromBits(image).bits());
        try std.testing.expectEqual(row != 2, geometry.present(image));
    }
    try std.testing.expectEqual(@as(u64, 1) << 18, geometry.group(images[1]));
}

test "DISTINCT MultiCount zips scrambled passes and rejects key, weight, count, or skipped-partition mismatches" {
    const a = std.testing.allocator;
    inline for ([_]type{ u64, u128 }) |Bits| {
        const MC = MultiCount(Bits);
        const InG = GroupLayout(Bits).Group;
        var budget: @import("memory.zig").SharedBudget = .{ .limit = 64 << 20 };
        var mc = try MC.init(a, &budget, 2, 4);
        defer {
            mc.deinit();
            std.testing.expectEqual(@as(usize, 0), budget.used.load(.monotonic)) catch unreachable;
        }
        // Pass 0: partitions 2 and 0 arrive in scrambled key order from different receivers.
        var recs = mc.beginPass(0);
        var p2_0 = [_]InG{
            .{ .key = 30, .first = 9, .weight = 5, .present = 3 },
            .{ .key = 10, .first = 2, .weight = 4, .present = 2 },
        };
        var p0_0 = [_]InG{
            .{ .key = 99, .first = 1, .weight = 7, .present = 6 },
        };
        try recs[1].receive(2, &p2_0);
        try recs[0].receive(0, &p0_0);
        try mc.finishPass();
        try std.testing.expectEqual(@as(usize, 3), mc.full.count());
        // Pass 1: reverse arrival order and reversed intra-partition order.
        recs = mc.beginPass(1);
        var p0_1 = [_]InG{.{ .key = 99, .first = 1, .weight = 7, .present = 4 }};
        var p2_1 = [_]InG{
            .{ .key = 10, .first = 2, .weight = 4, .present = 1 },
            .{ .key = 30, .first = 9, .weight = 5, .present = 5 },
        };
        try recs[0].receive(0, &p0_1);
        try recs[1].receive(2, &p2_1);
        try mc.finishPass();
        // Pass 2: third DISTINCT count.
        recs = mc.beginPass(2);
        var p2_2 = [_]InG{
            .{ .key = 30, .first = 9, .weight = 5, .present = 0 },
            .{ .key = 10, .first = 2, .weight = 4, .present = 4 },
        };
        var p0_2 = [_]InG{.{ .key = 99, .first = 1, .weight = 7, .present = 7 }};
        try recs[0].receive(2, &p2_2);
        try recs[1].receive(0, &p0_2);
        try mc.finishPass();
        // Verify sorted pieces and exact counts/weights/firsts.
        try std.testing.expectEqual(@as(Bits, 10), mc.full.pieces[2].groups[0].key);
        try std.testing.expectEqual(@as(u32, 2), mc.full.pieces[2].groups[0].first);
        try std.testing.expectEqual(@as(u32, 4), mc.full.pieces[2].groups[0].weight);
        try std.testing.expectEqual([4]u32{ 2, 1, 4, 0 }, mc.full.pieces[2].groups[0].counts);
        try std.testing.expectEqual([4]u32{ 3, 5, 0, 0 }, mc.full.pieces[2].groups[1].counts);
        try std.testing.expectEqual([4]u32{ 6, 4, 7, 0 }, mc.full.pieces[0].groups[0].counts);
        // Error checks on pass 3: extra key, missing key, mismatched key, mismatched weight, skipped partition.
        recs = mc.beginPass(3);
        var extra = [_]InG{
            .{ .key = 10, .first = 2, .weight = 4, .present = 1 },
            .{ .key = 20, .first = 3, .weight = 1, .present = 1 },
            .{ .key = 30, .first = 9, .weight = 5, .present = 1 },
        };
        try std.testing.expectError(error.BadPartial, recs[0].receive(2, &extra));
        var missing = [_]InG{.{ .key = 10, .first = 2, .weight = 4, .present = 1 }};
        try std.testing.expectError(error.BadPartial, recs[0].receive(2, &missing));
        var wrong_key = [_]InG{
            .{ .key = 10, .first = 2, .weight = 4, .present = 1 },
            .{ .key = 31, .first = 9, .weight = 5, .present = 1 },
        };
        try std.testing.expectError(error.BadPartial, recs[0].receive(2, &wrong_key));
        var wrong_weight = [_]InG{
            .{ .key = 10, .first = 2, .weight = 4, .present = 1 },
            .{ .key = 30, .first = 9, .weight = 6, .present = 1 },
        };
        try std.testing.expectError(error.BadPartial, recs[0].receive(2, &wrong_weight));
        // Only deliver partition 0 and skip partition 2: finishPass catches matched != count().
        try recs[0].receive(0, &p0_2);
        try std.testing.expectError(error.BadPartial, mc.finishPass());
    }
}

test "worker-local DISTINCT emits one record per occupied prefix only when fully funded" {
    const a = std.testing.allocator;
    const P = Pipeline(u64);
    // Each completed pair has duplicates. An earlier NULL argument precedes every non-NULL one.
    const Mode = enum { fits, allowance_short, ledger_short, overflow };
    for ([_]Mode{ .fits, .allowance_short, .ledger_short, .overflow }) |mode| {
        var ledger: @import("memory.zig").SharedBudget = .{ .limit = 128 << 20 };
        defer std.debug.assert(ledger.used.load(.monotonic) == 0);
        const pairs = (try P.Pairs.State.init(a, &ledger, 4096, 4096, 1, 64)).?;
        defer pairs.deinit();
        const groups = (try P.Groups.State.init(a, &ledger, 4096, 4096, 1, 64)).?;
        defer groups.deinit();
        const local = &groups.locals[0];
        local.bypass = true;
        try local.append(.{ .key = 1, .ordinal = 0, .weight = 1 });
        for (1..2048) |i| try pairs.locals[0].append(.{
            .key = 1 + (i % 31) * 32,
            .ordinal = @intCast(4096 - i),
            .weight = 2,
        });
        var reducers = [_]P.Reducer{.{ .local = local, .prefix = .{ .mask = 31 }, .count_rows = false }};
        const before = ledger.used.load(.monotonic);
        const scratch = try pairs.reserveFinish();
        ledger.release(scratch);
        const need = scratch + 32 * 8;
        if (mode == .ledger_short) ledger.limit = before + need - 1;
        const width: usize = if (mode == .overflow) std.math.maxInt(usize) else 32;
        try P.Dense.finish(pairs, &reducers, width, if (mode == .allowance_short) need - 1 else need);
        try std.testing.expectEqual(before, ledger.used.load(.monotonic));
        var emitted: usize = 0;
        for (local.frontier.histogram) |n| emitted += n;
        try std.testing.expectEqual(@as(usize, if (mode == .fits) 2 else 32), emitted);
        ledger.limit = 128 << 20;
        const F = @import("owner_result.zig").Full(P.Groups.Group);
        const full = try F.init(a, &ledger, 1, 64);
        defer full.deinit();
        try groups.finish(full.receivers, F.Receiver.receive);
        try std.testing.expectEqual(@as(usize, 1), full.count());
        for (full.pieces) |piece| for (piece.groups) |g| {
            try std.testing.expectEqual(@as(u32, 31), g.present);
            try std.testing.expectEqual(@as(u32, 0), g.first);
        };
    }
}
