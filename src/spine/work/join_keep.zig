//! The probe of a join that only asks whether a key is there: SEMI, ANTI, and a NOT IN with one key. Each tile goes on
//! with some of its rows, and nothing of it is copied.
//!
//! `Asking` decides which rows. A reader that is lent one leaves the others out before it decodes their columns.
const std = @import("std");
const C = @import("../contract.zig");
const R = @import("rows.zig");
const stage = @import("../stage.zig");
const Finder = @import("join_find.zig").Finder;
const Hits = @import("join_find.zig").Hits;
const KeyIndex = @import("key_index.zig").KeyIndex;
const Scratch = @import("../../core/scratch.zig").Scratch;
const mark = @import("../shapes.zig").mark;
const Allocator = std.mem.Allocator;

/// One for every lane of a tile.
pub const Bits = struct {
    words: []u64,

    pub fn init(a: Allocator, len: usize) !Bits {
        const words = try a.alloc(u64, (len + 63) / 64);
        @memset(words, 0);
        return .{ .words = words };
    }

    /// The tile's rows.
    pub fn of(a: Allocator, tile: C.Tile) !Bits {
        const bits: Bits = try .init(a, tile.len);
        bits.others(tile);
        return bits;
    }

    pub inline fn set(bits: Bits, lane: usize) void {
        bits.words[lane >> 6] |= @as(u64, 1) << @truncate(lane);
    }

    /// Each of these, in ascending order. Neighbours go into their word together.
    pub fn setAll(bits: Bits, lanes: []const u32) void {
        if (lanes.len == 0) return;
        var at = lanes[0] >> 6;
        var word: u64 = 0;
        for (lanes) |lane| {
            if (lane >> 6 != at) {
                bits.words[at] |= word;
                at = lane >> 6;
                word = 0;
            }
            word |= @as(u64, 1) << @truncate(lane);
        }
        bits.words[at] |= word;
    }

    pub fn none(bits: Bits) bool {
        return std.mem.allEqual(u64, bits.words, 0);
    }

    /// The tile's other rows.
    pub fn others(bits: Bits, tile: C.Tile) void {
        for (bits.words, 0..) |*word, at| {
            const there = if (tile.keep.len > 0) tile.keep[at] else lanesOf(tile.len, at);
            word.* = there & ~word.*;
        }
    }

    /// What a tile of `len` lanes says as `keep`, or null if none is left.
    pub fn keep(bits: Bits, len: usize) ?[]const u64 {
        if (bits.none()) return null;
        return for (bits.words, 0..) |word, at| {
            if (word != lanesOf(len, at)) break bits.words;
        } else &.{};
    }

    fn lanesOf(len: usize, word: usize) u64 {
        const n = len - word * 64;
        return if (n < 64) (@as(u64, 1) << @intCast(n)) - 1 else std.math.maxInt(u64);
    }
};

/// One worker's.
pub const Asking = struct {
    index: *const KeyIndex,
    /// See `Matches.fault`.
    fault: ?anyerror,
    when: C.ProbePlan.When,
    finder: Finder,
    room: [R.block]u32 = undefined,
    hits: Hits = .{},

    /// `workers` share `memory`.
    pub fn init(a: Allocator, keys: C.Keys, when: C.ProbePlan.When, workers: usize, memory: usize) Asking {
        const index: *const KeyIndex = .of(keys);
        return .{ .index = index, .fault = keys.fault, .when = when, .finder = .init(a, index, &.{}, workers, memory) };
    }

    pub fn deinit(a: *Asking) void {
        a.finder.deinit();
        a.* = undefined;
    }

    /// It stays where it is as long as that is in use.
    pub fn lookup(a: *Asking) C.Lookup {
        const Of = struct {
            fn ask(ctx: *anyopaque, keys: []const C.Column, len: usize, segment: u64, keep: []u64) anyerror!void {
                return Asking.ask(@ptrCast(@alignCast(ctx)), keys, len, segment, keep);
            }
        };
        return .{ .ctx = a, .ask = Of.ask };
    }

    /// See `Lookup`.
    pub fn ask(a: *Asking, keys: []const C.Column, len: usize, segment: u64, keep: []u64) !void {
        std.debug.assert(keep.len == (len + 63) / 64);
        if (a.fault) |err| return if (std.mem.allEqual(u64, keep, 0)) {} else err;
        if (a.index.rows == 0) {
            // Nothing is in an empty list, not even a NULL.
            if (a.when == .there) @memset(keep, 0);
            return;
        }
        if (a.when == .not_in) {
            // Nobody can say what isn't in a list that has a NULL.
            if (a.index.hasNull()) return @memset(keep, 0);
            if (keys[0].valid.len > 0) for (keep, keys[0].valid[0..keep.len]) |*word, valid| {
                word.* &= valid;
            };
        }
        try a.finder.start(keys, len, segment);
        const asked: C.Tile = .{ .columns = keys, .len = len, .keep = keep };
        var from: usize = 0;
        while (R.nextBlock(asked, &from, &a.room)) |lanes| {
            mark(.join_passes_on, lanes.each.len);
            a.finder.find(.keys, lanes, &a.hits);
            const hits = a.hits.lanes[0..a.hits.len];
            // `nextBlock` never comes back to a lane that it has been to.
            if (a.when == .there) for (lanes.each) |lane| {
                keep[lane >> 6] &= ~(@as(u64, 1) << @truncate(lane));
            };
            for (hits) |lane| keep[lane >> 6] ^= @as(u64, 1) << @truncate(lane);
        }
    }
};

pub fn start(step: C.Step, products: []const C.Product, lease: C.Lease, workers: usize, evaluator: C.Evaluator) !C.RunningStep {
    const plan = step.op.probe;
    const keep = plan.does.keep;
    const keys = try keep.table.from(step, products);
    const a = lease.allocator;
    const s = try a.create(Keep);
    errdefer a.destroy(s);
    s.* = .{
        .a = a,
        .step = keep.step,
        .keys = plan.keys,
        .out = plan.out,
        .evaluator = evaluator,
        .bytes = lease.bytes,
        .workers = try a.alloc(Keep.Worker, workers),
    };
    for (s.workers) |*w| w.* = .{
        .shared = s,
        .asking = .init(a, keys, keep.when, workers, lease.bytes),
        .scratch = .of(a, lease.bytes, workers),
    };
    return stage.running(Keep, s);
}

const Keep = struct {
    const Reply = stage.Reply(@This());
    a: Allocator,
    step: ?C.StepId,
    keys: []const C.ProgramId,
    out: []const C.ProbePlan.From,
    evaluator: C.Evaluator,
    bytes: usize,
    workers: []Worker,

    pub const Worker = struct {
        shared: *Keep,
        asking: Asking,
        /// The keys and the `keep` of the last tile.
        scratch: Scratch,
        /// The tile at hand, and how many of its rows are through.
        input: C.Tile = .{ .columns = &.{}, .len = 0 },
        done: usize = 0,

        pub fn lookup(w: *Worker) C.Lookup {
            return w.asking.lookup();
        }

        pub fn tile(w: *Worker, input: C.Tile) !Reply {
            w.input = input;
            w.done = 0;
            return w.more();
        }

        /// The rest of the tile, or as much of that as doesn't fail: the rows before one that does can be enough.
        pub fn more(w: *Worker) !Reply {
            var n = w.input.len - w.done;
            while (true) {
                w.scratch.clear();
                const some = try R.part(w.scratch.allocator(), w.input, w.done, n);
                const out = w.staying(some) catch |err| {
                    if (err == error.OutOfMemory or n <= 1) return err;
                    n /= 2;
                    continue;
                };
                w.done += n;
                return .{
                    .output = if (out) |rest| .{ .tile = rest } else null,
                    .flow = if (w.done < w.input.len) .more else .next,
                };
            }
        }

        /// Null if no row stays.
        fn staying(w: *Worker, input: C.Tile) !?C.Tile {
            const s = w.shared;
            const a = w.scratch.allocator();
            var out = input;
            out.passed_filter = null;
            const asked = if (s.step) |own| std.mem.indexOfScalar(C.StepId, input.asked, own) != null else false;
            if (!asked) {
                // With nothing to compare them with, nobody asks for the keys, and none of them can fail.
                const no_need = w.asking.fault != null or w.asking.index.rows == 0;
                const keys = try a.alloc(C.Column, if (no_need) 0 else s.keys.len);
                for (keys, s.keys[0..keys.len]) |*key, program| {
                    key.* = try s.evaluator.eval(program, input, .{ .allocator = a, .bytes = s.bytes });
                }
                const stay: Bits = try .of(a, input);
                try w.asking.ask(keys, input.len, input.segment, stay.words);
                out.keep = stay.keep(input.len) orelse return null;
            }
            const columns = try a.alloc(C.Column, s.out.len);
            for (columns, s.out) |*column, from| column.* = input.columns[from.this];
            out.columns = columns;
            return out;
        }
    };

    pub fn deinit(s: *Keep) void {
        for (s.workers) |*w| {
            w.asking.deinit();
            w.scratch.deinit();
        }
        s.a.free(s.workers);
        s.a.destroy(s);
    }
};
