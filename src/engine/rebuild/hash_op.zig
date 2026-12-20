//! A join step the integer `KeyProbe` does not take: a key of several columns, or one that is not a signed integer
//! (text, bytes, DECIMAL, unsigned, two types that compare as one). It is the shipping hash join, not a second one:
//! `KeySpec.resolvePair` picks each column's comparison, `hash_join.Table` indexes the build once for every worker,
//! and each worker prepares and probes its own chunks. A `column + k` operand is evaluated by the checked
//! `bound_key.Reader` before it is hashed, on either side, so it overflows exactly where the `KeyProbe` path does.

const std = @import("std");
const binder = @import("bind.zig");
const plan = @import("plan.zig");
const bound_key = @import("../../core/join/bound_key.zig");
const hash_join = @import("../../core/join/hash_join.zig");
const filter_eval = @import("../../core/filter/eval.zig");
const selection = @import("../../core/filter/selection.zig");
const core_memory = @import("../../core/memory.zig");
const SelectedBatch = @import("../../core/selected_batch.zig").SelectedBatch;

const Batch = filter_eval.Batch;
const Selected = ?*const selection.SelectionVector;

/// One column of a step's key: the half read from a relation already in the tuple, and the built relation's half.
pub const Pair = struct { probe: plan.Key, build: plan.Key };

/// A built relation's hash index, shared by the workers that probe it.
pub const Index = struct {
    table: hash_join.Table,
    pairs: []const Pair,

    /// Indexes `built`, a relation's kept rows in the joined row's lanes, by the build halves of `pairs`. `a` holds
    /// what only the build reads. `JoinKeyType`: a pair of types the hash join does not compare.
    pub fn build(
        gpa: std.mem.Allocator,
        ledger: *core_memory.SharedBudget,
        a: std.mem.Allocator,
        pairs: []const Pair,
        built: *const Batch,
        threads: usize,
    ) !Index {
        const specs = try a.alloc(hash_join.KeySpec, pairs.len);
        const cols = try a.alloc(Batch.Column, pairs.len);
        for (pairs, specs, cols) |pair, *spec, *col| {
            // A lane holds its relation's type, so that type's element is what tells the hash join how to read it.
            const probe = binder.elemOf("", pair.probe.sql);
            spec.* = try hash_join.KeySpec.resolvePair(probe, binder.elemOf("", pair.build.sql));
            col.* = try operand(a, pair.build, built.cols[pair.build.col_idx], built.num_rows, null);
        }
        const table = try hash_join.Table.build(gpa, ledger, specs, cols, built.num_rows, threads);
        return .{ .table = table, .pairs = pairs };
    }

    pub fn deinit(x: *Index) void {
        x.table.deinit();
    }
};

/// `col`, a key's column in its relation's lane, as the hash join reads it: itself, or `column + k` evaluated in the
/// key's SQL type with the reader's overflow check, which blames only rows `selected` keeps.
fn operand(a: std.mem.Allocator, key: plan.Key, col: Batch.Column, rows: usize, selected: Selected) !Batch.Column {
    if (key.op == .column) return col;
    // Binding admits arithmetic on the reader's integers alone (`bind.joinKey`).
    if (key.sql != .int) return error.JoinKeyType;
    switch (bound_key.storedBits(key.sql.int) orelse return error.JoinKeyType) {
        inline 32, 64 => |bits| {
            const Reader = bound_key.Reader(if (bits == 32) i32 else i64);
            const of: bound_key.Binding = .{ .producer = key.producer, .col_idx = 0, .sql = key.sql.int, .op = key.op };
            const reader: Reader = try .open(of);
            var scratch: Reader.Scratch = .{ .gpa = a };
            const one: Batch = .{ .cols = &.{col}, .num_rows = rows };
            const src: SelectedBatch = .{ .batch = &one, .selected = selected };
            return (try reader.next(&scratch, .{ .producer = key.producer, .rows = src })).key;
        },
        else => unreachable,
    }
}

/// One worker's probe of an `Index`. It must not move once it has begun a batch.
pub const Op = struct {
    index: *const Index,
    scratch: hash_join.ProbeScratch,
    /// The evaluated operands of the batch being probed.
    arena: std.heap.ArenaAllocator,
    stats: Stats = .{},

    /// Rows WHERE kept, and rows that went on to the probe: equal here, where nothing filters before the hash.
    pub const Stats = struct { kept: u64 = 0, probed: u64 = 0 };

    /// One probe batch, ready to drain. Expires at the next `begin`.
    pub const Prepared = struct { chunk: hash_join.ProbeChunk, selected: Selected };

    /// `charged` draws from `ledger`.
    pub fn init(
        gpa: std.mem.Allocator,
        ledger: *core_memory.SharedBudget,
        charged: std.mem.Allocator,
        index: *const Index,
    ) Op {
        return .{ .index = index, .scratch = .init(gpa, ledger), .arena = .init(charged) };
    }

    pub fn deinit(op: *Op) void {
        op.scratch.deinit();
        op.arena.deinit();
    }

    /// `keys[i]` is pair `i`'s probe half at each of `rows` rows, in its relation's lane; `selected` the rows probed.
    pub fn begin(op: *Op, keys: []const Batch.Column, rows: usize, selected: Selected) !Prepared {
        _ = op.arena.reset(.retain_capacity);
        const a = op.arena.allocator();
        const cols = try a.alloc(Batch.Column, keys.len);
        for (op.index.pairs, keys, cols) |pair, key, *col| col.* = try operand(a, pair.probe, key, rows, selected);
        const kept = if (selected) |s| s.count() else rows;
        op.stats.kept += kept;
        op.stats.probed += kept;
        return .{ .chunk = try op.index.table.prepareProbe(&op.scratch, cols, rows), .selected = selected };
    }

    /// Fills `out` with `(probe row, build row)` pairs in probe order, a probe row's matches in build order. True
    /// when the batch is spent; otherwise call again with the same cursor.
    pub fn drain(op: *Op, prepared: *const Prepared, cursor: *hash_join.Cursor, out: *hash_join.Pairs) !bool {
        return op.index.table.probe(&prepared.chunk, prepared.selected, cursor, out);
    }
};
