//! Direct row collector for non-aggregate row-returning joins that do not use `ResultOrder.repeat`
//! (unordered rows and FLOAT/DOUBLE ordered rows). Each worker appends projected rows in charged chunks;
//! `finish` merges them in `(job, seq)` order into `AggOutput` for `ResultProgram.finish`.

const std = @import("std");
const schema = @import("../../core/schema.zig");
const core_memory = @import("../../core/memory.zig");
const ast = @import("../../core/expr/ast.zig");
const scan = @import("../../core/scan.zig");
const BorrowedSpan = @import("../../core/scan/types.zig").BorrowedSpan;
const Batch = @import("../../core/filter/eval.zig").Batch;
const SelectionVector = @import("../../core/filter/selection.zig").SelectionVector;
const expr_eval = @import("../../core/expr/eval.zig");
const BoundQuery = @import("../../core/scan/execute.zig").BoundQueryPhase;
const folded_answer = @import("../folded_answer.zig");

const string_block_bytes = 64 * 1024;

fn mulBudget(a: usize, b: usize) error{ExceededMemoryBudget}!usize {
    return std.math.mul(usize, a, b) catch error.ExceededMemoryBudget;
}

fn addBudget(a: usize, b: usize) error{ExceededMemoryBudget}!usize {
    return std.math.add(usize, a, b) catch error.ExceededMemoryBudget;
}

const Chunk = struct {
    job: u64,
    seq: u64,
    cells: []scan.AggValue,
    rows: usize,
};

pub const Collector = struct {
    chunks: std.ArrayList(Chunk) = .empty,
    blocks: std.ArrayList([]u8) = .empty,
    cur: []u8 = &.{},
    used: usize = 0,
    cell_bytes: usize = 0,
    block_bytes: usize = 0,

    pub fn deinit(c: *Collector, gpa: std.mem.Allocator, budget: *core_memory.SharedBudget) void {
        for (c.chunks.items) |ch| gpa.free(ch.cells);
        c.chunks.deinit(gpa);
        for (c.blocks.items) |b| gpa.free(b);
        c.blocks.deinit(gpa);
        budget.release(c.cell_bytes + c.block_bytes);
        c.* = .{};
    }

    fn copyString(c: *Collector, gpa: std.mem.Allocator, budget: *core_memory.SharedBudget, s: []const u8) ![]const u8 {
        if (s.len == 0) return "";
        if (c.cur.len - c.used < s.len) {
            const cap = @max(@as(usize, string_block_bytes), s.len);
            _ = budget.drawExact(cap) orelse return error.ExceededMemoryBudget;
            errdefer budget.release(cap);
            const blk = try gpa.alloc(u8, cap);
            errdefer gpa.free(blk);
            try c.blocks.append(gpa, blk);
            c.block_bytes += cap;
            c.cur = blk;
            c.used = 0;
        }
        const dst = c.cur[c.used..][0..s.len];
        @memcpy(dst, s);
        c.used += s.len;
        return dst;
    }

    /// Appends the rows of `cols` that `sel` keeps. A column may be the fold's own view of it: codes into a build's
    /// values, or a decoded DECIMAL beside its exact integers.
    pub fn append(
        c: *Collector,
        gpa: std.mem.Allocator,
        budget: *core_memory.SharedBudget,
        cols: []const Batch.Column,
        outputs: []const scan.scan_types.BoundOutputColumn,
        keys: []const ast.Expr,
        sel: *const SelectionVector,
        job: u64,
        seq: u64,
    ) !void {
        const n = sel.count();
        if (n == 0) return;
        const width = outputs.len;
        const count = try mulBudget(n, width);
        const bytes = try mulBudget(count, @sizeOf(scan.AggValue));
        _ = budget.drawExact(bytes) orelse return error.ExceededMemoryBudget;
        errdefer budget.release(bytes);
        const cells = try gpa.alloc(scan.AggValue, count);
        errdefer gpa.free(cells);
        for (outputs, 0..) |out, ci| {
            const k = keys[out.source.key];
            const u64_flag = k.col_ref.unsigned_64;
            const dec_spec = k.decSpec();
            const held = cols[k.col_ref.col_idx];
            // A decoded DECIMAL is read by its exact integers, at the width it was stored in.
            const exact: ?Batch.Column = switch (held) {
                .i128 => null,
                inline else => |col| if (col.unscaled != null) try expr_eval.exactColumn(held) else null,
            };
            switch (exact orelse held) {
                inline else => |col| {
                    var rows = sel.iterator();
                    var at: usize = 0;
                    while (rows.next()) |ri| : (at += 1) {
                        const present = if (col.def_levels) |dl| dl[ri] >= col.max_def else true;
                        const dst = &cells[at * width + ci];
                        if (!present) {
                            dst.* = .null_val;
                            continue;
                        }
                        const v = if (col.codesOnly()) col.dict[col.codes.?[ri]] else col.values[ri];
                        dst.* = switch (@TypeOf(v)) {
                            i32, i64 => if (exact != null)
                                .{ .dec = .{ .v = v, .spec = dec_spec.? } }
                            else
                                .{ .i = if (@TypeOf(v) == i64 and u64_flag) @as(u64, @bitCast(v)) else v },
                            i128 => .{ .dec = .{ .v = v, .spec = dec_spec.? } },
                            f32 => .{ .f = @as(f64, v) },
                            f64 => .{ .f = v },
                            bool => .{ .i = @intFromBool(v) },
                            []const u8 => .{ .s = try c.copyString(gpa, budget, v) },
                            else => unreachable,
                        };
                    }
                },
            }
        }
        try c.chunks.append(gpa, .{ .job = job, .seq = seq, .cells = cells, .rows = n });
        c.cell_bytes += bytes;
    }
};

fn chunkLess(_: void, a: Chunk, b: Chunk) bool {
    return a.job < b.job or (a.job == b.job and a.seq < b.seq);
}

pub fn finish(
    gpa: std.mem.Allocator,
    arena: std.mem.Allocator,
    scratch: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    collectors: []Collector,
    q: *const BoundQuery,
    meta: *const schema.FileMetaData,
    matched: u64,
) !folded_answer.Answer {
    const outputs = q.outputs.?;
    const keys = q.keys.?;
    const width = outputs.len;
    var n_chunks: usize = 0;
    var total_rows: usize = 0;
    var total_blocks: usize = 0;
    var total_block_bytes: usize = 0;
    for (collectors) |*c| {
        n_chunks += c.chunks.items.len;
        total_blocks += c.blocks.items.len;
        total_block_bytes +|= c.block_bytes;
        for (c.chunks.items) |ch| total_rows = try addBudget(total_rows, ch.rows);
    }
    const sorted = try scratch.alloc(Chunk, n_chunks);
    var ci: usize = 0;
    for (collectors) |*c| {
        @memcpy(sorted[ci..][0..c.chunks.items.len], c.chunks.items);
        ci += c.chunks.items.len;
    }
    std.mem.sortUnstable(Chunk, sorted, {}, chunkLess);

    var names_bytes = try mulBudget(width, @sizeOf([]const u8));
    for (outputs) |out| names_bytes = try addBudget(names_bytes, out.name.len);
    const total_cells = try mulBudget(total_rows, width);
    const slab_bytes = try mulBudget(total_cells, @sizeOf(scan.AggValue));
    const view_bytes = try mulBudget(total_rows, @sizeOf([]const scan.AggValue));
    const span_bytes = try mulBudget(total_blocks, @sizeOf([]u8) + @sizeOf(BorrowedSpan));
    const out_bytes = try addBudget(try addBudget(slab_bytes, view_bytes), try addBudget(names_bytes, span_bytes));
    _ = budget.drawExact(out_bytes) orelse return error.ExceededMemoryBudget;
    errdefer budget.release(out_bytes);

    var output: scan.AggOutput = .{};
    errdefer output.deinit(gpa);
    const slab = try gpa.alloc(scan.AggValue, total_cells);
    output.slab = slab;
    const views = try gpa.alloc([]const scan.AggValue, total_rows);
    output.group_rows = views;
    var at: usize = 0;
    for (sorted) |ch| {
        const dst = slab[at * width ..][0 .. ch.rows * width];
        @memcpy(dst, ch.cells);
        for (0..ch.rows) |ri| views[at + ri] = dst[ri * width ..][0..width];
        at += ch.rows;
    }
    const names = try gpa.alloc([]const u8, width);
    @memset(names, "");
    output.group_cols = names;
    for (outputs, names) |out, *name| name.* = try gpa.dupe(u8, out.name);
    const col_types = try scan.scan_binding.groupColTypes(arena, outputs, keys, &.{}, &.{}, meta);
    if (total_blocks > 0) {
        const all_blocks = try scratch.alloc([]u8, total_blocks);
        var bi: usize = 0;
        for (collectors) |*c| {
            @memcpy(all_blocks[bi..][0..c.blocks.items.len], c.blocks.items);
            bi += c.blocks.items.len;
        }
        try output.adoptFetched(gpa, all_blocks);
    }

    // Ownership of string blocks and their ledger credit moves to `output` / `Answer.charge`; intermediate chunks free now.
    for (collectors) |*c| {
        c.blocks.clearRetainingCapacity();
        c.cur = &.{};
        c.used = 0;
        c.block_bytes = 0;
        for (c.chunks.items) |ch| gpa.free(ch.cells);
        c.chunks.clearRetainingCapacity();
        budget.release(c.cell_bytes);
        c.cell_bytes = 0;
    }
    return .{
        .charge = out_bytes + total_block_bytes,
        .result = .{
            .files_in = 0,
            .rows_in = @intCast(matched),
            .rows_scanned = @intCast(matched),
            .rows_matched = @intCast(matched),
            .bytes_in = 0,
            .row_groups_in = 0,
            .row_groups_pruned = 0,
            .cols_stat_pruned = 0,
            .timings = .{},
            .output = output,
            .state = .{
                .accumulators = &.{},
                .agg_calls = q.calls,
                .group_col_types = col_types,
                .agg_sources = q.sources,
            },
        },
    };
}
