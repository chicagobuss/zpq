//! The column loader the in-memory stages share (`window.zig`, `mem_stage.zig`): a Parquet leaf decoded in its lane
//! one row group at a time, in parallel across (column, row group) jobs, into one column whose rows are in file order.
//! A text chunk decodes into a per-job arena charged to the budget and is copied into one blob by `mergeText`.

const std = @import("std");
const schema = @import("../core/schema.zig");
const decimal_mod = @import("../core/parquet/decimal.zig");
const consumer_column = @import("../core/consumer/column.zig");
const filter_eval = @import("../core/filter/eval.zig");
const core_memory = @import("../core/memory.zig");
const spawn = @import("../core/spawn.zig");
const worker_stack = @import("../core/scan/types.zig").WORKER_STACK_SIZE;

pub const Column = filter_eval.Batch.Column;

pub const LaneTag = enum { i32, i64, f32, f64, string, boolean, i128 };

pub fn laneOf(phys: schema.Type) LaneTag {
    return switch (phys) {
        .INT32 => .i32,
        .INT64 => .i64,
        .FLOAT => .f32,
        .DOUBLE => .f64,
        .BOOLEAN => .boolean,
        else => .string,
    };
}

/// Conservative upper bound on the `ArenaAllocator` (`Charged`) scratch drawn while decoding one
/// `(column, row group)` chunk of `nr` rows and `uncomp` uncompressed bytes.
/// Accounts for `ArenaAllocator`'s 1.5x + 2.25x node growth across `values` and `def_levels` plus page scratch.
pub fn chunkScratchBytes(nr: usize, uncomp: usize, lane: LaneTag, nullable: bool) usize {
    const val_w: usize = switch (lane) {
        .boolean => 1,
        .i32, .f32 => 4,
        .i64, .f64 => 8,
        .i128, .string => 16,
    };
    const def_w: usize = if (nullable) 4 else 0;
    return 4 *| (nr *| (val_w + def_w)) +| uncomp *| 3 +| (256 << 10);
}

/// Maximum parallel decode workers whose worst-case scratch fits in `avail` bytes.
pub fn fundedWorkers(threads: usize, n_jobs: usize, avail: usize, max_chunk_bytes: usize) usize {
    var w: usize = @min(@as(usize, 256), @min(@max(@as(usize, 1), threads), @max(@as(usize, 1), n_jobs)));
    while (w > 1 and w *| max_chunk_bytes > avail) {
        w -= 1;
    }
    return w;
}

/// Scratch reset mode for the initial decode pass: reuse warm pages when headroom comfortably
/// exceeds two worst-case chunks (so non-string chunks cannot OOM), and free after every chunk
/// on tight budgets so peak memory is strictly minimal and thread-count-invariant.
pub fn initialScratchReset(avail: usize, max_chunk_bytes: usize) std.heap.ArenaAllocator.ResetMode {
    return if (avail >= max_chunk_bytes *| 2) .retain_capacity else .free_all;
}

/// Builds a job-index permutation placing all non-string column jobs before all string column jobs,
/// preserving ascending `(ci, ri)` within each group. Combined with `scratch.reset(.free_all)`,
/// serial execution's peak `max(max_non_str S(k), sum_str T(k))` is a strict lower bound on every
/// parallel schedule.
pub fn buildJobOrder(a: std.mem.Allocator, cols: []const Column, n_rgs: usize) ![]usize {
    const order = try a.alloc(usize, cols.len * n_rgs);
    var out: usize = 0;
    for (cols, 0..) |col, ci| {
        if (col == .string) continue;
        for (0..n_rgs) |ri| {
            order[out] = ci * n_rgs + ri;
            out += 1;
        }
    }
    for (cols, 0..) |col, ci| {
        if (col != .string) continue;
        for (0..n_rgs) |ri| {
            order[out] = ci * n_rgs + ri;
            out += 1;
        }
    }
    return order;
}

pub fn LaneType(comptime tag: LaneTag) type {
    return switch (tag) {
        .i32 => i32,
        .i64 => i64,
        .f32 => f32,
        .f64 => f64,
        .string => []const u8,
        .boolean => bool,
        .i128 => i128,
    };
}

/// The compressed bytes of one column chunk.
pub fn chunkOf(bytes: []const u8, cm: schema.ColumnMetaData) ![]const u8 {
    const start: usize = @intCast(cm.dictionary_page_offset orelse cm.data_page_offset);
    const len: usize = @intCast(cm.total_compressed_size);
    if (start > bytes.len or len > bytes.len - start) return error.MissingChunkBytes;
    return bytes[start..][0..len];
}

pub fn spawnTasks(comptime T: type, tasks: []T, comptime func: fn (*T) void) void {
    if (tasks.len <= 1 or !spawn.runTree(T, tasks, .{ .stack_size = worker_stack }, func)) {
        for (tasks) |*t| func(t);
    }
}

/// An empty column of `rows` values in `which`'s lane, with the definition levels it was given.
pub fn allocColumn(a: std.mem.Allocator, which: LaneTag, rows: usize, defs: ?[]u32, max_def: u32) !Column {
    switch (which) {
        inline else => |tag| return @unionInit(Column, @tagName(tag), .{
            .values = try a.alloc(LaneType(tag), rows),
            .def_levels = defs,
            .max_def = max_def,
            .has_nulls = false,
        }),
    }
}

/// A text chunk's values, held in the arena they were decoded in until `mergeText` copies them.
pub const Text = struct {
    values: ?[]const []const u8 = null,
    arena: ?std.heap.ArenaAllocator = null,
    charged: ?*core_memory.Charged = null,

    fn release(self: *Text, gpa: std.mem.Allocator) void {
        if (self.arena) |*sa| sa.deinit();
        if (self.charged) |sc| gpa.destroy(sc);
        self.* = .{};
    }
};

/// One (column, row group) decode.
pub const Job = struct {
    ci: usize,
    ri: usize,
    err: ?anyerror = null,
    text: Text = .{},

    pub fn release(self: *Job, gpa: std.mem.Allocator) void {
        self.text.release(gpa);
    }
};

/// Where a column's chunks go: its lane, its definition levels, whether any value was NULL, and its decimal kind.
pub const Sink = struct {
    col: Column,
    defs: ?[]u32,
    has_nulls: *std.atomic.Value(bool),
    kind: ?decimal_mod.Kind,
    /// Bytes of each value of a fixed-length column that is no DECIMAL: its pages don't say.
    width: usize = 0,
};

/// A FIXED_LEN_BYTE_ARRAY column whose values are the bytes it stores: no DECIMAL and no FLOAT16.
pub fn fixedBytes(elem: schema.SchemaElement) bool {
    return elem.type == .FIXED_LEN_BYTE_ARRAY and (elem.type_length orelse 0) > 0 and
        decimal_mod.kindFromSchema(&elem) == null and !schema.isFloat16(elem);
}

/// `Sink.width` for `elem`.
pub fn widthOf(elem: schema.SchemaElement) usize {
    return if (fixedBytes(elem)) @intCast(elem.type_length.?) else 0;
}

/// Decodes one row group's chunk of a column into `sink` at `row_start`. A text chunk is left in `job.text`.
/// `bad_len` is the error for a chunk that decodes to the wrong number of values.
pub fn decodeChunk(
    gpa: std.mem.Allocator,
    budget: *core_memory.SharedBudget,
    scratch: *std.heap.ArenaAllocator,
    reset_mode: std.heap.ArenaAllocator.ResetMode,
    sink: Sink,
    job: *Job,
    chunk: []const u8,
    cm: schema.ColumnMetaData,
    levels: schema.Levels,
    opts: anytype,
    row_start: usize,
    n: usize,
    bad_len: anyerror,
) !void {
    switch (sink.col) {
        .string => {
            // Drop any prior non-string scratch before allocating string arenas so peaks never stack.
            _ = scratch.reset(.free_all);
            const sc = try gpa.create(core_memory.Charged);
            errdefer gpa.destroy(sc);
            sc.* = .{ .child = gpa, .budget = budget };
            var sa = std.heap.ArenaAllocator.init(sc.allocator());
            errdefer sa.deinit();
            const got = if (cm.type == .FIXED_LEN_BYTE_ARRAY)
                try consumer_column.decodeFlbaColumnWithOptions(sa.allocator(), chunk, cm.codec, levels, n, sink.width, opts)
            else
                try consumer_column.decodeColumnTWithOptions([]const u8, sa.allocator(), chunk, cm.codec, levels, n, opts);
            if (got.values.len != n) return bad_len;
            recordLevels(sink, got.def_levels, @intCast(levels.max_def), row_start, n);
            job.text = .{ .values = got.values, .arena = sa, .charged = sc };
        },
        inline else => |col, tag| {
            _ = scratch.reset(reset_mode);
            defer if (reset_mode == .free_all) {
                _ = scratch.reset(.free_all);
            };
            const sa = scratch.allocator();
            const T = @typeInfo(@TypeOf(col.values)).pointer.child;
            const got = if (comptime tag == .i128)
                try decimal_mod.decodeColumnAsI128WithOptions(sa, chunk, cm.codec, levels, n, sink.kind.?, opts)
            else
                try consumer_column.decodeColumnTWithOptions(T, sa, chunk, cm.codec, levels, n, opts);
            if (got.values.len != n) return bad_len;
            @memcpy(@constCast(col.values)[row_start..][0..n], got.values);
            recordLevels(sink, got.def_levels, @intCast(levels.max_def), row_start, n);
        },
    }
}

pub fn recordLevels(sink: Sink, got: ?[]const u32, max_def: u32, row_start: usize, n: usize) void {
    const defs = sink.defs orelse return;
    // No levels: every row holds a value, also in a file that requires a column other files leave NULL.
    const dl = got orelse return @memset(defs[row_start..][0..n], @max(max_def, sink.col.nullInfo().max_def));
    @memcpy(defs[row_start..][0..n], dl);
    for (dl) |d| if (d < max_def) {
        sink.has_nulls.store(true, .monotonic);
        break;
    };
}

/// Copies one text column's decoded chunks (`jobs`, in row group order, starting at `row_starts`) into a single blob
/// from `a`, points `dst` at it, and releases each chunk's arena.
pub fn mergeText(gpa: std.mem.Allocator, a: std.mem.Allocator, dst: []const []const u8, jobs: []Job, row_starts: []const usize) !void {
    var total: usize = 0;
    for (jobs) |j| if (j.text.values) |sv| for (sv) |s| {
        total += s.len;
    };
    const blob = try a.alloc(u8, total);
    var at: usize = 0;
    for (jobs, row_starts) |*job, start| {
        if (job.text.values) |sv| for (sv, 0..) |s, k| {
            if (s.len > 0) @memcpy(blob[at..][0..s.len], s);
            @constCast(dst)[start + k] = blob[at..][0..s.len];
            at += s.len;
        };
        job.release(gpa);
    }
}

/// A column whose chunks are all in: its NULL flag as read, and no levels when there are none.
pub fn settle(col: *Column, has_nulls: bool) void {
    switch (col.*) {
        inline else => |*c| {
            c.has_nulls = has_nulls;
            if (!has_nulls) {
                c.def_levels = null;
                c.max_def = 0;
            }
        },
    }
}
