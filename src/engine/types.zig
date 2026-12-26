const std = @import("std");
const s3 = @import("../io/s3.zig");
const pool_mod = @import("../io/pool.zig");
const schema = @import("../core/schema.zig");
const compression = @import("../core/parquet/compression.zig");
const consumer = @import("../core/consumer.zig");
const expr_agg = @import("../core/expr/agg.zig");
const membership = @import("../core/filter/membership.zig");
/// S3 pool permits. Data fetches may use all of them, and so may a batch of footers (`s3_fetch.fetchMetaBatch`).
pub const POOL_SIZE: usize = s3.S3_IN_FLIGHT_MAX;

/// Permits for an S3 output's part uploads, apart from the input reads' so neither waits for the other, over the same
/// pool so uploads reuse the connections reads leave idle. As many as uploads had while they shared the read permits.
pub const OUTPUT_POOL_SIZE: usize = s3.MAX_PARTS;
pub const OutputLane = pool_mod.Lane(s3.Pool(POOL_SIZE), OUTPUT_POOL_SIZE);

/// The row groups of one input a query reads (`QueryArgs.row_groups`).
pub const RowGroupRange = struct {
    start: u32,
    end: u32,
    /// Null: row groups `start` up to but not including `end`. Set: `start` and `end` are numerators over `of`, read
    /// against the footer's row group count n as row groups floor(start·n/of) up to floor(end·n/of). Workers handed
    /// adjacent fractions of one input compute their shared boundary from the same n, so they split it with no gap
    /// or overlap without the coordinator knowing n.
    of: ?u32 = null,

    /// The row groups this range keeps of a footer holding `n`; null when it does not fit the footer.
    pub fn resolve(self: RowGroupRange, n: usize) ?[2]usize {
        if (self.start > self.end) return null;
        const of = self.of orelse return if (self.end <= n) .{ self.start, self.end } else null;
        if (of == 0 or self.end > of) return null;
        const wide: u64 = n;
        return .{ @intCast(@as(u64, self.start) * wide / of), @intCast(@as(u64, self.end) * wide / of) };
    }
};

/// Typed synchronous handoff. Columns borrow the query; a sink must own anything it retains.
pub const ColumnarSink = struct {
    ctx: *anyopaque,
    schema_fn: *const fn (*anyopaque, []const expr_agg.OutputCol) anyerror!void,
    batch_fn: *const fn (*anyopaque, []const expr_agg.OutputCol, usize, usize) anyerror!void,
};

pub const CompressPriority = compression.CompressPriority;

pub const InputFormat = enum { auto, parquet, csv };

/// One `--bloom-filter col[:fpp]`: a written column and its filter's false-positive probability.
pub const BloomSpec = struct {
    column: []const u8,
    fpp: f64 = default_fpp,

    /// What parquet-java, Arrow and Hardwood default to.
    pub const default_fpp = 0.01;

    /// `col`, or `col:fpp` with fpp strictly between 0 and 1. A suffix that is no number is part of the name.
    pub fn parse(text: []const u8) error{BadBloomFilter}!BloomSpec {
        const name = std.mem.trim(u8, text, " ");
        if (std.mem.lastIndexOfScalar(u8, name, ':')) |colon| {
            if (std.fmt.parseFloat(f64, name[colon + 1 ..])) |fpp| {
                if (!(fpp > 0 and fpp < 1) or colon == 0) return error.BadBloomFilter;
                return .{ .column = name[0..colon], .fpp = fpp };
            } else |_| {}
        }
        if (name.len == 0) return error.BadBloomFilter;
        return .{ .column = name };
    }
};

pub const WriteResult = struct {
    /// The codec every written column chunk uses; null when they differ (a
    /// byte copy, with no codec requested, of inputs stored in several).
    codec: ?schema.CompressionCodec,
    files_in: usize,
    /// Rows in every row group of the inputs; of those, the rows in row groups read (not pruned), and the rows the
    /// filter kept, which are the rows written.
    rows_in: i64,
    rows_scanned: i64,
    rows_matched: i64,
    bytes_in: u64,
    bytes_out: u64,
    row_groups_in: usize,
    row_groups_kept: usize,
    /// Row groups statistics (or membership, or a NaN probe) ruled out before any page was read.
    row_groups_pruned: usize = 0,
    /// Bloom filter probing: what it read and the row groups it ruled out beyond statistics.
    membership: membership.Stats = .{},
    timings: Timings,
};

pub const Timings = struct {
    /// Monotonic start of output work, including gaps between writes. The CLI ends it after publication.
    output_started_ns: i64 = 0,
    read_ns: u64 = 0,
    parse_ns: u64 = 0,
    core: consumer.Timings = .{},
    /// Wall-clock of the scan: an aggregate's parallel region (see scan.Timings.decode_wall_ns); a write's or a row
    /// output's, from its first row group to its footer.
    decode_wall_ns: u64 = 0,
    footer_ns: u64 = 0,
    /// Multipart-upload-only counters; zero for local-fd output.
    /// `complete_ns` is the CompleteMultipartUpload round-trip
    /// (currently a fresh non-pooled TLS connect — opportunity).
    /// `await_ns` is how long the close path blocked draining
    /// in-flight part workers.
    mp_complete_ns: u64 = 0,
    mp_await_ns: u64 = 0,
};

/// What output row groups are cut at: a row group is closed once it holds `rows` rows or its rows' PLAIN values take
/// `bytes` bytes (`consumer.plainBits`), whichever comes first. Both come from the query's options alone, so the
/// layout depends only on the rows written: never on `-j`, the machine's memory, timing, or the input's row groups.
pub const RowGroupTarget = struct {
    rows: usize = default_row_group_rows,
    bytes: u64 = default_row_group_bytes,

    /// The target under an explicit `--max-memory`: row groups no bigger than a sixteenth of it, so the rows held
    /// for one and its encoding fit beside the decoding the rest of the budget is for.
    pub fn under(self: RowGroupTarget, max_memory: ?usize) RowGroupTarget {
        var t = self;
        if (max_memory) |m| t.bytes = @max(1, @min(t.bytes, @as(u64, m) / 16));
        return t;
    }
};

/// 2^17 rows (DuckDB writes 122,880, Polars about 2^18) and 64 MiB: readers that split a file by row group read a
/// 2^20-row group of a 1M-row output 2-5x slower than 2^17-row ones (DuckDB, Polars), for 0.2% of file size and no
/// write time. The byte cap keeps a wide row group to what one writer buffers decoded and encodes at once.
pub const default_row_group_rows: usize = consumer.answer_rg_rows;
pub const default_row_group_bytes: u64 = 64 << 20;

test "BloomSpec.parse: a column, optionally with a probability" {
    try std.testing.expectEqualDeep(BloomSpec{ .column = "id" }, try BloomSpec.parse("id"));
    try std.testing.expectEqualDeep(BloomSpec{ .column = "id", .fpp = 0.05 }, try BloomSpec.parse(" id:0.05 "));
    // A suffix that is no number belongs to the name.
    try std.testing.expectEqualDeep(BloomSpec{ .column = "a:b" }, try BloomSpec.parse("a:b"));
    for ([_][]const u8{ "", "id:0", "id:1", "id:-0.1", "id:1.5", ":0.1" }) |bad| {
        try std.testing.expectError(error.BadBloomFilter, BloomSpec.parse(bad));
    }
}
