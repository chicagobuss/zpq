//! When the executor itself, with no knob set, orders a plain-row query on the worker-run route (`row_run`).
//!
//! The default decides its route first (`rank.gatherEligible`: the parallel gather through keep 65,536, else the serial
//! heap, or `row_full` without a LIMIT). The run replaces only the serial routes, and only where measurement shows it
//! winning over the serial default, with disjoint timing ranges, for the same query and output. Everything else stays on
//! the route the default chose, the gather above all: its answers differ from the serial heap's on damaged input, and
//! that is fixed for 0.7.0.
//!
//! The measured support covers two regimes over the serial routes:
//! - Bounded keeps (`LIMIT` set): the granite map of the forced route (168 cells at keeps 10 to 1,000,000, jobs 2 and
//!   16, OFFSET none and half the keep, six key and projection families, a 10M-row input, 8 GB) showed a strict win at
//!   every one of the 48 cells at keep 100,000 and 1,000,000, none at or below 65,536, nothing sampled between. Those
//!   are the bounds below; a keep in the unsampled band stays on the heap, and no crossover is inferred in it.
//! - Unlimited plain-row `ORDER BY` (no `LIMIT`, replacing `row_full`): crossover sweeps from 100 to 10M rows (filtered
//!   and unfiltered, numeric and string keys, jobs 2 and 16) cross over near 500 rows and win cleanly by 10,000 rows
//!   (`full_rows_min`) across all tested shapes with at least two row-group workers.
//!
//! Funding comes second, not first: the run is chosen only for as many workers as the ledger funds (`fundedWorkers`),
//! and not at all with fewer than two. A run that still fails replays the serial heap (`rank.rankAndGatherWith`), so
//! this decision can waste work but cannot change an answer or turn one into a refusal.
const std = @import("std");
const rank = @import("rank.zig");
const scan = @import("../core/scan.zig");
const schema = @import("../core/schema.zig");
const thrift = @import("../core/thrift.zig");
const consumer = @import("../core/consumer.zig");
const decimal_mod = @import("../core/parquet/decimal.zig");
const filter_ast = @import("../core/filter/ast.zig");
const filter_prune = @import("../core/filter/prune.zig");

/// The smallest and largest keep (OFFSET + LIMIT) admitted by bounded parallel-run admission,
/// starting immediately above `rank.max_gather_rows`.
pub const keep_min: usize = rank.max_gather_rows + 1;
pub const keep_max: usize = std.math.maxInt(usize);
/// The fewest heap-read rows per kept row required when footer cuts prune >half the input.
pub const rows_per_keep: usize = 2;
/// The fewest non-pruned input rows admitted for an unlimited plain-row ORDER BY (`row_full`).
pub const full_rows_min: usize = 10_000;
/// The fewest workers of a win in the map (jobs 2). One worker was never timed.
pub const workers_min: usize = 2;

/// A worker's decode region maps and charges in this unit.
const map_unit: usize = 2 << 20;
/// Bytes of a run entry (`row_sample_sort.Entry`) and of a gather entry (`rank.RankEntry`), as laid out.
const entry_bytes: usize = 48;

fn nonNegToUsize(v: i64) usize {
    if (v <= 0) return 0;
    return std.math.lossyCast(usize, @as(u64, @intCast(v)));
}

fn alignUpSat(addr: usize, comptime alignment: usize) usize {
    comptime std.debug.assert(std.math.isPowerOfTwo(alignment));
    const mask: usize = alignment - 1;
    if (addr > std.math.maxInt(usize) - mask) return std.math.maxInt(usize);
    return (addr + mask) & ~mask;
}

fn dictSpanUpper(cm: *const schema.ColumnMetaData, uncomp: usize) usize {
    if (cm.codec != .UNCOMPRESSED) return uncomp;
    const dict_off = cm.dictionary_page_offset orelse return uncomp;
    if (dict_off < 0 or cm.data_page_offset <= dict_off) return uncomp;
    const span: u64 = @as(u64, @intCast(cm.data_page_offset)) - @as(u64, @intCast(dict_off));
    return @min(uncomp, std.math.lossyCast(usize, span));
}

/// What a query's shape costs the run, from its footers alone: the row groups it would rank, and the maximum lane and
/// decode storage across all non-pruned row groups. Every figure errs high, so that a run funded by it fits.
pub const Geometry = struct {
    /// The row groups the filter's statistics leave, their rows, and the most rows in one.
    groups: usize = 0,
    rows: usize = 0,
    max_rows: usize = 0,
    /// What the serial heap would read of them: it passes over a row group whose best first key sorts strictly after
    /// every worst first key of the row groups it read before it held `keep` rows (`TopRows.cutsOff`), and the footers
    /// alone prove some of that. Sorted input leaves it one row group where the run, which starts every worker on a
    /// row group before any cut exists, would read several. Where the statistics prove nothing, all of them.
    heap_groups: usize = 0,
    heap_rows: usize = 0,
    /// Worst-case Pass-1 `w.decode` bump bytes across non-pruned row groups.
    max_scan_bytes: usize = 0,
    /// Worst-case normalized key tail bytes per row (beyond the 16 inline prefix bytes, including escaping).
    max_key_tail: usize = 0,
    /// Worst-case Pass-2 single-column `GatherTask.readWhole` decode bytes across non-pruned row groups.
    max_gather_bytes: usize = 0,
    /// Worst-case per-row output value + def-level slot bytes across non-pruned row groups.
    max_out_fixed: usize = 0,
    /// Worst-case per-row expanded string/FLBA output payload bytes across non-pruned row groups.
    max_out_payload: usize = 0,
    /// Number of projected output columns (`specs.len`).
    out_cols: usize = 0,
    /// True when any non-pruned row group lacks footer metadata to bound expanded string/FLBA storage.
    insufficient: bool = false,
};

const ColSize = struct {
    fixed: usize = 0,
    payload: usize = 0,
    kept_payload: usize = 0,
    chunk_bytes: usize = 0,
    is_string: bool = false,
    is_delta: bool = false,
    insufficient: bool = false,
};

fn isDictionaryEncoded(cm: *const schema.ColumnMetaData) bool {
    if (cm.dictionary_page_offset != null) return true;
    for (cm.encodings.items) |enc| {
        if (enc == .RLE_DICTIONARY or enc == .PLAIN_DICTIONARY) return true;
    }
    if (cm.encoding_stats) |es| {
        for (es.items) |s| {
            if (s.count <= 0) continue;
            if (s.page_type == @backingInt(schema.PageType.DICTIONARY_PAGE)) return true;
            if (s.encoding == @backingInt(schema.Encoding.RLE_DICTIONARY) or
                s.encoding == @backingInt(schema.Encoding.PLAIN_DICTIONARY)) return true;
        }
    }
    return false;
}

fn isDeltaByteArray(cm: *const schema.ColumnMetaData) bool {
    for (cm.encodings.items) |enc| {
        if (enc == .DELTA_BYTE_ARRAY) return true;
    }
    if (cm.encoding_stats) |es| {
        for (es.items) |s| {
            if (s.count > 0 and s.encoding == @backingInt(schema.Encoding.DELTA_BYTE_ARRAY)) return true;
        }
    }
    return false;
}

const DictHeaderInfo = struct {
    uncomp_bytes: usize,
    num_values: usize,
};

/// Reads the ~16-byte uncompressed Parquet `PageHeader` at `cm.dictionary_page_offset` from resident
/// file bytes so dictionary-encoded columns without footer `distinct_count` can bound entry width.
fn readDictPageHeader(file_bytes: []const u8, cm: *const schema.ColumnMetaData) ?DictHeaderInfo {
    if (file_bytes.len == 0) return null;
    const off_i64 = cm.dictionary_page_offset orelse return null;
    if (off_i64 < 0) return null;
    const off = std.math.cast(usize, off_i64) orelse return null;
    if (off >= file_bytes.len) return null;
    const end = @min(file_bytes.len, off +| 512);
    var reader = thrift.Reader.init(file_bytes[off..end]);
    const hdr = schema.PageHeader.read(&reader) catch return null;
    if (hdr.type != .DICTIONARY_PAGE) return null;
    if (hdr.uncompressed_page_size < 0) return null;
    const dph = hdr.dictionary_page_header orelse return null;
    if (dph.num_values <= 0) return null;
    return .{
        .uncomp_bytes = @intCast(hdr.uncompressed_page_size),
        .num_values = @intCast(dph.num_values),
    };
}

/// Expanded per-row and chunk sizing for column `ci` in `rg` using footer metadata and optional resident
/// dictionary page headers.
fn colSize(meta: *const schema.FileMetaData, rg: *const schema.RowGroup, ci: usize, file_bytes: []const u8) ColSize {
    if (rg.num_rows <= 0) return .{};
    const rows: usize = nonNegToUsize(rg.num_rows);
    if (rows == 0) return .{};
    if (ci >= rg.columns.items.len) return .{ .fixed = 16, .insufficient = true };
    const cm = &(rg.columns.items[ci].meta_data orelse return .{ .fixed = 16, .insufficient = true });
    if (cm.total_uncompressed_size < 0) return .{ .fixed = 16, .insufficient = true };
    const uncomp: usize = nonNegToUsize(cm.total_uncompressed_size);

    const elem = meta.getColumnSchema(cm.path_in_schema.items);
    if (elem) |e| {
        if (decimal_mod.exactKind(&e) != null) return .{ .fixed = 16, .chunk_bytes = uncomp };
        if (schema.isFloat16(e)) return .{ .fixed = 8, .chunk_bytes = uncomp };
    }

    switch (cm.type) {
        .BOOLEAN => return .{ .fixed = 1, .chunk_bytes = uncomp },
        .INT32, .FLOAT => return .{ .fixed = 4, .chunk_bytes = uncomp },
        .INT64, .DOUBLE => return .{ .fixed = 8, .chunk_bytes = uncomp },
        .INT96 => return .{ .fixed = 16, .chunk_bytes = uncomp },
        .FIXED_LEN_BYTE_ARRAY => {
            const tl = if (elem) |e| (e.type_length orelse 0) else 0;
            if (tl <= 0) return .{ .fixed = 16, .chunk_bytes = uncomp, .is_string = true, .insufficient = true };
            const width: usize = @intCast(tl);
            return .{
                .fixed = 16,
                .payload = width,
                .kept_payload = width,
                .chunk_bytes = uncomp,
                .is_string = true,
            };
        },
        .BYTE_ARRAY => {
            var stat_len: usize = 0;
            var min_b: ?[]const u8 = null;
            var max_b: ?[]const u8 = null;
            var has_bounds = false;
            var truncated = false;
            var exact_bounds = false;
            var distinct: ?usize = null;
            var non_null: usize = rows;
            var all_null = false;
            if (cm.statistics) |s| {
                min_b = s.min_value orelse s.min;
                max_b = s.max_value orelse s.max;
                if (min_b != null and max_b != null) {
                    has_bounds = true;
                    stat_len = @max(min_b.?.len, max_b.?.len);
                }
                if (s.is_min_value_exact == false or s.is_max_value_exact == false) truncated = true;
                exact_bounds = s.min_value != null and s.max_value != null and
                    s.is_min_value_exact == true and s.is_max_value_exact == true;
                if (s.distinct_count) |d| {
                    if (d > 0) distinct = nonNegToUsize(d);
                }
                if (s.null_count) |nc| {
                    const nulls: usize = @min(nonNegToUsize(nc), rows);
                    non_null = rows -| nulls;
                    all_null = cm.writer_stats == .trust and non_null == 0;
                }
            }
            if (all_null) {
                return .{ .fixed = 16, .payload = 0, .kept_payload = 0, .chunk_bytes = uncomp, .is_string = true };
            }
            const is_delta = isDeltaByteArray(cm);
            if (is_delta) {
                // Prefix-compressed DELTA_BYTE_ARRAY can expand to O(rows * uncomp) with no footer bound.
                return .{
                    .fixed = 16,
                    .payload = uncomp,
                    .kept_payload = uncomp,
                    .chunk_bytes = uncomp,
                    .is_string = true,
                    .is_delta = true,
                    .insufficient = true,
                };
            }
            if (!isDictionaryEncoded(cm)) {
                const avg = std.math.divCeil(usize, uncomp, rows) catch uncomp;
                const non_null_avg = if (non_null > 0) (std.math.divCeil(usize, uncomp, non_null) catch uncomp) else 0;
                return .{
                    .fixed = 16,
                    .payload = avg,
                    .kept_payload = @max(non_null_avg, stat_len),
                    .chunk_bytes = uncomp,
                    .is_string = true,
                };
            }

            // Dictionary-encoded BYTE_ARRAY: lexicographic extrema alone (without `distinct_count` or exact
            // singleton bounds `min == max`) cannot bound longer interior dictionary strings. Classify width as
            // unknown (`insufficient = true`) so `row_auto` stays on legacy `row_heap` up front.
            const dict_upper = dictSpanUpper(cm, uncomp);
            const trusted_bounds = has_bounds and !truncated and cm.writer_stats == .trust;
            const exact_singleton = trusted_bounds and exact_bounds and std.mem.eql(u8, min_b.?, max_b.?);
            if (exact_singleton) {
                return .{
                    .fixed = 16,
                    .payload = stat_len,
                    .kept_payload = stat_len,
                    .chunk_bytes = uncomp,
                    .is_string = true,
                };
            }
            const trusted_distinct: ?usize = if (cm.writer_stats == .trust) distinct else null;
            const dict_hdr = if (trusted_distinct == null) readDictPageHeader(file_bytes, cm) else null;
            const d: usize = trusted_distinct orelse (if (dict_hdr) |h| h.num_values else {
                return .{
                    .fixed = 16,
                    .payload = dict_upper,
                    .kept_payload = dict_upper,
                    .chunk_bytes = uncomp,
                    .is_string = true,
                    .insufficient = true,
                };
            });
            const dict_bytes: usize = if (dict_hdr) |h| h.uncomp_bytes else dict_upper;
            const from_stats: usize = if (trusted_bounds) stat_len else 0;
            const from_distinct = std.math.divCeil(usize, dict_bytes, d) catch dict_bytes;
            const from_rows: usize = if (non_null > 0)
                (std.math.divCeil(usize, uncomp, non_null) catch uncomp)
            else
                (std.math.divCeil(usize, uncomp, rows) catch uncomp);
            const est = @max(@max(from_stats, from_distinct), from_rows);
            return .{
                .fixed = 16,
                .payload = est,
                .kept_payload = est,
                .chunk_bytes = uncomp,
                .is_string = true,
            };
        },
    }
}

/// Models Zig's `std.heap.ArenaAllocator` over `huge_pages.Region`: when `rg_arena` is no longer the last block on
/// `w.decode` (because `late` allocated after it), a growth allocates a new node of `1.5 * (cap + need)`. When it is
/// last, `ArenaAllocator` bumps `end_index` before `rawResize` to `aligned_used + 2 * need`.
fn arenaAlloc(cap: *usize, used: *usize, is_last: *bool, bump: *usize, need: usize) void {
    if (need == 0) return;
    const aligned_used = alignUpSat(used.*, 8);
    if (aligned_used +| need <= cap.*) {
        used.* = aligned_used +| need;
        return;
    }
    if (is_last.* and cap.* > 0) {
        const new_cap = aligned_used +| need +| need;
        bump.* +|= new_cap -| cap.*;
        cap.* = new_cap;
        used.* = new_cap;
        return;
    }
    const big = cap.* +| need +| 128;
    const new_cap = big +| big / 2;
    bump.* +|= new_cap;
    cap.* = new_cap;
    used.* = need;
    is_last.* = true;
}

/// The shape of the row groups the query will read: those its filter's statistics do not rule out (`prune`, as the scan
/// decides it), so a mostly pruned input is not counted as the large one it is not.
pub fn geometry(
    items: []const rank.RankedRG,
    metas: []const schema.FileMetaData,
    filter: ?filter_ast.Filter,
    prune: bool,
    fetch: []const bool,
    specs: []const consumer.OutputCol,
    keys: []const rank.RowSortKey,
    keep: usize,
) Geometry {
    return geometryWithInputs(&.{}, items, metas, filter, prune, fetch, specs, keys, keep);
}

pub fn geometryWithInputs(
    inputs: []const scan.Input,
    items: []const rank.RankedRG,
    metas: []const schema.FileMetaData,
    filter: ?filter_ast.Filter,
    prune: bool,
    fetch: []const bool,
    specs: []const consumer.OutputCol,
    keys: []const rank.RowSortKey,
    keep: usize,
) Geometry {
    var g: Geometry = .{ .out_cols = specs.len };
    var filter_buf: [2048]u8 = undefined;
    var filter_fba = std.heap.FixedBufferAllocator.init(&filter_buf);
    var filter_cols: std.ArrayList(usize) = .empty;
    var all_fetch_filter = false;
    if (filter) |f| {
        f.collectColumns(&filter_cols, filter_fba.allocator()) catch {
            all_fetch_filter = true;
        };
    }

    // The serial heap's own order and cut, from footers: `items` are most promising first when the heap's bounds exist.
    var held: usize = 0;
    var cut: ?rank.SortCell = null;
    var cut_known = true;
    for (items) |item| {
        const meta = &metas[item.file];
        const file_bytes: []const u8 = if (item.file < inputs.len and inputs[item.file].gate == null)
            inputs[item.file].bytes
        else
            "";
        const rg = &meta.row_groups.items[item.rg];
        if (prune) if (filter) |f| if (filter_prune.pruneRowGroup(rg, f, meta) == .skip) continue;
        const rows: usize = nonNegToUsize(rg.num_rows);
        g.groups += 1;
        g.rows +|= rows;
        g.max_rows = @max(g.max_rows, rows);
        if (rows > 0) {
            // Pass-1 `w.decode` bump usage across filter columns and ordered key columns for this row group.
            var bump: usize = 4096;
            if (filter != null) {
                bump +|= rows / 8 +| 4096;
                for (fetch, 0..) |needed, ci| {
                    if (!needed) continue;
                    const in_filter = all_fetch_filter or std.mem.indexOfScalar(usize, filter_cols.items, ci) != null;
                    if (!in_filter) continue;
                    const is_key = for (keys) |k| {
                        if (k.spec == .passthrough and k.spec.passthrough.ci == ci) break true;
                    } else false;
                    if (is_key) continue;
                    const c = colSize(meta, rg, ci, file_bytes);
                    if (c.is_delta) g.insufficient = true;
                    const raw = rows *| (c.fixed +| 4) +| (if (c.is_delta) rows *| c.payload else c.chunk_bytes);
                    bump +|= raw +| raw / 2;
                }
            }
            var rg_cap: usize = 4096;
            var rg_used: usize = 4096;
            var rg_is_last = false;
            var rg_key_encoded: usize = 0;
            for (keys) |key| switch (key.spec) {
                .passthrough => |pt| {
                    const c = colSize(meta, rg, pt.ci, file_bytes);
                    if (c.insufficient) g.insufficient = true;
                    const late_raw = rows *| (c.fixed +| 4) +|
                        (if (c.is_delta) rows *| c.payload else c.chunk_bytes);
                    bump +|= late_raw +| late_raw / 2;
                    rg_is_last = false;
                    arenaAlloc(&rg_cap, &rg_used, &rg_is_last, &bump, rows *| c.fixed);
                    if (c.is_string) arenaAlloc(&rg_cap, &rg_used, &rg_is_last, &bump, rows *| c.payload);
                    arenaAlloc(&rg_cap, &rg_used, &rg_is_last, &bump, rows *| 4);
                    // Worst-case escaped normalized key: 1 null marker + 2*L escaped bytes + 2 terminator bytes.
                    rg_key_encoded +|= if (c.is_string) 2 *| c.kept_payload +| 3 else c.fixed +| 1;
                },
                .computed => {
                    bump +|= rows *| 24;
                    rg_key_encoded +|= 17;
                },
            };
            g.max_scan_bytes = @max(g.max_scan_bytes, bump);
            g.max_key_tail = @max(g.max_key_tail, rg_key_encoded -| 16);

            // Pass-2 `GatherTask.readWhole` and winner output accumulation for this row group.
            var rg_out_fixed: usize = 0;
            var rg_out_payload: usize = 0;
            for (specs) |spec| switch (spec) {
                .passthrough => |pt| {
                    const c = colSize(meta, rg, pt.ci, file_bytes);
                    if (c.insufficient) g.insufficient = true;
                    const task_raw = rows *| (c.fixed +| 4) +|
                        (if (c.is_delta) rows *| c.payload else c.chunk_bytes);
                    g.max_gather_bytes = @max(g.max_gather_bytes, task_raw +| task_raw / 2);
                    rg_out_fixed +|= c.fixed +| 4;
                    if (c.is_string) rg_out_payload +|= c.kept_payload;
                },
                .computed => {
                    g.max_gather_bytes = @max(g.max_gather_bytes, rows *| 24);
                    rg_out_fixed +|= 20;
                },
            };
            g.max_out_fixed = @max(g.max_out_fixed, rg_out_fixed);
            g.max_out_payload = @max(g.max_out_payload, rg_out_payload);
        }

        if (keys.len > 0 and held >= keep and cut_known) {
            if (item.best) |best| if (cut) |c| if (rank.sortsAfter(keys[0], best, c)) continue;
        }
        g.heap_groups += 1;
        g.heap_rows +|= rows;
        if (held < keep) {
            held +|= rows;
            const worst = if (keys.len > 0) rank.rowGroupWorst(rg, meta, keys[0]) else null;
            if (worst) |w| {
                cut = if (cut) |c| (if (rank.sortsAfter(keys[0], w, c)) w else c) else w;
            } else cut_known = false;
        }
    }
    return g;
}

/// Peak bytes the run holds for `workers` of them, over `keep` (`maxInt` for no LIMIT). Pass 1 (`rank`) releases
/// worker decode regions, entries and tails via `run.release()` and `order.deinit()` before Pass 2 (`gather`) runs,
/// so peak is `max(pass1_scan, pass1_merge, pass2_gather)`.
pub fn runBytes(g: Geometry, keep: usize, workers: usize, threads: usize) usize {
    return runBytesOffset(g, keep, 0, workers, threads);
}

pub fn runBytesOffset(g: Geometry, keep: usize, offset: usize, workers: usize, threads: usize) usize {
    const w = @max(workers, 1);
    const region = roundUp(g.max_scan_bytes) +| map_unit;
    // One worker may take a row group more than its share.
    const own_rows = @min(g.rows, ((std.math.divCeil(usize, g.groups, w) catch 1) +| 1) *| g.max_rows);
    const entries = @min(own_rows, keep *| 2);
    const worker_entries = entries *| (entry_bytes + entry_bytes / 2);
    const tail_floor = if (g.max_key_tail > 0) @min(own_rows *| 2 *| g.max_key_tail, map_unit) else 0;
    const tail_rows_scan = @min(own_rows *| 2, keep *| 4);
    const worker_tails_scan = @max(tail_rows_scan *| g.max_key_tail, tail_floor);
    const tail_rows_merge = @min(own_rows *| 3 / 2, keep *| 3);
    const worker_tails_merge = @max(tail_rows_merge *| g.max_key_tail, tail_floor);
    const retained = @min(g.rows, w *| @min(keep, own_rows));
    // `rank.zig` slices `entries[start..winners_keep]` (dropping `offset` rows) before allocating `r.entries` and Pass 2.
    const emitted = @min(keep -| offset, g.rows -| offset);

    const pass1_scan = w *| (region +| worker_entries +| worker_tails_scan);
    const pass1_merge = w *| (region +| worker_tails_merge) +|
        @max(w *| worker_entries +| retained *| entry_bytes, retained *| (2 * entry_bytes) +| emitted *| 64);

    const gather_tasks = g.groups *| @max(g.out_cols, 1);
    const runners = @min(@max(threads, 1), gather_tasks);
    const gather = runners *| g.max_gather_bytes;
    const answer = emitted *| (64 +| 2 *| g.max_out_fixed +| g.max_out_payload +| g.max_out_payload / 2);
    const pass2_gather = gather +| answer;
    return @max(@max(pass1_scan, pass1_merge), pass2_gather);
}

fn roundUp(n: usize) usize {
    return alignUpSat(n, map_unit);
}

/// The most workers, up to `want`, whose run fits `budget`; 0 when not even one does.
pub fn fundedWorkers(g: Geometry, keep: usize, want: usize, threads: usize, budget: usize) usize {
    return fundedWorkersOffset(g, keep, 0, want, threads, budget);
}

pub fn fundedWorkersOffset(g: Geometry, keep: usize, offset: usize, want: usize, threads: usize, budget: usize) usize {
    var w = want;
    while (w >= 1) : (w -= 1) {
        if (runBytesOffset(g, keep, offset, w, @min(threads, w)) <= budget) return w;
    }
    return 0;
}

pub const Input = struct {
    /// A force knob or the legacy switch is set: the executor chooses nothing.
    disabled: bool,
    /// The default would run the parallel gather for this query.
    legacy_gather: bool,
    /// `rank.runEligible`: bare columns, no gated input, no repeated output.
    eligible: bool,
    /// OFFSET + LIMIT, `maxInt` without a LIMIT.
    keep: usize,
    /// Leading rows dropped by OFFSET before Pass-2 gather.
    offset: usize = 0,
    limited: bool,
    threads: usize,
    /// The query's budget (`rank.topnLimit`).
    budget: usize,
    geo: Geometry,
};

/// The workers to run on when the cost region admits the run, else null (the default's route stands).
pub fn choose(in: Input) ?usize {
    if (in.disabled or in.legacy_gather or !in.eligible) return null;
    if (in.geo.insufficient) return null;
    const groups = if (in.limited) blk: {
        if (in.keep < keep_min or in.keep > keep_max) return null;
        if (in.geo.heap_rows < in.geo.rows / 2) {
            // Sorted input where the serial heap prunes >half the row groups via footer cuts:
            // require enough heap-read rows per kept row before starting workers across all groups.
            if (in.geo.heap_rows / rows_per_keep < in.keep) return null;
        } else if (in.geo.heap_rows < full_rows_min) {
            return null;
        }
        break :blk in.geo.heap_groups;
    } else blk: {
        if (in.geo.rows < full_rows_min) return null;
        break :blk in.geo.groups;
    };
    const want = @min(in.threads, groups);
    if (want < workers_min) return null;
    const funded = fundedWorkersOffset(in.geo, in.keep, in.offset, want, in.threads, in.budget);
    return if (funded >= workers_min) funded else null;
}

/// Workers for the run that answers a query the serial heap was refused for memory (`print.printRows`): as many as
/// are funded, at least one. The refusal is the outcome the run may only improve.
pub fn recoveryWorkers(in: Input) usize {
    if (in.geo.insufficient) return 1;
    const want = @max(@min(in.threads, in.geo.groups), 1);
    return @max(fundedWorkersOffset(in.geo, in.keep, in.offset, want, in.threads, in.budget), 1);
}

fn input(keep: usize) Input {
    return .{
        .disabled = false,
        .legacy_gather = keep <= rank.max_gather_rows,
        .eligible = true,
        .keep = keep,
        .limited = true,
        .threads = 16,
        .budget = 8 << 30,
        .geo = .{
            .groups = 10,
            .rows = 10_000_000,
            .max_rows = 1_000_000,
            .heap_groups = 10,
            .heap_rows = 10_000_000,
            .max_scan_bytes = 24 << 20,
            .max_gather_bytes = 24 << 20,
            .max_out_fixed = 16,
            .out_cols = 2,
        },
    };
}

test "the cost region is the measured keeps, both sides of each bound" {
    const t = std.testing;
    // The gather's own range, whatever its width: the default stands.
    for ([_]usize{ 10, 1_000, 10_000, 65_535, 65_536 }) |keep| try t.expect(choose(input(keep)) == null);
    // Keeps starting at `keep_min` (`rank.max_gather_rows + 1`) are admitted when funded.
    for ([_]usize{ keep_min, 80_000, 99_999 }) |keep| {
        var in = input(keep);
        in.legacy_gather = false;
        try t.expect(choose(in) != null);
    }
    // The measured keeps, and between them.
    for ([_]usize{ 100_000, 100_001, 500_000, 999_999, 1_000_000 }) |keep| {
        var in = input(keep);
        in.legacy_gather = false;
        try t.expect(choose(in) != null);
    }
    // Unsorted inputs admit keeps past 1M and past half the input (e.g. OFFSET 6M LIMIT 50k -> keep 6,050,000).
    var big = input(1_000_010);
    big.legacy_gather = false;
    try t.expect(choose(big) != null);
    var over_half = input(5_000_001);
    over_half.legacy_gather = false;
    try t.expect(choose(over_half) != null);
    // Sorted input where the serial heap prunes >half the row groups still enforces the 2x heap_rows/keep guard.
    var sorted_cut = input(1_600_000);
    sorted_cut.legacy_gather = false;
    sorted_cut.geo.heap_groups = 3;
    sorted_cut.geo.heap_rows = 3_000_000;
    try t.expect(choose(sorted_cut) == null);
    // Unlimited plain-row ORDER BY is admitted at >= full_rows_min when funded.
    var full = input(std.math.maxInt(usize));
    full.legacy_gather = false;
    full.limited = false;
    try t.expectEqual(@as(?usize, 10), choose(full));
}

test "unlimited plain-row ORDER BY admission respects row floor, workers, metadata, and ledger funding" {
    const t = std.testing;
    var full = input(std.math.maxInt(usize));
    full.legacy_gather = false;
    full.limited = false;
    full.geo = .{
        .groups = 4,
        .rows = full_rows_min,
        .max_rows = full_rows_min / 4,
        .heap_groups = 4,
        .heap_rows = full_rows_min,
        .max_scan_bytes = 2 << 20,
        .max_gather_bytes = 2 << 20,
        .max_out_fixed = 16,
        .out_cols = 2,
    };
    try t.expectEqual(@as(?usize, 4), choose(full));

    // Below full_rows_min stays on row_full.
    var tiny = full;
    tiny.geo.rows = full_rows_min - 1;
    try t.expect(choose(tiny) == null);

    // Single thread or single non-pruned row group stays on row_full.
    var one_thread = full;
    one_thread.threads = 1;
    try t.expect(choose(one_thread) == null);
    var one_rg = full;
    one_rg.geo.groups = 1;
    try t.expect(choose(one_rg) == null);

    // Insufficient footer metadata, disabled knob, legacy_gather, or ineligible query stay on row_full.
    var insuff = full;
    insuff.geo.insufficient = true;
    try t.expect(choose(insuff) == null);
    var off = full;
    off.disabled = true;
    try t.expect(choose(off) == null);
    var inelig = full;
    inelig.eligible = false;
    try t.expect(choose(inelig) == null);

    // Funding caps workers to what the ledger holds and declines when fewer than 2 workers fit.
    var big = input(std.math.maxInt(usize));
    big.legacy_gather = false;
    big.limited = false;
    const two = runBytes(big.geo, big.keep, 2, 2);
    const ten = runBytes(big.geo, big.keep, 10, 10);
    try t.expect(two > 0 and ten > two);
    big.budget = ten;
    try t.expectEqual(@as(?usize, 10), choose(big));
    big.budget = ten - 1;
    const mid = choose(big);
    try t.expect(mid != null and mid.? < 10 and mid.? >= 2);
    big.budget = two;
    try t.expectEqual(@as(?usize, 2), choose(big));
    big.budget = two - 1;
    try t.expect(choose(big) == null);
}

test "the cost region keeps the default's route, the force knobs and ineligible shapes out" {
    const t = std.testing;
    var in = input(100_000);
    in.legacy_gather = false;
    try t.expect(choose(in) != null);
    // The gather the default selected is never replaced, whatever the keep.
    var gather = in;
    gather.legacy_gather = true;
    try t.expect(choose(gather) == null);
    var off = in;
    off.disabled = true;
    try t.expect(choose(off) == null);
    var ineligible = in;
    ineligible.eligible = false;
    try t.expect(choose(ineligible) == null);
}

test "the cost region needs rows enough beyond the keep and two funded workers" {
    const t = std.testing;
    var in = input(100_000);
    in.legacy_gather = false;
    in.geo = .{
        .groups = 11,
        .rows = 1_000_000,
        .max_rows = 100_000,
        .heap_groups = 11,
        .heap_rows = 1_000_000,
        .max_scan_bytes = 8 << 20,
        .max_gather_bytes = 8 << 20,
        .max_out_fixed = 16,
        .out_cols = 2,
    };
    try t.expect(choose(in) != null);
    // When the heap prunes >half the input (heap_rows < rows / 2), admission requires 2x heap_rows/keep.
    in.geo.heap_rows = 200_000;
    try t.expect(choose(in) != null);
    in.geo.heap_rows = 199_999;
    try t.expect(choose(in) == null);
    in.geo.heap_rows = 1_000_000;
    // One worker was never timed: a single row group, or one thread, stays on the heap.
    in.threads = 1;
    try t.expect(choose(in) == null);
    in.threads = 2;
    try t.expectEqual(@as(?usize, 2), choose(in));
    in.threads = 16;
    in.geo.heap_groups = 1;
    try t.expect(choose(in) == null);
}

test "funding picks the most workers the ledger holds, and none when two do not fit" {
    const t = std.testing;
    var in = input(100_000);
    in.legacy_gather = false;
    const two = runBytes(in.geo, in.keep, 2, 2);
    const ten = runBytes(in.geo, in.keep, 10, 10);
    try t.expect(two > 0 and ten > two);
    in.budget = ten;
    try t.expectEqual(@as(?usize, 10), choose(in));
    in.budget = ten - 1;
    try t.expect(choose(in).? < 10 and choose(in).? >= 2);
    in.budget = two;
    try t.expectEqual(@as(?usize, 2), choose(in));
    in.budget = two - 1;
    try t.expect(choose(in) == null);
    // The refused heap's replacement runs on as many as fit, and at least one, however small the budget.
    in.budget = 0;
    try t.expectEqual(@as(usize, 1), recoveryWorkers(in));
    in.budget = 8 << 30;
    try t.expectEqual(@as(usize, 10), recoveryWorkers(in));
}

test "the heap's reads are what its statistics leave once it holds the keep: sorted input leaves it one row group" {
    const t = std.testing;
    const fixtures = @import("../core/parquet/test_fixtures.zig");
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    const key: rank.RowSortKey = .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = false, .unsigned = false };
    // Each file is one row group of 100 rows holding the keys lo..hi.
    const ranges = [_][2]i64{ .{ 0, 99 }, .{ 50, 149 }, .{ 1000, 1099 }, .{ 2000, 2099 } };
    var metas: [ranges.len]schema.FileMetaData = undefined;
    var inputs: [ranges.len]scan.Input = undefined;
    for (ranges, &metas, &inputs) |range, *meta, *input_| {
        const lo = try a.alloc(u8, 8);
        const hi = try a.alloc(u8, 8);
        std.mem.writeInt(i64, lo[0..8], range[0], .little);
        std.mem.writeInt(i64, hi[0..8], range[1], .little);
        var column = try fixtures.StatsColumn.init(a, fixtures.statsLeaf(.INT64), .{ .min_value = lo, .max_value = hi });
        try column.fm.row_groups.append(a, column.rg);
        meta.* = column.fm;
        input_.* = .{ .name = "x", .bytes = "" };
    }
    const items = try rank.rankRowGroups(a, &inputs, &metas, key, true);
    const fetch = [_]bool{true};
    const specs = [_]consumer.OutputCol{.{ .passthrough = .{ .ci = 0 } }};
    const keys = [_]rank.RowSortKey{key};
    // Holding 100 rows after the first row group, whose worst key is 99: the second (best 50) overlaps and is read, the
    // third and fourth sort after and are passed over.
    var g = geometry(items, &metas, null, true, &fetch, &specs, &keys, 100);
    try t.expectEqual(@as(usize, 4), g.groups);
    try t.expectEqual(@as(usize, 400), g.rows);
    try t.expectEqual(@as(usize, 2), g.heap_groups);
    try t.expectEqual(@as(usize, 200), g.heap_rows);
    // A keep the first row group alone does not fill has no cut yet when the second is read, but has when it fills.
    g = geometry(items, &metas, null, true, &fetch, &specs, &keys, 150);
    try t.expectEqual(@as(usize, 2), g.heap_groups);
    // More than all of them: nothing is passed over.
    g = geometry(items, &metas, null, true, &fetch, &specs, &keys, 1000);
    try t.expectEqual(@as(usize, 4), g.heap_groups);
}

const TestCol = struct {
    phys: schema.Type,
    type_length: ?i32 = null,
    uncomp: i64,
    codec: schema.CompressionCodec = .SNAPPY,
    dict_off: ?i64 = null,
    data_off: i64 = 100,
    encodings: []const schema.Encoding = &.{.PLAIN},
    encoding_stats: ?[]const schema.PageEncodingStats = null,
    stats: ?schema.Statistics = null,
    writer_stats: @import("../core/parquet/writer_statistics.zig").Policy = .trust,
};

fn buildTestMeta(a: std.mem.Allocator, group_rows: []const i64, cols_per_rg: []const []const TestCol) !schema.FileMetaData {
    var elems: std.ArrayList(schema.SchemaElement) = .empty;
    const n_cols = cols_per_rg[0].len;
    try elems.append(a, .{
        .type = null,
        .type_length = null,
        .repetition_type = null,
        .name = "schema",
        .num_children = @intCast(n_cols),
        .scale = null,
        .precision = null,
        .field_id = null,
    });
    var names = try a.alloc([]const u8, n_cols);
    for (0..n_cols) |ci| {
        names[ci] = try std.fmt.allocPrint(a, "c{d}", .{ci});
        try elems.append(a, .{
            .type = cols_per_rg[0][ci].phys,
            .type_length = cols_per_rg[0][ci].type_length,
            .repetition_type = .OPTIONAL,
            .name = names[ci],
            .num_children = 0,
            .scale = null,
            .precision = null,
            .field_id = null,
        });
    }
    var rgs: std.ArrayList(schema.RowGroup) = .empty;
    var total_rows: i64 = 0;
    for (group_rows, cols_per_rg) |nr, specs| {
        total_rows += nr;
        var rg_cols: std.ArrayList(schema.ColumnChunk) = .empty;
        for (specs, 0..) |tc, ci| {
            var encs: schema.EncodingList = .empty;
            try encs.appendSlice(a, tc.encodings);
            var path: schema.StringList = .empty;
            try path.append(a, names[ci]);
            var es_list: ?std.ArrayList(schema.PageEncodingStats) = null;
            if (tc.encoding_stats) |es| {
                var list: std.ArrayList(schema.PageEncodingStats) = .empty;
                try list.appendSlice(a, es);
                es_list = list;
            }
            try rg_cols.append(a, .{
                .file_path = null,
                .file_offset = 0,
                .meta_data = .{
                    .writer_stats = tc.writer_stats,
                    .type = tc.phys,
                    .encodings = encs,
                    .path_in_schema = path,
                    .codec = tc.codec,
                    .num_values = nr,
                    .total_uncompressed_size = tc.uncomp,
                    .total_compressed_size = @divTrunc(tc.uncomp, 2),
                    .data_page_offset = tc.data_off,
                    .index_page_offset = null,
                    .dictionary_page_offset = tc.dict_off,
                    .statistics = tc.stats,
                    .encoding_stats = es_list,
                },
            });
        }
        try rgs.append(a, .{ .columns = rg_cols, .total_byte_size = 0, .num_rows = nr });
    }
    return .{ .version = 2, .schema = elems, .num_rows = total_rows, .created_by = null, .row_groups = rgs };
}

test "dictionary-aware colSize and uneven maximum across row groups" {
    const t = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const s16: [16]u8 = @splat('a');
    const s16_max: [16]u8 = @splat('z');
    const s240: [240]u8 = @splat('b');
    const s240_max: [240]u8 = @splat('z');
    // Middle RG 1 has fewer rows than RG 0/2 (500k vs 1M) yet far wider dictionary strings (240 B vs 16 B).
    const meta = try buildTestMeta(a, &.{ 1_000_000, 500_000, 1_000_000 }, &.{
        &.{
            .{ .phys = .INT64, .uncomp = 8_000_000 },
            .{
                .phys = .BYTE_ARRAY,
                .uncomp = 250_000,
                .codec = .UNCOMPRESSED,
                .dict_off = 4,
                .data_off = 4 + 64 * 16,
                .encodings = &.{ .PLAIN, .RLE, .RLE_DICTIONARY },
                .stats = .{ .min_value = &s16, .max_value = &s16_max, .distinct_count = 64 },
            },
        },
        &.{
            .{ .phys = .INT64, .uncomp = 4_000_000 },
            .{
                .phys = .BYTE_ARRAY,
                .uncomp = 16_000_000,
                .codec = .UNCOMPRESSED,
                .dict_off = 4,
                .data_off = 4 + 65536 * 240,
                .encodings = &.{ .PLAIN, .RLE, .RLE_DICTIONARY },
                .stats = .{ .min_value = &s240, .max_value = &s240_max, .distinct_count = 65536 },
            },
        },
        &.{
            .{ .phys = .INT64, .uncomp = 8_000_000 },
            .{
                .phys = .BYTE_ARRAY,
                .uncomp = 250_000,
                .codec = .UNCOMPRESSED,
                .dict_off = 4,
                .data_off = 4 + 64 * 16,
                .encodings = &.{ .PLAIN, .RLE, .RLE_DICTIONARY },
                .stats = .{ .min_value = &s16, .max_value = &s16_max, .distinct_count = 64 },
            },
        },
    });
    const metas = [_]schema.FileMetaData{meta};
    const items = [_]rank.RankedRG{
        .{ .file = 0, .rg = 0, .best = null },
        .{ .file = 0, .rg = 1, .best = null },
        .{ .file = 0, .rg = 2, .best = null },
    };
    const fetch = [_]bool{ true, true };
    const specs = [_]consumer.OutputCol{
        .{ .passthrough = .{ .ci = 0 } },
        .{ .passthrough = .{ .ci = 1 } },
    };
    const keys = [_]rank.RowSortKey{
        .{ .spec = .{ .passthrough = .{ .ci = 1 } }, .descending = false, .unsigned = false },
        .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = false, .unsigned = false },
    };
    const g = geometry(&items, &metas, null, false, &fetch, &specs, &keys, 100_000);
    try t.expect(!g.insufficient);
    try t.expectEqual(@as(usize, 1_000_000), g.max_rows);
    try t.expectEqual(@as(usize, 240), g.max_out_payload);
    // Escaped key: (2 * 240 + 3) + (8 + 1) - 16 = 476 B tail per row.
    try t.expectEqual(@as(usize, 476), g.max_key_tail);
    // Scan bytes must reflect RG 1's 240 B * 500k expanded strings, not RG 2's 16 B * 1M.
    try t.expect(g.max_scan_bytes >= 500_000 * 240);
}

test "insufficient dictionary metadata falls back conservatively to legacy up front" {
    const t = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    // Case 1: RLE_DICTIONARY via encoding_stats only (dict_off = null), no statistics and no distinct_count.
    const dict_page_only = [_]schema.PageEncodingStats{
        .{ .page_type = @backingInt(schema.PageType.DATA_PAGE), .encoding = @backingInt(schema.Encoding.RLE_DICTIONARY), .count = 1 },
    };
    const s198_lo: [198]u8 = @splat('a');
    const s198_hi: [198]u8 = @splat('z');
    const s198_eq: [198]u8 = @splat('m');
    const cases = [_]struct { tc: TestCol, expect_insufficient: bool }{
        .{ .tc = .{ .phys = .BYTE_ARRAY, .uncomp = 2_000_000, .encodings = &.{.PLAIN}, .encoding_stats = &dict_page_only }, .expect_insufficient = true },
        .{ .tc = .{
            .phys = .BYTE_ARRAY,
            .uncomp = 2_000_000,
            .dict_off = 4,
            .encodings = &.{.RLE_DICTIONARY},
            .stats = .{ .min_value = "aaa", .max_value = "zzz", .is_max_value_exact = false },
        }, .expect_insufficient = true },
        // L1: exact two-byte lexicographic extrema without distinct_count cannot bound longer interior entries.
        .{ .tc = .{
            .phys = .BYTE_ARRAY,
            .uncomp = 5_000_000,
            .dict_off = 4,
            .encodings = &.{ .PLAIN, .RLE, .RLE_DICTIONARY },
            .stats = .{ .min_value = "aa", .max_value = "zz", .is_min_value_exact = true, .is_max_value_exact = true },
        }, .expect_insufficient = true },
        // L1: uniform 198-byte distinct extrema without distinct_count also rest only on min/max length -> unknown.
        .{ .tc = .{
            .phys = .BYTE_ARRAY,
            .uncomp = 15_257_294,
            .dict_off = 4,
            .encodings = &.{ .PLAIN, .RLE, .RLE_DICTIONARY },
            .stats = .{ .min_value = &s198_lo, .max_value = &s198_hi, .is_min_value_exact = true, .is_max_value_exact = true },
        }, .expect_insufficient = true },
        // Equal min == max without exactness flags cannot prove all values share that width.
        .{ .tc = .{
            .phys = .BYTE_ARRAY,
            .uncomp = 5_000_000,
            .dict_off = 4,
            .encodings = &.{.RLE_DICTIONARY},
            .stats = .{ .min_value = &s198_eq, .max_value = &s198_eq },
        }, .expect_insufficient = true },
        // Equal min == max with trusted exactness flags proves every non-null value equals min_value.
        .{ .tc = .{
            .phys = .BYTE_ARRAY,
            .uncomp = 5_000_000,
            .dict_off = 4,
            .encodings = &.{.RLE_DICTIONARY},
            .stats = .{ .min_value = &s198_eq, .max_value = &s198_eq, .is_min_value_exact = true, .is_max_value_exact = true },
        }, .expect_insufficient = false },
        // Untrusted writer_stats invalidates both min/max bounds and distinct_count.
        .{ .tc = .{
            .phys = .BYTE_ARRAY,
            .uncomp = 1_000_000,
            .dict_off = 4,
            .encodings = &.{.RLE_DICTIONARY},
            .stats = .{ .min_value = "aaa", .max_value = "zzz", .distinct_count = 64 },
            .writer_stats = .absent,
        }, .expect_insufficient = true },
        // distinct_count == 0 on a non-all-null column is ignored (insufficient).
        .{ .tc = .{
            .phys = .BYTE_ARRAY,
            .uncomp = 1_000_000,
            .dict_off = 4,
            .encodings = &.{.RLE_DICTIONARY},
            .stats = .{ .min_value = "aa", .max_value = "zz", .distinct_count = 0 },
        }, .expect_insufficient = true },
        // Trusted positive distinct_count gives a defensible dictionary width bound.
        .{ .tc = .{
            .phys = .BYTE_ARRAY,
            .uncomp = 250_000,
            .dict_off = 4,
            .encodings = &.{.RLE_DICTIONARY},
            .stats = .{ .min_value = "aa", .max_value = "zz", .distinct_count = 64 },
        }, .expect_insufficient = false },
        .{ .tc = .{
            .phys = .BYTE_ARRAY,
            .uncomp = 10_000_000,
            .encodings = &.{ .PLAIN, .DELTA_BYTE_ARRAY },
            .stats = .{ .min_value = "a", .max_value = "z" },
        }, .expect_insufficient = true },
        .{ .tc = .{
            .phys = .BYTE_ARRAY,
            .uncomp = 128,
            .dict_off = 4,
            .encodings = &.{.RLE_DICTIONARY},
            .stats = .{ .null_count = 1_000_000 },
        }, .expect_insufficient = false },
    };

    for (cases) |c| {
        const meta = try buildTestMeta(a, &.{1_000_000}, &.{&.{c.tc}});
        const metas = [_]schema.FileMetaData{meta};
        const items = [_]rank.RankedRG{.{ .file = 0, .rg = 0, .best = null }};
        const fetch = [_]bool{true};
        const specs = [_]consumer.OutputCol{.{ .passthrough = .{ .ci = 0 } }};
        const keys = [_]rank.RowSortKey{.{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = false, .unsigned = false }};
        var g = geometry(&items, &metas, null, false, &fetch, &specs, &keys, 100_000);
        try t.expectEqual(c.expect_insufficient, g.insufficient);
        if (c.expect_insufficient) {
            g.groups = 11;
            g.rows = 11_000_000;
            g.heap_groups = 11;
            g.heap_rows = 11_000_000;
            const in: Input = .{
                .disabled = false,
                .legacy_gather = false,
                .eligible = true,
                .keep = 100_000,
                .limited = true,
                .threads = 16,
                .budget = 16 << 30,
                .geo = g,
            };
            try t.expect(choose(in) == null);
            try t.expectEqual(@as(usize, 1), recoveryWorkers(in));
        }
    }
}

test "dictionary-long and c10d_long funding regimes stay within budget and preserve qualified anchors" {
    const t = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    // 11 RGs x 1M rows, 198-byte dictionary key + i64 id.
    const s198_lo: [198]u8 = @splat('k');
    const s198_hi: [198]u8 = @splat('z');
    const uncomps = [11]i64{ 1_480_867, 3_303_805, 8_515_657, 15_257_294, 2_351_411, 5_083_589, 11_947_725, 15_257_294, 8_515_657, 3_303_805, 1_812_715 };
    const dict_counts = [11]i64{ 1024, 8192, 32768, 65536, 4096, 16384, 49152, 65536, 32768, 8192, 2048 };
    var rg_rows: [11]i64 = @splat(1_000_000);
    var rg_items: [11]rank.RankedRG = undefined;
    for (&rg_items, 0..) |*it, i| it.* = .{ .file = 0, .rg = @intCast(i), .best = null };
    const fetch2 = [_]bool{ true, true };
    const specs2 = [_]consumer.OutputCol{ .{ .passthrough = .{ .ci = 0 } }, .{ .passthrough = .{ .ci = 1 } } };
    const keys2 = [_]rank.RowSortKey{
        .{ .spec = .{ .passthrough = .{ .ci = 1 } }, .descending = false, .unsigned = false },
        .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = false, .unsigned = false },
    };
    const default_budget: usize = 12_809_109_504;

    // PyArrow dictionary-long without distinct_count (min != max): classified insufficient -> up-front row_heap.
    var pyarrow_cols: [11][]const TestCol = undefined;
    for (uncomps, 0..) |u, i| {
        const pair = try a.alloc(TestCol, 2);
        pair[0] = .{ .phys = .INT64, .uncomp = 8_003_850 };
        pair[1] = .{
            .phys = .BYTE_ARRAY,
            .uncomp = u,
            .dict_off = 4,
            .encodings = &.{ .PLAIN, .RLE, .RLE_DICTIONARY },
            .stats = .{ .min_value = &s198_lo, .max_value = &s198_hi, .is_min_value_exact = true, .is_max_value_exact = true },
        };
        pyarrow_cols[i] = pair;
    }
    const pyarrow_meta = try buildTestMeta(a, &rg_rows, &pyarrow_cols);
    const pyarrow_metas = [_]schema.FileMetaData{pyarrow_meta};
    const g_pa = geometry(&rg_items, &pyarrow_metas, null, false, &fetch2, &specs2, &keys2, 100_000);
    try t.expect(g_pa.insufficient);
    try t.expect(choose(.{ .disabled = false, .legacy_gather = false, .eligible = true, .keep = 100_000, .limited = true, .threads = 16, .budget = default_budget, .geo = g_pa }) == null);

    // Usable-bound dictionary-long: UNCOMPRESSED dictionary page span + distinct_count funds fewer workers cleanly.
    var dict_cols: [11][]const TestCol = undefined;
    for (uncomps, dict_counts, 0..) |u, dc, i| {
        const pair = try a.alloc(TestCol, 2);
        pair[0] = .{ .phys = .INT64, .uncomp = 8_003_850 };
        pair[1] = .{
            .phys = .BYTE_ARRAY,
            .uncomp = u,
            .codec = .UNCOMPRESSED,
            .dict_off = 4,
            .data_off = 4 + dc * 202,
            .encodings = &.{ .PLAIN, .RLE, .RLE_DICTIONARY },
            .stats = .{ .min_value = &s198_lo, .max_value = &s198_hi, .distinct_count = dc },
        };
        dict_cols[i] = pair;
    }
    const dict_meta = try buildTestMeta(a, &rg_rows, &dict_cols);
    const dict_metas = [_]schema.FileMetaData{dict_meta};
    const g100k = geometry(&rg_items, &dict_metas, null, false, &fetch2, &specs2, &keys2, 100_000);
    try t.expect(!g100k.insufficient);
    const w100k = choose(.{ .disabled = false, .legacy_gather = false, .eligible = true, .keep = 100_000, .limited = true, .threads = 16, .budget = default_budget, .geo = g100k });
    try t.expect(w100k != null and w100k.? >= 2 and w100k.? < 11);

    const g1m = geometry(&rg_items, &dict_metas, null, false, &fetch2, &specs2, &keys2, 1_000_000);
    const w1m = choose(.{ .disabled = false, .legacy_gather = false, .eligible = true, .keep = 1_000_000, .limited = true, .threads = 16, .budget = default_budget, .geo = g1m });
    try t.expect(w1m != null and w1m.? >= 2 and w1m.? < w100k.?);

    // At a tighter budget where < 2 workers fit, the executor legitimately stays on row_heap up front.
    try t.expect(choose(.{ .disabled = false, .legacy_gather = false, .eligible = true, .keep = 100_000, .limited = true, .threads = 16, .budget = 1 << 30, .geo = g100k }) == null);

    // c10d_long scale: 29 RGs x 1,034,483 rows, 22-byte PLAIN k_long + filter f < 500 + SELECT *, 8 GiB budget -> still funds all 16 workers!
    const s22: [22]u8 = @splat('c');
    var c10d_rows: [29]i64 = @splat(1_034_483);
    var c10d_cols: [29][]const TestCol = undefined;
    for (0..29) |i| {
        const cols = try a.alloc(TestCol, 4);
        cols[0] = .{ .phys = .INT64, .uncomp = 8_275_864 };
        cols[1] = .{ .phys = .INT64, .uncomp = 8_275_864 }; // f
        cols[2] = .{ .phys = .BYTE_ARRAY, .uncomp = 26_896_558, .stats = .{ .min_value = &s22, .max_value = &s22 } }; // k_long
        cols[3] = .{ .phys = .BYTE_ARRAY, .uncomp = 26_896_558, .stats = .{ .min_value = &s22, .max_value = &s22 } }; // payload
        c10d_cols[i] = cols;
    }
    const c10d_meta = try buildTestMeta(a, &c10d_rows, &c10d_cols);
    const c10d_metas = [_]schema.FileMetaData{c10d_meta};
    var c10d_items: [29]rank.RankedRG = undefined;
    for (&c10d_items, 0..) |*it, i| it.* = .{ .file = 0, .rg = @intCast(i), .best = null };
    const fetch4 = [_]bool{ true, true, true, true };
    const specs4 = [_]consumer.OutputCol{
        .{ .passthrough = .{ .ci = 0 } },
        .{ .passthrough = .{ .ci = 1 } },
        .{ .passthrough = .{ .ci = 2 } },
        .{ .passthrough = .{ .ci = 3 } },
    };
    const keys1 = [_]rank.RowSortKey{.{ .spec = .{ .passthrough = .{ .ci = 2 } }, .descending = false, .unsigned = false }};
    const f_filter: filter_ast.Filter = .{ .int64 = .{ .col_idx = 1, .op = .Lt, .value = 500 } };
    const gc10d = geometry(&c10d_items, &c10d_metas, f_filter, false, &fetch4, &specs4, &keys1, 1_000_000);
    const wc10d = choose(.{ .disabled = false, .legacy_gather = false, .eligible = true, .keep = 1_000_000, .limited = true, .threads = 16, .budget = 8_514_142_208, .geo = gc10d });
    try t.expectEqual(@as(?usize, 16), wc10d);
}

test "alignment, arena growth, and dictionary page-offset arithmetic saturate at representational extremes" {
    const t = std.testing;
    const max_u = std.math.maxInt(usize);

    try t.expectEqual(@as(usize, 0), alignUpSat(0, 8));
    try t.expectEqual(@as(usize, 8), alignUpSat(1, 8));
    try t.expectEqual(@as(usize, 8), alignUpSat(8, 8));
    try t.expectEqual(max_u - 7, alignUpSat(max_u - 8, 8));
    try t.expectEqual(max_u - 7, alignUpSat(max_u - 7, 8));
    try t.expectEqual(max_u, alignUpSat(max_u - 6, 8));
    try t.expectEqual(max_u, alignUpSat(max_u, 8));

    try t.expectEqual(@as(usize, 0), roundUp(0));
    try t.expectEqual(map_unit, roundUp(1));
    try t.expectEqual(map_unit, roundUp(map_unit));
    try t.expectEqual(max_u - map_unit + 1, roundUp(max_u - map_unit + 1));
    try t.expectEqual(max_u, roundUp(max_u - map_unit + 2));
    try t.expectEqual(max_u, roundUp(max_u));

    for ([_]bool{ false, true }) |start_last| {
        for ([_]usize{ max_u - 6, max_u - 1, max_u }) |init_used| {
            var cap: usize = max_u;
            var used: usize = init_used;
            var is_last = start_last;
            var bump: usize = 0;
            arenaAlloc(&cap, &used, &is_last, &bump, 16);
            arenaAlloc(&cap, &used, &is_last, &bump, max_u / 2);
            try t.expect(cap == max_u);
        }
    }

    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    const extreme_offsets = [_]struct {
        dict_off: ?i64,
        data_off: i64,
        distinct: ?i64,
        expect_insufficient: bool,
    }{
        .{ .dict_off = std.math.minInt(i64), .data_off = std.math.maxInt(i64), .distinct = 4, .expect_insufficient = false },
        .{ .dict_off = -1, .data_off = std.math.maxInt(i64), .distinct = 4, .expect_insufficient = false },
        .{ .dict_off = std.math.maxInt(i64), .data_off = std.math.minInt(i64), .distinct = 4, .expect_insufficient = false },
        .{ .dict_off = 0, .data_off = std.math.maxInt(i64), .distinct = 1, .expect_insufficient = false },
        .{ .dict_off = std.math.minInt(i64), .data_off = std.math.maxInt(i64), .distinct = null, .expect_insufficient = true },
    };
    const fetch1 = [_]bool{true};
    const specs1 = [_]consumer.OutputCol{.{ .passthrough = .{ .ci = 0 } }};
    const keys1 = [_]rank.RowSortKey{.{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = false, .unsigned = false }};
    const items1 = [_]rank.RankedRG{.{ .file = 0, .rg = 0, .best = null }};
    for (extreme_offsets) |eo| {
        const meta = try buildTestMeta(a, &.{1_000}, &.{&.{.{
            .phys = .BYTE_ARRAY,
            .uncomp = 4096,
            .codec = .UNCOMPRESSED,
            .dict_off = eo.dict_off,
            .data_off = eo.data_off,
            .encodings = &.{.RLE_DICTIONARY},
            .stats = if (eo.distinct) |d| .{ .distinct_count = d } else null,
        }}});
        const metas = [_]schema.FileMetaData{meta};
        const g = geometry(&items1, &metas, null, false, &fetch1, &specs1, &keys1, 100_000);
        try t.expectEqual(eo.expect_insufficient, g.insufficient);
        try t.expect(g.max_scan_bytes > 0);
    }

    // Two-key geometry with maxInt(i64) rows & huge uncomp saturates cleanly through runBytes, choose & recoveryWorkers.
    const huge_meta = try buildTestMeta(a, &.{std.math.maxInt(i64)}, &.{&.{
        .{
            .phys = .BYTE_ARRAY,
            .uncomp = std.math.maxInt(i64),
            .encodings = &.{ .PLAIN, .DELTA_BYTE_ARRAY },
            .stats = .{ .min_value = "a", .max_value = "z" },
        },
        .{
            .phys = .BYTE_ARRAY,
            .uncomp = std.math.maxInt(i64),
            .dict_off = 0,
            .data_off = std.math.maxInt(i64),
            .encodings = &.{.RLE_DICTIONARY},
            .stats = .{ .min_value = "aa", .max_value = "zz" },
        },
    }});
    const huge_metas = [_]schema.FileMetaData{huge_meta};
    const fetch2 = [_]bool{ true, true };
    const specs2 = [_]consumer.OutputCol{ .{ .passthrough = .{ .ci = 0 } }, .{ .passthrough = .{ .ci = 1 } } };
    const keys2 = [_]rank.RowSortKey{
        .{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = false, .unsigned = false },
        .{ .spec = .{ .passthrough = .{ .ci = 1 } }, .descending = false, .unsigned = false },
    };
    const ghuge = geometry(&items1, &huge_metas, null, false, &fetch2, &specs2, &keys2, 100_000);
    try t.expect(ghuge.insufficient);
    try t.expectEqual(max_u, ghuge.max_scan_bytes);
    try t.expectEqual(max_u, runBytes(ghuge, 100_000, 4, 4));
    const huge_in: Input = .{
        .disabled = false,
        .legacy_gather = false,
        .eligible = true,
        .keep = 100_000,
        .limited = true,
        .threads = 16,
        .budget = 16 << 30,
        .geo = ghuge,
    };
    try t.expect(choose(huge_in) == null);
    try t.expectEqual(@as(usize, 1), recoveryWorkers(huge_in));
}

test "deep-offset emitted count and resident DictionaryPageHeader bound funding accurately" {
    const t = std.testing;
    var arena_state = std.heap.ArenaAllocator.init(t.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();

    // Deep OFFSET with small LIMIT charges only emitted rows in Pass 2 / merge instead of offset + limit.
    var deep = input(16_050_000);
    deep.legacy_gather = false;
    deep.geo.groups = 29;
    deep.geo.rows = 30_000_000;
    deep.geo.max_rows = 1_034_483;
    deep.geo.heap_groups = 29;
    deep.geo.heap_rows = 30_000_000;
    deep.geo.max_out_fixed = 36;
    deep.geo.max_out_payload = 256;
    deep.geo.out_cols = 3;
    const no_off_bytes = runBytesOffset(deep.geo, deep.keep, 0, 16, 16);
    const with_off_bytes = runBytesOffset(deep.geo, deep.keep, 16_000_000, 16, 16);
    try t.expect(with_off_bytes < no_off_bytes);
    deep.offset = 16_000_000;
    deep.budget = with_off_bytes;
    try t.expectEqual(@as(?usize, 16), choose(deep));
    try t.expectEqual(@as(usize, 16), recoveryWorkers(deep));

    // Resident DictionaryPageHeader resolves missing footer distinct_count (e.g. PyArrow dictionary columns).
    var tw = thrift.Writer.init(a);
    const ph: schema.PageHeader = .{
        .type = .DICTIONARY_PAGE,
        .uncompressed_page_size = 73_728,
        .compressed_page_size = 19_000,
        .crc = null,
        .data_page_header = null,
        .dictionary_page_header = .{ .num_values = 2048, .encoding = .PLAIN, .is_sorted = null },
        .data_page_header_v2 = null,
    };
    try ph.write(&tw);
    const fake_file = try a.alloc(u8, 4 + tw.bytes().len);
    @memcpy(fake_file[0..4], "PAR1");
    @memcpy(fake_file[4..], tw.bytes());

    const meta = try buildTestMeta(a, &.{1_000_000}, &.{&.{.{
        .phys = .BYTE_ARRAY,
        .uncomp = 36_053_205,
        .codec = .ZSTD,
        .dict_off = 4,
        .data_off = 19_050,
        .encodings = &.{ .PLAIN, .RLE, .RLE_DICTIONARY },
        .stats = .{ .min_value = "aa", .max_value = "zz", .is_min_value_exact = true, .is_max_value_exact = true },
    }}});
    const metas = [_]schema.FileMetaData{meta};
    const items = [_]rank.RankedRG{.{ .file = 0, .rg = 0, .best = null }};
    const fetch1 = [_]bool{true};
    const specs1 = [_]consumer.OutputCol{.{ .passthrough = .{ .ci = 0 } }};
    const keys1 = [_]rank.RowSortKey{.{ .spec = .{ .passthrough = .{ .ci = 0 } }, .descending = false, .unsigned = false }};
    // Footer-only (no resident bytes): still classified insufficient.
    const g_footer = geometry(&items, &metas, null, false, &fetch1, &specs1, &keys1, 100_000);
    try t.expect(g_footer.insufficient);
    // Resident input bytes: DictionaryPageHeader resolves exact width (37 B) and clears insufficient.
    const inputs = [_]scan.Input{.{ .name = "dict.parquet", .bytes = fake_file }};
    const g_res = geometryWithInputs(&inputs, &items, &metas, null, false, &fetch1, &specs1, &keys1, 100_000);
    try t.expect(!g_res.insufficient);
    try t.expectEqual(@as(usize, 37), g_res.max_out_payload);
}
