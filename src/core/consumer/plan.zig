const checkRowShape = @import("column.zig").checkRowShape;
const isDecodeError = @import("types.zig").isDecodeError;
const SliceReader = @import("slice_reader.zig").SliceReader;
const std = @import("std");
const builtin = @import("builtin");
const schema = @import("../schema.zig");
const filter_ast = @import("../filter/ast.zig");
const filter_eval = @import("../filter/eval.zig");
const filter_selection = @import("../filter/selection.zig");
const join_lookup = @import("../join/lookup.zig");
const expr_ast = @import("../expr/ast.zig");
const plan_facts = @import("../expr/plan_facts.zig");
const expr_agg = @import("../expr/agg.zig");
const agg_coded = @import("../expr/agg_coded.zig");
const column_mod = @import("../parquet/column.zig");
const page_mod = @import("../parquet/page.zig");
const invariant = @import("../invariant.zig");
const profile = @import("../../profile.zig");
const nowMonoNs = @import("../../clock.zig").monoNs;
const types = @import("types.zig");
const AggRowGroup = types.AggRowGroup;
const enterChunk = types.enterChunk;
const AggTarget = @import("target.zig").AggTarget;
const AggWorkspace = @import("workspace.zig").AggWorkspace;
const cacheDictionary = @import("workspace.zig").cacheDictionary;
const decodeEstimate = @import("budget.zig").decodeEstimate;
const pruning = @import("pruning.zig");
const PageIndex = pruning.PageIndex;
const FilterPages = pruning.FilterPages;
const pagePruning = pruning.pagePruning;
const consumer_column = @import("column.zig");
const PruningInfo = consumer_column.PruningInfo;
const RowRange = consumer_column.RowRange;
const DecodeOptions = column_mod.DecodeOptions;
const agg_column = @import("agg_column.zig");
const decodeAggColumn = agg_column.decodeAggColumn;
const decodeAggColumnCoded = agg_column.decodeAggColumnCoded;
const decodeAggColumnHist = agg_column.decodeAggColumnHist;
const decodeLevelsOnly = agg_column.decodeLevelsOnly;

/// The columns of `in.read` a row group needs before its filter has run: the filter's own. With no filter, the
/// group keys too. A flat key of a hash group under a filter is payload (`payloadColumns`), decoded only at the
/// survivors (or, when its dictionary covers the chunk, as codes for every row: `keyCodesCheaper`). A nested key has
/// no row gate, so it stays here. A record owner stays here too: its packed path needs the whole dictionary and
/// applies the survivor mask at the sink, which a row gate would replace with defaults.
fn baseColumns(a: std.mem.Allocator, in: AggRowGroup, target: AggTarget) ![]bool {
    const n = in.read.len;
    const base = try a.alloc(bool, n);
    @memset(base, false);
    if (in.filter) |f| {
        var cols: std.ArrayList(usize) = .empty;
        try f.collectColumns(&cols, a);
        for (cols.items) |ci| if (ci < n) {
            base[ci] = true;
        };
    }
    switch (target) {
        .grouped => |g| if (in.filter == null or g.records != null) {
            for (g.keys) |k| k.collectColumns(base);
        } else {
            const key_cols = try a.alloc(bool, n);
            defer a.free(key_cols);
            @memset(key_cols, false);
            for (g.keys) |k| k.collectColumns(key_cols);
            for (key_cols, 0..) |is_key, ci| {
                if (!is_key or base[ci] or ci >= in.rg.columns.items.len) continue;
                const cm = in.rg.columns.items[ci].meta_data orelse continue;
                if (in.meta.storedLevels(cm.path_in_schema.items).max_rep != 0) base[ci] = true;
            }
        },
        .scalar => {},
    }
    for (base, in.read) |*b, r| b.* = b.* and r;
    return base;
}

/// For a mapped scan reading ahead (`AggWorkspace.kept`): advise the pages of column `ci`'s chunk a reader gated by
/// `gate` reads, the dictionary and every data page holding a row `gate` keeps, by the reader's own test
/// (`ColumnChunkReader.advancePage`). Each is handed to the read-ahead as the walk reads its header
/// (`AggWorkspace.gate_advice`), whose bounds hold for it as for its own cursor: calls of a block at most, resident
/// blocks skipped, and only while the bytes advised and not yet decoded stay within its cap (the window, or what the
/// ledger has free); past that the pages fault in as the decode reaches them. Advice stops short of the OS page holding
/// the next header, which the walk reads now. A page the gate passes is never advised: its header, which the reader
/// reads too, is all of it read. Records in `ws.kept` whether the gate kept every data page. Advisory only: a header
/// the walk cannot read ends it, unrecorded. Not for a row subgroup, whose readers seek by the page index.
pub fn adviseGated(in: AggRowGroup, ci: usize, gate: *const filter_selection.SelectionVector, ws: AggWorkspace) void {
    if (builtin.target.os.tag != .linux) return;
    const kept = ws.kept orelse return;
    if (in.subgroup != null or ci >= kept.len or ci >= in.rg.columns.items.len) return;
    const cm = in.rg.columns.items[ci].meta_data orelse return;
    if (in.meta.storedLevels(cm.path_in_schema.items).max_rep != 0) return;
    const start = std.math.cast(usize, cm.dictionary_page_offset orelse cm.data_page_offset) orelse return;
    const len = std.math.cast(usize, cm.total_compressed_size) orelse return;
    const origin = std.math.cast(usize, in.src.byte_origin) orelse return;
    if (start < origin or start - origin > in.src.bytes.len or len > in.src.bytes.len - (start - origin)) return;
    const chunk = in.src.bytes[start - origin ..][0..len];
    // `peek` and `pass` read headers only and allocate nothing.
    var walk = page_mod.PageReader.init(chunk, cm.codec, std.heap.page_allocator);
    const os_page = std.heap.pageSize();
    var row: usize = 0;
    var all = true;
    while (walk.peek() catch return) |p| {
        const at = walk.pos;
        const keep = switch (p.header.type) {
            .DATA_PAGE, .DATA_PAGE_V2 => blk: {
                const n = if (p.header.data_page_header) |h| h.num_values else if (p.header.data_page_header_v2) |h|
                    h.num_values
                else
                    return;
                const rows = std.math.cast(usize, n) orelse return;
                defer row +|= rows;
                break :blk gate.anyInRange(@min(row, gate.len), @min(row +| rows, gate.len));
            },
            .DICTIONARY_PAGE => true,
            .INDEX_PAGE => false,
        };
        walk.pass(p);
        all = all and keep;
        if (!keep) continue;
        const lo = std.mem.alignBackward(usize, @intFromPtr(chunk.ptr) + at, os_page);
        const end = @intFromPtr(chunk.ptr) + walk.pos;
        // The chunk's last page has no header after it to read.
        const hi = if (walk.pos >= chunk.len) std.mem.alignForward(usize, end, os_page) else std.mem.alignBackward(usize, end, os_page);
        if (hi > lo) if (ws.gate_advice) |ga| ga.advise(ga.ctx, in.file_index, @as([*]const u8, @ptrFromInt(lo))[0 .. hi - lo], ga.held);
    }
    kept[ci].store(all, .monotonic);
}

/// Payload columns: what a filtered row group reads past `baseColumns`, flat. That is an aggregate's columns and a
/// flat hash-group key, including the columns of a key expression. Every decode path (whole, compact, sliced)
/// decodes them after the filter, gated by its survivors (`DecodeOptions.row_gate`), so which of their pages decode
/// depends on the input and the query alone. An owner query (`records`) is included: its payload is still not read
/// for rows the filter dropped. Null when there is no filter — nothing has selected rows yet — or when every read
/// column is already in the pre-filter set.
pub fn payloadColumns(a: std.mem.Allocator, in: AggRowGroup, target: AggTarget) !?[]const bool {
    if (in.filter == null) return null;
    const base = try baseColumns(a, in, target);
    var any = false;
    for (base, in.read, 0..) |*b, r, ci| {
        const flat = ci < in.rg.columns.items.len and if (in.rg.columns.items[ci].meta_data) |cm|
            in.meta.storedLevels(cm.path_in_schema.items).max_rep == 0
        else
            false;
        b.* = r and !b.* and flat;
        any = any or b.*;
    }
    return if (any) base else null;
}

const EmptyWant = enum { absent, empty, nonempty };

/// `ci` is only compared to an empty string, and every such comparison wants the same side. Null when `ci` is
/// tested any other way, so the caller decodes the bytes.
fn emptinessWant(f: filter_ast.Filter, ci: usize) ?EmptyWant {
    switch (f) {
        .string => |l| {
            if (l.col_idx != ci) return .absent;
            if (l.value.len != 0) return null;
            return switch (l.op) {
                .Eq => .empty,
                .NotEq => .nonempty,
                else => null,
            };
        },
        .and_filter, .or_filter => |c| {
            var found: EmptyWant = .absent;
            for (c.children) |child| {
                const want = emptinessWant(child, ci) orelse return null;
                if (want == .absent) continue;
                if (found != .absent and found != want) return null;
                found = want;
            }
            return found;
        },
        // A lookup can also read this string through a composite key or a residual.
        else => return if (filter_ast.reads(f, ci)) null else .absent,
    }
}

pub fn plainValueEncodings(encodings: []const schema.Encoding) bool {
    var saw_plain = false;
    for (encodings) |e| switch (e) {
        .PLAIN => saw_plain = true,
        .RLE, .BIT_PACKED => {},
        else => return false,
    };
    return saw_plain;
}

fn filterMentions(f: filter_ast.Filter, ci: usize) bool {
    return filter_ast.reads(f, ci);
}

/// PLAIN and dictionary data pages only. Delta byte arrays expand into the arena, so they stay on the
/// whole-chunk decode.
fn reusableByteEncodings(encodings: []const schema.Encoding) bool {
    var saw = false;
    for (encodings) |e| switch (e) {
        .PLAIN, .RLE_DICTIONARY, .PLAIN_DICTIONARY => saw = true,
        .RLE, .BIT_PACKED => {},
        else => return false,
    };
    return saw;
}

fn bareColumn(e: expr_ast.Expr, ci: usize) bool {
    return e == .col_ref and e.col_ref.col_idx == ci;
}

fn keepsNoBatchBytes(func: @FieldType(expr_agg.AggCall, "func")) bool {
    return switch (func) {
        .count_distinct, .min, .max => true,
        else => false,
    };
}

fn foldsFromDictionary(in: AggRowGroup, target: AggTarget, ci: usize, cm: *const schema.ColumnMetaData) bool {
    if (target.codedKey(ci)) return cacheDictionary(in, ci) != null;
    if (target != .scalar) return false;
    for (target.scalar.calls) |call| {
        if (call.func != .min and call.func != .max) continue;
        if (call.arg) |arg| if (bareColumn(arg, ci))
            return @import("../filter/membership.zig").dictionaryCoversChunk(cm) or cacheDictionary(in, ci) != null;
    }
    return false;
}

fn siblingFoldsFromDictionary(in: AggRowGroup, target: AggTarget, skip_ci: usize) bool {
    if (target != .scalar) return false;
    for (in.read, 0..) |needed, ci| {
        if (!needed or ci == skip_ci or ci >= in.rg.columns.items.len) continue;
        const cm = in.rg.columns.items[ci].meta_data orelse continue;
        if (cm.type == .BYTE_ARRAY and foldsFromDictionary(in, target, ci, &cm)) return true;
    }
    return false;
}

/// True when `cm` has no dictionary page and consists of a single data page.
fn singleDataPage(in: AggRowGroup, cm: *const schema.ColumnMetaData) bool {
    if (cm.dictionary_page_offset != null or cm.total_compressed_size <= 0) return false;
    const absolute = std.math.cast(usize, cm.data_page_offset) orelse return false;
    const origin = std.math.cast(usize, in.src.byte_origin) orelse return false;
    if (absolute < origin) return false;
    const start = absolute - origin;
    const len: usize = @intCast(cm.total_compressed_size);
    if (start > in.src.bytes.len or len > in.src.bytes.len - start) return false;
    var pages = page_mod.PageReader.init(in.src.bytes[start..][0..len], cm.codec, std.heap.page_allocator);
    const first = (pages.peek() catch return false) orelse return false;
    if (first.header.type != .DATA_PAGE and first.header.type != .DATA_PAGE_V2) return false;
    pages.pass(first);
    return pages.pos >= len;
}

fn scalarMinMaxOnly(target: AggTarget, ci: usize) bool {
    if (target != .scalar) return false;
    var saw = false;
    for (target.scalar.calls) |call| {
        if (call.arg) |arg| if (bareColumn(arg, ci)) {
            if (call.func != .min and call.func != .max) return false;
            saw = true;
        };
    }
    return saw;
}

/// The column's bytes need not outlive the batch: a bare GROUP BY key, or scalar `count(DISTINCT col)`, `min(col)`
/// or `max(col)` (grouped `count(DISTINCT col)` too), with neither a record projection, `arg2`, per-aggregate FILTER
/// nor any other aggregate on it.
pub fn ephemeralByteArray(target: AggTarget, ci: usize) bool {
    switch (target) {
        .scalar => |s| {
            var saw = false;
            for (s.calls) |call| {
                if (call.where) |w| if (filterMentions(w, ci)) return false;
                if (call.arg2) |arg2| if (plan_facts.mentions(arg2, ci)) return false;
                if (call.arg) |arg| {
                    if (plan_facts.mentions(arg, ci)) {
                        if (!bareColumn(arg, ci) or !keepsNoBatchBytes(call.func)) return false;
                        saw = true;
                    }
                }
            }
            return saw;
        },
        .grouped => |g| {
            if (g.records != null) return false;
            var saw = false;
            for (g.keys) |k| {
                if (plan_facts.mentions(k, ci)) {
                    if (!bareColumn(k, ci)) return false;
                    saw = true;
                }
            }
            for (g.calls) |call| {
                if (call.where) |w| if (filterMentions(w, ci)) return false;
                if (call.arg2) |arg2| if (plan_facts.mentions(arg2, ci)) return false;
                if (call.arg) |arg| {
                    if (plan_facts.mentions(arg, ci)) {
                        if (call.func != .count_distinct or !bareColumn(arg, ci)) return false;
                        saw = true;
                    }
                }
            }
            return saw;
        },
    }
}

/// The LIKE or non-empty exact-equality predicate that every surviving row must satisfy on `ci`: the filter itself,
/// or a conjunct of its top-level AND.
fn mandatoryLike(f: filter_ast.Filter, ci: usize) ?filter_ast.LikeMatch {
    switch (f) {
        // A row the prefilter leaves empty must fail the filter again, so the empty string must fail the predicate:
        // for `s LIKE ''` or `s = ''` it would not, and every rejected row would come back accepted.
        .like => |l| return if (l.col_idx == ci and !l.negate and !filter_ast.leafMatches(l, "")) l else null,
        .string => |s| return if (s.col_idx == ci and s.op == .Eq and s.value.len > 0) .{
            .col_idx = ci,
            .kind = .exact,
            .operand = s.value,
            .negate = false,
            .fold = false,
        } else null,
        .and_filter => |c| {
            if (c.in_set != null or c.null_member) return null;
            for (c.children) |child| if (mandatoryLike(child, ci)) |l| return l;
            return null;
        },
        else => return null,
    }
}

/// Every use of `ci` by the fold reads the bare value of a row the filter kept, so a row it dropped may hold any value.
/// A per-aggregate FILTER, an expression over the column and a record projection can see or fail on those rows.
fn onlyBareFoldUses(target: AggTarget, ci: usize) bool {
    switch (target) {
        .scalar => |s| for (s.calls) |call| {
            if (call.where) |w| if (filterMentions(w, ci)) return false;
            if (call.arg) |arg| if (plan_facts.mentions(arg, ci) and !bareColumn(arg, ci)) return false;
        },
        .grouped => |g| {
            if (g.records != null) return false;
            for (g.keys) |k| if (plan_facts.mentions(k, ci) and !bareColumn(k, ci)) return false;
            for (g.calls) |call| {
                if (call.where) |w| if (filterMentions(w, ci)) return false;
                if (call.arg) |arg| if (plan_facts.mentions(arg, ci) and !bareColumn(arg, ci)) return false;
            }
        },
    }
    return true;
}

/// How a streamed byte-array filter column is read so that its bytes are copied out of a page only if something can
/// still want them. The skipped rows stay in the batch as empty strings, which the filter rejects as it rejects the
/// strings; no fold reads a row the filter rejected.
pub const Fusion = struct {
    /// A LIKE every kept row satisfies: the values that fail it are not copied.
    like: ?filter_ast.LikeMatch,
    /// The fold reads the column too. The first pass keeps the values it copies and the second pass replays them,
    /// so the chunk is decompressed once, as the whole-row-group decode does, and its pages are the gated plan's.
    shared: bool,
};

/// The fusion of column `ci` in this row group, or null when its read stays as it is (whole, or streamed whole). A
/// string the fold never reads needs a mandatory LIKE. A string it also reads must be read twice by the sliced plan
/// (it has a first pass, or a deferred column), and be either deferred, so only the rows the cheaper conjuncts kept
/// are copied, or LIKE-checked, so only the matches are; with a bare use, and a dictionary that does not cover it.
pub fn fusion(in: AggRowGroup, target: AggTarget, ci: usize) ?Fusion {
    const filter = in.filter orelse return null;
    // Not with a join in the filter: its build columns publish, and a group-join folds, per slice from slots the
    // filter pass captured, with calls that `target` does not list, so the bare-use proof below does not cover that
    // fold. Those row groups read their strings as they did before fusion.
    if (join_lookup.inFilter(filter)) return null;
    if (ci >= in.read.len or !in.read[ci] or ci >= in.rg.columns.items.len) return null;
    const cm = in.rg.columns.items[ci].meta_data orelse return null;
    if (cm.type != .BYTE_ARRAY) return null;
    if (in.meta.storedLevels(cm.path_in_schema.items).max_rep != 0) return null;
    if (!reusableByteEncodings(cm.encodings.items)) return null;
    if (!filterMentions(filter, ci)) return null;
    if (@import("../filter/membership.zig").dictionaryLikely(&cm)) return null;
    const like = mandatoryLike(filter, ci);
    if (!columnFeedsFold(target, ci)) return if (like) |l| .{ .like = l, .shared = false } else null;
    if (!in.fuse or in.subgroup != null or ci >= in.consumed.len or !in.consumed[ci]) return null;
    if (!onlyBareFoldUses(target, ci) or target.codedKey(ci)) return null;
    var buf: [32 << 10]u8 = undefined;
    var fba = std.heap.FixedBufferAllocator.init(&buf);
    const a = fba.allocator();
    const found = payloadColumns(a, in, target) catch return null;
    const indexes = a.alloc(?PageIndex, in.read.len) catch return null;
    @memset(indexes, null);
    const gated = GatedFilter.init(a, in, target, indexes) catch return null;
    // One pass reads each column once. (Without page indexes, more columns defer than with them: if this says none
    // does, none does.)
    if (found == null and gated == null) return null;
    const deferred = if (gated) |g| g.deferred[ci] else false;
    if (like == null and !deferred) return null;
    return .{ .like = like, .shared = true };
}

/// Filter-only or ephemeral flat BYTE_ARRAY: the scan reads it a cache-sized window at a time instead of
/// decompressing the chunk into the row-group region.
pub fn streamByteArray(in: AggRowGroup, target: AggTarget, ci: usize, workers: usize) bool {
    if (ci >= in.read.len or !in.read[ci] or ci >= in.rg.columns.items.len) return false;
    const cm = in.rg.columns.items[ci].meta_data orelse return false;
    if (cm.type != .BYTE_ARRAY) return false;
    if (in.meta.storedLevels(cm.path_in_schema.items).max_rep != 0) return false;
    if (!reusableByteEncodings(cm.encodings.items)) return false;
    if (fusion(in, target, ci) != null) return true;
    const filtered = if (in.filter) |f| filterMentions(f, ci) else false;
    // A filter-only string with a dictionary is compared once per dictionary entry from its codes, a few bytes a row:
    // streaming it reads every value instead, and saves no faulted string bytes. Its pages say whether the dictionary
    // covers the chunk (a coded decode falls back to values on a page that is not), so a chunk need only say it has
    // one: Polars writes no encoding stats, and its dictionary page's PLAIN reads as a possible fallback.
    if (filtered and !columnFeedsFold(target, ci))
        return !@import("../filter/membership.zig").dictionaryLikely(&cm);
    // DISTINCT sets and string winners reuse a whole batch's prepared values. Streaming a key forces their
    // payloads into repeated decoder/fold setup too; ordinary memory admission still slices a batch that cannot fit.
    if (target == .grouped) for (target.grouped.calls) |call| {
        if (call.func == .count_distinct or call.result == .bytes) return false;
    };
    // A complete dictionary keeps hashed keys compact or folds scalar min/max from dictionary entries.
    if (foldsFromDictionary(in, target, ci, &cm)) return false;
    if (!ephemeralByteArray(target, ci)) return false;
    // Streaming pushes the work item onto `scanRGSlicedExact`, where dictionary string min/max siblings lose coded
    // folding, and small saved allocations (`rg_arena` slice pointers plus compressed multi-page buffers) do not
    // amortize per-slice reader and filter-window setup — especially at low worker counts.
    if (scalarMinMaxOnly(target, ci)) {
        if (siblingFoldsFromDictionary(in, target, ci)) return false;
        const slice_bytes = @as(usize, @intCast(@max(cm.num_values, 0))) *| @sizeOf([]const u8);
        const page_bytes: usize = if (cm.codec == .UNCOMPRESSED or singleDataPage(in, &cm))
            0
        else
            @intCast(@max(cm.total_uncompressed_size, 0));
        const floor: usize = if (workers <= 2) 32 << 20 else 8 << 20;
        if (slice_bytes +| page_bytes < floor) return false;
    }
    return true;
}

/// Rows of the widest streamed string that fit in one worker's L2. `maxInt` when nothing streams, so the
/// caller keeps the window it already chose. At least one float-sum block: a shorter window would split a block.
pub fn streamWindowRows(in: AggRowGroup, target: AggTarget, num_rows: usize, workers: usize) usize {
    var per: usize = 0;
    for (in.read, 0..) |needed, ci| {
        if (!needed or !streamByteArray(in, target, ci, workers)) continue;
        const cm = in.rg.columns.items[ci].meta_data orelse continue;
        const n: usize = @intCast(@max(cm.num_values, 1));
        const bytes: usize = @intCast(@max(cm.total_uncompressed_size, 1));
        per = @max(per, @max(1, bytes / n));
    }
    if (per == 0) return std.math.maxInt(usize);
    const cache = @import("../hw.zig").l2BytesPerWorkerOrDefault();
    return @max(64, @min(num_rows, cache / per));
}

/// The fold reads `ci` after the filter: a group key, an aggregate argument, or a per-aggregate FILTER.
/// One AND conjunct of a row group's filter: it reads the rows that survive the conjuncts before it and clears those
/// it rejects. A predicate over columns is the only kind today. Another kind (a lookup of a key column in a build
/// structure, keeping the rows with a match) is one more variant, with its own arm in `reads`, `soleColumn` and
/// `GatedFilter.narrow`; the decode paths reach conjuncts only through `GatedFilter`.
pub const Conjunct = union(enum) {
    predicate: filter_ast.Filter,
    /// A join's foreign key looked up in its build (`join/lookup.zig`): it reads the key alone, so the key decodes
    /// deferred, at the survivors of the conjuncts before it, on every path that takes this plan.
    lookup: filter_ast.Lookup,

    fn of(f: filter_ast.Filter) Conjunct {
        return switch (f) {
            .lookup => |l| .{ .lookup = l },
            else => .{ .predicate = f },
        };
    }

    /// Mark the columns this conjunct reads.
    pub fn reads(c: Conjunct, marks: []bool) void {
        switch (c) {
            .predicate => |f| filter_ast.markColumns(f, marks),
            .lookup => |l| {
                if (l.col_idx < marks.len) marks[l.col_idx] = true;
                for (l.more) |ci| if (ci < marks.len) {
                    marks[ci] = true;
                };
                if (l.residual) |r| for (r.reads) |ci| if (ci < marks.len) {
                    marks[ci] = true;
                };
            },
        }
    }

    /// The one column this conjunct reads, when it reads nothing else. A column only such conjuncts read can decode
    /// after the others, at their survivors.
    pub fn soleColumn(c: Conjunct) ?usize {
        return switch (c) {
            .predicate => |f| filter_ast.leafColumn(f),
            // A residual reads more than the key, and a composite key is more than one column.
            .lookup => |l| if (l.residual == null and l.more.len == 0) l.col_idx else null,
        };
    }
};

/// A top-level AND's conjuncts, and the order their columns decode in: a column only `soleColumn` conjuncts read
/// decodes after the other base columns, at the survivors of every conjunct whose columns are decoded by then
/// (`DecodeOptions.row_gate`), so a page none of them keeps is never decompressed. Conjuncts narrow in the plan's
/// order as their columns arrive; AND only clears bits, so the answer is the whole filter's. Which pages skip depends
/// on the input and the query alone, never on scheduling, so the whole-row-group, sliced and tile decodes, which all
/// follow this plan, read the same pages. A chunk its dictionary covers keeps its coded evaluation, and a
/// length-only, page-indexed, compacted or record-owned decode keeps the established whole-column path.
pub const GatedFilter = struct {
    conjuncts: []const Conjunct,
    /// Base columns in decode order: the others in column order, then the deferred by the first conjunct naming them.
    order: []usize,
    deferred: []bool,
    done: []bool,
    /// The main join's slot per row of the row group, captured by its lookup on the sliced filter pass for the
    /// build columns each slice publishes (`join/lookup.zig`); empty when nothing captures. `at`: the row the batch
    /// being narrowed starts at.
    slots: []const []u32 = &.{},
    at: usize = 0,

    /// A join's plan when `init` defers nothing: its conjuncts in their order, every column read first. The sliced
    /// decode narrows by it so the lookup captures slots.
    pub fn undeferred(a: std.mem.Allocator, in: AggRowGroup) !GatedFilter {
        const filter = in.filter.?;
        const children: []const filter_ast.Filter = if (filter == .and_filter and filter.and_filter.in_set == null and
            !filter.and_filter.null_member) filter.and_filter.children else (&filter)[0..1];
        const conjuncts = try a.alloc(Conjunct, children.len);
        for (conjuncts, children) |*k, child| k.* = Conjunct.of(child);
        const n = in.read.len;
        const deferred = try a.alloc(bool, n);
        @memset(deferred, false);
        const order = try a.alloc(usize, n);
        for (order, 0..) |*o, ci| o.* = ci;
        const done = try a.alloc(bool, conjuncts.len);
        @memset(done, false);
        return .{ .conjuncts = conjuncts, .order = order, .deferred = deferred, .done = done };
    }

    pub fn init(
        a: std.mem.Allocator,
        in: AggRowGroup,
        target: AggTarget,
        page_indexes: []const ?PageIndex,
    ) !?GatedFilter {
        const filter = in.filter orelse return null;
        if (filter != .and_filter) return null;
        const c = filter.and_filter;
        if (c.in_set != null or c.null_member or c.children.len < 2) return null;
        if (target == .grouped and target.grouped.records != null) return null;
        const conjuncts = try a.alloc(Conjunct, c.children.len);
        for (conjuncts, c.children) |*k, child| k.* = Conjunct.of(child);
        const n = in.read.len;
        const deferred = try a.alloc(bool, n);
        @memset(deferred, false);
        const first = try a.alloc(usize, n);
        @memset(first, std.math.maxInt(usize));
        const marks = try a.alloc(bool, n);
        for (conjuncts, 0..) |k, i| {
            @memset(marks, false);
            k.reads(marks);
            for (marks, 0..) |m, ci| if (m and first[ci] == std.math.maxInt(usize)) {
                first[ci] = i;
            };
        }
        var any = false;
        for (0..n) |ci| {
            if (first[ci] == std.math.maxInt(usize) or !in.read[ci] or ci >= in.rg.columns.items.len) continue;
            if (first[ci] == 0 or page_indexes[ci] != null) continue;
            const cm = in.rg.columns.items[ci].meta_data orelse continue;
            if (in.meta.storedLevels(cm.path_in_schema.items).max_rep != 0) continue;
            if (@import("../filter/membership.zig").dictionaryCoversChunk(&cm)) continue;
            if (emptinessWant(filter, ci)) |want| if (want != .absent) continue;
            const sole_only = for (conjuncts) |k| {
                @memset(marks, false);
                k.reads(marks);
                if (marks[ci] and k.soleColumn() != ci) break false;
            } else true;
            if (!sole_only) continue;
            deferred[ci] = true;
            any = true;
        }
        if (!any) return null;
        const order = try a.alloc(usize, n);
        var len: usize = 0;
        for (0..n) |ci| if (!deferred[ci]) {
            order[len] = ci;
            len += 1;
        };
        for (conjuncts, 0..) |_, i| for (0..n) |ci| if (deferred[ci] and first[ci] == i) {
            order[len] = ci;
            len += 1;
        };
        std.debug.assert(len == n);
        const done = try a.alloc(bool, conjuncts.len);
        @memset(done, false);
        return .{ .conjuncts = conjuncts, .order = order, .deferred = deferred, .done = done };
    }

    /// Mark in `out` every conjunct not yet narrowed whose columns `lookup` holds; with `all`, the rest too.
    pub fn ready(g: *const GatedFilter, lookup: []const ?usize, all: bool, out: []bool, a: std.mem.Allocator) !void {
        const marks = try a.alloc(bool, lookup.len);
        defer a.free(marks);
        for (g.conjuncts, g.done, out) |k, done, *o| {
            o.* = false;
            if (done) continue;
            @memset(marks, false);
            k.reads(marks);
            o.* = all or for (marks, lookup) |m, pos| {
                if (m and pos == null) break false;
            } else true;
        }
    }

    /// Narrow `sel` by the conjuncts `which` marks, in order. Predicates in a row narrow as one AND, so leaves on one
    /// coded column still share a dictionary pass. Fails as the whole filter would on a column that never decoded.
    pub fn narrow(
        g: *const GatedFilter,
        which: []const bool,
        batch: *const filter_eval.Batch,
        sel: *filter_selection.SelectionVector,
        lookup: []const ?usize,
        a: std.mem.Allocator,
    ) !void {
        var run: std.ArrayList(filter_ast.Filter) = .empty;
        defer run.deinit(a);
        for (g.conjuncts, which) |k, w| {
            if (!w) continue;
            switch (k) {
                .predicate => |f| try run.append(a, f),
                .lookup => {},
            }
        }
        if (run.items.len == 1) try filter_eval.evaluate(run.items[0], batch, sel, lookup, a);
        if (run.items.len > 1) try filter_eval.evaluate(.{ .and_filter = .{ .children = run.items } }, batch, sel, lookup, a);
        // Lookups probe what the predicates in this row left.
        for (g.conjuncts, which) |k, w| if (w) switch (k) {
            .lookup => |l| {
                const pos = lookup[l.col_idx] orelse return error.BadColumn;
                const capture = if (l.join.publishes and l.join.slot_index < g.slots.len and g.slots[l.join.slot_index].len != 0)
                    g.slots[l.join.slot_index][g.at..][0..sel.len]
                else
                    null;
                const more = try join_lookup.moreColumns(a, batch.cols, lookup, l.more);
                try join_lookup.narrow(l.join, batch.cols[pos], more, sel, a, capture);
                if (l.residual) |r| try filter_eval.evalResidual(r, batch, sel, lookup, a, if (capture) |slots|
                    .{ .join = l.join, .slots = slots }
                else
                    null);
            },
            .predicate => {},
        };
    }

    /// Narrow by every conjunct not yet narrowed whose columns are all decoded; with `all`, the rest too.
    pub fn evaluate(
        g: *GatedFilter,
        batch: *const filter_eval.Batch,
        sel: *filter_selection.SelectionVector,
        lookup: []const ?usize,
        a: std.mem.Allocator,
        all: bool,
    ) !void {
        const which = try a.alloc(bool, g.conjuncts.len);
        defer a.free(which);
        try g.ready(lookup, all, which, a);
        try g.narrow(which, batch, sel, lookup, a);
        for (g.done, which) |*d, w| d.* = d.* or w;
    }
};

/// Whether a group key's codes feed a fold that groups by them: dense lanes, a record owner keeping the original
/// dictionary, or the coded fold, which needs every key coded, so every flat key's chunk must be one its dictionary
/// covers. Survivor values would send every row through key serialization and hashing instead, which costs far more
/// than the codes `keyCodesCheaper` weighs. Keys bound for hash grouping anyway are left to that rule.
pub fn foldWantsCodes(target: AggTarget, ci: usize, rg: *const schema.RowGroup) bool {
    if (target != .grouped) return false;
    if (!target.codedKey(ci)) return target.grouped.dense != null;
    if (target.grouped.dense != null or target.grouped.records != null) return true;
    for (target.grouped.keys) |k| {
        const kc = flatKeyColumn(k) orelse return false;
        if (kc >= rg.columns.items.len) return false;
        const km = rg.columns.items[kc].meta_data orelse return false;
        if (!@import("../filter/membership.zig").dictionaryCoversChunk(&km)) return false;
    }
    return true;
}

/// Whether every aggregate of a group that reads column `ci` reads its codes through the dictionary: a bare SUM or
/// AVG of a DOUBLE (`FloatRoot.coded`), or a bare argument of a string. Every other fold materializes codes into a
/// row-sized copy (`agg_coded.materialize`), which for a gated column costs more than decoding its values at the
/// survivors. That includes count(DISTINCT) of a number: its coded bitset and histogram fit only small group ×
/// entry spaces, and a DECIMAL or INT96 copy writes an exact lane and a float lane per row.
pub fn foldReadsCodes(target: AggTarget, ci: usize, cm: schema.ColumnMetaData) bool {
    if (target != .grouped) return false;
    for (target.grouped.keys) |k| if (plan_facts.mentions(k, ci)) return false;
    var any = false;
    for (target.grouped.calls) |call| {
        if (call.where) |w| if (filterMentions(w, ci)) return false;
        if (call.arg2) |e| if (plan_facts.mentions(e, ci)) return false;
        const arg = call.arg orelse continue;
        if (!plan_facts.mentions(arg, ci)) continue;
        if (arg != .col_ref or call.where != null or call.offset != 0 or call.func.extended()) return false;
        const reads = arg.col_ref.expr_type == .str or (cm.type == .DOUBLE and agg_coded.floatSum(call));
        if (!reads) return false;
        any = true;
    }
    return any;
}

pub fn flatGroupKey(target: AggTarget, ci: usize) bool {
    if (target != .grouped) return false;
    for (target.grouped.keys) |k| if (flatKeyColumn(k) == ci) return true;
    return false;
}

/// The column a key groups by code: itself, or the source of a key evaluated per dictionary entry
/// (`agg_coded.entryKeyColumn`), whose codes the fold groups by as it does a bare key's.
fn flatKeyColumn(k: expr_ast.Expr) ?usize {
    return if (k == .col_ref) k.col_ref.col_idx else agg_coded.entryKeyColumn(k);
}

/// Whether a filtered group's dictionary-covered key costs less as its codes for every row than as values at the
/// filter's survivors, by what each materializes: a four-byte code a row, against a survivor's value (a string's
/// slice, which the fold codes again, or the physical width).
pub fn keyCodesCheaper(cm: schema.ColumnMetaData, rows: usize, survivors: usize) bool {
    const value_bytes: usize = switch (cm.type) {
        .BYTE_ARRAY, .FIXED_LEN_BYTE_ARRAY => @sizeOf([]const u8),
        .INT96 => 12,
        .INT64, .DOUBLE => 8,
        else => 4,
    };
    return rows *| @sizeOf(u32) <= survivors *| value_bytes;
}

pub fn columnFeedsFold(target: AggTarget, ci: usize) bool {
    switch (target) {
        .scalar => |s| for (s.calls) |call| {
            if (call.arg) |arg| if (plan_facts.mentions(arg, ci)) return true;
            if (call.where) |w| if (filterMentions(w, ci)) return true;
        },
        .grouped => |g| {
            for (g.keys) |k| if (plan_facts.mentions(k, ci)) return true;
            for (g.calls) |call| {
                if (call.arg) |arg| if (plan_facts.mentions(arg, ci)) return true;
                if (call.where) |w| if (filterMentions(w, ci)) return true;
            }
            if (g.records != null) return true;
        },
    }
    return false;
}

/// PLAIN BYTE_ARRAY lengths when `ci`'s only predicate is `= ''` or `<> ''`. Null when the chunk is not that
/// shape; the caller decodes values. The payloads are not copied.
pub fn plainLengthColumn(
    a: std.mem.Allocator,
    in: AggRowGroup,
    ci: usize,
    chunk: []const u8,
    cm: schema.ColumnMetaData,
    options: DecodeOptions,
) !?filter_eval.Batch.Column {
    if (cm.type != .BYTE_ARRAY) return null;
    const filter = in.filter orelse return null;
    const want = emptinessWant(filter, ci) orelse return null;
    if (want == .absent) return null;
    if (!plainValueEncodings(cm.encodings.items)) return null;
    const levels = in.meta.storedLevels(cm.path_in_schema.items);
    if (levels.max_rep != 0) return null;
    const n: usize = @intCast(cm.num_values);
    // The caller's options already carry the chunk's inflate cap. An empty literal would decode a page the
    // value path rejects for claiming more bytes than the chunk.
    var reader = column_mod.ColumnChunkReader([]const u8).initWithOptions(chunk, cm.codec, levels, a, options, null);
    const got = reader.readPlainLengths(n) catch |err| switch (err) {
        error.UnsupportedEncoding => return null,
        else => return err,
    };
    return .{ .string = .{
        .values = &.{},
        .byte_lengths = got.lengths,
        .def_levels = got.def_levels,
        .max_def = @intCast(levels.max_def),
        .has_nulls = got.has_nulls,
    } };
}

/// Decodes one row group's column chunks into batch lanes, the way every column of `in.read` is decoded.
pub const ChunkDecoder = struct {
    in: AggRowGroup,
    uses: CodeUses,
    page_indexes: []const ?PageIndex,
    filter_pages: FilterPages,
    num_rows: usize,
    decode_options: DecodeOptions,
    ws: AggWorkspace,
    target: AggTarget,
    /// Decode just these rows (`compactRows`); `rows_out` is their count.
    keep: ?[]const RowRange = null,
    rows_out: ?usize = null,
    /// `payloadColumns`, gated by `gate` (the filter's survivors, in batch rows) once the filter has run.
    payload: ?[]const bool = null,
    gate: ?*const filter_selection.SelectionVector = null,
    /// Payload columns decoded for every row after all, ungated (`keyCodesCheaper`).
    whole: ?[]const bool = null,
    /// Filter columns decoded at the survivors of the conjuncts already evaluated (`GatedFilter`).
    filter_gated: ?[]const bool = null,
    /// The pre-filter pass may decode a PLAIN `<> ''` / `= ''` column as lengths. A later pass (`refill`) reads
    /// the bytes the fold still needs, and only on the rows the filter kept.
    allow_lengths: bool = true,
    refill: bool = false,
    pages_total: usize = 0,
    pages_skipped: usize = 0,

    /// Whether a GROUP BY key column decodes gated (an expression key counts as one).
    fn keyGated(self: *const ChunkDecoder, keys: []const expr_ast.Expr) bool {
        const p = self.payload orelse return false;
        for (keys) |k| {
            const ci = flatKeyColumn(k) orelse return true;
            if (ci < p.len and p[ci] and !(if (self.whole) |w| w[ci] else false)) return true;
        }
        return false;
    }

    pub fn column(
        self: *ChunkDecoder,
        a: std.mem.Allocator,
        ci: usize,
        sel: *const filter_selection.SelectionVector,
    ) !filter_eval.Batch.Column {
        const in = self.in;
        enterChunk(in.rg, ci);
        const prof = self.ws.timings.prof;
        const cm = in.rg.columns.items[ci].meta_data orelse return error.ColumnMetaMissing;
        const start: usize = if (cm.dictionary_page_offset) |dp| @intCast(dp) else @intCast(cm.data_page_offset);
        const len: usize = @intCast(cm.total_compressed_size);
        invariant.assert(start >= @as(usize, @intCast(in.src.byte_origin)));
        const buf_off = start - @as(usize, @intCast(in.src.byte_origin));
        if (buf_off + len > in.src.bytes.len) return error.MissingChunkBytes;
        const chunk = in.src.bytes[buf_off .. buf_off + len];

        const chunk_span = profile.Span.begin(prof);
        var prune_info: ?PruningInfo = if (self.page_indexes[ci]) |pi|
            try pagePruning(a, pi, self.filter_pages, ci, if (in.preserve) |p| p[ci] else true, sel, self.num_rows, cm, start)
        else
            null;
        if (prune_info) |*p| p.keep = self.keep;
        // Encoded execution on whole chunks: a column only counted
        // reads its levels; one only bare aggregates read, over every row, folds straight into a histogram of its
        // dictionary codes; one filters, keys or aggregates read decodes to codes they evaluate once per entry.
        const uses = self.uses;
        var decode_options = column_mod.chunkOptions(self.decode_options, in.meta, cm);
        if (self.payload) |p| if (p[ci] and !(if (self.whole) |w| w[ci] else false)) {
            std.debug.assert(self.gate != null);
            decode_options.row_gate = self.gate;
        };
        if (self.refill) {
            if (self.gate) |g| decode_options.row_gate = g;
        }
        if (self.filter_gated) |fg| if (fg[ci]) {
            std.debug.assert(self.gate != null);
            decode_options.row_gate = self.gate;
        };
        // A compacted decode's gate counts compact positions, not the chunk's rows (`decodeKeptRows`).
        if (self.keep == null) if (decode_options.row_gate) |g| if (!self.refill) adviseGated(in, ci, g, self.ws);
        decode_options.any_dictionary = self.target.codedKey(ci);
        decode_options.decimal_exact_only = self.target.exactInputs();
        const pruned_pages = if (prune_info) |p|
            std.mem.indexOfScalar(bool, p.page_is_skipped, true) != null
        else
            false;
        if (self.target == .grouped) if (self.target.grouped.records) |records| if (records.retention(ci)) |owner| {
            var reader = (try SliceReader.init(a, a, in.rg, in.meta, in.src, ci, decode_options)).?;
            defer reader.deinit();
            reader.retainPayloads(owner);
            reader.raw.bytes.pages.prof = prof;
            const decoded = reader.next(a, self.num_rows) catch |err| {
                // Retention reads complete pages. The ordinary pruned replay decides whether a corrupt page matters.
                if (pruned_pages and isDecodeError(err)) return error.RetainedEncodingUnsupported;
                return err;
            };
            try checkRowShape(decoded, self.num_rows);
            if (chunk_span.t != null) chunk_span.end(.column_chunk, chunkArgs(in.file_index, in.rg_index, ci, cm));
            return decoded;
        };
        if (self.allow_lengths and !self.refill and self.keep == null and !pruned_pages) {
            if (try plainLengthColumn(a, in, ci, chunk, cm, decode_options)) |col| {
                try checkRowShape(col, self.rows_out orelse self.num_rows);
                if (chunk_span.t != null) chunk_span.end(.column_chunk, chunkArgs(in.file_index, in.rg_index, ci, cm));
                return col;
            }
        }
        const scratch = self.ws.scratch;
        const packed_codes = self.target == .grouped and if (self.target.grouped.records) |r|
            r.* == .selected or (r.* == .integer_count_top and r.integer_count_top.packing != null)
        else
            false;
        // Packed owners need the original dictionary. Read complete codes and apply the survivor mask at the sink;
        // pruned replay remains authoritative for failures on pages the query does not need.
        const keyed_whole = decode_options.any_dictionary and self.keep == null and
            (!pruned_pages or packed_codes);
        // A page index that skips no page and stands in for none (no always-match page) reads every page, as the chunk
        // read whole does: codes serve a filter as they do without one, and a corrupt page fails either way.
        const every_page = if (prune_info) |p| self.keep == null and !pruned_pages and
            std.mem.indexOfScalar(bool, p.page_is_always_match, true) == null else true;
        // A fold grouped by one key that decodes ungated (a filter on the key) also reads a gated payload column as
        // codes when its aggregates read them through the dictionary (`foldReadsCodes`): the coded reader passes the
        // pages the gate rejects unread, as the value reader does (`advancePage`), and switches to values at the
        // first of them. A gated key, or a composite of several, keeps values: its row fold would materialize the
        // codes again, as would any other aggregate.
        const gated_codes = self.target == .grouped and self.target.grouped.records == null and !self.refill and
            self.target.grouped.keys.len == 1 and !self.keyGated(self.target.grouped.keys) and
            (if (self.payload) |p| ci < p.len and p[ci] else false) and foldReadsCodes(self.target, ci, cm);
        const encoded = decode_options.encoded and (every_page or keyed_whole) and ci < uses.code.len and
            (decode_options.row_gate == null or gated_codes);
        const levels_only = encoded and uses.levels[ci] and !uses.code[ci] and !uses.value[ci] and
            self.target == .scalar;
        const firsts = self.target == .grouped;
        const hist_col: ?filter_eval.Batch.Column = if (encoded and !levels_only and uses.code[ci] and
            uses.hist_ok[ci] and !uses.value[ci])
            try decodeAggColumnHist(a, chunk, cm, in.meta, decode_options, scratch, self.num_rows, firsts)
        else
            null;
        var read_whole_codes = false;
        var decoded = if (hist_col) |hc|
            hc
        else if (levels_only)
            try decodeLevelsOnly(a, chunk, cm, in.meta, decode_options, scratch, self.num_rows)
        else if (encoded and (uses.code[ci] or uses.levels[ci])) coded: {
            const col = decodeAggColumnCoded(a, chunk, cm, in.meta, decode_options, scratch) catch |err| {
                if (!packed_codes or !pruned_pages or !isDecodeError(err)) return err;
                enterChunk(in.rg, ci);
                break :coded try decodeAggColumn(a, chunk, cm, in.meta, prune_info, decode_options, scratch);
            };
            read_whole_codes = col != null;
            break :coded col orelse try decodeAggColumn(a, chunk, cm, in.meta, prune_info, decode_options, scratch);
        } else try decodeAggColumn(a, chunk, cm, in.meta, prune_info, decode_options, scratch);
        if (self.target == .grouped and self.target.grouped.table.countOnly() and !in.consumed[ci] and decoded.codes() != null) {
            std.debug.assert(!uses.value[ci]);
        }
        if (gated_codes and decoded.codes() != null) self.ws.timings.paths.mark(.gated_codes);
        if (ci < uses.value.len and uses.value[ci]) decoded = try agg_coded.materialize(a, decoded);
        try checkRowShape(decoded, self.rows_out orelse self.num_rows);
        if (chunk_span.t != null) {
            chunk_span.end(.column_chunk, chunkArgs(in.file_index, in.rg_index, ci, cm));
            if (prune_info) |pi| {
                self.pages_total += pi.page_is_skipped.len;
                if (!read_whole_codes) self.pages_skipped += std.mem.count(bool, pi.page_is_skipped, &.{true});
            }
        }
        return decoded;
    }
};

const chunkArgs = types.chunkArgs;

/// Which columns a coded decode serves (`code`) and which still need materialized values (`value`).
/// Rows per slice of a row group read `fit` rows at a time: a multiple of 64, so every slice starts on a block of
/// the float sum order (`agg.sumBlocksF64`) and slicing changes no bit of a float sum or avg.
pub fn sliceRows(fit: usize, num_rows: usize) usize {
    return @min(num_rows, @max(64, fit / 64 * 64));
}

const CodeUses = struct { code: []bool, value: []bool, levels: []bool, hist_ok: []bool };

pub fn planCodeUses(ra: std.mem.Allocator, in: AggRowGroup, target: AggTarget) !CodeUses {
    const n = in.read.len;
    const u: CodeUses = .{
        .code = try ra.alloc(bool, n),
        .value = try ra.alloc(bool, n),
        .levels = try ra.alloc(bool, n),
        .hist_ok = try ra.alloc(bool, n),
    };
    @memset(u.code, false);
    @memset(u.value, false);
    @memset(u.levels, false);
    // A column folds straight into a histogram when every row is selected and only unfiltered scalar aggregates
    // read it as a bare argument.
    @memset(u.hist_ok, in.filter == null and target == .scalar);
    // So does a lone GROUP BY key that only counts read, its groups resolved from the histogram
    // (`agg_coded.groupedCoded`), under no filter or one of that key alone (`agg_coded.filterHist`). A windowed,
    // sketched or owned-record fold needs per-row identities.
    switch (target) {
        .grouped => |g| if (g.records == null and g.part == null and g.table.sketch == null and
            g.table.discovery == null)
        {
            if (agg_coded.histGroupKey(g.calls, g.keys)) |key| if (key < n and
                (in.filter == null or try keyOnlyFilter(ra, in.filter.?, key, n)))
            {
                u.hist_ok[key] = true;
            };
        },
        .scalar => {},
    }
    if (target == .scalar) for (target.calls()) |call| {
        if (call.where) |w| markFilterSet(u.hist_ok, w, false);
        if (call.arg) |arg| {
            // The functions only the generic fold runs read values, never a histogram of codes.
            if (call.where != null or arg != .col_ref or agg_coded.floatSum(call) or call.func.extended())
                plan_facts.markSet(u.hist_ok, arg, false);
        }
        if (call.arg2) |arg| plan_facts.markSet(u.hist_ok, arg, false);
    };
    if (in.filter) |f| markFilter(u, f);
    for (target.planCalls()) |call| {
        if (call.where) |w| markFilter(u, w);
        if (call.arg2) |arg| arg.collectColumns(u.code);
        if (call.arg) |arg| switch (arg) {
            .col_ref => |c| mark(if (call.func == .count and target == .scalar) u.levels else u.code, c.col_idx),
            // A scalar fold evaluates a computed argument itself, gathering coded columns (`agg_coded.gatherSelected`).
            else => if (target == .scalar) arg.collectColumns(u.code) else plan_facts.markSet(u.value, arg, true),
        };
    }
    switch (target) {
        .grouped => |g| for (g.keys) |k| switch (k) {
            .col_ref => |c| mark(u.code, c.col_idx),
            else => if (agg_coded.entryKeyColumn(k)) |ci| mark(u.code, ci) else plan_facts.markSet(u.value, k, true),
        },
        .scalar => {},
    }
    if (target == .grouped) if (agg_coded.rewriteSource(target.grouped.calls, target.grouped.keys)) |source| {
        if (source.col_idx < n) {
            u.code[source.col_idx] = true;
            u.value[source.col_idx] = false;
        }
    };
    return u;
}

/// Whether `f` reads column `key` and no other, with no join lookup. A filter that reads no column (`WHERE 1 = 2`)
/// does not qualify: the histogram is filtered per entry through the key, and a constant has none to filter by.
fn keyOnlyFilter(ra: std.mem.Allocator, f: filter_ast.Filter, key: usize, n: usize) !bool {
    if (join_lookup.inFilter(f)) return false;
    const set = try ra.alloc(bool, n);
    @memset(set, false);
    markFilterSet(set, f, true);
    for (set, 0..) |read, ci| if (read and ci != key) return false;
    return set[key];
}

fn markFilterSet(set: []bool, f: filter_ast.Filter, v: bool) void {
    filter_ast.markAllColumns(f, set, v);
}

pub fn mark(set: []bool, ci: usize) void {
    if (ci < set.len) set[ci] = true;
}

fn markFilter(u: CodeUses, f: filter_ast.Filter) void {
    switch (f) {
        .and_filter, .or_filter => |c| for (c.children) |child| markFilter(u, child),
        .int32 => |l| mark(u.code, l.col_idx),
        .int64 => |l| mark(u.code, l.col_idx),
        .uint64 => |l| mark(u.code, l.col_idx),
        .float => |l| mark(u.code, l.col_idx),
        .double => |l| mark(u.code, l.col_idx),
        .decimal => |l| mark(u.code, l.col_idx),
        .string => |l| mark(u.code, l.col_idx),
        .boolean => |l| mark(u.value, l.col_idx),
        .null_check => |l| mark(u.levels, l.col_idx),
        .like => |l| mark(u.code, l.col_idx),
        // A coded foreign key is looked up once per dictionary entry (`join.lookup.narrow`).
        .lookup => |l| {
            mark(u.code, l.col_idx);
            for (l.more) |ci| mark(u.code, ci);
            // A residual's columns are read as its own predicates read them; the joins' FKs as their lookups do.
            if (l.residual) |r| {
                markFilter(u, r.filter);
                for (r.joins) |j| {
                    mark(u.code, j.fk_leaf);
                    for (j.fk_more) |ci| mark(u.code, ci);
                }
            }
        },
        .expr => |e| {
            if (plan_facts.singleCompareCol(e)) |ci| mark(u.code, ci) else {
                plan_facts.markSet(u.value, e.left.*, true);
                plan_facts.markSet(u.value, e.right.*, true);
            }
        },
        .expr_like => |m| {
            if (plan_facts.singleColRef(m.expr.*)) |ref| mark(u.code, ref.col_idx) else plan_facts.markSet(u.value, m.expr.*, true);
        },
        .expr_in => |e| {
            if (plan_facts.singleColRef(e.expr.*)) |ref| mark(u.code, ref.col_idx) else plan_facts.markSet(u.value, e.expr.*, true);
        },
        .expr_null_check => |m| {
            if (plan_facts.singleColRef(m.expr.*)) |ref| mark(u.code, ref.col_idx) else plan_facts.markSet(u.value, m.expr.*, true);
        },
    }
}
