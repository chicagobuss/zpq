//! A Parquet row group a tile at a time. Each column has a reader that keeps its place, also inside a page, so a worker
//! holds one page and the dictionary of each column, and the values of one tile, however large the row group is.
//!
//! Where tiles end depends on the file, on the most rows a lease allows and on whether the pages are all here or come
//! one at a time. It never depends on how many workers there are. The rows and their order are always the same. Rows
//! that the file's page index rules out are in no tile.
const std = @import("std");
const C = @import("../contract.zig");
const Cast = @import("cast.zig").Cast;
const Page = @import("feed.zig").Page;
const Feed = @import("feed.zig").Feed;
const Feeds = @import("feed.zig").Feeds;
const parquet = @import("parquet.zig");
const chosen = @import("chosen.zig");
const Chosen = chosen.Chosen;
const judging = @import("cuts.zig");
const split = @import("split.zig");
const writers = @import("../../core/parquet/writer_statistics.zig");
const stats_mod = @import("../../core/parquet/statistics.zig");
const testing = @import("builtin").is_test;
const page_index = @import("pages.zig");
const schema = @import("../../core/schema.zig");
const core_page = @import("../../core/parquet/page.zig");
const covers = @import("../../core/filter/membership.zig").dictionaryCoversChunk;
const likely = @import("../../core/filter/membership.zig").dictionaryLikely;
const counts = @import("counts.zig");
const by_entry = @import("by_entry.zig");
const per_entry = @import("../per_entry.zig");
const passing = @import("../passing.zig").passing;
const Scratch = @import("../../core/scratch.zig").Scratch;
const SliceReader = @import("../../core/consumer/slice_reader.zig").SliceReader;
const RGSrc = @import("../../core/consumer/types.zig").RGSrc;
const SliceScratch = @import("../../core/parquet/page.zig").SliceScratch;
const A = std.mem.Allocator;

/// Every multiple of this many rows ends a tile. Its values then stay in the cache from one step to the next.
const grid = C.Lease.most_rows;
/// A page of plain texts ends one too, if that has at least so many rows, or so many bytes of the page. The texts are
/// then lent from the page, where a tile that goes on into the next page has to copy them.
const least = 4 << 10;
const least_bytes = 256 << 10;
/// A dictionary with no more entries than that is always worth counting by.
const least_entries = 256;
/// Entries are few if they have at least so many rows each: to go over them is little beside the rows then. Grouped
/// counts save a hash-table lookup per row, so a sixth pays; ungrouped totals keep an eighth.
const rows_per_entry = 8;
const group_rows_per_entry = 6;

/// A row group's bytes: all that are wanted, the pages that its index leaves, or the pages as they are read.
pub const From = union(enum) {
    parts: parquet.Parts,
    some: struct { parts: parquet.Parts, chosen: *const Chosen },
    feeds: *Feeds,
};

/// What a reader hands out.
pub const Step = struct {
    next: C.Next,
    /// How many rows the reader goes on by.
    rows: usize,
    /// How many of them ReadPlan.filter keeps, before any of ReadPlan.tests. Of a frame that is all. A tile without
    /// `passed_filter` has none: the filter is still to come, and its step counts.
    matched: usize = 0,
    /// A dictionary rules out the whole row group. Then none of its rows counts as scanned.
    ruled_out: bool = false,
    /// Its dictionary says that no row of the whole row group is wanted, also of those that other segments have.
    none: bool = false,

    /// Worker `id` hands this out, or passes over it. Rows that had to be read again are only counted here, so once.
    pub fn count(step: Step, lent: C.Lent, id: usize) void {
        if (id >= lent.seen.len) return;
        if (step.ruled_out) {
            lent.seen[id].groups_pruned += 1;
            lent.seen[id].dict_pruned += 1;
            return;
        }
        lent.seen[id].scanned += step.rows;
        lent.seen[id].matched += step.matched;
    }
};

pub const Tiles = struct {
    a: A,
    /// The readers' pages and dictionaries. What one row group leaves, the next one uses again.
    pages: SliceScratch,
    /// What lives as long as the readers do: their places, and dictionaries in the lane of their column.
    group: Scratch,
    columns: []Column = &.{},
    /// The row the readers are at. Null when there are none.
    at: ?usize = null,
    /// The lease's row ceiling, a power of two at most `grid`.
    limit: usize,
    /// The most rows in a tile, a power of two. If it is less than `grid`, tiles of a row group that is all here are
    /// divided, and all their ends stay.
    most: usize,
    /// The same, but halved after a tile that can't be read, and doubled again after each one that can.
    rows: usize,
    /// What evaluates the plan's filter, the worker count, and the bytes it may take.
    evaluator: C.Evaluator,
    workers: usize,
    bytes: usize,
    /// Per filter part: what the filter says of a dictionary, and its slot if that part reads no other.
    answers: []by_entry.Answers = &.{},
    filtered: []?usize = &.{},
    /// What to ask with for each of the plan's tests. Without them those are left to their steps.
    lookups: []const C.Lookup = &.{},
    /// Of each test, what it has been good for, and those that are made in this row group.
    worth: []Worth = &.{},
    tests: []const usize = &.{},
    /// The turn of the columns that decide nothing: one for each part of the filter and each test comes before.
    last: usize = 1,
    /// How many segments the arms before this one had.
    before: u64 = 0,
    /// What the cuts say of the dictionaries of `columns`. It goes when those do.
    hits: ?judging.Hits = null,
    /// The tile that was looked for last, undivided.
    cut: struct { from: usize = 0, to: usize = 0 } = .{},
    /// Rows still to come that no cut leaves anything of.
    out: []const page_index.Range = &.{},
    /// Of the columns whose page index says so: where it has the pages begin that nobody has come to yet.
    told: []page_index.Begins = &.{},
    /// The segment whose page index contradicts its pages. It is read as if it had none.
    contradicted: ?usize = null,
    /// How many rows of the last tile the plan's filter kept, before any test.
    matched: usize = 0,
    /// See `Step`.
    none: bool = false,
    /// Whom to tell that a tile has rows that are wanted, before the columns are read that only those need.
    passes: ?struct { ctx: *anyopaque, call: *const fn (ctx: *anyopaque) void } = null,
    /// Whom to tell that the dictionaries leave a row group, before any other page of it is read.
    left: ?struct { ctx: *anyopaque, call: *const fn (ctx: *anyopaque) void } = null,
    /// The rows of the largest row group that couldn't be counted, which was only known late. It is likely the same in
    /// others that aren't larger, so those aren't tried.
    not_counted: usize = 0,
    /// What has been handed out of the row group, whose dictionaries are there then.
    offered: ?C.Values = null,
    /// What the rows before `to` had, if only a part of the row group has been counted. It has one column then.
    counted: ?struct { to: usize, values: C.Plain, times: []u64 } = null,
    /// Reused per-entry buffers and result slot for `countByOffer`.
    count_buf: struct { times: []u64 = &.{}, first: []u32 = &.{}, in_order: []u32 = &.{} } = .{},
    count_col: [1]C.Counted.Counts = undefined,

    pub fn init(
        lease: C.Lease,
        workers: usize,
        evaluator: C.Evaluator,
    ) Tiles {
        const a = lease.allocator;
        const most = lease.rows;
        std.debug.assert(std.math.isPowerOfTwo(most) and most <= grid);
        return .{
            .a = a,
            .pages = .init(a),
            .group = .of(a, lease.bytes, workers),
            .limit = most,
            .most = most,
            .rows = most,
            .evaluator = evaluator,
            .workers = workers,
            .bytes = lease.bytes,
        };
    }

    fn freeAnswers(t: *Tiles) void {
        for (t.answers) |*one| one.deinit();
        t.a.free(t.answers);
        t.answers = &.{};
    }

    pub fn deinit(t: *Tiles) void {
        t.close();
        t.pages.deinit();
        t.group.deinit();
        t.freeAnswers();
        t.a.free(t.worth);
    }

    /// See `Lent`.
    pub fn lend(t: *Tiles, lookups: []const C.Lookup, before: u64) !void {
        std.debug.assert(t.worth.len == 0);
        t.worth = try t.a.alloc(Worth, lookups.len);
        @memset(t.worth, .{});
        t.lookups = lookups;
        t.before = before;
    }

    /// The row group is done with.
    pub fn close(t: *Tiles) void {
        t.drop();
        t.most = t.limit;
        t.rows = t.limit;
    }

    fn drop(t: *Tiles) void {
        for (t.columns) |*col| if (col.reader) |*r| r.deinit();
        t.columns = &.{};
        t.hits = null;
        t.filtered = &.{};
        t.tests = &.{};
        t.at = null;
        t.cut = .{};
        t.out = &.{};
        t.told = &.{};
        t.none = false;
        t.offered = null;
        t.counted = null;
        t.count_buf = .{};
        t.group.clear();
        t.pages.trimAbove(t.group.most);
    }

    /// `close`, and give back what was kept for the next row group.
    pub fn release(t: *Tiles) void {
        t.close();
        t.freeAnswers();
        t.pages.deinit();
        t.pages = .init(t.a);
        t.group.release();
    }

    /// The next tile, which begins with row `from`. If none of its rows is wanted, there is only their number.
    /// `scratch` holds this tile and nothing else. The tile also borrows from the readers until the next call.
    ///
    /// Rows before the one that can't be read still come out, however large the tiles are. What is the matter with
    /// that one is only said once it is asked for. That it can't be read may also mean that the filter fails there. In
    /// rows that the filter rejects, only what the filter itself reads can be damaged. After an error any row can be
    /// asked for again.
    pub fn offer(
        t: *Tiles,
        scratch: *Scratch,
        g: parquet.RowGroup,
        file: From,
        plan: C.ReadPlan,
        from: usize,
        cuts: []const C.Cut,
    ) !Step {
        if (from < g.from or from >= g.to) return error.BadCursor;
        // Each tile is twice as large as the one before it, up to `most`.
        if (from == g.from) if (enough(plan, cuts)) |rows| {
            t.rows = @min(t.rows, std.math.ceilPowerOfTwo(usize, rows) catch t.most);
        };
        while (true) {
            errdefer t.drop();
            if (t.at != from and !try t.open(scratch, g, file, plan, from, cuts)) {
                t.drop();
                counts.add(.ruled_out_by_dictionary);
                return .{ .next = .passed, .rows = g.to - from, .ruled_out = from == g.from, .none = true };
            }
            while (t.out.len > 0 and t.out[0].to <= from) t.out = t.out[1..];
            const wanted = @min(g.to, if (t.out.len > 0) t.out[0].from else g.to);
            if (wanted <= from) {
                const passed = @min(g.to, t.out[0].to) - from;
                for (t.columns) |*col| col.behind += passed;
                if (!try t.indexHolds(g, plan, from + passed)) {
                    t.drop();
                    t.contradicted = g.segment.n;
                    counts.add(.index_contradicted);
                    continue;
                }
                t.at = from + passed;
                counts.add(.ruled_out_by_page);
                return .{ .next = .passed, .rows = passed };
            }
            const some: Known = Known.after(g, cuts, from, wanted) orelse .{ .from = from, .to = wanted };
            if (some.from > from) {
                for (t.columns) |*col| col.behind += some.from - from;
                t.at = some.from;
                return .{ .next = .passed, .rows = some.from - from };
            }
            const n = @min(some.to, try t.end(from), from - from % t.rows + t.rows) - from;
            const out = t.tile(scratch.allocator(), g, plan, from, n, cuts) catch |err| {
                // Some of the readers may have gone on, and others not.
                t.drop();
                scratch.clear();
                // A smaller tile doesn't help with a store that fails.
                if (file == .feeds) if (file.feeds.failure()) |why| return why;
                // A lack of memory ends the attempt, and whoever cancels means all of it.
                if (err == error.OutOfMemory or err == error.Canceled or err == error.IndexDisagrees) return err;
                // What is wrong with rows that can't be wanted is no error. Whoever has read another part of the row
                // group may know that already, and then this one would never have been read. So it can't matter who
                // comes first, or whether there are parts.
                if (try t.takesNone(scratch, g, file, plan, from)) {
                    t.drop();
                    return .{ .next = .passed, .rows = g.to - from, .none = true };
                }
                if (n == 1) return err;
                t.rows = std.math.ceilPowerOfTwoAssert(usize, n) / 2;
                continue;
            };
            // The rows that failed may turn out not to be wanted. What follows them is as good as any.
            t.rows = @min(t.most, 2 * t.rows);
            return .{
                .next = if (out) |one| .{ .offer = .{ .tile = one } } else .passed,
                .rows = n,
                .matched = t.matched,
                .none = t.none,
            };
        }
    }

    fn readerOf(t: *Tiles, plan: C.ReadPlan, id: C.ColumnId) ?*Column {
        for (t.columns, plan.columns) |*col, slot| if (col.reader != null and slot.reads(id)) return col;
        return null;
    }

    /// Whether the pages of the columns that rule out rows begin where the page index says, up to row `to`. The readers
    /// are to pass over these rows, and have yet to do it. What they find on the way says it. Each column is looked at
    /// by itself, up to the last page that it keeps, wherever that is: it may really have rows that the index gives to
    /// another part of the row group, or that another column rules out.
    fn indexHolds(t: *Tiles, g: parquet.RowGroup, plan: C.ReadPlan, to: usize) !bool {
        for (t.told) |*one| {
            const col = t.readerOf(plan, one.column).?;
            const r = &col.reader.?;
            r.enter();
            while (true) {
                const at = to - col.behind;
                var rest = one.rows;
                while (rest.len > 0 and rest[0] < at) rest = rest[1..];
                one.rows = rest;
                if (r.betweenPages() != (rest.len > 0 and rest[0] == at)) return false;
                while (rest.len > 0 and rest[0] == at) rest = rest[1..];
                if (at >= @min(to, one.last)) break;
                // Whoever wants a row after a page that can't be passed over says what is the matter with it.
                const rows = r.passPage(to - at) catch |err| if (err == error.OutOfMemory) return err else break;
                col.behind -= rows orelse 0;
                const next = if (rest.len > 0) rest[0] else g.segment.rows;
                if (rows) |n| if (next < at + n) return false;
                if (rows == null) if (next <= to) return false else break;
            }
        }
        return true;
    }

    /// How many rows of the first tile a LIMIT may want, if all that are read go on. The others would be decoded for
    /// nothing, in every column. Where some are left out nobody knows how many it takes.
    fn enough(plan: C.ReadPlan, cuts: []const C.Cut) ?usize {
        const wanted = plan.wanted orelse return null;
        if (plan.filter != null or cuts.len > 0 or plan.tests.len > 0) return null;
        return @max(64, wanted.rows);
    }

    fn roomFor(t: *Tiles, n: usize) !void {
        if (t.count_buf.times.len == n) return;
        const a = t.group.allocator();
        t.count_buf = .{ .times = try a.alloc(u64, n), .first = try a.alloc(u32, n), .in_order = try a.alloc(u32, n) };
    }

    fn countByOffer(t: *Tiles, scratch: *Scratch, g: parquet.RowGroup, file: parquet.Parts, plan: C.ReadPlan, from: usize, to: usize, cuts: []const C.Cut) error{Canceled}!?Step {
        if (from != g.from or to != g.to or to - from > std.math.maxInt(u32)) return null;
        if (!inDictionaries(g, plan) or !areFew(g, file, plan)) return null;
        var cur, var any_none, var kept_rows: u64, var absent: u64, var absent_first: u32 = .{ from, false, 0, 0, 0 };
        var values: C.Plain, var dict_id: ?u64, var times: ?[]u64 = .{ undefined, null, null };
        var found: usize, var unfound: usize = .{ 0, 0 };
        while (cur < to) {
            scratch.clear();
            const step = t.offer(scratch, g, .{ .parts = file }, plan, cur, cuts) catch |err| {
                if (err == error.Canceled) return error.Canceled;
                t.drop();
                scratch.clear();
                return null;
            };
            // Recoverable errors, index contradictions, or pruning inside `offer` can drop `t.group` and clear `count_buf`.
            if (times != null and t.count_buf.times.len == 0) {
                t.drop();
                scratch.clear();
                return null;
            }
            if (step.next == .passed) {
                if (step.ruled_out) return step;
                any_none = any_none or step.none;
                cur += step.rows;
                continue;
            }
            const give: Step = .{ .next = step.next, .rows = (cur + step.rows) - from, .matched = step.matched, .none = any_none or step.none };
            const one = step.next.offer.tile;
            const col = one.columns[plan.count_key];
            if (col.data != .dictionary) {
                if (times == null) return give;
                break;
            }
            const d = col.data.dictionary;
            const n_dict = per_entry.entries(d);
            if (times == null) {
                const tile_kept = if (one.keep.len == 0) one.len else kept(one.keep, one.len);
                if (tile_kept *| (to - cur) / step.rows < n_dict + n_dict / 2) return give;
                t.roomFor(n_dict) catch return give;
                @memset(t.count_buf.times, 0);
                times, values, dict_id, unfound = .{ t.count_buf.times, d.values, d.id, n_dict };
            } else if (d.id != dict_id or n_dict != times.?.len) break;
            const counts_arr = times.?;
            for (0..(one.len + 63) / 64) |wi| {
                const base = wi * 64;
                const left = one.len - base;
                var kword: u64 = if (one.keep.len > 0) one.keep[wi] else ~@as(u64, 0);
                if (left < 64) kword &= (@as(u64, 1) << @intCast(left)) - 1;
                if (kword == 0) continue;
                kept_rows += @popCount(kword);
                const vword = if (col.valid.len > 0) col.valid[wi] else ~@as(u64, 0);
                const nulls = kword & ~vword;
                if (nulls != 0) {
                    if (absent == 0) absent_first = @intCast(one.first + base + @ctz(nulls));
                    absent += @popCount(nulls);
                }
                var bits = kword & vword;
                if (bits == ~@as(u64, 0) and unfound == 0) {
                    for (d.codes[base..][0..64]) |code| counts_arr[code] += 1;
                    continue;
                }
                while (bits != 0) : (bits &= bits - 1) {
                    const b = @ctz(bits);
                    const code = d.codes[base + b];
                    if (unfound > 0 and counts_arr[code] == 0) {
                        t.count_buf.first[code] = @intCast(one.first + base + b);
                        t.count_buf.in_order[found] = code;
                        found += 1;
                        unfound -= 1;
                    }
                    counts_arr[code] += 1;
                }
            }
            cur += step.rows;
            any_none = any_none or step.none;
        }
        const got_times = times orelse return .{ .next = .passed, .rows = to - from, .matched = 0, .none = any_none };
        t.count_col[0] = .{
            .values = values,
            .times = got_times,
            .absent = absent,
            .first = t.count_buf.first,
            .absent_first = if (absent > 0) absent_first else null,
            .in_order = t.count_buf.in_order[0..found],
        };
        counts.add(.counted_by_entry);
        return .{
            .next = .{ .counted = .{ .rows = kept_rows, .columns = &t.count_col, .passed_filter = if (plan.filter) |f| f.program else null } },
            .rows = cur - from,
            .matched = if (plan.filter != null) @intCast(kept_rows) else 0,
            .none = any_none,
        };
    }

    /// The rows `from` to `to` of a row group, as how often each entry of its dictionaries comes. Whole unfiltered or
    /// unprojected chunks without known NULLs use `countThose`; single-key pure counts otherwise go tile-by-tile via `offer`.
    /// Null falls back to decoding rows from `from`.
    pub fn countRows(t: *Tiles, scratch: *Scratch, g: parquet.RowGroup, file: parquet.Parts, plan: C.ReadPlan, from: usize, to: usize, cuts: []const C.Cut) error{Canceled}!?Step {
        const had_offered = t.offered != null;
        const use_hist = had_offered or (from == 0 and g.from == 0 and to == g.segment.rows and g.to > t.not_counted and
            (plan.counts != .places or (plan.columns.len == 1 and !hasKnownNull(g, plan.columns[0]))));
        if (use_hist) {
            if (from == 0) {
                if (!had_offered and !try t.mayCount(scratch, g, file, plan)) return null;
                // For a part, too, all of the entries are gone over. Rows take less then, but not among NULLs, where each has
                // to find its value first.
                if (to < g.to and t.offered.?.len > to / rows_per_entry and !hasNull(&t.columns[0], g, plan.columns[0])) return null;
            } else if (t.counted == null or t.counted.?.to != from) return null;
            const prev_not_counted = t.not_counted;
            const last = core_page.last_value;
            const counted = t.countThose(scratch, g, file, plan, from, to) catch |err| none: {
                if (err == error.Canceled) return error.Canceled;
                break :none null;
            };
            if (counted) |some| {
                counts.add(.counted_by_entry);
                return .{ .next = .{ .counted = some }, .rows = to - from, .matched = if (some.passed_filter == null) 0 else @intCast(some.rows) };
            }
            core_page.last_value = last;
            t.drop();
            scratch.clear();
            if (plan.counts != .places or had_offered or t.not_counted == prev_not_counted) return null;
        }
        if (plan.counts != .places) return null;
        return t.countByOffer(scratch, g, file, plan, from, to, cuts);
    }

    /// What the rows of this row group can have, for a plan that asks `which` there are. Null if a column isn't all in a
    /// dictionary, or if that is too much.
    pub fn valuesOf(
        t: *Tiles,
        scratch: *Scratch,
        g: parquet.RowGroup,
        file: parquet.Parts,
        plan: C.ReadPlan,
    ) error{Canceled}!?C.Values {
        if (!try t.mayCount(scratch, g, file, plan)) return null;
        const last = core_page.last_value;
        const values = t.takeValues(scratch, g, file, plan) catch |err| none: {
            if (err == error.Canceled) return error.Canceled;
            break :none null;
        };
        if (values == null) {
            core_page.last_value = last;
            t.drop();
            scratch.clear();
        }
        t.offered = values;
        // The rows go on with what is open.
        if (values != null) t.at = g.from;
        return values;
    }

    /// All that a row can have in one column with all that it can have in the others, NULL among them.
    fn takeValues(t: *Tiles, scratch: *Scratch, g: parquet.RowGroup, file: parquet.Parts, plan: C.ReadPlan) !?C.Values {
        if (!try t.takeDictionaries(scratch, g, file, plan)) return null;
        const a = t.group.allocator();
        const own = try a.alloc(C.Plain, t.columns.len);
        const each = try a.alloc(usize, t.columns.len);
        var all: usize = 1;
        for (t.columns, plan.columns, own, each) |*col, slot, *values, *n| switch (col.reader.?.raw.*) {
            inline else => |*r| {
                values.* = try col.cast.entries(a, r.dictionary.?) orelse return null;
                n.* = r.dictionary.?.len;
                if (plan.which == .all and r.levels.max_def > 0) {
                    if (hasNull(col, g, slot)) n.* += 1 else col.without_null = true;
                }
                all *|= n.*;
            },
        };
        // To look up a pair costs more than to go on by the codes of a few rows.
        if (all == 0 or own.len > 1 and all > g.to / 8) return null;
        const columns = try a.alloc(C.Column, own.len);
        var alike: usize = 1; // so many in a row have the same in this column
        for (columns, own, each) |*column, values, n| {
            defer alike *= n;
            const entries = switch (values) {
                inline else => |list| list.len,
            };
            if (own.len == 1 and n == entries) {
                column.* = .{ .data = switch (values) {
                    inline else => |list, lane| @unionInit(@FieldType(C.Column, "data"), @tagName(lane), list),
                } };
                continue;
            }
            const codes = try a.alloc(u32, all);
            const valid = try a.alloc(u64, (all + 63) / 64);
            @memset(valid, 0);
            for (codes, 0..) |*code, i| {
                code.* = @intCast(i / alike % n);
                if (code.* < entries) valid[i / 64] |= @as(u64, 1) << @truncate(i);
            }
            column.* = .{ .valid = valid, .data = try per_entry.valuesOf(a, values, codes, valid) };
        }
        return .{ .len = all, .columns = columns };
    }

    /// Whether NULL is nowhere in the `left` rows where it wasn't among the `Values`: the levels of the pages say so too.
    /// If not, nothing is left of what has been read, and the rows say what is the matter, if anything is.
    pub fn hasNoNull(t: *Tiles, scratch: *Scratch, left: usize) error{Canceled}!bool {
        const none = for (t.columns) |*col| {
            if (!col.without_null) continue;
            const own = switch (col.reader.?.raw.*) {
                inline else => |*r| r.hasNoNull(left),
            };
            if (!(own catch |err| if (err == error.Canceled) return error.Canceled else false)) break false;
        } else true;
        if (!none) {
            t.drop();
            scratch.clear();
        }
        return none;
    }

    fn mayCount(
        t: *Tiles,
        scratch: *Scratch,
        g: parquet.RowGroup,
        file: parquet.Parts,
        plan: C.ReadPlan,
    ) error{Canceled}!bool {
        if (g.to <= t.not_counted or g.from != 0 or !inDictionaries(g, plan) or !areFew(g, file, plan)) return false;
        if (plan.counts == .rows and !isInRuns(g, file, plan)) return false;
        // The rows say this in no time, and in their own way.
        return plan.filter == null or !try t.noneIsWanted(scratch, g, .{ .parts = file }, plan);
    }

    /// Whether the footer says that all that the plan wants of this row group may be in dictionaries.
    pub fn inDictionaries(g: parquet.RowGroup, plan: C.ReadPlan) bool {
        if (plan.columns.len == 0) return false;
        const cols = if (plan.counts == .places) plan.columns[plan.count_key .. plan.count_key + 1] else plan.columns;
        return for (cols) |slot| {
            const own = slot.physical() orelse break false;
            if (own.wants != .value) break false;
            // The file may not have the column.
            if (own.id.index() >= g.rg.columns.items.len) break false;
            const cm = &(g.rg.columns.items[own.id.index()].meta_data orelse break false);
            if ((g.meta.storedLevels(cm.leaf) orelse break false).max_rep > 0) break false;
            if (!likely(cm)) break false;
        } else true;
    }

    fn hasKnownNull(g: parquet.RowGroup, slot: C.ReadSlot) bool {
        const st = stats_mod.chunkStats(g.rg, slot.column.id.index(), g.meta, .corroborated);
        return (st.null_count orelse 0) > 0;
    }

    /// Whether a column may have a NULL in this row group, by its footer.
    fn hasNull(col: *const Column, g: parquet.RowGroup, slot: C.ReadSlot) bool {
        const never = switch (col.reader.?.raw.*) {
            inline else => |*r| r.levels.max_def == 0,
        };
        const st = stats_mod.chunkStats(g.rg, slot.column.id.index(), g.meta, .corroborated);
        return !never and (st.null_count == null or st.null_count.? != 0);
    }

    /// Whether the dictionaries have few enough entries to count by, as the headers of their pages say. So one that has
    /// more is only decompressed once, for the rows.
    fn areFew(g: parquet.RowGroup, file: parquet.Parts, plan: C.ReadPlan) bool {
        // To look up so many takes more than the rows do, unless that may save the rows of later row groups too.
        const rows = g.to - g.from;
        const per: usize = if (plan.which != .none) 2 else if (plan.counts == .places) group_rows_per_entry else rows_per_entry;
        const most = @max(least_entries, rows / per);
        const start: usize = if (plan.counts == .places) plan.count_key else 0;
        const stop: usize = if (plan.counts == .places) start + 1 else plan.columns.len;
        return for (start..stop) |i| {
            const span = (g.chunk(plan, i, std.math.maxInt(usize)) catch break false) orelse continue;
            const first = Page.read(file.get(span) catch break false) catch break false;
            if (!first.dictionary or first.entries > most) break false;
        } else true;
    }

    /// Whether the only column has most of its codes in runs of one value, by what its pages take. A run is counted at
    /// once, but to compare codes with the filter takes half as long as to count each. What the footer says here can
    /// only cost time. With a NULL the rows are read in any case.
    pub fn isInRuns(g: parquet.RowGroup, file: parquet.Parts, plan: C.ReadPlan) bool {
        const cm = &g.rg.columns.items[plan.columns[0].column.id.index()].meta_data.?;
        const bytes = std.math.cast(usize, cm.total_uncompressed_size) orelse return false;
        const values = std.math.cast(usize, cm.num_values) orelse return false;
        const span = (g.chunk(plan, 0, std.math.maxInt(usize)) catch return false) orelse return false;
        const first = Page.read(file.get(span) catch return false) catch return false;
        if (!first.dictionary or bytes <= first.unpacked) return false;
        const width = std.math.log2_int_ceil(usize, @max(first.entries, 2));
        return (bytes - first.unpacked) *| 16 <= values *| width and !hasKnownNull(g, plan.columns[0]);
    }

    fn noneIsWanted(t: *Tiles, scratch: *Scratch, g: parquet.RowGroup, file: From, plan: C.ReadPlan) error{Canceled}!bool {
        return t.takesNone(scratch, g, file, plan, 0) catch |err| if (err == error.Canceled) error.Canceled else false;
    }

    /// Open the columns and take their dictionaries. False if one of them can't be counted by its own.
    fn takeDictionaries(t: *Tiles, scratch: *Scratch, g: parquet.RowGroup, file: parquet.Parts, plan: C.ReadPlan) !bool {
        if (!try t.open(scratch, g, .{ .parts = file }, plan, 0, plan.cuts)) return false;
        // The rows leave out the pages that the page index rules out, also if it says something false. A count has all pages.
        if (t.out.len > 0) return false;
        // All of them are asked first, since the pages of one are for nothing if another can't be counted.
        for (t.columns, plan.columns) |*col, slot| {
            if (col.null_type) return false;
            const r = if (col.reader) |*r| r else return false;
            r.enter();
            const sure = covers(&g.rg.columns.items[slot.column.id.index()].meta_data.?);
            // The cuts may have asked it already.
            const loaded = switch (r.raw.*) {
                inline else => |*own| own.dictionary != null,
            };
            const taken = if (sure) loaded or try r.takeDictionary() else try r.takeDictionaryOfEveryPage();
            if (!taken) return false;
            if (!loaded) counts.add(.dictionary_first);
        }
        return true;
    }

    fn countThose(
        t: *Tiles,
        scratch: *Scratch,
        g: parquet.RowGroup,
        file: parquet.Parts,
        plan: C.ReadPlan,
        from: usize,
        to: usize,
    ) !?C.Counted {
        const before = if (from > 0) t.counted else null;
        const all = to - from == g.to;
        if (before == null and t.offered == null and !try t.takeDictionaries(scratch, g, file, plan)) return null;
        const a = t.group.allocator();
        const columns = try a.alloc(C.Counted.Counts, t.columns.len);
        const places = plan.counts == .places;
        var times: []u64 = &.{};
        for (columns, t.columns) |*its, *col| {
            const r = &col.reader.?;
            r.enter();
            switch (r.raw.*) {
                inline else => |*own| {
                    if (@TypeOf(own.*).Value == C.Text) r.armBytePage(own);
                    const found = try own.readAllHistogram(to - from, places, if (all) null else .{
                        .left = g.to - from,
                        .before = if (before) |b| b.times else &.{},
                    }) orelse {
                        if (places) t.not_counted = @max(t.not_counted, g.to);
                        return null;
                    };
                    if (found != .hist) return null;
                    times = found.hist.hist;
                    its.* = .{
                        .values = if (before) |b| b.values else try col.cast.entries(a, found.hist.dict) orelse return null,
                        .times = times,
                        .absent = to - from - found.hist.num_present,
                        .first = if (places) found.hist.first orelse return null else &.{},
                        .in_order = found.hist.in_order,
                    };
                },
            }
        }
        if (!all) t.counted = .{ .to = to, .values = columns[0].values, .times = times };
        const filter = plan.filter orelse return .{ .rows = to - from, .columns = columns };
        // The statistics say that every row passes, and the rows aren't asked either.
        if (g.passed) |id| return .{ .rows = to - from, .columns = columns, .passed_filter = id };
        // A NULL has no entry that the filter could be asked about.
        if (columns.len != 1 or columns[0].absent > 0) {
            // The footer didn't say so. The next row groups are likely the same.
            if (plan.counts == .rows) t.not_counted = @max(t.not_counted, g.to);
            return null;
        }
        const own = &columns[0];
        const some = C.Lease.most_rows;
        const codes = try a.alloc(u32, some);
        const keep = try a.alloc(u64, some / 64);
        var kept_rows: u64 = 0;
        var next: usize = 0;
        while (next < times.len) {
            // One that no row has could make it fail.
            var n: usize = 0;
            while (next < times.len and n < some) : (next += 1) {
                codes[n] = @intCast(next);
                n += @intFromBool(times[next] > 0);
            }
            if (n == 0) break;
            scratch.clear();
            const brief = scratch.allocator();
            const column: C.Column = .{ .data = try per_entry.valuesOf(brief, own.values, codes[0..n], &.{}) };
            const asked: C.Tile = .{ .columns = &.{column}, .len = n, .segment = g.segment.n };
            const room: C.Lease = .{ .allocator = brief, .bytes = t.bytes };
            _ = try passing(keep[0 .. (n + 63) / 64], try t.evaluator.eval(filter.program, asked, room), asked);
            for (codes[0..n], 0..) |code, i| if (C.isSet(keep, i)) {
                kept_rows += times[code];
            } else {
                times[code] = 0;
            };
        }
        if (kept_rows == 0 and all) return null;
        return .{ .rows = kept_rows, .columns = columns, .passed_filter = filter.program };
    }

    /// Whether the filter takes nothing that the dictionary of its first single-column part has, and that is all there is.
    fn takesNone(t: *Tiles, scratch: *Scratch, g: parquet.RowGroup, file: From, plan: C.ReadPlan, from: usize) !bool {
        if (g.passed != null) return false;
        if (plan.filter) |filter| if (filter.by_rows) return false;
        const prog, const i = firstFilterPart(plan) orelse return false;
        const slot = plan.columns[i];
        if (!covers(&(g.rg.columns.items[slot.column.id.index()].meta_data orelse return false))) return false;
        defer scratch.clear();
        errdefer t.drop();
        // If the error counts, it is about the place where it was, and not about the dictionary.
        const site = parquet.failedAt();
        const none = t.noEntryPasses(scratch.allocator(), g, file, plan, from, prog, i) catch |err| switch (err) {
            error.OutOfMemory, error.Canceled => return err,
            else => false,
        };
        if (!none) parquet.setFailedAt(site);
        return none;
    }

    fn noEntryPasses(t: *Tiles, a: A, g: parquet.RowGroup, file: From, plan: C.ReadPlan, from: usize, prog: C.ProgramId, i: usize) !bool {
        defer t.drop();
        try t.begin(g, file, plan, from);
        if (t.answers.len == 0) return false;
        const col = &t.columns[i];
        if (col.wants != .value or col.null_type) return false;
        const r = if (col.reader) |*r| r else return false;
        r.enter();
        if (!try r.takeDictionary()) return false;
        counts.add(.dictionary_first);
        const entries = switch (r.raw.*) {
            inline else => |*own| try col.cast.of(a, own.dictionary.?, &.{}),
        };
        const room: C.Lease = .{ .allocator = a, .bytes = t.bytes };
        return t.answers[0].noneOf(t.evaluator, prog, room, entries, plan.columns.len, i);
    }

    /// Where the tile that has row `from` ends.
    fn end(t: *Tiles, from: usize) !usize {
        while (t.cut.to <= from) {
            const start = t.cut.to;
            var to = start - start % grid + grid;
            for (t.columns) |*col| if (col.text) |*pages| {
                to = @min(to, pages.after(start, to) orelse continue);
            };
            t.cut = .{ .from = start, .to = to };
        }
        var to = t.cut.to;
        // Of a feed only the page that is due is looked at. A tile that must be small ends with every page of texts,
        // so that no copies of one are held beside the next.
        for (t.columns) |*col| if (col.feed) |feed| {
            // The feed lets go of the pages before that one, so the reader has to be past them.
            try col.passPages();
            if (feed.err) |err| return err;
            if (feed.repeated) continue;
            const last = try feed.begin(from) orelse continue;
            if (col.texts and (t.most < grid or isEnough(last.page, last.end - from))) to = @min(to, last.end);
        };
        return to;
    }

    pub const Filtered = struct {
        ruled_out: bool = false,
        matched: usize = 0,
        out: []const page_index.Range = &.{},
    };

    /// Evaluate deciding turns over already-fetched deciding bytes, returning excluded rows.
    /// Returns `null` on a decode/filter error so the caller falls back to a full row-group read.
    pub fn filterRows(
        t: *Tiles,
        a: A,
        scratch: *Scratch,
        g: parquet.RowGroup,
        parts: parquet.Parts,
        plan: C.ReadPlan,
        cuts: []const C.Cut,
    ) !?Filtered {
        defer t.drop();
        t.begin(g, .{ .parts = parts }, plan, 0) catch |err|
            return if (err == error.OutOfMemory or err == error.Canceled) err else null;
        t.hits = try .init(t.group.allocator(), cuts.len);
        for (t.columns, plan.columns) |*col, slot| if (col.turn < t.last) {
            const skip = ruledOut(scratch, col, slot.column.id, g, cuts, plan.pruning) catch |err|
                return if (err == error.OutOfMemory or err == error.Canceled) err else null;
            if (skip) return .{ .ruled_out = true };
        };
        var out: std.ArrayList(page_index.Range) = .empty;
        var matched: usize = 0;
        var gap: usize = 0;
        var from: usize = 0;
        while (from < g.to) {
            scratch.clear();
            const n = @min(g.to - from, t.most);
            const decided = t.evalDeciding(scratch.allocator(), g, plan, from, n, cuts, false) catch |err|
                return if (err == error.OutOfMemory or err == error.Canceled) err else null;
            if (decided.any) {
                if (decided.tile.keep.len == 0) {
                    if (from > gap) try out.append(a, .{ .from = gap, .to = from });
                    gap = from + n;
                    matched += n;
                } else for (decided.tile.keep[0 .. (n + 63) / 64], 0..) |raw, wi| {
                    const base = from + wi * 64;
                    const len = @min(64, n - wi * 64);
                    const mask = if (len < 64) (@as(u64, 1) << @intCast(len)) - 1 else ~@as(u64, 0);
                    var w = raw & mask;
                    if (w == 0) continue;
                    matched += @popCount(w);
                    if (w == mask) {
                        if (base > gap) try out.append(a, .{ .from = gap, .to = base });
                        gap = base + len;
                        continue;
                    }
                    while (w != 0) : (w &= w - 1) {
                        const r = base + @ctz(w);
                        if (r > gap) try out.append(a, .{ .from = gap, .to = r });
                        gap = r + 1;
                    }
                }
            }
            if (decided.stop) break;
            from += n;
        }
        if (g.to > gap) try out.append(a, .{ .from = gap, .to = g.to });
        return .{ .matched = matched, .out = out.items };
    }

    const Decided = struct { cols: []C.Column, tile: C.Tile, any: bool, turn: usize, stop: bool = false };

    fn evalDeciding(
        t: *Tiles,
        a: A,
        g: parquet.RowGroup,
        plan: C.ReadPlan,
        from: usize,
        n: usize,
        cuts: []const C.Cut,
        record_worth: bool,
    ) !Decided {
        const cols = try a.alloc(C.Column, plan.columns.len);
        @memset(cols, .{ .data = .omitted });
        const chunk = t.group.allocator();
        try t.fill(cols, 0, a, chunk, g.segment.n, from, n, &.{});
        const first_row = if (g.segment.first) |first| first + @as(i64, @intCast(from)) else null;
        var out: C.Tile = .{
            .columns = cols,
            .len = n,
            .segment = g.segment.n,
            .first = from - g.from,
            .keep = try judging.lanesKept(a, plan, cols, n, cuts, first_row, t.hits),
            .passed_filter = g.passed,
        };
        var any = out.keep.len == 0 or std.mem.indexOfNone(u64, out.keep, &.{0}) != null;
        var turn: usize = 1;
        var stop = false;
        if (any and out.passed_filter == null) if (plan.filter) |filter| {
            const room: C.Lease = .{ .allocator = a, .bytes = t.bytes };
            const n_parts = if (filter.parts.len > 0) filter.parts.len else 1;
            const words = (n + 63) / 64;
            // Ping-pong so `keep` never aliases `out.keep` while a part reads `tile.keep`.
            const bufs = [2][]u64{
                try a.alloc(u64, words),
                if (n_parts > 1) try a.alloc(u64, words) else &.{},
            };
            var cur: usize = 0;
            for (0..n_parts) |p| {
                if (p > 0) {
                    try t.fill(cols, turn, a, chunk, g.segment.n, from, n, out.keep);
                    turn += 1;
                }
                const prog = if (filter.parts.len > 0) filter.parts[p].program else filter.program;
                const keep = bufs[cur];
                const coded = if (t.filtered[p]) |i| if (cols[i].data == .dictionary) i else null else null;
                const known = if (coded) |i| try t.answers[p].rows(t.evaluator, prog, room, out, i, keep) else null;
                any = known orelse try passing(keep, try t.evaluator.eval(prog, out, room), out);
                out.keep = keep;
                cur ^= 1;
                if (!any) {
                    if (p == 0 and !filter.by_rows) if (coded) |i| if (known != null and from + n < g.segment.rows and
                        covers(&g.rg.columns.items[plan.columns[i].column.id.index()].meta_data.?) and
                        try t.answers[0].none(t.evaluator, prog, room, out, i))
                    {
                        stop = true;
                        if (record_worth) {
                            const rest = try chunk.alloc(page_index.Range, 1);
                            rest[0] = .{ .from = from + n, .to = g.segment.rows };
                            t.out = rest;
                            t.told = &.{};
                            t.none = true;
                            counts.add(.ruled_out_by_filter);
                        }
                    };
                    break;
                }
            }
            if (any) for (t.filtered) |slot_opt| {
                const i = slot_opt orelse continue;
                if (cols[i].data != .dictionary) continue;
                // Whoever wants its values gets them as they would have come without the filter.
                const mine = plan.mode != .codes and !(plan.counts == .places and i == plan.count_key) and
                    !t.columns[i].texts and !t.isAsked(plan, plan.columns[i].column.id) and
                    !judging.forFilterOnly(plan, plan.columns[i].column.id);
                if (mine) {
                    const some = try a.dupe(u64, out.keep);
                    if (cols[i].valid.len > 0) for (some, cols[i].valid[0..some.len]) |*word, valid| {
                        word.* &= valid;
                    };
                    const own = cols[i].data.dictionary;
                    cols[i].data = try per_entry.valuesOf(a, own.values, own.codes[0..n], some);
                }
            };
            out.passed_filter = filter.program;
        };
        if (record_worth) t.matched = if (out.passed_filter == null) 0 else kept(out.keep, n);
        for (t.tests) |i| {
            if (!any) break;
            const one, const lookup = .{ plan.tests[i], t.lookups[i] };
            try t.fill(cols, turn, a, chunk, g.segment.n, from, n, &.{});
            turn += 1;
            const keys = try a.alloc(C.Column, one.columns.len);
            for (keys, one.columns) |*key, id| key.* = for (plan.columns, cols) |slot, col| {
                if (slot.isValueOf(id)) break col;
            } else return error.BadColumn;
            const keep = try a.alloc(u64, (n + 63) / 64);
            if (out.keep.len > 0) @memcpy(keep, out.keep) else {
                @memset(keep, ~@as(u64, 0));
                if (n % 64 > 0) keep[keep.len - 1] = (@as(u64, 1) << @intCast(n % 64)) - 1;
            }
            const before = ones(keep);
            try lookup.ask(lookup.ctx, keys, n, t.before + g.segment.n, keep);
            counts.add(.keys_asked);
            const left = ones(keep);
            if (record_worth) t.worth[i].count(before, left);
            any = left > 0;
            out.keep = keep;
        }
        return .{ .cols = cols, .tile = out, .any = any, .turn = turn, .stop = stop };
    }

    /// The `n` rows from `from` on. Null if none of them is wanted: then only the columns that decide it were decoded.
    fn tile(
        t: *Tiles,
        a: A,
        g: parquet.RowGroup,
        plan: C.ReadPlan,
        from: usize,
        n: usize,
        cuts: []const C.Cut,
    ) !?C.Tile {
        const chunk = t.group.allocator();
        const decided = try t.evalDeciding(a, g, plan, from, n, cuts, true);
        const cols = decided.cols;
        var out = decided.tile;
        const any = decided.any;
        const turn = decided.turn;
        if (any and t.tests.len > 0) {
            const asked = try a.alloc(C.StepId, t.tests.len);
            for (asked, t.tests) |*step, i| step.* = plan.tests[i].step;
            out.asked = asked;
        }
        if (any) {
            if (t.passes) |one| one.call(one.ctx);
            const some = Stretch.of(out.keep, n);
            if (some.from > 0 or some.to < n) {
                for (cols, t.columns) |*to, *col| if (col.turn < turn) {
                    to.* = some.in(to.*);
                } else {
                    col.behind += some.from;
                };
                out.keep = out.keep[some.from / 64 ..][0 .. (some.to - some.from + 63) / 64];
                out.first += some.from;
                out.len = some.to - some.from;
                counts.add(.stretches);
            }
            try t.fill(cols, turn, a, chunk, g.segment.n, from + some.from, out.len, out.keep);
            for (t.columns) |*col| if (col.turn >= turn) {
                col.behind += n - some.to;
            };
        } else for (t.columns) |*col| if (col.turn >= turn) {
            col.behind += n;
        };
        t.at = from + n;
        return if (any) out else null;
    }

    /// For the tests: tiles are cut as if nobody knew the rows before.
    pub threadlocal var unknown: if (testing) bool else void = if (testing) false else {};

    /// The next rows that are wanted, where which ones these are is known before anything is read. A tile ends where the
    /// next one is far away: with some winners in each tile, all of its columns would be unpacked for a few rows.
    const Known = struct {
        from: usize,
        to: usize,

        /// So many rows cost about as much as another tile.
        const far = 256;

        /// Null if nobody knows, and nothing but `to` if none is left before that.
        fn after(g: parquet.RowGroup, cuts: []const C.Cut, from: usize, to: usize) ?Known {
            if (testing and unknown) return null;
            const first = g.segment.first orelse return null;
            const all = for (cuts) |cut| {
                if (cut == .positions) break cut.positions;
            } else return null;
            const rows = judging.theirs(all, first + @as(i64, @intCast(from)), to - from);
            if (rows.len == 0) return .{ .from = to, .to = to };
            var last = rows[0];
            for (rows[1..]) |row| {
                if (row - last > far) break;
                last = row;
            }
            const start: usize = @intCast(rows[0] - first);
            const stop: usize = @intCast(last - first);
            // Whole words of rows, since the codes of a page lie in groups.
            return .{ .from = @max(from, start - start % 64), .to = @min(to, stop - stop % 64 + 64) };
        }
    };

    /// The rows of a tile from the first that is wanted to the last. Where that is few of them, a tile has no others,
    /// and the columns that are read last pass over these.
    const Stretch = struct {
        from: usize,
        to: usize,

        /// It begins with a word of `keep`, and ends with one or with the tile.
        fn of(keep: []const u64, n: usize) Stretch {
            const all: Stretch = .{ .from = 0, .to = n };
            if (keep.len == 0) return all;
            const words = keep[0 .. (n + 63) / 64];
            const first = std.mem.indexOfNone(u64, words, &.{0}) orelse return all;
            const last = std.mem.lastIndexOfNone(u64, words, &.{0}).?;
            const some: Stretch = .{ .from = first * 64, .to = @min(n, (last + 1) * 64) };
            // To go on inside a page twice isn't worth it for a few rows less.
            return if (some.to - some.from <= n / 2) some else all;
        }

        /// These rows of a column that has been read.
        fn in(s: Stretch, column: C.Column) C.Column {
            return .{
                .valid = if (column.valid.len == 0) &.{} else column.valid[s.from / 64 ..][0 .. (s.to - s.from + 63) / 64],
                .data = switch (column.data) {
                    .omitted => .omitted,
                    .dictionary => |d| .{ .dictionary = .{
                        .values = d.values,
                        .codes = d.codes[s.from..s.to],
                        .id = d.id,
                        .whole = d.whole,
                    } },
                    inline else => |values, lane| @unionInit(
                        @FieldType(C.Column, "data"),
                        @tagName(lane),
                        values[s.from..s.to],
                    ),
                },
            };
        }
    };

    /// The columns whose turn it is.
    fn fill(
        t: *Tiles,
        cols: []C.Column,
        turn: usize,
        a: A,
        chunk: A,
        segment: usize,
        from: usize,
        n: usize,
        keep: []const u64,
    ) !void {
        // With a wanted row in every word, flat columns skip little; lists still skip unwanted rows.
        const sparse = if (std.mem.indexOfScalar(u64, keep, 0) != null) keep else &.{};
        for (cols, t.columns) |*to, *col| if (col.turn == turn and col.leader == null) {
            const want = if (col.reader) |*r| if (r.list != null) keep else sparse else sparse;
            to.* = if (col.first) |first|
                try positions(a, first + @as(i64, @intCast(from)), n)
            else
                try col.next(a, chunk, segment, n, want);
        };
        for (cols, t.columns) |*to, *col| if (col.turn == turn) if (col.leader) |leader| {
            to.* = .{
                .valid = try parquet.validity(a, t.columns[leader].levels, col.level, n),
                .data = .{ .boolean = parquet.trues(n) },
            };
        };
    }

    /// Ready to read from row `from` on. False if the dictionaries say that no row of the row group is wanted. Then the
    /// columns that don't decide it haven't been opened.
    fn open(
        t: *Tiles,
        scratch: *Scratch,
        g: parquet.RowGroup,
        file: From,
        plan: C.ReadPlan,
        from: usize,
        cuts: []const C.Cut,
    ) !bool {
        try t.begin(g, file, plan, from);
        t.hits = try .init(t.group.allocator(), cuts.len);
        if (from == g.from) for (t.columns, plan.columns) |*col, slot| {
            if (col.turn < t.last and try ruledOut(scratch, col, slot.column.id, g, cuts, plan.pruning)) return false;
        };
        if (t.left) |left| left.call(left.ctx);
        if (plan.pruning == .full and file == .parts and g.passed == null and t.contradicted != g.segment.n) {
            defer scratch.clear();
            t.out = try page_index.ruledOut(t.group.allocator(), scratch.allocator(), g, file.parts, cuts, &t.told);
        }
        if (file == .some) t.out = file.some.chosen.out;
        try t.openThose(false, g, file, plan, from);
        // What rules out rows has to be compared with its own pages. Whoever isn't read has none here.
        for (t.told) |one| if (t.readerOf(plan, one.column) == null) {
            t.out = &.{};
            t.told = &.{};
            break;
        };
        return true;
    }

    /// Open the readers of the columns that decide which rows are wanted.
    fn begin(t: *Tiles, g: parquet.RowGroup, file: From, plan: C.ReadPlan, from: usize) !void {
        t.drop();
        t.most = @min(t.most, split.gridFor(split.readsList(plan, g.meta), g.segment.rows, split.work(g, plan)));
        t.rows = @min(t.rows, t.most);
        const a = t.group.allocator();
        t.pages.rewind();
        try t.pages.reserve(plan.columns.len);
        const columns = try a.alloc(Column, plan.columns.len);
        @memset(columns, .{});
        t.columns = columns;
        var tests: std.ArrayList(usize) = try .initCapacity(a, t.worth.len);
        for (t.worth, 0..) |*one, i| if (one.another()) tests.appendAssumeCapacity(i);
        t.tests = tests.items;
        t.last = 1 + t.tests.len;
        if (g.passed == null) if (plan.filter) |filter| {
            const n_parts = if (filter.parts.len > 0) filter.parts.len else 1;
            t.last = n_parts + t.tests.len;
            const filtered = try a.alloc(?usize, n_parts);
            @memset(filtered, null);
            var possible_coded: usize = 0;
            for (0..n_parts) |p| {
                const slot_opt = if (filter.parts.len > 0) partSlot(plan, filter.parts[p]) else onlySlot(plan);
                const i = slot_opt orelse continue;
                possible_coded += 1;
                const cm = &(g.rg.columns.items[plan.columns[i].column.id.index()].meta_data orelse return error.BadMetadata);
                if (!almostAsManyEntries(cm)) filtered[p] = i;
            }
            t.filtered = filtered;
            if (possible_coded > 0 and t.answers.len != n_parts) {
                t.freeAnswers();
                const answers = try t.a.alloc(by_entry.Answers, n_parts);
                for (answers) |*one| one.* = .init(t.a, t.bytes, t.workers * possible_coded);
                t.answers = answers;
            }
        };
        for (columns, plan.columns) |*col, slot| {
            const own = slot.physical() orelse {
                col.first = g.segment.first orelse return error.UnsupportedColumn;
                col.turn = t.last;
                continue;
            };
            col.wants = own.wants;
            col.turn = t.turnOf(plan, own.id, g.passed != null);
        }
        try t.openThose(true, g, file, plan, from);
    }

    /// 0 for a column that a cut or the filter's first part needs, then one more for each other part and each test, and
    /// the last for all others.
    fn turnOf(t: *const Tiles, plan: C.ReadPlan, id: C.ColumnId, passed: bool) usize {
        if (judging.decides(plan, id, true)) return 0;
        if (judging.decides(plan, id, passed)) {
            for (plan.filter.?.parts, 0..) |part, turn| {
                // A part that reads several columns doesn't say which.
                const i = partSlot(plan, part) orelse return turn;
                if (plan.columns[i].reads(id)) return turn;
            }
            return 0;
        }
        for (t.tests, t.last - t.tests.len..) |i, turn| {
            if (std.mem.indexOfScalar(C.ColumnId, plan.tests[i].columns, id) != null) return turn;
        }
        return t.last;
    }

    /// Whether a test that is made in this row group asks with the column, or a join does later.
    fn isAsked(t: *const Tiles, plan: C.ReadPlan, id: C.ColumnId) bool {
        if (std.mem.indexOfScalar(C.ColumnId, plan.looked_up, id) != null) return true;
        for (t.tests) |i| if (std.mem.indexOfScalar(C.ColumnId, plan.tests[i].columns, id) != null) return true;
        return false;
    }

    fn partSlot(plan: C.ReadPlan, part: C.ReadPlan.FilterPart) ?usize {
        const i = part.only orelse return null;
        if (i >= plan.columns.len) return null;
        const own = plan.columns[i].physical() orelse return null;
        return if (own.wants == .value) i else null;
    }

    fn firstFilterPart(plan: C.ReadPlan) ?struct { C.ProgramId, usize } {
        const filter = plan.filter orelse return null;
        if (filter.parts.len > 0) {
            const i = partSlot(plan, filter.parts[0]) orelse return null;
            return .{ filter.parts[0].program, i };
        }
        return .{ filter.program, onlySlot(plan) orelse return null };
    }

    /// The slot with the value of the one column that the filter reads, if it reads nothing else of that column either.
    fn onlySlot(plan: C.ReadPlan) ?usize {
        const filter = plan.filter orelse return null;
        if (filter.reads.len != 1) return null;
        var one: ?usize = null;
        for (plan.columns, 0..) |slot, i| if (slot.reads(filter.reads[0])) {
            if (one != null or slot.column.wants != .value) return null;
            one = i;
        };
        return one;
    }

    /// Whether a dictionary has so many numbers that asking a filter for each, and then finding the answer for each row,
    /// is more work than asking it for the rows. By the footer, which has the size of the dictionary's page only as it
    /// is compressed. So there can be more entries than this sees.
    fn almostAsManyEntries(cm: *const schema.ColumnMetaData) bool {
        const width: i64 = switch (cm.type) {
            .INT32, .FLOAT => 4,
            .INT64, .DOUBLE => 8,
            // To ask for a text can take much longer than to find an answer.
            else => return false,
        };
        const size = cm.data_page_offset -| (cm.dictionary_page_offset orelse return false);
        return @divTrunc(size, width) > @max(grid, @divTrunc(cm.num_values, 16));
    }

    /// Whether every value of a column is in its dictionary, and a cut leaves none of those. Its page is the next that
    /// the column's reader wants in any case, so this fetches and decompresses nothing more.
    fn ruledOut(
        scratch: *Scratch,
        col: *Column,
        id: C.ColumnId,
        g: parquet.RowGroup,
        cuts: []const C.Cut,
        pruning: C.ReadPlan.Pruning,
    ) !bool {
        if (col.wants != .value or col.null_type) return false;
        const r = if (col.reader) |*r| r else return false;
        const cm = &(g.rg.columns.items[id.index()].meta_data orelse return false);
        defer scratch.clear();
        const a = scratch.allocator();
        var sets: std.ArrayList(C.KeySet) = .empty;
        for (cuts) |cut| if (cut == .column and cut.column.id == id) {
            // A dictionary has no NULLs, and keys that were found by reading this column are in it.
            if (!cut.column.keep_null and !cut.column.seen and pruning.dictionary(cut.column, cm.bloom_filter_offset != null))
                try sets.append(a, cut.column.set);
        };
        if (sets.items.len == 0 or !covers(cm)) return false;
        r.enter();
        if (!try r.takeDictionary()) return false;
        const entries = switch (r.raw.*) {
            // An entry that no lane can hold is only an error if a row has it.
            inline else => |*own| col.cast.of(a, own.dictionary.?, &.{}) catch |err|
                return if (err == error.OutOfMemory) err else false,
        };
        return !judging.leavesAny(sets.items, entries);
    }

    /// Open the readers of the columns that decide which rows are wanted, or of the others, whose turn is the last.
    fn openThose(t: *Tiles, decide: bool, g: parquet.RowGroup, file: From, plan: C.ReadPlan, from: usize) !void {
        const a = t.group.allocator();
        for (t.columns, plan.columns, 0..) |*col, any, i| if ((col.turn < t.last) == decide) {
            const slot = any.physical() orelse continue;
            const id = slot.id;
            if (slot.wants != .value) col.level = try g.level(slot);
            const span = try g.chunk(plan, i, std.math.maxInt(usize)) orelse {
                col.full = try g.full(slot);
                col.leader = try g.reads(plan, i);
                continue; // nobody will look at it, or another slot reads it
            };
            const cm = g.rg.columns.items[id.index()].meta_data orelse return error.BadMetadata;
            const is_list = (g.meta.storedLevels(cm.leaf) orelse return error.BadMetadata).max_rep == 1;
            if (!is_list and cm.num_values != g.rg.num_rows) return error.ColumnRowCountMismatch;
            const settled = g.meta.settledSchema(cm.leaf) orelse return error.BadMetadata;
            const own = g.meta.storedSchema(cm.leaf) orelse return error.BadMetadata;
            col.null_type = own.element.isNullType();
            col.whole_dict = cm.encoding_stats == null or likely(&cm);
            if (slot.wants == .value) {
                col.cast = if (is_list)
                    .{ .lane = .bytes, .null_type = false, .bytes = .text, .unsigned = false }
                else
                    try .init(&own.element, &settled);
                col.texts = !is_list and col.cast.lane == .bytes and !col.null_type;
            }
            // Texts stay codes wherever the file has a dictionary, so a join or a later GROUP BY can use them.
            // The filter and a test ask once for an entry of a dictionary, however many rows have it.
            const codes = !is_list and (plan.mode == .codes or (plan.counts == .places and i == plan.count_key) or
                std.mem.indexOfScalar(?usize, t.filtered, i) != null or
                slot.wants == .value and (col.texts or t.isAsked(plan, id)));
            var first: usize = 0;
            var chunk_bytes: ?[]const u8 = null;
            const src: RGSrc = switch (file) {
                .parts => |parts| src: {
                    const src = try parts.with(span);
                    const chunk = src.bytes[span.start - @as(usize, @intCast(src.byte_origin)) ..][0..span.len];
                    chunk_bytes = chunk;
                    if (col.texts) col.text = .{ .rest = chunk };
                    break :src src;
                },
                .some => |some| src: {
                    if (some.chosen.chunks[i]) |chunk| if (chunk.parted)
                        break :src .{ .bytes = &.{}, .byte_origin = span.start, .more = try chunk.source(a, some.parts) };
                    break :src try some.parts.with(span);
                },
                .feeds => |feeds| src: {
                    col.feed = &feeds.columns[i].?;
                    first = try col.feed.?.open(from);
                    break :src .{ .bytes = &.{}, .byte_origin = span.start, .more = col.feed.?.source() };
                },
            };
            col.reader = try SliceReader.initPooled(a, t.a, g.rg, g.meta, src, id.index(), .{
                .encoded = codes,
                .any_dictionary = codes,
                .fast_levels = true,
            }, &t.pages) orelse return error.UnsupportedColumn;
            const r = &col.reader.?;
            if (slot.wants != .value) r.levelsOnly();
            var sought = false;
            if (is_list and file == .parts and plan.pruning == .full and t.contradicted != g.segment.n and
                (g.from > 0 or g.to < g.segment.rows))
            {
                const col_chunk = g.rg.columns.items[id.index()];
                const oi = try chosen.pagesOf(a, g, col_chunk, span, file.parts, false);
                const pages_opt = oi orelse if (col_chunk.offset_index_offset == null or
                    !writers.keepsListsWhole(g.meta.created_by))
                    split.v2Pages(a, chunk_bytes.?, span.start, g.segment.rows) catch |err|
                        if (err == error.OutOfMemory) return error.OutOfMemory else null
                else
                    null;
                if (pages_opt) |pages| {
                    var row: usize = 0;
                    var p_start: usize = 0;
                    for (pages, 0..) |pg, k| {
                        if (row + pg.rows > from) {
                            p_start = k;
                            first = row;
                            break;
                        }
                        row += pg.rows;
                    }
                    var p_end = p_start;
                    var end_row = first;
                    while (p_end < pages.len and end_row < g.to) : (p_end += 1) end_row += pages[p_end].rows;
                    const dict_len = pages[0].start - span.start;
                    if (p_start > 0) {
                        const byte_off = pages[p_start].start - span.start;
                        r.seekPage(byte_off, @intCast(p_start + @intFromBool(dict_len > 0)), dict_len > 0, first);
                        sought = true;
                    }
                    const exp = try a.alloc(usize, pages.len - p_start);
                    for (exp, pages[p_start..]) |*dst, pg| dst.* = pg.rows;
                    r.expectListPages(exp);
                    if (oi != null) col.verify = .{
                        .chunk = chunk_bytes.?,
                        .span_start = span.start,
                        .dict_len = dict_len,
                        .pages = pages[p_start..@min(pages.len, p_end + 1)],
                    };
                }
            }
            if (is_list and file == .some) if (file.some.chosen.chunks[i]) |ch| if (ch.parted)
                r.expectListPages(try ch.pageRows(a));
            if (!sought) r.startsAt(first);
            col.behind = from - first;
            r.borrow_page = true;
            // It would go by way of a DOUBLE, or lose the years that 64 bits of nanoseconds don't reach.
            r.dec = null;
            r.int96 = false;
            r.float16 = false;
            r.wide = null;
        };
    }
};

/// How many of the first `n` lanes are kept. The bits after them mean nothing.
fn kept(keep: []const u64, n: usize) usize {
    if (keep.len == 0) return n;
    const rest = if (n % 64 > 0) keep[n / 64] & ((@as(u64, 1) << @intCast(n % 64)) - 1) else 0;
    return ones(keep[0 .. n / 64]) + @popCount(rest);
}

fn ones(bits: []const u64) usize {
    var n: usize = 0;
    for (bits) |word| n += @popCount(word);
    return n;
}

/// Whether a test spares anything. If nearly every row stays, it is only one more question for each. Then it is left to
/// its step for some row groups, and made again after those.
const Worth = struct {
    asked: u64 = 0,
    left: u64 = 0,
    /// How many row groups are still to come without it.
    without: u8 = 0,

    /// Fewer rows than this say nothing.
    const enough = 4096;
    const pause = 15;

    fn count(w: *Worth, asked: usize, left: usize) void {
        w.asked += asked;
        w.left += left;
    }

    /// Whether to make it in the row group that begins.
    fn another(w: *Worth) bool {
        if (w.without > 0) {
            w.without -= 1;
            return false;
        }
        defer w.* = .{ .without = w.without };
        if (w.asked < enough or w.left < w.asked - w.asked / 16) return true;
        w.without = pause - 1;
        return false;
    }
};

test "engine read: a test that nearly every row passes is left to its step for some row groups" {
    const t = std.testing;
    var w: Worth = .{};
    try t.expect(w.another());
    w.count(16_000, 15_000); // one in 16 went
    w.count(16_000, 14_999);
    try t.expect(w.another());
    w.count(Worth.enough - 1, Worth.enough - 1);
    try t.expect(w.another());
    // What was counted before the last row group doesn't matter.
    w.count(1 << 20, 1 << 20);
    for (0..Worth.pause) |_| try t.expect(!w.another());
    try t.expect(w.another());
}

/// Whether a tile whose last `rows` rows end with this page of texts is to end there.
fn isEnough(page: Page, rows: usize) bool {
    return rows >= least or @min(rows, page.rows) *| page.unpacked / @max(1, page.rows) >= least_bytes;
}

/// Goes from page to page of a column by their headers.
const Pages = struct {
    rest: []const u8,
    /// The rows in all pages before `rest`.
    rows: usize = 0,
    /// The page before `rest`, if it is a plain one.
    plain: ?Page = null,

    /// Where a tile from row `from` on is to end for this column, unless it ends at `until` or before. `from` is never
    /// less than the last time.
    fn after(p: *Pages, from: usize, until: usize) ?usize {
        while (true) {
            if (p.plain) |page| if (p.rows > from and isEnough(page, p.rows - from)) return p.rows;
            if (p.rows >= until) return null;
            // What is the matter with a page is said by who reads it.
            const one = Page.read(p.rest) catch return null;
            if (one.size > p.rest.len) return null;
            p.rest = p.rest[one.size..];
            p.rows +|= one.rows;
            p.plain = if (one.plain) one else null;
        }
    }
};

test "engine read: a tile ends with a page of texts that has many rows, or many bytes for it" {
    const t = std.testing;
    const thrift = @import("../../core/thrift.zig");
    const long = 1 << 20;
    // Ten pages with so many rows and bytes each, the row a tile begins with, and where it ends.
    for ([_]struct { rows: i32, bytes: i32, encoding: schema.Encoding = .PLAIN, from: usize, end: ?usize }{
        .{ .rows = 700, .bytes = long, .from = 0, .end = 700 },
        .{ .rows = 700, .bytes = long, .from = 700, .end = 1400 },
        // What another column has left of the page is still a quarter of it, and then it isn't.
        .{ .rows = 700, .bytes = long, .from = 525, .end = 700 },
        .{ .rows = 700, .bytes = long, .from = 526, .end = 1400 },
        // None of them has enough bytes to be worth a tile, so it takes the rows of several.
        .{ .rows = 700, .bytes = least_bytes - 1, .from = 0, .end = 4200 },
        .{ .rows = 100, .bytes = least_bytes - 1, .from = 0, .end = null },
        .{ .rows = 5000, .bytes = 100, .from = 0, .end = 5000 },
        .{ .rows = 5000, .bytes = 100, .from = 1000, .end = 10_000 },
        .{ .rows = 700, .bytes = long, .encoding = .RLE_DICTIONARY, .from = 0, .end = null },
        .{ .rows = 0, .bytes = long, .from = 0, .end = null },
    }, 0..) |case, i| {
        errdefer std.debug.print("case {d}\n", .{i});
        var w: thrift.Writer = .init(t.allocator);
        defer w.deinit();
        for (0..10) |_| {
            const h: schema.PageHeader = .{
                .type = .DATA_PAGE,
                .uncompressed_page_size = case.bytes,
                .compressed_page_size = 0,
                .crc = null,
                .dictionary_page_header = null,
                .data_page_header_v2 = null,
                .data_page_header = .{
                    .num_values = case.rows,
                    .encoding = case.encoding,
                    .definition_level_encoding = .RLE,
                    .repetition_level_encoding = .RLE,
                },
            };
            try h.write(&w);
        }
        var pages: Pages = .{ .rest = w.buffer.items };
        try t.expectEqual(case.end, pages.after(case.from, grid));
        // Asked again, it is the same.
        try t.expectEqual(case.end, pages.after(case.from, grid));
    }
}

/// Whether they are wanted or not: it takes less to say so for all.
fn positions(a: A, first: i64, n: usize) !C.Column {
    const all = try a.alloc(i64, n);
    for (all, 0..) |*one, i| one.* = first + @as(i64, @intCast(i));
    return .{ .data = .{ .int = all } };
}

const Column = struct {
    /// NULL wasn't among its `Values`, though it matters, because the footer says that there is none. Nobody has checked
    /// that.
    without_null: bool = false,
    /// Null if nobody will look at it.
    reader: ?SliceReader = null,
    /// If it isn't read but counted: the position of the row group's first row.
    first: ?i64 = null,
    /// If its value is wanted.
    cast: Cast = undefined,
    wants: C.ReadSlot.Wants = .value,
    /// Otherwise the definition level from which on a row has what is wanted.
    level: u32 = 0,
    /// The slot that reads the same column for this one too.
    leader: ?usize = null,
    /// The definition levels of the rows read last, until the next ones. Null if every row has a value.
    levels: ?[]const u32 = null,
    /// The format has no value for it to hold.
    null_type: bool = false,
    /// No reader is needed to know that every row has a value.
    full: bool = false,
    /// Whether what it has are texts that lie in its pages.
    texts: bool = false,
    /// When it is read: only if a row is still wanted after the turns before.
    turn: usize = 0,
    /// Where its pages end, if it has texts and they are all here.
    text: ?Pages = null,
    /// Where its pages come from if they aren't.
    feed: ?*Feed = null,
    /// Rows the reader has yet to pass before the next one that is wanted. Whole pages of them are never opened.
    behind: usize = 0,
    verify: ?Verify = null,
    /// The chunk's one dictionary in the column's lane.
    dictionary: ?C.Plain = null,
    /// Whether the chunk's dictionary is likely to cover every page of the segment.
    whole_dict: bool = true,
    /// An entry of it has no place in that lane, so only what rows have is converted.
    by_row: bool = false,

    const Verify = struct {
        chunk: []const u8,
        span_start: usize,
        dict_len: usize,
        pages: []const chosen.Located,

        fn check(v: Verify) error{IndexDisagrees}!void {
            if (v.dict_len > 0) {
                const dp = Page.read(v.chunk[0..v.dict_len]) catch return error.IndexDisagrees;
                if (!dp.dictionary or dp.size != v.dict_len) return error.IndexDisagrees;
            }
            for (v.pages) |loc| {
                const pg = Page.read(v.chunk[loc.start - v.span_start ..][0..loc.len]) catch
                    return error.IndexDisagrees;
                if (pg.size != loc.len or pg.dictionary or (pg.v2 and pg.rows != loc.rows)) return error.IndexDisagrees;
            }
        }
    };

    /// Pass over the pages that have none but rows to pass. One that can't be passed over fails who wants a row after it.
    fn passPages(col: *Column) error{OutOfMemory}!void {
        const r = if (col.reader) |*r| r else return;
        r.enter();
        while (col.behind > 0) {
            const rows = r.passPage(col.behind) catch |err| return if (err == error.OutOfMemory) error.OutOfMemory;
            col.behind -= rows orelse return;
        }
    }

    /// `a` is for the tile, `chunk` for as long as the reader lives.
    fn next(col: *Column, a: A, chunk: A, segment: usize, n: usize, keep: []const u64) !C.Column {
        const r = if (col.reader) |*r| r else return .{ .data = if (col.full) .{ .boolean = parquet.trues(n) } else .omitted };
        if (col.verify) |v| {
            col.verify = null;
            try v.check();
        }
        if (col.behind > 0) {
            r.enter();
            try r.skip(a, col.behind);
            col.behind = 0;
        }
        switch (try r.nextKept(a, n, keep)) {
            inline else => |got| {
                const levels = if (got.has_nulls or col.null_type) got.def_levels else null;
                col.levels = levels;
                if (col.null_type)
                    for (levels orelse return error.UnexpectedPage) |d| if (d >= got.max_def) return error.UnexpectedPage;
                if (col.wants != .value) return .{
                    .valid = try parquet.validity(a, levels, col.level, n),
                    .data = .{ .boolean = parquet.trues(n) },
                };
                if (col.null_type) return parquet.nulls(a, col.cast.lane, n);
                const valid = try parquet.validity(a, levels, got.max_def, n);
                if (got.codes != null and col.dictionary == null and !col.by_row) {
                    col.dictionary = try col.cast.entries(chunk, got.dict);
                    col.by_row = col.dictionary == null;
                }
                const codes = if (col.by_row) null else got.codes;
                if (codes == null) {
                    const stored = if (got.codes) |own| try taken(a, got.dict, own[0..n], valid) else got.values;
                    switch (try col.cast.of(a, stored, valid)) {
                        inline else => |values, lane| return .{
                            .valid = valid,
                            .data = @unionInit(@FieldType(C.Column, "data"), @tagName(lane), values),
                        },
                    }
                }
                // The segment's number: no other dictionary of the column can have it.
                return .{ .valid = valid, .data = .{ .dictionary = .{
                    .values = col.dictionary.?,
                    .codes = codes.?,
                    .id = segment,
                    .whole = col.whole_dict,
                } } };
            },
        }
    }

    /// What each row has of a dictionary, as the file stores it. A row without a value gets one that says nothing.
    fn taken(a: A, dictionary: anytype, codes: []const u32, valid: []const u64) !@TypeOf(dictionary) {
        const T = std.meta.Elem(@TypeOf(dictionary));
        const none = std.mem.zeroes(T);
        const to = try a.alloc(T, codes.len);
        for (to, codes, 0..) |*value, code, i| value.* = if (C.isSet(valid, i)) dictionary[code] else none;
        return to;
    }
};

test "engine read: a dictionary with almost as many numbers as there are rows is left to the rows" {
    const million = 1 << 20;
    for ([_]struct { schema.Type, i64, ?i64, bool }{
        .{ .INT64, million, 131_072 * 8, true },
        .{ .INT64, million, 60_000 * 8, false },
        .{ .INT32, million, 131_072 * 4, true },
        .{ .INT32, million, 60_000 * 4, false },
        // All of a small one is asked for at once.
        .{ .DOUBLE, 1000, 1000 * 8, false },
        .{ .BYTE_ARRAY, million, 131_072 * 8, false },
        .{ .INT64, million, null, false },
    }, 0..) |case, i| {
        errdefer std.debug.print("case {d}\n", .{i});
        var cm: schema.ColumnMetaData = undefined;
        cm.type = case[0];
        cm.num_values = case[1];
        cm.dictionary_page_offset = if (case[2] == null) null else 4;
        cm.data_page_offset = 4 + (case[2] orelse 0);
        try std.testing.expectEqual(case[3], Tiles.almostAsManyEntries(&cm));
    }
}
