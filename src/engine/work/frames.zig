//! What a window answers a row, from the other rows of its partition.
//!
//! A partition is a line of rows in the window's order, and a row is known by its place in it. Nobody compares values
//! of the order any more: a line knows where rows begin that are equal in it, which are each other's peers. Every
//! function follows from a row's place, from where its frame begins and ends, and from how long the line is. From one
//! row to the next, neither end of a frame goes back, so a total takes each row in once and lets go of it once. Only at
//! the end of a month and at minus infinity it can, see `C.WindowFrame.End.to`, and then some rows are taken in again.
//!
//! A line can lie in several parts, and each is answered by one worker. It reads the others' rows where a frame reaches
//! into them. Where a frame has all rows of a part, it takes what these come to, which was worked out before.
const std = @import("std");
const builtin = @import("builtin");
const C = @import("../contract.zig");
const heads = @import("heads.zig");
const cmp = @import("../../core/cmp.zig");
const kept = @import("kept.zig");
const rows = @import("rows.zig");
const shapes = @import("../shapes.zig");
const totals = @import("totals.zig");
const Allocator = std.mem.Allocator;

var test_extreme_steps: if (builtin.is_test) std.atomic.Value(u64) else void =
    if (builtin.is_test) .init(0) else {};

const StepCounter = if (builtin.is_test) struct {
    n: u64 = 0,

    inline fn add(own: *@This(), delta: u64) void {
        own.n += delta;
    }
    inline fn flush(own: *@This()) void {
        if (own.n > 0) _ = test_extreme_steps.fetchAdd(own.n, .monotonic);
        own.n = 0;
    }
} else struct {
    inline fn add(_: *@This(), _: u64) void {}
    inline fn flush(_: *@This()) void {}
};

pub fn resetTestExtremeSteps() void {
    if (comptime builtin.is_test) test_extreme_steps.store(0, .monotonic);
}

pub fn testExtremeSteps() u64 {
    return if (comptime builtin.is_test) test_extreme_steps.load(.monotonic) else 0;
}

pub const Call = struct {
    what: @FieldType(C.WindowCall, "what"),
    frame: C.WindowFrame,
    /// Which column has its argument, if it has one.
    arg: ?usize = null,
    total: ?C.WindowTotal = null,
    /// What `away` answers where there is no such row.
    other: ?rows.Value = null,
    /// Where the frame begins and ends, if it goes by a bound.
    to: [2]?To = .{ null, null },

    /// Which columns have the key and the bound, whether the bounds rise with the keys, and how the key is ordered.
    pub const To = struct { key: usize, bound: usize, rises: bool, desc: bool, nulls_first: bool };

    /// Whether the answers depend on the order.
    pub fn ordered(call: Call) bool {
        return call.what != .total or call.frame.start != .edge or call.frame.end != .edge;
    }

    /// Whether they depend on which rows are equal in it.
    pub fn asksForPeers(call: Call) bool {
        return switch (call.what) {
            .row_number, .ntile, .away => false,
            .rank, .dense_rank, .percent_rank, .cume_dist => true,
            .nth, .total => !call.frame.rows and (call.frame.start != .edge or call.frame.end != .edge),
        };
    }

    /// Whether an answer can be a value of a row, as it is.
    pub fn picks(call: Call) bool {
        return switch (call.what) {
            .away, .nth => true,
            .total => |total| total.kind == .min or total.kind == .max,
            else => false,
        };
    }
};

/// What all rows of a part come to in one call.
pub const Own = union(enum) {
    count: totals.Moving(.count),
    int: totals.Moving(.int),
    wide: totals.Moving(.wide),
    double: totals.Moving(.double),
    extreme: ?rows.Value,

    pub fn deinit(own: *Own, a: Allocator) void {
        if (own.* == .double) own.double.deinit(a);
    }
};

pub const Part = struct {
    of: *const kept.Rows = undefined,
    /// Its rows, in the window's order.
    order: []const u32 = &.{},
    /// From `bit` on, a bit for each of these rows: whether it isn't equal to the one before it. The first one has it
    /// too. Only if a call asks for peers.
    begins: []const u64 = &.{},
    bit: usize = 0,
    /// By call, unless no frame can have all rows of the part.
    own: []?Own = &.{},

    // What `settle` finds out, if there are other parts.
    /// So many rows of the line come before.
    before: u64 = 0,
    /// Where the peers of the first row begin, and where those of the last row end.
    peers_from: u64 = 0,
    peers_to: u64 = 0,
    /// So many groups of peers come before the first row's.
    groups_before: u64 = 0,

    /// Where the peers of a row end, as far as they are here.
    fn peersEnd(part: *const Part, from: usize) usize {
        const end = part.bit + part.order.len;
        var at = part.bit + from + 1;
        while (at < end) {
            const word = part.begins[at / 64] >> @truncate(at);
            if (word != 0) return @min(at + @ctz(word), end) - part.bit;
            at = (at | 63) + 1;
        }
        return part.order.len;
    }

    /// Where the last group of peers begins, and how many there are.
    fn groups(part: *const Part) struct { last: usize, count: u64 } {
        var last: usize = 0;
        var count: u64 = 0;
        var from: usize = 0;
        while (from < part.order.len) : (count += 1) {
            last = from;
            from = part.peersEnd(from);
        }
        return .{ .last = last, .count = count };
    }

    fn notAfter(place: u64, part: Part) bool {
        return part.before <= place;
    }
};

pub const Line = struct {
    parts: []const Part,
    len: u64,
    /// By part, then by call: between which places the frame of the part's first row is. Only if there are several
    /// parts, as the one that has all rows finds its frames from the line's beginning on.
    first: []const [2]u64 = &.{},

    /// Which part has a place.
    pub fn partOf(line: *const Line, place: u64) usize {
        std.debug.assert(place < line.len);
        return std.sort.partitionPoint(Part, line.parts, place, Part.notAfter) - 1;
    }
};

/// Tell each part of a line where it is among the others, and how long the line is.
pub fn settle(parts: []Part, keys: []const heads.Key, peers: bool) u64 {
    var len: u64 = 0;
    for (parts) |*part| {
        part.before = len;
        len += part.order.len;
    }
    if (!peers) return len;
    var last: ?*const Part = null;
    for (parts) |*part| {
        if (part.order.len == 0) continue;
        defer last = part;
        part.peers_from = part.before;
        const other = last orelse continue;
        const theirs = other.groups();
        part.groups_before = other.groups_before + theirs.count;
        if (heads.order(keys, other.of, other.order[other.order.len - 1], part.of, part.order[0]) != .eq) continue;
        part.groups_before -= 1;
        part.peers_from = if (theirs.last == 0) other.peers_from else other.before + theirs.last;
    }
    var next: ?*const Part = null;
    var left = parts.len;
    while (left > 0) {
        left -= 1;
        const part = &parts[left];
        if (part.order.len == 0) continue;
        defer next = part;
        part.peers_to = part.before + part.order.len;
        const other = next orelse continue;
        if (other.peers_from == other.before) continue;
        const end = other.peersEnd(0);
        part.peers_to = if (end == other.order.len) other.peers_to else other.before + end;
    }
    return len;
}

/// The places between which the frames are of the first and of the last row of a part. Between rows of a part, either
/// end is somewhere between these two.
pub const Span = struct {
    lo: [2]u64,
    hi: [2]u64,

    pub fn of(call: *const Call, line: *const Line, at: usize) Span {
        const part = &line.parts[at];
        if (part.order.len == 0) return .{ .lo = @splat(0), .hi = @splat(0) };
        const last = part.before + part.order.len - 1;
        if (call.frame.rows) {
            const frames: Frames = .of(call, 0, line, at);
            return .{ .lo = .{ frames.begin(part.before), frames.begin(last) }, .hi = .{ frames.end(part.before), frames.end(last) } };
        }
        // Where the last row's peers begin is somewhere before it.
        var span: Span = .{ .lo = .{ part.peers_from, last }, .hi = .{ part.before + 1, part.peers_to } };
        for ([_]*[2]u64{ &span.lo, &span.hi }, call.to, 0..) |ends, to, i| if (to) |by| {
            for (ends, [_]usize{ 0, part.order.len - 1 }) |*end, row| end.* = Reach.search(line, at, by, i == 1, row) orelse end.*;
            if (!by.rises) Reach.widen(line, at, by, i == 1, ends);
        };
        return span;
    }
};

/// Between which parts the rows are that have to be read to answer those of one part, if there are any. It is a little
/// more than that sometimes.
pub fn reads(call: *const Call, line: *const Line, at: usize, span: Span) [4]?[2]usize {
    const part = &line.parts[at];
    if (part.order.len == 0) return @splat(null);
    const lo = span.lo;
    const hi = span.hi;
    const values = if (call.arg == null) .{ null, null } else valuesRead(call, line, part, span);
    return .{
        values[0],
        values[1],
        if (call.to[0]) |by| keysRead(line, by, lo) else null,
        if (call.to[1]) |by| keysRead(line, by, hi) else null,
    };
}

/// The key is read up to the first row that is too far, on either side if a bound can go back.
fn keysRead(line: *const Line, by: Call.To, ends: [2]u64) ?[2]usize {
    return within(line, @as(i64, @intCast(ends[0])) - @intFromBool(!by.rises), @intCast(ends[1]));
}

fn valuesRead(call: *const Call, line: *const Line, part: *const Part, span: Span) [2]?[2]usize {
    const first: i64 = @intCast(part.before);
    const last = first + @as(i64, @intCast(part.order.len)) - 1;
    const lo = span.lo;
    const ends: [2]i64 = .{ @as(i64, @intCast(span.hi[0])) - 1, @as(i64, @intCast(span.hi[1])) - 1 };
    return switch (call.what) {
        .away => |away| .{ within(line, first + away.by, last + away.by), null },
        .nth => |nth| .{ if (nth.from_end)
            if (call.frame.end == .edge) within(line, @as(i64, @intCast(line.len)) - nth.n, @as(i64, @intCast(line.len)) - nth.n) else within(line, ends[0] + 1 - nth.n, ends[1] + 1 - nth.n)
        else if (call.frame.start == .edge)
            within(line, nth.n - 1, nth.n - 1)
        else
            within(line, @as(i64, @intCast(lo[0])) + nth.n - 1, @as(i64, @intCast(lo[1])) + nth.n - 1), null },
        .total => .{
            if (call.frame.start == .edge) null else within(line, @intCast(lo[0]), @intCast(lo[1])),
            if (call.frame.end == .edge) null else within(line, ends[0], ends[1]),
        },
        else => .{ null, null },
    };
}

/// How far a frame goes, by a bound that each row has its own of. Mostly bounds come in the order of the keys they were
/// made of. Then no row's frame begins or ends before that of the row before it.
const Reach = struct {
    by: Call.To,
    /// Whether it is the end. Then rows that are equal to the bound are in the frame, and the first one after them is
    /// found.
    ends: bool,
    line: *const Line,
    at: u64,
    lane: Typed,

    const Typed = union(C.Lane) {
        boolean: Both(.boolean),
        int: Both(.int),
        wide: Both(.wide),
        double: Both(.double),
        bytes: Both(.bytes),
    };
    fn Both(comptime lane: C.Lane) type {
        return struct { keys: Cursor(lane), bounds: kept.Rows.Cells(lane) };
    }

    fn of(line: *const Line, at: usize, by: Call.To, ends: bool, from: u64) Reach {
        const rows_ = line.parts[at].of;
        return .{ .by = by, .ends = ends, .line = line, .at = from, .lane = switch (rows_.columns[by.key].lane) {
            inline else => |lane| @unionInit(Typed, @tagName(lane), .{ .keys = .of(line, by.key, at), .bounds = rows_.cells(lane, by.bound) }),
        } };
    }

    /// From where the row before had it. Null if this row has no bound.
    fn next(own: *Reach, row: u32) ?u64 {
        switch (own.lane) {
            inline else => |*typed, lane| {
                const bound = valueOf(lane, typed.bounds, row) orelse return null;
                while (own.at < own.line.len and own.before(lane, typed.keys.value(own.at), bound)) own.at += 1;
                if (!own.by.rises) {
                    const from = own.at;
                    while (own.at > 0 and !own.before(lane, typed.keys.value(own.at - 1), bound)) own.at -= 1;
                    if (own.at < from) shapes.mark(.window_gone_back, @intCast(from - own.at));
                }
                return own.at;
            },
        }
    }

    /// `ends` are the places of the first and of the last row. Make them the least and the greatest of all rows.
    fn widen(line: *const Line, at: usize, by: Call.To, is_end: bool, ends: *[2]u64) void {
        var own: ?Reach = null;
        for (line.parts[at].order, 0..) |row, i| {
            if (own == null) own = .of(line, at, by, is_end, search(line, at, by, is_end, i) orelse continue);
            const place = own.?.next(row) orelse continue;
            ends.* = .{ @min(ends[0], place), @max(ends[1], place) };
        }
    }

    /// The same without a row before.
    fn search(line: *const Line, at: usize, by: Call.To, ends: bool, row: usize) ?u64 {
        var own: Reach = .of(line, at, by, ends, 0);
        switch (own.lane) {
            inline else => |*typed, lane| {
                const bound = valueOf(lane, typed.bounds, line.parts[at].order[row]) orelse return null;
                var to = line.len;
                while (own.at < to) {
                    const middle = own.at + (to - own.at) / 2;
                    if (own.before(lane, typed.keys.value(middle), bound)) own.at = middle + 1 else to = middle;
                }
                return own.at;
            },
        }
    }

    /// Whether what is looked for comes after a row with this key.
    inline fn before(own: *const Reach, comptime lane: C.Lane, key: ?rows.Of(lane), bound: rows.Of(lane)) bool {
        const x = key orelse return own.by.nulls_first;
        const found = cmp.orderScalar(rows.Of(lane), x, bound);
        if (found == .eq) return own.ends;
        return (found == .lt) != own.by.desc;
    }
};

fn within(line: *const Line, from: i64, to: i64) ?[2]usize {
    const last: i64 = @as(i64, @intCast(line.len)) - 1;
    if (to < 0 or from > last) return null;
    return .{ line.partOf(@intCast(@max(from, 0))), line.partOf(@intCast(@min(to, last))) };
}

/// The rows of a part in order, by stretches that have the same frame.
const Frames = struct {
    frame: C.WindowFrame,
    part: *const Part,
    len: u64,
    at: usize = 0,
    /// If the frame begins or ends by a bound.
    begins: ?Reach = null,
    ends: ?Reach = null,

    /// The rows from `from` to `to` in the part. Their frame is from `lo` to `hi` in the line.
    const One = struct { from: usize, to: usize, lo: u64, hi: u64 };

    /// `which` call it is among the others.
    fn of(call: *const Call, which: usize, line: *const Line, at: usize) Frames {
        const first = if (line.first.len == 0) .{ 0, 0 } else line.first[at * (line.first.len / line.parts.len) + which];
        return .{
            .frame = call.frame,
            .part = &line.parts[at],
            .len = line.len,
            .begins = if (call.to[0]) |to| .of(line, at, to, false, first[0]) else null,
            .ends = if (call.to[1]) |to| .of(line, at, to, true, first[1]) else null,
        };
    }

    fn ofPeers(line: *const Line, at: usize) Frames {
        return .{ .frame = .{ .start = .here, .end = .here }, .part = &line.parts[at], .len = line.len };
    }

    inline fn next(own: *Frames, comptime by_rows: bool) ?One {
        const part = own.part;
        const from = own.at;
        if (from == part.order.len) return null;
        if (by_rows) {
            own.at = from + 1;
            const place = part.before + from;
            const hi = own.end(place);
            // A frame that has no rows is still somewhere.
            return .{ .from = from, .to = from + 1, .lo = @min(own.begin(place), hi), .hi = hi };
        }
        const to = if (own.frame.start != .edge or own.frame.end != .edge) part.peersEnd(from) else part.order.len;
        own.at = to;
        const peers_from = if (from == 0) part.peers_from else part.before + from;
        const peers_to = if (to == part.order.len) part.peers_to else part.before + to;
        const row = part.order[from];
        const lo = if (own.frame.start == .edge) 0 else if (own.begins) |*reach| reach.next(row) orelse peers_from else peers_from;
        const hi = if (own.frame.end == .edge) own.len else if (own.ends) |*reach| reach.next(row) orelse peers_to else peers_to;
        return .{ .from = from, .to = to, .lo = @min(lo, hi), .hi = hi };
    }

    /// Of a frame that counts rows.
    inline fn begin(own: *const Frames, place: u64) u64 {
        return switch (own.frame.start) {
            .edge => 0,
            .here => place,
            .by => |by| own.shifted(place, by),
            .to => unreachable,
        };
    }
    inline fn end(own: *const Frames, place: u64) u64 {
        return switch (own.frame.end) {
            .edge => own.len,
            .here => place + 1,
            .by => |by| own.shifted(place + 1, by),
            .to => unreachable,
        };
    }
    inline fn shifted(own: *const Frames, place: u64, by: i64) u64 {
        return @intCast(std.math.clamp(@as(i64, @intCast(place)) + by, 0, @as(i64, @intCast(own.len))));
    }
};

/// Reads one column by place. From one to the next it is mostly the same part.
fn Cursor(comptime lane: C.Lane) type {
    return struct {
        line: *const Line,
        column: usize,
        part: *const Part,
        cells: kept.Rows.Cells(lane),

        const Own_ = @This();

        fn of(line: *const Line, column: usize, at: usize) Own_ {
            const part = &line.parts[at];
            return .{ .line = line, .column = column, .part = part, .cells = part.of.cells(lane, column) };
        }

        inline fn value(own: *Own_, place: u64) ?rows.Of(lane) {
            if (place -% own.part.before >= own.part.order.len) own.move(place);
            return valueOf(lane, own.cells, own.part.order[@intCast(place - own.part.before)]);
        }

        fn move(own: *Own_, place: u64) void {
            shapes.mark(.window_other_part, 1);
            own.* = .of(own.line, own.column, own.line.partOf(place));
        }
    };
}

inline fn valueOf(comptime lane: C.Lane, cells: kept.Rows.Cells(lane), row: u32) ?rows.Of(lane) {
    return if (cells.nulls and !cells.has(row)) null else cells.at(row);
}

/// Write into column `which` of `to` what that call answers to each row of a part.
pub fn answer(a: Allocator, call: *const Call, which: usize, line: *const Line, at: usize, to: *const kept.Rows) !void {
    const part = &line.parts[at];
    if (part.order.len == 0) return;
    switch (call.what) {
        .row_number => {
            const cells = to.cells(.int, which);
            for (part.order, 1..) |row, n| cells.put(row, @intCast(part.before + n));
        },
        .ntile => |many| {
            const cells = to.cells(.int, which);
            // The first ones have one row more, if it doesn't come out even.
            const each = line.len / many;
            const larger = line.len % many;
            for (part.order, 0..) |row, i| {
                const place = part.before + i;
                cells.put(row, @intCast(1 + if (place < larger * (each + 1))
                    place / (each + 1)
                else
                    larger + (place - larger * (each + 1)) / each));
            }
        },
        .rank, .dense_rank => {
            const cells = to.cells(.int, which);
            const dense = call.what == .dense_rank;
            var frames: Frames = .ofPeers(line, at);
            var group = part.groups_before;
            while (frames.next(false)) |one| {
                const rank: i64 = @intCast(if (dense) group else one.lo);
                for (part.order[one.from..one.to]) |row| cells.put(row, rank + 1);
                group += 1;
            }
        },
        .percent_rank, .cume_dist => {
            const cells = to.cells(.double, which);
            const percent = call.what == .percent_rank;
            const of: f64 = @floatFromInt(if (percent) @max(line.len, 2) - 1 else line.len);
            var frames: Frames = .ofPeers(line, at);
            while (frames.next(false)) |one| {
                const x = @as(f64, @floatFromInt(if (percent) one.lo else one.hi)) / of;
                for (part.order[one.from..one.to]) |row| cells.put(row, x);
            }
        },
        .away => |away| switch (part.of.columns[call.arg.?].lane) {
            inline else => |lane| {
                const cells = to.cells(lane, which);
                const other: ?rows.Of(lane) = if (call.other) |x| @field(x, @tagName(lane)) else null;
                var from: Cursor(lane) = .of(line, call.arg.?, at);
                for (part.order, 0..) |row, i| {
                    const there = @as(i64, @intCast(part.before + i)) + away.by;
                    const x = if (there < 0 or there >= line.len) other else from.value(@intCast(there));
                    if (x) |some| cells.put(row, some) else cells.putNull(row);
                }
            },
        },
        .nth => |nth| switch (part.of.columns[call.arg.?].lane) {
            inline else => |lane| switch (call.frame.rows) {
                inline else => |by_rows| {
                    var from: Cursor(lane) = .of(line, call.arg.?, at);
                    var frames: Frames = .of(call, which, line, at);
                    while (frames.next(by_rows)) |one| {
                        const x = if (one.hi - one.lo < nth.n) null else from.value(if (nth.from_end) one.hi - nth.n else one.lo + nth.n - 1);
                        put(lane, to, which, part.order[one.from..one.to], x);
                    }
                },
            },
        },
        .total => switch (call.frame.rows) {
            inline else => |by_rows| switch (call.total.?.keep) {
                inline .int, .wide, .double => |keep| try add(keep, @field(C.Lane, @tagName(keep)), by_rows, a, call, which, line, at, to),
                .count => if (call.arg) |column| switch (part.of.columns[column].lane) {
                    inline else => |lane| try add(.count, lane, by_rows, a, call, which, line, at, to),
                } else {
                    var frames: Frames = .of(call, which, line, at);
                    while (frames.next(by_rows)) |one| put(.int, to, which, part.order[one.from..one.to], @intCast(one.hi - one.lo));
                },
                .arg_min, .arg_max, .hll_bool, .hll_w32, .hll_w64, .hll_u64, .hll_ts_ms, .hll_w128, .hll_f32, .hll_f64, .hll_bytes, .quantile_int, .quantile_wide, .quantile_double, .text_list, .variance => unreachable,
                inline .min_bool, .max_bool, .min_int, .max_int, .min_wide, .max_wide, .min_double, .max_double, .min_bytes, .max_bytes => |keep| try find(Extreme(keep), by_rows, a, call, which, line, at, to),
            },
        },
    }
}

/// These rows have the same answer.
inline fn put(comptime lane: C.Lane, to: *const kept.Rows, which: usize, order: []const u32, answered: ?rows.Of(lane)) void {
    const cells = to.cells(lane, which);
    if (answered) |x| {
        for (order) |row| cells.put(row, x);
    } else for (order) |row| cells.putNull(row);
}

fn putValue(to: *const kept.Rows, which: usize, order: []const u32, answered: ?rows.Value) void {
    switch (to.columns[which].lane) {
        inline else => |lane| put(lane, to, which, order, if (answered) |x| @field(x, @tagName(lane)) else null),
    }
}

/// Counts, sums and means.
fn add(
    comptime keep: totals.Keep,
    comptime lane: C.Lane,
    comptime by_rows: bool,
    a: Allocator,
    call: *const Call,
    which: usize,
    line: *const Line,
    at: usize,
    to: *const kept.Rows,
) !void {
    const part = &line.parts[at];
    const as = call.total.?.as;
    var frames: Frames = .of(call, which, line, at);
    const first = frames.next(by_rows).?;
    frames.at = 0;
    var lo = first.lo;
    var hi = first.hi;
    var total = try addedUp(keep, lane, a, line, call.arg.?, which, lo, hi);
    defer total.deinit(a);
    var coming: Cursor(lane) = .of(line, call.arg.?, at);
    var going: Cursor(lane) = .of(line, call.arg.?, at);
    while (frames.next(by_rows)) |one| {
        if (one.lo >= hi or !by_rows and one.hi <= lo) {
            // Nothing that was added is in this frame.
            total.deinit(a);
            total = .{};
            lo = one.lo;
            hi = one.lo;
        }
        if (!by_rows) {
            while (lo > one.lo) {
                lo -= 1;
                if (going.value(lo)) |x| try total.add(a, argOf(keep, x));
            }
            while (hi > one.hi) {
                hi -= 1;
                if (coming.value(hi)) |x| try total.takeBack(a, argOf(keep, x));
            }
        }
        while (hi < one.hi) : (hi += 1) if (coming.value(hi)) |x| try total.add(a, argOf(keep, x));
        if (lo < one.lo) shapes.mark(.window_taken_back, @intCast(one.lo - lo));
        while (lo < one.lo) : (lo += 1) if (going.value(lo)) |x| try total.takeBack(a, argOf(keep, x));
        const x = total.value(as) catch |err| return if (err == error.DecimalOverflow and as == .itself) error.WindowSumOverflow else err;
        putValue(to, which, part.order[one.from..one.to], x);
    }
}

inline fn argOf(comptime keep: totals.Keep, x: anytype) totals.Moving(keep).Arg {
    return if (keep == .count) {} else x;
}

/// What the rows from `lo` to `hi` come to.
fn addedUp(
    comptime keep: totals.Keep,
    comptime lane: C.Lane,
    a: Allocator,
    line: *const Line,
    column: usize,
    which: usize,
    lo: u64,
    hi: u64,
) !totals.Moving(keep) {
    var total: totals.Moving(keep) = .{};
    errdefer total.deinit(a);
    if (lo == hi) return total;
    for (line.parts[line.partOf(lo)..]) |*part| {
        if (part.before >= hi) break;
        const from: usize = @intCast(@max(lo, part.before) - part.before);
        const to: usize = @intCast(@min(hi - part.before, part.order.len));
        if (to - from == part.order.len and part.own.len > 0) if (part.own[which]) |*own| {
            shapes.mark(.window_part_taken, to - from);
            try total.merge(a, &@field(own, @tagName(keep)));
            continue;
        };
        const cells = part.of.cells(lane, column);
        for (part.order[from..to]) |row| if (valueOf(lane, cells, row)) |x| try total.add(a, argOf(keep, x));
    }
    return total;
}

fn Extreme(comptime keep: totals.Keep) type {
    return struct {
        const T = totals.Of(keep).Arg;
        const lane: C.Lane = for (std.enums.values(C.Lane)) |one| {
            if (rows.Of(one) == T) break one;
        } else unreachable;
        const is_max = std.mem.startsWith(u8, @tagName(keep), "max");

        inline fn of(x: ?T, y: ?T) ?T {
            const one = x orelse return y;
            const other = y orelse return x;
            return if (totals.further(is_max, T, other, one)) other else one;
        }

        /// Of the rows from `lo` to `hi`.
        fn between(line: *const Line, column: usize, which: usize, lo: u64, hi: u64) ?T {
            var best: ?T = null;
            if (lo == hi) return best;
            var steps: StepCounter = .{};
            defer steps.flush();
            for (line.parts[line.partOf(lo)..]) |*part| {
                if (part.before >= hi) break;
                if (part.order.len == 0) continue;
                const from: usize = @intCast(@max(lo, part.before) - part.before);
                const to: usize = @intCast(@min(hi - part.before, part.order.len));
                if (to - from == part.order.len and part.own.len > 0) if (part.own[which]) |own| {
                    shapes.mark(.window_part_taken, to - from);
                    steps.add(1);
                    best = of(best, if (own.extreme) |x| @field(x, @tagName(lane)) else null);
                    continue;
                };
                steps.add(to - from);
                const cells = part.of.cells(lane, column);
                for (part.order[from..to]) |row| best = of(best, valueOf(lane, cells, row));
            }
            return best;
        }
    };
}

/// Extend `current` with rows `[from, to)`. Never advances `cursor` using `partOf(to)`, because a boundary `to`
/// belongs to the next part which may not be in `valuesRead` and may already be freed.
fn extendRange(
    comptime E: type,
    line: *const Line,
    column: usize,
    which: usize,
    cursor: *Cursor(E.lane),
    current: ?E.T,
    from: u64,
    to: u64,
) ?E.T {
    std.debug.assert(from < to);
    if (from < cursor.part.before or to > cursor.part.before + cursor.part.order.len) {
        const p = line.partOf(from);
        const target = &line.parts[p];
        if (to > target.before + target.order.len) return E.of(current, E.between(line, column, which, from, to));
        if (to - from == target.order.len and target.own.len > 0) if (target.own[which]) |own| {
            shapes.mark(.window_part_taken, @intCast(to - from));
            var steps: StepCounter = .{};
            steps.add(1);
            steps.flush();
            return E.of(current, if (own.extreme) |x| @field(x, @tagName(E.lane)) else null);
        };
        shapes.mark(.window_other_part, 1);
        cursor.* = .of(line, column, p);
    } else if (to - from == cursor.part.order.len and cursor.part.own.len > 0) if (cursor.part.own[which]) |own| {
        shapes.mark(.window_part_taken, @intCast(to - from));
        var steps: StepCounter = .{};
        steps.add(1);
        steps.flush();
        return E.of(current, if (own.extreme) |x| @field(x, @tagName(E.lane)) else null);
    };
    var best = current;
    const start: usize = @intCast(from - cursor.part.before);
    const end: usize = @intCast(to - cursor.part.before);
    var steps: StepCounter = .{};
    defer steps.flush();
    steps.add(end - start);
    for (cursor.part.order[start..end]) |row| best = E.of(best, valueOf(E.lane, cursor.cells, row));
    return best;
}

/// A split point inside `[lo, hi)` that never partially slices a freed intermediate cut part.
fn chooseMiddle(line: *const Line, lo: u64, hi: u64) u64 {
    std.debug.assert(lo < hi);
    const mid = lo + (hi - lo) / 2;
    if (line.parts.len <= 1) return mid;
    const p_lo = line.partOf(lo);
    const p_hi = line.partOf(hi - 1);
    const p_mid = line.partOf(mid);
    if (p_mid == p_lo or p_mid == p_hi) return mid;
    return line.parts[p_mid].before;
}

/// Least and greatest values. An extreme can't let go of a value. For monotone bounds, frames that follow one another
/// share a split point, so each combines a backward suffix and a forward prefix; a new split starts once a frame
/// begins past it. Non-monotone bounds (such as monthly intervals on timestamps) sort their queries instead so
/// month-end rollbacks never rescan whole prefixes, suffixes, or wide frames.
fn find(
    comptime E: type,
    comptime by_rows: bool,
    a: Allocator,
    call: *const Call,
    which: usize,
    line: *const Line,
    at: usize,
    to: *const kept.Rows,
) !void {
    const monotone = by_rows or
        (call.to[0] == null or call.to[0].?.rises) and (call.to[1] == null or call.to[1].?.rises);
    if (!monotone) {
        if (call.frame.start == .edge) return findFromEdge(E, true, a, call, which, line, at, to);
        if (call.frame.end == .edge) return findFromEdge(E, false, a, call, which, line, at, to);
        return findBoundedNonMonotone(E, a, call, which, line, at, to);
    }
    const part = &line.parts[at];
    const column = call.arg.?;
    const Before = struct { lo: u64, best: ?E.T };
    const list = try a.alloc(Before, if (by_rows or call.ordered()) part.order.len else 1);
    defer a.free(list);
    var frames: Frames = .of(call, which, line, at);
    var going: Cursor(E.lane) = .of(line, column, at);
    var coming = going;
    var steps: StepCounter = .{};
    defer steps.flush();
    while (true) {
        var ahead = frames;
        const first = ahead.next(by_rows) orelse break;
        if (frames.at > 0) shapes.mark(.window_new_middle, 1);
        const middle = first.hi;
        list[0].lo = first.lo;
        var n: usize = 1;
        var last = first;
        while (ahead.next(by_rows)) |one| : (n += 1) {
            if (one.lo > middle or !by_rows and (one.lo < last.lo or one.hi < last.hi)) break;
            list[n].lo = one.lo;
            last = one;
        }
        var lo = list[n - 1].lo;
        var best = E.between(line, column, which, lo, middle);
        var k = n;
        while (k > 0) {
            k -= 1;
            while (lo > list[k].lo) {
                lo -= 1;
                steps.add(1);
                best = E.of(best, going.value(lo));
            }
            list[k].best = best;
        }
        var hi = middle;
        best = null;
        for (list[0..n]) |before| {
            const one = frames.next(by_rows).?;
            while (hi < one.hi) : (hi += 1) {
                steps.add(1);
                best = E.of(best, coming.value(hi));
            }
            put(E.lane, to, which, part.order[one.from..one.to], E.of(before.best, best));
        }
    }
}

/// Non-monotone frames anchored at either end of the line: sort queries by their moving bound and sweep once.
fn findFromEdge(
    comptime E: type,
    comptime from_start: bool,
    a: Allocator,
    call: *const Call,
    which: usize,
    line: *const Line,
    at: usize,
    to: *const kept.Rows,
) !void {
    const part = &line.parts[at];
    const column = call.arg.?;
    const Query = struct {
        bound: u64,
        from: u32,
        to: u32,

        fn asc(_: void, x: @This(), y: @This()) bool {
            return x.bound < y.bound;
        }
        fn desc(_: void, x: @This(), y: @This()) bool {
            return x.bound > y.bound;
        }
    };
    const queries = try a.alloc(Query, part.order.len);
    defer a.free(queries);
    var frames: Frames = .of(call, which, line, at);
    var n: usize = 0;
    var asc_ok = true;
    var desc_ok = true;
    while (frames.next(false)) |one| {
        const bound = if (from_start) one.hi else one.lo;
        if (n > 0) {
            const prev = queries[n - 1].bound;
            if (bound < prev) asc_ok = false;
            if (bound > prev) desc_ok = false;
        }
        queries[n] = .{ .bound = bound, .from = @intCast(one.from), .to = @intCast(one.to) };
        n += 1;
    }
    const items = queries[0..n];
    if (from_start) {
        if (!asc_ok) std.mem.sortUnstable(Query, items, {}, Query.asc);
    } else if (asc_ok and !desc_ok) {
        std.mem.reverse(Query, items);
    } else if (!desc_ok) {
        std.mem.sortUnstable(Query, items, {}, Query.desc);
    }
    var cursor: Cursor(E.lane) = .of(line, column, at);
    var cur = items[0].bound;
    var best = if (from_start)
        E.between(line, column, which, 0, cur)
    else
        E.between(line, column, which, cur, line.len);
    for (items) |q| {
        if (from_start) {
            if (q.bound > cur) {
                best = extendRange(E, line, column, which, &cursor, best, cur, q.bound);
                cur = q.bound;
            }
        } else {
            if (q.bound < cur) {
                best = extendRange(E, line, column, which, &cursor, best, q.bound, cur);
                cur = q.bound;
            }
        }
        put(E.lane, to, which, part.order[q.from..q.to], best);
    }
}

/// Non-monotone frames bounded on both ends: group overlapping frames around a split point, then sweep both halves.
fn findBoundedNonMonotone(
    comptime E: type,
    a: Allocator,
    call: *const Call,
    which: usize,
    line: *const Line,
    at: usize,
    to: *const kept.Rows,
) !void {
    const part = &line.parts[at];
    const column = call.arg.?;
    const Entry = struct {
        lo: u64,
        hi: u64,
        from: u32,
        to: u32,
        left: ?E.T,

        fn loDesc(_: void, x: @This(), y: @This()) bool {
            return x.lo > y.lo;
        }
        fn hiAsc(_: void, x: @This(), y: @This()) bool {
            return x.hi < y.hi;
        }
    };
    const entries = try a.alloc(Entry, part.order.len);
    defer a.free(entries);
    var frames: Frames = .of(call, which, line, at);
    var going: Cursor(E.lane) = .of(line, column, at);
    var coming = going;
    var pending: ?Frames.One = null;
    while (true) {
        const first = pending orelse frames.next(false) orelse break;
        pending = null;
        if (first.lo == first.hi) {
            put(E.lane, to, which, part.order[first.from..first.to], null);
            continue;
        }
        if (first.from > 0) shapes.mark(.window_new_middle, 1);
        const middle = chooseMiddle(line, first.lo, first.hi);
        entries[0] = .{
            .lo = first.lo,
            .hi = first.hi,
            .from = @intCast(first.from),
            .to = @intCast(first.to),
            .left = null,
        };
        var n: usize = 1;
        while (frames.next(false)) |one| {
            if (one.lo == one.hi) {
                put(E.lane, to, which, part.order[one.from..one.to], null);
                continue;
            }
            if (one.lo > middle or one.hi < middle) {
                pending = one;
                break;
            }
            entries[n] = .{
                .lo = one.lo,
                .hi = one.hi,
                .from = @intCast(one.from),
                .to = @intCast(one.to),
                .left = null,
            };
            n += 1;
        }
        const batch = entries[0..n];
        std.mem.sortUnstable(Entry, batch, {}, Entry.loDesc);
        var cur_lo = middle;
        var best: ?E.T = null;
        for (batch) |*e| {
            if (e.lo < cur_lo) {
                best = extendRange(E, line, column, which, &going, best, e.lo, cur_lo);
                cur_lo = e.lo;
            }
            e.left = best;
        }
        std.mem.sortUnstable(Entry, batch, {}, Entry.hiAsc);
        var cur_hi = middle;
        best = null;
        for (batch) |e| {
            if (e.hi > cur_hi) {
                best = extendRange(E, line, column, which, &coming, best, cur_hi, e.hi);
                cur_hi = e.hi;
            }
            put(E.lane, to, which, part.order[e.from..e.to], E.of(e.left, best));
        }
    }
}

/// What all rows of a part come to, if a frame can have all of them.
pub fn ownOf(a: Allocator, call: *const Call, which: usize, part: *const Part) !?Own {
    const total = call.total orelse return null;
    const column = call.arg orelse return null;
    if (call.frame.rows) {
        var reach: u64 = 1;
        for ([_]C.WindowFrame.End{ call.frame.start, call.frame.end }) |bound| reach +|= switch (bound) {
            .edge => std.math.maxInt(u64),
            .here => 0,
            .by => |by| @abs(by),
            .to => unreachable,
        };
        if (reach < part.order.len) return null;
    }
    const line: Line = .{ .parts = part[0..1], .len = part.order.len };
    switch (total.keep) {
        .count => switch (part.of.columns[column].lane) {
            inline else => |lane| return .{ .count = try addedUp(.count, lane, a, &line, column, which, 0, line.len) },
        },
        inline .int, .wide, .double => |keep| {
            const lane = @field(C.Lane, @tagName(keep));
            return @unionInit(Own, @tagName(keep), try addedUp(keep, lane, a, &line, column, which, 0, line.len));
        },
        .arg_min, .arg_max, .hll_bool, .hll_w32, .hll_w64, .hll_u64, .hll_ts_ms, .hll_w128, .hll_f32, .hll_f64, .hll_bytes, .quantile_int, .quantile_wide, .quantile_double, .text_list, .variance => unreachable,
        inline .min_bool, .max_bool, .min_int, .max_int, .min_wide, .max_wide, .min_double, .max_double, .min_bytes, .max_bytes => |keep| {
            const E = Extreme(keep);
            const best = E.between(&line, column, which, 0, line.len);
            return .{ .extreme = if (best) |x| @unionInit(rows.Value, @tagName(E.lane), x) else null };
        },
    }
}
