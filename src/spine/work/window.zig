//! Window functions.
//!
//! A row is kept where it came in. Only what its answers depend on travels: the partition, the window's order and the
//! arguments go to a share, by the hash of the partition, and the row remembers which of the sent ones is its. Then one
//! worker solves a share at a time: it finds the partitions, puts each in order, and writes the answers. What the step
//! seals is a length and a way to gather rows, in the order of the input: what was kept, and beside it the answers.
//!
//! A share with more rows than one worker should take is cut first. The cuts are rows of its own, picked by where they
//! stand in the input, so they don't depend on the workers. A piece has all rows from one cut to the next, by
//! partition, order and place in the input. A partition can lie in many pieces then, and even rows that are equal in
//! the window's order can. So every piece is measured first: what it has of such a partition is put in order, and added
//! up. One worker lines the pieces up, which says how many rows come before each, and then all are solved at once. A
//! frame may reach into other pieces, so one gives its rows back when nobody reads them any more.
//!
//!     collect   a share's rows are put together. A small one is solved, a large one is cut
//!     split     the rows of what was cut go to its pieces, which are collected again
//!     measure   what each piece has of the partitions that a cut goes through
//!     solve     the pieces
//!
//! How many shares there are and where they are cut is the same for any number of workers and any limit. What functions
//! and frames are is in `frames.zig`.
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const shapes = @import("../shapes.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const frames = @import("frames.zig");
const groups = @import("groups.zig");
const heads = @import("heads.zig");
const kept = @import("kept.zig");
const rows = @import("rows.zig");
const Allocator = std.mem.Allocator;
const lock_io = std.Io.Threaded.global_single_threaded.io();

comptime {
    _ = @as(C.Start, start);
}

/// What a test makes smaller, so that it needs fewer rows.
pub const Sizes = struct {
    /// A power of two.
    shares: usize = 256,
    /// A share with more rows is cut.
    most_rows: usize = 64 << 10,
    /// About how many rows a piece should have.
    piece_rows: usize = 32 << 10,
    most_pieces: usize = 256,
    /// The largest chunk of what is sent has two to the power of this many rows.
    sent_shift: u5 = 12,
};

/// The same for the rows that stay.
const kept_shift = 14;
/// So many rows are looked at to find a cut.
const samples = 16;

pub fn start(
    step: C.Step,
    _: []const C.Product,
    lease: C.Lease,
    workers: usize,
    evaluator: C.Evaluator,
) anyerror!C.RunningStep {
    return startWith(.{}, step, lease, workers, evaluator);
}

pub fn startWith(sizes: Sizes, step: C.Step, lease: C.Lease, workers: usize, evaluator: C.Evaluator) !C.RunningStep {
    const plan = switch (step.op) {
        .window => |w| w,
        else => return error.InvalidStepOp,
    };
    if (workers == 0) return error.InvalidWorkers;
    const calls = plan.asked.calls;
    if (step.schema.len != plan.asked.kept.len + calls.len or plan.totals.len != calls.len) return error.SchemaMismatch;
    const a = lease.allocator;
    const s = try a.create(WindowStore);
    s.* = .{
        .a = a,
        .order = plan.asked.order,
        .sizes = sizes,
        .evaluator = evaluator,
        .kept = plan.asked.kept,
        .added = step.schema[plan.asked.kept.len..],
        .sends = .init(a),
    };
    errdefer s.deinit();
    try s.sends.plan(plan, evaluator);
    const all = try a.alloc(Share, if (plan.asked.partition.len > 0) sizes.shares else 1);
    @memset(all, .{});
    s.shares = all;
    try s.open(all, workers);
    try s.todo.ensureTotalCapacityPrecise(a, all.len);
    for (all) |*share| s.todo.appendAssumeCapacity(share);

    const lanes = try a.alloc(C.Lane, s.kept.len);
    defer a.free(lanes);
    for (lanes, step.schema[0..lanes.len]) |*lane, field| lane.* = field.lane();
    s.workers = try a.alloc(WindowStore.Worker, workers);
    var made: usize = 0;
    errdefer {
        for (s.workers[0..made]) |*w| w.kept.deinit();
        a.free(s.workers);
        s.workers = &.{};
    }
    for (s.workers) |*w| {
        w.* = .{ .step = s, .kept = try .init(a, lanes, kept_shift), .scratch = .of(a, lease.bytes, workers) };
        made += 1;
    }
    s.busy = .init(workers);
    return stage.running(WindowStore, s);
}

/// What travels, each expression once: first the partition, then what else is asked for.
const Sends = struct {
    a: Allocator,
    programs: std.ArrayList(C.ProgramId) = .empty,
    /// So many of them, the first ones, are the partition.
    partition: usize = 0,
    /// By key of the window's order, if any answer depends on it.
    order: []usize = &.{},
    calls: []frames.Call = &.{},
    /// Whether rows that are equal in the window's order have to be told from others.
    peers: bool = false,
    /// What `calls` answer where there is no row.
    others: std.heap.ArenaAllocator,

    /// By program. Known when the first rows come.
    lanes: []C.Lane = &.{},
    keys: []heads.Key = &.{},
    /// For the groups that partitions are.
    layout: ?groups.Layout = null,
    /// Texts that an answer can be.
    lent: []usize = &.{},

    fn init(a: Allocator) Sends {
        return .{ .a = a, .others = .init(a) };
    }

    fn deinit(own: *Sends) void {
        own.programs.deinit(own.a);
        own.a.free(own.order);
        own.a.free(own.calls);
        own.a.free(own.lanes);
        own.a.free(own.keys);
        own.a.free(own.lent);
        own.others.deinit();
        if (own.layout) |layout| layout.deinit(own.a);
    }

    fn plan(own: *Sends, of: C.WindowPlan, evaluator: C.Evaluator) !void {
        for (of.asked.partition) |program| _ = try own.add(program);
        own.partition = own.programs.items.len;
        own.calls = try own.a.alloc(frames.Call, of.asked.calls.len);
        var ordered = false;
        for (of.asked.calls, of.totals, own.calls) |asked, total, *call| {
            call.* = .{ .what = asked.what, .frame = asked.frame, .total = total };
            const arg: ?C.ProgramId = switch (asked.what) {
                .away => |away| away.arg,
                .nth => |nth| nth.arg,
                .total => |one| one.arg,
                else => null,
            };
            if (arg) |program| call.arg = try own.add(program);
            if (asked.what == .total and total == null) return error.InvalidStepOp;
            if (asked.what == .away) if (asked.what.away.other) |program| {
                const a = own.others.allocator();
                const value = try evaluator.eval(program, .{ .columns = &.{}, .len = 1 }, .{ .allocator = a, .bytes = 0 });
                call.other = rows.value(value, 0);
            };
            ordered = ordered or call.ordered();
            own.peers = own.peers or call.asksForPeers();
            if (asked.what == .nth or asked.what == .total) {
                for ([_]C.WindowFrame.End{ asked.frame.start, asked.frame.end }, &call.to) |end, *to| if (end == .to) {
                    if (asked.frame.rows or of.asked.order.len != 1) return error.InvalidStepOp;
                    const key = of.asked.order[0];
                    to.* = .{
                        .key = try own.add(end.to.key),
                        .bound = try own.add(end.to.bound),
                        .desc = key.direction == .desc,
                        .nulls_first = key.nulls == .first,
                    };
                };
            }
        }
        if (!ordered) return;
        own.order = try own.a.alloc(usize, of.asked.order.len);
        for (of.asked.order, own.order) |key, *column| column.* = try own.add(key.expr);
    }

    fn add(own: *Sends, program: C.ProgramId) !usize {
        for (own.programs.items, 0..) |known, i| if (known == program) return i;
        try own.programs.append(own.a, program);
        return own.programs.items.len - 1;
    }

    /// What it is called when a program fails. How far a frame goes was written as a distance and not as a sum.
    fn failed(own: *const Sends, err: anyerror, column: usize) anyerror {
        switch (err) {
            error.IntegerOverflowAdd,
            error.IntegerOverflowSub,
            error.DecimalOverflow,
            error.DateOutOfRange,
            error.Unsigned64OutOfRange,
            => {},
            else => return err,
        }
        for (own.calls) |call| for (call.to) |some| if (some) |to| {
            if (column == to.bound) return error.WindowRangeOverflow;
            // Both have one scale here, and the key doesn't fit it.
            if (column == to.key and column != own.order[0]) return error.WindowRangeCast;
        };
        return err;
    }

    fn learn(own: *Sends, columns: []const C.Column, by: []const C.SortKey) !void {
        const a = own.a;
        own.lanes = try a.alloc(C.Lane, columns.len);
        for (own.lanes, columns) |*lane, column| lane.* = rows.columnType(column);
        own.keys = try a.alloc(heads.Key, own.order.len);
        for (own.keys, own.order, by[0..own.order.len]) |*key, column, sort| key.* = .{
            .column = column,
            .lane = own.lanes[column],
            .desc = sort.direction == .desc,
            .nulls_first = sort.nulls == .first,
        };
        var lent: std.ArrayList(usize) = .empty;
        defer lent.deinit(a);
        for (own.calls) |call| if (call.picks() and own.lanes[call.arg.?] == .bytes) try lent.append(a, call.arg.?);
        own.lent = try lent.toOwnedSlice(a);
        const fields = try a.alloc(C.Field, own.partition);
        defer a.free(fields);
        for (fields, own.lanes[0..own.partition]) |*field, lane| field.* = .{ .name = "", .meaning = switch (lane) {
            .boolean => .boolean,
            .int => C.Meaning.int64,
            .wide => .int128,
            .double => C.Meaning.float64,
            .bytes => .text,
        } };
        own.layout = try .init(a, fields, &.{}, &.{}, false);
    }
};

/// Rows that are solved together, by one worker.
pub const Share = struct {
    /// As many as there are workers. So whoever brings rows finds one where nobody else is.
    parts: []Part = &.{},
    /// All of them, once no more come.
    rows: ?kept.Rows = null,
    /// Beside each row what it is answered.
    answers: ?kept.Rows = null,

    /// Of a piece: the rows where it begins and where the next one does. Null where there is none before or after it.
    from: ?Mark = null,
    to: ?Mark = null,
    /// All its rows are in one partition, and that goes on both before and after it.
    whole: bool = false,
    /// What it has of the partition that goes through its beginning, and of the one that goes through its end.
    first: Edge = .{},
    last: Edge = .{},
    /// Other pieces with rows that this one reads.
    reads: std.ArrayList(*Share) = .empty,
    /// How many still read the rows of this one, itself included.
    readers: std.atomic.Value(usize) = .init(1),

    /// If it was cut: the pieces, and by chunk where its rows went.
    cuts: ?Cuts = null,
    pieces: []Share = &.{},
    moved: []?[]u32 = &.{},

    fn deinit(share: *Share, a: Allocator) void {
        for (share.parts) |*part| if (part.rows) |*some| some.deinit();
        a.free(share.parts);
        if (share.answers) |*some| some.deinit();
        share.first.deinit(a);
        share.last.deinit(a);
        share.reads.deinit(a);
        for (share.pieces) |*piece| piece.deinit(a);
        a.free(share.pieces);
        if (share.cuts) |*cuts| cuts.deinit(a);
        for (share.moved) |moved| if (moved) |some| a.free(some);
        a.free(share.moved);
        if (share.rows) |*some| some.deinit();
    }

    fn add(share: *Share, s: *WindowStore, input: C.Tile, columns: []const C.Column, lanes: rows.Lanes, names: []u32) !void {
        const part = share.claim();
        defer part.busy.store(false, .release);
        if (part.rows == null) {
            part.rows = try .init(s.a, s.sends.lanes, s.sizes.sent_shift);
            part.rows.?.names = &s.names;
        }
        try part.rows.?.append(input, columns, lanes, names);
    }

    /// One less reads its rows. The last one gives them back.
    fn letGo(share: *Share) void {
        if (share.readers.fetchSub(1, .acq_rel) > 1) return;
        const all = &share.rows.?;
        for (0..all.chunks.items.len) |chunk| all.giveBack(chunk);
        share.first.letGo(all.a);
        share.last.letGo(all.a);
    }

    fn claim(share: *Share) *Part {
        while (true) for (share.parts) |*part| {
            if (part.busy.cmpxchgStrong(false, true, .acquire, .monotonic) == null) return part;
        };
    }
};

const Part = struct { busy: std.atomic.Value(bool) = .init(false), rows: ?kept.Rows = null };

/// Where a row belongs among others: by partition, then by the window's order, then by its place in the input. If two
/// have the same hash or the same head, what they were made of can still differ.
const Mark = struct {
    hash: u64,
    head: u64,
    /// The run that the row is in, in the order of the input, and its place in the chunk.
    at: u64,
    of: *const kept.Rows,
    row: u32,

    const Exact = struct { hash: bool, head: bool };

    fn order(a: Mark, b: Mark, sends: *const Sends, exact: Exact) std.math.Order {
        if (a.hash != b.hash) return std.math.order(a.hash, b.hash);
        if (!exact.hash) {
            const found = a.partitionOrder(b, sends);
            if (found != .eq) return found;
        }
        if (a.head != b.head) return std.math.order(a.head, b.head);
        if (!exact.head) {
            const found = heads.order(sends.keys, a.of, a.row, b.of, b.row);
            if (found != .eq) return found;
        }
        return std.math.order(a.at, b.at);
    }

    fn partitionOrder(a: Mark, b: Mark, sends: *const Sends) std.math.Order {
        return for (0..sends.partition) |column| {
            const found = rows.order(a.of.value(column, a.row), b.of.value(column, b.row), false, true);
            if (found != .eq) break found;
        } else .eq;
    }

    fn both(a: Mark) u128 {
        return @as(u128, a.hash) << 64 | a.head;
    }
};

/// The rows where the pieces of a share begin, without the first piece.
const Cuts = struct {
    /// Copies of them.
    rows: kept.Rows,
    marks: []Mark,
    /// By cut, for the search: its hash and head.
    both: []u128,
    exact: Mark.Exact,
    /// The runs of the share by the chunk they lie in, each with its number in the order of the input.
    runs: []Placed,

    const Placed = struct {
        chunk: u32,
        place: u32,
        len: u32,
        rank: u32,

        fn before(_: void, a: Placed, b: Placed) bool {
            return if (a.chunk == b.chunk) a.place < b.place else a.chunk < b.chunk;
        }
        fn beforeChunk(chunk: usize, a: Placed) bool {
            return a.chunk < chunk;
        }
    };

    fn deinit(cuts: *Cuts, a: Allocator) void {
        cuts.rows.deinit();
        a.free(cuts.marks);
        a.free(cuts.both);
        a.free(cuts.runs);
    }

    /// How many cuts have less than each of these rows by hash and head. All rows take a step of the search before any
    /// takes the next one: which way a row goes can't be guessed, so there must be no branch on it.
    fn countLess(cuts: *const Cuts, hashes: []const u64, items: []const heads.Item, counts: []u32) void {
        @memset(counts, 0);
        var left: u32 = @intCast(cuts.both.len);
        while (left > 0) {
            const half = (left + 1) / 2;
            for (counts, hashes, items) |*from, hash, item| {
                const less = cuts.both[from.* + half - 1] < (@as(u128, hash) << 64 | item.head);
                from.* += half & (0 -% @as(u32, @intFromBool(less)));
            }
            left -= half;
        }
    }

    /// Which piece a row belongs to: the one that begins with the last cut that doesn't come after it. So many cuts
    /// have less by hash and head.
    fn pieceOf(cuts: *const Cuts, sends: *const Sends, row: Mark, less: u32) usize {
        const wanted = row.both();
        var from: usize = less;
        if (from == cuts.both.len or cuts.both[from] != wanted) return from;
        shapes.mark(.window_cut_by_value, 1);
        var to = std.sort.upperBound(u128, cuts.both, wanted, orderOf);
        while (from < to) {
            const middle = from + (to - from) / 2;
            if (cuts.marks[middle].order(row, sends, cuts.exact) == .gt) to = middle else from = middle + 1;
        }
        return from;
    }

    fn orderOf(x: u128, y: u128) std.math.Order {
        return std.math.order(x, y);
    }
};

/// What a piece has of a partition that others have rows of too.
const Edge = struct {
    own: frames.Part = .{},
    /// All of the partition, and which part of it this is.
    line: ?*const frames.Line = null,
    at: usize = 0,

    /// What the rows come to stays: others take that without reading them.
    fn letGo(edge: *Edge, a: Allocator) void {
        a.free(edge.own.order);
        edge.own.order = &.{};
        a.free(edge.own.begins);
        edge.own.begins = &.{};
    }

    fn deinit(edge: *Edge, a: Allocator) void {
        edge.letGo(a);
        for (edge.own.own) |*own| if (own.*) |*one| one.deinit(a);
        a.free(edge.own.own);
        edge.* = .{};
    }
};

pub const WindowStore = struct {
    const Reply = stage.Reply(@This());

    a: Allocator,
    order: []const C.SortKey,
    sizes: Sizes,
    evaluator: C.Evaluator,
    /// The columns of the input that come out too.
    kept: []const usize,
    added: C.Schema,
    workers: []Worker = &.{},

    lock: std.Io.Mutex = .init,
    /// What travels is known, for all workers to read.
    learned: std.atomic.Value(bool) = .init(false),
    sends: Sends,
    /// Chunks of sent rows are numbered through all shares and pieces.
    names: std.atomic.Value(u32) = .init(0),
    shares: []Share = &.{},

    /// The workers go through one list at a time. Whoever is through last says what comes next.
    round: enum { collect, split, measure, solve } = .collect,
    todo: std.ArrayList(*Share) = .empty,
    chunks: std.ArrayList(struct { share: *Share, chunk: u32 }) = .empty,
    next: std.atomic.Value(usize) = .init(0),
    busy: std.atomic.Value(usize) = .init(0),
    /// What this round has cut.
    cut: std.ArrayList(*Share) = .empty,
    /// Partitions that lie in several pieces.
    lines: std.ArrayList(*frames.Line) = .empty,

    /// Every share has its answers.
    solved: bool = false,
    sealed: ?Sealed = null,

    pub fn deinit(s: *WindowStore) void {
        const a = s.a;
        for (s.workers) |*w| {
            w.kept.deinit();
            for (w.links.items) |some| a.free(some);
            w.links.deinit(a);
            w.scratch.deinit();
        }
        a.free(s.workers);
        for (s.shares) |*share| share.deinit(a);
        a.free(s.shares);
        for (s.lines.items) |line| {
            a.free(line.parts);
            a.free(line.first);
            a.destroy(line);
        }
        s.lines.deinit(a);
        s.cut.deinit(a);
        s.chunks.deinit(a);
        s.todo.deinit(a);
        s.sends.deinit();
        if (s.sealed) |*sealed| sealed.deinit(a);
        a.destroy(s);
    }

    /// Let as many workers bring rows as there will be.
    fn open(s: *WindowStore, all: []Share, workers: usize) !void {
        for (all) |*share| {
            share.parts = try s.a.alloc(Part, workers);
            @memset(share.parts, .{});
        }
    }

    fn learn(s: *WindowStore, columns: []const C.Column) !void {
        if (s.learned.load(.acquire)) return;
        s.lock.lockUncancelable(lock_io);
        defer s.lock.unlock(lock_io);
        if (s.learned.load(.monotonic)) return;
        try s.sends.learn(columns, s.order);
        s.learned.store(true, .release);
    }

    fn toDo(s: *const WindowStore) usize {
        return if (s.round == .split) s.chunks.items.len else s.todo.items.len;
    }

    /// Nobody is at work any more. Is there another round?
    fn advance(s: *WindowStore) !bool {
        const a = s.a;
        switch (s.round) {
            .collect => {
                if (s.cut.items.len > 0) {
                    s.chunks.clearRetainingCapacity();
                    for (s.cut.items) |share| for (0..share.rows.?.chunks.items.len) |chunk|
                        try s.chunks.append(a, .{ .share = share, .chunk = @intCast(chunk) });
                    s.round = .split;
                } else {
                    s.todo.clearRetainingCapacity();
                    for (s.shares) |*share| if (share.pieces.len > 0) try s.leaves(share);
                    if (s.todo.items.len == 0) return false;
                    s.round = .measure;
                }
            },
            .split => {
                s.todo.clearRetainingCapacity();
                for (s.cut.items) |share| for (share.pieces) |*piece| try s.todo.append(a, piece);
                s.cut.clearRetainingCapacity();
                s.round = .collect;
            },
            .measure => {
                for (s.shares) |*share| if (share.pieces.len > 0) {
                    s.todo.clearRetainingCapacity();
                    try s.leaves(share);
                    try s.lineUp(s.todo.items);
                };
                s.todo.clearRetainingCapacity();
                for (s.shares) |*share| if (share.pieces.len > 0) try s.leaves(share);
                s.round = .solve;
            },
            .solve => return false,
        }
        s.next.store(0, .monotonic);
        s.busy.store(s.workers.len, .monotonic);
        return true;
    }

    /// The pieces of a share that weren't cut again, in order.
    fn leaves(s: *WindowStore, share: *Share) !void {
        if (share.pieces.len == 0) return s.todo.append(s.a, share);
        for (share.pieces) |*piece| try s.leaves(piece);
    }

    /// Make a line of each partition that lies in several of these pieces. They are all pieces of a share.
    fn lineUp(s: *WindowStore, pieces: []const *Share) !void {
        // The last partition of this one goes on in the next.
        var from: usize = 0;
        for (pieces, 0..) |piece, i| {
            if (piece.from != null and !piece.whole) try s.lineOf(pieces[from .. i + 1]);
            if (!piece.whole) from = i;
        }
    }

    /// The same for one partition: the last one of the first of these pieces, and the first one of the last.
    fn lineOf(s: *WindowStore, pieces: []const *Share) !void {
        const a = s.a;
        const parts = try a.alloc(frames.Part, pieces.len);
        const line = line: {
            errdefer a.free(parts);
            try s.lines.ensureUnusedCapacity(a, 1);
            break :line try a.create(frames.Line);
        };
        s.lines.appendAssumeCapacity(line);
        for (pieces, parts, 0..) |piece, *part, i| {
            const edge = if (i == 0) &piece.last else &piece.first;
            part.* = edge.own;
            edge.line = line;
            edge.at = i;
        }
        const len = frames.settle(parts, s.sends.keys, s.sends.peers);
        line.* = .{ .parts = parts, .len = len };
        const calls = s.sends.calls;
        const first = try a.alloc([2]u64, parts.len * calls.len);
        line.first = first;
        for (pieces, 0..) |piece, i| for (calls, first[i * calls.len ..][0..calls.len]) |*call, *places| {
            const span: frames.Span = .of(call, line, i);
            places.* = .{ span.lo[0], span.hi[0] };
            for (frames.reads(call, line, i, span)) |some| {
                const between = some orelse continue;
                for (pieces[between[0] .. between[1] + 1]) |other| {
                    if (other == piece or other.rows == null) continue;
                    if (std.mem.indexOfScalar(*Share, piece.reads.items, other) != null) continue;
                    try piece.reads.append(a, other);
                    _ = other.readers.fetchAdd(1, .monotonic);
                }
            }
        };
    }

    pub fn seal(s: *WindowStore) !C.Outcome {
        std.debug.assert(s.solved);
        for (s.workers) |*w| w.scratch.release();
        s.sealed = try .init(s);
        return .{ .sealed = .{ .groups = s.sealed.?.table() } };
    }

    pub const Worker = struct {
        step: *WindowStore,
        kept: kept.Rows,
        /// By chunk of what is kept: for each row the name of what was sent of it.
        links: std.ArrayList([]u32) = .empty,
        scratch: Scratch,

        pub fn tile(w: *Worker, input: C.Tile) !Reply {
            const s = w.step;
            w.scratch.clear();
            const a = w.scratch.allocator();
            const lanes = try a.alloc(u32, input.len);
            var from: usize = 0;
            const some = rows.nextBlock(input, &from, lanes) orelse return .{};
            const n = some.each.len;
            const columns = try a.alloc(C.Column, s.sends.programs.items.len);
            for (columns, s.sends.programs.items, 0..) |*column, program, i|
                column.* = s.evaluator.eval(program, input, .{ .allocator = a, .bytes = 0 }) catch |err|
                    return w.failed(input, i, err);
            try s.learn(columns);

            const names = try a.alloc(u32, n);
            if (s.shares.len == 1) {
                try s.shares[0].add(s, input, columns, some, names);
            } else {
                const hashes = try a.alloc(u64, n);
                rows.hash(.{ .columns = columns[0..s.sends.partition] }, some.indices(), .equal, hashes, null);
                const to = try a.alloc(u32, n);
                for (to, hashes) |*share, hash| share.* = @intCast(groups.Part.shareOf(hash, s.shares.len));
                try w.send(s.shares, input, columns, some, to, names);
            }
            const numbers = try a.alloc(u32, n);
            const stay = try a.alloc(C.Column, s.kept.len);
            for (stay, s.kept) |*column, slot| column.* = input.columns[slot];
            try w.kept.append(input, stay, some, numbers);
            while (w.links.items.len < w.kept.chunks.items.len) {
                try w.links.ensureUnusedCapacity(s.a, 1);
                const room = w.kept.chunks.items[w.links.items.len].room;
                w.links.appendAssumeCapacity(try s.a.alloc(u32, room));
            }
            for (numbers, names) |row, name| w.links.items[row >> kept_shift][row & (1 << kept_shift) - 1] = name;
            return .{};
        }

        /// Program `n` is the first that can't be worked out for this tile. What the query fails with is what fails in the
        /// first row, in whatever program that is. Otherwise it would depend on how long the tiles are.
        noinline fn failed(w: *Worker, input: C.Tile, n: usize, err: anyerror) anyerror {
            switch (err) {
                error.OutOfMemory, error.Canceled, error.ColumnNotRead => return err,
                else => {},
            }
            const sends = &w.step.sends;
            const lease: C.Lease = .{ .allocator = w.scratch.allocator(), .bytes = 0 };
            var first: ?C.Failure = null;
            var by = n;
            for (sends.programs.items[n..], n..) |program, i| {
                const found = try w.step.evaluator.firstFailure(program, input, lease) orelse continue;
                if (first) |one| if (found.row >= one.row) continue;
                first = found;
                by = i;
            }
            return sends.failed(if (first) |one| one.err else err, by);
        }

        /// Give each row to one of `all`, and say what it is called there.
        fn send(
            w: *Worker,
            all: []Share,
            input: C.Tile,
            columns: []const C.Column,
            some: rows.Lanes,
            to: []const u32,
            names: []u32,
        ) !void {
            const a = w.scratch.allocator();
            const n = some.each.len;
            const ends = try a.alloc(u32, all.len);
            defer a.free(ends);
            const order = try a.alloc(u32, n);
            defer a.free(order);
            const lanes = try a.alloc(u32, n);
            defer a.free(lanes);
            const names_there = try a.alloc(u32, n);
            defer a.free(names_there);
            @memset(ends, 0);
            for (to) |share| ends[share] += 1;
            var sum: u32 = 0;
            for (ends) |*end| {
                sum += end.*;
                end.* = sum;
            }
            var i = n;
            while (i > 0) {
                i -= 1;
                const end = &ends[to[i]];
                end.* -= 1;
                order[end.*] = @intCast(i);
                lanes[end.*] = some.each[i];
            }
            for (all, 0..) |*share, k| {
                const from = ends[k];
                const end = if (k + 1 < all.len) ends[k + 1] else n;
                if (from < end) try share.add(w.step, input, columns, .of(lanes[from..end]), names_there[from..end]);
            }
            for (order, names_there) |place, name| names[place] = name;
        }

        pub fn drain(w: *Worker) !C.Drained {
            const s = w.step;
            while (true) {
                const n = s.next.fetchAdd(1, .monotonic);
                if (n >= s.toDo()) break;
                w.scratch.clear();
                switch (s.round) {
                    .collect => try w.collect(s.todo.items[n]),
                    .split => try w.split(s.chunks.items[n].share, s.chunks.items[n].chunk),
                    .measure => try w.measure(s.todo.items[n]),
                    .solve => try w.solve(s.todo.items[n]),
                }
            }
            if (s.busy.fetchSub(1, .acq_rel) > 1) return .done;
            if (try s.advance()) return .again;
            s.solved = true;
            return .done;
        }

        fn collect(w: *Worker, share: *Share) !void {
            const s = w.step;
            const a = w.scratch.allocator();
            var n: usize = 0;
            const parts = try a.alloc(kept.Rows, share.parts.len);
            for (share.parts) |*part| if (part.rows) |some| {
                parts[n] = some;
                n += 1;
            };
            if (n == 0) return;
            share.rows = try .together(parts[0..n]);
            // They are empty now, and only their own lists are left to free.
            for (parts[0..n]) |*part| part.deinit();
            share.rows.?.lendTexts(s.sends.lent);
            for (share.parts) |*part| part.rows = null;
            s.a.free(share.parts);
            share.parts = &.{};
            if (share.rows.?.len > s.sizes.most_rows) return w.cut(share);
            if (share.from == null and share.to == null) return w.solve(share);
        }

        /// Find rows that cut a share into pieces of about the same size.
        fn cut(w: *Worker, share: *Share) !void {
            const s = w.step;
            const sends = &s.sends;
            const a = w.scratch.allocator();
            const all = &share.rows.?;
            shapes.mark(.window_cut, all.len);
            const pieces = std.math.clamp(all.len / s.sizes.piece_rows + 1, 2, s.sizes.most_pieces);
            const exact: Mark.Exact = .{
                .hash = sends.partition == 0 or sends.partition == 1 and !all.columns[0].nulls and switch (sends.lanes[0]) {
                    .boolean, .int, .double => true,
                    .wide, .bytes => false,
                },
                .head = heads.sayAll(all, sends.keys),
            };

            // One row from each of so many stretches of the input, not always the same one, or rows that repeat could
            // all be picked from one spot.
            const picked = try a.alloc(Mark, @min(pieces * samples, all.len));
            const items = try a.alloc(heads.Item, picked.len);
            var random: std.Random.DefaultPrng = .init(all.len);
            var run: usize = 0;
            var before: usize = 0;
            for (picked, items, 0..) |*mark, *item, i| {
                const from = i * all.len / picked.len;
                const to = (i + 1) * all.len / picked.len;
                const n = from + random.random().uintLessThan(usize, to - from);
                while (n - before >= all.runs.items[run].len) : (run += 1) before += all.runs.items[run].len;
                const place = all.runs.items[run].place + n - before;
                item.row = all.number(all.runs.items[run].chunk, place);
                item.head = 0;
                mark.* = .{ .hash = 0, .head = 0, .at = @as(u64, run) << 32 | place, .of = all, .row = item.row };
            }
            if (sends.keys.len > 0) heads.fill(all, sends.keys[0], items);
            const numbers = try a.alloc(u32, picked.len);
            for (picked, items, numbers) |*mark, item, *number| {
                mark.head = item.head;
                number.* = item.row;
            }
            if (sends.partition > 0) {
                const hashes = try a.alloc(u64, picked.len);
                const tile_ = try all.gather(a, numbers);
                rows.hash(.{ .columns = tile_.columns[0..sends.partition] }, .{ .range = .{ .start = 0, .len = picked.len } }, .equal, hashes, null);
                for (picked, hashes) |*mark, hash| mark.hash = hash;
            }
            const By = struct {
                sends: *const Sends,
                exact: Mark.Exact,
                fn earlier(by: @This(), x: Mark, y: Mark) bool {
                    return x.order(y, by.sends, by.exact) == .lt;
                }
            };
            std.mem.sortUnstable(Mark, picked, By{ .sends = sends, .exact = exact }, By.earlier);

            const count = @min(pieces, picked.len) - 1;
            const lanes = try a.alloc(u32, count);
            for (lanes, numbers[0..count], 1..) |*lane, *number, i| {
                lane.* = @intCast(i - 1);
                number.* = picked[i * picked.len / (count + 1)].row;
            }
            const copied: kept.Rows = try .init(s.a, sends.lanes, s.sizes.sent_shift);
            share.cuts = .{ .rows = copied, .marks = &.{}, .both = &.{}, .runs = &.{}, .exact = exact };
            const cuts = &share.cuts.?;
            cuts.marks = try s.a.alloc(Mark, count);
            cuts.both = try s.a.alloc(u128, count);
            const copies = try all.gather(a, numbers[0..count]);
            const names = try a.alloc(u32, count);
            try cuts.rows.append(copies, copies.columns, .of(lanes), names);
            for (cuts.marks, cuts.both, names, 1..) |*mark, *both, name, i| {
                mark.* = picked[i * picked.len / (count + 1)];
                mark.of = &cuts.rows;
                mark.row = name;
                both.* = mark.both();
            }
            cuts.runs = try s.a.alloc(Cuts.Placed, all.runs.items.len);
            for (cuts.runs, all.runs.items, 0..) |*placed, one, rank|
                placed.* = .{ .chunk = one.chunk, .place = one.place, .len = one.len, .rank = @intCast(rank) };
            std.mem.sortUnstable(Cuts.Placed, cuts.runs, {}, Cuts.Placed.before);

            share.moved = try s.a.alloc(?[]u32, all.chunks.items.len);
            @memset(share.moved, null);
            share.pieces = try s.a.alloc(Share, count + 1);
            for (share.pieces, 0..) |*piece, i| {
                piece.* = .{
                    .from = if (i > 0) cuts.marks[i - 1] else share.from,
                    .to = if (i < count) cuts.marks[i] else share.to,
                };
                if (piece.from) |from| if (piece.to) |to| {
                    piece.whole = from.hash == to.hash and from.partitionOrder(to, sends) == .eq;
                };
            }
            try s.open(share.pieces, s.workers.len);
            s.lock.lockUncancelable(lock_io);
            defer s.lock.unlock(lock_io);
            try s.cut.append(s.a, share);
        }

        /// Give the rows of one chunk to the pieces, and give the chunk back.
        fn split(w: *Worker, share: *Share, chunk: u32) !void {
            const s = w.step;
            const sends = &s.sends;
            const a = w.scratch.allocator();
            const all = &share.rows.?;
            const cuts = &share.cuts.?;
            var lent = try all.lend(a, chunk);
            const items = try a.alloc(heads.Item, lent.len);
            for (items, 0..) |*item, place| item.* = .{ .head = 0, .row = all.number(chunk, place) };
            if (sends.keys.len > 0) heads.fill(all, sends.keys[0], items);
            const hashes = try a.alloc(u64, lent.len);
            @memset(hashes, 0);
            const range: rows.Indices = .{ .range = .{ .start = 0, .len = lent.len } };
            if (sends.partition > 0) rows.hash(.{ .columns = lent.columns[0..sends.partition] }, range, .equal, hashes, null);
            const lanes = try a.alloc(u32, lent.len);
            for (lanes, 0..) |*lane, place| lane.* = @intCast(place);
            const to = try a.alloc(u32, lent.len);
            const moved = try s.a.alloc(u32, lent.len);
            share.moved[chunk] = moved;
            cuts.countLess(hashes, items, to);

            var next = std.sort.partitionPoint(Cuts.Placed, cuts.runs, @as(usize, chunk), Cuts.Placed.beforeChunk);
            while (next < cuts.runs.len and cuts.runs[next].chunk == chunk) : (next += 1) {
                const run = cuts.runs[next];
                const from = run.place;
                const end = run.place + run.len;
                for (to[from..end], items[from..end], hashes[from..end], from..) |*piece, item, hash, place| {
                    const at = @as(u64, run.rank) << 32 | place;
                    const row: Mark = .{ .hash = hash, .head = item.head, .at = at, .of = all, .row = item.row };
                    piece.* = @intCast(cuts.pieceOf(sends, row, piece.*));
                }
                lent.segment = run.rank;
                try w.send(share.pieces, lent, lent.columns, .of(lanes[from..end]), to[from..end], moved[from..end]);
            }
            all.giveBack(chunk);
        }

        /// A share's rows by partition, in the order of the input within each.
        const Arranged = struct {
            items: []heads.Item,
            /// By partition: where its rows begin. One more says where the last one ends.
            first: []u32,
            /// The partitions that go through the beginning and the end of a piece.
            from: ?u32 = null,
            to: ?u32 = null,

            fn of(by: Arranged, partition: usize) []heads.Item {
                return by.items[by.first[partition]..by.first[partition + 1]];
            }
        };

        /// With the heads of the window's order, if any answer depends on it.
        fn arrange(w: *Worker, share: *const Share) !Arranged {
            const s = w.step;
            const sends = &s.sends;
            const a = w.scratch.allocator();
            const all = &share.rows.?;
            const items = try a.alloc(heads.Item, all.len);
            var n: usize = 0;
            for (all.runs.items) |run| for (items[n..][0..run.len], run.place..) |*item, place| {
                item.* = .{ .head = 0, .row = all.number(run.chunk, place) };
            } else {
                n += run.len;
            };
            if (sends.keys.len > 0) heads.fill(all, sends.keys[0], items);
            if (sends.partition == 0 or share.whole) {
                shapes.mark(.window_one_partition, items.len);
                const first = try a.dupe(u32, &.{ 0, @intCast(items.len) });
                return .{ .items = items, .first = first, .from = if (share.from != null) 0 else null, .to = if (share.to != null) 0 else null };
            }
            shapes.mark(.window_many_partitions, items.len);

            const of = try a.alloc(u32, all.len);
            var found: groups.Part = .init(a, &sends.layout.?);
            defer found.deinit();
            var buffer: [rows.block]u32 = undefined;
            var hashes: [rows.block]u64 = undefined;
            n = 0;
            for (all.runs.items, 0..) |run, i| {
                var lent = try all.lend(a, run.chunk);
                lent.segment = i;
                const keys = lent.columns[0..sends.partition];
                var done: u32 = 0;
                while (done < run.len) {
                    const count = @min(rows.block, run.len - done);
                    for (buffer[0..count], run.place + done..) |*lane, place| lane.* = @intCast(place);
                    const lanes: rows.Lanes = .of(buffer[0..count]);
                    rows.hash(.{ .columns = keys }, lanes.indices(), .equal, hashes[0..count], null);
                    try found.findAll(keys, lent, lanes, hashes[0..count], of[n..][0..count]);
                    done += count;
                    n += count;
                }
            }
            const ends = [_]?u32{ try partitionOf(a, &found, sends, share.from), try partitionOf(a, &found, sends, share.to) };
            const first = try a.alloc(u32, found.len() + 1);
            @memset(first, 0);
            for (of) |partition| first[partition] += 1;
            var sum: u32 = 0;
            for (first) |*end| {
                sum += end.*;
                end.* = sum;
            }
            const sorted = try a.alloc(heads.Item, items.len);
            var i = items.len;
            while (i > 0) {
                i -= 1;
                const end = &first[of[i]];
                end.* -= 1;
                sorted[end.*] = items[i];
            }
            a.free(items);
            return .{ .items = sorted, .first = first, .from = ends[0], .to = ends[1] };
        }

        /// The partition of a cut. There may be no row of it here, and then it is an empty one.
        fn partitionOf(a: Allocator, found: *groups.Part, sends: *const Sends, at: ?Mark) !?u32 {
            const mark = at orelse return null;
            const lent = try mark.of.gather(a, &.{mark.row});
            const key: groups.Part.Lent = .{ .row = .{ .columns = lent.columns[0..sends.partition], .lane = 0 } };
            return try found.find(key, mark.hash, .{ .segment = 0, .row = 0 });
        }

        fn measure(w: *Worker, share: *Share) !void {
            if (share.rows == null) return;
            const by = try w.arrange(share);
            if (by.from) |partition| try w.measureOne(share, by.of(partition), &share.first);
            if (share.whole) return;
            if (by.to) |partition| try w.measureOne(share, by.of(partition), &share.last);
        }

        fn measureOne(w: *Worker, share: *const Share, items: []heads.Item, edge: *Edge) !void {
            const s = w.step;
            if (items.len == 0) return;
            const part = &edge.own;
            part.of = &share.rows.?;
            const order = try s.a.alloc(u32, items.len);
            part.order = order;
            const begins = try s.a.alloc(u64, if (s.sends.peers) (items.len + 63) / 64 else 0);
            part.begins = begins;
            @memset(begins, 0);
            const room = try w.scratch.allocator().alloc(heads.Item, items.len);
            w.putInOrder(part.of, items, room, order, begins, 0);
            part.own = try s.a.alloc(?frames.Own, s.sends.calls.len);
            @memset(part.own, null);
            for (s.sends.calls, part.own, 0..) |*call, *own, which| own.* = try frames.ownOf(s.a, call, which, part);
        }

        /// These rows of one partition go to `order` as the window has them. From `bit` on, `begins` says which of them
        /// aren't equal to the one before, if that matters. `room` is as long as `items`.
        fn putInOrder(
            w: *const Worker,
            all: *const kept.Rows,
            items: []heads.Item,
            room: []heads.Item,
            order: []u32,
            begins: []u64,
            bit: usize,
        ) void {
            const keys = w.step.sends.keys;
            heads.sort(all, keys, items, room);
            for (order, items) |*row, item| row.* = item.row;
            if (begins.len == 0) return;
            const by_head = heads.sayAll(all, keys);
            for (items, bit..) |item, to| {
                const equal = if (to == bit) false else equal: {
                    const last = items[to - bit - 1];
                    break :equal item.head == last.head and (by_head or heads.order(keys, all, item.row, all, last.row) == .eq);
                };
                begins[to / 64] |= @as(u64, @intFromBool(!equal)) << @truncate(to);
            }
        }

        fn solve(w: *Worker, share: *Share) !void {
            const s = w.step;
            if (share.rows == null) return;
            const all = &share.rows.?;
            const a = w.scratch.allocator();
            const calls = s.sends.calls;
            share.answers = try all.beside(s.added);
            const answers = &share.answers.?;
            const is_piece = share.from != null or share.to != null;
            // The partitions that nobody else has rows of.
            if (!is_piece or !share.whole and s.sends.partition > 0) {
                const by = try w.arrange(share);
                const room = try a.alloc(heads.Item, by.items.len);
                const order = try a.alloc(u32, by.items.len);
                const begins = try a.alloc(u64, if (s.sends.peers) (by.items.len + 63) / 64 else 0);
                @memset(begins, 0);
                for (by.first[0 .. by.first.len - 1], by.first[1..], 0..) |from, to, partition| {
                    if (by.from == @as(u32, @intCast(partition)) or by.to == @as(u32, @intCast(partition))) continue;
                    w.putInOrder(all, by.items[from..to], room[from..to], order[from..to], begins, from);
                    const len = to - from;
                    const line: frames.Line = .{ .len = len, .parts = &.{
                        .{ .of = all, .order = order[from..to], .begins = begins, .bit = from, .peers_to = len },
                    } };
                    for (calls, 0..) |*call, which| try frames.answer(a, call, which, &line, 0, answers);
                }
            }
            for ([_]*const Edge{ &share.first, &share.last }) |edge| if (edge.line) |line| {
                for (calls, 0..) |*call, which| try frames.answer(a, call, which, line, edge.at, answers);
            };
            // Where a piece was cut, others hold a copy of the row.
            for (share.reads.items) |other| other.letGo();
            share.letGo();
        }
    };
};

/// All rows in the order of the input: what was kept, and behind it the answers.
const Sealed = struct {
    rows: kept.Rows,
    /// By run of `rows`: how many rows come before it.
    before: []usize,
    /// By chunk of `rows`: for each row the name of what was sent of it.
    links: [][]u32,
    /// By name of a chunk that was cut: where its rows went.
    moved: []?[]u32,
    /// A row's number is its name.
    answers: kept.Rows,
    shift: u5,

    fn init(s: *WindowStore) !Sealed {
        const a = s.a;
        var links: std.ArrayList([]u32) = .empty;
        errdefer links.deinit(a);
        for (s.workers) |*w| try links.appendSlice(a, w.links.items);
        const parts = try a.alloc(kept.Rows, s.workers.len);
        defer a.free(parts);
        for (parts, s.workers) |*part, *w| part.* = w.kept;
        const names = s.names.load(.monotonic);
        const moved = try a.alloc(?[]u32, names);
        errdefer a.free(moved);
        @memset(moved, null);
        var solved: std.ArrayList(*kept.Rows) = .empty;
        defer solved.deinit(a);
        for (s.shares) |*share| try find(a, share, moved, &solved);
        var answers = try answersOf(s, solved.items, names);
        errdefer answers.deinit();
        const before_len = blk: {
            var n: usize = 0;
            for (parts) |part| n += part.runs.items.len;
            break :blk n;
        };
        const before = try a.alloc(usize, before_len);
        errdefer a.free(before);
        const list = try links.toOwnedSlice(a);
        errdefer a.free(list);
        const all: kept.Rows = try .together(parts);
        errdefer comptime unreachable;
        for (parts, s.workers) |part, *w| {
            w.kept = part;
            w.links.clearRetainingCapacity();
        }
        var n: usize = 0;
        for (before, all.runs.items) |*to, run| {
            to.* = n;
            n += run.len;
        }
        return .{ .rows = all, .before = before, .links = list, .moved = moved, .answers = answers, .shift = s.sizes.sent_shift };
    }

    fn find(a: Allocator, share: *Share, moved: []?[]u32, solved: *std.ArrayList(*kept.Rows)) !void {
        if (share.answers) |*answers| try solved.append(a, answers);
        if (share.rows) |*all| if (share.pieces.len > 0) {
            for (all.chunks.items, share.moved) |chunk, to| moved[chunk.name] = to;
        };
        for (share.pieces) |*piece| try find(a, piece, moved, solved);
    }

    fn answersOf(s: *WindowStore, solved: []const *kept.Rows, names: u32) !kept.Rows {
        const lanes = try s.a.alloc(C.Lane, s.added.len);
        defer s.a.free(lanes);
        for (lanes, s.added) |*lane, field| lane.* = field.lane();
        return .byName(s.a, lanes, s.sizes.sent_shift, names, solved);
    }

    fn deinit(own: *Sealed, a: Allocator) void {
        own.rows.deinit();
        own.answers.deinit();
        a.free(own.before);
        for (own.links) |some| a.free(some);
        a.free(own.links);
        a.free(own.moved);
    }

    fn table(own: *const Sealed) C.GroupTable {
        return .{ .ctx = own, .len = own.rows.len, .gather = gather };
    }

    fn gather(ctx: *const anyopaque, indices: []const usize, lease: C.Lease) anyerror!C.Tile {
        const own: *const Sealed = @ptrCast(@alignCast(ctx));
        const a = lease.allocator;
        const numbers = try a.alloc(u32, indices.len);
        const names = try a.alloc(u32, indices.len);
        const runs = own.rows.runs.items;
        var run: usize = 0;
        for (indices, numbers, names) |index, *number, *name| {
            // Mostly they are asked for one after another.
            if (index < own.before[run] or index - own.before[run] >= runs[run].len) {
                run = std.sort.partitionPoint(usize, own.before, index, notAfter) - 1;
            }
            const chunk = runs[run].chunk;
            const place = runs[run].place + index - own.before[run];
            number.* = own.rows.number(chunk, place);
            var at = own.links[chunk][place];
            while (own.moved[at >> own.shift]) |to| at = to[at & (@as(u32, 1) << own.shift) - 1];
            name.* = at;
        }
        const stayed = try own.rows.gather(a, numbers);
        const answers = try own.answers.gather(a, names);
        return .{ .columns = try std.mem.concat(a, C.Column, &.{ stayed.columns, answers.columns }), .len = indices.len };
    }

    fn notAfter(index: usize, before: usize) bool {
        return before <= index;
    }
};

test {
    _ = @import("window_tests.zig");
}
