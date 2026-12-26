//! The last step of a query that writes Parquet with several workers. Each takes in the rows of its segment by itself,
//! in the form the encoder takes them. What the segments before it have left open decides where the row groups end, so
//! these are cut under a lock, in the order of the answer, by nothing but the numbers of rows and bytes. That takes no
//! look at a value. Then a group's columns are encoded side by side by whoever has time, and one worker at a time hands
//! out the groups that are ready.
//!
//! So the file is the one that a single worker writes, which puts row after row into `ParquetSink`.
//!
//! In the middle of a segment a worker goes on with its rows, which nobody else can bring and later segments wait for. It
//! only helps to encode if there is something to do for every worker, so that no one can fill the memory with groups that
//! wait. Between two segments, and when no segment is left, workers help until there is nothing to do. So a short segment
//! is brought to its end first: a column can take longer than the rest of it, and meanwhile the others run out of
//! segments that they may begin. What waits for an earlier segment is held as it came, like in the keeper of any other
//! answer.
//!
//! A row group that is copied with another codec is recompressed right away, whenever its turn is, run by run of its
//! pages. They are only lent, so its worker stays until all runs are through, and nobody has to copy them first.
const std = @import("std");
const C = @import("../contract.zig");
const stage = @import("../stage.zig");
const typed = @import("parquet_rows.zig");
const copied = @import("parquet_copied.zig");
const encoder = @import("../../core/writer/encoder.zig");
const Scratch = @import("../../core/scratch.zig").Scratch;
const Allocator = std.mem.Allocator;

const futex_io = std.Io.Threaded.global_single_threaded.io();
const clock = @import("../../clock.zig");
const profile = @import("../../profile.zig");

/// A row group whose columns are encoded, on its way to the sink.
pub const Encoded = struct {
    pub const format = "zpq-encoded-row-group";

    rows: usize,
    columns: []const encoder.EncodedColumn,
    /// Why there are none after all. The sink says it when it's this group's turn.
    failure: ?anyerror,

    pub fn of(frame: C.Frame) ?*const Encoded {
        if (!std.mem.eql(u8, frame.format, format)) return null;
        return @ptrCast(@alignCast(frame.metadata.?));
    }

    fn retain(_: C.Frame, _: Allocator) anyerror!C.Frame {
        return error.UnexpectedFrame; // only the sink gets one, and it doesn't wait
    }
};

pub fn start(
    file: typed.File,
    lease: C.Lease,
    workers: usize,
    timed: bool,
    encode_ns: ?*u64,
    profiler: ?*profile.Profiler,
    fds: ?*copied.FdCache,
) !C.OutputKeeper {
    const a = lease.allocator;
    const store = try a.create(Store);
    errdefer a.destroy(store);
    const all = try a.alloc(Store.Worker, workers);
    for (all) |*w| w.* = .{ .store = store, .scratch = .of(a, lease.bytes, workers) };
    store.* = .{
        .a = a,
        .file = file,
        .workers = all,
        .room = lease.bytes / 2,
        .timed = timed,
        .encode_into = encode_ns,
        .profiler = profiler,
        .fds = fds,
    };
    return .{ .step = stage.running(Store, store), .nextFrame = Store.nextFrame, .wait = Store.wait, .wake = Store.wake };
}

/// Rows that one worker took in. Several groups can have a part of them.
const Piece = struct {
    rows: typed.Rows,
    /// How many still need them: whoever fills them or lets them wait, and each part of a group.
    users: usize = 1,

    fn init(a: Allocator, file: typed.File) !*Piece {
        const piece = try a.create(Piece);
        errdefer a.destroy(piece);
        piece.* = .{ .rows = try .init(a, file) };
        return piece;
    }

    fn of(part: typed.Part) *Piece {
        return @fieldParentPtr("rows", part.rows);
    }

    fn drop(piece: *Piece, a: Allocator) void {
        piece.users -= 1;
        if (piece.users == 0) piece.deinit(a);
    }

    fn deinit(piece: *Piece, a: Allocator) void {
        piece.rows.deinit();
        a.destroy(piece);
    }
};

const Group = struct {
    rows: usize = 0,
    bits: u64 = 0,
    parts: std.ArrayList(typed.Part) = .empty,
    /// Where short pieces are put together, so that thousands of them don't cost more than their rows. It lives as long
    /// as the parts that are in it.
    short: ?*Piece = null,
    /// One of each for every column.
    columns: []encoder.EncodedColumn = &.{},
    memory: []Scratch = &.{},
    /// So many columns somebody has begun, and so many aren't finished.
    begun: usize = 0,
    left: usize = 0,
    /// What the first of the columns that failed said.
    failure: ?struct { column: usize, err: anyerror } = null,
    out: Encoded = undefined,
    /// A row group that is copied as it is in its source, in `copy`.
    whole: ?C.Frame = null,
    copy: ?Scratch = null,
    /// How many bytes of pages that is.
    waits: usize = 0,
    /// Or one that is copied with another codec.
    recoded: ?*copied.Recoded = null,

    /// What fewer rows than this cost as a piece of their own is more than what they are, unless they have long texts.
    const few = 1024;

    fn deinit(g: *Group, a: Allocator) void {
        for (g.parts.items) |part| Piece.of(part).drop(a);
        g.parts.deinit(a);
        for (g.memory) |*memory| memory.deinit();
        a.free(g.memory);
        a.free(g.columns);
        if (g.copy) |*copy| copy.deinit();
        if (g.recoded) |recoded| recoded.deinit();
        a.destroy(g);
    }

    fn add(g: *Group, a: Allocator, file: typed.File, piece: *Piece, from: usize, to: usize) !void {
        try g.parts.ensureUnusedCapacity(a, 1);
        g.rows += to - from;
        const bits = piece.rows.before(to) - piece.rows.before(from);
        g.bits += bits;
        if (to - from >= few or bits >= 8 * typed.Rows.long) {
            piece.users += 1;
            return g.parts.appendAssumeCapacity(.{ .rows = &piece.rows, .from = from, .to = to });
        }
        const short = g.short orelse new: {
            g.short = try .init(a, file);
            g.short.?.users = 0;
            break :new g.short.?;
        };
        const parts = g.parts.items;
        if (parts.len == 0 or parts[parts.len - 1].rows != &short.rows) {
            short.users += 1;
            g.parts.appendAssumeCapacity(.{ .rows = &short.rows, .from = short.rows.len, .to = short.rows.len });
        }
        try short.rows.add(&piece.rows, from, to);
        g.parts.items[g.parts.items.len - 1].to = short.rows.len;
    }

    fn frame(g: *Group) C.Frame {
        if (g.whole) |whole| return whole;
        if (g.recoded) |recoded| return recoded.handedOut();
        g.out = .{ .rows = g.rows, .columns = g.columns, .failure = if (g.failure) |failure| failure.err else null };
        return .{ .rows = g.rows, .format = Encoded.format, .metadata = &g.out, .retain = Encoded.retain };
    }
};

/// A row group that is being recompressed, while its worker stays where it was lent to it.
const Lent = struct {
    row_group: *copied.Recoded,
    /// So many runs somebody has begun, and so many aren't finished.
    begun: usize = 0,
    left: usize,
    failure: ?anyerror = null,
};

const Store = struct {
    const Reply = stage.Reply(@This());

    a: Allocator,
    file: typed.File,
    workers: []Worker,
    /// So many bytes of row groups that are copied as they are may wait here for their turn, and so many do. What is
    /// written before them is in the machine's memory too until the disk has it, but in nobody's budget. If one can't
    /// be taken in, the attempt is over, so it doesn't matter that it still counts.
    room: usize,
    waiting: usize = 0,
    timed: bool = false,
    /// Where the summed encode time goes when the keeper is sealed. Null if clocks are off.
    encode_into: ?*u64 = null,
    profiler: ?*profile.Profiler = null,
    fds: ?*copied.FdCache = null,

    /// For all that follows, and for `Piece.users`.
    lock: std.Io.Mutex = .init,
    segments: std.ArrayList(Segment) = .empty,
    /// The first segment that hasn't ended. Those before it are in groups.
    head: usize = 0,
    /// Every segment has ended.
    over: bool = false,
    /// Where the next rows go.
    open: ?*Group = null,
    /// The groups that are cut, in the order of the file. Before `front` they are handed out, and before `next` all
    /// their columns are begun.
    groups: std.ArrayList(*Group) = .empty,
    front: usize = 0,
    next: usize = 0,
    /// Somebody hands out the group at `front`, or a frame that came at the right time.
    handing: bool = false,
    /// Those with runs that nobody has begun.
    lent: std.ArrayList(*Lent) = .empty,
    /// All runs of one are through.
    through: std.Io.Condition = .init,
    /// So many columns and runs nobody has begun, and whether a group is ready. Both change behind the lock. Without it
    /// they only save a worker the way there.
    jobs: std.atomic.Value(usize) = .init(0),
    ready: std.atomic.Value(bool) = .init(false),
    /// So many workers wait for something to do.
    idle: usize = 0,
    called: std.Io.Condition = .init,
    /// Rows couldn't be put into groups, and then nobody goes on with those: they may be half made.
    failed: ?anyerror = null,

    const Segment = struct {
        waiting: std.ArrayList(Waiting) = .empty,
        ended: bool = false,
    };
    const Waiting = union(enum) { rows: *Piece, whole: *Group };
    const Job = union(enum) { column: Column, run: Run };
    const Column = struct { group: *Group, column: usize };
    const Run = struct { of: *Lent, n: usize };

    /// A segment is short until it has brought so many rows, or as many as fill a piece.
    const short = 16_384;

    pub const Worker = struct {
        store: *Store,
        scratch: Scratch,
        /// The rows taken in since the last ones were handed over. All are of one segment.
        piece: ?*Piece = null,
        /// What this worker is handing out.
        hands: enum { nothing, group, frame } = .nothing,
        /// It has begun a segment that hasn't ended.
        inside: bool = false,
        /// So many rows more, and its segment isn't short.
        short_for: usize = short,
        /// This worker's encode time. Summed when the keeper is sealed.
        encode_ns: u64 = 0,

        pub fn tile(w: *Worker, input: C.Tile) !Reply {
            const s = w.store;
            if (input.columns.len != s.file.out_schema.len) return error.SchemaMismatch;
            w.inside = true;
            w.short_for -|= input.len;
            var from: usize = 0;
            while (true) {
                if (w.piece == null) w.piece = try .init(s.a, s.file);
                if (try w.piece.?.rows.fill(input, &from) == .all_in) return w.goOn();
                w.short_for = 0;
                try w.handOver(input.segment);
            }
        }

        pub fn frame(w: *Worker, input: C.Frame) !Reply {
            const s = w.store;
            w.inside = true;
            w.short_for = 0;
            try w.handOver(input.segment);
            if (try copied.Recoded.plan(s.a, input, s.file)) |row_group| {
                const group = group: {
                    errdefer row_group.deinit();
                    if (s.fds) |fds| try fds.pinFrame(input);
                    try w.recompress(row_group);
                    const group = try s.a.create(Group);
                    group.* = .{ .recoded = row_group };
                    break :group group;
                };
                try s.takeWhole(input.segment, group);
                return w.goOn();
            }
            {
                s.lock.lockUncancelable(futex_io);
                defer s.unlock();
                if (input.segment == s.head and s.open == null and s.front == s.groups.items.len and !s.handing) {
                    s.handing = true;
                    w.hands = .frame;
                    return .{ .output = .{ .frame = input }, .flow = .more };
                }
            }
            try s.takeWhole(input.segment, try s.wholeOf(input));
            return w.goOn();
        }

        /// The row group's pages are lent to this worker until it returns. So it doesn't before nobody has a run of them
        /// any more, nor can begin one, whatever goes wrong.
        fn recompress(w: *Worker, row_group: *copied.Recoded) !void {
            const s = w.store;
            var lent: Lent = .{ .row_group = row_group, .left = row_group.runs.len };
            {
                s.lock.lockUncancelable(futex_io);
                defer s.unlock();
                if (lent.left > 0) try s.lent.append(s.a, &lent);
                _ = s.jobs.fetchAdd(lent.left, .monotonic);
            }
            while (true) {
                const run = run: {
                    s.lock.lockUncancelable(futex_io);
                    defer s.unlock();
                    if (lent.begun < row_group.runs.len) break :run s.beginRun(&lent);
                    while (lent.left > 0) s.through.waitUncancelable(futex_io, &s.lock);
                    break;
                };
                w.recode(run);
            }
            const err = lent.failure orelse if (row_group.own(s.file.options.bloom_fpp)) |_| return else |err| err;
            if (err == error.OutOfMemory) return error.OutOfMemory;
            try row_group.giveUp();
        }

        /// What goes wrong is for the worker to say that has the row group.
        fn recode(w: *Worker, run: Run) void {
            const s = w.store;
            const began = if (s.timed) clock.monoNs() else 0;
            const failure: ?anyerror = failure: {
                defer w.scratch.clear();
                run.of.row_group.recode(run.n, w.scratch.allocator()) catch |err| break :failure err;
                break :failure null;
            };
            if (s.timed) {
                const ended = clock.monoNs();
                w.encode_ns += @intCast(@max(0, ended - began));
                profile.record(profile.threadOf(s.profiler, .encode), .encode, began, ended, profile.args(.{ 1, 0, 0 }));
            }
            s.lock.lockUncancelable(futex_io);
            defer s.unlock();
            const lent = run.of;
            lent.left -= 1;
            if (failure) |err| {
                if (lent.failure == null or err == error.OutOfMemory) lent.failure = err;
                const all = lent.row_group.runs.len;
                if (lent.begun < all) {
                    lent.left -= all - lent.begun;
                    _ = s.jobs.fetchSub(all - lent.begun, .monotonic);
                    lent.begun = all;
                    s.allBegun(lent);
                }
            }
            if (lent.left == 0) s.through.broadcast(futex_io);
        }

        pub fn endSegment(w: *Worker, segment: u64, _: ?C.Rest) !Reply {
            const s = w.store;
            try w.handOver(segment);
            w.inside = false;
            w.short_for = short;
            s.lock.lockUncancelable(futex_io);
            defer s.unlock();
            (try s.segmentAt(segment)).ended = true;
            try s.putInGroups();
            return .{};
        }

        pub fn more(w: *Worker) !Reply {
            return if (w.inside) w.goOn() else w.help();
        }

        /// Every segment has ended. The rows that are left make a last group, and what isn't encoded yet is now.
        pub fn drain(w: *Worker) !C.Drained {
            const s = w.store;
            {
                s.lock.lockUncancelable(futex_io);
                defer s.unlock();
                std.debug.assert(s.head == s.segments.items.len);
                s.over = true;
                try s.putInGroups();
            }
            while (true) try w.work(s.beginOne() orelse return .done);
        }

        fn handOver(w: *Worker, segment: u64) !void {
            const s = w.store;
            const piece = w.piece orelse return;
            if (piece.rows.len == 0) return; // it will do for the next rows
            s.lock.lockUncancelable(futex_io);
            defer s.unlock();
            try s.take(segment, .{ .rows = piece });
            w.piece = null;
            try s.putInGroups();
        }

        /// Hand out what's ready, do a share of what waits if there's enough for everybody and the segment isn't short,
        /// and on to the next rows.
        fn goOn(w: *Worker) !Reply {
            const s = w.store;
            if (w.hands != .nothing) w.handedOut();
            if (s.takeReady(w)) |group| return .{ .output = .{ .frame = group.frame() }, .flow = .more };
            if (w.short_for > 0 or s.jobs.load(.monotonic) < s.workers.len) return .{};
            try w.work(s.beginOne() orelse return .{});
            return .{ .flow = .more };
        }

        /// Hand out the next group if it's ready, or else encode something, until there is neither.
        fn help(w: *Worker) !Reply {
            const s = w.store;
            if (w.hands != .nothing) w.handedOut();
            while (true) {
                if (s.takeReady(w)) |group| return .{ .output = .{ .frame = group.frame() }, .flow = .more };
                if (s.jobs.load(.monotonic) == 0) return .{};
                try w.work(s.beginOne() orelse return .{});
            }
        }

        fn work(w: *Worker, job: Job) !void {
            switch (job) {
                .column => |column| try w.encode(column),
                .run => |run| w.recode(run),
            }
        }

        fn handedOut(w: *Worker) void {
            const s = w.store;
            var out: ?*Group = null;
            {
                s.lock.lockUncancelable(futex_io);
                defer s.unlock();
                if (w.hands == .group) {
                    out = s.groups.items[s.front];
                    s.waiting -= out.?.waits;
                    s.front += 1;
                    // A copied group has no columns, so perhaps nobody has looked at it since.
                    s.next = @max(s.next, s.front);
                }
                s.handing = false;
                w.hands = .nothing;
            }
            if (out) |group| group.deinit(s.a);
        }

        fn encode(w: *Worker, job: Column) !void {
            const s = w.store;
            const g = job.group;
            const began = if (s.timed) clock.monoNs() else 0;
            const failure: ?anyerror = failure: {
                defer w.scratch.clear();
                const sa = w.scratch.allocator();
                const values = try typed.encodable(sa, g.parts.items, job.column);
                g.columns[job.column] = s.file.encode(sa, g.memory[job.column].allocator(), job.column, values) catch |err|
                    if (err == error.OutOfMemory) return err else break :failure err;
                break :failure null;
            };
            if (s.timed) {
                const ended = clock.monoNs();
                w.encode_ns += @intCast(@max(0, ended - began));
                profile.record(profile.threadOf(s.profiler, .encode), .encode, began, ended, profile.args(.{ 1, g.rows, 1 }));
            }
            // With the last column its rows are no longer needed. Giving back memory can take long, so nobody waits for it.
            var parts: std.ArrayList(typed.Part) = .empty;
            defer parts.deinit(s.a);
            {
                s.lock.lockUncancelable(futex_io);
                defer s.unlock();
                if (failure) |err| if (g.failure == null or job.column < g.failure.?.column) {
                    g.failure = .{ .column = job.column, .err = err };
                };
                g.left -= 1;
                if (g.left == 0) {
                    parts = g.parts;
                    g.parts = .empty;
                    var n: usize = 0;
                    for (parts.items) |part| {
                        Piece.of(part).users -= 1;
                        if (Piece.of(part).users > 0) continue;
                        parts.items[n] = part;
                        n += 1;
                    }
                    parts.items.len = n;
                }
            }
            for (parts.items) |part| Piece.of(part).deinit(s.a);
        }
    };

    fn unlock(s: *Store) void {
        const ready = s.isReady();
        if (ready != s.ready.load(.monotonic)) s.ready.store(ready, .monotonic);
        // One is enough: it comes by here itself when it has taken something, and wakes the next if there is more.
        if (s.idle > 0 and s.hasWork()) s.called.signal(futex_io);
        s.lock.unlock(futex_io);
    }

    fn hasWork(s: *const Store) bool {
        return s.jobs.load(.monotonic) > 0 or s.isReady();
    }

    /// Nobody leaves while there is something to do. If one did, those that stay would have to do it all before anybody
    /// gets to what comes after this arm.
    fn wait(ctx: *anyopaque, over: *const std.atomic.Value(bool)) bool {
        const s: *Store = @ptrCast(@alignCast(ctx));
        s.lock.lockUncancelable(futex_io);
        defer s.lock.unlock(futex_io);
        s.idle += 1;
        defer s.idle -= 1;
        while (!s.hasWork()) {
            if (over.load(.acquire)) return false;
            s.called.waitUncancelable(futex_io, &s.lock);
        }
        return true;
    }

    /// `over` was set before, and a worker looks at it under the lock before it sleeps. So none can miss this.
    fn wake(ctx: *anyopaque) void {
        const s: *Store = @ptrCast(@alignCast(ctx));
        s.lock.lockUncancelable(futex_io);
        defer s.lock.unlock(futex_io);
        s.called.broadcast(futex_io);
    }

    fn isReady(s: *const Store) bool {
        return !s.handing and s.front < s.groups.items.len and s.groups.items[s.front].left == 0;
    }

    fn takeReady(s: *Store, w: *Worker) ?*Group {
        if (!s.ready.load(.monotonic)) return null;
        s.lock.lockUncancelable(futex_io);
        defer s.unlock();
        if (!s.isReady()) return null;
        s.handing = true;
        w.hands = .group;
        return s.groups.items[s.front];
    }

    /// The first group with a column that nobody has begun.
    fn unbegun(s: *Store) ?*Group {
        std.debug.assert(s.next >= s.front); // those before `front` are gone
        while (s.next < s.groups.items.len) : (s.next += 1) {
            const group = s.groups.items[s.next];
            if (group.begun < group.columns.len) return group;
        }
        return null;
    }

    fn beginOne(s: *Store) ?Job {
        s.lock.lockUncancelable(futex_io);
        defer s.unlock();
        // First what a worker waits for.
        if (s.lent.items.len > 0) return .{ .run = s.beginRun(s.lent.items[0]) };
        const group = s.unbegun() orelse return null;
        group.begun += 1;
        _ = s.jobs.fetchSub(1, .monotonic);
        return .{ .column = .{ .group = group, .column = group.begun - 1 } };
    }

    fn beginRun(s: *Store, lent: *Lent) Run {
        lent.begun += 1;
        _ = s.jobs.fetchSub(1, .monotonic);
        if (lent.begun == lent.row_group.runs.len) s.allBegun(lent);
        return .{ .of = lent, .n = lent.begun - 1 };
    }

    fn allBegun(s: *Store, lent: *Lent) void {
        _ = s.lent.orderedRemove(std.mem.indexOfScalar(*Lent, s.lent.items, lent).?);
    }

    fn wholeOf(s: *Store, input: C.Frame) !*Group {
        const group = try s.a.create(Group);
        group.* = .{ .copy = .init(s.a, 0), .waits = copied.pagesOf(input) };
        errdefer group.deinit(s.a);
        {
            s.lock.lockUncancelable(futex_io);
            defer s.unlock();
            // One worker alone writes them one after the other without a copy.
            if (group.waits > s.room -| s.waiting) return error.OutOfMemory;
            s.waiting += group.waits;
        }
        if (s.fds) |fds| try fds.pinFrame(input);
        group.whole = try input.retain(input, group.copy.?.allocator());
        return group;
    }

    /// From here on the store has `group`, also if this fails.
    fn takeWhole(s: *Store, segment: u64, group: *Group) !void {
        s.lock.lockUncancelable(futex_io);
        defer s.unlock();
        s.take(segment, .{ .whole = group }) catch |err| {
            group.deinit(s.a);
            return err;
        };
        try s.putInGroups();
    }

    fn segmentAt(s: *Store, segment: u64) !*Segment {
        const at = std.math.cast(usize, segment) orelse return error.Overflow;
        while (s.segments.items.len <= at) try s.segments.append(s.a, .{});
        return &s.segments.items[at];
    }

    /// What comes next in this segment. From then on it belongs to the store.
    fn take(s: *Store, segment: u64, what: Waiting) !void {
        try (try s.segmentAt(segment)).waiting.append(s.a, what);
    }

    /// Put into groups all that no earlier segment can put anything before any more.
    fn putInGroups(s: *Store) !void {
        if (s.failed) |err| return err;
        errdefer s.failed = error.OutOfMemory;
        while (s.head < s.segments.items.len) : (s.head += 1) {
            const segment = &s.segments.items[s.head];
            while (segment.waiting.items.len > 0) {
                switch (segment.waiting.items[0]) {
                    .rows => |piece| {
                        try s.cut(piece);
                        piece.drop(s.a);
                    },
                    .whole => |group| {
                        if (s.open != null) try s.close();
                        try s.groups.append(s.a, group);
                    },
                }
                _ = segment.waiting.orderedRemove(0);
            }
            segment.waiting.clearAndFree(s.a);
            if (!segment.ended) return;
        }
        if (s.over and s.open != null) try s.close();
    }

    fn cut(s: *Store, piece: *Piece) !void {
        const cuts = s.file.options.cuts;
        const bits = 8 *| cuts.bytes;
        var from: usize = 0;
        while (from < piece.rows.len) {
            if (s.open == null) {
                s.open = try s.a.create(Group);
                s.open.?.* = .{};
            }
            const group = s.open.?;
            const to = piece.rows.cut(from, cuts.rows - group.rows, bits - group.bits);
            try group.add(s.a, s.file, piece, from, to);
            if (group.rows >= cuts.rows or group.bits >= bits) try s.close();
            from = to;
        }
    }

    /// No more rows go into the open group.
    fn close(s: *Store) !void {
        const group = s.open.?;
        const n = s.file.leaves.len;
        group.columns = try s.a.alloc(encoder.EncodedColumn, n);
        group.memory = try s.a.alloc(Scratch, n);
        for (group.memory) |*memory| memory.* = .init(s.a, 0);
        group.left = n;
        try s.groups.append(s.a, group);
        _ = s.jobs.fetchAdd(n, .monotonic);
        s.open = null;
    }

    /// After the last round of draining every group is ready, and only one asks.
    fn nextFrame(ctx: *anyopaque) anyerror!?C.Frame {
        const s: *Store = @ptrCast(@alignCast(ctx));
        if (s.handing) {
            s.groups.items[s.front].deinit(s.a);
            s.front += 1;
        }
        s.handing = s.front < s.groups.items.len;
        if (!s.handing) return null;
        std.debug.assert(s.groups.items[s.front].left == 0);
        return s.groups.items[s.front].frame();
    }

    pub fn seal(s: *Store) !C.Outcome {
        std.debug.assert(s.front == s.groups.items.len and s.open == null);
        if (s.encode_into) |into| {
            var ns: u64 = 0;
            for (s.workers) |w| ns += w.encode_ns;
            into.* += ns;
        }
        return .streamed;
    }

    pub fn deinit(s: *Store) void {
        const a = s.a;
        for (s.workers) |*w| {
            if (w.piece) |piece| piece.drop(a);
            w.scratch.deinit();
        }
        a.free(s.workers);
        for (s.segments.items) |*segment| {
            for (segment.waiting.items) |waiting| switch (waiting) {
                .rows => |piece| piece.drop(a),
                .whole => |group| group.deinit(a),
            };
            segment.waiting.deinit(a);
        }
        s.segments.deinit(a);
        if (s.open) |group| group.deinit(a);
        for (s.groups.items[s.front..]) |group| group.deinit(a);
        s.groups.deinit(a);
        s.lent.deinit(a);
        a.destroy(s);
    }
};

test "keeper: no more row groups wait as copies than half of the memory has room for" {
    const t = std.testing;
    const same = struct {
        fn retain(f: C.Frame, _: Allocator) anyerror!C.Frame {
            return f;
        }
    };
    var store: Store = .{ .a = t.allocator, .file = undefined, .workers = &.{}, .room = 100 };
    defer store.groups.deinit(t.allocator);
    var w: Store.Worker = .{ .store = &store, .scratch = .init(t.allocator, 0) };
    const f: C.Frame = .{ .rows = 1, .format = "", .bytes = &(@as([60]u8, @splat(0))), .retain = same.retain };
    try store.groups.append(t.allocator, try store.wholeOf(f));
    try t.expectError(error.OutOfMemory, store.wholeOf(f));
    // The first one is written, so there is room again.
    store.handing = true;
    w.hands = .group;
    w.handedOut();
    try store.groups.append(t.allocator, try store.wholeOf(f));
    store.handing = true;
    w.hands = .group;
    w.handedOut();
    try t.expectEqual(0, store.waiting);
}
