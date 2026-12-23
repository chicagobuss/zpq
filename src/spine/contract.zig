//! Shared vocabulary. Only the driver starts tasks, funds leases, retries and publishes.
//! Implementations import this file. It imports no stage, file format or SQL parser.
const std = @import("std");
pub const Id = u32;
pub const Type = enum { boolean, int, double, text };
pub const Field = struct { name: []const u8, ty: Type, nullable: bool = false };
pub const Schema = []const Field;
pub const Source = struct {
    name: []const u8,
    paths: []const []const u8 = &.{}, // empty means the single path in name
    /// Opaque validators captured by describe, borrowing from the bound query.
    /// An empty list means unversioned. Otherwise require one per path in order
    /// (one for name when paths is empty). An empty entry means unknown.
    /// Check every known validator on every open. A mismatch is SourceChanged.
    versions: []const []const u8 = &.{},
    schema: Schema,
    replayable: bool = false,
    /// The planner can overlap remote requests without interpreting paths.
    remote: bool = false,

    /// A later scan may rely on earlier results only for the same input.
    pub fn canReplayPinned(s: Source) bool {
        if (!s.replayable or s.versions.len != @max(1, s.paths.len)) return false;
        for (s.versions) |version| if (version.len == 0) return false;
        return true;
    }
};

/// root and inputs index relations. Expression IDs name immutable programs.
/// A shared relation may feed several consumers, including both sides of a join.
pub const Bound = struct {
    sources: []const Source,
    relations: []const Relation,
    evaluator: Evaluator,
    root: Id,
    pub const Relation = struct {
        inputs: []const Id,
        schema: Schema,
        /// Sources have no inputs. Joins take left then right. UNION ALL
        /// concatenates its inputs in order. All other operations are unary.
        does: union(enum) {
            /// id indexes sources. Each schema slot maps to one original
            /// source column. An empty projection still preserves row counts.
            source: struct { id: Id, columns: []const Id },
            rows: RowsPlan,
            group: Grouping,
            join: Join,
            window: WindowPlan,
            sort: SortPlan,
            union_all,
        },
    };
};

pub const Plan = struct {
    bound: *const Bound,
    attempts: []const Attempt, // enter at zero, edges point strictly forward
};
pub const Attempt = struct {
    steps: []const Step, // dependency order, IDs are indices
    phases: []const Phase,
    root: Id,
    workers: usize,
    budget: Budget,
    edges: []const Edge = &.{},
};
pub const Reason = enum { proof, capacity, duplicate_build_key, unsorted };
pub const Edge = struct { reason: Reason, target: Id };
pub const Budget = struct {
    /// Simultaneously live bytes, including retained products and in-flight I/O.
    peak: usize,
    progress_bytes: usize = 0,
};
/// Driver supplies bounded allocators backed by the query's one SharedBudget.
/// No worker may acquire more capacity by racing another worker.
pub const Lease = struct { allocator: std.mem.Allocator, bytes: usize };
pub const Run = struct { plan: *const Plan, attempt: Id = 0, published: bool = false };

/// Arms concatenate in plan order. The driver numbers their segments in that
/// order, including empty ones, so gaps cannot hold up LIMIT or error reporting.
pub const Phase = struct { arms: []const Arm, into: Id };
/// read names a source step or a product sealed by an earlier phase.
/// Arm-local projections perform bound coercions before the shared sink.
pub const Arm = struct { read: Id, steps: []const Id };

pub const Step = struct {
    relation: Id,
    /// Sealed producer step IDs in product order. Arm order wires the stream.
    inputs: []const Id,
    schema: Schema,
    op: Op,
    pub const Op = union(enum) {
        read: ReadPlan,
        rows: RowsPlan,
        group: GroupPlan,
        build: BuildPlan,
        probe: ProbePlan,
        /// Always holds and seals rows. Empty keys preserve logical input order.
        sort: SortPlan,
        /// Streams in logical order. This ends the last phase unless copying.
        limit: LimitPlan,
        window: WindowPlan,
        copy,
    };
};
/// Filter first, then evaluate projections against the surviving input lanes.
/// Empty project preserves the input. HAVING is a filter on completed groups
/// before sorting. A final projection drops hidden sort columns after the cut.
pub const RowsPlan = struct {
    filter: ?Id = null,
    project: []const Id = &.{},
};
pub const SortKey = struct {
    expr: Id,
    direction: enum { asc, desc },
    nulls: enum { first, last },
};
/// In Bound, empty keys mean no ORDER BY. In a physical sort, apply the
/// cut after ordering and before sealing. A plain sort with no keys or cut
/// materializes reusable input, including a CTE with multiple readers.
pub const SortPlan = struct {
    keys: []const SortKey = &.{},
    limit: ?usize = null,
    offset: usize = 0,
};
/// Apply once across all arms and segments. Leave both defaults when a
/// preceding sort already applied the query's LIMIT and OFFSET.
pub const LimitPlan = struct {
    limit: ?usize = null,
    offset: usize = 0,
};
/// Append results in call order. Rank compares only the order expressions.
/// A partition sum includes all peers and all other rows in the partition,
/// even when it shares a sort with rank.
pub const WindowPlan = struct {
    partition: []const Id,
    order: []const SortKey,
    calls: []const WindowCall,
};
pub const WindowCall = union(enum) { rank, partition_sum: Id };
pub const Call = struct {
    kind: enum { count, sum },
    arg: ?Id = null, // absent only for count(*)
};
/// Output columns are keys then calls, each in declaration order.
pub const Grouping = struct {
    keys: []const Id,
    calls: []const Call,

    pub fn plan(g: Grouping, loop: GroupPlan.Loop) GroupPlan {
        return .{ .keys = g.keys, .calls = g.calls, .loop = loop };
    }
};
pub const GroupPlan = struct {
    pub const Loop = union(enum) {
        general,
        coded,
        /// Checked LIMIT + OFFSET for descending counts. Seal the union of
        /// local candidates only if the wanted-th lower bound strictly beats
        /// the sum of omitted maxima. Otherwise report a failed proof.
        /// Recount with general on the same snapshot, including eligible NULLs.
        candidates: usize,
    };
    keys: []const Id,
    calls: []const Call,
    loop: Loop = .general,
};
/// Key programs see their own input. The residual sees left then right
/// before padding. The current physical join probes left and builds right.
pub const Join = struct {
    pub const Kind = enum { inner, left, semi, anti, not_in };
    kind: Kind,
    left_keys: []const Id,
    right_keys: []const Id,
    residual: ?Id = null,

    pub fn build(j: Join, unique: bool) BuildPlan {
        return .{ .keys = j.right_keys, .unique = unique };
    }

    pub fn probe(j: Join, build_id: Id) ProbePlan {
        return .{ .build = build_id, .keys = j.left_keys, .kind = j.kind, .residual = j.residual };
    }
};
pub const BuildPlan = struct { keys: []const Id, unique: bool = false };
pub const ProbePlan = struct {
    /// Probe consumes the sealed table even when its reader started early.
    build: Id,
    keys: []const Id,
    kind: Join.Kind,
    /// Evaluate on candidate pairs (probe columns then build columns) before padding.
    residual: ?Id = null,
};
pub const ReadPlan = struct {
    source: Id,
    /// Preserve the source relation's column order, including filter inputs.
    columns: []const Id,
    key: ?Id = null, // original source column, independent of projection order
    /// Raw is for identity copies with no filter or an exact constant range.
    /// For a filtered copy, lend a frame only if every row provably matches
    /// and none of the keys is NULL. Send uncertain groups through rows as tiles.
    mode: enum { decoded, codes, raw } = .decoded,
    /// Apply before the first fetch. None and constant permit an eager start.
    /// Decoded tiles still pass through the exact predicate.
    bounds: union(enum) {
        none,
        constant: struct { lower: ?i64 = null, upper: ?i64 = null }, // inclusive
        /// Wait for this producer in the read step's sealed inputs.
        after_seal: Id,
    } = .none,
    window: Window = .{},
    pressure: enum { fixed, serial_once } = .fixed,
};
pub const Window = struct {
    bytes: usize = 0,
    segments: usize = 1,
    /// The driver starts this many concurrent pump calls independent of
    /// compute parallelism. Local and CSV readers need zero.
    jobs: usize = 0,
    progress_bytes: usize = 0,
};

pub const Text = []const u8;
pub const Plain = union(enum) {
    boolean: []const bool,
    int: []const i64,
    double: []const f64,
    text: []const Text,
};
/// Codes are local to these values. Equal keys can have different codes.
pub const Dictionary = struct {
    values: Plain,
    codes: []const u32,
    /// Within this pinned source and column only. Null scopes the dictionary
    /// to one offer. Never identify a dictionary by a recycled buffer address.
    id: ?u64 = null,
};
pub const Column = struct {
    /// Set bits are present. Empty means all present. Never read an absent lane.
    valid: []const u64 = &.{},
    data: union(enum) {
        boolean: []const bool,
        int: []const i64,
        double: []const f64,
        text: []const Text,
        dictionary: Dictionary,
    },
};
/// Logical order is independent of completion. Pairs follow build input order.
pub const Position = struct {
    segment: u64,
    row: u64,

    /// Break ties for stable output only. SQL rank peers ignore this order.
    pub fn before(a: Position, b: Position) bool {
        return if (a.segment == b.segment) a.row < b.row else a.segment < b.segment;
    }
};
pub const Tile = struct {
    columns: []const Column,
    len: usize,
    /// Driver stamps the phase-wide segment before the first take, including
    /// the arm offset. Streaming steps preserve it. A tile never spans segments.
    segment: u64 = 0,
    /// Offset within this segment, including masked lanes. Fanout assigns
    /// consecutive output ordinals across tiles, resumes and padded rows.
    first: u64 = 0,
    keep: []const u64 = &.{}, // empty means all kept

    pub fn position(t: Tile, lane: usize) !Position {
        std.debug.assert(lane < t.len);
        return .{ .segment = t.segment, .row = try std.math.add(u64, t.first, lane) };
    }
};
/// A compatible writer borrows the reader's descriptor to relocate chunks.
/// WORK forwards it untouched. Validate format before interpreting metadata.
/// The writer must own any bytes and metadata it retains after write returns.
pub const Frame = struct {
    ordinal: u64,
    rows: u64,
    format: []const u8 = "",
    metadata: ?*const anyopaque = null,
    bytes: []const u8 = &.{},
    chunks: []const []const u8 = &.{},
};
pub const Offer = union(enum) { tile: Tile, frame: Frame };
/// Frozen membership, shared through the last pump. A range denotes a
/// proven gapless set. The sorted form has unique keys in ascending order.
pub const Membership = union(enum) {
    range: struct { lo: i64, hi: i64 },
    sorted: []const i64,
    dense: struct { base: i64, bits: []const u64 },

    pub fn contains(m: Membership, key: i64) bool {
        return m.mayContain(key, key);
    }
    pub fn mayContain(m: Membership, lo: i64, hi: i64) bool {
        if (hi < lo) return false;
        switch (m) {
            .range => |r| return lo <= r.hi and hi >= r.lo,
            .sorted => |keys| {
                var l: usize = 0;
                var h = keys.len;
                while (l < h) {
                    const mid = l + (h - l) / 2;
                    if (keys[mid] < lo) l = mid + 1 else h = mid;
                }
                return l < keys.len and keys[l] <= hi;
            },
            .dense => |d| {
                if (hi < d.base or d.bits.len == 0) return false;
                const first: u64 = @bitCast(@max(lo, d.base) -% d.base);
                const last: u64 = @bitCast(hi -% d.base);
                if (first / 64 >= d.bits.len) return false;
                const stop = @min(d.bits.len - 1, last / 64);
                var i: usize = @intCast(first / 64);
                while (i <= stop) : (i += 1) {
                    var word = d.bits[i];
                    const full = std.math.maxInt(u64);
                    if (i == first / 64) word &= @as(u64, full) << @truncate(first);
                    if (i == last / 64) word &= @as(u64, full) >> @truncate(~last);
                    if (word != 0) return true;
                }
                return false;
            },
        }
    }
};
/// Immutable on each call. Only discard proven misses on a drop-safe edge.
/// LEFT and ANTI can bypass lookup on a miss but must preserve the probe.
pub const Feedback = struct {
    /// Only the driver sets this to release one worker. Steps report Reply.enough.
    stop: bool = false,
    lower: ?i64 = null,
    upper: ?i64 = null,
    membership: ?Membership = null,
    /// Null disables this cut. An empty string and a NULL group are distinct.
    text_keys: ?[]const Text = null,
    keep_null: bool = true,
};
/// Commit whole source tiles, including every match and LEFT pad. Source
/// tiles keep gaps masked so first + len always names the next physical row.
/// Preserve worker state and its output ordinal when resuming serially.
pub const Cursor = struct { segment: usize, row: u64 };
/// The caller's transport context is borrowed until deinit. It never enters Bound.
/// The driver resolves plan.bounds into initial feedback before starting
/// any pumps. Later feedback can only narrow these bounds.
pub const Open = *const fn (
    ctx: ?*anyopaque,
    lease: Lease,
    source: Source,
    plan: ReadPlan,
    workers: usize,
    initial: Feedback,
) anyerror!Reader;
pub const Reader = struct {
    ctx: *anyopaque,
    vtable: *const VTable,
    pub const VTable = struct {
        segment: *const fn (*anyopaque, usize, usize, u64) anyerror!bool,
        nextTile: *const fn (*anyopaque, usize, Feedback) anyerror!?Offer,
        pump: ?*const fn (*anyopaque) void = null,
        pause: *const fn (*anyopaque, bool) void,
        close: *const fn (*anyopaque) void,
        deinit: *const fn (*anyopaque) void,
    };
    /// Assign consecutive segments from zero, keeping the head active.
    /// False means past EOF. A skipped segment succeeds with zero tiles.
    /// Start at zero unless resuming a paused segment under the same
    /// object validator and size. A changed object ends the query.
    pub fn segment(r: Reader, worker: usize, n: usize, from_row: u64) !bool {
        return r.vtable.segment(r.ctx, worker, n, from_row);
    }
    /// Consume through null or close. An offer expires on this worker's next
    /// call. Copy anything retained. Other workers cannot expire this tile.
    /// On stop, release this worker's borrow and credits and return null.
    /// This is safe repeatedly, between segments, after errors and after close.
    pub fn nextTile(r: Reader, worker: usize, feedback: Feedback) !?Offer {
        return r.vtable.nextTile(r.ctx, worker, feedback);
    }
    /// One synchronous range at a time per caller. Refill on completion until
    /// EOF, pause or close. Save range errors for the worker that demands
    /// the failed input. Unused lookahead cannot fail a LIMIT. READ owns
    /// each credit until I/O completes and the last borrow ends. The head
    /// worker can claim unclaimed work under the same credits if pumps fail
    /// to start. Reserve head progress independently of lookahead.
    pub fn pump(r: Reader) void {
        if (r.vtable.pump) |f| f(r.ctx);
    }
    /// The driver sets tight before calling pause(true) once. The reader must
    /// store its pause flag with .release, and workers and pumps must load it
    /// with .acquire, or protect all accesses with the same mutex. Observing
    /// the pause then makes prior writes visible, including the driver's
    /// .monotonic tight update. Otherwise a worker could mistake null for
    /// the end of a segment and discard its unread rows.
    ///
    /// Wake all waiters, stop admitting ranges and let pumps exit. Preserve
    /// active borrows until returned. While paused, segment and nextTile
    /// release the caller's borrow and return true and null respectively.
    /// Neither reply establishes EOF. Save cursors without calling endBlock.
    /// After joining workers and pumps, call pause(false) once. Resume in
    /// segment order without lookahead or pumps. A tentative segment resumed
    /// from zero can be past EOF. A cursor at segment end yields null again.
    pub fn pause(r: Reader, on: bool) void {
        r.vtable.pause(r.ctx, on);
    }
    /// Idempotent cancellation wakes waiters without invalidating borrowed data.
    pub fn close(r: Reader) void {
        r.vtable.close(r.ctx);
    }
    /// Always close, then join pumps and workers, then deinit.
    pub fn deinit(r: Reader) void {
        r.vtable.deinit(r.ctx);
    }
};

/// The driver owns the backing lease through the last consuming step.
pub const StoredRows = struct { tiles: []const Tile };
/// A sealed table can lend selected groups in requested order without
/// materializing every row. Scratch comes from the consumer's lease.
pub const GroupTable = struct {
    ctx: *const anyopaque,
    len: usize,
    gather: *const fn (*const anyopaque, []const usize, Lease) anyerror!Tile,
};
pub const JoinTable = struct {
    rows: StoredRows,
    index: *const anyopaque, // private to build/probe
    /// Scalar WHERE NOT IN needs both facts after build filters and before
    /// removing NULLs. A set with one NULL and an empty set have no keys.
    build_empty: bool = false,
    build_has_null: bool = false,
    membership: ?Membership = null,
};
pub const Product = union(enum) { rows: StoredRows, groups: GroupTable, lookup: JoinTable };
/// A result that needs all input seals a product for a later arm to read,
/// even for a scalar aggregate on empty input. The last phase must stream.
pub const Outcome = union(enum) { sealed: Product, streamed, not_proven: Reason };

/// For take, endBlock and resumeWork, consume output synchronously before
/// acting on flow. On more the input remains borrowed across resume calls.
/// A data error is terminal. Drain has separate rules below.
pub const Reply = struct {
    /// Sticky through all downstream resumes. Finish this source tile from
    /// reserved progress space before pausing. Never replay a committed pair.
    tight: bool = false,
    /// Only the phase keeper can certify a complete ordered prefix. Name its
    /// last phase-wide segment, even if another worker made the prefix ready.
    /// No more input from that segment or later is needed. The driver takes
    /// the minimum and ignores only speculative failures beyond the prefix.
    /// Failure to deliver required output always counts.
    enough: ?u64 = null,
    output: ?Offer = null,
    flow: union(enum) { next: Feedback, more, not_proven: Reason } = .{ .next = .{} },
};
/// The binder owns immutable programs for the query lifetime. Workers may
/// call concurrently. Evaluate only kept lanes, preserving input indices.
/// A result borrows the tile and the caller's scratch until either expires.
pub const Evaluator = struct {
    ctx: *const anyopaque,
    evaluate: *const fn (*const anyopaque, Id, Tile, Lease) anyerror!Column,

    pub fn eval(e: Evaluator, program: Id, tile: Tile, scratch: Lease) !Column {
        return e.evaluate(e.ctx, program, tile, scratch);
    }
};

/// Start once per step. One worker state per worker. The driver seals the
/// phase keeper once after its final drain round.
/// products[i] is the product sealed by step.inputs[i].
/// The driver passes plan.bound.evaluator unchanged to every step.
pub const Start = *const fn (
    step: Step,
    products: []const Product,
    lease: Lease,
    workers: usize,
    evaluator: Evaluator,
) anyerror!Store;
pub const Store = struct {
    ctx: *anyopaque,
    worker: *const fn (*anyopaque, usize) Worker,
    seal: *const fn (*anyopaque) anyerror!Outcome,
    deinit: *const fn (*anyopaque) void,
};
pub const Worker = struct {
    ctx: *anyopaque,
    take: *const fn (*anyopaque, Offer) anyerror!Reply,
    resumeWork: *const fn (*anyopaque) anyerror!Reply,
    endBlock: *const fn (*anyopaque, u64) anyerror!Reply,
    /// Drain only coordinates keeper state. Return next with empty feedback,
    /// more for another round, or not_proven. Worker order cannot define row
    /// order. The driver must reject output with error.UnexpectedDrainOutput.
    /// Each round calls every keeper worker once. The driver joins all calls,
    /// then repeats the entire round if any returned more. Never wait for
    /// another worker inside drain, since calls may run serially.
    drain: *const fn (*anyopaque) anyerror!Reply,
};
/// Staged output can abort. Irreversible writes require all retryable
/// choices to be settled before the first byte.
pub const Sink = struct {
    ctx: *anyopaque,
    staged: bool,
    write: *const fn (*anyopaque, Offer) anyerror!void,
    commit: *const fn (*anyopaque) anyerror!void,
    abort: *const fn (*anyopaque) void,
};
pub const Bind = *const fn ([]const u8, Lease) anyerror!Bound;
pub const Choose = *const fn (*const Bound, Lease) anyerror!Plan;

test "a step can evaluate a bound projection without knowing its representation" {
    const Programs = struct {
        slot: usize,
        fn lookup(ctx: *const anyopaque, id: Id, tile: Tile, _: Lease) !Column {
            const self: *const @This() = @ptrCast(@alignCast(ctx));
            if (id != 42) return error.UnknownExpression;
            return tile.columns[self.slot];
        }
    };
    const programs: Programs = .{ .slot = 1 };
    const evaluator: Evaluator = .{ .ctx = &programs, .evaluate = Programs.lookup };
    const rows: RowsPlan = .{ .project = &.{42} };
    const tile: Tile = .{ .len = 1, .columns = &.{
        .{ .data = .{ .boolean = &.{true} } },
        .{ .data = .{ .int = &.{19} } },
    } };
    const scratch: Lease = .{ .allocator = std.testing.failing_allocator, .bytes = 0 };
    const column = try evaluator.eval(rows.project[0], tile, scratch);
    try std.testing.expectEqual(19, column.data.int[0]);
    try std.testing.expectError(error.UnknownExpression, evaluator.eval(0, tile, scratch));
}

test "equal sort keys keep segment order across reversed arrivals and fanout" {
    const later: Tile = .{ .columns = &.{}, .len = 1, .segment = 1 };
    var earlier: Tile = .{ .columns = &.{}, .len = 2, .segment = 0 };
    const start = try earlier.position(0);
    const tail = try earlier.position(1);
    try std.testing.expect(start.before(try later.position(0)));
    earlier.first = 2;
    const resumed = try earlier.position(0);
    try std.testing.expect(tail.before(resumed));
    try std.testing.expect(resumed.before(try later.position(0)));
    earlier.first = std.math.maxInt(u64);
    try std.testing.expectError(error.Overflow, earlier.position(1));
}

test "choosing a loop preserves bound join sides, residual and aggregate arguments" {
    const relation: Bound.Relation = .{
        .inputs = &.{ 1, 2 },
        .schema = &.{},
        .does = .{ .join = .{ .kind = .left, .left_keys = &.{7}, .right_keys = &.{9}, .residual = 11 } },
    };
    const join = relation.does.join;
    const build = join.build(false);
    const probe = join.probe(5);
    try std.testing.expectEqual(9, build.keys[0]);
    try std.testing.expectEqual(7, probe.keys[0]);
    try std.testing.expectEqual(5, probe.build);
    try std.testing.expectEqual(.left, probe.kind);
    try std.testing.expectEqual(11, probe.residual.?);

    const group: Grouping = .{ .keys = &.{3}, .calls = &.{.{ .kind = .sum, .arg = 4 }} };
    const chosen = group.plan(.coded);
    try std.testing.expect(chosen.loop == .coded);
    try std.testing.expectEqual(3, chosen.keys[0]);
    try std.testing.expectEqual(4, chosen.calls[0].arg.?);
}

test "the candidate count includes skipped ranks and the second fold is general" {
    const group: Grouping = .{ .keys = &.{1}, .calls = &.{.{ .kind = .count }} };
    const cut: SortPlan = .{ .limit = 10, .offset = 3 };
    const first = group.plan(.{ .candidates = try std.math.add(usize, cut.limit.?, cut.offset) });
    try std.testing.expectEqual(13, first.loop.candidates);
    try std.testing.expect(group.plan(.general).loop == .general);
}

test "a repeat scan needs a known version for every path" {
    var s: Source = .{ .name = "a", .schema = &.{}, .replayable = true };
    try std.testing.expect(!s.canReplayPinned());
    s.versions = &.{"v1"};
    try std.testing.expect(s.canReplayPinned());
    s.paths = &.{ "a", "b" };
    try std.testing.expect(!s.canReplayPinned());
    s.versions = &.{ "v1", "" };
    try std.testing.expect(!s.canReplayPinned());
    s.versions = &.{ "v1", "v2" };
    try std.testing.expect(s.canReplayPinned());
    s.replayable = false;
    try std.testing.expect(!s.canReplayPinned());
}
