//! Shared vocabulary. Only the driver starts tasks, funds leases, retries and publishes.
//! Implementations import this file. It imports no stage, file format or SQL parser.
//!
//! Words that stand for one thing everywhere:
//!     segment   what one worker takes at a time and reads alone: a row group, a batch of CSV, a tile of a product
//!     keeper    the step a phase ends in. It alone sees all of the phase's rows, or hands them out in order
//!     drain     once every segment is in, each worker finishes its share of what the keeper holds
//!     seal      then the keeper turns what it holds into a product that later phases read
//!     tight     memory is nearly used up. The driver sees it, pauses the reader and lets one worker finish at a time
//!     cut       something a reader may leave out. SQL's LIMIT and OFFSET go by their own names
const std = @import("std");

/// A number into one of the query's lists. Each list has a type of its own, so a step's number can't be given where a
/// relation's is asked for.
pub const SourceId = Id("Bound.sources");
pub const RelationId = Id("Bound.relations");
pub const StepId = Id("Attempt.steps");
/// A column of a source's schema. What a relation or a tile has in place n is its slot n, a plain number.
pub const ColumnId = Id("Source.schema");
/// An expression, which only the evaluator looks into.
pub const ProgramId = Id("the evaluator's programs");

fn Id(comptime list: []const u8) type {
    return enum(u32) {
        _,
        /// What it counts. Without a use in here all five would be one type.
        pub const into = list;

        /// Inline, so that a list of known numbers stays a constant and isn't one on the stack of whoever wrote it.
        pub inline fn of(n: usize) @This() {
            return @fromBackingInt(@as(u32, @intCast(n)));
        }
        pub fn index(id: @This()) usize {
            return @backingInt(id);
        }
    };
}

/// Storage lane: all `work/` ever sees. Five physical layouts in tiles and row sets.
pub const Lane = enum {
    boolean,
    int,
    wide,
    double,
    bytes,

    /// How many bytes a decoded value takes, not counting a text itself.
    pub fn width(lane: Lane) usize {
        return switch (lane) {
            .boolean => @sizeOf(bool),
            .int => @sizeOf(i64),
            .wide => @sizeOf(i128),
            .double => @sizeOf(f64),
            .bytes => @sizeOf(Text),
        };
    }
};

/// Logical SQL/Parquet meaning of a column, carried on `Field` for `read/`, `meaning/`, and `output/`.
pub const Meaning = union(enum) {
    boolean,
    int: Int,
    float: Float,
    decimal: Decimal,
    date,
    time: Clock,
    timestamp: Clock,
    int96,
    text,
    binary: Binary,
    uuid,
    interval,
    null_only,

    pub const Int = struct { bits: u8 = 64, signed: bool = true };
    pub const Float = enum { f16, f32, f64 };
    pub const Decimal = struct { precision: u8, scale: i8 };
    pub const TimeUnit = enum { millis, micros, nanos };
    pub const Clock = struct { unit: TimeUnit, utc: bool = true };
    pub const Binary = struct { fixed_len: ?u32 = null, always_base64: bool = false };

    pub const int8: Meaning = .{ .int = .{ .bits = 8, .signed = true } };
    pub const int16: Meaning = .{ .int = .{ .bits = 16, .signed = true } };
    pub const int32: Meaning = .{ .int = .{ .bits = 32, .signed = true } };
    pub const int64: Meaning = .{ .int = .{ .bits = 64, .signed = true } };
    pub const int128: Meaning = .{ .int = .{ .bits = 128, .signed = true } };
    pub const uint8: Meaning = .{ .int = .{ .bits = 8, .signed = false } };
    pub const uint16: Meaning = .{ .int = .{ .bits = 16, .signed = false } };
    pub const uint32: Meaning = .{ .int = .{ .bits = 32, .signed = false } };
    pub const uint64: Meaning = .{ .int = .{ .bits = 64, .signed = false } };
    pub const float16: Meaning = .{ .float = .f16 };
    pub const float32: Meaning = .{ .float = .f32 };
    pub const float64: Meaning = .{ .float = .f64 };
    pub const bytes: Meaning = .{ .binary = .{} };

    pub fn lane(m: Meaning) Lane {
        return switch (m) {
            .boolean, .null_only => .boolean,
            .int => |i| if (i.bits > 64 or (!i.signed and i.bits == 64)) .wide else .int,
            .float => .double,
            .decimal => |d| if (d.precision <= 18) .int else .wide,
            .date, .time, .timestamp => .int,
            .int96 => .wide,
            .text, .binary, .uuid, .interval => .bytes,
        };
    }

    pub fn eql(a: Meaning, b: Meaning) bool {
        return std.meta.eql(a, b);
    }
};

pub const Field = struct {
    name: []const u8,
    meaning: Meaning,
    nullable: bool = false,

    pub fn lane(f: Field) Lane {
        return f.meaning.lane();
    }
};
pub const Schema = []const Field;
pub const Source = struct {
    name: []const u8,
    paths: []const []const u8 = &.{}, // empty means the single path in name
    /// Opaque validators captured by describe, borrowing from the bound query.
    /// An empty list means unversioned. Otherwise require one per path in order
    /// (one for name when paths is empty). An empty entry means unknown.
    /// Check every new read against the corresponding known version, including
    /// retries. A mismatch is SourceChanged. Reusing a validated snapshot alone
    /// requires no request. On S3 pin every subsequent range with If-Match.
    versions: []const []const u8 = &.{},
    /// Immutable reader metadata captured with paths and versions by describe.
    /// Only the matching open may interpret it. Bound owns all backing storage
    /// through the last run. Keep transport and per-open state out of it.
    opened: ?*const anyopaque = null,
    schema: Schema,
    /// Columns whose type no step can handle yet, in order. Such a field has a
    /// name and a place, and its meaning is unused. The binder refuses a query
    /// that uses one, so neither steps nor readers see it.
    unsupported: []const Unsupported = &.{},
    /// Bound owns these facts and any borrowed text for the query lifetime.
    facts: ?Facts = null,
    replayable: bool = false,
    /// The planner can overlap remote requests without interpreting paths.
    remote: bool = false,

    /// `type` is what the file calls it, for the message.
    pub const Unsupported = struct { column: ColumnId, type: []const u8 };

    /// A later scan may rely on earlier results only for the same input.
    pub fn canReplayPinned(s: Source) bool {
        if (!s.replayable or s.versions.len != @max(1, s.paths.len)) return false;
        for (s.versions) |version| if (version.len == 0) return false;
        return true;
    }
};

/// Only report facts established across the whole ordered path list.
/// Missing means unknown. Column entries follow the full source schema.
pub const Facts = struct {
    rows: ?u64 = null,
    /// Row groups. A read has no more segments than that.
    segments: ?u64 = null,
    bytes: ?u64 = null,
    columns: []const ColumnFacts = &.{},
};
pub const ColumnFacts = struct {
    bytes: ?u64 = null, // stored bytes
    unpacked: ?u64 = null, // the same without compression
    null_count: ?u64 = null,
    distinct_upper: ?u64 = null, // non-NULL values
    bounds: ?Range = null, // enclosing bounds, possibly wider than the extrema
    has_nan: ?bool = null,
};

/// Programs are immutable. A shared relation may feed several consumers, including both sides of a join.
pub const Bound = struct {
    sources: []const Source,
    relations: []const Relation,
    evaluator: Evaluator,
    root: RelationId,
    pub const Relation = struct {
        inputs: []const RelationId,
        schema: Schema,
        /// Sources have no inputs. Joins take left then right. UNION ALL
        /// concatenates its inputs in order. All other operations are unary.
        does: union(enum) {
            /// Each schema slot maps to one original source column. An empty
            /// projection still preserves row counts.
            source: struct { id: SourceId, columns: []const ColumnId },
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
    steps: []const Step, // dependency order
    phases: []const Phase,
    workers: usize,
    budget: Budget,
    edges: []const Edge = &.{},
};
pub const Reason = enum { proof, capacity };
/// target indexes Plan.attempts. Of the edges for a reason the first that can
/// be used counts. same_reads promises that the target reads what this attempt
/// reads, with the same cuts, and differs only in its workers and sizes. A page
/// too large for its limit then rules it out. same_rows promises more:
/// whatever this attempt has handed out when it fails, the target hands out the
/// same rows first and in the same order, even if a file says something false
/// about itself. Only then can it go on after rows that nobody can take back.
/// If in doubt, leave either out.
pub const Edge = struct { reason: Reason, target: usize, same_reads: bool = false, same_rows: bool = false };
pub const Budget = struct {
    /// Simultaneously live bytes, including retained products and in-flight I/O.
    peak: usize,
    /// One worker, the least lease for everybody, and no way around a lack of
    /// memory. So what the attempt needs depends on the query and its files,
    /// and it succeeds at every limit from there on.
    fixed: bool = false,
};
/// What a reader or a step works with. The driver charges the allocator to one
/// query budget.
pub const Lease = struct {
    allocator: std.mem.Allocator,
    /// What a borrower takes the sizes of its buffers from. It promises
    /// nothing. Nobody may take a size from anything else that depends on the
    /// limit, or answer a lack of memory with a smaller one: what the last
    /// attempts need has to be the same at every limit.
    bytes: usize,
    /// The most rows in a tile. It is settled before anything is decoded, for
    /// the reader and all steps after it.
    rows: usize = most_rows,

    pub const most_rows = 16 << 10;
    /// What a fixed attempt lends. No other lends less, or it could succeed at
    /// a limit where the fixed one fails, and fail at a higher one.
    pub const least_bytes = 64 << 10;
    pub const least_rows = 1 << 10;
};
pub const Run = struct {
    plan: *const Plan,
    attempt: usize = 0,
    /// Rows of the answer that are out and can't be taken back. The next
    /// attempt leaves out as many from its front.
    written: u64 = 0,
    /// The sink failed inside a row or between two, so nothing can follow.
    torn: bool = false,
    /// The most memory this attempt has held at once, known when it ends.
    peak: usize = 0,
    /// The bytes a reader needs at least, if this attempt ended because it had
    /// no room for its next tile and it could tell.
    short: ?usize = null,

    /// The same, if it is more than that attempt may have in all. Then it was
    /// the page, and not what else the query holds.
    pub fn beyond(r: *const Run, attempt_: *const Attempt) ?usize {
        const bytes = r.short orelse return null;
        return if (bytes > attempt_.budget.peak) bytes else null;
    }
};

/// Arms concatenate in plan order. The driver numbers their segments in that
/// order, including empty ones, so gaps cannot hold up LIMIT or error reporting.
pub const Phase = struct {
    arms: []const Arm,
    into: StepId,
    /// What its reads of files are worth. The driver adds what its reads of
    /// products are worth, once it knows how large they are.
    workers: usize = std.math.maxInt(usize),
};
/// How many workers so much input is worth. Each costs a little: a thread, a
/// state in every step, pages of memory that nobody has touched yet. For less
/// than some decoded bytes that is more than it saves. What isn't known limits
/// nothing.
pub fn workersFor(segments: ?u64, bytes: ?u64) usize {
    const each = 2 << 20;
    const none = std.math.maxInt(u64);
    const by_bytes = if (bytes) |n| n / each + @intFromBool(n % each > 0) else none;
    return @max(1, std.math.lossyCast(usize, @min(segments orelse none, by_bytes)));
}
/// read names a source step or a product sealed by an earlier phase.
/// Arm-local projections perform bound coercions before the shared sink.
pub const Arm = struct { read: StepId, steps: []const StepId };

pub const Step = struct {
    relation: RelationId,
    /// Sealed producers in product order. Arm order wires the stream.
    inputs: []const StepId,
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
        /// Streams in logical order. This ends the last phase.
        limit: LimitPlan,
        window: WindowPlan,
    };
};
/// Filter first, then evaluate projections against the surviving input lanes.
/// Null project preserves the input; an empty slice projects zero columns. HAVING is a filter on completed groups
/// before sorting. A final projection drops hidden sort columns after LIMIT.
pub const RowsPlan = struct {
    filter: ?ProgramId = null,
    project: ?[]const ProgramId = null,
};
pub const SortKey = struct {
    expr: ProgramId,
    direction: enum { asc, desc },
    nulls: enum { first, last },
};
/// In Bound, empty keys mean no ORDER BY. In a physical sort, apply offset
/// and limit after ordering and before sealing. A plain sort with neither
/// keys nor limit materializes reusable input, including a CTE with multiple readers.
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
    partition: []const ProgramId,
    order: []const SortKey,
    calls: []const WindowCall,
};
pub const WindowCall = union(enum) { rank, partition_sum: ProgramId };
pub const Call = struct {
    kind: enum { count, sum, min, max, avg },
    arg: ?ProgramId = null, // absent only for count(*)
    filter: ?ProgramId = null,
    distinct: bool = false,
};
/// Output columns are keys then calls, each in declaration order.
pub const Grouping = struct {
    keys: []const ProgramId,
    calls: []const Call,
};
/// What a group keeps for one call, and the values that go into it.
pub const Total = struct {
    /// Integers are added up in 128 bits, so no number of rows is too many. Decimals can fill 128 bits themselves and
    /// are added up in 192. Extremes keep one value per lane (`min_*`, `max_*`).
    keep: enum {
        count,
        int,
        wide,
        double,
        min_bool,
        max_bool,
        min_int,
        max_int,
        min_wide,
        max_wide,
        min_double,
        max_double,
        min_bytes,
        max_bytes,
    },
    arg: ?ProgramId = null, // absent only for count(*)
    filter: ?ProgramId = null,
    /// Non-null for DISTINCT aggregates: deduplicate non-NULL argument values per group in this lane.
    distinct: ?Lane = null,
};
/// How one output column of a grouping is read from its kept totals.
pub const Answer = struct {
    /// Index into `GroupPlan.totals`.
    of: u32,
    /// Optional index of the non-null `count` total when `as` needs a divisor alongside `of`.
    count: ?u32 = null,
    as: union(enum) {
        itself,
        /// Floating-point mean (`sum / count`) for integers (i64/u64) and floats/doubles.
        mean,
        /// Exact rounded decimal mean (`shift` extra fractional digits, `narrow` if result precision <= 18).
        dec_mean: struct { shift: u8, narrow: bool },
    } = .itself,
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
    keys: []const ProgramId,
    /// What each group keeps (deduplicated across calls that share a total, e.g. SUM and AVG).
    totals: []const Total,
    /// One per output aggregate column. Empty defaults to 1-to-1 `.itself` on `totals`.
    answers: []const Answer = &.{},
    loop: Loop = .general,
};
/// Key programs see their own input. The residual sees left then right
/// before padding. The current physical join probes left and builds right.
pub const Join = struct {
    pub const Kind = enum { inner, left, semi, anti, not_in };
    kind: Kind,
    left_keys: []const ProgramId,
    right_keys: []const ProgramId,
    residual: ?ProgramId = null,

    pub fn build(j: Join) BuildPlan {
        return .{ .keys = j.right_keys };
    }

    pub fn probe(j: Join, table: StepId) ProbePlan {
        return .{ .build = table, .keys = j.left_keys, .kind = j.kind, .residual = j.residual };
    }
};
pub const BuildPlan = struct { keys: []const ProgramId };
pub const ProbePlan = struct {
    /// Probe consumes the sealed table even when its reader started early.
    build: StepId,
    keys: []const ProgramId,
    kind: Join.Kind,
    /// Evaluate on candidate pairs (probe columns then build columns) before padding.
    residual: ?ProgramId = null,
};
pub const ReadPlan = struct {
    source: SourceId,
    /// Preserve bound slot order.
    columns: []const ColumnId,
    cuts: []const Cut = &.{},
    /// Only set when the static column cuts together imply this exact filter.
    /// If the entire chunk passes, READ may omit these filter-only columns
    /// and mark the tile. Otherwise lend every slot for ordinary evaluation.
    filter: ?struct { program: ProgramId, only: []const ColumnId } = null,
    /// Raw is for identity copies. Forward a filtered frame only with proof
    /// of the whole predicate, including NULLs. Otherwise send tiles.
    mode: enum { decoded, codes, raw } = .decoded,
    /// Read first the segments that can hold the best values of this column,
    /// and tell the keeper what is still to come. Only for a sort with a limit
    /// that is fed by this read alone, and only where no step can fail on a
    /// row: which segments are never read must not decide whether a query
    /// fails. A reader that knows no bounds may ignore it.
    best_first: ?BestFirst = null,
    window: Window = .{},
};
pub const BestFirst = struct {
    column: ColumnId,
    direction: @FieldType(SortKey, "direction"),
    nulls: @FieldType(SortKey, "nulls"),
    /// LIMIT + OFFSET when every source row reaches this sort exactly once,
    /// otherwise null. The reader may defer speculative work beyond a
    /// promising prefix. Keep those visits in Rest and available in the same
    /// order until the keeper reports enough.
    wanted: ?usize = null,
};
pub const Window = struct {
    bytes: usize = 0,
    segments: usize = 1,
    /// The driver starts this many concurrent pump calls independent of
    /// compute parallelism. Local and CSV readers need zero.
    jobs: usize = 0,
};

pub const Text = []const u8;
/// The order of text everywhere, byte by byte. For `std.mem.sort`.
pub fn textBefore(_: void, a: Text, b: Text) bool {
    return std.mem.lessThan(u8, a, b);
}
pub const Plain = union(Lane) {
    boolean: []const bool,
    int: []const i64,
    wide: []const i128,
    double: []const f64,
    bytes: []const Text,
};
/// Codes are local to these values. Equal keys can have different codes.
pub const Dictionary = struct {
    values: Plain,
    codes: []const u32,
    /// Within this pinned source and column only. Null scopes the dictionary
    /// to one offer. Never identify a dictionary by a recycled buffer address.
    id: ?u64 = null,
};
/// The bits of a column or a tile, one for each lane. No bits at all means that every one is set.
pub fn isSet(bits: []const u64, lane: usize) bool {
    return bits.len == 0 or bits[lane / 64] >> @intCast(lane % 64) & 1 != 0;
}
pub const Column = struct {
    /// Set bits are present. Empty means all present. Never read an absent lane.
    valid: []const u64 = &.{},
    data: union(enum) {
        boolean: []const bool,
        int: []const i64,
        wide: []const i128,
        double: []const f64,
        bytes: []const Text,
        dictionary: Dictionary,
        /// A slot used only by Tile.passed_filter. Never a SQL NULL.
        omitted,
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
    /// the arm offset. Only a reader that has Reader.VTable.rest says itself
    /// where a segment stands in the input: once for each place over all of the
    /// source's files, and the same again after a pause. Streaming steps
    /// preserve it. A tile never spans segments.
    segment: u64 = 0,
    /// Offset within this segment, including masked lanes. Fanout assigns
    /// consecutive output ordinals across tiles, resumes and padded rows.
    first: u64 = 0,
    /// Empty means all lanes are kept. Excluded lanes must contain initialized values of their Zig storage type. Flat
    /// text slices must remain readable for the tile's lifetime (use ""). Regardless of valid, an excluded lane may
    /// hold an out-of-range dictionary code or a number outside its SQL type. Check keep before indexing by a code or
    /// doing anything that could fail on that lane. Excluded lanes must never affect the result or cause an error.
    keep: []const u64 = &.{},
    /// The matching rows step skips this predicate and clears the proof on use.
    passed_filter: ?ProgramId = null,

    pub fn position(t: Tile, lane: usize) !Position {
        std.debug.assert(lane < t.len);
        return .{ .segment = t.segment, .row = try std.math.add(u64, t.first, lane) };
    }
};
/// Whole rows in a form that only a writer of the same format understands.
/// WORK orders frames but never looks inside or cuts one. The writer
/// validates format before it interprets metadata.
pub const Frame = struct {
    /// The driver numbers segments through all arms, as it does for tiles.
    segment: u64 = 0,
    rows: u64,
    format: []const u8,
    metadata: ?*const anyopaque = null,
    bytes: []const u8 = &.{},
    /// A frame is only lent, like a tile. Whoever lets it wait asks for this
    /// copy, which the format provides. It keeps its segment, and all that
    /// was borrowed is then owned by the caller's arena.
    retain: *const fn (Frame, std.mem.Allocator) anyerror!Frame,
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
fn Interval(comptime T: type) type {
    return struct {
        lower: ?T = null,
        upper: ?T = null,
        lower_inclusive: bool = true,
        upper_inclusive: bool = true,
    };
}
pub const Range = union(enum) {
    int: Interval(i64),
    wide: Interval(i128),
    double: Interval(f64),
    bytes: Interval(Text),
};

/// Non-NULL values only. Borrowed key storage must outlive every reader and pump.
pub const KeySet = union(enum) {
    all,
    none,
    range: Range,
    /// Producers sort ascending and remove duplicates in the filter's total
    /// order before publication. All NaNs compare equal above +infinity.
    /// -0 equals +0. Text compares bytewise and false precedes true.
    keys: Plain,
    membership: Membership,
};

/// What a reader may leave out. A row has to pass every cut on its read,
/// including repeated columns. An empty key set selects no values.
/// Only discard proven misses on a drop-safe edge.
/// A LEFT or ANTI miss still needs its probe row. If NULL or NaN can pass,
/// excluding non-NULL or finite values alone cannot prove a chunk empty.
pub const Cut = union(enum) {
    column: struct {
        id: ColumnId,
        set: KeySet,
        keep_null: bool, // none + true means IS NULL
        /// The keys were found by reading this very column. A footer that says
        /// a chunk has none of them can only be wrong, so the values decide.
        seen: bool = false,
    },
    /// Plan only. The keys that an earlier phase will have sealed, a join
    /// table's or the candidate groups'. The driver makes it a column cut
    /// before it opens the reader.
    keys_of: struct { producer: StepId, column: ColumnId },
};

/// What the segments after one can hold at best, by their footers, also those
/// that other workers are in or through with: a column of one row, in the order
/// of ReadPlan.best_first. Null says nothing is known. A NULL in it says that a
/// NULL is the best there can be, so with NULLs last not one value is left. A
/// footer can be incorrect, so this counts only together with every segment
/// before it. It lives as long as the reader.
pub const Rest = struct { best: ?Column = null };

pub const Feedback = struct {
    /// Only the driver sets this to release one worker. Steps report Reply.enough.
    stop: bool = false,
};
/// The next physical row of this reader's segment. Advance only after
/// consuming the whole offer, including every match and LEFT pad. Use
/// first + len for masked tiles too.
pub const Cursor = struct { segment: usize, row: u64 };
/// The caller's transport context is borrowed until deinit. It never enters Bound.
/// The driver resolves plan.cuts before opening the reader. The resolved
/// cuts stay immutable through deinit, including all workers and pumps.
pub const Open = *const fn (
    ctx: ?*anyopaque,
    lease: Lease,
    source: Source,
    plan: ReadPlan,
    workers: usize,
    initial: []const Cut,
) anyerror!Reader;
pub const Reader = struct {
    ctx: *anyopaque,
    vtable: *const VTable,
    /// So many visits, the first ones, look sufficient for BestFirst.wanted by
    /// their footers. It is positive, counts in this arm's visiting order, and
    /// is a hint, not a promise about the answer: a footer can be incorrect.
    /// Until all of them are through, the driver starts none after them, and
    /// the reader fetches none of their data ahead of time. Then the others
    /// follow as usual if the keeper still needs them. Null is no hint.
    promising: ?usize = null,
    pub const VTable = struct {
        segment: *const fn (*anyopaque, usize, usize, u64) anyerror!bool,
        nextTile: *const fn (*anyopaque, usize, Feedback) anyerror!?Offer,
        pump: ?*const fn (*anyopaque) void = null,
        pause: *const fn (*anyopaque, bool) void,
        close: *const fn (*anyopaque) void,
        deinit: *const fn (*anyopaque) void,
        /// Only from a reader that goes best first. Then segment n is the nth
        /// to visit, and its tiles say in Tile.segment where it stands in the
        /// file, which decides between equal rows. The answer is about every
        /// segment after n and lives as long as the reader.
        rest: ?*const fn (*anyopaque, usize) Rest = null,
        need: ?*const fn (*anyopaque, usize) usize = null,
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
    /// OutOfMemory is allowed only before handoff. Resuming at the same
    /// cursor must reproduce the same rows. A partially applied step cannot
    /// resume this way and must use the attempt's capacity edge.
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
    /// The driver sets its tight flag before calling pause(true) once. The reader must
    /// store its pause flag with .release, and workers and pumps must load it
    /// with .acquire, or protect all accesses with the same mutex. Observing
    /// the pause then makes prior writes visible, including the driver's
    /// .monotonic tight update. Otherwise a worker could mistake null for
    /// the end of a segment and discard its unread rows.
    ///
    /// Wake all waiters, stop admitting ranges and let pumps exit. Preserve
    /// active borrows until returned. While paused, segment and nextTile
    /// release the caller's borrow and return true and null respectively.
    /// Neither reply establishes EOF. Save cursors without calling endSegment.
    /// After joining workers and pumps, call pause(false) once. Resume in
    /// segment order without lookahead or pumps. A tentative segment resumed
    /// from zero can be past EOF. A cursor at segment end yields null again.
    pub fn pause(r: Reader, on: bool) void {
        r.vtable.pause(r.ctx, on);
    }
    /// After nextTile's last word to this worker was OutOfMemory: the least
    /// memory its next tile can do with, and 0 if that is unknown. It counts
    /// only what must be held at the same time, so any plan that decodes the
    /// same pages together needs as much. Survives stop and close.
    pub fn need(r: Reader, worker: usize) usize {
        return if (r.vtable.need) |f| f(r.ctx, worker) else 0;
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
    /// Conservative set of possible equality matches for a single probe key.
    /// Use none for no matchable keys and all when no safe restriction is known.
    /// Neither describes SQL NOT IN on its own. Keep the two facts above.
    key_set: KeySet = .all,
};
pub const Product = union(enum) { rows: StoredRows, groups: GroupTable, lookup: JoinTable };
/// A result that needs all input seals a product for a later arm to read,
/// even for a scalar aggregate on empty input. The last phase must stream.
pub const Outcome = union(enum) { sealed: Product, streamed, not_proven: Reason };

/// For tile, frame, more and endSegment, consume output synchronously before
/// acting on flow. On more the input remains borrowed across resume calls.
/// A data error is terminal. A step itself answers with stage.Reply, which
/// has only what the step may say.
pub const Reply = struct {
    /// Only the phase keeper can certify a complete ordered prefix. Name its
    /// last phase-wide segment, even if another worker made the prefix ready.
    /// No more input from that segment or later is needed. The driver takes
    /// the minimum and ignores only speculative failures beyond the prefix.
    /// Failure to deliver required output always counts.
    enough: ?u64 = null,
    output: ?Offer = null,
    flow: union(enum) { next, more, not_proven: Reason } = .next,
};
/// What a keeper's worker says after its part of a round of draining. Rows
/// have gone out with their segment by then, in order.
pub const Drained = union(enum) { done, again, not_proven: Reason };
/// The binder owns immutable programs for the query lifetime. Workers may
/// call concurrently. Evaluate only kept lanes, preserving input indices.
/// A result borrows the tile and the caller's scratch until either expires.
pub const Evaluator = struct {
    ctx: *const anyopaque,
    evaluate: *const fn (*const anyopaque, ProgramId, Tile, Lease) anyerror!Column,

    pub fn eval(e: Evaluator, program: ProgramId, tile: Tile, scratch: Lease) !Column {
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
) anyerror!RunningStep;
/// Steps are written as plain structs with functions of these names, which
/// stage.zig turns into this.
pub const RunningStep = struct {
    ctx: *anyopaque,
    worker: *const fn (*anyopaque, usize) StepWorker,
    seal: *const fn (*anyopaque) anyerror!Outcome,
    deinit: *const fn (*anyopaque) void,
};
/// One worker's state in one step.
pub const StepWorker = struct {
    ctx: *anyopaque,
    tile: *const fn (*anyopaque, Tile) anyerror!Reply,
    /// Only a step that can use undecoded chunks takes one.
    frame: *const fn (*anyopaque, Frame) anyerror!Reply,
    /// Asked for as long as the last reply said more.
    more: *const fn (*anyopaque) anyerror!Reply,
    /// The worker has given this step all of the segment.
    /// With what is still to come, if the read goes best first.
    endSegment: *const fn (*anyopaque, u64, ?Rest) anyerror!Reply,
    /// Drain only coordinates keeper state. Worker order cannot define row
    /// order. Each round calls every keeper worker once. The driver joins all
    /// calls, then repeats the entire round if any returned again. Never wait
    /// for another worker inside drain, since calls may run serially.
    drain: *const fn (*anyopaque) anyerror!Drained,
};
/// How a sink handles retries after an attempt fails.
/// - `staged`: can abort and restart from 0 (e.g. a seekable temp file truncated at next `begin`, or memory buffer).
/// - `resumable`: row-resumable text stream (JSONL/JSON/CSV); a retry skips `Run.written` rows if the plan guarantees
///   the same rows and sources are pinned. Any mid-write or commit failure is terminal.
/// - `irreversible`: non-seekable binary stream (e.g. Parquet to stdout); retry closes at the first possible external
///   byte (including the header on 0 rows), and frames are never replayed.
pub const Sink = struct {
    ctx: *anyopaque,
    mode: Mode = .resumable,
    /// Optional per-attempt setup receiving the attempt's charged `Lease`.
    /// Must write no external bytes; a staged file sink performs checked truncate+rewind here.
    begin: ?*const fn (*anyopaque, Lease) anyerror!void = null,
    /// Optional: a step in which the workers turn tiles into frames of this
    /// sink's format, so that only writing is left to do one at a time. It
    /// reads nothing of the sink that can change during the query, and it may
    /// hand on any tile as it came. The driver puts it before the keeper of
    /// the last phase where nothing has to be cut out of the answer.
    encode: ?*const fn (*const anyopaque, Lease, usize) anyerror!RunningStep = null,
    /// Offers arrive one at a time, in the order of the answer.
    write: *const fn (*anyopaque, Offer) anyerror!void,
    commit: *const fn (*anyopaque) anyerror!void,
    abort: *const fn (*anyopaque) void,

    pub const Mode = enum { staged, resumable, irreversible };
};

test "a step can evaluate a bound projection without knowing its representation" {
    const Programs = struct {
        slot: usize,
        fn lookup(ctx: *const anyopaque, id: ProgramId, tile: Tile, _: Lease) !Column {
            const self: *const @This() = @ptrCast(@alignCast(ctx));
            if (id != ProgramId.of(42)) return error.UnknownExpression;
            return tile.columns[self.slot];
        }
    };
    const programs: Programs = .{ .slot = 1 };
    const evaluator: Evaluator = .{ .ctx = &programs, .evaluate = Programs.lookup };
    const rows: RowsPlan = .{ .project = &.{.of(42)} };
    const tile: Tile = .{ .len = 1, .columns = &.{
        .{ .data = .{ .boolean = &.{true} } },
        .{ .data = .{ .int = &.{19} } },
    } };
    const scratch: Lease = .{ .allocator = std.testing.failing_allocator, .bytes = 0 };
    const column = try evaluator.eval(rows.project.?[0], tile, scratch);
    try std.testing.expectEqual(19, column.data.int[0]);
    try std.testing.expectError(error.UnknownExpression, evaluator.eval(.of(0), tile, scratch));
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

test "a physical join keeps the bound sides and the residual" {
    const relation: Bound.Relation = .{
        .inputs = &.{ .of(1), .of(2) },
        .schema = &.{},
        .does = .{ .join = .{ .kind = .left, .left_keys = &.{.of(7)}, .right_keys = &.{.of(9)}, .residual = .of(11) } },
    };
    const join = relation.does.join;
    const build = join.build();
    const probe = join.probe(.of(5));
    try std.testing.expectEqual(ProgramId.of(9), build.keys[0]);
    try std.testing.expectEqual(ProgramId.of(7), probe.keys[0]);
    try std.testing.expectEqual(StepId.of(5), probe.build);
    try std.testing.expectEqual(.left, probe.kind);
    try std.testing.expectEqual(ProgramId.of(11), probe.residual.?);
}

test "a number into one list is no number into another" {
    const all = [_]type{ SourceId, RelationId, StepId, ColumnId, ProgramId };
    comptime for (all, 0..) |x, i| for (all[i + 1 ..]) |y| std.debug.assert(x != y);
    try std.testing.expectEqual(7, StepId.of(7).index());
    // Were `of` an ordinary call, this would not be a constant, and a function that returns such a list would return
    // a place on its own stack.
    const list = &[_]ColumnId{.of(3)};
    comptime std.debug.assert(list[0] == ColumnId.of(3));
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

test "source facts follow the full schema and may be unknown" {
    comptime {
        const source: Source = .{ .name = "a", .schema = &.{.{ .name = "x", .meaning = Meaning.float64 }}, .facts = .{
            .rows = 8,
            .bytes = 512,
            .columns = &.{.{
                .bytes = 80,
                .null_count = 1,
                .distinct_upper = 3,
                .bounds = .{ .double = .{ .lower = 1, .upper = 4 } },
            }},
        } };
        const column = source.facts.?.columns[0];
        std.debug.assert(column.bounds.?.double.lower == 1 and column.has_nan == null);
        std.debug.assert((Source{ .name = "csv", .schema = source.schema }).facts == null);
    }
}

test "a range and sealed keys narrow one read while preserving requested NULLs" {
    comptime {
        const plan: ReadPlan = .{ .source = .of(0), .columns = &.{ .of(7), .of(2) }, .cuts = &.{
            .{ .column = .{ .id = .of(2), .set = .{ .range = .{ .int = .{ .lower = 200, .upper = 399 } } }, .keep_null = false } },
            .{ .keys_of = .{ .producer = .of(3), .column = .of(7) } },
        } };
        const initial: []const Cut = &.{
            plan.cuts[0],
            .{ .column = .{ .id = .of(7), .set = .{ .keys = .{ .bytes = &.{ "", "x" } } }, .keep_null = true } },
        };
        std.debug.assert(initial[1].column.id == plan.cuts[1].keys_of.column);
        std.debug.assert(initial[1].column.keep_null and initial[1].column.set.keys.bytes[0].len == 0);
    }
}

test "proof of a filter preserves slot numbers when a column is omitted" {
    comptime {
        const read: ReadPlan = .{
            .source = .of(0),
            .columns = &.{ .of(7), .of(3) },
            .cuts = &.{.{ .column = .{ .id = .of(7), .set = .all, .keep_null = false } }},
            .filter = .{ .program = .of(9), .only = &.{.of(7)} },
        };
        const tile: Tile = .{
            .len = 1,
            .passed_filter = read.filter.?.program,
            .columns = &.{ .{ .data = .omitted }, .{ .data = .{ .int = &.{42} } } },
        };
        std.debug.assert(tile.passed_filter == ProgramId.of(9) and tile.columns[1].data.int[0] == 42);
    }
}

test "reader metadata travels with the bound source without granting replay" {
    comptime {
        const snapshot = struct { rows: u64 }{ .rows = 17 };
        const source: Source = .{ .name = "a", .schema = &.{}, .replayable = true, .opened = &snapshot };
        const bound_copy = source;
        std.debug.assert(bound_copy.opened.? == @as(*const anyopaque, &snapshot));
        std.debug.assert(!bound_copy.canReplayPinned());
        std.debug.assert((Source{ .name = "b", .schema = &.{} }).opened == null);
    }
}

test "a sealed text build lends its key set directly to a column cut" {
    comptime {
        const table: JoinTable = .{
            .rows = .{ .tiles = &.{} },
            .index = "stub",
            .key_set = .{ .keys = .{ .bytes = &.{ "", "tea" } } },
        };
        const cut: Cut = .{ .column = .{ .id = .of(7), .set = table.key_set, .keep_null = false } };
        std.debug.assert(cut.column.set.keys.bytes[0].len == 0 and !cut.column.keep_null);
        const unknown: JoinTable = .{ .rows = table.rows, .index = table.index };
        std.debug.assert(unknown.key_set == .all);
    }
}

test "Meaning projects to the five storage lanes" {
    comptime {
        std.debug.assert((@as(Meaning, .boolean)).lane() == .boolean);
        std.debug.assert((@as(Meaning, .null_only)).lane() == .boolean);
        std.debug.assert(Meaning.int32.lane() == .int);
        std.debug.assert(Meaning.int64.lane() == .int);
        std.debug.assert(Meaning.uint32.lane() == .int);
        std.debug.assert(Meaning.uint64.lane() == .wide);
        std.debug.assert((Meaning{ .decimal = .{ .precision = 18, .scale = 2 } }).lane() == .int);
        std.debug.assert((Meaning{ .decimal = .{ .precision = 19, .scale = 2 } }).lane() == .wide);
        std.debug.assert(Meaning.float16.lane() == .double);
        std.debug.assert(Meaning.float32.lane() == .double);
        std.debug.assert(Meaning.float64.lane() == .double);
        std.debug.assert((@as(Meaning, .date)).lane() == .int);
        std.debug.assert((Meaning{ .time = .{ .unit = .micros } }).lane() == .int);
        std.debug.assert((Meaning{ .timestamp = .{ .unit = .nanos } }).lane() == .int);
        std.debug.assert((@as(Meaning, .int96)).lane() == .wide);
        std.debug.assert((@as(Meaning, .text)).lane() == .bytes);
        std.debug.assert(Meaning.bytes.lane() == .bytes);
        std.debug.assert((@as(Meaning, .uuid)).lane() == .bytes);
        std.debug.assert((@as(Meaning, .interval)).lane() == .bytes);
    }
}
