//! Shared vocabulary. Only the driver starts tasks, funds leases, retries and publishes.
//! Implementations import this file. It imports no stage, file format or SQL parser.
//!
//! Words that stand for one thing everywhere:
//!     segment   what one worker takes at a time and reads alone: a row group, part of a CSV file, a tile of a product
//!     keeper    the step a phase ends in. It alone sees all of the phase's rows, or hands them out in order
//!     drain     once every segment is in, each worker finishes its share of what the keeper holds
//!     seal      then the keeper turns what it holds into a product that later phases read
//!     cut       something a reader may leave out. SQL's LIMIT and OFFSET go by their own names
const std = @import("std");
const keyOrder = @import("../core/bytes.zig").keyOrder;
const types = @import("../core/types.zig");

/// A number into one of the query's lists. Each list has a type of its own, so a step's number can't be given where a
/// relation's is asked for.
pub const SourceId = Id("Bound.sources");
pub const RelationId = Id("Bound.relations");
pub const StepId = Id("Attempt.steps");
/// A column of a source's schema. What a relation or a tile has in place n is its slot n, a plain number.
pub const ColumnId = Id("Source.schema");
/// A scalar subquery slot bound in `Bound.scalars`.
pub const ScalarId = Id("Bound.scalars");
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

pub const Lane = types.Lane;
pub const Meaning = types.Meaning;
pub const Field = types.Field;
pub const Schema = types.Schema;

/// A part of a file.
pub const Piece = struct {
    path: []const u8,
    span: Span = .all,
    version: ?[]const u8 = null,

    /// From `start` up to `end` of `of` parts of a file that have about as many row groups, or (when `of` is null) row
    /// groups `start` up to `end` themselves. Whoever has the next part begins where this one ends.
    pub const Span = struct {
        start: u32,
        end: u32,
        of: ?u32 = null,

        pub const all: Span = .{ .start = 0, .end = 1, .of = 1 };

        /// Of `n` row groups, the first and the one behind the last; null when the span does not fit `n`.
        pub fn among(span: Span, n: usize) ?[2]usize {
            if (span.start > span.end) return null;
            const of = span.of orelse return if (span.end <= n) .{ span.start, span.end } else null;
            if (of == 0 or span.end > of) return null;
            const many: u64 = n;
            return .{ @intCast(@as(u64, span.start) * many / of), @intCast(@as(u64, span.end) * many / of) };
        }
        pub fn sound(span: Span) bool {
            const of = span.of orelse return span.start <= span.end;
            return span.start <= span.end and span.end <= of and of > 0;
        }
    };
};

pub const Source = struct {
    name: []const u8,
    paths: []const []const u8 = &.{}, // empty means the single path in name
    /// Opaque validators captured by describe, borrowing from the bound query.
    /// An empty list means unversioned. Otherwise require one per path in order
    /// (one for name when paths is empty). An empty entry means unknown.
    /// Check every new read against the corresponding known version, including
    /// retries, before using any of its bytes. A mismatch is SourceChanged, and
    /// so is a validator of another kind. Reusing a validated snapshot alone
    /// requires no request. A store may refuse a request that names a version,
    /// so what counts is the validator that its answer returns.
    versions: []const []const u8 = &.{},
    /// Each path has a validator suitable for exact replay. Set false if any
    /// path has only a best-effort validator, such as a weak ETag or a date.
    versions_exact: bool = true,
    /// Immutable reader metadata captured with paths and versions by describe.
    /// Only the matching open may interpret it. Bound owns all backing storage
    /// through the last run. Keep transport and per-open state out of it.
    opened: ?*const anyopaque = null,
    schema: Schema,
    /// Columns whose type no step can handle yet, or whose files disagree on a
    /// type, in order. Such a field has a name and a place, and its meaning is
    /// unused. The binder refuses a query that uses one, so neither steps nor
    /// readers see it. Where files disagree, a query may still ask which rows
    /// have a value (ReadSlot). And a whole file that is written as it is may
    /// have columns that are `copy_only`.
    unsupported: []const Unsupported = &.{},
    /// Columns that lie in a group of the file, in order. Any other column has
    /// one literal name, even if that contains a dot. Field.name is a label to
    /// show, and queries name such a column by its path. Bound owns the names.
    nested: []const Nested = &.{},
    /// Columns that some file stores as another type, or in a wider form, so
    /// that a value may have no place in the column's own. Reading that value
    /// is an error, however sound the file is. So nobody may put off such a
    /// column until fewer rows are left.
    may_not_fit: []const ColumnId = &.{},
    /// Whether that is so too if all that is asked of such a column is which
    /// rows have a value. In a CSV file each value is looked at then as well.
    checks_presence: bool = false,
    /// Keep the source schema metadata for a possible single-file rewrite.
    keep_notes: bool = false,
    /// A path that two columns of a file share. Chunks resolve by leaf number
    /// (`ColumnMetaData.leaf`), not path, but a schema with duplicate paths is
    /// still refused whenever a query reads or copies any column of this source.
    same_path: ?SamePath = null,
    /// How many rows its footers say it has. The binder may go by this where the answer is the same either way.
    rows: ?u64 = null,
    /// Bound owns these facts and any borrowed text for the query lifetime.
    facts: ?Facts = null,
    replayable: bool = false,
    /// Each row group can leave its file as it is, whatever its columns hold: all footers were read, their schemas are
    /// the same, and a raw copy takes every way in which they store a value.
    copies_all: bool = false,
    /// The planner can overlap remote requests without interpreting paths.
    remote: bool = false,
    /// Whoever asks vouches for the statistics of its files (`--trust-stats`). They may answer then, and a FLOAT or
    /// DOUBLE that has bounds and no count of NaN is read as if it had none.
    trusted: bool = false,

    pub const Unsupported = struct {
        column: ColumnId,
        /// What the file calls it, for the message.
        type: []const u8 = "",
        reason: Unsupported.Reason = .unsupported,

        pub const Reason = union(enum) {
            unsupported,
            /// Each file can be read, but there is no one type for all.
            mismatch: Conflict,
            /// It may travel only in a whole raw frame of this source. No
            /// reader may decode it into a tile. So a read of such a column
            /// hands out frames alone, in every attempt, or fails.
            copy_only,
        };
    };
    /// What the column is in the first file, and in the first other one that
    /// disagrees. `other` counts `paths`.
    pub const Conflict = struct {
        type: Meaning,
        other: usize,
        other_type: Meaning,
        /// File-stored type name when a side has no `Meaning` (e.g. a non-float LIST).
        first_label: ?[]const u8 = null,
        other_label: ?[]const u8 = null,
    };
    /// `file` counts `paths`.
    pub const SamePath = struct { file: usize, path: []const u8 };
    /// `path` has the names from the top level down, at least two. A column in
    /// a LIST or MAP is listed too, and it is in `unsupported` as well.
    pub const Nested = struct {
        column: ColumnId,
        path: []const []const u8,
        /// For each name whether it can be missing, in one file at least,
        /// where what is around it is there.
        optional: []const bool = &.{},
        /// The names from here on are in a VARIANT, where they are data: `Type` and `type` are two fields.
        exact_from: usize = std.math.maxInt(usize),
        /// It lies in a LIST or MAP, or is one.
        repeated: bool = false,
        /// Set if other columns of the file have every name it could be shown
        /// by. Then this is its path in quotes, to say so with: only a group
        /// that is handed on as one, or an alias, tells it from the others.
        nameless: ?[]const u8 = null,
    };

    /// Whether reading this can fail because a value has no place in its type.
    pub fn canFail(s: Source, own: ReadSlot.Physical) bool {
        if (own.wants != .value and !s.checks_presence) return false;
        return std.mem.indexOfScalar(ColumnId, s.may_not_fit, own.id) != null;
    }

    /// A later scan may rely on earlier results only for the same input.
    pub fn canReplayPinned(s: Source) bool {
        if (!s.replayable or !s.versions_exact or s.versions.len != @max(1, s.paths.len)) return false;
        for (s.versions) |version| if (version.len == 0) return false;
        return true;
    }
};

/// Only report facts established across the whole ordered path list.
/// Missing means unknown.
pub const Facts = struct {
    rows: ?u64 = null,
    /// Row groups. A read has no more segments than that, unless its reader
    /// divides them.
    segments: ?u64 = null,
    /// The most segments of a read whose reader may divide large row groups:
    /// see `ReadPlan.divides`. Null if none of the source's readers does.
    pieces: ?u64 = null,
    /// What each column of the source's schema takes without compression.
    unpacked: []const ?u64 = &.{},
    /// What its dictionaries take as they are stored, if every row group has one. That may be compressed, and a row
    /// group can have values that aren't in its dictionary. So this says what is likely to be less work, and never how
    /// many values there are.
    dictionaries: []const ?u64 = &.{},
    /// Null if nothing is known of the values of any column.
    about: ?About = null,

    /// Works out what the footers say about a column's values when somebody asks for the first time, and remembers it.
    /// For planning alone: one caller at a time, and none once the query runs. A column whose statistics are of no use
    /// is unknown, and so is one that the query doesn't read.
    pub const About = struct {
        ctx: *anyopaque,
        column: *const fn (*anyopaque, ColumnId) error{OutOfMemory}!ColumnFacts,
        left: ?*const fn (*anyopaque, []const Cut) error{OutOfMemory}!Left = null,
        spares: ?*const fn (*anyopaque, Search, []const ColumnId) error{OutOfMemory}!u64 = null,
    };
    /// The first so many rows of a source by a sort. `by` is null if it goes by nothing that a footer has. `cuts` are
    /// those that its condition makes.
    pub const Search = struct { wanted: usize, by: ?BestFirst, cuts: []const Cut };

    pub fn column(f: Facts, id: ColumnId) error{OutOfMemory}!ColumnFacts {
        const about = f.about orelse return .{};
        return about.column(about.ctx, id);
    }

    /// About how many bytes, as they are stored, these columns have in row groups that such a search has to look at and
    /// that none of its rows can be from, even if each of them is from another one. None if nobody knows.
    pub fn spares(f: Facts, search: Search, columns: []const ColumnId) error{OutOfMemory}!u64 {
        const about = f.about orelse return 0;
        return if (about.spares) |ask| try ask(about.ctx, search, columns) else 0;
    }

    /// Between how many rows there are for certain.
    pub const Left = struct { least: u64, most: u64 };

    /// How many rows pass all of these column cuts, or null if not even the number of all rows is known.
    pub fn left(f: Facts, cuts: []const Cut) error{OutOfMemory}!?Left {
        const rows = f.rows orelse return null;
        if (cuts.len == 0) return .{ .least = rows, .most = rows };
        const unknown: Left = .{ .least = 0, .most = rows };
        const about = f.about orelse return unknown;
        return if (about.left) |ask| try ask(about.ctx, cuts) else unknown;
    }
};
pub const ColumnFacts = struct {
    distinct_upper: ?u64 = null, // non-NULL values
    /// No more different values than this, by what each row group says of its own: how many it has, or else how many
    /// there is room for in what it takes without compression. Null if one says neither. Only the order of joins goes by
    /// this.
    room: ?u64 = null,
    /// Rows without a value, as the footers say. To choose a plan by, and no answer: that is `told`.
    nulls: ?u64 = null,
    /// Of a column of whole numbers. The values may lie closer together.
    bounds: ?KeysPlan.Span = null,
    /// The same, and by them each row group has numbers of its own. It may share its lowest and highest with others.
    apart: bool = false,
    /// Null unless the source is trusted.
    told: ?Told = null,

    /// What the footers say of all values of a column, exact enough to be an answer.
    pub const Told = struct {
        /// Rows without a value. Null if a footer doesn't say.
        nulls: ?u64,
        /// NaN aside, which is above any other value.
        least: End,
        /// Not known if there may be a NaN.
        greatest: End,

        pub const End = union(enum) {
            unknown,
            /// No row has a value.
            none,
            /// In the units of the column's meaning.
            whole: i128,
            double: f64,
        };
    };
};

/// Programs are immutable. A shared relation may feed several consumers, including both sides of a join.
pub const Bound = struct {
    sources: []const Source,
    relations: []const Relation,
    scalars: []const Scalar = &.{},
    evaluator: Evaluator,
    root: RelationId,
    /// The same rows in the same order made with less work, if each join it has that says `once` is one. The relations of
    /// both forms are in the one list, and neither reads one of the other's.
    quicker: ?RelationId = null,
    /// The same rows in the same order for a query in which a key of a join can fail on a row (`Join.on_pairs`). In the
    /// usual form such a row makes the query fail, and here only if a join comes to compare it with another one. For
    /// the rest it is no better: a key that is no key any more leaves more pairs to test. Its relations are in the list
    /// too.
    ///
    /// An output that can't be begun again has only this form, and others have it after the usual one. So that both say
    /// the same, nothing may fail here that the usual form has an answer for, and what it fails on outside of its joins
    /// has to fail here too.
    on_pairs: ?struct { root: RelationId, scalars: []const Scalar } = null,
    /// How the answer is written to a format that has groups. Null if every
    /// slot of the root is a column by itself. Otherwise this alone says what
    /// is written, and a slot that only says where a group is isn't a column.
    shape: ?[]const Shape = null,
    /// The order in which the tables of each chain of joins are joined, one chain after the other (`meaning/joins.zig`).
    joined: []const usize = &.{},

    pub const Shape = struct {
        /// One name of a path. A dot in it is part of the name.
        name: []const u8,
        is: union(enum) {
            /// `nullable`: it can be NULL where what is around it is there.
            column: struct { slot: usize, nullable: bool },
            /// `there`: the BOOLEAN slot that is TRUE where the group exists.
            /// Null if it does wherever what is around it does.
            group: struct { there: ?usize, fields: []const Shape },
            /// `avg_state(x)`: emitted as `{"sum":..,"count":..}` in JSON/NDJSON and as
            /// `<name>__sum`, `<name>__count` in CSV and Parquet. `decimal_scale` is null for
            /// DOUBLE sum, or the argument's scale (including 0) when `sum` carries 24 signed
            /// two's-complement little-endian bytes (`binary(fixed_len=24)`) encoding an `i192`.
            avg_state: struct { sum: usize, count: usize, decimal_scale: ?i8 = null },
        },

        /// The two columns of an `avg_state` in a format that has types and no groups.
        pub fn pair(one: Shape, arena: std.mem.Allocator) error{OutOfMemory}![2]Field {
            const scale = one.is.avg_state.decimal_scale;
            return .{ .{
                .name = try std.fmt.allocPrint(arena, "{s}__sum", .{one.name}),
                .meaning = if (scale) |digits| .{ .decimal = .{ .precision = 38, .scale = digits } } else Meaning.float64,
                .nullable = true,
            }, .{
                .name = try std.fmt.allocPrint(arena, "{s}__count", .{one.name}),
                .meaning = Meaning.int64,
                .nullable = false,
            } };
        }
    };

    pub const Scalar = struct {
        relation: RelationId,
        field: Field,
    };
    pub const Relation = struct {
        inputs: []const RelationId,
        schema: Schema,
        /// Sources have no inputs. Joins take left then right. UNION ALL
        /// concatenates its inputs in order. All other operations are unary.
        does: union(enum) {
            /// Each schema slot maps to one original source column. An empty
            /// projection still preserves row counts. A slot that only asks
            /// for presence is BOOLEAN here, whatever the source's type.
            source: struct {
                id: SourceId,
                columns: []const ReadSlot,
                pruning: ReadPlan.Pruning = .full,
            },
            rows: RowsPlan,
            group: Grouping,
            regroup: Regrouping,
            join: Join,
            window: Windowing,
            sort: SortPlan,
            union_all,
        },
    };
};

pub const Plan = struct {
    bound: *const Bound,
    attempts: []const Attempt, // enter at zero, edges point strictly forward
    /// So many of the first ones turn joins round or would do so, and have memory of their own.
    aside: usize = 0,
    /// True when the query rewrites a plain copy into new row groups (`zpq repack` or a typed row-group target).
    repack: bool = false,
};
pub const Attempt = struct {
    /// Step zero already holds the sealed groups or rows of this relation. The caller owns them through the last phase.
    borrowed: ?RelationId = null,
    steps: []const Step, // dependency order
    phases: []const Phase,
    workers: usize,
    budget: Budget,
    edges: []const Edge = &.{},
    /// Some tables that the attempts before it keep, it reads again from their files. That may take less memory than
    /// theirs, or more: it opens such a file while it already holds what the reading before that went into.
    reads_again: bool = false,
    /// It answers `Bound.on_pairs`.
    on_pairs: bool = false,

    /// Whether this step has a part in making the table of a join.
    pub fn makesTable(a: *const Attempt, id: StepId) bool {
        for (a.phases) |phase| {
            const op = a.steps[phase.into.index()].op;
            if (op != .build and op != .keys) continue;
            if (phase.into == id) return true;
            for (phase.arms) |arm| if (arm.has(id)) return true;
        }
        return false;
    }

    /// The driver releases a product after a phase if no remaining phase reads it.
    /// The planner checks the same decision against the actual references in each operation.
    pub fn neededFrom(a: *const Attempt, at: usize, id: StepId) bool {
        for (a.phases[at..]) |phase| {
            if (a.takes(phase.into, id)) return true;
            for (phase.arms) |one| {
                if (one.read == id or a.takes(one.read, id)) return true;
                for (one.steps) |step| if (a.takes(step, id)) return true;
            }
        }
        return false;
    }

    fn takes(a: *const Attempt, step: StepId, id: StepId) bool {
        return std.mem.indexOfScalar(StepId, a.steps[step.index()].inputs, id) != null;
    }
};
pub const Reason = enum {
    proof,
    capacity,
    /// A step of a join couldn't work something out for a row. Nothing else that fails is one, whatever the error: not
    /// a condition or a value outside of the joins, nor a reader or the output.
    fault,
};
/// target indexes Plan.attempts. Of the edges for a reason the first that can
/// be used counts. same_rows promises that whatever this attempt has handed
/// out when it fails, the target hands out the same rows first and in the same
/// order, even if a file says something false about itself. Only then can it go
/// on after rows that nobody can take back. If in doubt, leave it out.
pub const Edge = struct { reason: Reason, target: usize, same_rows: bool = false };
pub const Budget = struct {
    /// Simultaneously live bytes, including retained products and in-flight I/O.
    peak: usize,
    /// One worker, the least lease for everybody, and no way around a lack of
    /// memory. So what the attempt needs depends on the query and its files,
    /// and it succeeds at every limit from there on. One that reads ahead from
    /// a store may need more, so another without that comes after it.
    fixed: bool = false,
};
/// What a reader or a step works with. The driver charges the allocator to one
/// query budget, in the borrower's name.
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
    /// The attempt is a fixed one. What grows had better do so in small steps
    /// and keep little of it empty, even if that takes longer. Others needn't:
    /// if they get no more memory, a fixed one comes after them.
    least: bool = false,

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
    /// attempt leaves out as many from its front, unless its sink does so.
    written: u64 = 0,
    /// The sink failed inside a row or between two, so nothing can follow.
    torn: bool = false,
    /// This attempt ended in a step of a join. See `Reason.fault`.
    in_join: bool = false,
    /// The most memory this attempt has held at once, known when it ends.
    peak: usize = 0,
    /// Set if this attempt ended because its budget refused somebody memory.
    stopped: ?Stopped = null,
    /// Set if it ended because a source could not be read.
    failed: ?struct { source: SourceId, at: Place } = null,
    /// Measured numbers of the attempt that answered. Cleared at the start of each attempt.
    summary: Summary = .{},
    /// Clocks for `worker_ms` run only when this is set, once for the query.
    timed: bool = false,
};
/// What one worker counted while it read. The driver sums these into `Run.summary`.
/// Each row group is counted once, by the worker that got it. A group behind a LIMIT's stop is not counted.
pub const Seen = struct {
    scanned: u64 = 0,
    matched: u64 = 0,
    /// Row groups gone by without opening: footer, Bloom filter, dictionary, or a join's keys. Includes the next two.
    groups_pruned: u64 = 0,
    /// Row groups a Bloom filter ruled out where the footer couldn't.
    bloom_pruned: u64 = 0,
    /// Row groups a dictionary ruled out before any of their rows were looked at.
    dict_pruned: u64 = 0,
    /// Row groups whose footer proves the whole WHERE.
    groups_full: u64 = 0,
};
/// Counts measured during a query run. A field that was not measured stays 0 here and is left out of the printed line.
/// `copied` is where the writer reports copied bytes; `byte_copy` stays out of the line for now.
pub const Summary = struct {
    rows_in: u64 = 0,
    rows_scanned: u64 = 0,
    rows_matched: u64 = 0,
    bytes_in: u64 = 0,
    bytes_out: u64 = 0,
    files_in: u64 = 0,
    row_groups_in: u64 = 0,
    row_groups_pruned: u64 = 0,
    row_groups_full_match: u64 = 0,
    dict_pruned: u64 = 0,
    bloom_pruned: u64 = 0,
    decode_ns: u64 = 0,
    filter_ns: u64 = 0,
    fold_ns: u64 = 0,
    encode_ns: u64 = 0,
    sink_ns: u64 = 0,
    /// By the clock on the wall, one after another: opening the files, planning, the run itself, and the end of a
    /// Parquet file.
    open_ns: u64 = 0,
    parse_ns: u64 = 0,
    scan_ns: u64 = 0,
    footer_ns: u64 = 0,
    copied: u64 = 0,
    /// Serializes clock adds on targets that have no 64-bit atomics.
    clock_lock: std.atomic.Value(u8) = .init(0),

    pub const Clock = enum { decode, filter, fold, encode, sink };

    /// Add a time. Several workers may write at once, also on 32-bit targets.
    pub fn addNs(s: *Summary, field: Clock, ns: u64) void {
        const at = switch (field) {
            .decode => &s.decode_ns,
            .filter => &s.filter_ns,
            .fold => &s.fold_ns,
            .encode => &s.encode_ns,
            .sink => &s.sink_ns,
        };
        if (@sizeOf(usize) >= 8) {
            _ = @atomicRmw(u64, at, .Add, ns, .monotonic);
            return;
        }
        // wasm32 has no 64-bit atomics, so the adds take turns.
        while (s.clock_lock.cmpxchgWeak(0, 1, .acquire, .monotonic) != null) {}
        at.* +%= ns;
        s.clock_lock.store(0, .release);
    }
};
/// Where in a source a reader was when it failed, for the message and for
/// nothing else, as far as that is known. All count from zero, whatever is
/// read of the source and in which order.
pub const Place = struct {
    /// Its place in Source.paths.
    file: usize,
    /// Of that file.
    row_group: ?usize = null,
    /// Of the source, and the page among all of its chunk, a dictionary too.
    column: ?ColumnId = null,
    page: ?u32 = null,
    /// The number of a page's encoding that nobody here reads.
    encoding: ?i32 = null,
    /// An integer that the column's type can't hold.
    value: ?i128 = null,
    /// Set if there was no memory for that page. Then `column` is set too.
    room: ?Room = null,

    /// `page` is what the page takes unpacked, in bytes. `all` is an estimate
    /// from the footer: a page of each column that is read of this row group,
    /// this one too, and a tile of their values.
    pub const Room = struct { page: usize, all: usize };
};
/// Where an attempt ran out of memory. It says how far the attempt came, for
/// the message, and not how much the query needs: nobody knows what the next
/// request would have been.
pub const Stopped = struct {
    /// Whose request was refused. Null if it was the driver's or the sink's.
    step: ?StepId,
    /// What the attempt held in all at that moment, and what was asked for on
    /// top of it.
    held: usize,
    requested: usize,
    /// How much of `held` a reader held itself, if its request was refused. 0
    /// for every other step: only readers keep count of what they hold.
    own: usize = 0,
    /// How many of its row groups the arm at hand was through with, if that was
    /// one worker's reading of files that say how many there are. All of them
    /// if a phase's only arm was read to its end.
    through: ?Through = null,

    pub const Through = struct { segments: u64, of: u64 };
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
/// So many decoded bytes are worth a worker of their own.
pub const worth_a_worker = 2 << 20;
/// Waiting for a second round trip to a store has to spare at least this many bytes.
pub const least_spared = 32 << 20;
/// How many workers so much input is worth. Each costs a little: a thread, a
/// state in every step, pages of memory that nobody has touched yet. For less
/// than some decoded bytes that is more than it saves. What isn't known limits
/// nothing.
pub fn workersFor(segments: ?u64, bytes: ?u64) usize {
    const none = std.math.maxInt(u64);
    const by_bytes = if (bytes) |n| n / worth_a_worker + @intFromBool(n % worth_a_worker > 0) else none;
    return @max(1, std.math.lossyCast(usize, @min(segments orelse none, by_bytes)));
}
/// read names a source step or a product sealed by an earlier phase.
/// Arm-local projections perform bound coercions before the shared sink.
pub const Arm = struct {
    read: StepId,
    steps: []const StepId,
    /// Joins on the way that drop a row without a partner, and before which nothing can fail but another join. If one
    /// of them holds no key at all, no step gets a row, so that none fails in the others for nothing. The arm is read
    /// all the same: what can't be read is an error in the usual form too. Only where `Attempt.on_pairs` is set.
    drops: []const StepId = &.{},
    /// The same joins in other orders. A tile of the source can take any of them. The rows are the same and in the same
    /// order if those joins that find several partners for a row stand as they do here. Which ones that are is known once
    /// their tables are held.
    instead: []const Arm = &.{},
    /// For one of those: which step of the planned arm each of its own is.
    was: []const usize = &.{},

    pub fn has(arm: Arm, id: StepId) bool {
        if (arm.read == id or std.mem.indexOfScalar(StepId, arm.steps, id) != null) return true;
        return for (arm.instead) |other| {
            if (other.has(id)) break true;
        } else false;
    }
};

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
        /// Has no arms. What it reads is there already.
        regroup: RegroupPlan,
        keys: KeysPlan,
        cells: CellsPlan,
        build: BuildPlan,
        probe: ProbePlan,
        marks: MarksPlan,
        /// Always holds and seals rows. Empty keys preserve logical input order.
        sort: SortPlan,
        /// Streams in logical order. This ends the last phase.
        limit: LimitPlan,
        window: WindowPlan,
        /// Seals one nullable cell from a single-column relation; >1 row is `SubqueryRows`.
        scalar: ScalarId,
    };
};
/// Filter first, then evaluate projections against the surviving input lanes.
/// Null project preserves the input; an empty slice projects zero columns. HAVING is a filter on completed groups
/// before sorting. A final projection drops hidden sort columns after LIMIT.
pub const RowsPlan = struct {
    filter: ?ProgramId = null,
    project: ?[]const ProgramId = null,
    /// It does a part of what a join above or below asks: a key that is worked out before, or a condition that waits.
    /// If it fails on a row, `Bound.on_pairs` may still have an answer.
    for_join: bool = false,

    /// Whether a column can have another place after it. Without any left there is only the number of rows.
    pub fn movesColumns(rows: RowsPlan) bool {
        return if (rows.project) |list| list.len > 0 else false;
    }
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
    /// Only in a physical sort that puts rows in order where they lie: which column of the input each key is.
    columns: []const usize = &.{},
    limit: ?usize = null,
    offset: usize = 0,

    /// Whether rows are put in order where they lie, and not copied to where they belong as they come. Then equal rows
    /// stand as the tiles have them: it doesn't look at Tile.positions.
    pub fn inPlace(plan: SortPlan) bool {
        return plan.limit == null or plan.columns.len > 0;
    }
};
/// Apply once across all arms and segments. Leave both defaults when a
/// preceding sort already applied the query's LIMIT and OFFSET.
pub const LimitPlan = struct {
    limit: ?usize = null,
    offset: usize = 0,
};
/// Each row is answered by looking at the rows of its partition, in the order of `order`. Rows that are equal in that are
/// its peers, and stand in the order of the input. The answers come behind the input's columns, one for each call. Rows
/// come out in the order of the input.
/// Output columns are those of the input that somebody reads later, then the calls.
pub const Windowing = struct {
    partition: []const ProgramId,
    order: []const SortKey,
    calls: []const WindowCall,
    kept: []const usize,
};
pub const WindowPlan = struct {
    asked: Windowing,
    /// By call: how it is added up, if it is.
    totals: []const ?WindowTotal,
};
pub const WindowCall = struct {
    what: union(enum) {
        row_number,
        rank,
        dense_rank,
        percent_rank,
        cume_dist,
        /// In which of so many parts of the partition the row is.
        ntile: u32,
        /// What `arg` is so many rows further on, or before this one if that is negative. Where there is no such row it is
        /// `other`, a program that reads no column, or NULL.
        away: struct { arg: ProgramId, by: i64, other: ?ProgramId = null },
        /// What `arg` is in the row at that place of the frame, counted from one.
        nth: struct { arg: ProgramId, n: u32 = 1, from_end: bool = false },
        total: Call,
    },
    /// Only `nth` and `total` look at it.
    frame: WindowFrame = .{},
};
/// The rows from `start` to `end`, both included. `edge` is where the partition begins, or ends. `here` is the row itself
/// if `rows`, or else the first of its peers, or the last.
pub const WindowFrame = struct {
    /// Whether places are counted. Otherwise only the values of the order decide.
    rows: bool = false,
    start: End = .edge,
    end: End = .here,

    pub const End = union(enum) {
        edge,
        here,
        /// So many rows further on, or before if that is negative.
        by: i64,
        /// As far as the values go that don't come after `bound` in the order, or from where they don't come before it.
        /// `bound` is worked out for each row, and `key`, the only one of the order, is brought to the same type. A row
        /// where they are NULL has its peers. `rises` says that no row's bound comes before that of the row before it.
        /// At the end of a month it can: both March 30, 23:00, and March 31, 1:00, less a month are in the last day of
        /// February. So it can at minus infinity, which stays there, if there is something less.
        to: struct { key: ProgramId, bound: ProgramId, rises: bool = true },
    };
    pub const whole: WindowFrame = .{ .end = .edge };
};
pub const WindowTotal = struct {
    keep: @FieldType(Total, "keep"),
    as: @FieldType(Answer, "as") = .itself,
};
pub const Call = struct {
    kind: enum { count, sum, min, max, avg, avg_state_sum, avg_state_count, arg_min, arg_max, approx_count_distinct, quantile_cont, string_agg, var_samp, var_pop, stddev_samp, stddev_pop },
    arg: ?ProgramId = null, // absent only for count(*)
    arg2: ?ProgramId = null, // ordering argument for arg_min/arg_max
    filter: ?ProgramId = null,
    distinct: bool = false,
    param: f64 = 0, // quantile q in [0, 1] for quantile_cont
    sep: []const u8 = ",", // separator for string_agg
};
/// Output columns are keys then calls, each in declaration order.
pub const Grouping = struct {
    keys: []const ProgramId,
    calls: []const Call,
};
/// Groups put together by only some of their keys. The input is a grouping, or another of these. Every call comes to what
/// it would over all rows that the groups are made of.
/// Output columns are those keys then those calls, each by its slot in the input.
pub const Regrouping = struct {
    keys: []const usize,
    calls: []const usize,
};
/// What a group keeps for one call, and the values that go into it.
pub const Total = struct {
    /// Integers are added up in 128 bits, so no number of rows is too many. Decimals can fill 128 bits themselves and
    /// are added up in 192. Extremes keep one value per lane (`min_*`, `max_*`). `arg_min` and `arg_max` keep
    /// `(arg, arg2, Position)` inline across any lane pair, breaking ties by earliest logical position.
    /// `hll_*` selects DuckDB's HyperLogLog hash width from logical `Meaning`, not storage lane.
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
        arg_min,
        arg_max,
        hll_bool,
        hll_w32,
        hll_w64,
        hll_u64,
        hll_ts_ms,
        hll_w128,
        hll_f32,
        hll_f64,
        hll_bytes,
        quantile_int,
        quantile_wide,
        quantile_double,
        text_list,
        variance,
    },
    arg: ?ProgramId = null, // absent only for count(*)
    arg2: ?ProgramId = null, // ordering argument for arg_min/arg_max
    filter: ?ProgramId = null,
    /// Non-null for DISTINCT aggregates: deduplicate non-NULL argument values per group in this lane.
    distinct: ?Lane = null,
};
/// How one output column of a grouping is read from its kept totals.
pub const Answer = struct {
    /// Index into `GroupPlan.totals`.
    of: u32,
    /// Optional index of the non-null `count` total when `as` needs a divisor alongside `of`, or for `plus`.
    count: ?u32 = null,
    /// So much is added for each value that `count` counts, which are those in `of`: SUM(x + 5) is read from the total
    /// of x. Only for a total of integers, and only as `itself`, `mean` or `double_sum`.
    plus: i64 = 0,
    as: union(enum) {
        itself,
        /// Floating-point mean (`sum / count`) for integers (i64/u64) and floats/doubles.
        mean,
        /// Exact rounded decimal mean (`shift` extra fractional digits, `narrow` if result precision <= 18).
        dec_mean: struct { shift: u8, narrow: bool },
        /// Continuous quantile at `q` in `[0, 1]` from a sorted `quantile_*` total.
        quantile: f64,
        /// Non-NULL texts from a `text_list` total joined in input order with this separator.
        joined: []const u8,
        /// Floating-point sum before division (same numerator as `mean`); NULL when count == 0.
        double_sum,
        /// Non-null row count from a `.wide` (`DecSum`) total; 0 when empty.
        wide_count,
        /// An `int` total of counts, which is a count itself: at most as many as there are rows. There is at least one.
        counted,
        /// Exact `i192` decimal sum encoded as 24 signed LE two's-complement bytes; NULL when count == 0.
        /// Never calls `fit38` during `Part.finish` (only Parquet output enforces 38 digits on emitted rows).
        dec_sum_bytes,
        var_samp,
        var_pop,
        stddev_samp,
        stddev_pop,
    } = .itself,
};
pub const GroupPlan = struct {
    /// The most keys that `Loop.coded` goes by. Whether they have few enough values together only the rows can tell.
    pub const most_coded = 4;
    /// Into how many parts the memory is divided, of which the bits of `values_within` take one, unless sizes are fixed.
    pub const bits_part = 3;
    pub const Loop = union(enum) {
        general,
        coded,
        /// Checked LIMIT + OFFSET for descending counts. Seal the union of
        /// local candidates only if the wanted-th lower bound strictly beats
        /// the sum of omitted maxima. Otherwise report a failed proof.
        /// Recount with general on the same snapshot, including eligible NULLs.
        candidates: usize,
        /// Seal only the first so many different values of the one key, NULL
        /// among them. If there are too few to be worth it, report a failed
        /// proof. Then group the same snapshot, of which only the rows with
        /// these keys matter. Where groups are nothing but their keys, all of
        /// them can be asked for at once by appearance, and no more is needed.
        first: First,
    };
    pub const First = struct {
        wanted: usize,
        order: union(enum) {
            /// As their first rows come. That says something of a prefix of
            /// the input only, so nothing below may fail on a row after it.
            appearance,
            by_value: struct {
                direction: @FieldType(SortKey, "direction"),
                nulls: @FieldType(SortKey, "nulls"),
            },
        },

        /// By appearance they have to be among about so many rows. If they
        /// aren't, few of the keys are different, and then there are so few
        /// groups that it is no use to leave any out.
        pub const look = 128 << 10;
    };
    keys: []const ProgramId,
    /// What each group keeps (deduplicated across calls that share a total, e.g. SUM and AVG).
    totals: []const Total,
    /// One per output aggregate column. Empty defaults to 1-to-1 `.itself` on `totals`.
    answers: []const Answer = &.{},
    loop: Loop = .general,
    purpose: Purpose = .answers,
    /// Fewer keys that make the same groups.
    enough: ?Enough = null,
    order: Order = .appearance,
    /// Whether the only reader lets go of nearly all groups as they come, and never has more than a few.
    passes: bool = false,
    /// Leave out rows that belong to none of the largest groups. Only for the general loop.
    only: ?Only = null,
    /// There is another way that reads all rows twice, but makes only few of the groups. Report a failed proof once a
    /// worker has more groups than it keeps to itself, if that way takes less.
    few: ?Few = null,
    /// If the read before it has `ReadPlan.counts`: the slot of that read which each total is about, or null for one that
    /// counts all rows. Otherwise empty, and the step takes no `Counted`.
    counts: []const ?usize = &.{},
    /// Set if each row group has keys of its own, as far as the footers know: how many there are at most. Then it's worth
    /// a look whether its rows are sorted by them.
    apart: ?u64 = null,
    /// What the only reader asks of a group, over the step's own columns. Groups that don't pass may be left out, but
    /// needn't be: the reader asks all the same. Neither this nor any answer can fail. Only if a failed proof leads
    /// elsewhere, since a footer that lies can bring back the key of a group that was left out.
    having: ?ProgramId = null,
    /// Whether the values of DISTINCT calls had better wait with their rows until all of a group are there. Otherwise
    /// each goes to a set at once. That is quicker only for few groups, if most rows have a value that was there shortly
    /// before.
    values_wait: Wait = .no,
    /// By total, or empty: between which numbers the values of its DISTINCT call are, if few groups and few numbers make it
    /// worth a bit for each value of a group. Another value may come all the same.
    values_within: []const ?KeysPlan.Span = &.{},
    /// Between which numbers the only key is, by the footers, if nobody asks more of the groups than which there are.
    /// Then a bit for each says that, if at least `rows` are to come: with fewer it takes longer to clear the bits. Another
    /// number may come all the same, and counts like any other.
    numbers: ?struct { span: KeysPlan.Span, rows: u64 = 0 } = null,
    /// What there is to read before any row is left out, if the files say so. The step tells by it early whether codes are
    /// worth it, and whether all rows can wait until they are grouped.
    size: ?struct { rows: u64, segments: u64 } = null,

    /// Which groups the only reader wants: so many of those with the most rows, or whose rows have the most different
    /// values of something. A group has at least as many rows as those, so one that was left out for having few rows has
    /// few of them too. An earlier look at the keys of the same
    /// rows says which can't be among them. It has to be the same rows, so the sources must be pinned, and no total may
    /// be able to fail for a group that isn't made. Its keys may: that look has worked them out for every row
    /// (`CellsPlan.can_fail`).
    pub const Only = struct {
        /// By the hash of `GroupPlan.enough.keys`, or of all keys if there is no such thing.
        cells: Sealed(Cells),
        /// Which of `GroupPlan.totals` counts all rows of a group, or the different values that are wanted.
        total: u32,
        /// LIMIT and OFFSET together. If fewer groups than that have a total of `Cells.least`, report a failed proof: one
        /// that was left out may be among them.
        wanted: usize,
        ties: Ties = .open,

        pub const Ties = enum {
            /// The reader goes by more than the number of rows, or nobody makes sure of the order in which they come.
            open,
            /// The reader goes by the number of rows alone and then by where the first one stood, and each worker gets
            /// its rows in the order of their positions. If all groups with two rows or more are there, the next ones
            /// are the first that have a single row. So with a `Cells.least` of two each worker lets as many of the
            /// first rows in other cells stay as groups are wanted, and there is nothing left to prove: before one that
            /// it leaves out, it has had enough others.
            by_position,
        };
    };
    /// What says whether the other way takes less. It makes all groups that have as many rows as the last one wanted.
    pub const Few = struct {
        /// It isn't worth it unless more rows than this are to be read.
        rows: u64,
        /// Which of `GroupPlan.totals` counts all rows of a group.
        total: u32,
        /// LIMIT and OFFSET together: so many of the largest groups.
        wanted: usize,
        /// Of groups with the same number of rows the first are wanted. Then of those with a single row it makes few.
        alone: bool,
    };
    pub const Wait = enum {
        no,
        /// There is another way in which they don't, and all workers tell those of one group apart. All rows of a group wait
        /// for the same worker. So report a failed proof once it is seen that one worker would have too much to do.
        unless_uneven,
        always,
    };
    pub const Purpose = enum {
        answers,
        /// Seal `MergeableGroups`, for a step that puts them together. The answers are there too.
        regroup,
        /// Seal `MergeableGroups` whose answers nobody works out: these are the groups of only a part of the input, and
        /// another program puts them together with the others'. A sum that is too large here may not be in the end.
        sent,
    };

    pub const Enough = struct {
        /// Indices of `GroupPlan.keys`, in order, at least one.
        keys: []const u32,
        /// It holds only if each of these tables has every key once. If one doesn't, all keys count.
        once: []const Sealed(Matches),
    };
    /// What the only reader of the groups makes of their order. Whoever doesn't need them numbered gets them share by
    /// share, each put together when it is asked for.
    pub const Order = enum {
        /// They are numbered as their first rows came.
        appearance,
        /// The same without writing down where those stood: one worker gets the rows in the order of their positions,
        /// so the groups are made in this order. Only in a plan that makes sure of it, and the step holds every tile to
        /// it.
        kept,
        /// They come in any order, and each says in `Tile.positions` where its first row stood. Only for a sort that
        /// goes by that among equals, and for groups that are made of them.
        told,
        /// The reader makes the same of them in any order.
        any,
    };
};
/// Makes groups by fewer keys of those that an earlier step has sealed. What they keep to answer their calls, it knows
/// from them.
pub const RegroupPlan = struct {
    groups: Sealed(MergeableGroups),
    /// By their slots there, as are the calls.
    keys: []const usize,
    calls: []const usize,
    /// Whether another step puts these together.
    for_regroup: bool = false,
};
/// Key programs see their own input. The residual sees left then right
/// before padding. The current physical join probes left and builds right.
pub const Join = struct {
    pub const Kind = enum { inner, left, semi, anti, not_in };
    kind: Kind,
    left_keys: []const ProgramId,
    right_keys: []const ProgramId,
    residual: ?ProgramId = null,
    /// The same join for rows that something fails on, if that takes another one. The binder says how, and
    /// `joins.ordered` makes `Bound.on_pairs` of it. After that no join has it any more.
    on_pairs: ?OnPairs = null,
    /// The columns of a row that goes on, counted over the left side's and then the right side's. SEMI, ANTI and NOT IN
    /// have only the left side's. Null for all of them, in their order: so the binder leaves it, since joins can change
    /// places until `joins.ordered` is through.
    out: ?[]const usize = null,
    /// The query is put together as if no two rows of the right side had the same keys. If two have, that is no proof of
    /// anything, and `Bound.root` has to be made instead.
    once: bool = false,
    /// Whoever asked says that no two rows of the right side have the same keys, and wants to be told if two have. So
    /// this join stays where it was written: its right side is always the one that is held, and has all of its rows.
    unique: bool = false,
    /// In the form for rows that something fails on: this join has more keys in the query, and here pairs are tested with
    /// them. The usual form doesn't look for these keys in the footers, so this one mustn't either.
    had_more_keys: bool = false,
    /// The right side's keys are some that an earlier read has found in this very column of the left side, as with
    /// `Cut.column.seen`.
    again: bool = false,
    /// The right side is a SEMI JOIN by the same key that leaves just the rows an earlier read of its source has found.
    /// Each of them has to be there, and once. Otherwise that is no longer the same source.
    complete: bool = false,
    /// The first join of some, if nobody can see the order of their rows. That would need the largest table read. But
    /// at most `largest` rows of it pass its conditions, and of the one that is read instead at least `read` do. For
    /// --explain.
    instead: ?struct { read: u64, largest: u64 } = null,

    /// Whether the right side may lose rows before the join, because nothing above it would have kept their pairs.
    /// Every rule that takes a condition below a join asks this. A row of LEFT would go on without its partner, and of keys
    /// that have to be there once somebody has to see all rows.
    pub fn rightMayLoseRows(j: Join) bool {
        return j.kind == .inner and !j.unique;
    }

    pub const OnPairs = struct {
        /// Which of the keys stay that, at least one: those that can't fail, or else the first.
        keys: []const usize,
        /// What each pair of rows with the same keys is tested with: all of `parts` in their order.
        residual: ?ProgramId,
        parts: Parts,
        /// What the rows of the left side and those of the right side have to pass before. These are conditions from
        /// above the join that can fail, and there they are asked again. A row that one drops is compared with none.
        /// Where one can't be worked out, the row stays: whether that is an error is for the condition above to say.
        before: [2][]const ProgramId = .{ &.{}, &.{} },

        /// What can't fail comes first, so that the rest is asked about as few pairs as can be. Then come the
        /// equalities. Where they are keys they are worked out for every row, but the rest only for pairs that all of
        /// them are true of. It must not be asked about any others here either.
        pub const Parts = struct { sure: ?ProgramId = null, equal: ?ProgramId = null, rest: ?ProgramId = null };
    };

    /// Whether it never looks at a held row: all it asks is whether a key is there. A NOT IN with several keys has to
    /// compare each of them if one is NULL.
    pub fn asksOnlyForKeys(j: Join) bool {
        return j.residual == null and switch (j.kind) {
            .inner, .left => false,
            .semi, .anti => true,
            .not_in => j.right_keys.len == 1,
        };
    }
};
/// An earlier step, by what it seals. So a step that reads held rows can't be given a set of keys. Only what plans such
/// a step makes one.
pub fn Sealed(comptime What: type) type {
    return struct {
        step: StepId,

        /// `products` are those of `step.inputs`.
        pub fn from(sealed: @This(), step: Step, products: []const Product) !What {
            for (step.inputs, products) |input, product| if (input == sealed.step) return switch (product) {
                // Whoever holds rows can say which keys they have too.
                .matches => |it| if (What == Matches) it else if (What == Keys) it.keys else error.UnexpectedProduct,
                inline else => |it| if (@TypeOf(it) == What) it else error.UnexpectedProduct,
            };
            return error.ProductMissing;
        }
    };
}
/// Seals `Keys`.
pub const KeysPlan = struct {
    keys: []const ProgramId,
    /// Where all keys lie, by the footers, if it takes little to have a bit for each value in between. Then no key is
    /// held, not even while the rows are read.
    span: ?Span = null,
    /// They are few whole numbers, and `Keys.key_set` has to be a list of them.
    listed: bool = false,

    /// Whole numbers, both ends included.
    pub const Span = struct { lo: i64, hi: i64 };
};
/// Seals `Cells`, or reports a failed proof if too many rows would be left.
pub const CellsPlan = struct {
    keys: []const ProgramId,
    /// All of the grouping's keys that can fail, in its order, whether they are counted or only follow from those that
    /// are. They are worked out for every row: whoever leaves out rows after this never asks them about those.
    can_fail: []const ProgramId = &.{},
    /// No more rows than this come, if the files say so. Only how memory is divided goes by it.
    rows: ?u64 = null,
    how: How,
    /// `GroupPlan.Only.wanted` of who groups the rows after this.
    wanted: usize,
    /// Whether that one needs as many keys with two rows or more. If they aren't there, that is a failed proof too.
    must_repeat: bool = true,
    /// Not the groups with the most rows are wanted, but those whose rows have the most different values of something.
    /// None has more of these than rows, nor more than this. So if a key needs more rows than that to be left, no group
    /// can prove anything, and that is a failed proof as well. The files say this, so it decides no more than that.
    values: ?u64 = null,

    pub const How = union(enum) {
        /// All workers count in the same cells, which several keys may share, and which take at most so many bytes. If there
        /// can't be many rows they take less: eight bytes for each are enough.
        in_cells: usize,
        /// All workers write down the hash of each row's key, or of each code with its number of rows, and then count how
        /// often each comes, up to 65,535 times. Two keys whose hashes share the first 48 bits are counted as one, so a
        /// key never gets fewer rows than it has.
        written,
    };
};
/// Seals `Matches`.
pub const BuildPlan = struct {
    keys: []const ProgramId,
    /// The columns of the step's input that are held, in their order. The others are there only for the keys. A held row
    /// has a place for them too, so that all count its columns alike, but nothing is in it.
    holds: []const usize,
    /// For each key the held column of the step's input that it is, as that input stands here. Null for a key that has to
    /// be worked out. A step keeps such a column only once. It never goes by a tile for this: a program may return the
    /// memory of a column for one tile, where it changes nothing, and other memory for the next.
    key_slots: []const ?usize,
    /// If a complete key is there twice, it seals nothing and reports a failed proof.
    once: bool = false,
    /// If a complete key is there twice, the query fails with `error.DuplicateBuildKey`. See `Join.unique`.
    unique: bool = false,
    /// The rows' only key has to be each of these once, and nothing else. If it isn't, their source has changed since
    /// the keys were read there, and that ends the query. The keys are `KeysPlan.listed`.
    expects: ?Sealed(Keys) = null,
    /// If more rows come, holding the other side is less work, and that is a failed proof.
    most: Most = .{},

    pub const Most = struct {
        /// If set, these are the left rows of a join that is turned round (`MarksPlan`), which go on in their order.
        rows: ?u64 = null,
        /// The first ones already show how many there will be. Once `shown` are there, no more than `part` of every
        /// `of` rows passed so far may be among them.
        share: ?struct { shown: u64, part: u64, of: u64 } = null,
    };
};
pub const ProbePlan = struct {
    keys: []const ProgramId,
    does: Does,
    /// The columns of a row that goes on, and those that `also` reads. Nobody looks at the others.
    out: []const From,
    reads: []const From = &.{},

    /// A column of this side's row or of the held one's.
    pub const From = union(enum) { this: usize, held: usize };

    pub const Does = union(enum) {
        /// A row stays or goes, by whether its key is there.
        keep: struct {
            table: Sealed(Keys),
            when: When,
            /// This step, if the read of its arm may ask in its place. A tile that it asked for says so.
            step: ?StepId = null,
        },
        /// The same, by whether `also` is true for the row with any that has its key.
        keep_if: struct { table: Sealed(Matches), when: When, also: ?ProgramId = null },
        /// A row goes out once with each that has its key and that `also` is true for.
        pair: struct { table: Sealed(Matches), unmatched: enum { drop, nulls }, also: ?ProgramId = null },
    };
    /// `not_in` is SQL's: a NULL on either side leaves the answer open, and then the row goes.
    pub const When = enum { there, not_there, not_in };

    pub fn also(plan: ProbePlan) ?ProgramId {
        return switch (plan.does) {
            .keep => null,
            inline .keep_if, .pair => |does| does.also,
        };
    }

    /// The step that holds the other side.
    pub fn held(plan: ProbePlan) StepId {
        return switch (plan.does) {
            inline else => |does| does.table.step,
        };
    }
};
/// A join turned round: `held` has its left rows, and the right ones come by. Each held row remembers what it needs of
/// those that belong to it. Seals `StoredRows`, the held rows in their order, once the last one has come by.
pub const MarksPlan = struct {
    held: Sealed(Matches),
    /// Of the rows that come by.
    keys: []const ProgramId,
    /// The rest of the ON condition. It reads the left side's columns, for each of which `left` says the held one that
    /// it is, and after them those that come by. It can't fail.
    also: ?ProgramId = null,
    reads: []const usize = &.{},
    left: []const usize = &.{},
    does: union(enum) {
        /// A row stays if one belongs to it, or if none does. `out`: the held columns that go on. `after` is an earlier
        /// such step over the same held rows, and what that one left out stays out.
        keep: struct { there: bool, out: []const usize, after: ?Sealed(StoredRows) = null },
        /// Each row is a group: these held columns, and then how many rows belong to it that have a value in this
        /// column of theirs. Null counts as count(*) does, where a row without any goes on by itself. It is a failed
        /// proof if two rows would be one group.
        count: struct { keys: []const usize, of: []const ?usize },
    },
};
/// A column of a source as a query uses it.
pub const ReadSlot = union(enum) {
    column: Physical,
    /// Which row of the source it is: a whole number, never NULL. The first row of the first file is 0, and each file
    /// goes on where the one before it ended, by the row counts in their footers, also over what is never read. So it is
    /// the same in every read of these files. READ alone makes it, for a pinned source whose rows have been counted. No
    /// query can name it, and no answer has it.
    position,

    pub const Physical = struct { id: ColumnId, wants: Wants = .value };

    /// Presence: every use of the slot only asks whether a row has a value. It
    /// is a nullable BOOLEAN, TRUE where the row has one and NULL where it or
    /// a group around it is NULL. READ takes that from a Parquet file's levels
    /// alone and converts no value. In a CSV file it goes by whether the field
    /// is NULL, and looks at the value only if `Source.may_not_fit` has the
    /// column. So the files need not agree on the column's type.
    ///
    /// Group: the same for a group around the column, the one that the first
    /// so many names of its path lead to. It is TRUE where that group exists,
    /// even if all in it is NULL. The number is at least one and less than the
    /// path has names, and nothing on the path is repeated. READ decodes the
    /// column once for all slots that name it.
    pub const Wants = union(enum) { value, presence, group: u16 };

    /// Inline for the same reason as in `Id`.
    pub inline fn of(index: usize) ReadSlot {
        // A name for it, or it would be written to where the result goes, which is that stack.
        const slot: ReadSlot = .{ .column = .{ .id = ColumnId.of(index) } };
        return slot;
    }

    pub fn physical(slot: ReadSlot) ?Physical {
        return if (slot == .column) slot.column else null;
    }
    /// Whether it asks the column for anything.
    pub fn reads(slot: ReadSlot, id: ColumnId) bool {
        return slot == .column and slot.column.id == id;
    }
    pub fn isValueOf(slot: ReadSlot, id: ColumnId) bool {
        return slot.reads(id) and slot.column.wants == .value;
    }
};
pub const ReadPlan = struct {
    /// What the file may rule out. Row groups can use footer statistics and membership
    /// of stored equality literals. Full pruning can also use page indexes, test other
    /// predicates on dictionaries and rule out a group by looking for NaNs.
    pub const Pruning = enum {
        full,
        row_groups,
        none,

        pub fn membership(self: Pruning, column: @FieldType(Cut, "column")) bool {
            return switch (self) {
                .full => true,
                .row_groups => column.stored_keys,
                .none => false,
            };
        }

        pub fn dictionary(self: Pruning, column: @FieldType(Cut, "column"), has_bloom: bool) bool {
            return self.membership(column) and (self != .row_groups or !has_bloom);
        }
    };

    pruning: Pruning = .full,
    source: SourceId,
    /// Preserve bound slot order.
    columns: []const ReadSlot,
    /// No step looks at these columns in this read, though its relation has
    /// slots for them. READ may leave them out.
    unread: []const ColumnId = &.{},
    /// If set, the keeper looks at no more than the first so many rows:
    /// - `.about`: end with the whole segment that reaches `n` among segments
    ///   the cuts leave (`GroupPlan.First.appearance`). A keeper that needs more
    ///   reports a failed proof. Never together with `best_first` or `wanted`.
    /// - `.exact`: hand out just the first `n` rows of the source in file order,
    ///   slicing the row group that crosses `n`. Never together with `best_first`.
    first_rows: ?FirstRows = null,
    /// About how many of its rows may be enough for a LIMIT without an order.
    /// READ says in Reader.promising which segments have so many by their
    /// footers (`.segments`), or which first surviving nonempty segment should
    /// run its first tile before later workers start (`.first_tile`, for local
    /// filtered or joined reads). It may delay later visits and what they fetch,
    /// and nothing else: only the keeper can say that it has enough. Never with
    /// best_first or first_rows.about.
    wanted: ?Wanted = null,
    cuts: []const Cut = &.{},
    /// The filter of the rows step right after this read. READ may evaluate it
    /// on the columns it reads, and then leave the others undecoded where no
    /// row passes. It marks a tile with it, and lends none if no row passes.
    /// A reader that doesn't evaluate it lends every slot for that step.
    ///
    /// An error counts from its row on: rows before it go out first, and it
    /// comes only if that row is still wanted. Damage among the values of
    /// rejected rows alone is no error.
    filter: ?struct {
        program: ProgramId,
        /// All that the program reads.
        reads: []const ColumnId,
        /// Columns that nothing but this filter reads.
        only: []const ColumnId,
        /// The static column cuts together imply the filter. Only then does it
        /// take no evaluation where an entire chunk passes them. READ may then
        /// omit the filter-only columns, or forward a raw frame.
        implied: bool,
        /// Every row is asked, or the code that it has. A file can say that a column's pages all go by its dictionary, and
        /// then an entry that isn't there is in no row. This is for whoever doesn't take the file's word.
        by_rows: bool = false,
        /// Top-level AND parts of `program`, in original order, when splitting
        /// yields at least one single-column part; empty otherwise.
        parts: []const FilterPart = &.{},
    } = null,
    /// Probes of this arm that drop a row whose key a join's other side hasn't, where the key is made of columns of this
    /// read. READ may ask before them, after its filter and with the lookup that it is lent for each, and leave the other
    /// columns undecoded where no row stays. It marks a tile with those that it has asked for. They stand in the order of
    /// their steps, and whoever opens the read puts those first that leave the fewest rows, and leaves out what spares
    /// the joins nothing.
    tests: []const KeyTest = &.{},
    /// The keys that probes of this arm look up. READ had better leave them in codes, if the file has some: what an entry
    /// of a dictionary finds is looked up once, however many rows have it.
    looked_up: []const ColumnId = &.{},
    /// Raw is for identity copies. Forward a filtered frame only with proof
    /// of the whole predicate, including NULLs. Otherwise send tiles. That
    /// doesn't hold for a read with a copy-only slot: it sends frames alone.
    ///
    /// On tiles, any value column may be plain or dictionary-coded, even in
    /// decoded mode. The form may change between tiles. Codes asks READ to
    /// preserve available codes. Every consumer must also handle plain values.
    mode: enum { decoded, codes, raw } = .decoded,
    /// Read first the segments that can hold the best values of this column,
    /// and tell the keeper what is still to come. Only for a sort with a limit
    /// that is fed by this read alone, and only where no step can fail on a
    /// row: which segments are never read must not decide whether a query
    /// fails. A reader that knows no bounds may ignore it.
    best_first: ?BestFirst = null,
    /// Begin with so many segments from all over the files, or half of them. The keeper gives up if too many rows come, and
    /// otherwise sees only at the end those that lie there. A reader may ignore it.
    sampled: usize = 0,
    /// The keeper after this read takes a `Counted` for a whole row group in place of its rows, and gets the same from it.
    /// READ hands one out where it can count all columns by their dictionaries, and rows everywhere else. With a `filter`
    /// it counts only what that keeps, and the step that has the same one is passed by. `places`: it also says where each
    /// value comes first. `rows`: only how many rows there are is asked, which the rows themselves mostly say sooner.
    /// `plan_check.zig` has what else has to be true of such a read and its steps.
    counts: enum { none, times, places, rows } = .none,
    /// Which slot of `columns` holds the group key when `counts` counts by a key.
    count_key: usize = 0,
    /// All that the keeper after this read asks is which rows there are, not how many have the same in all columns. So
    /// before a whole row group READ offers `Values` if its dictionaries have few enough. `but_null`: nor does it matter
    /// whether its only column is NULL anywhere. See `plan_check.asksWhich`.
    which: enum { none, all, but_null } = .none,
    /// The workers have in common which rows have come, so the last ones that are missing can come at any time. Then READ
    /// counts a row group in parts, and offers its `Values` again before each.
    which_in_common: bool = false,
    window: Window = .{},

    /// Top-level AND part of `ReadPlan.filter.program`, preserving original order.
    pub const FilterPart = struct {
        program: ProgramId,
        /// Slot in `ReadPlan.columns` if this part reads no other column, else null.
        only: ?usize = null,
    };

    /// Whether READ may make several segments of a large row group. Not where
    /// one is copied as it is, where the footers' bounds of whole row groups
    /// say what to read first, or where a few rows will do.
    pub fn divides(plan: ReadPlan) bool {
        return plan.mode != .raw and plan.best_first == null and
            (plan.first_rows == null or plan.first_rows.? == .exact) and plan.wanted == null;
    }

    /// Whether the segment is read that has so many rows before it.
    pub fn reaches(plan: ReadPlan, rows: usize) bool {
        return if (plan.first_rows) |most| rows < most.rows() else true;
    }

    /// Whether so many rows may be enough for a LIMIT.
    pub fn satisfied(plan: ReadPlan, rows: usize) bool {
        return if (plan.wanted) |most| rows >= most.rows else false;
    }

    pub const FirstRows = union(enum) {
        about: usize,
        exact: usize,

        pub fn rows(self: FirstRows) usize {
            return switch (self) {
                .about, .exact => |n| n,
            };
        }
    };

    pub const Wanted = struct {
        rows: usize,
        /// Whether every row the reader hands out counts toward `rows` (no filter or join drops rows).
        keeps_all: bool = true,
        /// Probe the first surviving nonempty segment's first tile before waking later workers.
        /// Used for local filtered or joined reads under an unordered LIMIT.
        first_tile: bool = false,
    };
};
pub const KeyTest = struct {
    /// The probe. No step before it can fail on a row.
    step: StepId,
    /// The step that holds the other side.
    held: StepId,
    /// One for each key. The read has a slot for each that wants its value.
    columns: []const ColumnId,
    /// How many rows the other side would have if nothing had left any out, by the footers. Null if they don't say.
    all: ?u64 = null,
    /// As in a column cut: an earlier read has found these keys in the same columns.
    seen: bool = false,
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
    /// The most bytes in one request for a row-group span or a page feed.
    /// Separate metadata requests are outside this limit. A longer range takes
    /// several, which may be under way together. Zero leaves every range
    /// whole. It has no say in what is copied as it is stored.
    part: usize = 0,
};

pub const Text = []const u8;
/// The order of text everywhere, byte by byte. For `std.mem.sort`.
pub fn textBefore(_: void, a: Text, b: Text) bool {
    return keyOrder(a, b) == .lt;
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
    /// Whether this dictionary is expected to cover the rest of the segment.
    /// False for chunks whose encoding_stats show PLAIN fallback pages.
    whole: bool = true,
};
/// The bits of a column or a tile, one for each lane. No bits at all means that every one is set.
pub fn isSet(bits: []const u64, lane: usize) bool {
    return bits.len == 0 or bits[lane / 64] >> @intCast(lane % 64) & 1 != 0;
}
pub const Column = struct {
    /// Set bits are present. Empty means all present. There may be more words than the tile has lanes for, and the bits
    /// after its last lane mean nothing: a tile can lend the first lanes of a longer one. Never go by the value of an
    /// absent lane, nor by its code. The value is initialized all the same, so that a loop may load it with others.
    valid: []const u64 = &.{},
    data: union(enum) {
        boolean: []const bool,
        int: []const i64,
        wide: []const i128,
        double: []const f64,
        bytes: []const Text,
        dictionary: Dictionary,
        /// A slot used only by Tile.passed_filter, in a reader's tile. Never a SQL NULL.
        omitted,
    },

    /// How its values are stored, be they in codes or not. Not for a slot that is omitted, which has none.
    pub fn lane(column: Column) Lane {
        return switch (column.data) {
            .dictionary => |dictionary| dictionary.values,
            .omitted => unreachable,
            inline else => |_, tag| @field(Lane, @tagName(tag)),
        };
    }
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
/// Rows on their way from a reader to a step, or from one step to the next.
/// `shapes.zig` makes every kind of tile for tests, and the driver checks with it in Debug what it is offered.
pub const Tile = struct {
    /// Each has a value or a code for every lane, and may have more.
    columns: []const Column,
    /// Never 0 in an offer. All lanes may be excluded, and there may be no columns. A step's tile may be of any length.
    len: usize,
    /// Driver stamps the phase-wide segment before the first take, including
    /// the arm offset. Only a reader that has Reader.VTable.rest says itself
    /// where a segment stands in the input: once for each place over all of the
    /// source's files. Streaming steps preserve it. A tile never spans segments.
    segment: u64 = 0,
    /// Offset within this segment, including masked lanes. Fanout assigns
    /// consecutive output ordinals across tiles and padded rows.
    first: u64 = 0,
    /// Where each lane's row stands, if `segment` and `first` don't say it: they are then only where it was read. Rows
    /// that come like this have no order among each other. Only from `GroupPlan.Order.told`, and only to a step that
    /// asks `position` and nothing else.
    positions: []const Position = &.{},
    /// Empty means all lanes are kept. Otherwise one word for every 64 lanes or part of them, with no bit set after the
    /// last lane. Excluded lanes must contain initialized values of their Zig storage type. Flat
    /// text slices must remain readable for the tile's lifetime (use ""). Regardless of valid, an excluded lane may
    /// hold an out-of-range dictionary code or a number outside its SQL type. Check keep before indexing by a code or
    /// doing anything that could fail on that lane. Excluded lanes must never affect the result or cause an error.
    keep: []const u64 = &.{},
    /// This filter is true for every kept lane. The matching rows step skips it
    /// and clears the mark on use.
    passed_filter: ?ProgramId = null,
    /// Steps in this arm whose exact keep test has already been applied to every surviving lane. Only the named step can
    /// skip its lookup. It stays with the tile as long as each lane is the same row with the same keys, and `keep` loses
    /// lanes but gets none.
    asked: []const StepId = &.{},

    pub fn position(t: Tile, lane: usize) !Position {
        std.debug.assert(lane < t.len);
        if (t.positions.len > 0) return t.positions[lane];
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
/// What one call of a reader came to. `passed`: it went over at least one row,
/// and none of them is wanted. These are at most a tile, or a whole segment
/// that its dictionaries rule out. It returns instead of searching on, because
/// only the driver knows whether the segment is still needed. No step hears of
/// it. `counted`: a whole row group at once, only if `ReadPlan.counts` asks for that. `values`: before a row group, only
/// if `ReadPlan.which` asks for that. `Feedback.known` answers it.
pub const Next = union(enum) { offer: Offer, passed, counted: Counted, values: Values };
/// What rows a row group could have: each row that the keeper wants is like one of these in all columns. Any reader may
/// offer them. Nothing says that a row is like one, nor how many are, so they are no rows and aren't handed on: the keeper
/// only says if rows like these, whichever there are and however often, would leave all it has as it is, the first
/// positions too. There can be more of them than a tile has, and they live as long as one.
pub const Values = struct { segment: u64 = 0, len: usize, columns: []const Column };
/// All rows of a row group, or of a part of it with `ReadPlan.which_in_common`, as how often each value comes. Nothing
/// says which rows have it, nor what the other columns have there, so this is only for a step for which neither matters.
/// It isn't an `Offer`: it goes from the reader to the keeper and can't be handed on. It lives as long as a tile.
pub const Counted = struct {
    /// As in `Tile`.
    segment: u64 = 0,
    rows: u64,
    /// One for each slot of the read, or the one counted key slot when grouping.
    columns: []const Counts,
    /// The filter that these rows have passed, if there is one: the others aren't in here.
    passed_filter: ?ProgramId = null,

    pub const Counts = struct {
        /// The column's dictionary. One that comes 0 times says nothing, and no step may look at it.
        values: Plain,
        /// How many rows have each of them.
        times: []const u64,
        /// How many rows are NULL.
        absent: u64,
        /// The first row that has each of them, as in `Tile.first`, if `ReadPlan.counts` asks for that.
        first: []const u32 = &.{},
        /// The first row that is NULL, as in `Tile.first`, when `first` is asked for and `absent > 0`.
        absent_first: ?u32 = null,
        /// With `first`: the ones that some row has, by where the first of those is.
        in_order: []const u32 = &.{},
    };

    /// Whether every column has just as many rows as there are.
    pub fn check(counted: Counted) !void {
        for (counted.columns) |column| {
            const entries = switch (column.values) {
                inline else => |values| values.len,
            };
            if (entries != column.times.len) return error.BadCounts;
            const places = column.first.len > 0 or column.absent_first != null;
            if (places and (column.first.len != entries or (column.absent > 0) != (column.absent_first != null)))
                return error.BadCounts;
            var rows = column.absent;
            var come: usize = 0;
            for (column.times) |n| {
                rows = try std.math.add(u64, rows, n);
                come += @intFromBool(n > 0);
            }
            if (places) {
                // None is in the list twice. A filter takes some of them away later, and those stay in it.
                for (column.in_order, 0..) |code, i| {
                    if (code >= entries) return error.BadCounts;
                    if (i > 0 and column.first[column.in_order[i - 1]] >= column.first[code]) return error.BadCounts;
                    come -= @intFromBool(column.times[code] > 0);
                }
                if (come > 0) return error.BadCounts;
            }
            if (rows != counted.rows) return error.BadCounts;
        }
    }
};
/// Frozen membership, shared through the last pump. A range denotes a
/// proven gapless set. The sorted form has unique keys in ascending order.
pub const Membership = union(enum) {
    range: struct { lo: i64, hi: i64 },
    sorted: []const i64,
    /// Each bit stands for `1 << shift` values from `base` on, and says whether any of them is a key.
    dense: struct { base: i64, bits: []const u64, shift: u6 = 0 },

    /// Whether any key can be in there. It says so of some places without one, and never the other way round.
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
                const first = @as(u64, @bitCast(@max(lo, d.base) -% d.base)) >> d.shift;
                const last = @as(u64, @bitCast(hi -% d.base)) >> d.shift;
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

    pub const Cmp = enum { eq, ne, lt, le, gt, ge };

    /// The whole numbers that it is, if a step was told to list them (`KeysPlan.listed`).
    pub fn numbers(set: KeySet) error{InvalidPlan}![]const i64 {
        return switch (set) {
            .none => &.{},
            .keys => |all| if (all == .int) all.int else error.InvalidPlan,
            else => error.InvalidPlan,
        };
    }

    /// The non-NULL values that pass `<col> <op> <val>`, or `.all` when no tighter cut applies.
    pub fn compared(arena: std.mem.Allocator, val: ScalarValue, op: Cmp) !KeySet {
        return switch (val) {
            .null_ => .none,
            .boolean => |v| switch (op) {
                .eq => .{ .keys = .{ .boolean = try arena.dupe(bool, &.{v}) } },
                .ne => .{ .keys = .{ .boolean = try arena.dupe(bool, &.{!v}) } },
                else => .all,
            },
            .double => |v| if (std.math.isNan(v)) switch (op) {
                .eq, .ge => .{ .keys = .{ .double = try arena.dupe(f64, &.{v}) } },
                .gt => .none,
                else => .all,
            } else switch (op) {
                .eq => .{ .keys = .{ .double = try arena.dupe(f64, &.{v}) } },
                .ne => .all,
                .lt => .{ .range = .{ .double = .{ .upper = v, .upper_inclusive = false } } },
                .le => .{ .range = .{ .double = .{ .upper = v, .upper_inclusive = true } } },
                .gt => .{ .range = .{ .double = .{ .lower = v, .lower_inclusive = false } } },
                .ge => .{ .range = .{ .double = .{ .lower = v, .lower_inclusive = true } } },
            },
            inline .int, .wide, .bytes => |v, tag| switch (op) {
                .eq => .{ .keys = @unionInit(Plain, @tagName(tag), try arena.dupe(@TypeOf(v), &.{v})) },
                .ne => .all,
                .lt => .{ .range = @unionInit(Range, @tagName(tag), .{ .upper = v, .upper_inclusive = false }) },
                .le => .{ .range = @unionInit(Range, @tagName(tag), .{ .upper = v, .upper_inclusive = true }) },
                .gt => .{ .range = @unionInit(Range, @tagName(tag), .{ .lower = v, .lower_inclusive = false }) },
                .ge => .{ .range = @unionInit(Range, @tagName(tag), .{ .lower = v, .lower_inclusive = true }) },
            },
        };
    }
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
        /// Only equalities to literals stored in the column's physical type.
        stored_keys: bool = false,
        /// The keys were found by reading this very column. A footer that says
        /// a chunk has none of them can only be wrong, so the values decide.
        seen: bool = false,
    },
    /// Disjunction of non-empty AND branches; each branch is an AND of `.column` or nested `.any` cuts
    /// (never `.keys_of`, `.scalar_cmp`, or `seen = true`).
    /// An `.any` with no branches is `.none`; an empty branch is `.every`. The planner emits neither.
    /// Top-level cut indices stay 1-to-1 between `ReadPlan.cuts` and the driver's resolved cuts.
    any: []const []const Cut,
    /// Plan only. The keys that an earlier phase will have sealed, a join
    /// table's or the candidate groups'. The driver makes it a column cut
    /// before it opens the reader, or `positions`.
    /// `seen`: as in a column cut. Keys of candidate groups always are.
    keys_of: struct { producer: StepId, at: union(enum) { column: ColumnId, position }, seen: bool = false },
    /// The rows with these positions and no others, ascending, each once. No footer has a say in it.
    positions: []const i64,
    /// Plan only. A comparison with a sealed scalar product resolved before opening the reader.
    scalar_cmp: struct { producer: StepId, column: ColumnId, op: KeySet.Cmp },
};

/// What the segments after one can hold at best, by their footers, also those
/// that other workers are in or through with: a column of one row, in the order
/// of ReadPlan.best_first. Null says nothing is known. A NULL in it says that a
/// NULL is the best there can be, so with NULLs last not one value is left. A
/// footer can be incorrect, so this counts only together with every segment
/// before it. It lives as long as the reader.
pub const Rest = struct {
    best: ?Column = null,
    /// The same of each segment after that one, as far as anything is known. None can hold better than the one before,
    /// apart from those of which nothing is known, which come first.
    later: []const Rest = &.{},
};

pub const Feedback = struct {
    /// Only the driver sets this to release one worker. Steps report Reply.enough.
    stop: bool = false,
    /// The answer to `Next.values`, in the call right after it and in no other: rows like these would change nothing. The
    /// reader still passes the row group by only if it's sure that these are all it can have. A NULL that it has left out
    /// because of what the footer says is one of them, unless `ReadPlan.which` is `but_null`.
    known: bool = false,
};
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
    /// For ReadPlan.filter, by any worker. It outlives the reader.
    evaluator: Evaluator,
    lent: Lent,
) anyerror!Reader;
/// What the steps after a reader lend it, to ask in their place.
pub const Lent = struct {
    /// For each worker, a lookup for each of ReadPlan.tests. Only that worker may use it, and only in nextTile. Without
    /// them the reader leaves the tests to their steps.
    lookups: []const []const Lookup = &.{},
    /// How many segments the arms before this one had. A tile goes on with a number that counts them too, and a lookup
    /// has to hear the same one from the reader as from the step.
    before: u64 = 0,
    /// For each worker, room to say where a call of it failed. A reader writes there just before it returns the error,
    /// and never of a failure that nobody hears of. If `open` itself fails, it uses the first.
    failed: []?Place = &.{},
    /// For each worker, room to count the rows it went on by and the rows the WHERE kept. Empty means nothing is
    /// counted. Each worker owns its slot until the arm ends.
    seen: []Seen = &.{},

    pub fn fail(lent: Lent, worker: usize, at: Place) void {
        if (worker < lent.failed.len) lent.failed[worker] = at;
    }
};
pub const Reader = struct {
    ctx: *anyopaque,
    vtable: *const VTable,
    /// Hint for how much of this arm to try before waking later workers.
    /// Positive, counted in this arm's visiting order, and a hint rather than a
    /// promise about the answer: a footer can be incorrect.
    /// - `.segments`: until all visits `< mark` are through, the driver starts
    ///   none after them and the reader fetches none of their data ahead of time.
    /// - `.first_tile`: for local filtered or joined reads under an unordered
    ///   LIMIT, `mark - 1` is the first surviving nonempty segment; its predecessors
    ///   finish first, and later segments wait until its first tile is through
    ///   (or it leaves).
    /// Null is no hint.
    promising: ?Promising = null,
    /// Only from a reader that made several segments of a row group: for each
    /// segment, how many row groups of all files come before the one it is of.
    groups_before: []const u64 = &.{},
    /// If it hands out some segments before their turn (`ReadPlan.sampled`): which one each is in the order of the rows.
    places: []const usize = &.{},
    /// No more rows than this are to be read. Those of row groups that a footer or a Bloom filter rules out don't
    /// count.
    rows: u64 = std.math.maxInt(u64),
    /// More pumps than this would find nothing to do. Not a promise either: with fewer than a read could use, or with
    /// none, the workers fetch for themselves, and it takes longer.
    pumps: usize = std.math.maxInt(usize),

    pub const Promising = union(enum) {
        /// Wait until all visits `< mark` have finished before starting `>= mark`.
        segments: usize,
        /// Wait until predecessors `< mark - 1` have finished before starting `mark - 1`,
        /// and until `mark - 1` has delivered its first tile (or left) before starting `>= mark`.
        first_tile: usize,

        pub fn mark(p: Promising) usize {
            return switch (p) {
                .segments => |m| m,
                .first_tile => |m| m,
            };
        }
    };
    pub const VTable = struct {
        segment: *const fn (*anyopaque, usize, usize) anyerror!bool,
        nextTile: *const fn (*anyopaque, usize, Feedback) anyerror!?Next,
        pump: ?*const fn (*anyopaque) void = null,
        close: *const fn (*anyopaque) void,
        deinit: *const fn (*anyopaque) void,
        /// Only from a reader that goes best first. Then segment n is the nth
        /// to visit, and its tiles say in Tile.segment where it stands in the
        /// file, which decides between equal rows. The answer is about every
        /// segment after n and lives as long as the reader.
        rest: ?*const fn (*anyopaque, usize) Rest = null,
        /// No segment after this one is needed any more, so none of them has to be fetched ahead of time. Any worker may
        /// say so, and a later call only counts if it names an earlier segment. A reader may ignore it.
        until: *const fn (*anyopaque, usize) void = never,
    };
    fn never(_: *anyopaque, _: usize) void {}
    /// Assign consecutive segments from zero, keeping the head active.
    /// False means past EOF. A skipped segment succeeds with zero tiles.
    /// A changed object ends the query.
    pub fn segment(r: Reader, worker: usize, n: usize) !bool {
        return r.vtable.segment(r.ctx, worker, n);
    }
    /// Consume through null or close. An offer expires on this worker's next
    /// call. Copy anything retained. Other workers cannot expire this tile.
    /// On stop, release this worker's borrow and credits and return null.
    /// This is safe repeatedly, between segments, after errors and after close.
    /// Propagate OutOfMemory to the driver without shrinking the tile or
    /// retrying locally.
    pub fn nextTile(r: Reader, worker: usize, feedback: Feedback) !?Next {
        return r.vtable.nextTile(r.ctx, worker, feedback);
    }
    /// One synchronous range at a time per caller. Refill on completion until
    /// EOF or close. Save range errors for the worker that demands
    /// the failed input. Unused lookahead cannot fail a LIMIT. READ owns
    /// each credit until I/O completes and the last borrow ends. The head
    /// worker can claim unclaimed work under the same credits if pumps fail
    /// to start. Reserve head progress independently of lookahead.
    pub fn pump(r: Reader) void {
        if (r.vtable.pump) |f| f(r.ctx);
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
    ctx: *const anyopaque, // private to the step that made it: a window's isn't a group's
    len: usize,
    gather: *const fn (*const anyopaque, []const usize, Lease) anyerror!Tile,
};
/// Groups that others by fewer keys can be made of, since all that they have come to is still there: their totals, and
/// for every DISTINCT call the values it has had.
pub const MergeableGroups = struct {
    /// To read them like any others. Of groups to be `sent` only `len` means anything: `gather` is an error, because
    /// nobody has worked out their answers.
    view: GroupTable,
    state: *const GroupState,
};
/// Private to the steps that make groups.
pub const GroupState = opaque {};
/// Groups that one reader takes, each of them once and in no order. Those of a segment are put together by the worker
/// that asks for it, and are gone when it asks for the next one.
pub const Shares = struct {
    ctx: *anyopaque,
    /// At most so many are there.
    len: usize,
    segments: usize,
    open: *const fn (ctx: *anyopaque, workers: usize) anyerror!Reader,
};
/// Asks a join's other side for the keys of a tile's rows, and says exactly which rows the join lets through. Each worker
/// has its own for each read or probe, since it remembers what it found for the codes of a dictionary.
pub const Lookup = struct {
    ctx: *anyopaque,
    /// `keys` are the key columns of `len` rows, by lane. They may be codes: within one `segment` a dictionary's id has
    /// to mean the same values. `keep` has the lanes to ask for, a bit for each of the `len`, and then those that stay.
    /// A lane that isn't asked for can hold anything.
    ask: *const fn (ctx: *anyopaque, keys: []const Column, len: usize, segment: u64, keep: []u64) anyerror!void,
};
/// Which keys a join's other side has.
pub const Keys = struct {
    index: *const anyopaque, // private to the steps that make and ask it
    /// How many rows were held, whether they have a key or not.
    rows: usize = 0,
    /// What a read can leave out where a row without a partner is of no use: none if there is no key, all if nothing is
    /// known. It says too little for NOT IN, which has to know of NULLs and whether there were rows.
    key_set: KeySet = .all,
    /// How the first row failed that has no key for that reason. Nothing else here is of any use then. It is an error
    /// for the first row that asks, and none if nobody does: without a pair of rows there is nothing to compare.
    fault: ?anyerror = null,
};
/// Which rows of a join's other side have which key, and the rows.
pub const Matches = struct {
    rows: StoredRows,
    index: *const anyopaque, // private to build and probe
    /// Which keys the rows have, for whoever asks no more than that.
    keys: Keys,
    /// Whether no row can find more than one, since each complete key is there once, from all workers together.
    once: bool = false,
    /// How many rows have a key, and how many different ones those are.
    with_key: u64 = 0,
    different: u64 = 0,
};
/// Which keys may have at least so many rows, by the hash of the key. There are a power of two of cells, and
/// `cells.cellOf` says which one a hash has. Exactly one step reads it, over the rows that were counted.
pub const Cells = struct {
    /// A bit for each cell. Where it isn't set, none of the cell's keys has `least` rows. Where it is, one of them may:
    /// several can share a cell, or have been counted as one, so nobody may take that for a count.
    heavy: []const u64,
    /// Two or more.
    least: u64,
};
pub const ScalarValue = union(enum) {
    null_,
    boolean: bool,
    int: i64,
    wide: i128,
    double: f64,
    bytes: Text,
};
pub const Product = union(enum) {
    rows: StoredRows,
    groups: GroupTable,
    mergeable: MergeableGroups,
    shares: Shares,
    keys: Keys,
    cells: Cells,
    matches: Matches,
    scalar: ScalarValue,
};
/// A result that needs all input seals a product for a later arm to read,
/// even for a scalar aggregate on empty input. The last phase must stream.
pub const Outcome = union(enum) { sealed: Product, streamed, not_proven: Reason };

/// For tile, frame, more and endSegment, consume output synchronously before acting on flow. On more the input remains
/// borrowed across resume calls. A data error is terminal, but for one that `Reason.fault` leads on from. A step itself
/// answers with stage.Reply, which has only what the step may say.
pub const Reply = struct {
    /// Only the phase keeper can certify a complete ordered prefix. Name its
    /// last phase-wide segment, even if another worker made the prefix ready.
    /// No more input from that segment or later is needed. The driver takes
    /// the minimum and ignores only speculative failures beyond the prefix.
    /// Failure to deliver required output always counts.
    enough: ?u64 = null,
    /// Only the phase keeper can say this too: no segment after this one is needed, though all up to it still are.
    last: ?u64 = null,
    output: ?Offer = null,
    flow: union(enum) { next, more, not_proven: Reason } = .next,
};
/// What a keeper's worker says after its part of a round of draining. Rows
/// have gone out with their segment by then, in order.
pub const Drained = union(enum) { done, again, not_proven: Reason };
/// The earliest kept row in a tile where a program raises a deterministic row error.
pub const Failure = struct { row: usize, err: anyerror };

/// The binder owns immutable programs for the query lifetime. Workers may
/// call concurrently. Evaluate only kept lanes, preserving input indices.
/// A result borrows the tile and the caller's scratch until either expires.
/// All results of one program have the same lane, whatever is in the tile. So a
/// step may make room for all of them, on every worker, by the first it gets.
pub const Evaluator = struct {
    ctx: *const anyopaque,
    evaluate: *const fn (*const anyopaque, ProgramId, Tile, Lease) anyerror!Column,
    /// Which row of a tile fails first, and how. For whoever evaluates several programs over one tile.
    first_failure: ?*const fn (*const anyopaque, ProgramId, Tile, Lease) anyerror!?Failure = null,
    /// A slot of the tile if the result for a row, and whether it fails, depend on nothing but that slot's value, NULL
    /// among them, as long as this evaluator is bound. Null for a program that only passes a column on, and if in doubt.
    only_slot: ?*const fn (*const anyopaque, ProgramId) ?usize = null,
    /// Whether an error says that a program can't be worked out for some row, as a division by zero does. Then another
    /// plan may never ask for that row's value. No error of a file, of memory or of the engine is one.
    row_error: *const fn (anyerror) bool = noRowError,
    /// Bind an attempt-local evaluator once per attempt before the first phase.
    /// Borrows the live `scalars` slice (starts empty on every attempt/retry):
    /// `null` means unsealed (or released), `.null_` means SQL NULL. Only the
    /// driver fills entries between phases as scalar steps seal, retains every
    /// producer through its last consumer (including text borrowed by a reader
    /// or cut), and clears its slot on release.
    bind: *const fn (Evaluator, std.mem.Allocator, []const ?ScalarValue) anyerror!Evaluator = identityBind,

    fn noRowError(_: anyerror) bool {
        return false;
    }

    fn identityBind(e: Evaluator, _: std.mem.Allocator, scalars: []const ?ScalarValue) anyerror!Evaluator {
        if (scalars.len > 0) return error.ScalarNotReady;
        return e;
    }

    pub fn eval(e: Evaluator, program: ProgramId, tile: Tile, scratch: Lease) !Column {
        return e.evaluate(e.ctx, program, tile, scratch);
    }

    pub fn firstFailure(e: Evaluator, program: ProgramId, tile: Tile, scratch: Lease) !?Failure {
        const f = e.first_failure orelse return null;
        return f(e.ctx, program, tile, scratch);
    }

    /// The first row that one of these programs fails in, and of those that do the first one. If several are evaluated
    /// over a tile, that is what the query ends with. Otherwise it would depend on how many rows a tile has.
    pub fn earliest(e: Evaluator, programs: []const ProgramId, tile: Tile, scratch: Lease) !?Failure {
        var best: ?Failure = null;
        for (programs) |program| if (try e.firstFailure(program, tile, scratch)) |found| {
            if (best == null or found.row < best.?.row) best = found;
            if (best.?.row == 0) break;
        };
        return best;
    }

    pub fn onlySlot(e: Evaluator, program: ProgramId) ?usize {
        const f = e.only_slot orelse return null;
        return f(e.ctx, program);
    }
};

/// Start once per step. One worker state per worker. The driver seals the
/// phase keeper once after its final drain round.
/// products[i] is the product sealed by step.inputs[i].
/// The driver binds plan.bound.evaluator once per attempt and passes that
/// attempt-local evaluator to every step and Open.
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
    /// Where a step that still holds the filter counts the rows it kept. Empty if it does not count.
    seen: []Seen = &.{},
    /// As keeper, permits later segments to finish arbitrarily far ahead of the oldest active one.
    /// It needs no storage proportional to that gap. Assignment stays consecutive, increasing per worker.
    can_run_ahead: bool = false,
    /// Tells a keeper that wants to know it how many rows come at most, as `Reader.rows`, once and before the first one.
    expects: ?*const fn (*anyopaque, u64) anyerror!void = null,
};
/// One worker's state in one step.
pub const StepWorker = struct {
    ctx: *anyopaque,
    /// What this worker asks a join's other side with, for a reader that does it in this step's place.
    lookup: ?Lookup = null,
    tile: *const fn (*anyopaque, Tile) anyerror!Reply,
    /// Only for the first step after a read with `ReadPlan.counts`.
    counted: ?*const fn (*anyopaque, Counted) anyerror!Reply = null,
    /// Whether rows like these, whichever they are and however many, would change nothing. Only for the keeper after a
    /// read with `ReadPlan.which`.
    knows: ?*const fn (*anyopaque, Values) anyerror!bool = null,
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
/// A sink's own keeper of the last phase. Its workers may use the rounds of
/// draining to make what is left ready, and then the driver alone hands that
/// on, before it seals the step.
///
/// A worker that has no segment helps the others: it calls the keeper's
/// `more`, and nothing of the reader or the steps before. Between two segments
/// it does so until there is nothing to do. If none is left for it in the arm,
/// it goes on as often as `wait` says so. What goes wrong with somebody's rows
/// is for the worker that has them, or for the sink, to say. All these
/// functions get `step.ctx`.
pub const OutputKeeper = struct {
    step: RunningStep,
    /// The next frame, in order, until there is none. The one before is
    /// written by then.
    nextFrame: *const fn (*anyopaque) anyerror!?Frame,
    /// Wait until there is something to help with, or until `over`: then
    /// nobody has a segment of this arm any more. False if it is over and
    /// there is nothing to do.
    wait: *const fn (*anyopaque, over: *const std.atomic.Value(bool)) bool,
    /// `over` has been set. Everybody who waits looks again.
    wake: *const fn (*anyopaque) void,
};
/// How a sink handles retries after an attempt fails.
/// - `staged`: can abort and restart from 0 (e.g. a seekable temp file truncated at next `begin`, or memory buffer).
/// - `resumable`: row-resumable text stream (JSONL/JSON/CSV); a retry skips `Run.written` rows if the plan guarantees
///   the same rows and sources are pinned. Any mid-write or commit failure is terminal.
/// - `rechecked`: the same stream where nobody knows whether the sources are still the same. The sink gets all rows
///   again. It writes only those that aren't out, and compares the others with what is: `output/recheck.zig`. So here
///   too the plan has to guarantee the same rows.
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
    /// Optional, for a sink that needs the rows in order to encode them: a
    /// keeper of its own in place of the one that would only order them. Null
    /// if that one will do. The driver uses it on the same terms as `encode`,
    /// and a sink has one of the two at most.
    keep: ?*const fn (*const anyopaque, Lease, usize) anyerror!?OutputKeeper = null,
    /// Only for a plan that ends with groups to be `sent`, and then it has to be there, in a sink that is `staged`:
    /// takes them instead of any rows. They are gone when it returns, and another attempt may bring all of them again.
    groups: ?*const fn (*anyopaque, MergeableGroups, Lease) anyerror!void = null,
    /// Offers arrive one at a time, in the order of the answer.
    write: *const fn (*anyopaque, Offer) anyerror!void,
    /// Optional, for a resumable sink that holds rows back or takes memory from its lease. Asked when an attempt has
    /// failed, before `abort`, which drops the rows it still holds: how many rows are out, over all attempts together.
    /// The next one goes on after them. Null if one of them may be out in part, so that nothing can follow.
    resumeAt: ?*const fn (*anyopaque) ?u64 = null,
    commit: *const fn (*anyopaque) anyerror!void,
    abort: *const fn (*anyopaque) void,

    pub const Mode = enum { staged, resumable, rechecked, irreversible };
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

test "a step takes from an earlier one what that has sealed, and nothing else" {
    const step: Step = .{ .relation = .of(0), .inputs = &.{ .of(4), .of(5) }, .schema = &.{}, .op = .{ .limit = .{} } };
    const products: []const Product = &.{
        .{ .keys = .{ .index = "keys" } },
        .{ .matches = .{ .rows = .{ .tiles = &.{} }, .index = "matches", .keys = .{ .index = "its keys" } } },
    };
    const keys: Sealed(Keys) = .{ .step = .of(4) };
    const matches: Sealed(Matches) = .{ .step = .of(5) };
    try std.testing.expectEqual(products[0].keys.index, (try keys.from(step, products)).index);
    try std.testing.expectEqual(products[1].matches.index, (try matches.from(step, products)).index);
    const no_rows: Sealed(Matches) = .{ .step = .of(4) };
    try std.testing.expectError(error.UnexpectedProduct, no_rows.from(step, products));
    const not_there: Sealed(Keys) = .{ .step = .of(3) };
    try std.testing.expectError(error.ProductMissing, not_there.from(step, products));
}

test "a join asks only for keys if no held row can matter" {
    const Kind = Join.Kind;
    for (std.enums.values(Kind)) |kind| for ([_]?ProgramId{ null, .of(9) }) |rest| for ([_]usize{ 1, 2 }) |n| {
        const keys: []const ProgramId = &.{ .of(1), .of(2) };
        const join: Join = .{ .kind = kind, .left_keys = keys[0..n], .right_keys = keys[0..n], .residual = rest };
        const want = rest == null and (kind == .semi or kind == .anti or (kind == .not_in and n == 1));
        try std.testing.expectEqual(want, join.asksOnlyForKeys());
    };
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
    s.versions_exact = false;
    try std.testing.expect(!s.canReplayPinned());
    s.versions_exact = true;
    s.replayable = false;
    try std.testing.expect(!s.canReplayPinned());
}

test "source facts follow the full schema and may be unknown" {
    comptime {
        const source: Source = .{ .name = "a", .schema = &.{.{ .name = "x", .meaning = Meaning.float64 }}, .facts = .{
            .rows = 8,
            .unpacked = &.{80},
        } };
        const column = try source.facts.?.column(.of(0));
        std.debug.assert(column.bounds == null and column.distinct_upper == null);
        std.debug.assert((Source{ .name = "csv", .schema = source.schema }).facts == null);
    }
}

test "a range and sealed keys narrow one read while preserving requested NULLs" {
    comptime {
        const plan: ReadPlan = .{ .source = .of(0), .columns = &.{ .of(7), .of(2) }, .cuts = &.{
            .{ .column = .{ .id = .of(2), .set = .{ .range = .{ .int = .{ .lower = 200, .upper = 399 } } }, .keep_null = false } },
            .{ .keys_of = .{ .producer = .of(3), .at = .{ .column = .of(7) } } },
        } };
        const initial: []const Cut = &.{
            plan.cuts[0],
            .{ .column = .{ .id = .of(7), .set = .{ .keys = .{ .bytes = &.{ "", "x" } } }, .keep_null = true } },
        };
        std.debug.assert(initial[1].column.id == plan.cuts[1].keys_of.at.column);
        std.debug.assert(initial[1].column.keep_null and initial[1].column.set.keys.bytes[0].len == 0);
    }
}

test "proof of a filter preserves slot numbers when a column is omitted" {
    comptime {
        const read: ReadPlan = .{
            .source = .of(0),
            .columns = &.{ .of(7), .of(3) },
            .cuts = &.{.{ .column = .{ .id = .of(7), .set = .all, .keep_null = false } }},
            .filter = .{ .program = .of(9), .reads = &.{.of(7)}, .only = &.{.of(7)}, .implied = true },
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
        const table: Keys = .{
            .index = "stub",
            .key_set = .{ .keys = .{ .bytes = &.{ "", "tea" } } },
        };
        const cut: Cut = .{ .column = .{ .id = .of(7), .set = table.key_set, .keep_null = false } };
        std.debug.assert(cut.column.set.keys.bytes[0].len == 0 and !cut.column.keep_null);
        const unknown: Keys = .{ .index = table.index };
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
