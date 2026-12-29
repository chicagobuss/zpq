//! A query that many programs answer together. Each worker groups the rows of its share of one table, and sends its
//! groups before they are finished. Whoever asked them puts the groups together and does the rest. Of an ORDER BY with
//! a LIMIT each sends the best rows of its share, and whoever asked them takes the best of those.
//!
//! Both sides bind the same question by themselves and cut it here, in the same place. That goes by the text and the
//! schemas alone, never by what a file says of its rows: each worker has other files, and whoever asked has none.

const std = @import("std");
const c = @import("contract.zig");
const Diag = @import("../core/diag.zig").Diag;
const remote_url = @import("../core/remote_url.zig");
const asked = @import("meaning/asked.zig");
const bind_ = @import("meaning/bind.zig");
const Admit = @import("meaning/admit.zig").Admit;
const Programs = @import("meaning/programs.zig").Programs;
const choose = @import("choose.zig");
const compression = @import("../core/parquet/compression.zig");
const joining = @import("meaning/joins.zig");
const key_ranges = @import("meaning/key_ranges.zig");
const read = @import("read.zig");
const sent = @import("work/sent.zig");
const wire = @import("work/wire.zig");
const block = @import("work/rows.zig").block;
const nextBlock = @import("work/rows.zig").nextBlock;
const Query = @import("query.zig").Query;

pub const Text = asked.Text;
pub const Piece = read.Piece;

/// All that the meaning of a query goes by, besides the schemas.
pub const Question = struct {
    text: Text,
    /// The table that is split, by its name in the text. Flags have only one. `Query.initCut` finds one if there is none.
    split: ?[]const u8,
    /// Version and revision of the program that asks. Another may mean something else by the same text.
    program: []const u8,
    /// A limit that is given beside the text.
    limit: ?usize = null,
    /// What `settled` said, once somebody has looked at all files of the split table. All columns are read as these types.
    /// A query with a join needs it: only all of the files say whether one program would go by the split table's order.
    settled: ?[]const u8 = null,
    /// `Cut.joined`, as whoever looked at all files had it.
    joined: ?[]const usize = null,
    admit: ?Admit = .{},
};

/// Where the query is cut in two, and what goes from one side to the other.
pub const Cut = struct {
    bound: c.Bound,
    /// What the workers do is all that this is made of. The rest is done once, and reads nothing but what they send:
    /// of a grouping its groups before they are finished, and of a sort as many of its first rows as the LIMIT and the
    /// OFFSET take. A row that a share leaves out has that many of its own before it, so nobody misses it.
    at: c.RelationId,
    /// The table that is split. It is read in one place.
    split: c.SourceId,
    /// What each group keeps, and how each call is read from that. Rows have neither.
    totals: []const c.Total,
    answers: []const c.Answer,
    /// By source: what the text calls it, and whether that is the split table.
    tables: []const Table,
    /// Two sides that have the same one agree on all of that.
    fingerprint: [32]u8,
    /// In which order all of the tables would be joined (`c.Bound.joined`). Each worker does the same with its share.
    joined: ?[]const usize = null,

    pub const Table = struct { name: []const u8, is_split: bool };

    pub fn ofRows(cut: *const Cut) bool {
        return cut.bound.relations[cut.at.index()].does == .sort;
    }
    pub fn grouping(cut: *const Cut) c.Grouping {
        return cut.bound.relations[cut.at.index()].does.group;
    }
    /// The columns of what is sent. Those of groups are their keys, then the answer to each call.
    pub fn schema(cut: *const Cut) c.Schema {
        return cut.bound.relations[cut.at.index()].schema;
    }
    /// What whoever asked begins with. Rows are put in order once more, and equal ones stay as the shares are numbered.
    pub fn begins(cut: *const Cut) c.RelationId {
        return if (cut.ofRows()) cut.bound.relations[cut.at.index()].inputs[0] else cut.at;
    }
};

/// One worker's part of a question.
pub const Part = struct {
    question: Question,
    /// What the split table is made of here. Only with `only_cut` may a name be a pattern.
    files: []const read.Piece,
    /// Whoever only wants to know what there is to split stops at the cut.
    only_cut: bool = false,
};

/// `error.CannotSplit` says why in `Programs.diag`.
pub fn bind(arena: std.mem.Allocator, programs: *Programs, catalog: bind_.Catalog, question: Question) !Cut {
    return bindParsed(arena, programs, catalog, question, try asked.parse(arena, programs, question.text, question.limit, question.admit));
}

/// For a catalog that wants to know the names in the text first.
pub fn bindParsed(arena: std.mem.Allocator, programs: *Programs, catalog: bind_.Catalog, question: Question, parsed: asked.Asked) !Cut {
    var tables: Tables = .{ .inner = catalog, .split = question.split orelse return error.InvalidPlan };
    var bound = try bind_.bindNode(arena, programs, tables.catalog(), parsed.root, parsed.column_set, false);
    // Whether the shorter form may be used depends on the files.
    bound.quicker = null;
    const place = try find(arena, programs, &bound, &tables);
    const named = try arena.alloc(Cut.Table, bound.sources.len);
    for (named, bound.sources) |*table, source| table.* = tables.of(source);
    var cut: Cut = .{
        .tables = named,
        .bound = bound,
        .at = place.at,
        .split = place.split,
        .totals = &.{},
        .answers = &.{},
        .fingerprint = undefined,
        .joined = question.joined,
    };
    if (!cut.ofRows()) try totalsOf(arena, programs, &cut);
    cut.fingerprint = fingerprint(programs, &cut, question);
    return cut;
}

fn totalsOf(arena: std.mem.Allocator, programs: *Programs, cut: *Cut) !void {
    const relation = cut.bound.relations[cut.at.index()];
    const plan = try choose.groupPlan(arena, programs, relation.does.group, cut.bound.relations[relation.inputs[0].index()].schema, .general);
    for (plan.totals) |total| {
        if (total.distinct != null) return refuse(programs, "a DISTINCT aggregate can't be split among workers if it has a FILTER or stands beside an aggregate of other values", .{});
        switch (total.keep) {
            .quantile_int, .quantile_wide, .quantile_double => return refuse(programs, "a median or quantile can't be split among workers", .{}),
            .text_list => return refuse(programs, "string_agg can't be split among workers", .{}),
            inline else => |keep| if (comptime !sent.canSend(keep))
                return refuse(programs, "this aggregate can't be split among workers", .{}),
        }
    }
    cut.totals = plan.totals;
    cut.answers = plan.answers;
}

/// The catalog, but with each column of the split table as one that may be NULL: one worker's files may say that it
/// never is, and another's not.
const Tables = struct {
    inner: bind_.Catalog,
    split: []const u8,
    /// Each that was described, with the list of its columns that says which it is. The binder may drop one again, and a
    /// source needn't keep the name that it was asked for by.
    found: std.ArrayList(struct { c.Schema, []const u8 }) = .empty,

    fn of(t: *const Tables, source: c.Source) Cut.Table {
        return for (t.found.items) |one| {
            if (one[0].ptr == source.schema.ptr) break .{ .name = one[1], .is_split = std.mem.eql(u8, one[1], t.split) };
        } else unreachable;
    }
    fn is(t: *const Tables, source: c.Source) bool {
        return t.of(source).is_split;
    }

    fn catalog(t: *Tables) bind_.Catalog {
        return .{ .ctx = t, .describe = describe, .ordered_columns = if (t.inner.ordered_columns == null) null else ordered };
    }
    fn describe(ctx: ?*anyopaque, arena: std.mem.Allocator, name: []const u8) !c.Source {
        const t: *Tables = @ptrCast(@alignCast(ctx.?));
        var source = try t.inner.describe(t.inner.ctx, arena, name);
        const schema = try arena.dupe(c.Field, source.schema);
        if (std.mem.eql(u8, name, t.split)) for (schema) |*field| {
            field.nullable = true;
        };
        source.schema = schema;
        // All who share the work have to bind the same, and each sees other files.
        source.rows = null;
        try t.found.append(arena, .{ schema, name });
        return source;
    }
    fn ordered(ctx: ?*anyopaque, source: c.Source) bool {
        const t: *const Tables = @ptrCast(@alignCast(ctx.?));
        return t.inner.ordered_columns.?(t.inner.ctx, source);
    }
};

const Place = struct { at: c.RelationId, split: c.SourceId };

/// Whether shares of its input can be put together without all of the rows.
fn cutsAt(relation: c.Bound.Relation) bool {
    return switch (relation.does) {
        .group => true,
        .sort => |sort| sort.keys.len > 0 and sort.limit != null,
        else => false,
    };
}

/// The first grouping or ORDER BY with a LIMIT above the split table, if nothing in between needs all of its rows at
/// once, and nothing after it needs more than what it comes to.
fn find(arena: std.mem.Allocator, programs: *Programs, bound: *const c.Bound, tables: *const Tables) !Place {
    const split = remote_url.stripQuery(tables.split);
    const all = bound.relations;
    const root = bound.root.index();
    // By relation: whether its rows are made of the split table's.
    const of_split = try arena.alloc(bool, all.len);
    for (all, of_split) |relation, *is| {
        is.* = relation.does == .source and tables.is(bound.sources[relation.does.source.id.index()]);
        for (relation.inputs) |input| is.* = is.* or of_split[input.index()];
    }
    for (bound.scalars) |scalar| if (of_split[scalar.relation.index()])
        return refuse(programs, "{s} can't be split among workers, because a subquery of its own reads it", .{split});
    if (!of_split[root]) return refuse(programs, "the query doesn't read {s}, the table to split among workers", .{split});
    const used = try reached(arena, all, root, null);
    for (all, of_split, used) |relation, is, counts| {
        if (counts and is and cutsAt(relation)) break;
    } else return refuse(programs, "{s} can't be split among workers, because the query has no aggregate, no GROUP BY and no ORDER BY with a LIMIT", .{split});

    // Inputs come before what is made of them, so this goes up from the table.
    var source: ?c.SourceId = null;
    var here: usize = 0;
    const at = for (all, of_split, used, 0..) |relation, is, counts, i| {
        if (!counts or !is) continue;
        if (relation.does == .source) {
            if (source != null) return twice(programs, split);
            source = relation.does.source.id;
        } else for (relation.inputs, 0..) |input, side| {
            if (!of_split[input.index()]) continue;
            // Two sides that are made of it, or one that somebody else reads too.
            if (input.index() != here or side > 0 and of_split[relation.inputs[0].index()]) return twice(programs, split);
            switch (relation.does) {
                .source, .regroup => unreachable,
                .rows, .group => {},
                .join => |join| if (side == 1 and join.kind != .inner)
                    return refuse(programs, "{s} can't be split among workers, because it is what another table's rows are looked up in", .{split}),
                .window => return refuse(programs, "{s} can't be split among workers, because a window needs all of its rows", .{split}),
                .sort => if (!cutsAt(relation))
                    return refuse(programs, "{s} can't be split among workers, because an ORDER BY or LIMIT before the GROUP BY needs all of its rows, unless it is both", .{split}),
                .union_all => return refuse(programs, "{s} can't be split among workers, because a UNION puts its rows together with others", .{split}),
            }
        }
        here = i;
        if (cutsAt(relation)) break i;
    } else unreachable;

    const last = if (all[at].does == .group) "GROUP BY" else "LIMIT";
    const above = try reached(arena, all, root, at);
    for (all, above, 0..) |relation, counts, i| if (counts and i != at) {
        if (relation.does == .source) {
            const name = remote_url.stripQuery(bound.sources[relation.does.source.id.index()].name);
            if (of_split[i]) return twice(programs, split);
            return refuse(programs, "the query can't be split among workers, because it reads {s} after the {s}", .{ name, last });
        }
        var uses: Uses = .{ .programs = programs };
        try Programs.forEachRelationProgram(.visit, {}, relation.does, &uses);
        if (uses.scalar) return refuse(programs, "the query can't be split among workers, because it uses a subquery after the {s}", .{last});
    };
    return .{ .at = .of(at), .split = source.? };
}

/// What the relation `root` is made of, itself included. What `leaf` is made of doesn't count.
fn reached(arena: std.mem.Allocator, all: []const c.Bound.Relation, root: usize, leaf: ?usize) ![]const bool {
    const is = try arena.alloc(bool, all.len);
    @memset(is, false);
    is[root] = true;
    var at = all.len;
    while (at > 0) {
        at -= 1;
        if (is[at] and at != leaf) for (all[at].inputs) |input| {
            is[input.index()] = true;
        };
    }
    return is;
}

/// Whether any of the programs it is shown takes the value of a subquery.
const Uses = struct {
    programs: *const Programs,
    scalar: bool = false,

    pub fn call(u: *Uses, id: c.ProgramId, _: Programs.ProgramUse) !void {
        if (u.programs.of(id).scalars.len > 0) u.scalar = true;
    }
};

/// What was asked, the types that it was asked of, and what each group keeps. By the same text the same program comes to
/// the same cut, and what follows from the schemas is there so that it can't go wrong unseen. Numbers of programs
/// aren't: they say nothing.
fn fingerprint(programs: *const Programs, cut: *const Cut, question: Question) [32]u8 {
    var h: Hash = .init(.{});
    mix(&h, @as([]const u8, "zpq partial 1"));
    mix(&h, question.program);
    mix(&h, withoutRange(question.text));
    mix(&h, question.limit);
    mix(&h, question.split.?);
    for (cut.bound.relations) |relation| if (relation.does == .source) {
        mix(&h, relation.does.source.id == cut.split);
        mix(&h, relation.schema);
    };
    if (cut.ofRows()) {
        const sort = cut.bound.relations[cut.at.index()].does.sort;
        mix(&h, sort.limit);
        mix(&h, sort.offset);
    } else mix(&h, cut.grouping().calls.len);
    mix(&h, cut.schema());
    for (cut.totals) |total| {
        mix(&h, total.keep);
        mix(&h, total.distinct);
        for ([_]?c.ProgramId{ total.arg, total.arg2, total.filter }) |program|
            mix(&h, if (program) |id| @as(?c.Meaning, programs.of(id).field.meaning) else null);
    }
    mix(&h, cut.answers);
    return h.finalResult();
}

/// Which range of a join's key a worker has is no part of the question. `Share.digest` has it.
fn withoutRange(text: Text) Text {
    var all = text;
    if (all == .flags) all.flags.range = null;
    return all;
}

/// The answer to a preparation. Both sides seal the same typed values, independent of JSON layout.
pub const Preparation = struct {
    partial_version: u32 = 1,
    program: []const u8,
    split: []const u8,
    inputs: []const []const u8,
    row_group_counts: []const u64,
    read_bytes: []const u64,
    versions: []const ?[]const u8,
    others: []const Query.SplitFiles.Other,
    schema: []const u8,
    joined: ?[]const usize = null,
    /// See `Query.SplitFiles`.
    shares: ?[]const key_ranges.Share = null,
    round: []const u8,
    seal: []const u8 = "",
};

pub const ReadOptions = struct { cache: ?bool, scan_all: ?bool, trust_stats: ?bool, by_key: ?ByKey = null };

/// Asks a preparation to share a join by its key. If the footers don't allow that, it fails if it `must`.
pub const ByKey = struct { workers: u32, must: bool };

/// Include the original patterns in order as well as every field of the expanded manifest.
/// Resource limits, admission and parallelism can refuse a query but never change its answer.
/// A preparation precedes settlement and has neither a share nor pinned versions.
pub fn sealOf(question: Question, paths: []const []const u8, options: ReadOptions, prepared: Preparation) [32]u8 {
    var h: Hash = .init(.{});
    mix(&h, @as([]const u8, "zpq preparation 1"));
    mix(&h, question.program);
    mix(&h, question.text);
    mix(&h, question.limit);
    mix(&h, question.split);
    mix(&h, paths);
    mix(&h, options);
    var manifest = prepared;
    manifest.seal = "";
    mix(&h, manifest);
    return h.finalResult();
}

/// Keep even a large replica's prepared file list in a fixed amount of space.
pub fn snapshotOf(source: c.Source) [64]u8 {
    var h: Hash = .init(.{});
    for (source.paths, 0..) |path, i| {
        mix(&h, path);
        mix(&h, if (source.versions.len > 0) source.versions[i] else @as([]const u8, ""));
    }
    return std.fmt.bytesToHex(h.finalResult(), .lower);
}

const Hash = std.crypto.hash.sha2.Sha256;

/// Each value with its length or its case before it, so that two that differ never come to the same bytes.
fn mix(h: *Hash, value: anytype) void {
    switch (@typeInfo(@TypeOf(value))) {
        .int => |int| {
            var bytes: [8]u8 = undefined;
            std.mem.writeInt(u64, &bytes, if (int.signedness == .signed) @bitCast(@as(i64, value)) else value, .little);
            h.update(&bytes);
        },
        .bool => mix(h, @as(u64, @intFromBool(value))),
        .float => mix(h, @as(u64, @bitCast(@as(f64, value)))),
        .@"enum" => mix(h, @as([]const u8, @tagName(value))),
        .optional => if (value) |it| {
            mix(h, true);
            mix(h, it);
        } else mix(h, false),
        .pointer => |pointer| {
            if (pointer.size == .one) return mix(h, value.*);
            mix(h, value.len);
            if (@TypeOf(value) == []const u8) return h.update(value);
            for (value) |one| mix(h, one);
        },
        .array => for (value) |one| mix(h, one),
        .@"struct" => |it| inline for (it.field_names) |name| mix(h, @field(value, name)),
        .@"union" => switch (value) {
            inline else => |it, tag| {
                mix(h, @as([]const u8, @tagName(tag)));
                if (@TypeOf(it) != void) mix(h, it);
            },
        },
        else => comptime unreachable,
    }
}

fn twice(programs: *Programs, split: []const u8) error{CannotSplit} {
    return refuse(programs, "{s} can't be split among workers, because the query reads it more than once", .{split});
}

/// The table that was named can't be split, as `why` says, but this one can. A long reason may be cut off, the name not.
pub fn instead(programs: *const Programs, cut: *const Cut, why: []const u8) error{CannotSplit} {
    return refuse(programs, "{s} can be split instead: {s}", .{ remote_url.stripQuery(cut.tables[cut.split.index()].name), why });
}

fn refuse(programs: *const Programs, comptime sentence: []const u8, args: anytype) error{CannotSplit} {
    Diag.refuse(programs.diag, sentence, args);
    return error.CannotSplit;
}

// ---- What a worker answers ----

/// Which part of the split table a worker has. The parts are numbered in the order of the input.
pub const Share = struct {
    round: [16]u8,
    index: u32 = 0,
    of: u32 = 1,
    files: []const read.Piece,
    /// Which keys of a join it has, if the joined table is shared as well.
    range: ?key_ranges.Range = null,

    fn digest(share: *const Share) [32]u8 {
        var h: Hash = .init(.{});
        h.update(&share.round);
        mix(&h, share.files);
        mix(&h, share.range);
        return h.finalResult();
    }
};

const magic = "zpq-part";
/// Target size for a piece. The last block can take it past the target, even for one long value.
const most_at_once = 1 << 20;

/// The split table's types, in all files that were looked at, as `Question.settled` wants them.
pub fn settled(q: *const Query, arena: std.mem.Allocator) ![]const u8 {
    return try read.withoutRows(arena, q.bound.sources[q.cut.?.split.index()]) orelse noCsv(&q.programs);
}

/// The same without a query, for whoever has one that can't even be bound: other files may store another type.
pub fn typesOf(arena: std.mem.Allocator, transport: ?*read.Transport, files: []const read.Piece, diag: ?*Diag) ![]const u8 {
    const names = try arena.alloc([]const u8, files.len);
    for (names, files) |*name, file| name.* = file.path;
    const source = try read.describeMany(transport, arena, arena, null, names, .{ .pieces = files }, diag);
    return try read.withoutRows(arena, source) orelse {
        Diag.refuse(diag, "a query over CSV files can't be split among workers", .{});
        return error.CannotSplit;
    };
}

pub fn noCsv(programs: *const Programs) error{CannotSplit} {
    return refuse(programs, "a query over CSV files can't be split among workers", .{});
}

/// Whether the split table is joined with others, or whoever has the answers has an order of joins to choose. Neither
/// the workers nor that one see all of the files.
pub fn joins(cut: *const Cut) bool {
    return for (cut.bound.relations, 0..) |relation, i| {
        if (if (i < cut.at.index()) relation.does == .join else joining.joins(relation)) break true;
    } else false;
}

/// Groups are numbered by where they begin, and of rows that are as good as each other the first wins or comes first.
/// The workers go by the split table for that, so one program has to do the same. The cut's sources know what is in all of the files.
pub fn checkOrder(arena: std.mem.Allocator, programs: *Programs, cut: *Cut) !void {
    var own = cut.bound;
    own.root = cut.at;
    own.shape = null;
    own.quicker = null;
    own = try joining.orderedAlone(arena, programs, own);
    cut.joined = own.joined;
    if (!joining.beginsWith(&own, own.relations[own.root.index()].inputs[0], cut.split))
        return refuse(programs, "the query can't be split among workers by this table, because its joins begin with another one that is larger", .{});
}

/// The query of a worker, from its cut on. It ends with the groups or the best rows, and reads the split table in its
/// order, so that the groups of one share all begin before those of the next, or in the same order in each.
pub fn worked(arena: std.mem.Allocator, programs: *Programs, cut: *const Cut, bound: c.Bound, one_form: bool) !c.Bound {
    var own = bound;
    own.root = cut.at;
    own.shape = null;
    own.quicker = null;
    if (cut.ofRows()) {
        const relations = try arena.dupe(c.Bound.Relation, own.relations);
        const sort = &relations[cut.at.index()].does.sort;
        sort.limit = sort.limit.? +| sort.offset;
        sort.offset = 0;
        own.relations = relations;
        const how: joining.Without = .{ .one_form = one_form, .largest_read = true, .joined = cut.joined };
        own = try joining.orderedWith(arena, programs, own, how);
    } else own = try joining.orderedAs(arena, programs, own, cut.joined);
    const root = own.relations[own.root.index()];
    if (!joining.beginsWith(&own, if (cut.ofRows()) own.root else root.inputs[0], cut.split))
        return refuse(programs, "the query can't be split among workers, because its joins have to begin with another table", .{});
    if (cut.ofRows()) return own;
    // The joins may have moved every column. What each call is read from must be the same all the same.
    const plan = try choose.groupPlan(arena, programs, root.does.group, own.relations[root.inputs[0].index()].schema, .general);
    const same = plan.totals.len == cut.totals.len and plan.answers.len == cut.answers.len and
        for (plan.answers, cut.answers) |mine, theirs| {
            if (!std.meta.eql(mine, theirs)) break false;
        } else for (plan.totals, cut.totals) |mine, theirs| {
            if (mine.keep != theirs.keep or (mine.filter == null) != (theirs.filter == null)) break false;
        } else true;
    if (!same) return error.InvalidPlan;
    return own;
}

/// Run the query of a worker and write down its groups or rows. `most`: bytes that the answer may take.
pub fn answer(q: *const Query, allocator: std.mem.Allocator, share: *const Share, program: []const u8, most: usize, timed: bool) !struct { []u8, c.Run } {
    var taker = Taker.init(q, allocator, share, program, most);
    defer taker.deinit();
    const run = try q.runInto(allocator, taker.sink(), timed);
    return .{ try taker.out.bytes.toOwnedSlice(allocator), run };
}

/// A staged sink for one share. The encoded answer is available until deinit.
pub const Taker = struct {
    q: *const Query,
    out: wire.Out,
    share: *const Share,
    program: []const u8,
    most: usize,
    lease: c.Lease = undefined,

    pub fn init(q: *const Query, allocator: std.mem.Allocator, share: *const Share, program: []const u8, most: usize) Taker {
        return .{ .q = q, .out = .{ .a = allocator }, .share = share, .program = program, .most = most };
    }

    pub fn deinit(t: *Taker) void {
        t.out.bytes.deinit(t.out.a);
    }

    pub fn encoded(t: *const Taker) []const u8 {
        return t.out.bytes.items;
    }

    pub fn sink(t: *Taker) c.Sink {
        const take = if (t.q.cut.?.ofRows()) null else &groups;
        return .{ .ctx = t, .mode = .staged, .begin = begin, .groups = take, .write = write, .commit = commit, .abort = abort };
    }

    fn begin(ctx: *anyopaque, lease: c.Lease) !void {
        const t: *Taker = @ptrCast(@alignCast(ctx));
        t.lease = lease;
        const out = &t.out;
        out.bytes.clearRetainingCapacity();
        const cut = &t.q.cut.?;
        var arena: std.heap.ArenaAllocator = .init(lease.allocator);
        defer arena.deinit();
        const a = arena.allocator();
        try out.raw(magic);
        try out.text(t.program);
        try out.word(t.share.index);
        try out.word(t.share.of);
        try out.raw(&t.share.digest());
        try out.word(cut.tables.len);
        for (cut.tables, t.q.bound.sources) |table, source| {
            try out.text(table.name);
            try out.word(@intFromBool(table.is_split));
            try out.text(try read.withoutRows(a, source) orelse return noCsv(&t.q.programs));
            try out.word(source.paths.len);
            for (source.paths, 0..) |path, i| {
                try out.text(path);
                try out.text(if (source.versions.len == 0) "" else source.versions[i]);
            }
        }
        try out.raw(&cut.fingerprint);
    }
    fn groups(ctx: *anyopaque, given: c.MergeableGroups, lease: c.Lease) !void {
        const t: *Taker = @ptrCast(@alignCast(ctx));
        var some: wire.Out = .{ .a = lease.allocator };
        defer some.bytes.deinit(lease.allocator);
        var from: usize = 0;
        while (from < given.view.len) {
            some.bytes.clearRetainingCapacity();
            while (from < given.view.len and some.bytes.items.len < most_at_once / 2) {
                const n = @min(block, given.view.len - from);
                try sent.write(&some, .of(given), from, n);
                from += n;
            }
            try t.piece(some.bytes.items);
        }
    }
    /// The rows of one share, in their order.
    fn write(ctx: *anyopaque, offer: c.Offer) !void {
        const t: *Taker = @ptrCast(@alignCast(ctx));
        if (offer != .tile or !t.q.cut.?.ofRows()) return error.UnexpectedProduct;
        var some: wire.Out = .{ .a = t.lease.allocator };
        defer some.bytes.deinit(some.a);
        var from: usize = 0;
        var lanes: [block]u32 = undefined;
        while (nextBlock(offer.tile, &from, &lanes)) |these| {
            some.bytes.clearRetainingCapacity();
            try sent.writeRows(&some, t.q.cut.?.schema(), offer.tile.columns, these.each);
            try t.piece(some.bytes.items);
        }
    }
    fn piece(t: *Taker, bytes: []const u8) !void {
        var arena: std.heap.ArenaAllocator = .init(t.lease.allocator);
        defer arena.deinit();
        try t.out.word(bytes.len);
        try t.out.text(try compression.compress(arena.allocator(), bytes, .ZSTD));
        if (t.out.bytes.items.len > t.most) return t.tooLarge();
    }
    fn tooLarge(t: *const Taker) error{AnswerTooLarge} {
        const what = if (t.q.cut.?.ofRows()) "rows" else "groups";
        Diag.refuse(t.q.programs.diag, "a worker's {s} take more than the {d} bytes that its answer may have", .{ what, t.most });
        return error.AnswerTooLarge;
    }
    fn commit(ctx: *anyopaque) !void {
        const t: *Taker = @ptrCast(@alignCast(ctx));
        try t.out.word(0);
        try t.out.word(std.hash.XxHash64.hash(0, t.out.bytes.items));
        if (t.out.bytes.items.len > t.most) return t.tooLarge();
    }
    fn abort(ctx: *anyopaque) void {
        const t: *Taker = @ptrCast(@alignCast(ctx));
        t.out.bytes.clearRetainingCapacity();
    }
};

// ---- What becomes of the answers ----

/// An answer, taken apart. It borrows from the bytes.
const Opened = struct {
    program: []const u8,
    index: u64,
    of: u64,
    digest: []const u8,
    tables: []const Table,
    fingerprint: []const u8,
    in: wire.In,

    const Table = struct {
        name: []const u8,
        is_split: bool,
        columns: []const u8,
        files: []const [2][]const u8, // path and version
    };

    fn open(a: std.mem.Allocator, bytes: []const u8) !Opened {
        if (bytes.len < magic.len + 8 or !std.mem.startsWith(u8, bytes, magic)) return error.DamagedGroups;
        const end = bytes.len - 8;
        if (std.mem.readInt(u64, bytes[end..][0..8], .little) != std.hash.XxHash64.hash(0, bytes[0..end])) return error.DamagedGroups;
        var in: wire.In = .{ .left = bytes[magic.len..end], .brief = a, .share = 0 };
        const program = try in.text(try in.word());
        const index = try in.word();
        const of = try in.word();
        const digest = try in.raw(32);
        const tables = try a.alloc(Table, try in.count());
        for (tables) |*table| {
            table.name = try in.text(try in.word());
            table.is_split = try in.word() != 0;
            table.columns = try in.text(try in.word());
            const files = try a.alloc([2][]const u8, try in.count());
            for (files) |*file| for (file) |*text| {
                text.* = try in.text(try in.word());
            };
            table.files = files;
        }
        const print = try in.raw(32);
        return .{ .program = program, .index = index, .of = of, .digest = digest, .tables = tables, .fingerprint = print, .in = in };
    }
};

/// The tables as an answer describes them, for whoever has no files. It borrows from the answer.
pub const Schemas = struct {
    files: []const read.MemoryFile,
    /// Which of them is split.
    at: usize,

    pub fn of(arena: std.mem.Allocator, bytes: []const u8) !Schemas {
        const opened: Opened = try .open(arena, bytes);
        const files = try arena.alloc(read.MemoryFile, opened.tables.len);
        for (files, opened.tables) |*file, table| file.* = .{ .name = table.name, .bytes = table.columns };
        const at = for (opened.tables, 0..) |table, i| {
            if (table.is_split) break i;
        } else return error.DamagedGroups;
        return .{ .files = files, .at = at };
    }
    /// The split table's, as in `Question.settled`, but for the files of this answer alone.
    pub fn split(s: *const Schemas) []const u8 {
        return s.files[s.at].bytes;
    }
    pub fn catalog(s: *const Schemas) bind_.Catalog {
        return .{ .ctx = @constCast(s), .describe = describe };
    }
    fn describe(ctx: ?*anyopaque, arena: std.mem.Allocator, name: []const u8) !c.Source {
        const s: *const Schemas = @ptrCast(@alignCast(ctx.?));
        return read.describeMemory(arena, arena, s.files, name, .{});
    }
};

/// Puts the groups or rows of all shares together, one answer after the other, in whatever order they come. It keeps
/// nothing of an answer's bytes. After SplitTypesDiffer only check may be used. Other errors end the round.
pub const Merger = struct {
    lease: c.Lease,
    cut: *const Cut,
    program: []const u8,
    arena: std.heap.ArenaAllocator,
    merged: union(enum) {
        groups: sent.Merged,
        /// Each says as its segment whose it is, and those of one share stand in their order.
        rows: std.ArrayList(c.Tile),
    },
    /// By share: whether it is in.
    came: []bool = &.{},
    /// File lists of replicas at preparation, borrowed for the round.
    prepared: ?[]const Query.SplitFiles.Other = null,
    changed: @import("../core/diag.zig").Text = .{},
    /// Every occurrence of a path, including one used by both the split table and a replica.
    tables: []const Opened.Table = &.{},
    versions: std.StringHashMapUnmanaged([]const u8) = .empty,

    /// It has to stay where it is. `cut` stays with it.
    pub fn init(m: *Merger, lease: c.Lease, cut: *const Cut, program: []const u8) !void {
        m.* = .{ .lease = lease, .cut = cut, .program = program, .arena = .init(lease.allocator), .merged = .{ .rows = .empty } };
        if (cut.ofRows()) return;
        m.merged = .{ .groups = undefined };
        try m.merged.groups.init(lease.allocator, cut.schema(), cut.grouping().keys.len, cut.totals, cut.answers);
    }
    pub fn deinit(m: *Merger) void {
        if (m.merged == .groups) m.merged.groups.deinit();
        m.arena.deinit();
    }

    /// Even when the first totals have been discarded, a failure of the checksum, identity or
    /// sources must still abort the query. A worker bug inside a correctly checksummed payload
    /// can only be detected when merging it. The next round asks that worker anew.
    pub fn check(m: *Merger, share: *const Share, bytes: []const u8) !void {
        var brief: std.heap.ArenaAllocator = .init(m.lease.allocator);
        defer brief.deinit();
        _ = try m.checked(brief.allocator(), share, bytes);
    }

    fn checked(m: *Merger, a: std.mem.Allocator, share: *const Share, bytes: []const u8) !Opened {
        const opened: Opened = try .open(a, bytes);
        if (!std.mem.eql(u8, opened.program, m.program)) return error.OtherProgram;
        if (opened.index != share.index or opened.of != share.of or !std.mem.eql(u8, opened.digest, &share.digest())) return error.OtherShare;
        if (m.came.len == 0) {
            m.came = try m.arena.allocator().alloc(bool, share.of);
            @memset(m.came, false);
        }
        if (m.came.len != share.of or share.index >= share.of or m.came[share.index]) return error.OtherShare;
        m.came[share.index] = true;
        try m.sameTables(opened.tables, share.of);
        return opened;
    }

    /// `share`: the part that was asked for. `error.SplitTypesDiffer` if the files of this one have a column that the
    /// query uses as another type than the first answer's: then all of them have to be asked again, and told the types.
    pub fn add(m: *Merger, share: *const Share, bytes: []const u8) !void {
        var brief: std.heap.ArenaAllocator = .init(m.lease.allocator);
        defer brief.deinit();
        const a = brief.allocator();
        var opened = try m.checked(a, share, bytes);
        for (m.tables, opened.tables) |first, table| {
            if (table.is_split and !try sameTypes(a, m.cut, first.columns, table.columns)) return error.SplitTypesDiffer;
        }
        if (!std.mem.eql(u8, opened.fingerprint, &m.cut.fingerprint)) return error.OtherQuery;

        while (true) {
            const len = std.math.cast(usize, try opened.in.word()) orelse return error.DamagedGroups;
            if (len == 0) break;
            const small = try opened.in.text(try opened.in.word());
            // Repeated text can compress arbitrarily well. Reserve the whole decoded piece
            // against the lease before unpacking it, with no unchecked arena size arithmetic.
            if (len > std.math.maxInt(isize)) return error.DamagedGroups;
            if (len > m.lease.bytes) return error.ExceededMemoryBudget;
            const decoded = try compression.decompress(m.lease.allocator, small, .ZSTD, len);
            defer m.lease.allocator.free(decoded);
            switch (m.merged) {
                .groups => |*groups| try groups.add(share.index, decoded),
                .rows => |*tiles| {
                    var room: std.heap.ArenaAllocator = .init(m.lease.allocator);
                    defer room.deinit();
                    try sent.readRows(m.arena.allocator(), tiles, room.allocator(), m.cut.schema(), share.index, decoded);
                },
            }
        }
        if (opened.in.left.len != 0) return error.DamagedGroups;
    }

    fn sourceChanged(m: *Merger, name: []const u8) error{SourceChanged} {
        m.changed.set(remote_url.stripQuery(name));
        return error.SourceChanged;
    }

    fn sameTables(m: *Merger, tables: []const Opened.Table, width: u32) !void {
        const a = m.arena.allocator();
        if (m.tables.len == 0) {
            const own = try a.dupe(Opened.Table, tables);
            for (own) |*table| {
                table.name = try a.dupe(u8, table.name);
                table.columns = try a.dupe(u8, table.columns);
                const files = try a.dupe([2][]const u8, if (table.is_split) &.{} else table.files);
                for (files) |*file| for (file) |*text| {
                    text.* = try a.dupe(u8, text.*);
                };
                table.files = files;
            }
            if (m.prepared) |others| {
                var at: usize = 0;
                for (own) |table| {
                    if (table.is_split) continue;
                    if (at >= others.len or !std.mem.eql(u8, others[at].name, table.name)) return error.OtherQuery;
                    var h: Hash = .init(.{});
                    for (table.files) |file| for (file) |value| mix(&h, value);
                    if (!std.mem.eql(u8, others[at].snapshot, &std.fmt.bytesToHex(h.finalResult(), .lower)))
                        return m.sourceChanged(if (table.files.len == 1) table.files[0][0] else table.name);
                    at += 1;
                }
                if (at != others.len) return error.OtherQuery;
            }
            m.tables = own;
        }
        if (m.tables.len != tables.len) return error.OtherQuery;
        for (m.tables, tables) |first, table| {
            if (first.is_split != table.is_split or !std.mem.eql(u8, first.name, table.name)) return error.OtherQuery;
            if (!table.is_split) {
                // Each worker has read all of it.
                if (first.files.len != table.files.len or !std.mem.eql(u8, first.columns, table.columns)) return m.sourceChanged(table.name);
                for (first.files, table.files) |mine, theirs| for (mine, theirs) |x, y| {
                    if (!std.mem.eql(u8, x, y)) return m.sourceChanged(theirs[0]);
                };
            }
            for (table.files) |file| {
                const path, const version = file;
                if (m.versions.get(path)) |known| {
                    if (!std.mem.eql(u8, known, version)) return m.sourceChanged(path);
                    if (width > 1 and !read.exactVersion(path, version)) {
                        m.changed.set(remote_url.stripQuery(path));
                        return error.InexactSourceVersion;
                    }
                } else {
                    try m.versions.put(a, try a.dupe(u8, path), try a.dupe(u8, version));
                }
            }
        }
    }

    /// Every share is in. The groups are complete, each is there once, and they are numbered as one program would have
    /// them that has all of the input. Rows stand as they do there, but for those that a share has left out. All of it
    /// stays until `deinit`.
    pub fn finish(m: *Merger) !c.Product {
        if (m.came.len == 0 or std.mem.indexOfScalar(bool, m.came, false) != null) return error.ShareMissing;
        switch (m.merged) {
            .groups => |*groups| return .{ .mergeable = try groups.finish() },
            .rows => |tiles| {
                std.mem.sort(c.Tile, tiles.items, {}, earlier);
                return .{ .rows = .{ .tiles = tiles.items } };
            },
        }
    }
    fn earlier(_: void, one: c.Tile, other: c.Tile) bool {
        return one.segment < other.segment;
    }
};

/// Whether two workers' files store each column of the split table whose values the query uses as the same type. Both are
/// what `read.withoutRows` makes of them. Without a cut all columns count.
pub fn sameTypes(brief: std.mem.Allocator, cut: ?*const Cut, one: []const u8, other: []const u8) !bool {
    if (std.mem.eql(u8, one, other)) return true;
    const files: [2]read.MemoryFile = .{ .{ .name = "one", .bytes = one }, .{ .name = "other", .bytes = other } };
    const x = try read.describeMemory(brief, brief, &files, "one", .{});
    const y = try read.describeMemory(brief, brief, &files, "other", .{});
    if (x.schema.len != y.schema.len) return false;
    if (cut) |known| {
        for (known.bound.relations) |relation| if (relation.does == .source and relation.does.source.id == known.split)
            for (relation.does.source.columns) |slot| {
                const own = slot.physical() orelse continue;
                const at = own.id.index();
                if (at >= x.schema.len) return false;
                // Which rows have a value is the same question for any type, so there files may disagree for good.
                const same = if (own.wants == .value) alike(x.schema[at], y.schema[at]) else std.mem.eql(u8, x.schema[at].name, y.schema[at].name);
                if (!same) return false;
            };
    } else for (x.schema, y.schema) |a, b| {
        if (!alike(a, b)) return false;
    }
    return true;
}
fn alike(a: c.Field, b: c.Field) bool {
    return std.mem.eql(u8, a.name, b.name) and a.meaning.eql(b.meaning);
}
