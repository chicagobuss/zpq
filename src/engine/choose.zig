//! From what a query means to how it runs: `Bound` in, `Plan` out. Which steps run, in which order, over which cuts and
//! with which way out if one fails, is decided here and nowhere else. What is left to others is how each does its own
//! part: a join's table which form its keys take, a reader how to split its requests.
//!
//! Every relation is a list of arms: reads whose rows, one arm after another, are the relation's rows. A step that
//! passes rows on goes to the end of each arm. A step that must see all rows first takes the arms into a phase of
//! their own, and its result is one new arm that reads what the phase sealed.

const std = @import("std");
const c = @import("contract.zig");
const enough = @import("meaning/enough.zig");
const trust = @import("trust.zig");
const unseen = @import("meaning/unseen.zig");
const Orders = @import("orders.zig").Orders;
const plan_check = @import("plan_check.zig");
const Programs = @import("meaning/programs.zig").Programs;

pub const Settings = struct {
    workers: usize = 1,
    /// Bytes for the whole query, or null for no limit.
    memory: ?usize = null,
    /// `memory` is what the machine has, and nobody has set a limit.
    memory_found: bool = false,
    /// The answer goes where whole row groups can be copied as they are.
    copies: bool = false,
    /// Decode and re-encode every row group anew (`zpq repack`); never copy raw chunks.
    repack: bool = false,
    /// A row-group size or byte cap was typed (`--row-group-size` / `--row-group-bytes`): plain copies re-cut instead
    /// of copying source row groups verbatim; non-copy queries are unaffected.
    cut_groups: bool = false,
    /// But only where values can't be written as they are in the file: `--parquet-version v1` asks for encodings that
    /// a copy needn't have.
    encodes: bool = false,
    /// True when the writer may recompress chunks or build Bloom filters in parallel. Defaults to true so callers
    /// that configure the sink after planning keep multi-worker `Recoded`; the CLI sets this when neither runs.
    recompresses: bool = true,
    /// The columns were asked for as those of the file, with `--columns`. So a copy may have only some of them.
    some_columns: bool = false,
    /// Start every worker, however little there is to do.
    all_workers: bool = false,
    /// Disable metadata shortcuts, pushdown cuts, and best-first ordering (`--scan-all`).
    scan_all: bool = false,
    /// Answer from the files' statistics where they can (`--trust-stats`). Not with `scan_all`.
    trust_stats: bool = false,
    /// Don't look for a quicker form of a query with joins. For tests that compare the two.
    one_form: bool = false,
    /// Measure how long it takes to open the files and to plan.
    timed: bool = false,
    /// The bytes that cells take which count rows before they are grouped: at first, and then in an attempt of its own for
    /// whoever has no room for these. Only a test has others, as it takes millions of rows to fill them.
    cells: [2]usize = .{ most_cells, fewer_cells },
    /// Read the table that the documented order of a join's rows needs read, even if nobody can see that order. For
    /// tests that compare the two.
    largest_read: bool = false,
    /// The query ends with a grouping, and its groups go to another program before they are finished.
    sends: bool = false,
    /// Where the plan's first attempts go (`Plan.aside`), if a join may be turned round (`Turn`). Without such a place none
    /// is. Its owner can take it back before the attempt after them, so that they cost that one no
    /// memory.
    aside: ?*std.heap.ArenaAllocator = null,
    /// Parse admission policy; defaults to DuckDB's expression depth limit.
    admit: ?Programs.Admit = .{},
    far: Far = .{},

    /// What there is to say about reading files that are far away.
    pub const Far = struct {
        /// How many requests to send at once: at most, or just as many as somebody has asked for.
        requests: usize = 64,
        exactly: bool = false,
        /// What row groups may take up while they are fetched and decoded, if somebody has asked for that many bytes.
        window: ?usize = null,
        /// The memory of the machine, which counts if the query has no limit.
        memory: usize = std.math.maxInt(usize),
    };
};

/// The bytes in one request. With more than this, the time until its first byte comes hardly counts any more, and with
/// less than the other it is most of the time. In between, less memory means smaller parts.
const most_part = 8 << 20;
const least_part = 1 << 20;
const least_requests = 8;
/// Under a small limit the row groups on their way may take half of it, up to so much, and under a large one a quarter.
const small_window = 64 << 20;
/// The same for the last attempts, whose sizes are fixed. Much less would mean very many requests. Nothing is read
/// ahead there: how much of that is in at a time would depend on how fast it comes.
const least_ahead_bytes = 1 << 20;
/// What several others read is kept, which is quicker. How many more times than once the last attempts may read files
/// instead.
const most_again = 16;
/// Up to how many wanted rows a sort may ask for the best row groups first.
const most_held = 4096;
/// To make the groups of so many rows takes less time than to begin again and read the file twice.
const rows_at_once = 1 << 20;
/// As much memory for cells as some two million groups take.
const most_cells = 64 << 20;
/// Still enough of them to tell keys apart that have far more rows than most, whatever number of keys there is. With half
/// as many, over 100 million rows so many others share a cell with one of these that they take more than was saved.
const fewer_cells = 16 << 20;
/// Sets for the values of each group are quick as long as the groups themselves stay in a worker's own cache. That is
/// so with up to about so many different keys in each row group. All together have a few times as many.
const most_with_sets = 4096;

pub fn choose(arena: std.mem.Allocator, bound: *const c.Bound, programs: *Programs, settings: Settings) !c.Plan {
    return planFrom(arena, bound, programs, settings, null);
}

/// Start at the groups or rows sealed by the merger. All reads and scalar subqueries below them ran on the workers.
pub fn afterCut(
    arena: std.mem.Allocator,
    bound: *const c.Bound,
    programs: *Programs,
    cut: c.RelationId,
    memory: usize,
) !c.Plan {
    return planFrom(arena, bound, programs, .{ .memory = memory }, cut);
}

fn planFrom(
    arena: std.mem.Allocator,
    bound: *const c.Bound,
    programs: *Programs,
    settings: Settings,
    borrowed: ?c.RelationId,
) !c.Plan {
    var p: Planner = .{
        .borrowed = borrowed,
        .arena = arena,
        .bound = bound,
        .programs = programs,
        .copies = settings.copies,
        .repack = settings.repack,
        .cut_groups = settings.cut_groups,
        .encodes = settings.encodes,
        .recompresses = settings.recompresses,
        .some_columns = settings.some_columns,
        .scan_all = settings.scan_all,
        .workers = @max(1, settings.workers),
        .all_workers = settings.all_workers,
        .sends = settings.sends,
        .peak = settings.memory orelse std.math.maxInt(usize),
        .root = bound.root,
        .scalars = bound.scalars,
        .far = settings.far,
        .readers = try arena.alloc(usize, bound.relations.len),
        .reader = try arena.alloc(?c.RelationId, bound.relations.len),
        .failing = try unseen.failing(arena, programs, bound),
        .again = try arena.alloc(bool, bound.relations.len),
        .turned = try arena.alloc(?*Turn, bound.relations.len),
        .asked = try arena.alloc(bool, bound.relations.len),
        .guesses = try Guess.all(arena, bound, programs),
    };
    @memset(p.again, false);
    @memset(p.turned, null);
    @memset(p.asked, false); // `findTurns` reads it before there is an attempt
    p.count();
    if (borrowed != null) {
        const only = try arena.alloc(c.Attempt, 1);
        only[0] = try p.attempt();
        if (bound.on_pairs != null) try p.markDrops(&only[0]);
        for (only[0].steps) |step| if (step.op == .read) return error.CannotSplit;
        if (std.debug.runtime_safety) @import("plan_check.zig").check(only, programs);
        return .{ .bound = bound, .attempts = only };
    }
    // The quick way if there is one, then the usual one. Then the same again with fixed sizes, where whether there is
    // enough memory depends on nothing but the query and its files. Then those once more, but what they keep and can
    // read again isn't kept. The usual way does that with free sizes too, before any are fixed: right after it has kept
    // all, or instead of that if the footers say that there is no room for it. All of these can be reached from any of
    // those before them, so a query that can be answered at some limit can be at every higher one.
    //
    // If the quick way looks for the first keys, too little memory leads from it to the same with fixed sizes and no
    // further. It stops reading where the footers say that nothing better can follow, and with a wrong footer the usual
    // way has another answer. How much memory there is must not decide between the two.
    //
    // If the quick way is another form of the query, it has the same rows in the same order wherever its proof holds, and
    // that is before the first one goes out. It goes by nothing that a footer says and the usual one doesn't. So each can
    // go on where the other one ended. It needs less memory than the usual one, so that isn't tried between it and the
    // same with fixed sizes, but after both, where it is what can be relied on. And whoever is in the usual one because
    // the proof has failed doesn't try it once more. Once rows are out the proof has held, and the same files can't fail
    // it later. So no rows go on after a failed one. Reading again is for the usual one alone then: nothing would lead
    // to the quick one but the usual one that has just had too little.
    //
    // Largest counts are another exception. To look for them takes far less memory than to have all groups, but often
    // more time. So with fixed sizes there can be two quick ways, also if there is none before, and each leads to the
    // next. The one that counts by cells has proven what it hands out, and like the usual one it goes by nothing that
    // the footers say of the keys.
    //
    // Where reading twice costs little, that one comes before the usual one too, with all workers. It takes less time
    // than to make all groups, unless they are so few that each worker can keep its own. Nobody knows that before, so
    // the first way is the usual one for as long as they are. No row goes out before it is through. If the footers say
    // that what it writes down is more than the memory, it isn't tried at all, and with all workers only if they promise
    // that there is room. Otherwise these count by cells, and also if it has run out of memory. To make all groups would take more than either. Where reading twice costs much, they do
    // that only after the usual way. If the cells tell too little apart, the others with cells aren't tried by all
    // workers: they come again with fixed sizes.
    //
    // A group has no more different values than rows. Count rows first if the values may not fit, or
    // if another read of the key costs little beside keeping all the texts. In the latter case count by
    // dictionary code where possible and keep the usual attempts in case too many texts repeat.
    //
    // If a key of a join can fail on a row, there is also the form in which only pairs of rows are tested with it. It
    // has the same rows in the same order, but can be much slower, so it isn't tried unless that has happened. All of
    // the others lead to it then. Whether memory has run out before that is a matter of who was first, so the last of
    // them lead to it for that too. A quick way that goes by what the footers say of the keys couldn't once rows are
    // out, so none is tried beside this. And the reads of both forms have to leave out the same. Mostly they do. Where
    // they wouldn't, both are planned without all that one of them could leave out and the other couldn't.
    const usual: Way = .{ .root = bound.root };
    var quick: std.ArrayList(Way) = .empty;
    var later: std.ArrayList(Way) = .empty; // quick only where the usual one has too little memory
    var spare: std.ArrayList(Way) = .empty; // the same with fixed sizes
    var counts = false;
    var splits = false;
    var text_counts = false;
    if (!p.scan_all and !p.sends) {
        const cells = try p.topCells();
        const values = if (cells) |top| top.loop.cells.values != null else false;
        const quickly = if (cells) |top|
            p.readsQuickly(top.group) and !(values and try p.valuesFit(top, settings.memory orelse std.math.maxInt(usize)))
        else
            false;
        splits = quickly and !values and try p.canSplit(cells.?.group);
        p.yields = splits;
        const twice = quickly and !values and try p.canWriteAll(cells.?.group);
        const asks_footers = bound.on_pairs == null;
        if (if (asks_footers) try p.topCounts() else null) |top| {
            if (!quickly and !try p.countsAtOnce(top)) try quick.append(arena, .{ .root = bound.root, .top = top });
            try spare.append(arena, .{ .root = bound.root, .top = top });
            counts = true;
        } else if (if (asks_footers) try p.firstKeys() else null) |top| {
            try quick.append(arena, .{ .root = bound.root, .top = top });
            try spare.append(arena, quick.items[0]);
        }
        if (counts or quick.items.len == 0) if (cells) |top| {
            // If the groups may be few, making them says so, and that they are the answer. But with the values of
            // count(DISTINCT x) in sets that takes long, and to count the rows of each key doesn't.
            text_counts = !quickly and values and quick.items.len == 0 and
                p.readsQuickly(top.group) and try p.countBeforeValues(top);
            // The reader leaves out the rows of all other keys before it takes their values from the pages.
            if (quickly and !values and try p.countBeforeValues(top)) try quick.append(arena, .{ .root = bound.root, .top = .{
                .group = top.group,
                .loop = .{ .candidates = top.loop.cells.wanted },
            } });
            if (quickly and !values and !splits) try quick.append(arena, .{ .root = bound.root, .top = .{ .group = top.group, .loop = .{ .few = top.loop.cells } } });
            if ((twice or text_counts) and p.writesInRoom(top.group))
                try quick.append(arena, .{ .root = bound.root, .top = top });
            // Cells take the least memory, but tell too little apart if hardly any key has more rows than others. How many
            // there are must not depend on the limit, so whoever has no room for the first ones tries again with fewer.
            // That is also where a failed proof leads, though fewer hardly prove more: what these can answer at a small
            // limit has to be answered at a larger one too, where there was room for the first.
            for (settings.cells, 0..) |most, n| {
                if (n > 0 and p.cellsAreFew(top, most)) break;
                var shared = top;
                shared.loop.cells.how = .{ .in_cells = most };
                if (settings.memory != null) try (if (quickly) &quick else &later).append(arena, .{ .root = bound.root, .top = shared });
                try spare.append(arena, .{ .root = bound.root, .top = shared });
            }
            if (twice) try spare.append(arena, .{ .root = bound.root, .top = top });
            counts = true;
        };
        if (spare.items.len == 0) if (bound.quicker) |root| {
            try quick.append(arena, .{ .root = root });
            try spare.append(arena, quick.items[0]);
        };
    }
    // Where the DISTINCT values of a group can wait for each other, that is the least work, unless few groups have most of
    // the rows. Only the rows say that. So it comes first where they can be read twice for little, and before it takes
    // long it gives way to the usual one, in which all workers tell the values of one group apart. It has the same rows
    // in the same order. It can also follow a count of the keys before distinct texts.
    const rereads = !p.sends and bound.on_pairs == null and p.allReadQuickly();
    // A join holds its right side. Where the left one turns out to have far fewer rows, it is less work to hold that.
    // This goes by the rows that come, and before any goes out, so it can begin with that and still give way to the
    // others.
    const may_turn = rereads and quick.items.len == 0 and !p.scan_all and !settings.one_form and @sizeOf(usize) >= 8;
    var aside: ?*std.heap.ArenaAllocator = if (may_turn) settings.aside else null;
    if (rereads and (quick.items.len == 0 or text_counts)) try quick.append(arena, .{ .root = bound.root, .tries = true });
    try quick.append(arena, usual);
    try quick.appendSlice(arena, later.items);
    try spare.append(arena, usual);
    if (aside != null and !try p.findTurns()) aside = null;
    var planned = try p.planned(settings, quick.items, spare.items);
    // All forms of the query leave out the same, so that one can go on where another has handed out rows. What they don't
    // have in common, none of them does. If that isn't about the keys of a table, it is the form that goes.
    var without: usize = 0;
    var in_front: usize = 0;
    const same_trust = while (true) {
        if (try planned.unlike(&p)) |unlike| {
            const other, const belief = unlike;
            const columns: []const c.ColumnId = switch (belief.by) {
                .keys => |its| try arena.dupe(c.ColumnId, &.{its.column}),
                .keys_held => |its| its.columns,
                else => &.{},
            };
            if (columns.len > 0 and !p.isApart(belief.source, columns)) {
                try p.apart.append(arena, .{ .source = belief.source, .columns = columns });
            } else if (other.root == quick.items[0].root) {
                without = 1;
            } else if (!p.strict) {
                p.strict = true;
            } else {
                if (std.debug.runtime_safety) unreachable;
                break false;
            }
        } else {
            const room = aside orelse break true;
            aside = null;
            // Where memory is so short that all attempts read something again, there is none to compare them with.
            const plain = planned.usual(&p);
            if (plain != null and !Planner.stopsEarly(plain.?)) if (try p.turnedRound(settings, room)) |first| {
                const like = for (first) |one| {
                    if (try trust.unlikeInFooters(room.allocator(), programs, one, plain.?) != null) break false;
                } else true;
                if (like) {
                    const its: [2]Way = .{ .{ .root = bound.root, .turns = .if_many }, .{ .root = bound.root, .turns = .yes } };
                    try planned.ways.insertSlice(arena, 0, its[its.len - first.len ..]);
                    try planned.attempts.insertSlice(arena, 0, first);
                    planned.usually += first.len;
                    in_front = first.len;
                    break true;
                }
                _ = room.reset(.free_all);
            };
            @memset(p.turned, null);
        }
        planned = try p.planned(settings, quick.items[without..], spare.items[without..]);
    };
    // The rows are the same in any of these orders, so what the attempts leave out doesn't go by it. Those with the least
    // memory do without, and so does the form on pairs, which is slow for other reasons.
    if (!settings.scan_all) for (planned.attempts.items) |*one| {
        if (!one.budget.fixed and !one.on_pairs) try Orders.add(arena, programs, one);
    };
    try p.leaveGroupsOut(&planned, usual, rereads);
    const ways = planned.ways.items;
    const usually = planned.usually;
    const usual_at = for (ways, 0..) |way, i| {
        if (std.meta.eql(way, usual)) break i;
    } else 0;
    const first_fixed = for (planned.attempts.items, 0..) |one, i| {
        if (one.budget.fixed) break i;
    } else ways.len;
    for (planned.attempts.items, ways, 0..) |*one, way, i| {
        // Room for all there can be, since how many there are depends on the limit.
        var edges: std.ArrayList(c.Edge) = try .initCapacity(arena, 5);
        const next = i + 1;
        const len = if (i < usually) usually else ways.len;
        const last = ways[len - 1];
        if (way.top != null or way.tries or way.turns != .no or way.root != last.root) {
            // If the counts of all keys leave too many of them, cells do so too, and the usual way makes groups of the values.
            const by_cells = way.inCells() or splits and i < usual_at and way.top != null and way.top.?.loop == .cells;
            const target = if (one.budget.fixed or !by_cells) next else if (i < usual_at) usual_at else first_fixed;
            const same_rows = !way.asksFooters() and !ways[target].asksFooters() and
                (way.top != null or way.tries or way.turns != .no);
            try edges.append(arena, .{ .reason = .proof, .target = target, .same_rows = same_rows });
        }
        // Nothing in the rows of one way depends on workers or sizes, so the next can go on where this one ended. Where
        // a best-first read stops is no exception: the steps settle its visits in order.
        const same = for (next..len) |other| {
            if (planned.attempts.items[other].budget.fixed and way.leadsTo(ways[other], last)) break other;
        } else len;
        // What this one had no room to keep, all workers read again. Where nobody may do that, what comes after it is
        // next, so there is an edge for that too.
        const again = next < len and !one.reads_again and planned.attempts.items[next].reads_again and
            !planned.attempts.items[next].budget.fixed and std.meta.eql(way, ways[next]);
        // Values that had no room as groups go to sets.
        const to_sets = next < len and !planned.attempts.items[next].budget.fixed and std.meta.eql(way, ways[next]) and
            one.reads_again == planned.attempts.items[next].reads_again;
        if (again or to_sets) try edges.append(arena, .{ .reason = .capacity, .target = next, .same_rows = true });
        var other_way = next + @intFromBool(again or to_sets);
        while (other_way < len and ways[other_way].unused) other_way += 1;
        if ((counts or way.tries or way.turns != .no) and other_way < same)
            try edges.append(arena, .{ .reason = .capacity, .target = other_way, .same_rows = way.tries or way.turns != .no });
        if (same < len) try edges.append(arena, .{ .reason = .capacity, .target = same, .same_rows = true });
        if (usually < ways.len and i < usually) {
            const goes_on = !way.asksFooters() and same_trust;
            const to_others = for (edges.items) |edge| {
                if (edge.reason == .capacity) break true;
            } else false;
            if (!to_others) for (usually..ways.len) |other| if (planned.attempts.items[other].budget.fixed) {
                try edges.append(arena, .{ .reason = .capacity, .target = other, .same_rows = goes_on });
                break;
            };
            try edges.append(arena, .{ .reason = .fault, .target = usually, .same_rows = goes_on });
        }
        for (edges.items) |edge| std.debug.assert(!ways[edge.target].unused);
        one.edges = edges.items;
    }
    // Where this one has no room, the usual one after it has none either: it is the same but for what it leaves out.
    for (planned.attempts.items, ways, 0..) |*one, way, i| if (way.leaves_out) {
        const after = &planned.attempts.items[i + 1];
        std.debug.assert(plan_check.sameButHaving(one, after));
        const edges = try arena.alloc(c.Edge, after.edges.len + 1);
        edges[0] = .{ .reason = .proof, .target = i + 1, .same_rows = true };
        @memcpy(edges[1..], after.edges);
        one.edges = edges;
    };
    if (std.debug.runtime_safety) plan_check.check(planned.attempts.items, programs);
    return .{ .bound = bound, .attempts = planned.attempts.items, .aside = in_front, .repack = p.repack };
}

/// An attempt for each way. The first `usually` ones answer the query as it stands, the others its form on pairs.
const Planned = struct {
    ways: std.ArrayList(Way) = .empty,
    attempts: std.ArrayList(c.Attempt) = .empty,
    usually: usize = 0,

    /// What the reads of one form leave something out by and those of the usual one don't, or the other way round. One
    /// attempt of each with free sizes stands for all of it: neither workers nor sizes have a say in that.
    fn unlike(all: *const Planned, p: *const Planner) !?struct { Way, trust.Belief } {
        for (all.ways.items, all.attempts.items) |way, one| if (way.root != p.bound.root and speaksForForm(way, one)) {
            if (try trust.unlike(p.arena, p.programs, one, all.usual(p).?)) |belief| return .{ way, belief };
        };
        return null;
    }

    /// The attempt that speaks for the query as it stands.
    fn usual(all: *const Planned, p: *const Planner) ?c.Attempt {
        var last: ?c.Attempt = null;
        for (all.ways.items, all.attempts.items) |way, one| {
            if (way.root == p.bound.root and speaksForForm(way, one)) last = one;
        }
        return last;
    }

    /// Those that look for some groups first read more, and what they hand out goes by the same. And those that read again
    /// tell the reads no more than the one that keeps the same.
    fn speaksForForm(way: Way, one: c.Attempt) bool {
        return way.top == null and !one.budget.fixed and !one.reads_again;
    }
};

/// One way to answer: from which relation, and whether only some of its groups are made.
const Way = struct {
    root: c.RelationId,
    top: ?Top = null,
    /// Whether DISTINCT values wait even if that may be too much for one worker. In the usual way after it they don't.
    tries: bool = false,
    /// Whether it is the usual way after it, but for groups that it leaves out early (`Planner.leaveGroupsOut`).
    leaves_out: bool = false,
    /// Whether joins are turned round (`Turn`), or would be if many right rows are left. `Planner.turnedRound` makes
    /// both.
    turns: enum { no, if_many, yes } = .no,

    /// Whether it is only there so that a plan holds the same at every limit (`appendFree`). No attempt leads to it.
    unused: bool = false,

    /// Whether `other` can go on after rows that are out, whatever a footer says, and has a chance where this one ran
    /// out of memory.
    fn leadsTo(way: Way, other: Way, usual: Way) bool {
        if (std.meta.eql(way, other)) return true;
        return !way.asksFooters() and !other.asksFooters() and other.root == usual.root;
    }

    fn inCells(way: Way) bool {
        const top = way.top orelse return false;
        return top.loop == .cells and top.loop.cells.how == .in_cells;
    }

    /// Whether the rows it reads go by what the footers say of the keys.
    fn asksFooters(way: Way) bool {
        const top = way.top orelse return false;
        return switch (top.loop) {
            // Counts are of the rows themselves, and by the time the keys are looked for, they have been found.
            .few, .candidates, .cells => false,
            .first => true,
        };
    }
};

/// Only some of the groups in relation `group` are wanted, and a first look at the column of this one key says which.
/// Or, without a `key`, a look at all of them, if the groups are nothing else: then those that it finds are the answer.
const Top = struct {
    group: c.RelationId,
    key: ?usize = 0,
    loop: union(enum) {
        /// No look, but all groups, unless it takes less to read twice, with this look.
        few: Cells,
        candidates: usize,
        first: c.GroupPlan.First,
        /// The look is at all keys, and says which rows can be of one of so many largest groups. `call` counts those,
        /// and `alone` says that among groups with the same number the first are wanted. If it counts the different
        /// `values` of something instead, there are at most so many (`CellsPlan.values`).
        cells: Cells,
    },

    const Cells = struct {
        keys: []const c.ProgramId,
        wanted: usize,
        call: usize,
        alone: bool,
        how: c.CellsPlan.How,
        values: ?struct { of: c.ProgramId, most: u64 },
    };
};

/// Joins that hold their left rows while the right ones come by. See `c.MarksPlan`.
const Turn = struct {
    /// What comes out: the last of the joins, or the groups that are made of it.
    id: c.RelationId,
    /// What is held, and which columns of it.
    base: c.RelationId,
    needed: []bool,
    most: u64,
    /// Several can follow each other over the same rows if they go by the same keys. `left`: for each column of its
    /// left side the held one.
    joins: []const struct { id: c.RelationId, left: []const usize },
    counts: ?@FieldType(@FieldType(c.MarksPlan, "does"), "count"),
    /// It is one join whose right columns go on too. Then of the right rows those with a held key are held as well, and
    /// the left ones look for them as they always do.
    joined: bool,
    /// Whether a condition leaves out right rows, so that there may be few of them.
    few_right: bool,
    /// The steps that are there by now.
    held: c.StepId = undefined,
    after: ?c.Sealed(c.StoredRows) = null,

    /// So many times as many rows the right sides have to have, by their files, or it isn't worth it.
    const least_times = 2;
    /// And for each of those no more than so many bytes may be read for the left side, unpacked. If most of the left rows
    /// that pass come at the very end, all of that has been read in vain. Then the usual way reads it once more, and has to
    /// do without the right keys to leave some of it out. What is saved if few pass goes by the right rows. With so many
    /// bytes for each of those the one takes about as long as the other. It counts all columns, whatever they are read for.
    const most_bytes = 12;
    /// The same if both sides are held, and how many rows the right one has to have. The tests have small tables.
    const least_times_joined = 8;
    const most_bytes_joined = 64;
    const least_joined = if (@import("builtin").is_test) 1 << 10 else 8_000_000;
    /// If a filter leaves no more than one of so many right rows, they are few enough to be held.
    const few_of = 32;

    /// What shows how many there will be: so many rows, and more in a large table.
    fn shown(all: u64) u64 {
        return @max(1 << 12, all / 256);
    }

    /// The same for the left rows, if `come` pass the read. Where only few may be held, that many would be a good part
    /// of them.
    fn shownOf(turn: *const Turn, come: u64) u64 {
        return @min(shown(come), @max(1 << 12, turn.most / 16));
    }
};

/// A column as it stands in a source, which `relation` reads.
const Origin = struct { relation: c.RelationId, slot: c.ReadSlot };

const Draft = struct {
    read: c.StepId,
    steps: std.ArrayList(c.StepId) = .empty,
    /// It reads again what the attempts before this one keep. There a condition further up doesn't reach the read, and
    /// here it may not either: if a footer isn't true, the answers would differ, and memory would decide between them.
    again: bool = false,
};

/// About how much a relation has, as far as anybody knows. What nobody knows is zero.
const Guess = struct {
    rows: u64 = 0,
    /// By slot: how many bytes the texts of all rows take. Other values have none.
    texts: []const u64 = &.{},

    /// By relation. Each goes by its inputs, which come before it. Empty unless a group is made of different values.
    fn all(arena: std.mem.Allocator, bound: *const c.Bound, programs: *const Programs) ![]const Guess {
        const asked = for (bound.relations) |relation| {
            if (relation.does != .group) continue;
            if (bound.relations[relation.inputs[0].index()].does == .group) break true;
            const distinct = for (relation.does.group.calls) |call| {
                if (call.distinct) break true;
            } else false;
            if (distinct) break true;
        } else false;
        if (!asked) return &.{};
        const guesses = try arena.alloc(Guess, bound.relations.len);
        for (bound.relations, guesses) |relation, *guess| {
            const texts = try arena.alloc(u64, relation.schema.len);
            var first: Guess = .{};
            var second: Guess = .{};
            if (relation.inputs.len > 0) first = guesses[relation.inputs[0].index()];
            if (relation.inputs.len > 1) second = guesses[relation.inputs[1].index()];
            var rows = first.rows;
            switch (relation.does) {
                .source => |source| rows = (bound.sources[source.id.index()].facts orelse c.Facts{}).rows orelse 0,
                .sort => |sort| rows = @min(rows, sort.limit orelse rows),
                .union_all => rows +|= second.rows,
                .group, .regroup => rows = 0,
                // As many as come to a join, unless a key is there more than once on its other side.
                .rows, .join, .window => {},
            }
            for (texts, relation.schema, 0..) |*bytes, field, slot| {
                bytes.* = if (field.lane() != .bytes) 0 else switch (relation.does) {
                    .source => |source| some: {
                        const facts = bound.sources[source.id.index()].facts orelse break :some 0;
                        const column = (source.columns[slot].physical() orelse break :some 0).id.index();
                        break :some (if (column < facts.unpacked.len) facts.unpacked[column] else null) orelse 0;
                    },
                    .rows => |does| if (does.project) |project| first.bytesOf(programs, project[slot]) else first.texts[slot],
                    .join => |join| some: {
                        const at = if (join.out) |out| out[slot] else slot;
                        if (at < first.texts.len) break :some first.texts[at];
                        // Each row has one of the other side's texts, which are as long as those are on average.
                        const each = second.texts[at - first.texts.len];
                        break :some std.math.lossyCast(u64, std.math.mulWide(u64, each, rows) / @max(1, second.rows));
                    },
                    .union_all => first.texts[slot] +| second.texts[slot],
                    .sort => first.texts[slot],
                    .window => |window| if (slot < window.kept.len) first.texts[window.kept[slot]] else 0,
                    .group, .regroup => 0,
                };
            }
            guess.* = .{ .rows = rows, .texts = texts };
        }
        return guesses;
    }

    /// The same of what is worked out from these rows. A text is hardly ever longer than all that it is made of.
    fn bytesOf(guess: Guess, programs: *const Programs, value: c.ProgramId) u64 {
        const program = programs.of(value);
        if (program.field.lane() != .bytes) return 0;
        if (program.does == .column) return guess.texts[program.does.column];
        var bytes = guess.rows *| 16; // for what is no text yet, or stands in the query
        for (program.reads) |slot| bytes +|= guess.texts[slot];
        return bytes;
    }
};

/// What each group keeps, and how each call is read from that.
pub const groupPlan = Planner.grouped;

const Planner = struct {
    borrowed: ?c.RelationId = null,
    arena: std.mem.Allocator,
    bound: *const c.Bound,
    programs: *Programs,
    copies: bool,
    repack: bool,
    cut_groups: bool,
    encodes: bool,
    recompresses: bool,
    some_columns: bool,
    scan_all: bool,
    workers: usize,
    all_workers: bool,
    /// The groups of `root` go to another program.
    sends: bool,
    peak: usize,
    fixed: bool = false,
    /// With `fixed`: whether values have bits all the same.
    fixed_bits: bool = false,
    /// Whether one with fixed sizes reads ahead all the same. It is followed by one that doesn't.
    fixed_ahead: bool = false,
    /// Whether an attempt may do as `byValues` says, whether it did, and whether there is too little memory for that.
    splits: bool = false,
    split: bool = false,
    crowded: bool = false,
    far: Settings.Far = .{},
    top: ?Top = null,
    /// `Way.tries`, and whether there is such an attempt, since there are such values.
    tries: bool = false,
    tried: bool = false,
    /// `Way.turns`. By relation: how such an attempt turns round this join, or the ones that it is made by. The keys of
    /// their right sides aren't there in time to cut the left one by, so nobody does.
    turns: @FieldType(Way, "turns") = .no,
    turned: []?*Turn,
    /// Whether an attempt that counts the rows of each key first gives way to the usual one if a few of the groups that are
    /// left have most of the rows.
    yields: bool = false,
    /// What the attempt at hand answers.
    root: c.RelationId,
    /// The subqueries that stand for a value in it.
    scalars: []const c.Bound.Scalar,
    /// By relation: how many others read it on the way to `root` or to a subquery's value, and the step that holds it in full, once there is one.
    readers: []usize,
    sealed: []?c.StepId = &.{},
    /// By relation: whether each that reads it reads the files again, and nothing is held.
    again: []bool,
    guesses: []const Guess,
    /// A join leaves nothing of what comes after it to the footers, nor do its keys. So two forms of a query that don't
    /// do the same in the same join still leave out the same.
    strict: bool = false,
    /// The columns that no read compares with the keys of a table, unless those were found there. Not all forms of the
    /// query would do so, or not all would hold the same keys.
    apart: std.ArrayList(struct { source: c.SourceId, columns: []const c.ColumnId }) = .empty,
    /// By relation: the one that reads it, if only one does and if that isn't `root` or a subquery's value.
    reader: []?c.RelationId,
    /// By relation: `unseen.failing`.
    failing: []const bool,
    /// By relation, if it is a join: how the rows of its left side meet the right one, once that is held.
    probes: []?c.ProbePlan = &.{},
    /// By relation, if it is a join: whether its right side is held, or is about to be, and its left rows are still to come.
    begun: []bool = &.{},
    /// By relation, if it is a join: whom it could ask which rows of its right side they need.
    asks: []const []const Ask = &.{},
    /// By relation, if it is a join: how far it is to a right side that leaves out rows by itself. 0 if it is its own, 1 if
    /// it could ask such a one, 2 if it could ask one that could ask that, and so on.
    far_from_less: []usize = &.{},
    /// By join: whether its right side holds less than its files have though nobody is brought forward, since it has a
    /// condition of its own or asks others further out.
    has_less: []bool = &.{},
    /// For `canComeFirst`.
    looked_at: []bool = &.{},
    /// By relation, if it is a join: those that hold each key that it holds, since they were asked for it.
    also_in: [][]const c.RelationId = &.{},
    /// By relation, if it is a join: whether others were asked first which rows of its right side they need.
    asked: []bool,
    scalar_steps: []?c.StepId = &.{},
    steps: std.ArrayList(c.Step) = .empty,
    phases: std.ArrayList(c.Phase) = .empty,
    /// The reads of the attempt at hand that belong to a relation in `again`.
    read_again: std.ArrayList(c.StepId) = .empty,

    /// The attempts for joins that may be turned round, in `room` alone, or null if there is no memory for it.
    fn turnedRound(p: *Planner, settings: Settings, room: *std.heap.ArenaAllocator) !?[]const c.Attempt {
        const own = p.arena;
        defer p.arena = own;
        p.arena = room.allocator();
        p.workers = @max(1, settings.workers);
        p.fixed = false;
        p.top = null;
        p.tries = false;
        p.root = p.bound.root;
        p.scalars = p.bound.scalars;
        @memset(p.again, false);
        defer p.turns = .no;
        p.count();
        return p.attemptsAside() catch |err| {
            _ = room.reset(.free_all);
            return if (err == error.OutOfMemory) null else err;
        };
    }

    /// One that turns, and before it one that holds the right rows if few of them are left. Where nothing leaves out any,
    /// that one could only fail.
    fn attemptsAside(p: *Planner) ![]const c.Attempt {
        const may_be_few = for (p.turned) |turned| {
            const turn = turned orelse continue;
            if (turn.few_right) break true;
        } else false;
        p.turns = .yes;
        const turned = try p.attempt();
        if (!may_be_few) return p.arena.dupe(c.Attempt, &.{turned});
        // Like the usual one, but for what it does if there are many rows.
        p.turns = .if_many;
        p.splits = true;
        defer p.splits = false;
        return p.arena.dupe(c.Attempt, &.{ try p.attempt(), turned });
    }

    fn planned(p: *Planner, settings: Settings, quick: []const Way, spare: []const Way) !Planned {
        var all: Planned = .{};
        // A worker of several has only the form on pairs, if there is one.
        const has_usual = if (p.bound.on_pairs) |form| form.root != p.bound.root else true;
        if (has_usual) {
            p.scalars = p.bound.scalars;
            try p.appendWays(settings, quick, spare, &all.ways, &all.attempts);
        }
        all.usually = all.ways.items.len;
        const form = p.bound.on_pairs orelse return all;
        const way: []const Way = &.{.{ .root = form.root }};
        p.scalars = form.scalars;
        try p.appendWays(settings, way, way, &all.ways, &all.attempts);
        for (all.attempts.items[all.usually..]) |*one| try p.markDrops(one);
        return all;
    }

    /// An attempt for each of the ways: as quick as it can be, and with fixed sizes, where the last one is the usual one,
    /// if there can be too little memory. Each time the usual one comes once more that reads again, if there is anything
    /// to: with free sizes right after it, and at the very end.
    fn appendWays(
        p: *Planner,
        settings: Settings,
        quick: []const Way,
        spare: []const Way,
        ways: *std.ArrayList(Way),
        attempts: *std.ArrayList(c.Attempt),
    ) !void {
        p.workers = @max(1, settings.workers);
        p.fixed = false;
        p.tried = false;
        @memset(p.again, false);
        const once = p.workers == 1 and settings.memory == null;
        for ([_]enum { free, fixed, again }{ .free, .fixed, .again }) |sizes| {
            if (sizes != .free) {
                if (once) break;
                p.workers = 1;
                p.fixed = true;
            }
            if (sizes == .again and !p.readAgain()) break;
            for (if (sizes == .free) quick else spare) |way| {
                if (sizes == .again and way.root != spare[spare.len - 1].root) continue;
                p.top = way.top;
                p.root = way.root;
                p.tries = way.tries;
                p.count();
                if (way.tries) {
                    const one = try p.attempt();
                    if (!p.tried) continue;
                    try ways.append(p.arena, way);
                    try attempts.append(p.arena, one);
                    continue;
                }
                const usual = way.top == null and way.root == spare[spare.len - 1].root;
                const both = sizes == .free and usual and settings.memory != null and p.readAgain();
                // Two forms are compared by what they do without reading again. So then there has to be one like that.
                const at_once = both and p.bound.on_pairs == null and p.bound.quicker == null and p.isTooLarge();
                var crowded: ?usize = null;
                if (both and !at_once) {
                    const again = try p.arena.dupe(bool, p.again);
                    @memset(p.again, false);
                    crowded = try p.appendFree(way, settings, ways, attempts);
                    @memcpy(p.again, again);
                }
                // Without reading ahead, each page of a file that is far away is a request. One worker with small tiles
                // can have room for that where the attempts before this one had none.
                if (sizes == .fixed and usual and p.readsFar()) {
                    p.fixed_ahead = true;
                    defer p.fixed_ahead = false;
                    try ways.append(p.arena, way);
                    try attempts.append(p.arena, try p.attempt());
                }
                // A bit each can take far less memory than sets of the values, or far more if most groups have few. So
                // with fixed sizes there is one attempt with them first, and all that can be answered without them still
                // is.
                if (p.fixed and usual) {
                    p.fixed_bits = true;
                    defer p.fixed_bits = false;
                    const one = try p.attempt();
                    if (hasBits(one)) {
                        try ways.append(p.arena, way);
                        try attempts.append(p.arena, one);
                    }
                }
                if (sizes == .free and (usual or settings.memory == null) and (!both or at_once)) {
                    crowded = try p.appendFree(way, settings, ways, attempts);
                } else {
                    try ways.append(p.arena, way);
                    try attempts.append(p.arena, try p.attempt());
                }
                if (crowded) |at| {
                    ways.items[at].unused = true;
                    std.mem.rotate(Way, ways.items[at..], 1);
                    std.mem.rotate(c.Attempt, attempts.items[at..], 1);
                }
                if (both) @memset(p.again, false);
            }
        }
    }

    /// An attempt with free sizes. With a memory limit there are two if `byValues` finds something to do. If there is too
    /// little memory for its way, the index of that one is returned, and it has to go behind all that follow. Nobody gets
    /// to it there, but so a plan holds the same at every limit, down to the order in which it was put together. Otherwise
    /// a query could be answered at a limit and not at a larger one.
    fn appendFree(p: *Planner, way: Way, settings: Settings, ways: *std.ArrayList(Way), attempts: *std.ArrayList(c.Attempt)) !?usize {
        p.splits = true;
        p.split = false;
        p.crowded = false;
        const one = one: {
            defer p.splits = false;
            break :one try p.attempt();
        };
        try ways.append(p.arena, way);
        try attempts.append(p.arena, one);
        if (!p.split or settings.memory == null) return null;
        const at = ways.items.len - 1;
        try ways.append(p.arena, way);
        try attempts.append(p.arena, try p.attempt());
        return if (p.crowded) at else null;
    }

    /// Whether a step gives values bits: `values_within` alone doesn't, without keys or if others need the values.
    fn hasBits(one: c.Attempt) bool {
        return for (one.steps) |some| {
            if (some.op != .group) continue;
            const plan = some.op.group;
            if (plan.values_within.len > 0 and plan.keys.len > 0 and plan.purpose == .answers and plan.size != null) break true;
        } else false;
    }

    /// The readers of each relation that `root` and the subqueries are made of.
    fn count(p: *Planner) void {
        @memset(p.readers, 0);
        @memset(p.reader, null);
        p.readers[p.root.index()] += 1;
        for (p.scalars) |s| p.readers[s.relation.index()] += 1;
        var at = p.readers.len;
        while (at > 0) {
            at -= 1;
            if (p.readers[at] > 0) for (p.bound.relations[at].inputs) |input| {
                p.readers[input.index()] += 1;
                p.reader[input.index()] = if (p.readers[input.index()] == 1) .of(at) else null;
            };
        }
    }

    fn attempt(p: *Planner) !c.Attempt {
        p.steps = .empty;
        p.phases = .empty;
        p.read_again = .empty;
        p.sealed = try p.arena.alloc(?c.StepId, p.bound.relations.len);
        @memset(p.sealed, null);
        p.probes = try p.arena.alloc(?c.ProbePlan, p.bound.relations.len);
        @memset(p.probes, null);
        p.begun = try p.arena.alloc(bool, p.bound.relations.len);
        @memset(p.begun, false);
        @memset(p.asked, false);
        try p.findAsks();
        p.scalar_steps = try p.arena.alloc(?c.StepId, p.scalars.len);
        @memset(p.scalar_steps, null);
        if (p.borrowed) |id| {
            if (id.index() >= p.bound.relations.len) return error.UnexpectedProduct;
            const rel = p.relationAt(id);
            // The worker's programs may refer to scalars that are deliberately absent here.
            const op: c.Step.Op = if (rel.does != .group) .{ .sort = .{} } else group: {
                var group = try grouped(p.arena, p.programs, rel.does.group, p.relationAt(rel.inputs[0]).schema, .general);
                group.purpose = .regroup;
                break :group .{ .group = group };
            };
            try p.steps.append(p.arena, .{ .relation = id, .inputs = &.{}, .schema = rel.schema, .op = op });
            p.sealed[id.index()] = .of(0);
        } else for (p.scalars, 0..) |sc, i| {
            const from = try p.arms(sc.relation);
            p.scalar_steps[i] = try p.phase(from, sc.relation, &.{}, .{ .scalar = .of(i) });
        }

        if (p.sends) {
            _ = try p.arms(p.root); // the last phase of these makes the groups
            return try p.attempted();
        }
        const root = p.relationAt(p.root);
        var last: c.Step.Op = .{ .limit = .{} };
        var from = p.root;
        if (root.does == .sort and root.does.sort.keys.len == 0) {
            last.limit = .{ .limit = root.does.sort.limit, .offset = root.does.sort.offset };
            from = root.inputs[0];
        }
        // LIMIT 0 needs no input to know its answer.
        const arms_ = if (last.limit.limit == 0) &.{} else try p.arms(from);
        if (p.copies and !p.repack and arms_.len == 1) {
            if (p.readOf(arms_[0])) |target| {
                if (try p.whole(p.root, target.op.read)) {
                    if (p.cut_groups)
                        p.repack = true
                    else
                        target.op.read.mode = .raw;
                }
            }
        }
        if (last.limit.limit) |most| p.mayStop(arms_, most +| last.limit.offset);
        _ = try p.phase(arms_, p.root, &.{}, last);
        p.keepOrder();
        return try p.attempted();
    }

    fn attempted(p: *Planner) !c.Attempt {
        for (p.phases.items) |one| for (one.arms) |arm_| {
            if (std.mem.indexOfScalar(c.StepId, p.read_again.items, arm_.read) != null) try p.leaveOut(arm_, one.into);
        };
        return .{
            .borrowed = p.borrowed,
            .steps = p.steps.items,
            .phases = p.phases.items,
            .workers = p.workers,
            .budget = .{ .peak = p.peak, .fixed = p.fixed },
            .reads_again = std.mem.indexOfScalar(bool, p.again, true) != null,
        };
    }

    /// A worker reads one segment after the other, so if nothing below changes the order of the rows, it gets them in the
    /// order of their positions. And the one worker of an attempt with fixed sizes makes the groups in the order of
    /// their first ones.
    fn keepOrder(p: *Planner) void {
        for (p.phases.items) |one| {
            const into = p.stepAt(one.into);
            if (into.op != .group or one.arms.len != 1) continue;
            const plan = &into.op.group;
            if (plan.order == .any or plan.purpose != .answers or (plan.loop != .general and plan.loop != .coded)) continue;
            const in_order = switch (p.stepAt(one.arms[0].read).op) {
                .read => |from| from.best_first == null,
                .group => |below| below.order == .kept,
                else => false,
            };
            const stays = for (one.arms[0].steps) |id| {
                if (p.stepAt(id).op != .rows) break false;
            } else in_order;
            if (!stays) continue;
            if (p.fixed) plan.order = .kept;
            if (plan.only) |*only| if (p.top.?.loop.cells.alone) {
                only.ties = .by_position;
                p.stepAt(only.cells.step).op.cells.must_repeat = false;
            };
        }
    }

    // ---- relations to arms ----

    fn sealIfShared(p: *Planner, id: c.RelationId, from: []Draft) ![]Draft {
        if (p.readers[id.index()] < 2) return from;
        if (p.again[id.index()]) {
            for (from) |*one| {
                one.again = true;
                try p.read_again.append(p.arena, one.read);
            }
            return from;
        }
        const done = try p.phase(from, id, &.{}, .{ .sort = .{} });
        p.sealed[id.index()] = done;
        return p.arm(done);
    }

    /// What `arms` has begun. All that is further out is still there when an inner relation is finished.
    const Frame = union(enum) {
        visit: c.RelationId,
        finish_rows: struct { id: c.RelationId, rows: c.RowsPlan },
        /// Hold the right side of this join.
        hold: c.RelationId,
        finish_hold: c.RelationId,
        finish_join: c.RelationId,
        finish_held: *Turn,
        finish_marks: struct { turn: *Turn, join: usize },
        finish_union: struct { id: c.RelationId, count: usize },
        finish_group: struct { id: c.RelationId, over: c.RelationId, grouping: c.Grouping, top: ?Top, again: bool = false },
        finish_regroup: struct { id: c.RelationId, regrouping: c.Regrouping },
        finish_window: struct { id: c.RelationId, window: c.Windowing },
        finish_sort: struct { id: c.RelationId, sort: c.SortPlan },
    };

    /// Lower relation `root_id` and its dependencies to arms iteratively so deep operator chains
    /// (such as thousands of UNION / INTERSECT / EXCEPT arms) use O(1) call stack.
    fn arms(p: *Planner, root_id: c.RelationId) anyerror![]Draft {
        var frames: std.ArrayList(Frame) = .empty;
        var vals: std.ArrayList([]Draft) = .empty;
        try frames.append(p.arena, .{ .visit = root_id });

        while (frames.pop()) |frame| switch (frame) {
            .visit => |id| {
                const relation = p.relationAt(id);
                if (p.sealed[id.index()]) |done| {
                    try vals.append(p.arena, try p.arm(done));
                    continue;
                }
                if (p.turns == .yes) if (p.turned[id.index()]) |turn| {
                    try frames.append(p.arena, .{ .finish_held = turn });
                    try frames.append(p.arena, .{ .visit = turn.base });
                    continue;
                };
                switch (relation.does) {
                    // What several others read is worked out once. A source is cheaper to read again than to keep.
                    .source => try vals.append(p.arena, try p.arm(try p.read(id))),
                    .rows => |rows| {
                        try frames.append(p.arena, .{ .finish_rows = .{ .id = id, .rows = rows } });
                        try frames.append(p.arena, .{ .visit = relation.inputs[0] });
                    },
                    .join => try p.beginJoin(id, &frames),
                    .union_all => {
                        var sub_stack: std.ArrayList(c.RelationId) = .empty;
                        var leaves: std.ArrayList(c.RelationId) = .empty;
                        try sub_stack.append(p.arena, relation.inputs[1]);
                        try sub_stack.append(p.arena, relation.inputs[0]);
                        while (sub_stack.pop()) |sub| {
                            const sub_rel = p.relationAt(sub);
                            if (sub_rel.does == .union_all and p.readers[sub.index()] < 2) {
                                try sub_stack.append(p.arena, sub_rel.inputs[1]);
                                try sub_stack.append(p.arena, sub_rel.inputs[0]);
                            } else {
                                try leaves.append(p.arena, sub);
                            }
                        }
                        try frames.append(p.arena, .{ .finish_union = .{ .id = id, .count = leaves.items.len } });
                        var k = leaves.items.len;
                        while (k > 0) {
                            k -= 1;
                            try frames.append(p.arena, .{ .visit = leaves.items[k] });
                        }
                    },
                    .group => |asked| {
                        // What the rows come from: the groups themselves, or those that these are made of.
                        const counted = if (p.top) |top| top.group == p.valuesBelow(id) else false;
                        const over: c.RelationId, const grouping = if (try p.atOnce(id, counted)) |one| one else .{ id, asked };
                        const top = if (p.top) |top| if (top.group == over) top else null else null;
                        if (top != null and top.?.key == null) {
                            const done = try p.firstLook(top.?);
                            p.sealed[id.index()] = done;
                            try vals.append(p.arena, try p.arm(done));
                        } else {
                            const finer = if (top == null and over == id) try p.byValues(id, p.relationAt(over).inputs[0], grouping) else null;
                            try frames.append(p.arena, .{ .finish_group = .{
                                .id = id,
                                .over = over,
                                .grouping = finer orelse grouping,
                                .top = top,
                                .again = finer != null,
                            } });
                            try frames.append(p.arena, .{ .visit = p.relationAt(over).inputs[0] });
                        }
                    },
                    .regroup => |regrouping| {
                        try frames.append(p.arena, .{ .finish_regroup = .{ .id = id, .regrouping = regrouping } });
                        try frames.append(p.arena, .{ .visit = relation.inputs[0] });
                    },
                    .window => |window| {
                        try frames.append(p.arena, .{ .finish_window = .{ .id = id, .window = window } });
                        try frames.append(p.arena, .{ .visit = relation.inputs[0] });
                    },
                    .sort => |sort| {
                        if (sort.limit == 0) {
                            try vals.append(p.arena, &.{});
                        } else {
                            try frames.append(p.arena, .{ .finish_sort = .{ .id = id, .sort = sort } });
                            try frames.append(p.arena, .{ .visit = relation.inputs[0] });
                        }
                    },
                }
            },
            .finish_rows => |f| {
                const relation = p.relationAt(f.id);
                const from = vals.pop().?;
                if (f.rows.filter) |filter| {
                    // To leave out what a file says has no such rows is to believe it. To decode the filter's columns first
                    // isn't: its rows are asked.
                    const implied = if (p.scan_all) false else told: {
                        const demands = try p.programs.demands(p.arena, filter);
                        const told = try p.narrow(from, relation.inputs[0], demands, !p.programs.canFail(filter));
                        break :told demands.exact and told;
                    };
                    // A row that the usual form reads, the one that asks this before has to read too: some value of
                    // it may be one that nobody can read.
                    if (!p.programs.of(filter).passes_failed)
                        try p.settle(from, relation.inputs[0], f.rows, implied);
                }
                if (f.rows.project) |project| for (project) |program| p.askForCodes(from, relation.inputs[0], program);
                for (from) |*one| try one.steps.append(p.arena, try p.step(f.id, &.{}, .{ .rows = f.rows }));
                try vals.append(p.arena, try p.sealIfShared(f.id, from));
            },
            .hold => |id| {
                if (p.begun[id.index()]) continue;
                p.begun[id.index()] = true;
                // This may not be the first time in this attempt: a first look goes through its joins once more, and so
                // does whoever reads a table again. It can't be done where `arms` begins, as joins around it are open then.
                // Nor in `.finish_join`: a SEMI JOIN's `probes` are for the join above it, and `leavesOut` reads `asked`.
                p.probes[id.index()] = null;
                p.asked[id.index()] = false;
                p.also_in[id.index()] = &.{};
                try frames.append(p.arena, .{ .finish_hold = id });
                try frames.append(p.arena, .{ .visit = p.relationAt(id).inputs[1] });
                // The last one is held first: those further out, which this one asks wherever it stands.
                for ([_]bool{ false, true }) |further_out| for (p.asks[id.index()]) |ask| {
                    if (ask.further_out != further_out or p.begun[ask.join.index()]) continue;
                    const helps = if (further_out)
                        p.has_less[ask.join.index()]
                    else
                        p.far_from_less[ask.join.index()] < p.far_from_less[id.index()];
                    if (helps and try p.canComeFirst(ask.join)) try frames.append(p.arena, .{ .hold = ask.join });
                };
            },
            .finish_hold => |id| {
                const relation = p.relationAt(id);
                const join = relation.does.join;
                const from = vals.pop().?;
                if (p.turns == .yes) if (p.turned[id.index()]) |turn| {
                    _ = try p.askHeld(turn, relation.inputs[1], join.right_keys, from);
                };
                try p.askFirst(id, from);
                const width = p.relationAt(relation.inputs[0]).schema.len;
                const out = try p.sidesOf(join.out.?, width);
                const reads = if (join.residual) |residual| try p.sidesOf(p.programs.of(residual).reads, width) else &.{};
                const does = try p.buildOtherSide(join, relation.inputs[1], from, &.{ out, reads });
                const probe: c.ProbePlan = .{ .keys = join.left_keys, .does = does, .out = out, .reads = reads };
                p.probes[id.index()] = probe;
                if (p.turns == .if_many and p.turned[id.index()] != null) {
                    const op = &p.steps.items[probe.held().index()].op;
                    const all = p.rowsOf(relation.inputs[1], .most).?;
                    op.build.most = .{ .share = .{ .shown = Turn.shown(all), .part = 1, .of = Turn.few_of } };
                }
            },
            .finish_join => |id| {
                const relation = p.relationAt(id);
                const join = relation.does.join;
                const from = vals.pop().?;
                const probe = p.probes[id.index()].?;
                const held = probe.held();
                // Whoever reads this once more has it held once more.
                p.begun[id.index()] = false;
                for (from) |*one| {
                    const asks = try p.step(id, &.{held}, .{ .probe = probe });
                    const early = !p.scan_all and !p.canHaveFailed(one.*);
                    const drops = join.kind == .inner or join.kind == .semi;
                    const narrows = drops and p.turned[id.index()] == null and join.left_keys.len == 1 and !join.had_more_keys and !p.strict;
                    if (early and narrows) {
                        const key = p.programs.of(join.left_keys[0]);
                        if (key.does == .column) try p.narrowToKeys(one[0..1], relation.inputs[0], key.does.column, held, join.again);
                    }
                    // That a held key has failed is for the join to say, if there is a form for that.
                    const says_failed = p.bound.on_pairs != null and for (join.right_keys) |key| {
                        if (p.programs.canFail(key)) break true;
                    } else false;
                    const spares = probe.does == .keep or drops and p.sparesRows(id);
                    if (early and !says_failed and spares) {
                        const all = if (drops) p.allOf(relation.inputs[1]) else null;
                        try p.askEarly(one.*, relation.inputs[0], join.left_keys, asks, all, join.again);
                    }
                    if (join.left_keys.len == 1) try p.looksUp(one.*, relation.inputs[0], join.left_keys[0]);
                    try one.steps.append(p.arena, asks);
                }
                try vals.append(p.arena, try p.sealIfShared(id, from));
            },
            .finish_held => |turn| {
                try p.holdLeft(turn, vals.pop().?);
                if (turn.joined) {
                    // Nothing comes by, so none of them has met any, and all of them go on.
                    p.sealed[turn.base.index()] = try p.phase(&.{}, turn.base, &.{turn.held}, .{ .marks = .{
                        .held = .{ .step = turn.held },
                        .keys = &.{},
                        .does = .{ .keep = .{ .there = false, .out = turn.joins[0].left } },
                    } });
                    try p.beginJoin(turn.id, &frames);
                    continue;
                }
                // The one furthest out comes first, as in the usual way. If two right sides fail, the first one is in the
                // message.
                for (0..turn.joins.len) |n| {
                    try frames.append(p.arena, .{ .finish_marks = .{ .turn = turn, .join = n } });
                    try frames.append(p.arena, .{ .visit = p.relationAt(turn.joins[n].id).inputs[1] });
                }
            },
            .finish_marks => |f| {
                const done = try p.markBy(f.turn, f.join, vals.pop().?);
                if (f.join > 0) continue;
                p.sealed[f.turn.id.index()] = done;
                try vals.append(p.arena, try p.arm(done));
            },
            .finish_union => |f| {
                const start = vals.items.len - f.count;
                var collected: std.ArrayList(Draft) = .empty;
                for (vals.items[start..]) |part| try collected.appendSlice(p.arena, part);
                vals.items.len = start;
                try vals.append(p.arena, try p.sealIfShared(f.id, collected.items));
            },
            .finish_group => |f| {
                const from = vals.pop().?;
                const cells = if (f.top) |one| if (one.loop == .cells) one.loop.cells else null else null;
                const at_first = if (f.top) |one| if (one.loop == .few) one.loop.few else null else null;
                var inputs: std.ArrayList(c.StepId) = .empty;
                if (cells != null)
                    try inputs.append(p.arena, try p.firstLook(f.top.?))
                else if (f.top != null and at_first == null)
                    try p.onlyTop(f.top.?, from);
                const fewer = try p.enoughFor(p.relationAt(f.over).inputs[0], f.grouping.keys, from);
                const by = if (fewer) |found| some: {
                    const some = try p.arena.alloc(c.ProgramId, found.keys.len);
                    for (some, found.keys) |*one, key| one.* = f.grouping.keys[key];
                    break :some some;
                } else f.grouping.keys;
                const coded = cells == null and by.len > 0 and by.len <= c.GroupPlan.most_coded and p.canCode(f.over, from, by);
                // Few different values are quick to tell apart by their codes too. And once a MIN or MAX of all rows is as
                // good as all that a dictionary has, none of its rows matters.
                const values = for (f.grouping.calls) |call| {
                    const extreme = f.grouping.keys.len == 0 and (call.kind == .min or call.kind == .max);
                    if ((call.distinct or extreme) and call.arg != null and p.canCode(f.over, from, &.{call.arg.?})) break true;
                } else false;
                if (coded or values or cells != null and p.countsByCode(f.over, from, by)) p.readCodes(from);
                const under = p.relationAt(f.over).inputs[0];
                var plan = try grouped(p.arena, p.programs, f.grouping, p.relationAt(under).schema, if (coded) .coded else .general);
                plan.purpose = if (p.sends and f.id == p.root) .sent else if (p.regroups(f.id)) .regroup else .answers;
                if (at_first) |asked_for| plan.few = .{
                    .rows = if (p.all_workers) 0 else rows_at_once,
                    .total = plan.answers[asked_for.call].of,
                    .wanted = asked_for.wanted,
                    .alone = asked_for.alone,
                };
                for (plan.keys) |key| p.askForCodes(from, under, key);
                for (plan.totals) |total| for ([_]?c.ProgramId{ total.filter, total.arg, total.arg2 }) |program| {
                    if (program) |one| p.askForCodes(from, under, one);
                };
                plan.size = p.sizeOf(from);
                plan.apart = try p.keysApart(under, by);
                if (!p.fixed) plan.values_wait = try p.valuesWait(under, f.grouping, cells != null);
                if (!p.fixed or p.fixed_bits) for (plan.totals, 0..) |total, n| {
                    if (total.distinct != .int) continue;
                    // With fixed sizes for either reason, so that every attempt that has bits has one like it there.
                    const wait = plan.values_wait != .no;
                    const span = (if (wait) null else try p.bitsPay(under, plan.keys, total.arg.?)) orelse
                        (if (wait or p.fixed) try p.bitsPay(under, null, total.arg.?) else null) orelse continue;
                    if (plan.values_within.len == 0) {
                        const all = try p.arena.alloc(?c.KeysPlan.Span, plan.totals.len);
                        @memset(all, null);
                        plan.values_within = all;
                    }
                    @constCast(plan.values_within)[n] = span;
                };
                plan.enough = fewer;
                if (cells) |asked_for| plan.only = .{
                    .cells = .{ .step = inputs.items[0] },
                    .total = plan.answers[asked_for.call].of,
                    .wanted = asked_for.wanted,
                };
                if (plan.enough) |found| for (found.once) |table| try inputs.append(p.arena, table.step);
                try p.askForCounts(from, &plan, inputs.items);
                var done = try p.phase(from, f.id, inputs.items, .{ .group = plan });
                if (f.again) {
                    const fields = try p.finerSchema(f.id, f.grouping);
                    p.stepAt(done).schema = fields;
                    const finer = try p.arm(done);
                    var coarse = try p.ofFiner(f.id, fields);
                    coarse.size = p.sizeOf(finer);
                    done = try p.phase(finer, f.id, &.{}, .{ .group = coarse });
                }
                p.sealed[f.id.index()] = done;
                try vals.append(p.arena, try p.arm(done));
            },
            .finish_regroup => |f| {
                _ = vals.pop().?;
                const relation = p.relationAt(f.id);
                const finer = p.sealed[relation.inputs[0].index()].?;
                const done = try p.phase(&.{}, f.id, &.{finer}, .{ .regroup = .{
                    .groups = .{ .step = finer },
                    .keys = f.regrouping.keys,
                    .calls = f.regrouping.calls,
                    .for_regroup = p.regroups(f.id),
                } });
                p.sealed[f.id.index()] = done;
                try vals.append(p.arena, try p.arm(done));
            },
            .finish_window => |f| {
                const from = vals.pop().?;
                const done = try p.phase(from, f.id, &.{}, .{ .window = try p.windowed(f.window) });
                p.sealed[f.id.index()] = done;
                try vals.append(p.arena, try p.arm(done));
            },
            .finish_sort => |f| {
                const relation = p.relationAt(f.id);
                const from = vals.pop().?;
                if (p.pushLimit(from, f.sort)) {
                    try vals.append(p.arena, try p.sealIfShared(f.id, from));
                } else {
                    if (!p.scan_all) p.bestFirst(from, relation.inputs[0], f.sort);
                    if (f.sort.keys.len == 0) if (f.sort.limit) |most| p.mayStop(from, most +| f.sort.offset);
                    const done = try p.phase(from, f.id, &.{}, .{ .sort = try p.sorted(f.sort) });
                    p.sealed[f.id.index()] = done;
                    try vals.append(p.arena, try p.arm(done));
                }
            },
        };
        return vals.pop().?;
    }

    /// Turn a keyless LIMIT without OFFSET over one source with known row counts into an exact `first_rows` on its
    /// read. An OFFSET stays on `.sort`: skipping earlier row groups by footer count would hide a false row count or a
    /// failing row.
    fn pushLimit(p: *Planner, from: []const Draft, sort: c.SortPlan) bool {
        const limit = sort.limit orelse return false;
        if (sort.keys.len > 0 or sort.offset != 0 or from.len != 1) return false;
        const target = p.readOf(from[0]) orelse return false;
        if (!p.keepsAll(from[0])) return false;
        const plan = &target.op.read;
        if (plan.best_first != null or plan.wanted != null) return false;
        if ((p.sourceAt(plan.source).facts orelse return false).rows == null) return false;
        const exact = if (plan.first_rows) |was| switch (was) {
            .exact => |n| @min(n, limit),
            .about => return false,
        } else limit;
        plan.first_rows = .{ .exact = exact };
        return true;
    }

    /// From now on read again what several others read, as far as that can be and `most_again` goes. Whether there is
    /// any such relation.
    fn readAgain(p: *Planner) bool {
        var left: usize = most_again;
        for (p.again, p.readers, 0..) |*again, readers, i| {
            const does = p.relationAt(.of(i)).does;
            if (readers < 2 or readers - 1 > left or (does != .rows and does != .sort)) continue;
            again.* = p.staysTheSame(.of(i));
            if (again.*) left -= readers - 1;
        }
        return left < most_again;
    }

    /// Whether what would be read again surely has no room beside all else if it is kept. The footers say how large it is,
    /// which decides only what is tried first. A filter may leave little of it, so then nobody knows.
    fn isTooLarge(p: *const Planner) bool {
        var bytes: u64 = 0;
        for (p.again, 0..) |again, i| if (again) {
            var at: c.RelationId = .of(i);
            var limit: ?u64 = null;
            const source = while (true) switch (p.relationAt(at).does) {
                .rows => |rows| {
                    if (rows.filter != null) return false;
                    at = p.relationAt(at).inputs[0];
                },
                .sort => |sort| {
                    limit = if (limit) |n| @min(n, sort.limit.?) else sort.limit.?;
                    at = p.relationAt(at).inputs[0];
                },
                .source => |source| break source,
                else => unreachable, // see `staysTheSame`
            };
            bytes +|= p.bytesOf(source.id, source.columns, limit) orelse return false;
        };
        return bytes > p.peak / 2;
    }

    /// Whether relation `id` is only picked from a source, one row at a time, and the source can't change in between.
    /// Then it has the same rows in the same order each time, and nothing has to be held to read it again. Nothing in
    /// it may fail for a row either, not even the read: whoever keeps it meets that row, and a LIMIT may end before.
    fn staysTheSame(p: *const Planner, id: c.RelationId) bool {
        var at = id;
        var limited = false;
        while (true) switch (p.relationAt(at).does) {
            .source => |read_| {
                const source = p.sourceAt(read_.id);
                if (limited and (source.facts orelse return false).rows == null) return false;
                for (read_.columns) |slot| if (slot.physical()) |own| {
                    if (source.canFail(own)) return false;
                };
                return source.canReplayPinned();
            },
            .rows => |rows| {
                if (limited and rows.filter != null) return false;
                if (p.canFail(.{ .rows = rows })) return false;
                at = p.relationAt(at).inputs[0];
            },
            .sort => |sort| {
                if (sort.keys.len > 0 or sort.offset != 0 or sort.limit == null or sort.limit.? == 0) return false;
                limited = true;
                at = p.relationAt(at).inputs[0];
            },
            else => return false,
        };
    }

    /// All rows, or a good many, are put in order where they lie, so their keys have to be columns.
    fn sorted(p: *const Planner, asked: c.SortPlan) !c.SortPlan {
        var plan = asked;
        if (asked.limit) |limit| if (asked.keys.len == 0 or limit +| asked.offset <= most_held) return plan;
        const columns = try p.arena.alloc(usize, asked.keys.len);
        for (columns, asked.keys) |*column, key| column.* = switch (p.programs.of(key.expr).does) {
            .column => |slot| slot,
            else => return error.UnsupportedPlan,
        };
        plan.columns = columns;
        return plan;
    }

    /// Which of these keys are a column of their input just as it is, and one that is held.
    fn slotsOf(p: *const Planner, keys: []const c.ProgramId, held: []const bool) ![]const ?usize {
        const slots = try p.arena.alloc(?usize, keys.len);
        for (slots, keys) |*slot, key| slot.* = switch (p.programs.of(key).does) {
            .column => |column| if (held[column]) column else null,
            else => null,
        };
        return slots;
    }

    /// Columns of a pair of rows, of which the first `width` are the left row's.
    fn sidesOf(p: *const Planner, slots: []const usize, width: usize) ![]const c.ProbePlan.From {
        const sides = try p.arena.alloc(c.ProbePlan.From, slots.len);
        for (sides, slots) |*side, slot| side.* = if (slot < width) .{ .this = slot } else .{ .held = slot - width };
        return sides;
    }

    /// The phase that seals what `join` has to know of its other side, and what is done with that. Of a held row only
    /// the columns in `used` are ever looked at.
    fn buildOtherSide(p: *Planner, join: c.Join, id: c.RelationId, from: []const Draft, used: []const []const c.ProbePlan.From) !c.ProbePlan.Does {
        if (join.asksOnlyForKeys()) {
            const plan: c.KeysPlan = .{
                .keys = join.right_keys,
                .span = try p.spanOf(id, join.right_keys),
                .listed = join.complete,
            };
            const keys: c.Sealed(c.Keys) = .{ .step = try p.phase(from, id, &.{}, .{ .keys = plan }) };
            return .{ .keep = .{ .table = keys, .when = whenOf(join.kind) } };
        }
        const needed = try p.arena.alloc(bool, p.relationAt(id).schema.len);
        @memset(needed, false);
        for (used) |columns| for (columns) |column| switch (column) {
            .this => {},
            .held => |slot| needed[slot] = true,
        };
        var holds: std.ArrayList(usize) = .empty;
        for (needed, 0..) |one, slot| if (one) try holds.append(p.arena, slot);
        const plan: c.BuildPlan = .{
            .keys = join.right_keys,
            .holds = holds.items,
            .key_slots = try p.slotsOf(join.right_keys, needed),
            .once = join.once,
            .unique = join.unique,
            // What the SEMI JOIN below has asked with.
            .expects = if (join.complete) .{ .step = p.probes[id.index()].?.held() } else null,
        };
        const inputs = try p.arena.dupe(c.StepId, if (plan.expects) |keys| &.{keys.step} else &.{});
        const matches: c.Sealed(c.Matches) = .{ .step = try p.phase(from, id, inputs, .{ .build = plan }) };
        return switch (join.kind) {
            .inner => .{ .pair = .{ .table = matches, .unmatched = .drop, .also = join.residual } },
            .left => .{ .pair = .{ .table = matches, .unmatched = .nulls, .also = join.residual } },
            .semi, .anti, .not_in => .{ .keep_if = .{ .table = matches, .when = whenOf(join.kind), .also = join.residual } },
        };
    }

    /// Find the joins that can be turned round, the outermost ones first. False if there are none.
    fn findTurns(p: *Planner) !bool {
        // What is read of the files that a relation is made of. Its inputs come before it.
        const reads = try p.arena.alloc(u64, p.turned.len);
        for (reads, p.bound.relations, 0..) |*bytes, relation, i| {
            bytes.* = if (relation.does == .source) p.unpackedOf(.of(i)) else 0;
            for (relation.inputs) |input| bytes.* +|= reads[input.index()];
        }
        var found = false;
        var at = p.turned.len;
        while (at > 0) {
            at -= 1;
            if (p.readers[at] == 0 or p.turned[at] != null) continue;
            const turn = try p.turnOf(.of(at), reads) orelse continue;
            p.turned[at] = turn;
            for (turn.joins) |one| p.turned[one.id.index()] = turn;
            found = true;
        }
        if (found) return true;
        // Of the others just one. If one of several has too many rows, all of them are given up.
        const joined = try p.arena.alloc(bool, p.turned.len);
        @memset(joined, false);
        at = joined.len;
        while (at > 0) {
            at -= 1;
            if (p.readers[at] == 0) continue;
            const relation = p.relationAt(.of(at));
            if (relation.does == .join and !joined[at]) if (try p.turnJoined(.of(at), reads)) |turn| {
                p.turned[at] = turn;
                return true;
            };
            if (relation.does == .join or relation.does == .rows and joined[at]) for (relation.inputs) |input| {
                joined[input.index()] = true;
            };
        }
        return false;
    }

    /// How joins are turned round so that relation `id` comes out. Null if it isn't made by one that can be. EXISTS
    /// that asks for no more than a key holds hardly anything as it is.
    fn turnOf(p: *Planner, id: c.RelationId, reads: []const u64) !?*Turn {
        const relation = p.relationAt(id);
        const last = switch (relation.does) {
            .join => id,
            .group => if (p.regroups(id) or p.readers[relation.inputs[0].index()] != 1) return null else relation.inputs[0],
            else => return null,
        };
        if (p.relationAt(last).does != .join) return null;
        const marks = relation.does == .join;
        var ids: std.ArrayList(c.RelationId) = .empty;
        var rows: u64 = 0;
        var few_right = false;
        var at = last;
        while (true) {
            const one = p.relationAt(at);
            if (one.does != .join) break;
            const join = one.does.join;
            const fits = if (marks) (join.kind == .semi or join.kind == .anti) and join.residual != null else join.kind == .left;
            if (!fits or p.programs.joinCanFail(join)) break;
            if (ids.items.len > 0 and (p.readers[at.index()] != 1 or !p.sameKeys(ids.getLast(), at))) break;
            // The usual way may leave out left rows by the right keys, whole row groups at a time. A turned join can't, and
            // the usual way doesn't either once it has been tried (`turned`). So only where all right rows are there and
            // the footers know of no left key outside theirs.
            const one_key = join.left_keys.len == 1;
            if (join.kind == .semi and (p.leavesOut(one.inputs[1]) or one_key and !try p.liesIn(join, one.inputs))) break;
            rows +|= p.rowsOf(one.inputs[1], .most) orelse break;
            few_right = few_right or p.leavesOut(one.inputs[1]);
            try ids.append(p.arena, at);
            at = one.inputs[0];
            if (!marks) break;
        }
        // What is held is read to its end, and that before the right side. The usual way may never come to a row that
        // fails, or only after one of the right side has.
        if (p.failing[at.index()]) return null;
        const most = rows / Turn.least_times;
        if (ids.items.len == 0 or most == 0) return null;
        if (p.rowsOf(at, .most)) |held| if (held > most and !p.leavesOut(at)) return null;
        if (reads[at.index()] > rows *| Turn.most_bytes) return null;
        std.mem.reverse(c.RelationId, ids.items);
        return p.turnAll(id, at, ids.items, most, few_right, if (marks) .marks else .counts);
    }

    /// The same for an inner or a LEFT JOIN of a source's rows that go on with what belongs to them. Only if all rows of
    /// another source are on the right, among whose keys the left ones lie by the footers. So the usual way loses
    /// nothing if it doesn't cut the left side by them. A join further out could say which right rows it needs, and then
    /// they aren't all of them.
    fn turnJoined(p: *Planner, id: c.RelationId, reads: []const u64) !?*Turn {
        const relation = p.relationAt(id);
        const join = relation.does.join;
        const base, const right = relation.inputs[0..2].*;
        if (join.kind != .inner and join.kind != .left or join.once or join.unique or join.complete or join.again) return null;
        if (join.had_more_keys or p.readers[base.index()] != 1 or p.failing[base.index()]) return null;
        const all = p.rowsOf(right, .all) orelse return null;
        if (all < Turn.least_joined or reads[base.index()] > all *| Turn.most_bytes_joined) return null;
        if (p.failing[id.index()] or !p.leavesOut(base)) return null;
        // The first row groups only tell whether too many rows will come if one alone doesn't have more than may be held.
        const most = all / Turn.least_times_joined;
        const some = p.rowsOf(base, .most) orelse return null;
        if (some / @max(1, p.segmentsOf(base)) > most) return null;
        if (join.kind == .inner and join.left_keys.len == 1 and !try p.liesIn(join, relation.inputs)) return null;
        // `askHeld` can only ask by columns. Without that all right rows would be decoded.
        if (try p.columnsIn(join.right_keys, null) == null) return null;
        return p.turnAll(id, base, &.{id}, most, false, .joined);
    }

    /// How `ids` are turned round, the innermost one first, if no more than `most` rows of `base` come.
    fn turnAll(
        p: *Planner,
        id: c.RelationId,
        base: c.RelationId,
        ids: []const c.RelationId,
        most: u64,
        few_right: bool,
        how: enum { marks, counts, joined },
    ) !?*Turn {
        const needed = try p.arena.alloc(bool, p.relationAt(base).schema.len);
        @memset(needed, false);
        const joins = try p.arena.alloc(std.meta.Child(@FieldType(Turn, "joins")), ids.len);
        var left = try p.arena.alloc(usize, needed.len);
        for (left, 0..) |*column, slot| column.* = slot;
        for (joins, ids) |*one, own| {
            one.* = .{ .id = own, .left = left };
            const join = p.relationAt(own).does.join;
            if (join.residual) |residual| for (p.programs.of(residual).reads) |slot| {
                if (slot < left.len) needed[left[slot]] = true;
            };
            if (how == .marks) left = try heldOf(p.arena, left, join.out.?);
        }
        const last = p.relationAt(ids[ids.len - 1]).does.join;
        const counts = if (how == .counts) try p.countOf(p.relationAt(id).does.group, last, left.len) orelse return null else null;
        if (how == .joined) {
            for (last.out.?) |slot| if (slot < needed.len) {
                needed[slot] = true;
            };
            for (last.left_keys) |key| for (p.programs.of(key).reads) |slot| {
                needed[slot] = true;
            };
        } else for (if (counts) |of| of.keys else left) |slot| needed[slot] = true;
        const turn = try p.arena.create(Turn);
        turn.* = .{ .id = id, .base = base, .needed = needed, .most = most, .joins = joins, .counts = counts, .joined = how == .joined, .few_right = few_right };
        return turn;
    }

    /// Whether the only left key lies between the least and the largest right one, by the footers.
    fn liesIn(p: *const Planner, join: c.Join, sides: []const c.RelationId) !bool {
        const left = (try p.boundsOf(sides[0], join.left_keys[0]) orelse return false).span;
        const right = (try p.boundsOf(sides[1], join.right_keys[0]) orelse return false).span;
        return right.lo <= left.lo and left.hi <= right.hi;
    }

    /// Of a column of whole numbers: between which values it lies, how many rows its source has, and how many bytes it
    /// takes there without compression, if the footers say so.
    const Bounds = struct { span: c.KeysPlan.Span, rows: u64, unpacked: ?u64 };

    /// Null if a key is no such column of a source, or if the footers don't say between which values it lies.
    fn boundsOf(p: *const Planner, id: c.RelationId, key_id: c.ProgramId) !?Bounds {
        const key = p.programs.of(key_id);
        if (key.does != .column or key.field.lane() != .int) return null;
        const place = p.origin(id, key.does.column) orelse return null;
        const own = place.slot.physical() orelse return null;
        const facts = p.sourceAt(p.relationAt(place.relation).does.source.id).facts orelse return null;
        return .{
            .span = (try facts.column(own.id)).bounds orelse return null,
            .rows = facts.rows orelse 0,
            .unpacked = if (own.id.index() < facts.unpacked.len) facts.unpacked[own.id.index()] else null,
        };
    }

    /// What is read of source `id` takes so many bytes without compression, by the footers. No limit if they don't say.
    /// Values that lie packed can take next to nothing, and each is still work. So they count as two bytes at least.
    fn unpackedOf(p: *const Planner, id: c.RelationId) u64 {
        const source = p.relationAt(id).does.source;
        const facts = p.sourceAt(source.id).facts orelse return std.math.maxInt(u64);
        const rows = facts.rows orelse return std.math.maxInt(u64);
        var bytes: u64 = 0;
        for (source.columns) |slot| if (slot.physical()) |column| {
            const own = column.id.index();
            if (own >= facts.unpacked.len) return std.math.maxInt(u64);
            bytes +|= @max(rows *| 2, facts.unpacked[own] orelse return std.math.maxInt(u64));
        };
        return bytes;
    }

    fn heldOf(arena: std.mem.Allocator, left: []const usize, out: []const usize) ![]usize {
        const held = try arena.alloc(usize, out.len);
        for (held, out) |*one, slot| one.* = left[slot];
        return held;
    }

    /// Whether join `next` looks for the same columns of the same rows as join `id`, its left side.
    fn sameKeys(p: *const Planner, next: c.RelationId, id: c.RelationId) bool {
        const its = p.relationAt(next).does.join.left_keys;
        const join = p.relationAt(id).does.join;
        if (its.len != join.left_keys.len) return false;
        return for (its, join.left_keys) |one, other| {
            const x, const y = .{ p.programs.of(one).does, p.programs.of(other).does };
            if (x != .column or y != .column or join.out.?[x.column] != y.column) break false;
        } else true;
    }

    /// How to count for each row of the left side of `join` what `grouping` asks. Null if one group can have several of
    /// them although no two have the same keys, or if it asks for anything else. A DOUBLE has two zeros that are one
    /// key.
    fn countOf(p: *const Planner, grouping: c.Grouping, join: c.Join, width: usize) !@FieldType(Turn, "counts") {
        const keys = try p.arena.alloc(usize, grouping.keys.len);
        for (keys, grouping.keys) |*slot, key| {
            const program = p.programs.of(key);
            if (program.does != .column or program.field.lane() == .double) return null;
            slot.* = join.out.?[program.does.column];
            if (slot.* >= width) return null;
        }
        for (join.left_keys) |key| {
            const program = p.programs.of(key);
            if (program.does != .column or std.mem.indexOfScalar(usize, keys, program.does.column) == null) return null;
        }
        const of = try p.arena.alloc(?usize, grouping.calls.len);
        for (of, grouping.calls) |*column, call| {
            if (call.kind != .count or call.distinct or call.filter != null) return null;
            column.* = null;
            const program = p.programs.of(call.arg orelse continue);
            if (program.does != .column) return null;
            const slot = join.out.?[program.does.column];
            if (slot < width) return null;
            column.* = slot - width;
        }
        return .{ .keys = keys, .of = of };
    }

    /// The phase that seals the left rows of these joins, unless there are too many.
    fn holdLeft(p: *Planner, turn: *Turn, from: []const Draft) !void {
        const keys = p.relationAt(turn.joins[0].id).does.join.left_keys;
        var holds: std.ArrayList(usize) = .empty;
        for (turn.needed, 0..) |one, slot| if (one) try holds.append(p.arena, slot);
        // How many rows the read passes, if it is one. What is joined to them hardly makes them more.
        var come: u64 = 0;
        if (from.len == 1) if (p.readOf(from[0])) |its| if (p.sourceAt(its.op.read.source).facts) |facts| {
            // Of the others the footers can't say anything yet.
            var cuts: std.ArrayList(c.Cut) = .empty;
            for (its.op.read.cuts) |cut| if (cut == .column) try cuts.append(p.arena, cut);
            if (try facts.left(cuts.items)) |left| come = left.most;
            // Wherever as many rows lie next to each other as may be held, one of these is among them.
            if (come > turn.most) its.op.read.sampled = @intCast(@max(16, come / turn.most +| 1));
        };
        turn.held = try p.phase(from, turn.base, &.{}, .{ .build = .{
            .keys = keys,
            .holds = holds.items,
            .key_slots = try p.slotsOf(keys, turn.needed),
            .once = turn.counts != null,
            .most = .{
                .rows = turn.most,
                .share = if (come > turn.most) .{ .shown = turn.shownOf(come), .part = turn.most, .of = come } else null,
            },
        } });
    }

    /// If the held rows are only some of their table's, most of the right ones `from` may belong to none. Then the read had
    /// better ask before it decodes the rest of them. No footer has a say in that, as none has in the usual way.
    fn askHeld(p: *Planner, turn: *const Turn, right: c.RelationId, keys: []const c.ProgramId, from: []Draft) !bool {
        if (!p.leavesOut(turn.base)) return false;
        const own = try p.columnsIn(keys, null) orelse return false;
        try p.askWith(from, right, own, turn.held, turn.base);
        return true;
    }

    /// Join `id`, whatever its left side is by now.
    fn beginJoin(p: *Planner, id: c.RelationId, frames: *std.ArrayList(Frame)) !void {
        try frames.append(p.arena, .{ .finish_join = id });
        try frames.append(p.arena, .{ .visit = p.relationAt(id).inputs[0] });
        // Its other side comes first, since the reads of this one can already keep to its keys.
        try frames.append(p.arena, .{ .hold = id });
    }

    /// The phase in which the right rows `from` of one of these joins come by.
    fn markBy(p: *Planner, turn: *Turn, n: usize, from: []Draft) !c.StepId {
        const one = turn.joins[n];
        const join = p.relationAt(one.id).does.join;
        const right = p.relationAt(one.id).inputs[1];
        if (!try p.askHeld(turn, right, join.right_keys, from) and join.right_keys.len == 1)
            for (from) |draft| try p.looksUp(draft, right, join.right_keys[0]);

        const inputs = if (turn.after) |after| try p.arena.dupe(c.StepId, &.{ turn.held, after.step }) else &.{turn.held};
        const last = turn.joins[turn.joins.len - 1];
        const done = try p.phase(from, turn.id, inputs, .{ .marks = .{
            .held = .{ .step = turn.held },
            .keys = join.right_keys,
            .also = join.residual,
            .reads = if (join.residual) |residual| p.programs.of(residual).reads else &.{},
            .left = one.left,
            .does = if (turn.counts) |its| .{ .count = its } else .{ .keep = .{
                .there = join.kind == .semi,
                .out = try heldOf(p.arena, last.left, p.relationAt(last.id).does.join.out.?),
                .after = turn.after,
            } },
        } });
        turn.after = .{ .step = done };
        return done;
    }

    fn whenOf(kind: c.Join.Kind) c.ProbePlan.When {
        return switch (kind) {
            .semi => .there,
            .anti => .not_there,
            .not_in => .not_in,
            .inner, .left => unreachable,
        };
    }

    /// Between which values the only key of `id` lies, if it is a source's whole number and a bit for each value in
    /// between takes little next to reading that source: no more than a byte for each of its rows, or 1 MiB. How many
    /// rows a condition leaves isn't known by now, so the keys themselves may well take less.
    fn spanOf(p: *const Planner, id: c.RelationId, keys: []const c.ProgramId) !?c.KeysPlan.Span {
        if (p.scan_all or keys.len != 1) return null;
        const its = try p.boundsOf(id, keys[0]) orelse return null;
        return if (bitsOf(its.span) <= @max(1 << 20, its.rows)) its.span else null;
    }

    /// The same for groups that are nothing but such a key. They take little themselves if few of the values come. That
    /// shows in how many bytes the column has, and the bits may take a part of them: with 1000 values far apart in 4
    /// million rows that was a tenth more time at most, with an eighth instead half as much again.
    fn numbersOf(p: *const Planner, id: c.RelationId, keys: []const c.ProgramId) !@FieldType(c.GroupPlan, "numbers") {
        if (p.scan_all or keys.len != 1) return null;
        const its = try p.boundsOf(id, keys[0]) orelse return null;
        // What lies packed can take next to nothing, and each value is still work.
        const bytes = @max(its.rows *| 2, its.unpacked orelse return null);
        const bits = bitsOf(its.span);
        if (bits <= 64 << 10) return .{ .span = its.span };
        if (bits > bytes / 16) return null;
        // The same part of what the rows that are left take.
        return .{ .span = its.span, .rows = std.math.lossyCast(u64, @as(u128, its.rows) * bits * 16 / bytes) };
    }

    /// How many bytes a bit for each value takes, or too many if there are none.
    fn bitsOf(span: c.KeysPlan.Span) u64 {
        return if (span.lo > span.hi) std.math.maxInt(u64) else @as(u64, @bitCast(span.hi -% span.lo)) / 8;
    }

    /// Where groups that HAVING doesn't want can go before all rows are there (`GroupPlan.having`), the first attempt
    /// does so, but for the ones that turn joins. If such a group comes back, that proof has failed, and all rows are
    /// read again, so no other attempt may come between. The quicker form leads to the usual one then. In front of the
    /// usual one goes a copy of it that differs in nothing else.
    fn leaveGroupsOut(p: *Planner, all: *Planned, usual: Way, rereads: bool) !void {
        const attempts = &all.attempts;
        for (all.ways.items, 0..) |way, i| {
            if (way.turns != .no) continue;
            const quicker = if (p.bound.quicker) |root| way.root == root else false;
            if (attempts.items[i].budget.fixed or !quicker and !(rereads and std.meta.eql(way, usual))) return;
            p.root = way.root;
            p.scalars = p.bound.scalars;
            p.count();
            var one = attempts.items[i];
            for (one.steps) |its| {
                if (its.op == .group and p.askedOf(its.relation, &its.op.group) != null) break;
            } else return;
            // As much at every limit, though not every limit begins with the same one (`appendFree`).
            var most: usize = 0;
            for (attempts.items) |other| most = @max(most, other.steps.len);
            const steps = (try p.arena.alloc(c.Step, most))[0..one.steps.len];
            for (steps, one.steps) |*its, before| {
                its.* = before;
                if (its.op == .group) its.op.group.having = p.askedOf(before.relation, &before.op.group);
            }
            one.steps = steps;
            if (quicker) {
                attempts.items[i] = one;
            } else {
                var its = way;
                its.leaves_out = true;
                try all.ways.insert(p.arena, i, its);
                try attempts.insert(p.arena, i, one);
                all.usually += 1;
            }
            return;
        }
    }

    /// What the only reader of a group step asks, if the step can leave out groups by it: only if its rows may find
    /// their groups by the row before (`runs.zig`), and nothing can fail.
    fn askedOf(p: *const Planner, id: c.RelationId, plan: *const c.GroupPlan) ?c.ProgramId {
        if (plan.apart == null or plan.keys.len != 1 or plan.purpose != .answers or plan.order == .kept) return null;
        // Who only counts a row group doesn't say which keys it has.
        if (plan.counts.len > 0 or plan.few != null or plan.only != null or p.readers[id.index()] != 1) return null;
        for (plan.totals) |total| if (total.distinct != null) return null;
        for (plan.answers) |answer| {
            const plain = switch (plan.totals[answer.of].keep) {
                .count, .int, .double, .min_int, .max_int, .min_double, .max_double => true,
                else => false,
            };
            if (!plain or answer.as != .itself and answer.as != .mean) return null;
        }
        const filter = for (p.bound.relations, p.readers) |reader, n| {
            if (n == 0 or reader.does != .rows or reader.inputs[0] != id) continue;
            break reader.does.rows.filter orelse return null;
        } else return null;
        // What a subquery comes to may not be there yet.
        return if (p.programs.canFail(filter) or p.programs.of(filter).scalars.len > 0) null else filter;
    }

    /// See `GroupPlan.apart`.
    fn keysApart(p: *const Planner, under: c.RelationId, keys: []const c.ProgramId) !?u64 {
        if (p.scan_all or p.fixed or keys.len != 1) return null;
        const facts, const column = p.storedAs(under, keys[0]) orelse return null;
        const its = try facts.column(.of(column));
        return if (its.apart) its.distinct_upper else null;
    }

    fn arm(p: *Planner, from: c.StepId) ![]Draft {
        const one = try p.arena.alloc(Draft, 1);
        one[0] = .{ .read = from };
        return one;
    }

    /// A read of the whole source `id`. While the steps above it are planned, `narrow`, `settle` and `onlyTop`
    /// add what it can leave out.
    fn read(p: *Planner, id: c.RelationId) !c.StepId {
        const source = p.relationAt(id).does.source;
        return p.step(id, &.{}, .{ .read = .{
            .source = source.id,
            .pruning = if (p.scan_all) .none else source.pruning,
            .columns = source.columns,
            .window = if (!p.sourceAt(source.id).remote) .{} else if (p.fixed and !p.fixed_ahead) .{
                .segments = 1,
                .bytes = least_ahead_bytes,
            } else p.fromAfar(),
        } });
    }

    fn readsFar(p: *const Planner) bool {
        return for (p.bound.sources) |one| {
            if (one.remote) break true;
        } else false;
    }

    /// How a source is read that is far away, unless it's one of the last attempts. All connections are busy as long as
    /// the memory for that is there. The less there is, the smaller the parts.
    fn fromAfar(p: *const Planner) c.Window {
        const memory = @min(p.peak, p.far.memory);
        const usual = @max(memory / 4, @min(memory / 2, small_window));
        const bytes = p.far.window orelse @max(usual, least_ahead_bytes);
        // Each takes some memory of its own too.
        const useful = @max(least_requests, bytes / least_part);
        const jobs = if (p.far.exactly) p.far.requests else @min(p.far.requests, useful);
        return .{
            .bytes = bytes,
            .segments = p.workers +| jobs,
            .jobs = jobs,
            .part = std.math.clamp(bytes / jobs, least_part, most_part),
        };
    }

    /// Run `from` into the step `op`, which holds all it is given or, in the last phase, hands it out.
    fn phase(p: *Planner, from: []const Draft, id: c.RelationId, inputs: []const c.StepId, op: c.Step.Op) !c.StepId {
        const keeper = try p.step(id, inputs, op);
        try p.anyOrder(from, op);
        const list = try p.arena.alloc(c.Arm, from.len);
        for (list, from) |*one, draft| one.* = .{ .read = draft.read, .steps = draft.steps.items };
        // Parquet is encoded by whoever has time, so there it doesn't matter how many can read. If rows are left out by
        // their number, one worker writes them.
        const writes = p.copies and op == .limit and op.limit.limit == null and op.limit.offset == 0;
        try p.phases.append(p.arena, .{ .arms = list, .into = keeper, .workers = p.worth(from, writes) });
        return keeper;
    }

    /// Tell the groups that `op` reads if it doesn't need them in order. Then they needn't be numbered, nor even all be
    /// made before the first ones are read. But so it must not matter which of them comes first and fails.
    fn anyOrder(p: *Planner, from: []const Draft, op: c.Step.Op) !void {
        if (from.len != 1) return;
        const read_ = p.stepAt(from[0].read);
        if (read_.op != .group or p.readers[read_.relation.index()] != 1) return;
        const plan = &read_.op.group;
        if (plan.purpose != .answers or plan.keys.len == 0 or (plan.loop != .general and plan.loop != .coded)) return;
        // Which column of the reader's input is which key of the groups, as far as that is one.
        var slots: ?[]const c.ProgramId = null;
        for (from[0].steps.items) |id| {
            const one = p.stepAt(id).op;
            if (one != .rows or p.canFail(one)) return;
            const project = one.rows.project orelse continue;
            // Through more than one list only the order is lost, not the rows. So nobody follows a key through two.
            slots = if (slots == null) project else &.{};
        }
        plan.order = switch (op) {
            .group => |group| order: {
                if ((group.loop != .general and group.loop != .coded) or p.planCanFail(group)) return;
                for (group.keys) |key| if (p.programs.canFail(key)) return;
                for (group.totals) |total| if (minds(total.keep)) return;
                // The groups made of these begin where the first of them did.
                break :order if (group.keys.len > 0) .told else .any;
            },
            .sort => |sort| order: {
                if (sort.keys.len == 0) return;
                for (sort.keys) |key| if (p.programs.canFail(key.expr)) return;
                const by = try p.arena.alloc(c.ProgramId, sort.keys.len);
                for (by, sort.keys) |*one, key| one.* = key.expr;
                if (p.tellApart(by, slots, plan.keys.len)) break :order .any;
                // Groups that are equal in all that is sorted by stay in the order they appeared in.
                if (sort.inPlace()) return;
                break :order .told;
            },
            .keys => |set| order: {
                for (set.keys) |key| if (p.programs.canFail(key)) return;
                break :order .any;
            },
            .build => |build| order: {
                if (build.most.rows != null) return; // these go on in their order
                for (build.keys) |key| if (p.programs.canFail(key)) return;
                // Rows with the same keys are handed out in the order they came. But here no two have the same.
                if (!p.tellApart(build.keys, slots, plan.keys.len)) return;
                break :order .any;
            },
            else => return,
        };
        plan.passes = switch (op) {
            .group => |group| group.keys.len == 0 and for (group.totals) |total| {
                if (total.distinct != null) break false;
            } else true,
            .sort => |sort| !sort.inPlace() and sort.limit.? +| sort.offset <= rows_at_once,
            else => false,
        };
        if (plan.order == .any) try p.nobodyAsks(from[0].read);
        if (op == .group and plan.keys.len == 1 and p.leavesNull(op.group, slots)) for (p.phases.items) |one| {
            if (one.into != from[0].read) continue;
            for (one.arms) |arm_| {
                const below = p.stepAt(arm_.read);
                if (below.op == .read and below.op.read.which == .all) below.op.read.which = .but_null;
            }
        };
    }

    /// Whether `group` makes nothing of a row where the first column of its reader's input is NULL.
    fn leavesNull(p: *const Planner, group: c.GroupPlan, slots: ?[]const c.ProgramId) bool {
        if (group.keys.len > 0) return false;
        return for (group.totals) |total| {
            var id = total.arg orelse break false;
            if (total.filter != null or total.arg2 != null) break false;
            if (slots) |list| {
                const does = p.programs.of(id).does;
                if (does != .column or does.column >= list.len) break false;
                id = list[does.column];
            }
            const does = p.programs.of(id).does;
            if (does != .column or does.column != 0) break false;
            switch (total.keep) {
                .count, .int, .wide, .double => {},
                .min_int, .max_int, .min_wide, .max_wide, .min_double, .max_double => {},
                .min_bool, .max_bool, .min_bytes, .max_bytes => {},
                else => break false,
            }
        } else true;
    }

    /// Whether all of the `width` keys of some groups are among `by`, so that no two groups have the same values there.
    /// `slots`: which columns of the groups those are that the reader has, if they aren't the same.
    fn tellApart(p: *const Planner, by: []const c.ProgramId, slots: ?[]const c.ProgramId, width: usize) bool {
        return for (0..width) |key| {
            for (by) |one| {
                const program = p.programs.of(one);
                if (program.does != .column) continue;
                const slot = program.does.column;
                const list = slots orelse if (slot == key) break else continue;
                if (slot >= list.len) continue;
                const below = p.programs.of(list[slot]);
                if (below.does == .column and below.does.column == key) break;
            } else break false;
        } else true;
    }

    /// Nobody asks where the groups of `id` begin, so neither do these ask those they are made of.
    fn nobodyAsks(p: *Planner, id: c.StepId) !void {
        const plan = &p.stepAt(id).op.group;
        if (plan_check.needsNoPlaces(p.programs, plan.*))
            plan.numbers = try p.numbersOf(p.relationAt(p.stepAt(id).relation).inputs[0], plan.keys);
        const made = for (p.phases.items) |one| {
            if (one.into == id) break one;
        } else return;
        for (made.arms) |arm_| {
            const below = p.stepAt(arm_.read);
            const common = plan.numbers != null and below.op == .read and below.op.read.which != .none;
            if (common) below.op.read.which_in_common = true;
            if (below.op == .read and below.op.read.counts == .places and below.op.read.filter == null and
                plan_check.needsNoPlaces(p.programs, plan.*)) below.op.read.counts = .times;
            if (below.op != .group or below.op.group.order != .told) continue;
            below.op.group.order = .any;
            try p.nobodyAsks(arm_.read);
        }
    }

    /// Whether a total depends on the order its values come in. Sums of doubles don't: they are exact until the end.
    fn minds(keep: @FieldType(c.Total, "keep")) bool {
        return switch (keep) {
            .count, .int, .wide, .double => false,
            .min_int, .max_int, .min_wide, .max_wide, .min_double, .max_double => false,
            .min_bool, .max_bool, .min_bytes, .max_bytes => false,
            .arg_min, .arg_max => true, // of rows with the same extreme, the first one's argument
            .text_list => true, // one after the other
            else => true, // nobody has shown yet that these don't
        };
    }

    fn planCanFail(p: *const Planner, plan: c.GroupPlan) bool {
        for (plan.totals) |total| {
            if (total.filter) |filter| if (p.programs.canFail(filter)) return true;
            if (total.arg) |arg| if (p.programs.canFail(arg)) return true;
            if (total.arg2) |arg2| if (p.programs.canFail(arg2)) return true;
        }
        return false;
    }

    /// How many workers a phase's reads of files are worth: as many as the arm with the most, since one arm follows
    /// another. What the footers don't say limits nothing. `helped`: a worker without a segment has something to do too.
    fn worth(p: *const Planner, from: []const Draft, helped: bool) usize {
        if (p.all_workers) return std.math.maxInt(usize);
        // Unfiltered same-codec raw copy needs no decoding, recompression, or Bloom building, and Remote's HTTP pumps
        // (`fromAfar` -> `window.jobs`) run independently of `phase.workers`. Keeping one worker preserves remote fetch
        // concurrency while avoiding out-of-order staging through `parquet_keeper` on local and remote copies alike.
        if (!p.recompresses and !p.encodes and from.len == 1) if (p.stepAt(from[0].read).op == .read) {
            const plan = p.stepAt(from[0].read).op.read;
            const source = p.sourceAt(plan.source);
            const filterless = for (from[0].steps.items) |sid| {
                const op = p.stepAt(sid).op;
                if (op != .rows or op.rows.filter != null) break false;
            } else true;
            if (filterless and plan.mode == .raw and plan.filter == null and plan.cuts.len == 0 and source.copies_all) {
                return 1;
            }
        };
        var most: usize = 1;
        for (from) |one| {
            const plan = switch (p.stepAt(one.read).op) {
                .read => |plan| plan,
                else => continue,
            };
            const facts: c.Facts = p.sourceAt(plan.source).facts orelse .{};
            const exact: ?u64 = if (plan.first_rows) |limit| switch (limit) {
                .about => continue, // so few rows aren't worth a second worker
                .exact => |n| n,
            } else null;
            const bytes = p.bytesOf(plan.source, plan.columns, exact);
            var segments = if (plan.divides()) facts.pieces orelse facts.segments else facts.segments;
            if (exact) |n| if (facts.rows) |all| if (segments) |*s| {
                s.* = scaleCount(s.*, n, all);
            };
            most = @max(most, c.workersFor(if (helped) null else segments, bytes));
        }
        return most;
    }

    /// About how much these columns of a source take once they are decoded, or for the first `limit` rows of it.
    fn bytesOf(p: *const Planner, id: c.SourceId, columns: []const c.ReadSlot, limit: ?u64) ?u64 {
        const source = p.sourceAt(id);
        const facts: c.Facts = source.facts orelse .{};
        var known: u64 = 0;
        const total = for (columns) |slot| {
            const own = slot.physical() orelse continue;
            if (own.wants == .group) continue; // read along with a column below it
            const column = own.id.index();
            const unpacked = if (column < facts.unpacked.len) facts.unpacked[column] else null;
            const lane: c.Lane = if (own.wants == .value) source.schema[column].lane() else .boolean;
            known +|= @max(unpacked orelse break null, (facts.rows orelse 0) *| lane.width());
        } else known;
        const all = total orelse return null;
        if (limit) |n| if (facts.rows) |rows| if (rows > 0 and n < rows) {
            return @intCast((@as(u128, all) * n + rows - 1) / rows);
        };
        return all;
    }

    fn scaleCount(total: u64, part: u64, whole_rows: u64) u64 {
        if (whole_rows == 0 or part >= whole_rows) return total;
        return @max(1, @as(u64, @intCast((@as(u128, total) * part + whole_rows - 1) / whole_rows)));
    }

    /// How many rows and segments these read from files, or null if one doesn't say.
    fn sizeOf(p: *const Planner, from: []const Draft) @FieldType(c.GroupPlan, "size") {
        var rows: u64 = 0;
        var segments: u64 = 0;
        for (from) |one| {
            const read_ = p.stepAt(one.read).op;
            if (read_ != .read) return null;
            const facts = p.sourceAt(read_.read.source).facts orelse return null;
            const all = facts.rows orelse return null;
            var its = all;
            var segs = facts.segments orelse return null;
            if (read_.read.first_rows) |limit| if (limit == .exact and limit.exact < all) {
                its = limit.exact;
                segs = scaleCount(segs, its, all);
            };
            rows +|= its;
            segments +|= segs;
        }
        return .{ .rows = rows, .segments = segments };
    }

    fn step(p: *Planner, id: c.RelationId, inputs: []const c.StepId, op: c.Step.Op) !c.StepId {
        const CollectScalars = struct {
            p: *const Planner,
            out: *std.ArrayList(c.StepId),
            pub fn call(ctx: *@This(), pid: c.ProgramId, _: Programs.ProgramUse) !void {
                for (ctx.p.programs.of(pid).scalars) |sid| {
                    const step_id = ctx.p.scalar_steps[sid.index()] orelse return error.MissingScalarProducer;
                    if (std.mem.indexOfScalar(c.StepId, ctx.out.items, step_id) == null) {
                        try ctx.out.append(ctx.p.arena, step_id);
                    }
                }
            }
        };
        var all_inputs: std.ArrayList(c.StepId) = .empty;
        try all_inputs.appendSlice(p.arena, inputs);
        var collector: CollectScalars = .{ .p = p, .out = &all_inputs };
        if (op != .read) try Programs.forEachStepProgram(op, &collector);
        try p.steps.append(p.arena, .{
            .relation = id,
            .inputs = all_inputs.items,
            .schema = p.relationAt(id).schema,
            .op = op,
        });
        return .of(p.steps.items.len - 1);
    }

    fn sourceAt(p: *const Planner, id: c.SourceId) c.Source {
        return p.bound.sources[id.index()];
    }

    fn relationAt(p: *const Planner, id: c.RelationId) c.Bound.Relation {
        return p.bound.relations[id.index()];
    }

    fn stepAt(p: *const Planner, id: c.StepId) *c.Step {
        return &p.steps.items[id.index()];
    }

    /// The read that an arm begins with, for whoever wants to tell it what is needed further up. Null if it isn't told.
    fn readOf(p: *const Planner, one: Draft) ?*c.Step {
        const target = p.stepAt(one.read);
        return if (target.op == .read and !one.again) target else null;
    }

    // ---- reading less ----

    /// Column `slot` of relation `id`, if it is a source's column passed on, and rows come from that one place.
    fn origin(p: *const Planner, id: c.RelationId, slot: usize) ?Origin {
        const place, const joined = p.passedOn(id, slot) orelse return null;
        return if (joined) null else place;
    }

    /// Column `slot` of relation `id`, if it is a source's column passed on, and whether that is one that was joined to
    /// the rows. Then a row of it can come any number of times, or not at all.
    fn passedOn(p: *const Planner, id_: c.RelationId, slot_: usize) ?struct { Origin, bool } {
        var id = id_;
        var slot = slot_;
        var joined = false;
        // What others have made has no column of a file that could be read here.
        while (p.borrowed != id) {
            const relation = p.relationAt(id);
            switch (relation.does) {
                .source => |source| return .{ .{ .relation = id, .slot = source.columns[slot] }, joined },
                .rows => |rows| {
                    if (rows.project) |proj| {
                        const program = p.programs.of(proj[slot]);
                        if (program.does != .column) return null;
                        slot = program.does.column;
                    }
                    id = relation.inputs[0];
                },
                .join => {
                    const width = p.relationAt(relation.inputs[0]).schema.len;
                    const at = relation.does.join.out.?[slot];
                    const right = at >= width;
                    joined = joined or right;
                    id = relation.inputs[@intFromBool(right)];
                    slot = if (right) at - width else at;
                },
                else => return null,
            }
        }
        return null;
    }

    /// Rows of relation `id` that can't meet these demands are of no use to anyone. Tell the reads they come from, and
    /// return whether each of them was told all. `or_too`: also what an OR demands, whose other side nobody works out
    /// for a row that is left out.
    fn narrow(p: *Planner, from: []const Draft, id: c.RelationId, demands: Programs.Demands, or_too: bool) !bool {
        const asked = demands.list.items.len + demands.disj.items.len + demands.scalars.items.len;
        var all = from.len > 0;
        for (from) |one| {
            const target = p.readOf(one);
            if (target == null or p.canHaveFailed(one)) {
                all = false;
                continue;
            }
            const plan = &target.?.op.read;
            // All in one list, since a condition can have thousands of parts.
            var cuts: std.ArrayList(c.Cut) = try .initCapacity(p.arena, plan.cuts.len + asked);
            cuts.appendSliceAssumeCapacity(plan.cuts);
            for (demands.list.items) |d| {
                if (d.from_or and !or_too) continue;
                cuts.appendAssumeCapacity(p.cutOf(id, target.?.relation, d) orelse continue);
            }
            if (or_too) for (demands.disj.items) |branches| {
                cuts.appendAssumeCapacity(try p.anyOf(id, target.?.relation, branches, &all) orelse continue);
            };
            for (demands.scalars.items) |d| {
                const producer = p.scalar_steps[d.scalar.index()] orelse return error.MissingScalarProducer;
                const own = p.columnOf(id, target.?.relation, d.slot) orelse continue;
                cuts.appendAssumeCapacity(.{ .scalar_cmp = .{ .producer = producer, .column = own, .op = d.op } });
                if (std.mem.indexOfScalar(c.StepId, target.?.inputs, producer) == null) {
                    target.?.inputs = try std.mem.concat(p.arena, c.StepId, &.{ target.?.inputs, &.{producer} });
                }
            }
            if (cuts.items.len < plan.cuts.len + asked) all = false;
            plan.cuts = cuts.items;
        }
        return all;
    }

    /// The column that the read of relation `from` gets for `slot` of relation `id`, if it is one of its file.
    fn columnOf(p: *const Planner, id: c.RelationId, from: c.RelationId, slot: usize) ?c.ColumnId {
        const place = p.origin(id, slot) orelse return null;
        if (place.relation != from) return null;
        return (place.slot.physical() orelse return null).id;
    }

    fn cutOf(p: *const Planner, id: c.RelationId, from: c.RelationId, d: Programs.Demand) ?c.Cut {
        const own = p.columnOf(id, from, d.slot) orelse return null;
        return .{ .column = .{
            .id = own,
            .set = d.set,
            .keep_null = d.keep_null,
            .stored_keys = d.stored_keys,
        } };
    }

    /// The cut that says these sides of an OR. Nothing can be said if one side has no demand on this read. If a side has
    /// others too, the cut leaves out fewer rows than the OR, and `all` becomes false.
    fn anyOf(p: *const Planner, id: c.RelationId, from: c.RelationId, sides: []const []const Programs.DemandNode, all: *bool) anyerror!?c.Cut {
        if (sides.len == 0) return null;
        const branches = try p.arena.alloc([]const c.Cut, sides.len);
        for (sides, branches) |side, *branch| {
            var cuts: std.ArrayList(c.Cut) = try .initCapacity(p.arena, side.len);
            for (side) |node| cuts.appendAssumeCapacity(switch (node) {
                .column => |d| p.cutOf(id, from, d),
                .any => |inner| try p.anyOf(id, from, inner, all),
            } orelse continue);
            if (cuts.items.len == 0) return null;
            if (cuts.items.len < side.len) all.* = false;
            branch.* = cuts.items;
        }
        return .{ .any = branches };
    }

    /// The same for rows whose column `slot` is none of the keys that the earlier step `held` will have sealed. `seen`:
    /// they have been found in this column before.
    fn narrowToKeys(p: *Planner, from: []const Draft, id: c.RelationId, slot: usize, held: c.StepId, seen: bool) !void {
        const place = p.origin(id, slot) orelse return;
        for (from) |one| {
            const target = p.readOf(one) orelse continue;
            if (target.relation != place.relation) continue;
            if (!seen and place.slot == .column and p.isApart(target.op.read.source, &.{place.slot.column.id})) continue;
            const cut: c.Cut = .{ .keys_of = .{ .producer = held, .seen = seen, .at = switch (place.slot) {
                .column => |own| .{ .column = own.id },
                .position => .position,
            } } };
            target.inputs = try std.mem.concat(p.arena, c.StepId, &.{ target.inputs, &.{held} });
            target.op.read.cuts = try std.mem.concat(p.arena, c.Cut, &.{ target.op.read.cuts, &.{cut} });
        }
    }

    /// See `apart`.
    fn isApart(p: *const Planner, source: c.SourceId, columns: []const c.ColumnId) bool {
        return for (p.apart.items) |its| {
            if (its.source == source and std.mem.eql(c.ColumnId, its.columns, columns)) break true;
        } else false;
    }

    /// Tell the read of `from` that it can ask for `keys`, columns of relation `id`, in place of the step `probe`.
    /// The other side would have `all` rows if none were left out.
    fn askEarly(
        p: *Planner,
        from: Draft,
        id: c.RelationId,
        keys: []const c.ProgramId,
        probe: c.StepId,
        all: ?u64,
        seen: bool,
    ) !void {
        const target = p.readOf(from) orelse return;
        const plan = &target.op.read;
        const columns = try p.arena.alloc(c.ColumnId, keys.len);
        for (columns, keys) |*column, key| {
            const program = p.programs.of(key);
            if (program.does != .column) return;
            const place = p.origin(id, program.does.column) orelse return;
            if (target.relation != place.relation) return;
            // Of positions the cut leaves nothing to ask.
            const own = place.slot.physical() orelse return;
            column.* = for (plan.columns) |slot| {
                if (slot.isValueOf(own.id)) break own.id;
            } else return;
        }
        if (!seen and p.isApart(plan.source, columns)) return;
        // The rows that a test drops have no other column read. But whether it is made goes by how many it has dropped, so
        // whether the query fails would too.
        for (plan.columns) |slot| if (slot.physical()) |own| {
            if (p.sourceAt(plan.source).canFail(own)) return;
        };
        const asks = &p.stepAt(probe).op.probe;
        if (asks.does == .keep) asks.does.keep.step = probe;
        const one_more: c.KeyTest = .{ .step = probe, .held = asks.held(), .columns = columns, .all = all, .seen = seen };
        plan.tests = try std.mem.concat(p.arena, c.KeyTest, &.{ plan.tests, &.{one_more} });
    }

    /// Whether it is worth asking for the keys of join `id` before the columns of its rows are read, and whether that
    /// can be: an inner or a SEMI JOIN whose other side has left something out. A key that fails there is the join's.
    fn sparesRows(p: *const Planner, id: c.RelationId) bool {
        const relation = p.relationAt(id);
        for (relation.does.join.right_keys) |key| if (p.programs.canFail(key)) return false;
        return p.asked[id.index()] or p.leavesOut(relation.inputs[1]);
    }

    /// How many rows a relation would have if no condition and no join left any out, by the footers. Null if they don't
    /// say, or if its rows are worked out from others.
    fn allOf(p: *const Planner, root: c.RelationId) ?u64 {
        var id = root;
        while (true) {
            const relation = p.relationAt(id);
            switch (relation.does) {
                .source => |source| return (p.sourceAt(source.id).facts orelse return null).rows,
                .rows, .sort, .join, .window => id = relation.inputs[0],
                .union_all, .group, .regroup => return null,
            }
        }
    }

    /// A join, and for each of its left keys the column of a right side that is the same wherever rows meet.
    /// One that is further out comes before in any case, unless the one that asks is brought forward.
    const Ask = struct { join: c.RelationId, slots: []const usize, further_out: bool };

    /// See `asks`, `far_from_less` and `has_less`. This goes by the query alone, as `leavesOut` does.
    fn findAsks(p: *Planner) !void {
        const asks = try p.arena.alloc([]const Ask, p.bound.relations.len);
        @memset(asks, &.{});
        p.asks = asks;
        p.also_in = try p.arena.alloc([]const c.RelationId, p.bound.relations.len);
        @memset(p.also_in, &.{});
        p.far_from_less = try p.arena.alloc(usize, p.bound.relations.len);
        const never = std.math.maxInt(usize);
        @memset(p.far_from_less, never);
        p.has_less = try p.arena.alloc(bool, p.bound.relations.len);
        @memset(p.has_less, false);
        p.looked_at = try p.arena.alloc(bool, p.bound.relations.len);
        @memset(p.looked_at, false);
        // The form for keys that can fail asks in other places, and the two have to leave out the same.
        if (p.scan_all or p.bound.on_pairs != null) return;
        // Whoever starts at groups that others have made joins nothing.
        if (p.borrowed != null) return;
        for (p.bound.relations, asks, p.far_from_less, p.readers, 0..) |relation, *its, *far, readers, i| {
            if (relation.does != .join or readers == 0) continue;
            its.* = try p.asksOf(.of(i));
            if (p.leavesOut(relation.inputs[1])) far.* = 0;
        }
        // Whoever reads a relation comes after it.
        var at = asks.len;
        while (at > 0) {
            at -= 1;
            p.has_less[at] = p.far_from_less[at] == 0 or for (asks[at]) |ask| {
                if (ask.further_out and p.has_less[ask.join.index()]) break true;
            } else false;
        }
        var near: usize = 0;
        var more = true;
        while (more) : (near += 1) {
            more = false;
            for (asks, p.far_from_less) |its, *far| if (far.* == never) for (its) |ask| {
                if (p.far_from_less[ask.join.index()] != near) continue;
                far.* = near + 1;
                more = true;
                break;
            };
        }
    }

    /// Join `id` is to hold the rows of its right side, and some of those may be of no use to anyone:
    ///
    /// - A join further out may drop all that they are joined into. Only errors have to be watched. A row that isn't held
    ///   can't fail further out, so nothing may be able to between here and there.
    /// - A join further in may leave no left row that they could meet, if both go by the same key. This is only worth it
    ///   if the right side has all rows of its files.
    ///
    /// All joins stay where they are. So this has no say in how often a row goes out or in which order, and in what a
    /// footer is believed neither: the rows are asked.
    fn asksOf(p: *Planner, id: c.RelationId) ![]const Ask {
        const relation = p.relationAt(id);
        const join = relation.does.join;
        if (!join.rightMayLoseRows() or p.programs.joinCanFail(join)) return &.{};
        // What is read once more for the last rows has to show all rows that it has for them (`last_rows.zig`).
        const own = p.relationAt(relation.inputs[1]).does;
        if (own == .join and own.join.again) return &.{};
        var asks: std.ArrayList(Ask) = .empty;
        const width = p.relationAt(relation.inputs[0]).schema.len;
        // For each column of the relation at hand the one of the right side that it is. A left key is the right one too.
        const in = try p.arena.alloc(?usize, width);
        @memset(in, null);
        for (join.left_keys, join.right_keys) |left, right| if (p.sameColumns(left, right)) |pair| {
            in[pair[0]] = pair[1];
        };
        const out = try p.arena.alloc(?usize, relation.schema.len);
        for (out, join.out.?) |*column, slot| column.* = if (slot < width) in[slot] else slot - width;
        try p.asksFurtherOut(id, out, &asks);
        if (!p.leavesOut(relation.inputs[1])) try p.asksFurtherIn(relation.inputs[0], in, &asks);
        return asks.items;
    }

    fn asksFurtherOut(p: *Planner, id: c.RelationId, first: []const ?usize, asks: *std.ArrayList(Ask)) !void {
        var at = id;
        var columns = first;
        while (p.reader[at.index()]) |next| : (at = next) {
            const relation = p.relationAt(next);
            if (!anyOfThem(columns)) return;
            const passed = try p.arena.alloc(?usize, relation.schema.len);
            switch (relation.does) {
                .rows => |rows| {
                    if (rows.filter) |filter| if (p.programs.canFail(filter)) return;
                    const project = rows.project orelse continue;
                    for (passed, project) |*column, id_| {
                        if (p.programs.canFail(id_)) return;
                        const program = p.programs.of(id_);
                        column.* = if (program.does == .column) columns[program.does.column] else null;
                    }
                },
                .join => |join| {
                    if (relation.inputs[0] != at or p.programs.joinCanFail(join)) return;
                    if (p.turns == .yes and p.turned[next.index()] != null) return;
                    try p.addAsk(next, columns, true, asks);
                    for (passed, join.out.?) |*column, slot| column.* = if (slot < columns.len) columns[slot] else null;
                },
                else => return,
            }
            columns = passed;
        }
    }

    fn asksFurtherIn(p: *Planner, first: c.RelationId, those: []const ?usize, asks: *std.ArrayList(Ask)) !void {
        var at = first;
        var columns = those;
        while (p.readers[at.index()] == 1 and p.turned[at.index()] == null and anyOfThem(columns)) {
            const relation = p.relationAt(at);
            if (relation.does != .rows and relation.does != .join) return;
            const passed = try p.arena.alloc(?usize, p.relationAt(relation.inputs[0]).schema.len);
            @memset(passed, null);
            switch (relation.does) {
                .rows => |rows| if (rows.project) |project| {
                    for (project, columns) |id, column| {
                        const program = p.programs.of(id);
                        if (program.does == .column) passed[program.does.column] = column orelse continue;
                    }
                } else @memcpy(passed, columns),
                .join => |join| {
                    for (join.out.?, columns) |slot, column| {
                        const own = column orelse continue;
                        if (slot < passed.len) passed[slot] = own;
                        // A right key of a pair is the left one too.
                        if (slot >= passed.len and join.kind == .inner) for (join.left_keys, join.right_keys) |left, right| {
                            const pair = p.sameColumns(left, right) orelse continue;
                            if (pair[1] == slot - passed.len) passed[pair[0]] = own;
                        };
                    }
                    if (!p.programs.joinCanFail(join)) try p.addAsk(at, passed, false, asks);
                },
                else => unreachable,
            }
            at = relation.inputs[0];
            columns = passed;
        }
    }

    /// `columns`: for each column of the join's left side the one that it is of the right side that asks. Where a SEMI JOIN
    /// needs no more than keys, `semi_joins.askedFirst` has seen to it.
    fn addAsk(p: *Planner, id: c.RelationId, columns: []const ?usize, further_out: bool, asks: *std.ArrayList(Ask)) !void {
        const join = p.relationAt(id).does.join;
        if (join.kind != .inner and join.kind != .semi or join.asksOnlyForKeys()) return;
        const slots = try p.columnsIn(join.left_keys, columns) orelse return;
        try asks.append(p.arena, .{ .join = id, .slots = slots, .further_out = further_out });
    }

    /// Which columns `keys` are, or what those stand for in `columns`. Null if one is none.
    fn columnsIn(p: *const Planner, keys: []const c.ProgramId, columns: ?[]const ?usize) !?[]const usize {
        const slots = try p.arena.alloc(usize, keys.len);
        for (slots, keys) |*slot, key| {
            const program = p.programs.of(key);
            if (program.does != .column) return null;
            slot.* = if (columns) |those| those[program.does.column] orelse return null else program.does.column;
        }
        return slots;
    }

    fn anyOfThem(columns: []const ?usize) bool {
        return for (columns) |column| {
            if (column != null) break true;
        } else false;
    }

    /// The columns that these keys are, if they have the same type.
    fn sameColumns(p: *const Planner, left: c.ProgramId, right: c.ProgramId) ?[2]usize {
        const x, const y = .{ p.programs.of(left), p.programs.of(right) };
        if (x.does != .column or y.does != .column) return null;
        return if (std.meta.eql(x.field.meaning, y.field.meaning)) .{ x.does.column, y.does.column } else null;
    }

    /// Whether the right side of join `id` is held for left rows that are still to come. What `probes` says without
    /// `begun` is from an earlier time.
    fn isHeld(p: *const Planner, id: c.RelationId) bool {
        return p.begun[id.index()] and p.probes[id.index()] != null;
    }

    /// Whether the right side of join `id` can be held before those that would come before it. If two of them fail, the
    /// first one is in the message. And it must not have more rows for that: the ones further out that leave some of them
    /// out have to come first too.
    fn canComeFirst(p: *Planner, id: c.RelationId) !bool {
        var these: std.ArrayList(c.RelationId) = .empty;
        try these.append(p.arena, id);
        defer for (these.items) |one| {
            p.looked_at[one.index()] = false;
        };
        var n: usize = 0;
        while (n < these.items.len) : (n += 1) {
            const one = these.items[n];
            const relation = p.relationAt(one);
            const join = relation.does.join;
            // If it has begun it asks this one, directly or not, and can't wait for it.
            if (p.begun[one.index()] or p.turned[one.index()] != null or p.failing[relation.inputs[1].index()] or
                join.unique or join.again or join.complete) return false;
            for (p.asks[one.index()]) |ask| {
                const at = ask.join.index();
                if (!ask.further_out or !p.has_less[at] or p.isHeld(ask.join) or p.looked_at[at]) continue;
                p.looked_at[at] = true;
                try these.append(p.arena, ask.join);
            }
        }
        return true;
    }

    /// The rows `from` come from the right side of join `id`, which is about to hold them. Those that it can ask, and
    /// whose own right side is held by now, are asked before. The last one held comes first. It may have asked others by
    /// the same key, and those needn't be asked again.
    fn askFirst(p: *Planner, id: c.RelationId, from: []Draft) !void {
        const relation = p.relationAt(id);
        var held: std.ArrayList(Ask) = .empty;
        for (p.asks[id.index()]) |ask| {
            if (p.isHeld(ask.join) and (p.asked[ask.join.index()] or p.leavesOut(p.relationAt(ask.join).inputs[1]))) try held.append(p.arena, ask);
        }
        std.mem.sort(Ask, held.items, p, struct {
            fn heldAfter(planner: *const Planner, one: Ask, other: Ask) bool {
                return planner.probes[one.join.index()].?.held().index() > planner.probes[other.join.index()].?.held().index();
            }
        }.heldAfter);
        const keys = try p.columnsIn(relation.does.join.right_keys, null);
        var also_in: std.ArrayList(c.RelationId) = .empty;
        for (held.items, 0..) |ask, i| {
            const known = for (held.items[0..i]) |other| {
                const same = std.mem.eql(usize, other.slots, ask.slots);
                if (same and std.mem.indexOfScalar(c.RelationId, p.also_in[other.join.index()], ask.join) != null) break true;
            } else false;
            if (known) continue;
            try p.askWith(from, relation.inputs[1], ask.slots, p.probes[ask.join.index()].?.held(), p.relationAt(ask.join).inputs[1]);
            p.asked[id.index()] = true;
            if (keys == null or !std.mem.eql(usize, keys.?, ask.slots)) continue;
            try also_in.append(p.arena, ask.join);
            try also_in.appendSlice(p.arena, p.also_in[ask.join.index()]);
        }
        p.also_in[id.index()] = also_in.items;
    }

    /// Of the rows `from` of relation `id` only those go on whose columns `slots` are a key that `held` has too, which
    /// is `table`.
    fn askWith(p: *Planner, from: []Draft, id: c.RelationId, slots: []const usize, held: c.StepId, table: c.RelationId) !void {
        const schema = p.relationAt(id).schema;
        const own = try p.arena.alloc(c.ProgramId, slots.len);
        for (own, slots) |*one, slot| one.* = try p.programs.column(schema, slot);
        const out = try p.arena.alloc(c.ProbePlan.From, schema.len);
        for (out, 0..) |*column, slot| column.* = .{ .this = slot };
        for (from) |*one| {
            const asks = try p.step(id, &.{held}, .{ .probe = .{
                .keys = own,
                .does = .{ .keep = .{ .table = .{ .step = held }, .when = .there } },
                .out = out,
            } });
            if (!p.canHaveFailed(one.*)) try p.askEarly(one.*, id, own, asks, p.allOf(table), false);
            if (own.len == 1) try p.looksUp(one.*, id, own[0]);
            try one.steps.append(p.arena, asks);
        }
    }

    /// Whether something leaves out rows of a relation. A table with all rows of its file mostly has every key that is
    /// looked for, and then it isn't worth asking. This goes by the query alone, and not by sizes, by how it is planned
    /// or by how many rows there turned out to be: all attempts have to hold the same.
    fn leavesOut(p: *const Planner, root: c.RelationId) bool {
        var id = root;
        while (true) {
            const relation = p.relationAt(id);
            switch (relation.does) {
                .source => return false,
                .rows => |rows| if (rows.filter != null) return true,
                .sort => |sort| if (sort.limit != null) return true,
                .join => |join| switch (join.kind) {
                    .inner => if (p.asked[id.index()] or p.leavesOut(relation.inputs[1])) return true,
                    .left => {},
                    .semi, .anti, .not_in => return true,
                },
                .union_all => if (p.leavesOut(relation.inputs[1])) return true,
                .group, .regroup, .window => {},
            }
            id = relation.inputs[0];
        }
    }

    /// Tell the read `from` that a join looks up `key` of relation `id`, if that is one of its columns.
    fn looksUp(p: *Planner, from: Draft, id: c.RelationId, key: c.ProgramId) !void {
        const target = p.readOf(from) orelse return;
        const program = p.programs.of(key);
        if (program.does != .column) return;
        const place = p.origin(id, program.does.column) orelse return;
        if (target.relation != place.relation) return;
        const own = place.slot.physical() orelse return;
        const plan = &target.op.read;
        plan.looked_up = try std.mem.concat(p.arena, c.ColumnId, &.{ plan.looked_up, &.{own.id} });
    }

    /// Tell the read of source `id` the filter of `rows`, so that it can begin with the columns that the filter reads.
    /// If the filter is `implied`, it asks no more than the read's cuts do. Where the reader sees that a whole row group
    /// passes them, the filter has no work, and columns that only it reads need not be there.
    fn settle(p: *Planner, from: []const Draft, id: c.RelationId, rows: c.RowsPlan, implied: bool) !void {
        const relation = p.relationAt(id);
        if (relation.does != .source) return;
        const columns = relation.does.source.columns;
        const slots = p.programs.of(rows.filter.?).reads;
        const reads = try p.arena.alloc(c.ColumnId, slots.len);
        var only: std.ArrayList(c.ColumnId) = .empty;
        for (slots, reads) |slot, *column| {
            column.* = (columns[slot].physical() orelse return).id;
            const wanted = if (rows.project) |proj| for (proj) |program| {
                if (std.mem.indexOfScalar(usize, p.programs.of(program).reads, slot) != null) break true;
            } else false else true;
            if (!wanted) try only.append(p.arena, column.*);
        }
        const filter_scalars = p.programs.of(rows.filter.?).scalars;
        const parts = try p.programs.splitFilter(rows.filter.?);
        for (from) |one| {
            const target = p.stepAt(one.read);
            for (filter_scalars) |sid| {
                const producer = p.scalar_steps[sid.index()] orelse return error.MissingScalarProducer;
                if (std.mem.indexOfScalar(c.StepId, target.inputs, producer) == null) {
                    target.inputs = try std.mem.concat(p.arena, c.StepId, &.{ target.inputs, &.{producer} });
                }
            }
            target.op.read.filter = .{
                .program = rows.filter.?,
                .reads = reads,
                .only = only.items,
                .implied = implied,
                .by_rows = target.op.read.pruning != .full,
                .parts = parts,
            };
        }
    }

    // ---- quicker ways ----

    /// Which of these keys of relation `under` tell its groups apart if some tables have each key once. They have to be
    /// there while the groups are made, so all rows come straight from those joins.
    fn enoughFor(p: *const Planner, under: c.RelationId, keys: []const c.ProgramId, from: []const Draft) !?c.GroupPlan.Enough {
        const found = try enough.of(p.arena, p.bound, p.programs, under, keys) orelse return null;
        if (from.len == 0) return null; // LIMIT 0: no row, so no table that one goes through
        const once = try p.arena.alloc(c.Sealed(c.Matches), found.once.len);
        for (once, found.once) |*table, join| for (from, 0..) |one, i| {
            const held = for (one.steps.items) |sid| {
                const taken = p.stepAt(sid);
                if (taken.op == .probe and taken.relation == join) break taken.op.probe.does;
            } else return null;
            const its: c.Sealed(c.Matches) = switch (held) {
                .pair => |pair| pair.table,
                .keep, .keep_if => return null,
            };
            if (i > 0 and its.step != table.step) return null;
            table.* = its;
        };
        return .{ .keys = found.keys, .once = once };
    }

    /// How wide a total is kept goes by what is added, not by the type of the answer: SUM of an integer is an INT128.
    /// Totals with the same `(keep, arg, filter, distinct)` are shared across calls (e.g. SUM(x), COUNT(x), and AVG(x)).
    /// Without the `fields` of the input, no call is read from the total of another argument.
    fn grouped(arena: std.mem.Allocator, programs: *Programs, grouping: c.Grouping, fields: ?c.Schema, loop: c.GroupPlan.Loop) !c.GroupPlan {
        var totals: std.ArrayList(c.Total) = .empty;
        const answers = try arena.alloc(c.Answer, grouping.calls.len);
        const sources = if (fields) |of| try programs.sources(arena, of, grouping.calls) else null;
        for (answers, grouping.calls, 0..) |*answer, call, i| if (if (sources) |of| of[i] else null) |source| {
            const of = try addTotal(&totals, arena, .{ .keep = .int, .arg = source.arg, .filter = call.filter });
            const cnt = try addTotal(&totals, arena, .{ .keep = .count, .arg = source.arg, .filter = call.filter });
            answer.* = switch (call.kind) {
                .sum => .{ .of = of, .count = cnt, .plus = source.plus },
                .avg => .{ .of = of, .count = cnt, .plus = source.plus, .as = .mean },
                .avg_state_sum => .{ .of = of, .count = cnt, .plus = source.plus, .as = .double_sum },
                .avg_state_count => .{ .of = cnt },
                else => unreachable,
            };
        } else switch (call.kind) {
            .count => {
                const distinct_lane: ?c.Lane = if (call.distinct) blk: {
                    const arg_id = call.arg orelse return error.UnsupportedAggregate;
                    const arg_field = programs.of(arg_id).field;
                    if (arg_field.meaning.isOpaque()) return error.UnsupportedAggregate;
                    break :blk arg_field.lane();
                } else null;
                const of = try addTotal(&totals, arena, .{
                    .keep = .count,
                    .arg = call.arg,
                    .filter = call.filter,
                    .distinct = distinct_lane,
                });
                answer.* = .{ .of = of, .as = .itself };
            },
            .sum => {
                const lane = programs.of(call.arg.?).field.lane();
                const keep: @FieldType(c.Total, "keep") = switch (lane) {
                    .int => .int,
                    .wide => .wide,
                    .double => .double,
                    .boolean, .bytes => return error.UnsupportedAggregate,
                };
                const of = try addTotal(&totals, arena, .{
                    .keep = keep,
                    .arg = call.arg,
                    .filter = call.filter,
                    .distinct = if (call.distinct) lane else null,
                });
                answer.* = .{ .of = of, .as = .itself };
            },
            .min, .max => {
                const arg_field = programs.of(call.arg.?).field;
                if (arg_field.meaning.isOpaque()) return error.UnsupportedAggregate;
                const is_max = call.kind == .max;
                const keep: @FieldType(c.Total, "keep") = switch (arg_field.lane()) {
                    .boolean => if (is_max) .max_bool else .min_bool,
                    .int => if (is_max) .max_int else .min_int,
                    .wide => if (is_max) .max_wide else .min_wide,
                    .double => if (is_max) .max_double else .min_double,
                    .bytes => if (is_max) .max_bytes else .min_bytes,
                };
                // The least of the dates that a column's days are is the least of the days. A column by itself can be
                // read from its dictionary, and needs no work for each row.
                const arg = if (if (fields != null) programs.daysOf(call.arg.?) else null) |slot| days: {
                    // Whoever else asks for that column shares its totals.
                    for (grouping.calls) |other| if (other.arg) |one| if (programs.isColumn(one, slot)) break :days one;
                    for (totals.items) |total| if (total.arg) |one| if (programs.isColumn(one, slot)) break :days one;
                    break :days try programs.column(fields.?, slot);
                } else call.arg.?;
                // DISTINCT does not change MIN/MAX, so omit it and share totals with non-distinct calls.
                const of = try addTotal(&totals, arena, .{ .keep = keep, .arg = arg, .filter = call.filter });
                answer.* = .{ .of = of, .as = .itself };
            },
            .avg => {
                const meaning = programs.of(call.arg.?).field.meaning;
                const distinct_lane: ?c.Lane = if (call.distinct) meaning.lane() else null;
                switch (meaning) {
                    .decimal => |d| {
                        const grow: u8 = @min(4, 38 - d.precision);
                        const is_narrow = d.precision + grow <= 18;
                        if (meaning.lane() == .int) {
                            const of = try addTotal(&totals, arena, .{
                                .keep = .int,
                                .arg = call.arg,
                                .filter = call.filter,
                                .distinct = distinct_lane,
                            });
                            const cnt = try addTotal(&totals, arena, .{
                                .keep = .count,
                                .arg = call.arg,
                                .filter = call.filter,
                                .distinct = distinct_lane,
                            });
                            answer.* = .{ .of = of, .count = cnt, .as = .{ .dec_mean = .{ .shift = grow, .narrow = is_narrow } } };
                        } else {
                            const of = try addTotal(&totals, arena, .{
                                .keep = .wide,
                                .arg = call.arg,
                                .filter = call.filter,
                                .distinct = distinct_lane,
                            });
                            answer.* = .{ .of = of, .as = .{ .dec_mean = .{ .shift = grow, .narrow = is_narrow } } };
                        }
                    },
                    .int => {
                        if (meaning.lane() == .wide) {
                            const of = try addTotal(&totals, arena, .{
                                .keep = .wide,
                                .arg = call.arg,
                                .filter = call.filter,
                                .distinct = distinct_lane,
                            });
                            answer.* = .{ .of = of, .as = .mean };
                        } else {
                            const of = try addTotal(&totals, arena, .{
                                .keep = .int,
                                .arg = call.arg,
                                .filter = call.filter,
                                .distinct = distinct_lane,
                            });
                            const cnt = try addTotal(&totals, arena, .{
                                .keep = .count,
                                .arg = call.arg,
                                .filter = call.filter,
                                .distinct = distinct_lane,
                            });
                            answer.* = .{ .of = of, .count = cnt, .as = .mean };
                        }
                    },
                    .date, .time, .timestamp => {
                        const of = try addTotal(&totals, arena, .{
                            .keep = .int,
                            .arg = call.arg,
                            .filter = call.filter,
                            .distinct = distinct_lane,
                        });
                        const cnt = try addTotal(&totals, arena, .{
                            .keep = .count,
                            .arg = call.arg,
                            .filter = call.filter,
                            .distinct = distinct_lane,
                        });
                        answer.* = .{ .of = of, .count = cnt, .as = .mean };
                    },
                    .int96 => {
                        const of = try addTotal(&totals, arena, .{
                            .keep = .wide,
                            .arg = call.arg,
                            .filter = call.filter,
                            .distinct = distinct_lane,
                        });
                        answer.* = .{ .of = of, .as = .mean };
                    },
                    .float => {
                        const of = try addTotal(&totals, arena, .{
                            .keep = .double,
                            .arg = call.arg,
                            .filter = call.filter,
                            .distinct = distinct_lane,
                        });
                        const cnt = try addTotal(&totals, arena, .{
                            .keep = .count,
                            .arg = call.arg,
                            .filter = call.filter,
                            .distinct = distinct_lane,
                        });
                        answer.* = .{ .of = of, .count = cnt, .as = .mean };
                    },
                    else => return error.UnsupportedAggregate,
                }
            },
            .avg_state_sum => {
                const meaning = programs.of(call.arg.?).field.meaning;
                const distinct_lane: ?c.Lane = if (call.distinct) meaning.lane() else null;
                switch (meaning) {
                    .decimal => {
                        if (meaning.lane() == .int) {
                            const of = try addTotal(&totals, arena, .{ .keep = .int, .arg = call.arg, .filter = call.filter, .distinct = distinct_lane });
                            const cnt = try addTotal(&totals, arena, .{ .keep = .count, .arg = call.arg, .filter = call.filter, .distinct = distinct_lane });
                            answer.* = .{ .of = of, .count = cnt, .as = .dec_sum_bytes };
                        } else {
                            const of = try addTotal(&totals, arena, .{ .keep = .wide, .arg = call.arg, .filter = call.filter, .distinct = distinct_lane });
                            answer.* = .{ .of = of, .as = .dec_sum_bytes };
                        }
                    },
                    .int, .date, .time, .timestamp, .int96 => {
                        if (meaning.lane() == .wide) {
                            const of = try addTotal(&totals, arena, .{ .keep = .wide, .arg = call.arg, .filter = call.filter, .distinct = distinct_lane });
                            answer.* = .{ .of = of, .as = .double_sum };
                        } else {
                            const of = try addTotal(&totals, arena, .{ .keep = .int, .arg = call.arg, .filter = call.filter, .distinct = distinct_lane });
                            const cnt = try addTotal(&totals, arena, .{ .keep = .count, .arg = call.arg, .filter = call.filter, .distinct = distinct_lane });
                            answer.* = .{ .of = of, .count = cnt, .as = .double_sum };
                        }
                    },
                    .float => {
                        const of = try addTotal(&totals, arena, .{ .keep = .double, .arg = call.arg, .filter = call.filter, .distinct = distinct_lane });
                        const cnt = try addTotal(&totals, arena, .{ .keep = .count, .arg = call.arg, .filter = call.filter, .distinct = distinct_lane });
                        answer.* = .{ .of = of, .count = cnt, .as = .double_sum };
                    },
                    else => return error.UnsupportedAggregate,
                }
            },
            .avg_state_count => {
                const meaning = programs.of(call.arg.?).field.meaning;
                const distinct_lane: ?c.Lane = if (call.distinct) meaning.lane() else null;
                if (meaning.lane() == .wide) {
                    const of = try addTotal(&totals, arena, .{ .keep = .wide, .arg = call.arg, .filter = call.filter, .distinct = distinct_lane });
                    answer.* = .{ .of = of, .as = .wide_count };
                } else {
                    const of = try addTotal(&totals, arena, .{ .keep = .count, .arg = call.arg, .filter = call.filter, .distinct = distinct_lane });
                    answer.* = .{ .of = of, .as = .itself };
                }
            },
            .arg_min, .arg_max => {
                const arg_id = call.arg orelse return error.UnsupportedAggregate;
                const arg2_id = call.arg2 orelse return error.UnsupportedAggregate;
                if (call.distinct) return error.UnsupportedAggregate;
                if (programs.of(arg_id).field.meaning.isOpaque() or
                    programs.of(arg2_id).field.meaning.isOpaque()) return error.UnsupportedAggregate;
                const of = try addTotal(&totals, arena, .{
                    .keep = if (call.kind == .arg_max) .arg_max else .arg_min,
                    .arg = arg_id,
                    .arg2 = arg2_id,
                    .filter = call.filter,
                });
                answer.* = .{ .of = of, .as = .itself };
            },
            .approx_count_distinct => {
                const arg_id = call.arg orelse return error.UnsupportedAggregate;
                if (call.distinct) return error.UnsupportedAggregate;
                const keep = hllKeepFor(programs.of(arg_id).field.meaning) orelse return error.UnsupportedAggregate;
                const of = try addTotal(&totals, arena, .{
                    .keep = keep,
                    .arg = arg_id,
                    .filter = call.filter,
                });
                answer.* = .{ .of = of, .as = .itself };
            },
            .quantile_cont => {
                const arg_id = call.arg orelse return error.UnsupportedAggregate;
                if (call.distinct) return error.UnsupportedAggregate;
                const keep: @FieldType(c.Total, "keep") = switch (programs.of(arg_id).field.lane()) {
                    .int => .quantile_int,
                    .wide => .quantile_wide,
                    .double => .quantile_double,
                    .boolean, .bytes => return error.UnsupportedAggregate,
                };
                const of = try addTotal(&totals, arena, .{
                    .keep = keep,
                    .arg = arg_id,
                    .filter = call.filter,
                });
                answer.* = .{ .of = of, .as = .{ .quantile = call.param } };
            },
            .string_agg => {
                const arg_id = call.arg orelse return error.UnsupportedAggregate;
                if (call.distinct) return error.UnsupportedAggregate;
                if (programs.of(arg_id).field.lane() != .bytes) return error.UnsupportedAggregate;
                const of = try addTotal(&totals, arena, .{
                    .keep = .text_list,
                    .arg = arg_id,
                    .filter = call.filter,
                });
                answer.* = .{ .of = of, .as = .{ .joined = call.sep } };
            },
            .var_samp, .var_pop, .stddev_samp, .stddev_pop => {
                const arg_id = call.arg orelse return error.UnsupportedAggregate;
                if (call.distinct) return error.UnsupportedAggregate;
                if (programs.of(arg_id).field.lane() != .double) return error.UnsupportedAggregate;
                const of = try addTotal(&totals, arena, .{
                    .keep = .variance,
                    .arg = arg_id,
                    .filter = call.filter,
                });
                answer.* = .{ .of = of, .as = switch (call.kind) {
                    .var_samp => .var_samp,
                    .var_pop => .var_pop,
                    .stddev_samp => .stddev_samp,
                    .stddev_pop => .stddev_pop,
                    else => unreachable,
                } };
            },
        };
        return .{ .keys = grouping.keys, .totals = totals.items, .answers = answers, .loop = loop };
    }

    /// Whether somebody puts the groups of `id` together.
    fn regroups(p: *const Planner, id: c.RelationId) bool {
        return for (p.bound.relations, p.readers) |relation, readers| {
            if (readers > 0 and relation.does == .regroup and relation.inputs[0] == id) break true;
        } else false;
    }

    /// What a window adds up is kept like a group's total.
    fn windowed(p: *const Planner, asked: c.Windowing) !c.WindowPlan {
        const totals = try p.arena.alloc(?c.WindowTotal, asked.calls.len);
        for (totals, asked.calls) |*total, call| total.* = if (call.what == .total) kept: {
            const alone = try grouped(p.arena, p.programs, .{ .keys = &.{}, .calls = &.{call.what.total} }, null, .general);
            break :kept .{ .keep = alone.totals[alone.answers[0].of].keep, .as = alone.answers[0].as };
        } else null;
        return .{ .asked = asked, .totals = totals };
    }

    fn hllKeepFor(m: c.Meaning) ?@FieldType(c.Total, "keep") {
        return switch (m) {
            .boolean => .hll_bool,
            .int => |i| if (i.bits <= 32) .hll_w32 else if (i.bits == 64) (if (i.signed) .hll_w64 else .hll_u64) else .hll_w128,
            .float => |f| if (f == .f32) .hll_f32 else .hll_f64,
            .decimal => |d| if (d.precision <= 9) .hll_w32 else if (d.precision <= 18) .hll_w64 else .hll_w128,
            .date => .hll_w32,
            .timestamp => |cl| switch (cl.unit) {
                .millis => .hll_ts_ms,
                .micros, .nanos => .hll_w64,
            },
            .int96 => .hll_w128,
            .text, .json, .binary => .hll_bytes,
            .time, .uuid, .interval, .float_list, .null_only => null,
        };
    }

    fn addTotal(list: *std.ArrayList(c.Total), a: std.mem.Allocator, total: c.Total) !u32 {
        for (list.items, 0..) |existing, i| {
            if (existing.keep == total.keep and
                existing.arg == total.arg and
                existing.arg2 == total.arg2 and
                existing.filter == total.filter and
                existing.distinct == total.distinct) return @intCast(i);
        }
        try list.append(a, total);
        return @intCast(list.items.len - 1);
    }

    /// A program over one column alone is worked out once for each entry of a dictionary, if the read hands on codes. It
    /// does so with texts anyway.
    fn askForCodes(p: *Planner, from: []const Draft, input: c.RelationId, id: c.ProgramId) void {
        const slot = p.programs.onlySlot(id) orelse return;
        if (p.programs.of(id).wants[0] != .value) return;
        const place = p.codesFrom(input, slot) orelse return;
        const source = p.sourceOf(place.relation);
        if ((source.facts orelse return).segments == null) return;
        const column = place.slot.physical() orelse return;
        if (source.schema[column.id.index()].lane() == .bytes) return;
        for (from) |one| {
            const target = p.stepAt(one.read);
            if (target.relation == place.relation and target.op == .read and target.op.read.mode == .decoded) {
                target.op.read.mode = .codes;
            }
        }
    }

    /// The source's column that column `slot` of relation `id` has its codes from: that column itself, or what programs
    /// make of it and nothing else.
    fn codesFrom(p: *const Planner, id: c.RelationId, slot: usize) ?Origin {
        const relation = p.relationAt(id);
        if (relation.does == .rows) if (relation.does.rows.project) |project| {
            if (p.programs.onlySlot(project[slot])) |only| return p.codesFrom(relation.inputs[0], only);
            const program = p.programs.of(project[slot]);
            return if (program.does == .column) p.codesFrom(relation.inputs[0], program.does.column) else null;
        } else return p.codesFrom(relation.inputs[0], slot);
        if (relation.does == .sort and relation.does.sort.keys.len == 0) return p.codesFrom(relation.inputs[0], slot);
        return p.origin(id, slot);
    }

    /// Whether rows are counted by the codes of their key, before their groups are made. Then most of what is asked of a row
    /// is asked once for each entry of a dictionary. With several keys that would take a hash of all of them for each row.
    fn countsByCode(p: *const Planner, id: c.RelationId, from: []const Draft, keys: []const c.ProgramId) bool {
        return keys.len == 1 and p.canCode(id, from, keys);
    }

    /// Totals of all rows, each of one column as it is, need no rows: how often each value comes says the same. With
    /// fixed sizes there are rows only, since what is once added can't be taken back if memory runs out.
    fn askForCounts(p: *Planner, from: []const Draft, plan: *c.GroupPlan, inputs: []const c.StepId) !void {
        if (p.fixed or p.scan_all or inputs.len > 0 or from.len != 1) return;
        const read_ = &p.stepAt(from[0].read).op;
        if (read_.* != .read) return;
        const slots = try p.arena.alloc(?usize, plan.totals.len);
        for (slots, plan.totals) |*slot, total| slot.* = if (total.arg) |arg| switch (p.programs.of(arg).does) {
            .column => |own| own,
            else => return,
        } else null;
        plan.counts = slots;
        if (plan_check.canCount(p.programs, read_.read, p.steps.items, from[0].steps.items, plan.*)) {
            const of_column = for (slots) |slot| {
                if (slot != null) break true;
            } else false;
            read_.read.counts = if (plan.keys.len > 0) .places else if (of_column) .times else .rows;
            if (plan.keys.len == 1)
                read_.read.count_key = plan_check.keySlot(p.programs, p.steps.items, from[0].steps.items, plan.*).?;
        } else plan.counts = &.{};
        if (plan_check.asksWhich(p.programs, read_.read, from[0].steps.items, plan.*)) read_.read.which = .all;
    }

    /// Have these read hand on codes wherever a file has some. Rows that are kept for several others are no read: they
    /// come as they were kept.
    fn readCodes(p: *Planner, from: []const Draft) void {
        for (from) |one| {
            const target = p.stepAt(one.read);
            if (target.op == .read and target.op.read.mode == .decoded) target.op.read.mode = .codes;
        }
    }

    /// Whether these come in codes: as far as the files go, and from `.read` arms alone.
    fn canCode(p: *const Planner, id: c.RelationId, from: []const Draft, columns: []const c.ProgramId) bool {
        if (from.len == 0 or !p.filesCanCode(id, columns)) return false;
        for (from) |one| {
            if (p.readOf(one) == null) return false;
            // A join where no row goes out twice passes the codes of its left side on.
            for (one.steps.items) |sid| switch (p.stepAt(sid).op) {
                .rows, .probe => {},
                else => return false,
            };
        }
        return true;
    }

    /// Whether files can have codes for these: columns, or programs over one, of sources with footers, unlike CSV.
    fn filesCanCode(p: *const Planner, id: c.RelationId, columns: []const c.ProgramId) bool {
        const relation = p.relationAt(id);
        for (columns) |key_id| {
            const key = p.programs.of(key_id);
            if (key.does == .column and p.comesInCodes(relation.inputs[0], key.does.column)) continue;
            const slot = if (key.does == .column) key.does.column else p.programs.onlySlot(key_id) orelse return false;
            const place = p.codesFrom(relation.inputs[0], slot) orelse return false;
            if ((p.sourceOf(place.relation).facts orelse return false).segments == null) return false;
        }
        return true;
    }

    /// Whether column `slot` of relation `id` may come in codes: a source's column as its file has it, or a column that a
    /// join holds, which has its row's number for a code, or that of the key that it was found by.
    fn comesInCodes(p: *const Planner, id_: c.RelationId, slot_: usize) bool {
        var id = id_;
        var slot = slot_;
        while (true) {
            const relation = p.relationAt(id);
            switch (relation.does) {
                .source => |source| return (p.sourceAt(source.id).facts orelse return false).segments != null,
                .rows => |rows| if (rows.project) |project| {
                    const program = p.programs.of(project[slot]);
                    if (program.does != .column) return false;
                    slot = program.does.column;
                },
                .sort => |sort| if (sort.keys.len > 0) return false,
                .join => |join| {
                    slot = join.out.?[slot];
                    if (slot >= p.relationAt(relation.inputs[0]).schema.len) return true;
                },
                else => return false,
            }
            id = relation.inputs[0];
        }
    }

    /// `SELECT key, count(*) ... GROUP BY key ORDER BY count(*) DESC LIMIT n` over one text column of a source.
    fn topCounts(p: *const Planner) !?Top {
        for (p.bound.relations, p.readers) |relation, readers| {
            if (readers == 0 or relation.does != .sort) continue;
            const sort = relation.does.sort;
            if (sort.limit == null or sort.keys.len == 0 or sort.keys[0].direction != .desc) continue;
            const found = p.groupsBelow(relation) orelse continue;
            const id = found.id;
            const group = p.relationAt(id).does.group;
            // A group is its keys, then its calls, so with one key the count is what stands in slot 1.
            if (found.slot.? != 1 or group.keys.len != 1 or group.calls.len != 1) continue;
            if (group.calls[0].kind != .count or group.calls[0].arg != null or
                group.calls[0].filter != null or group.calls[0].distinct) continue;
            const key = p.programs.of(group.keys[0]);
            if (key.does != .column or key.field.lane() != .bytes) continue;
            const place = p.origin(p.relationAt(id).inputs[0], key.does.column) orelse continue;
            const source = p.sourceAt(p.relationAt(place.relation).does.source.id);
            // The counts of the first read say nothing about a file that changed before the second.
            if (!source.canReplayPinned()) continue;
            const wanted = sort.limit.? +| sort.offset;
            // With so few keys, counting all of them once is less work than reading twice.
            if (try few(source, (place.slot.physical() orelse continue).id, wanted)) continue;
            return .{ .group = id, .loop = .{ .candidates = wanted } };
        }
        return null;
    }

    /// `SELECT ..., count(*) ... GROUP BY ... ORDER BY count(*) DESC, ... LIMIT n` over one source, whatever else is
    /// asked of the groups. If nearly every row makes a group, that takes far less memory than to have them all. Or the
    /// same with `count(DISTINCT x)`, which is never more than `count(*)`.
    fn topCells(p: *const Planner) !?Top {
        for (p.bound.relations, p.readers) |relation, readers| {
            if (readers == 0 or relation.does != .sort) continue;
            const sort = relation.does.sort;
            const wanted = (sort.limit orelse continue) +| sort.offset;
            if (sort.limit == 0 or sort.keys.len == 0 or sort.keys[0].direction != .desc) continue;
            const found = p.groupsBelow(relation) orelse continue;
            const group = if (found.id == found.wanted) p.relationAt(found.id).does.group else (try p.atOnce(found.wanted, true) orelse continue)[1];
            const slot = found.slot.?;
            if (group.keys.len == 0 or slot < group.keys.len) continue;
            const call = group.calls[slot - group.keys.len];
            if (call.kind != .count or !call.distinct and (call.arg != null or call.filter != null)) continue;
            // Groups that can't be among the largest aren't made, so nobody would hear of it if a total of one failed.
            // The look before works out each row's keys, and says which row is the first to fail.
            if (p.programs.callsCanFail(group.calls)) continue;
            const from = p.relationAt(found.id).inputs[0];
            const source = p.sourceOf(p.sourceBelow(from) orelse continue);
            // The counts of the first read say nothing about a file that changed before the second.
            if (!source.canReplayPinned()) continue;
            var most: u64 = 1;
            for (group.keys) |key| most *|= try p.different(from, key) orelse std.math.maxInt(u64);
            // With so few groups, making all of them takes less.
            if (most <= wanted *| 4) continue;
            const values = if (call.distinct) try p.different(from, call.arg.?) orelse std.math.maxInt(u64) else null;
            // Where groups have more rows on average than there are values, how many rows one has says nothing.
            if (values) |all| if ((p.rowsInto(found.id) orelse 0) / @max(1, most) > all) continue;
            return .{ .group = found.id, .loop = .{ .cells = .{
                .keys = group.keys,
                .wanted = wanted,
                .call = slot - group.keys.len,
                .alone = sort.keys.len == 1 and values == null,
                .how = .written,
                .values = if (values) |all| .{ .of = call.arg.?, .most = all } else null,
            } } };
        }
        return null;
    }

    /// A short last row group can be plain even when all earlier ones have dictionaries. Compare
    /// unpacked sizes across the file. Look for keys cheap to read twice. If groups go by their
    /// different values, only the second pass can prove the cut, so these are texts that take at
    /// least the four bytes of a PLAIN length per row. If they go by their rows, it is enough
    /// that hardly any row of the first pass needs more than its key's code.
    fn countBeforeValues(p: *const Planner, top: Top) !bool {
        const cells = top.loop.cells;
        if (cells.keys.len != 1 or p.programs.of(cells.keys[0]).does != .column) return false;
        const under = p.relationAt(top.group).inputs[0];
        const value = if (cells.values) |values| values.of else for (p.relationAt(top.group).does.group.calls) |call| {
            if (call.distinct and try p.bitsPay(under, cells.keys, call.arg.?) == null) break call.arg.?;
        } else return false;
        if (cells.values != null and p.programs.of(value).field.lane() != .bytes) return false;
        const rows = p.rowsOf(under, .all) orelse return false;
        const facts, const key = p.storedAs(under, cells.keys[0]) orelse return false;
        const source, const column = p.storedAs(under, value) orelse return false;
        if (key >= facts.unpacked.len or column >= source.unpacked.len) return false;
        const keys = facts.unpacked[key] orelse return false;
        const all = source.unpacked[column] orelse return false;
        if (keys > all / 2) return false;
        if (cells.values != null) {
            if (all < rows *| 4) return false;
        } else if (key >= facts.dictionaries.len or (facts.dictionaries[key] orelse return false) > rows / 2) return false;
        // Estimate four bytes per dictionary entry, as in setsPay. With few keys compared
        // with the limit almost all of them may have to keep their texts anyway.
        if (key < facts.dictionaries.len) if (facts.dictionaries[key]) |bytes| {
            if (bytes < cells.wanted *| 4 *| (facts.segments orelse return false)) return false;
        };
        return true;
    }

    /// Whether the rows of these groups can wait in so much memory until each group has all of its values, or whatever
    /// else says which of them have been there: a few bits, or sets that stay small.
    fn valuesFit(p: *const Planner, top: Top, memory: usize) !bool {
        const cells = top.loop.cells;
        const under = p.relationAt(top.group).inputs[0];
        const value = cells.values.?.of;
        if (try p.setsPay(under, cells.keys, value)) return true;
        if (try p.bitsPay(under, cells.keys, value)) |span| {
            var groups: u64 = 1;
            for (cells.keys) |key| groups *|= try p.different(under, key) orelse std.math.maxInt(u64);
            const last = @as(u64, @bitCast(span.hi)) -% @as(u64, @bitCast(span.lo));
            if (groups *| (last / 8 + 1) <= memory / c.GroupPlan.bits_part) return true;
        }
        // They don't wait if there is room for the groups of all values, or for sets of them.
        if (!try p.haveBits(under, cells.keys, value) and hasRoomApart(try p.bytesApart(under, cells.keys, value), memory)) return true;
        // Each with its hash, its keys and the value.
        var words: u64 = 1 + wordsOf(p, value);
        for (cells.keys) |key| words += wordsOf(p, key);
        return (p.rowsInto(top.group) orelse return true) *| words *| @sizeOf(u64) <= memory / 2;
    }

    fn wordsOf(p: *const Planner, value: c.ProgramId) u64 {
        return if (p.programs.of(value).field.lane() == .wide) 2 else 1;
    }

    /// Whether so many bytes have room for all the cells that the rows of a group can need.
    fn cellsAreFew(p: *const Planner, top: Top, bytes: usize) bool {
        // Those that count further take four times as much for each row.
        return (p.rowsInto(top.group) orelse return false) *| @as(u64, if (top.loop.cells.values == null) 8 else 32) <= bytes;
    }

    /// Whether it costs little to read the rows of a group twice. From elsewhere they'd have to come twice, and a file
    /// without a footer has to be taken apart twice.
    fn readsQuickly(p: *const Planner, group: c.RelationId) bool {
        const source = p.sourceOf(p.sourceBelow(p.relationAt(group).inputs[0]).?);
        const facts = source.facts orelse return false;
        return !source.remote and facts.rows != null;
    }

    /// The same for all that the query reads.
    fn allReadQuickly(p: *const Planner) bool {
        return for (p.bound.sources) |source| {
            const facts = source.facts orelse break false;
            if (source.remote or !source.replayable or facts.rows == null) break false;
        } else true;
    }

    /// `GROUP BY ... LIMIT n` over one source, or the same with `ORDER BY key, ...`. The first n groups have no more
    /// than n different values of any one key, and those are the first n that there are, by value or as they appear. So
    /// the key has to be a column of the source, by which a read can leave rows out.
    fn firstKeys(p: *const Planner) !?Top {
        for (p.bound.relations, p.readers) |relation, readers| {
            if (readers == 0 or relation.does != .sort) continue;
            const sort = relation.does.sort;
            const limit = sort.limit orelse continue;
            const wanted = limit +| sort.offset;
            if (wanted == 0 or wanted > most_held) continue;
            const found = p.groupsBelow(relation) orelse continue;
            const group = p.relationAt(found.id).does.group;
            const wanted_ones = p.relationAt(found.wanted).does.group;
            // The groups that nobody wants aren't made, so nothing may depend on whether one of them would fail.
            if (p.programs.groupCanFail(group) or p.programs.groupCanFail(wanted_ones)) continue;
            const from = p.relationAt(found.id).inputs[0];
            const id = p.sourceBelow(from) orelse continue;
            var top: Top = .{ .group = found.id, .loop = .{ .first = .{ .wanted = wanted, .order = .appearance } } };
            if (found.slot) |slot| {
                if (slot >= wanted_ones.keys.len) continue;
                const by = sort.keys[0];
                top.loop.first.order = .{ .by_value = .{ .direction = by.direction, .nulls = by.nulls } };
                if ((try p.different(from, group.keys[slot]) orelse continue) <= wanted *| 4) continue;
                top.key = if (group.keys.len == 1 and group.calls.len == 0) null else slot;
                if (!p.canReadAgain(id, top)) continue;
                return top;
            }
            // The first look ends before most rows, and what it finds decides which of them are left out later. If a
            // step below could fail on one of those, nobody would hear of it.
            if (from != id and p.canFail(.{ .rows = p.relationAt(from).does.rows })) continue;
            if (group.calls.len == 0 and found.id == found.wanted) {
                var most: u64 = 1;
                for (group.keys) |key| most *|= try p.different(from, key) orelse std.math.maxInt(u64);
                top.key = null;
                if (most < wanted or !p.canReadAgain(id, top)) continue;
                return top;
            }
            for (group.keys[0..wanted_ones.keys.len], 0..) |key, slot| if (try p.different(from, key)) |most| if (most > wanted *| 4) {
                top.key = slot;
                if (p.canReadAgain(id, top)) return top;
            };
        }
        return null;
    }

    /// The source that has the rows of relation `id`, if that is it or one step's choice of its rows.
    fn sourceBelow(p: *const Planner, id: c.RelationId) ?c.RelationId {
        const relation = p.relationAt(id);
        if (relation.does == .source) return id;
        if (relation.does != .rows or p.readers[id.index()] != 1) return null;
        return if (p.relationAt(relation.inputs[0]).does == .source) relation.inputs[0] else null;
    }

    /// How many rows relation `id` has by its files: no more than this, or exactly as many. Null if they don't say, if one
    /// row can become several, or for `.all` if something can take rows out after the source.
    fn rowsOf(p: *const Planner, id: c.RelationId, how: enum { most, all }) ?u64 {
        const relation = p.relationAt(id);
        const fewer = switch (relation.does) {
            .source => |source| return (p.sourceAt(source.id).facts orelse return null).rows,
            .rows => |rows| rows.filter != null,
            .join => |join| if (join.kind == .inner or join.kind == .left) return null else true,
            else => return null,
        };
        return if (fewer and how == .all) null else p.rowsOf(relation.inputs[0], how);
    }

    /// How many row groups the source has whose rows these are, as `rowsOf` counts them. Zero if nobody knows.
    fn segmentsOf(p: *const Planner, root: c.RelationId) u64 {
        var id = root;
        while (p.relationAt(id).does != .source) id = p.relationAt(id).inputs[0];
        const facts = p.sourceAt(p.relationAt(id).does.source.id).facts orelse return 0;
        return facts.segments orelse 0;
    }

    /// No more than this come to a group. How many cells there are and whether there is an attempt with fewer both go by it.
    fn rowsInto(p: *const Planner, group: c.RelationId) ?u64 {
        return p.rowsOf(p.relationAt(group).inputs[0], .most);
    }

    /// Whether there can be room for what is written down of the rows that come to the groups. Only where that is
    /// certain to be too much is there none. If something can take rows out before, nobody knows how many come. A key in
    /// codes is written down once for all the rows that have it while a dictionary lasts, and no footer says how many
    /// those are. And with so few rows that it takes no time to find out, the memory doesn't change the plan.
    fn canWriteAll(p: *const Planner, group: c.RelationId) !bool {
        const rows = p.rowsOf(p.relationAt(group).inputs[0], .all) orelse return true;
        if (rows <= rows_at_once or rows <= @as(u64, p.peak) / @sizeOf(u64)) return true;
        const keys = p.relationAt(group).does.group.keys;
        var only: usize = 0;
        if (try enough.of(p.arena, p.bound, p.programs, p.relationAt(group).inputs[0], keys)) |some| {
            if (some.keys.len > 1) return false;
            only = some.keys[0];
        } else if (keys.len > 1) return false;
        return p.filesCanCode(group, keys[only..][0..1]);
    }

    /// Whether what all workers write down of the rows surely has room, with as much again for what else they need. Where
    /// it is in doubt they'd often write until the memory is full, and to count by cells takes hardly longer.
    fn writesInRoom(p: *const Planner, group: c.RelationId) bool {
        const rows = p.rowsInto(group) orelse return false;
        const room = p.peak / 2;
        if (rows <= rows_at_once or rows *| @sizeOf(u64) <= room) return true;
        const keys = p.relationAt(group).does.group.keys;
        if (keys.len > 1) return false;
        const facts, const column = p.storedAs(p.relationAt(group).inputs[0], keys[0]) orelse return false;
        if (column >= facts.unpacked.len or column >= facts.dictionaries.len) return false;
        // A value takes four bytes or more there, and in a dictionary only once. That is also how often it's written down.
        // Without a dictionary only the differences may be stored, which take next to nothing.
        if (facts.dictionaries[column] == null) return false;
        return (facts.unpacked[column] orelse return false) *| (@sizeOf(u64) / 4) <= room;
    }

    /// Whether source `id` can be read once more after this look, if only because that didn't find enough. If what it
    /// found goes into the next read, that has to be of the same version.
    fn canReadAgain(p: *const Planner, id: c.RelationId, after: Top) bool {
        const source = p.sourceOf(id);
        return if (after.key == null) source.replayable else source.canReplayPinned();
    }

    fn sourceOf(p: *const Planner, id: c.RelationId) c.Source {
        return p.sourceAt(p.relationAt(id).does.source.id);
    }

    /// Of how many different values a key over relation `id` can be at most, as far as anybody knows. Null if it isn't
    /// a source's column as it is.
    fn different(p: *const Planner, id: c.RelationId, key: c.ProgramId) !?u64 {
        const program = p.programs.of(key);
        if (program.does != .column) return null;
        const place = p.origin(id, program.does.column) orelse return null;
        const facts = p.sourceOf(place.relation).facts orelse return std.math.maxInt(u64);
        return (try facts.column((place.slot.physical() orelse return null).id)).distinct_upper orelse std.math.maxInt(u64);
    }

    /// The groups that a sort's first key comes from, and which of their columns it is, or none for a LIMIT that goes
    /// by no key. Through the SELECT list, but not through a HAVING, which may drop some and let others in, and not if
    /// anyone else reads these groups. Null also if anything on the way could fail for a group: whoever asks wants to
    /// leave most of them out. If those groups are made of the different values of each, `id` are the groups that have
    /// one of these more as a key, and otherwise the same.
    fn groupsBelow(
        p: *const Planner,
        relation: c.Bound.Relation,
    ) ?struct { wanted: c.RelationId, id: c.RelationId, slot: ?usize } {
        const sort = relation.does.sort;
        for (sort.keys) |key| if (p.programs.canFail(key.expr)) return null;
        var slot: ?usize = if (sort.keys.len == 0) null else switch (p.programs.of(sort.keys[0].expr).does) {
            .column => |column| column,
            else => return null,
        };
        var id = relation.inputs[0];
        while (p.readers[id.index()] == 1 and p.relationAt(id).does == .rows) : (id = p.relationAt(id).inputs[0]) {
            const rows = p.relationAt(id).does.rows;
            if (rows.filter != null) return null;
            if (rows.project) |project| {
                for (project) |program| if (p.programs.canFail(program)) return null;
                if (slot) |own| slot = switch (p.programs.of(project[own]).does) {
                    .column => |column| column,
                    else => return null,
                };
            }
        }
        if (p.relationAt(id).does != .group or p.readers[id.index()] != 1) return null;
        return .{ .wanted = id, .id = p.valuesBelow(id) orelse id, .slot = slot };
    }

    /// The groups by the keys of `id` and one more that `id` is made of, if it is: as calls with DISTINCT are answered.
    fn valuesBelow(p: *const Planner, id: c.RelationId) ?c.RelationId {
        const keys = p.relationAt(id).does.group.keys;
        const below = p.relationAt(id).inputs[0];
        if (p.relationAt(below).does != .group or p.readers[below.index()] != 1) return null;
        const values = p.relationAt(below).does.group;
        if (keys.len == 0 or values.calls.len > 0 or values.keys.len != keys.len + 1) return null;
        return for (keys, 0..) |key, slot| {
            const program = p.programs.of(key);
            if (program.does != .column or program.does.column != slot) break null;
        } else below;
    }

    /// Groups that are made of the different values of each, made in one go from what those are made of. A value that a
    /// DISTINCT keeps takes less than half the room of a group, and no row has to find two groups. The answer is the same, and in
    /// the same order: a group begins where the first of its values does. Null if they aren't made of such, or if their
    /// calls wouldn't come to the same, or if somebody asks for the values themselves. Null also if it's likely to be
    /// quicker to make them after the values, unless the rows were `counted` to leave most groups out.
    fn atOnce(p: *const Planner, id: c.RelationId, counted: bool) !?struct { c.RelationId, c.Grouping } {
        const below = p.valuesBelow(id) orelse return null;
        // The workers have made these already, and what they made them of can't be read here.
        if (p.borrowed == below) return null;
        // Values can wait for the others of their group only where nobody asks for more than what they come to.
        const wait = !(p.sends and id == p.root) and !p.regroups(id);
        const all = p.relationAt(below).does.group.keys;
        const own = all.len - 1;
        const under = p.relationAt(below).inputs[0];
        if (!p.fixed and !try p.setsPay(under, all[0..own], all[own])) {
            if (!wait) return null;
            if (!counted and !try p.haveBits(under, all[0..own], all[own]) and
                p.howApart(under, try p.bytesApart(under, all[0..own], all[own])) == .no) return null;
        }
        const grouping = p.relationAt(id).does.group;
        const n = grouping.keys.len;
        const value = p.programs.of(all[n]).field;
        if (grouping.calls.len == 0 or value.meaning == .null_only or value.meaning.isOpaque()) return null;
        const calls = try p.arena.dupe(c.Call, grouping.calls);
        for (calls) |*call| {
            const arg = p.programs.of(call.arg orelse return null);
            if (arg.does != .column or arg.does.column != n or call.arg2 != null or call.filter != null) return null;
            switch (call.kind) {
                .count, .sum, .avg, .avg_state_sum, .avg_state_count => {},
                // A group's value is always the same one of the two zeros.
                .min, .max => if (value.lane() == .double) return null,
                else => return null,
            }
            call.arg = all[n];
            call.distinct = true;
        }
        return .{ below, .{ .keys = all[0..n], .calls = calls } };
    }

    /// Groups by the keys and the value of count(DISTINCT value), with what the other calls come to in each. Then a group has as
    /// many values as finer groups, and `ofFiner` puts these together. It is what is done if all calls are over the same values, and otherwise the values would
    /// go to sets that all workers add to. The other calls have to be such that a finer group takes little more room than a
    /// value in a set. Null if values have bits, or if somebody else puts these groups together.
    fn byValues(p: *Planner, id: c.RelationId, under: c.RelationId, grouping: c.Grouping) !?c.Grouping {
        const n = grouping.keys.len;
        if (!p.splits or n == 0 or p.sends and id == p.root or p.regroups(id)) return null;
        var value: ?c.ProgramId = null;
        for (grouping.calls) |call| if (call.distinct) {
            if (call.kind != .count or call.filter != null) return null;
            if (value) |known| if (known != call.arg.?) return null;
            value = call.arg.?;
        } else switch (call.kind) {
            .count => {},
            // Nobody asks what a finer group's sum is, but it would have to fit its type, and only a wide one may not.
            .sum => if (p.programs.of(call.arg.?).field.lane() != .int) return null,
            .min, .max => switch (p.programs.of(call.arg.?).field.lane()) {
                .int, .wide => {},
                .boolean, .double, .bytes => return null,
            },
            else => return null,
        };
        const of = value orelse return null;
        const meaning = p.programs.of(of).field.meaning;
        if (meaning == .null_only or meaning.isOpaque()) return null;
        if (try p.setsPay(under, grouping.keys, of) or try p.haveBits(under, grouping.keys, of)) return null;
        // What a group has of the other calls takes up to so much more.
        var each: u64 = 0;
        for (grouping.calls) |call| if (!call.distinct) {
            each += if (call.kind == .count) @sizeOf(u64) else 3 * @sizeOf(u64);
        };
        p.split = true;
        if (!hasRoomApart(try p.bytesApart(under, grouping.keys, of) +| p.guesses[under.index()].rows *| each, p.peak)) p.crowded = true;
        var calls: std.ArrayList(c.Call) = .empty;
        for (grouping.calls) |call| if (!call.distinct) try calls.append(p.arena, call);
        return .{ .keys = try std.mem.concat(p.arena, c.ProgramId, &.{ grouping.keys, &.{of} }), .calls = calls.items };
    }

    /// Whether `byValues` finds something to do for the groups `id`.
    fn canSplit(p: *Planner, id: c.RelationId) !bool {
        p.splits = true;
        defer p.splits = false;
        const relation = p.relationAt(id);
        return try p.byValues(id, relation.inputs[0], relation.does.group) != null;
    }

    /// The groups of `id`, made of those that `byValues` says, which have the columns `fields`.
    fn ofFiner(p: *Planner, id: c.RelationId, fields: c.Schema) !c.GroupPlan {
        const grouping = p.relationAt(id).does.group;
        const n = grouping.keys.len;
        const keys = try p.arena.alloc(c.ProgramId, n);
        for (keys, 0..) |*key, slot| key.* = try p.programs.column(fields, slot);
        var totals: std.ArrayList(c.Total) = .empty;
        const answers = try p.arena.alloc(c.Answer, grouping.calls.len);
        var slot = n;
        for (answers, grouping.calls) |*answer, call| {
            if (!call.distinct) slot += 1;
            const arg = try p.programs.column(fields, if (call.distinct) n else slot);
            const wide = p.programs.of(arg).field.lane() == .wide;
            answer.* = .{
                .of = try addTotal(&totals, p.arena, .{
                    .arg = arg,
                    .keep = if (call.distinct) .count else switch (call.kind) {
                        .count => .int,
                        .sum => .wide,
                        .min => if (wide) .min_wide else .min_int,
                        .max => if (wide) .max_wide else .max_int,
                        else => unreachable, // see `byValues`
                    },
                }),
                .as = if (!call.distinct and call.kind == .count) .counted else .itself,
            };
        }
        return .{ .keys = keys, .totals = totals.items, .answers = answers };
    }

    /// Of `byValues`: the columns of `id` that its finer groups have too, and their value.
    fn finerSchema(p: *const Planner, id: c.RelationId, finer: c.Grouping) !c.Schema {
        const own = p.relationAt(id).schema;
        const n = finer.keys.len - 1;
        const fields = try p.arena.alloc(c.Field, finer.keys.len + finer.calls.len);
        @memcpy(fields[0..n], own[0..n]);
        fields[n] = p.programs.of(finer.keys[n]).field;
        var at = n + 1;
        for (own[n..], p.callsOf(id)) |field, call| if (!call.distinct) {
            fields[at] = field;
            at += 1;
        };
        std.debug.assert(at == fields.len);
        return fields;
    }

    fn callsOf(p: *const Planner, id: c.RelationId) []const c.Call {
        return p.relationAt(id).does.group.calls;
    }

    /// Whether the rows of a group wait for each other until all of its DISTINCT values are there. If the rows were `counted`
    /// to leave most groups out, there may be too little memory for anything else.
    fn valuesWait(p: *Planner, under: c.RelationId, grouping: c.Grouping, counted: bool) !c.GroupPlan.Wait {
        var bytes: u64 = 0;
        var all_have_bits = true;
        for (grouping.calls) |call| {
            if (!call.distinct or try p.setsPay(under, grouping.keys, call.arg.?)) continue;
            if (try p.bitsPay(under, grouping.keys, call.arg.?) != null) continue;
            if (counted and !p.yields) return .always;
            bytes +|= try p.bytesApart(under, grouping.keys, call.arg.?);
            // A row doesn't wait only if each of its values has a bit.
            all_have_bits = all_have_bits and try p.haveBits(under, grouping.keys, call.arg.?);
        }
        if (bytes == 0) return .no;
        if (counted) return if (hasRoomApart(bytes, p.peak)) .unless_uneven else .always;
        if (all_have_bits) return .always;
        // Of the largest groups each can have more rows than a worker's share. If they don't all have room to wait, what is
        // too much goes to sets in the end, and then that takes longer than sets from the start.
        if (p.top) |top| if (top.loop == .candidates) {
            var words: u64 = 1 + grouping.keys.len;
            for (grouping.calls) |call| words += if (call.arg) |arg| wordsOf(p, arg) else 0;
            if (p.guesses[under.index()].rows *| (words * @sizeOf(u64)) <= p.peak / 2) return .always;
        };
        if (p.tries and p.canTry(under)) p.tried = true;
        return p.howApart(under, bytes);
    }

    /// Whether values of relation `under` that have no bits wait, if it takes so many `bytes` that they don't. If they do so
    /// in an attempt of their own, that and the one after it are the same at every limit: a plan that held more at a
    /// larger one could leave too little for the query. The limit only says whether the first may give way to the other.
    fn howApart(p: *const Planner, under: c.RelationId, bytes: u64) c.GroupPlan.Wait {
        const has_room = hasRoomApart(bytes, p.peak);
        if (!p.canTry(under) or !p.tries and !p.tried) return if (has_room) .no else .always;
        if (!p.tries) return .no;
        return if (has_room) .unless_uneven else .always;
    }

    /// Whether to let the values wait first could be worth it though they needn't. If more than a read had to be done again,
    /// that could take longer than all that can be won.
    fn canTry(p: *const Planner, under: c.RelationId) bool {
        return p.phases.items.len == 0 and p.sourceBelow(under) != null;
    }

    /// All rows of a group wait for the same worker. If one group has more than a worker's share of all rows of relation
    /// `under`, the other workers then have nothing to do, and nobody knows that before the rows are read. If the values
    /// don't wait, all workers tell them apart, however many one group has. That takes more memory: about so many bytes, as
    /// far as anybody knows. What nobody knows counts for nothing, so that it's no reason to wait.
    /// A row without a value takes nothing where each worker has room for all groups, and the footers can say how many
    /// these are.
    fn bytesApart(p: *const Planner, under: c.RelationId, keys: []const c.ProgramId, value: c.ProgramId) !u64 {
        const from = p.guesses[under.index()];
        var bytes: u64 = from.rows *| (24 + 8 * keys.len);
        for (keys) |key| bytes +|= from.bytesOf(p.programs, key);
        if (!p.scan_all and p.areFew(under, keys)) if (p.storedAs(under, value)) |stored_| {
            const facts, const column = stored_;
            const nulls = (try facts.column(.of(column))).nulls orelse 0;
            const all = @max(1, facts.rows orelse 1);
            bytes = @intCast(@as(u128, bytes) * (all -| nulls) / all);
        };
        return bytes +| from.bytesOf(p.programs, value);
    }

    /// Whether the values of all groups have bits, or at least those of the largest. These don't wait, and for the others to
    /// wait is the least work.
    fn haveBits(p: *const Planner, under: c.RelationId, keys: []const c.ProgramId, value: c.ProgramId) !bool {
        return try p.bitsPay(under, keys, value) != null or try p.bitsPay(under, null, value) != null;
    }

    /// With less memory than this the groups or sets often have no room to grow, and in the end one worker does it all.
    fn hasRoomApart(bytes: u64, memory: usize) bool {
        return bytes *| 4 <= @as(u64, memory) *| 3 or memory == std.math.maxInt(usize);
    }

    /// Whether to put each value of relation `under` into a set at once, because there is too little memory for all rows to
    /// wait until those of their group are there. This is the one case in which it has to be guessed. With room for all
    /// they wait, and then the rows say how many of them repeat. Without it, those that don't fit go to sets of all
    /// workers while the input comes in, and that takes up to four times as long as to fill own sets from the start if there
    /// are few groups and most rows have a value that was there shortly before. The footers say neither, but how much room
    /// a column takes tells enough to choose between two ways to the same answer. For texts it doesn't.
    fn setsPay(p: *const Planner, under: c.RelationId, keys: []const c.ProgramId, value: c.ProgramId) !bool {
        // With fixed sizes nothing goes by the limit. And above a join, say, rows with room for all don't wait either.
        if (!p.fixed and p.sourceBelow(under) != null and
            hasRoomApart(try p.bytesApart(under, keys, value), p.peak)) return false;
        if (!p.areFew(under, keys)) return false;
        const facts, const column = p.storedAs(under, value) orelse return false;
        if (column >= facts.unpacked.len) return false;
        const bytes = facts.unpacked[column] orelse return false;
        const each = bytesEach(p.programs.of(value).field.meaning) orelse return false;
        return bytes <= (facts.rows orelse return false) *| each / 2;
    }

    /// Whether the footers say that rows of relation `under` make few groups by these keys.
    fn areFew(p: *const Planner, under: c.RelationId, keys: []const c.ProgramId) bool {
        var groups: u64 = 1;
        for (keys) |key| {
            // One value goes with any of the keys of a joined table, and then most rows bring a new pair however few there
            // are. For those the values wait, unless they have bits.
            if (p.storedAs(under, key) == null) return false;
            // Hardly any value takes less than four bytes in a dictionary.
            groups *|= p.keysAtOnce(under, key, 4) orelse return false;
        }
        return groups <= most_with_sets;
    }

    /// Between which numbers `value` is, if few groups have so many different ones of them that a bit for each is likely
    /// to be the least work. Then all bits of a worker stay about as close by as the rows' values themselves. The
    /// footers may promise too much or too little: what has no bit goes to a set, or waits. Without `keys` it is only for
    /// groups that turn out to have very many rows.
    fn bitsPay(p: *const Planner, under: c.RelationId, keys: ?[]const c.ProgramId, value: c.ProgramId) !?c.KeysPlan.Span {
        if (p.scan_all) return null; // then nothing the footers say of the values is used, not even to choose
        var groups: u64 = if (keys == null) 64 else 1;
        for (keys orelse &.{}) |key| {
            const each = bytesEach(p.programs.of(key).field.meaning) orelse 4;
            groups *|= p.keysAtOnce(under, key, each) orelse return null;
        }
        if (groups > most_with_sets) return null;
        const facts, const column = p.storedAs(under, value) orelse return null;
        const span = (try facts.column(.of(column))).bounds orelse return null;
        if (span.hi < span.lo) return null;
        const last = @as(u64, @bitCast(span.hi)) -% @as(u64, @bitCast(span.lo));
        return if (groups *| (last / 8 + 1) <= facts.rows orelse return null) span else null;
    }

    /// About how many values of `key` the rows of relation `under` have at a time, if each takes so many bytes in a
    /// dictionary. Rows that are read have those of a row group. But a table that was joined to them gives its rows in
    /// any order, even if it is sorted, so there it is what all of its row groups have.
    fn keysAtOnce(p: *const Planner, under: c.RelationId, key: c.ProgramId, each: u64) ?u64 {
        const program = p.programs.of(key);
        if (program.does != .column) return null;
        const place, const joined = p.passedOn(under, program.does.column) orelse return null;
        const facts, const column = p.stored(place) orelse return null;
        if (column >= facts.dictionaries.len) return null;
        const bytes = facts.dictionaries[column] orelse return null;
        const segments = facts.segments orelse return null;
        return @max(1, bytes / each / if (joined) 1 else @max(1, segments));
    }

    /// How many bytes a value takes in a plain page. Null if they aren't all as long.
    fn bytesEach(meaning: c.Meaning) ?u64 {
        return switch (meaning) {
            .int => |int| if (int.bits <= 32) 4 else int.bits / 8,
            .float => |float| if (float == .f64) 8 else 4,
            .decimal => |decimal| if (decimal.precision <= 9) 4 else if (decimal.precision <= 18) 8 else 16,
            .time => |clock| if (clock.unit == .millis) 4 else 8,
            .timestamp => 8,
            .date => 4,
            else => null,
        };
    }

    /// What the footers say of the source's column that a key over relation `id` is, and which one that is.
    fn storedAs(p: *const Planner, id: c.RelationId, key: c.ProgramId) ?struct { c.Facts, usize } {
        const program = p.programs.of(key);
        if (program.does != .column) return null;
        return p.stored(p.origin(id, program.does.column) orelse return null);
    }

    fn stored(p: *const Planner, place: Origin) ?struct { c.Facts, usize } {
        return .{ p.sourceOf(place.relation).facts orelse return null, (place.slot.physical() orelse return null).id.index() };
    }

    /// The first rows by a source's column are wanted. Let the read begin where the footers promise the best values, so
    /// that the sort can tell early when nothing that is left can matter. What is never read can't fail either, so
    /// this is only for a query none of whose steps can fail on a row.
    fn bestFirst(p: *Planner, from: []const Draft, id: c.RelationId, sort: c.SortPlan) void {
        const limit = sort.limit orelse return;
        // The sort holds so many rows for each of the segments that are read at once.
        if (from.len != 1 or sort.keys.len == 0 or limit +| sort.offset > most_held) return;
        for (sort.keys) |key| if (p.programs.canFail(key.expr)) return;
        const key = p.programs.of(sort.keys[0].expr);
        if (key.does != .column) return;
        const place = p.origin(id, key.does.column) orelse return;
        const target = p.readOf(from[0]) orelse return;
        if (target.relation != place.relation) return;
        if (p.canHaveFailed(from[0])) return;
        const plan = &target.op.read;
        if (plan.first_rows != null) return;
        const all = p.keepsAll(from[0]);
        plan.best_first = .{
            .column = (place.slot.physical() orelse return).id,
            .direction = sort.keys[0].direction,
            .nulls = sort.keys[0].nulls,
            .wanted = if (all) limit +| sort.offset else null,
        };
    }

    /// Whether one of the steps so far can fail on a row. What a read leaves out never comes to them, so nothing that
    /// comes after them may make it leave out more.
    fn canHaveFailed(p: *const Planner, one: Draft) bool {
        for (one.steps.items) |before| {
            const op = p.stepAt(before).op;
            if (p.canFail(op) or p.strict and isOfJoin(op)) return true;
            // A key of the table that it looks in may have failed already. It says so once a row gets there.
            if (op == .probe) switch (p.stepAt(op.probe.held()).op) {
                inline .build, .keys => |table| for (table.keys) |key| if (p.programs.canFail(key)) return true,
                else => {},
            };
        }
        return false;
    }

    fn isOfJoin(op: c.Step.Op) bool {
        return op == .probe or op == .rows and op.rows.for_join;
    }

    /// An attempt on pairs skips the joins of an arm that can give no rows. See `Arm.drops`.
    fn markDrops(p: *const Planner, one_attempt: *c.Attempt) !void {
        one_attempt.on_pairs = true;
        const phases = try p.arena.dupe(c.Phase, one_attempt.phases);
        for (phases) |*its| {
            const now = try p.arena.dupe(c.Arm, its.arms);
            for (now) |*one| {
                var drops: std.ArrayList(c.StepId) = .empty;
                for (one.steps) |id| switch (one_attempt.steps[id.index()].op) {
                    .probe => |probe| if (switch (probe.does) {
                        .pair => |pair| pair.unmatched == .drop,
                        inline .keep, .keep_if => |keep| keep.when == .there,
                    }) try drops.append(p.arena, id),
                    .rows => |rows| if (!rows.for_join and p.canFail(.{ .rows = rows })) break,
                    else => break,
                };
                one.drops = drops.items;
            }
            its.arms = now;
        }
        one_attempt.phases = phases;
    }

    /// Tell each read after how many rows a LIMIT without an order may be met. Where every row counts or the file is
    /// remote, the reader delays later segments until enough rows by footer are through (`.segments`). For local
    /// filtered or joined reads, later workers wait only for the first surviving nonempty segment's first tile
    /// (`.first_tile`) so a selective query loses at most one tile while a quick LIMIT starts only one worker.
    fn mayStop(p: *Planner, from: []const Draft, rows: usize) void {
        for (from) |one| {
            const target = p.stepAt(one.read);
            if (target.op != .read) continue;
            const plan = &target.op.read;
            if (plan.best_first != null) continue;
            const keeps_all = p.keepsAll(one);
            if (plan.first_rows) |limit| switch (limit) {
                .about => continue,
                .exact => |n| if (from.len == 1 and keeps_all and rows >= n) continue,
            };
            plan.wanted = .{
                .rows = rows,
                .keeps_all = keeps_all,
                .first_tile = !(keeps_all or p.sourceAt(plan.source).remote),
            };
        }
    }

    /// Whether an attempt may be through before it has read a table to its end.
    fn stopsEarly(one: c.Attempt) bool {
        return for (one.steps) |its| {
            if (its.op == .read and (its.op.read.wanted != null or its.op.read.best_first != null)) break true;
        } else false;
    }

    /// Whether every row that the read of an arm finds goes on to the arm's keeper.
    fn keepsAll(p: *Planner, one: Draft) bool {
        const plan = p.stepAt(one.read).op.read;
        return plan.cuts.len == 0 and plan.filter == null and for (one.steps.items) |id| {
            const op = p.stepAt(id).op;
            if (op != .rows or op.rows.filter != null) break false;
        } else true;
    }

    fn canFail(p: *const Planner, op: c.Step.Op) bool {
        return p.programs.stepCanFail(op);
    }

    /// Whether a column is known to have hardly more values than are `wanted` of it.
    fn few(source: c.Source, column: c.ColumnId, wanted: u64) !bool {
        const facts = source.facts orelse return false;
        const most = (try facts.column(column)).distinct_upper orelse return false;
        return most <= wanted *| 4;
    }

    /// Whether counting all values of a text column takes less time than to look first for those with the largest
    /// counts, and then to count again: if the dictionaries are small beside the rows, nearly each of these only needs
    /// its code. That says nothing for certain, so it decides no more than which way is tried first.
    fn countsAtOnce(p: *const Planner, top: Top) !bool {
        const group = p.relationAt(top.group);
        const facts, const column = p.storedAs(group.inputs[0], group.does.group.keys[top.key.?]) orelse return false;
        if (column >= facts.dictionaries.len) return false;
        const bytes = facts.dictionaries[column] orelse return false;
        return bytes <= (facts.rows orelse return false) / 2;
    }

    /// Look at the key alone, in a read of its own before `from`, to find which groups can be among those that are
    /// wanted. Then `from` itself needs only their rows.
    fn onlyTop(p: *Planner, top: Top, from: []const Draft) !void {
        const group = p.relationAt(top.group);
        const key = group.does.group.keys[top.key.?];
        const found = try p.firstLook(top);
        if (p.programs.of(key).field.lane() == .bytes) p.readCodes(from);
        try p.narrowToKeys(from, group.inputs[0], p.programs.of(key).does.column, found, true);
    }

    /// The step that holds what a first look finds.
    fn firstLook(p: *Planner, top: Top) !c.StepId {
        const group = p.relationAt(top.group);
        const input = group.inputs[0];
        const grouping = group.does.group;
        const keys = if (top.loop == .cells)
            top.loop.cells.keys
        else if (top.key != null)
            try p.arena.dupe(c.ProgramId, grouping.keys[top.key.?..][0..1])
        else
            grouping.keys;
        const from = try p.arms(input);
        for (keys) |key| if (top.loop == .candidates or p.programs.of(key).field.lane() == .bytes) p.readCodes(from);
        const first = switch (top.loop) {
            .first => |first| first,
            .candidates => |wanted| {
                const n = for (grouping.calls, 0..) |call, i| {
                    if (call.kind == .count and call.arg == null and call.filter == null) break i;
                } else unreachable;
                const rows: c.Grouping = .{ .keys = keys, .calls = grouping.calls[n..][0..1] };
                const plan = try grouped(p.arena, p.programs, rows, p.relationAt(input).schema, .{ .candidates = wanted });
                // The next read leaves out rows, so what can fail in one of them has to fail here.
                if (grouping.calls.len > 1) for (from) |one| {
                    const read_ = &p.stepAt(one.read).op.read;
                    read_.unread = try p.unread(input, keys, p.sourceAt(read_.source).may_not_fit);
                };
                const found = try p.phase(from, top.group, &.{}, .{ .group = plan });
                p.stepAt(found).schema = try std.mem.concat(p.arena, c.Field, &.{ group.schema[0..1], group.schema[1 + n ..][0..1] });
                return found;
            },
            .cells => |asked| {
                const by = try p.enoughFor(input, keys, from);
                const its = if (by) |some| blk: {
                    const all = try p.arena.alloc(c.ProgramId, some.keys.len);
                    for (all, some.keys) |*key, i| key.* = keys[i];
                    break :blk all;
                } else keys;
                if (p.countsByCode(top.group, from, its)) p.readCodes(from);
                var can_fail: std.ArrayList(c.ProgramId) = .empty;
                for (keys) |key| if (p.programs.canFail(key)) try can_fail.append(p.arena, key);
                const asked_for = try std.mem.concat(p.arena, c.ProgramId, &.{ its, can_fail.items });
                for (asked_for) |key| p.askForCodes(from, input, key);
                // The next read leaves out no row, so what can fail in it has to fail here too, if it comes first.
                for (from) |one| {
                    const read_ = &p.stepAt(one.read).op.read;
                    read_.unread = try p.unread(input, asked_for, p.sourceAt(read_.source).may_not_fit);
                }
                return p.phase(from, top.group, &.{}, .{ .cells = .{
                    .keys = its,
                    .can_fail = can_fail.items,
                    .rows = p.rowsInto(top.group),
                    .how = asked.how,
                    .wanted = asked.wanted,
                    .values = if (asked.values) |some| some.most else null,
                } });
            },
            .few => unreachable, // there is none
        };
        switch (first.order) {
            .by_value => |by| p.bestFirst(from, input, .{
                .keys = &.{.{ .expr = keys[0], .direction = by.direction, .nulls = by.nulls }},
                .limit = first.wanted,
            }),
            .appearance => {},
        }
        for (from) |one| {
            const read_ = &p.stepAt(one.read).op.read;
            if (top.key != null) read_.unread = try p.unread(input, keys, &.{});
            // It is keys that are counted, not rows.
            if (read_.best_first) |*by| by.wanted = null;
            if (first.order == .appearance) {
                read_.first_rows = .{ .about = c.GroupPlan.First.look };
                // One page after another, since the first few are likely to do.
                if (p.sourceAt(read_.source).remote) read_.window = .{ .segments = 1, .bytes = least_ahead_bytes };
            }
        }
        const plan: c.GroupPlan = .{ .keys = keys, .totals = &.{}, .loop = .{ .first = first } };
        const found = try p.phase(from, top.group, &.{}, .{ .group = plan });
        if (top.key) |key| p.stepAt(found).schema = group.schema[key..][0..1];
        return found;
    }

    /// Whoever keeps a relation needs the columns that all its readers look at. One that reads it again for itself leaves
    /// out those that only the others do.
    fn leaveOut(p: *Planner, arm_: c.Arm, into: c.StepId) !void {
        const plan = &p.stepAt(arm_.read).op.read;
        const all = try p.arena.alloc(bool, p.stepAt(into).schema.len);
        @memset(all, true);
        var looks = all;
        var at = arm_.steps.len + 1;
        while (at > 0) : (at -= 1) {
            const id = if (at > arm_.steps.len) into else arm_.steps[at - 1];
            const width = if (at > 1) p.stepAt(arm_.steps[at - 2]).schema.len else plan.columns.len;
            looks = try p.looksAt(p.stepAt(id).op, looks, width);
        }
        plan.unread = try p.unlooked(plan.columns, looks);
    }

    /// Which of the `width` columns that a step is given it looks at, if those that say so in `wanted` matter of what it
    /// hands on. A column that it only passes on it doesn't look at itself.
    fn looksAt(p: *const Planner, op: c.Step.Op, wanted: []const bool, width: usize) ![]bool {
        const looks = try p.arena.alloc(bool, width);
        @memset(looks, false);
        const Look = struct {
            programs: *const Programs,
            looks: []bool,
            pub fn call(ctx: @This(), id: c.ProgramId, _: Programs.ProgramUse) !void {
                // Of a pair of rows, the columns after these are the held one's.
                for (ctx.programs.of(id).reads) |slot| if (slot < ctx.looks.len) {
                    ctx.looks[slot] = true;
                };
            }
        };
        const look: Look = .{ .programs = p.programs, .looks = looks };
        switch (op) {
            .rows => |rows| {
                if (rows.filter) |filter| try look.call(filter, .{ .input = .first });
                if (rows.project) |project| {
                    for (project, wanted) |id, matters| {
                        if (matters or p.programs.of(id).does != .column) try look.call(id, .{ .input = .first });
                    }
                } else for (looks, wanted) |*one, matters| {
                    one.* = one.* or matters;
                }
            },
            .probe => |probe| {
                try Programs.forEachStepProgram(op, look);
                // It asks for the type of each that it hands on, whether that matters there or not.
                for (probe.out) |from| if (from == .this) {
                    looks[from.this] = true;
                };
            },
            .group, .keys, .cells => try Programs.forEachStepProgram(op, look),
            .build => |build| {
                try Programs.forEachStepProgram(op, look);
                for (build.holds) |slot| looks[slot] = true;
            },
            .read, .regroup, .marks, .sort, .limit, .window, .scalar => @memset(looks, true),
        }
        return looks;
    }

    /// The columns of a source that nobody looks at if all that is wanted of relation `id` are these keys. `except`
    /// those that are to be read all the same.
    fn unread(
        p: *const Planner,
        id: c.RelationId,
        keys: []const c.ProgramId,
        except: []const c.ColumnId,
    ) ![]const c.ColumnId {
        const relation = p.relationAt(id);
        const source = if (relation.does == .source) relation else p.relationAt(relation.inputs[0]);
        const columns = source.does.source.columns;
        const looks = try p.arena.alloc(bool, columns.len);
        @memset(looks, false);
        const project = if (relation.does == .rows) relation.does.rows.project else null;
        if (relation.does == .rows) if (relation.does.rows.filter) |filter| {
            for (p.programs.of(filter).reads) |slot| looks[slot] = true;
        };
        // Those that only pass a column on don't look at it.
        if (project) |all| for (all) |program| if (p.programs.of(program).does != .column) {
            for (p.programs.of(program).reads) |slot| looks[slot] = true;
        };
        for (keys) |key| for (p.programs.of(key).reads) |slot| {
            const all = project orelse {
                looks[slot] = true;
                continue;
            };
            for (p.programs.of(all[slot]).reads) |below| looks[below] = true;
        };
        for (columns, looks) |slot, *look| {
            const own = slot.physical() orelse continue;
            if (std.mem.indexOfScalar(c.ColumnId, except, own.id) != null) look.* = true;
        }
        return p.unlooked(columns, looks);
    }

    /// The columns that no slot in `looks` is of. Several slots can be of one column.
    fn unlooked(p: *const Planner, columns: []const c.ReadSlot, looks: []const bool) ![]const c.ColumnId {
        var none: std.ArrayList(c.ColumnId) = .empty;
        for (columns) |slot| {
            const own = slot.physical() orelse continue;
            const looked = for (columns, looks) |one, look| {
                if (look and one.reads(own.id)) break true;
            } else false;
            if (!looked) try none.append(p.arena, own.id);
        }
        return none.items;
    }

    /// The columns of the file that make up the answer, if it has them just as they are there: in the same order, and
    /// each in the groups that are around it.
    fn asInFile(p: *const Planner, root: c.RelationId) !?[]const c.ColumnId {
        var columns: std.ArrayList(c.ColumnId) = .empty;
        if (p.bound.shape) |all| {
            for (all) |one| if (!try p.addColumns(root, one, 0, &columns)) return null;
        } else for (0..p.relationAt(root).schema.len) |slot| {
            if (!try p.addColumn(root, slot, 0, &columns)) return null;
        }
        for (columns.items, 0..) |column, i| if (i > 0 and column.index() <= columns.items[i - 1].index()) return null;
        return if (columns.items.len > 0) columns.items else null;
    }

    fn addColumns(p: *const Planner, root: c.RelationId, one: c.Bound.Shape, depth: usize, to: *std.ArrayList(c.ColumnId)) !bool {
        switch (one.is) {
            .column => |column| return p.addColumn(root, column.slot, depth, to),
            .group => |group| {
                for (group.fields) |field| if (!try p.addColumns(root, field, depth + 1, to)) return false;
                return true;
            },
            .avg_state => return false,
        }
    }

    /// Whether `slot` of the answer is a column of its file just as it is, `depth` groups deep there too.
    fn addColumn(p: *const Planner, root: c.RelationId, slot: usize, depth: usize, to: *std.ArrayList(c.ColumnId)) !bool {
        const place = p.origin(root, slot) orelse return false;
        const own = (place.slot.physical() orelse return false).id;
        try to.append(p.arena, own);
        for (p.sourceOf(place.relation).nested) |one| if (one.column == own) return one.path.len == depth + 1;
        return depth == 0;
    }

    /// The answer is columns of one source as they are, and its rows are all those that `plan`, the read of that source,
    /// can't leave out. So the chunks of a row group that passes as a whole can be copied without a look inside.
    fn whole(p: *const Planner, root: c.RelationId, plan: c.ReadPlan) !bool {
        if (plan.first_rows != null) return false;
        const columns = try p.asInFile(root) orelse return false;
        if (!handsOut(plan, columns)) return false;
        var filter: ?c.ProgramId = null;
        var id = root;
        while (true) : (id = p.relationAt(id).inputs[0]) switch (p.relationAt(id).does) {
            .rows => |rows| {
                // Nobody evaluates anything over a copy. A column that fails has to, even if the answer leaves it out.
                if (rows.project) |all| for (all) |program| if (p.programs.canFail(program)) return false;
                const one = rows.filter orelse continue;
                // Nor does anybody filter a copy. So the reader has to know the whole filter, and it knows no more than
                // one, over the columns of its file.
                if (filter != null or p.relationAt(p.relationAt(id).inputs[0]).does != .source) return false;
                filter = one;
            },
            .source => |source| {
                const s = p.sourceAt(source.id);
                if (columns.len != s.schema.len and !p.copiesSome(s, columns)) return false;
                if (p.encodes and !needsCopy(s, columns)) return false;
                if (filter) |one| {
                    if (columns.len != s.schema.len or !try p.isWholeFilter(source.columns, plan, one)) return false;
                } else if (plan.filter != null or plan.cuts.len > 0) return false;
                for (columns) |column| {
                    for (s.unsupported) |one| if (one.column == column) {
                        if (one.reason != .copy_only) return false;
                        if (filter != null) return false;
                    };
                    switch (s.schema[column.index()].meaning) {
                        // Rows that a filter leaves are written with FLOAT16 as DOUBLE, and copied row groups can't be.
                        .float => |float| if (filter != null and float == .f16) return false,
                        // From values it is only written as INT64 nanoseconds. So it's all or nothing.
                        .int96, .float_list => if (filter != null or !s.copies_all) return false,
                        else => {},
                    }
                }
                return true;
            },
            else => return false,
        };
    }

    /// Whether one of these columns is written as another type, or not at all, unless it is copied.
    fn needsCopy(source: c.Source, columns: []const c.ColumnId) bool {
        for (source.unsupported) |one| if (std.mem.indexOfScalar(c.ColumnId, columns, one.column) != null) return true;
        for (source.nested) |one| if (std.mem.indexOfScalar(c.ColumnId, columns, one.column) != null) return true;
        return for (columns) |column| switch (source.schema[column.index()].meaning) {
            .int96 => break true,
            .float => |float| if (float == .f16) break true,
            else => {},
        } else false;
    }

    /// Whether these columns are copied though the file has more: if they were asked for with `--columns`, or if there are
    /// groups or lists among them. Others that a query selects are encoded again.
    fn copiesSome(p: *const Planner, source: c.Source, columns: []const c.ColumnId) bool {
        if (p.some_columns or p.bound.shape != null) return true;
        for (columns) |column| if (source.schema[column.index()].meaning == .float_list) return true;
        return for (source.unsupported) |one| {
            if (one.reason == .copy_only and std.mem.indexOfScalar(c.ColumnId, columns, one.column) != null) break true;
        } else false;
    }

    /// Whether a copy by this read has just these columns, in this order.
    fn handsOut(plan: c.ReadPlan, columns: []const c.ColumnId) bool {
        if (plan.filter) |filter| if (filter.only.len > 0) return false;
        var n: usize = 0;
        for (plan.columns) |slot| {
            const own = slot.physical() orelse return false;
            if (own.wants != .value or std.mem.indexOfScalar(c.ColumnId, plan.unread, own.id) != null) continue;
            if (n == columns.len or own.id != columns[n]) return false;
            n += 1;
        }
        return n == columns.len;
    }

    /// Whether the read knows all of `filter`: it was told of it, and each condition is one of its cuts.
    fn isWholeFilter(p: *const Planner, slots: []const c.ReadSlot, plan: c.ReadPlan, filter: c.ProgramId) !bool {
        const told = plan.filter orelse return false; // which is so if nothing may be left out unread
        if (told.program != filter or !told.implied) return false;
        const demands = try p.programs.demands(p.arena, filter);
        if (!demands.exact or demands.scalars.items.len > 0 or demands.disj.items.len > 0) return false;
        if (demands.list.items.len == 0 or demands.list.items.len != plan.cuts.len) return false;
        return for (demands.list.items, plan.cuts) |asked, cut| {
            if (cut != .column or !slots[asked.slot].reads(cut.column.id)) break false;
            if (cut.column.keep_null != asked.keep_null or std.meta.activeTag(cut.column.set) != asked.set) break false;
        } else true;
    }
};
