//! Columns that only the last rows of a query need.
//!
//! ORDER BY with a LIMIT keeps a few rows, and often most of what it shows of them had no part in finding them: the
//! name and the address of a customer beside the sum of what they bought. Reading, holding and handing on such texts
//! for every customer is most of the work then. Here the same query is put together so that the table is held for its
//! key alone, and read once more at the end for the few keys that are left.
//!
//! That is the same answer only if the table has each key once. No file says so, but the step that holds it sees it,
//! before a row of the other side is read. So this is a second form of the query beside the first, and each join that
//! it rests on says so (`Join.once`). If one of them is no such join, the first form is run. The table may have been held
//! without the rows that another join was about to drop. So the second read, which has all of them, sees to it too.
//!
//! The columns of a file that is sorted itself, or of the rows that a condition leaves of it, are left for later in the
//! same way. There the first read hands on which row of the file each one is (`ReadSlot.position`), and the second one
//! asks for these. No two rows are the same one, so nothing has to be proved.
//!
//! The second read finds the rows that the first one has found, whatever the footers say of its keys.
//!
//! The rows come in the same order, as the last ones are put in theirs before anything is added to them.

const std = @import("std");
const c = @import("../contract.zig");
const enough = @import("enough.zig");
const Programs = @import("programs.zig").Programs;

/// More rows than this at the end aren't few.
const most_wanted = 4096;
/// A table with fewer rows is read before two more steps have started. And it has to have many times the rows that are
/// wanted, or most of it is read twice.
const least_rows = 1 << 14;
const least_times = 16;
/// To come back to a store for the last rows takes a round trip more. It has to spare more bytes than would come
/// meanwhile, and that depends on the line, which nobody knows.
const least_spared = c.least_spared;

pub const Form = struct {
    bound: c.Bound,
    /// Whether it is the same query only if each table has its keys once.
    rests_on_proof: bool,
};

/// The query in that form, or null if it has no such columns. `bound` has its joins in their order, but none of them says
/// yet which columns it passes on.
///
/// Subqueries that stand for a value aren't part of the new form: it uses the same. If one of them reads something that
/// the rest of the query reads too, there is no new form. In the usual one that is worked out once for both, and what
/// only one of them asks for doesn't get to the files. Here it would be done for each, so it would be more work, and a
/// footer that says something false could leave rows out that the usual form has.
pub fn of(arena: std.mem.Allocator, programs: *Programs, bound: *const c.Bound) !?Form {
    const all = bound.relations;
    for (all) |relation| {
        if (relation.does == .sort and wantedOf(relation.does.sort) != null) break;
    } else return null;
    var l: Later = .{
        .arena = arena,
        .programs = programs,
        .bound = bound,
        .readers = try arena.alloc(usize, all.len),
        .changes = try arena.alloc(Later.Change, all.len),
        .now = try arena.alloc(c.RelationId, all.len),
    };
    @memset(l.readers, 0);
    @memset(l.changes, .{});
    l.readers[bound.root.index()] = 1;
    const for_value = try arena.alloc(bool, all.len);
    @memset(for_value, false);
    for (bound.scalars) |scalar| for_value[scalar.relation.index()] = true;
    var at = all.len;
    while (at > 0) {
        at -= 1;
        // One that only a subquery reads has no readers here.
        if (l.readers[at] > 0 and for_value[at]) return null;
        for (all[at].inputs) |input| {
            if (l.readers[at] > 0) l.readers[input.index()] += 1;
            if (for_value[at]) for_value[input.index()] = true;
        }
    }
    l.risky = try l.risks();
    var any = false;
    for (all, l.readers, 0..) |relation, readers, i| {
        if (readers > 0 and relation.does == .sort) any = try l.look(.of(i)) or any;
    }
    if (!any) return null;
    const rests = for (l.changes) |change| {
        if (change.once) break true;
    } else false;
    return .{ .bound = try l.done(), .rests_on_proof = rests };
}

/// How many rows a sort looks for, if that is a few.
fn wantedOf(sort: c.SortPlan) ?usize {
    const wanted = (sort.limit orelse return null) +| sort.offset;
    return if (sort.keys.len > 0 and wanted > 0 and wanted <= most_wanted) wanted else null;
}

const Later = struct {
    arena: std.mem.Allocator,
    programs: *Programs,
    bound: *const c.Bound,
    /// By relation: how many others read it, or one for the root. None if it isn't part of the query without its
    /// subqueries.
    readers: []usize,
    /// See `risks`.
    risky: []const []const bool = &.{},
    changes: []Change,
    /// By relation: what stands for it in the new form.
    now: []c.RelationId,
    relations: std.ArrayList(c.Bound.Relation) = .empty,

    /// What becomes of a relation.
    const Change = struct {
        /// A join: the new form rests on its right side having each key once.
        once: bool = false,
        /// A grouping: the keys that it does without, since the others tell its groups apart and nobody reads these.
        dropped: ?[]const bool = null,
        /// A sort: the tables that are read once more for its rows, and by column of the sort where it is found then.
        fetched: []const Fetch = &.{},
        columns: []const ?Found = &.{},
        /// Rows worked out from others: the columns of those that it hands on behind its own, since a sort above asks a
        /// table for them.
        more: []const usize = &.{},
        /// A source: behind its columns comes which row it is.
        placed: bool = false,
    };

    const Fetch = struct {
        from: union(enum) {
            /// The join that has held this table before.
            join: c.RelationId,
            /// The source that the rows come from. The key is which row of it each one is.
            source: c.RelationId,
        },
        /// Where the last rows have each of its keys.
        keys: []const Found,
    };

    /// A column of a sort's rows, those from `Change.more` among them, or of a table that has been fetched for them, by
    /// its place there.
    const Found = struct { fetch: ?usize = null, slot: usize };

    /// What a column of the last rows is a copy of.
    const Origin = struct {
        /// A join, whose right side it is a column of, or another relation that rows start from.
        relation: c.RelationId,
        held: bool,
        slot: usize,

        fn eql(a: Origin, b: Origin) bool {
            return a.relation == b.relation and a.held == b.held and a.slot == b.slot;
        }
    };

    fn relationAt(l: *const Later, id: c.RelationId) c.Bound.Relation {
        return l.bound.relations[id.index()];
    }

    fn columnOf(l: *const Later, id: c.ProgramId) ?usize {
        const program = l.programs.of(id);
        return if (program.does == .column) program.does.column else null;
    }

    // ---- which columns ----

    /// Finds out what can be left for later in the rows that `id` sorts. False if nothing, or if it isn't worth it.
    fn look(l: *Later, id: c.RelationId) !bool {
        const sort = l.relationAt(id);
        const wanted = wantedOf(sort.does.sort) orelse return false;
        const input = sort.inputs[0];
        const width = sort.schema.len;

        // Straight below the sort: the joins, or a grouping of what they give.
        const base = l.below(input) orelse return false;
        if (l.relationAt(base).does == .source) return l.lookInFile(id, base, wanted);
        const group: ?c.Grouping = switch (l.relationAt(base).does) {
            .group => |group| group,
            .join => null,
            else => return false,
        };
        const risky = l.risky[base.index()];
        const found = if (group != null) try enough.of(l.arena, l.bound, l.programs, l.relationAt(base).inputs[0], group.?.keys) orelse return false else null;
        const free: ?[]bool = if (group) |own| free: {
            const free = try l.arena.alloc(bool, own.keys.len);
            @memset(free, true);
            for (found.?.keys) |key| free[key] = false;
            for (free, risky[0..free.len]) |*is_free, can_fail| is_free.* = is_free.* and !can_fail;
            break :free free;
        } else null;

        // What the order goes by has to be there before it.
        const ordered = try l.arena.alloc(bool, width);
        @memset(ordered, false);
        for (sort.does.sort.keys) |key| for (l.programs.of(key.expr).reads) |slot| {
            ordered[slot] = true;
        };
        const read = try l.readOf(input, try l.neededFirst(input, ordered));
        const origins = try l.arena.alloc(?Origin, width);
        const can_wait = try l.arena.alloc(bool, width);
        for (origins, can_wait, 0..) |*origin, *can, slot| {
            const there = l.passed(input, slot);
            origin.* = if (there) |own| l.originOf(base, own) else null;
            can.* = !ordered[slot] and origin.* != null and origin.*.?.held and !read[there.?] and
                if (free) |keys| there.? < keys.len and keys[there.?] else !risky[there.?];
        }

        // A text is what it is worth waiting for. The key of its own table is what that is asked for.
        var f: Fetching = .{ .l = l, .base = base, .origins = origins, .late = try l.arena.alloc(bool, width) };
        for (f.late, origins, can_wait, sort.schema) |*late, origin, can, field| {
            late.* = can and field.lane() == .bytes and !l.isKey(origin.?);
        }
        for (f.late, origins) |*late, origin| if (late.*) {
            late.* = try f.fetch(origin.?.relation) != null;
        };
        const worth = for (f.late, origins) |late, origin| {
            if (!late) continue;
            if (l.rowsOf(l.relationAt(origin.?.relation).inputs[1]).? >= @max(least_rows, wanted *| least_times)) break true;
        } else false;
        if (!worth) return false;
        // The other columns of those tables come with them.
        for (f.late, origins, can_wait, 0..) |*late, origin, can, slot| {
            if (can and !f.asked(slot) and f.placeOf(origin.?.relation) != null) late.* = true;
        }

        const columns = try l.arena.alloc(?Found, width);
        const early = try l.arena.alloc(bool, width);
        for (columns, early, f.late, origins) |*column, *is_early, late, origin| {
            column.* = if (late) .{ .fetch = f.placeOf(origin.?.relation).?, .slot = origin.?.slot } else null;
            is_early.* = !late;
        }
        l.changes[id.index()] = .{ .fetched = f.list.items, .columns = columns };
        for (f.list.items) |one| l.changes[one.from.join.index()].once = true;
        for (try l.handOn(input, f.more.items), width..) |there, slot| std.debug.assert(there == slot);
        if (free) |keys| {
            for (f.more.items) |slot| keys[slot] = false;
            for (try l.readOf(input, early), 0..) |is_read, slot| if (slot < keys.len and is_read) {
                keys[slot] = false;
            };
            l.changes[base.index()].dropped = keys;
            for (found.?.once) |join| l.changes[join.index()].once = true;
        }
        return true;
    }

    /// The same if the rows come straight from the source `base`.
    fn lookInFile(l: *Later, id: c.RelationId, base: c.RelationId, wanted: usize) !bool {
        const from = l.relationAt(base);
        const source = l.bound.sources[from.does.source.id.index()];
        if (!source.canReplayPinned()) return false;
        const rows = (source.facts orelse return false).rows orelse return false;
        if (rows > std.math.maxInt(i64) or rows < @max(least_rows, wanted *| least_times)) return false;

        const sort = l.relationAt(id);
        const input = sort.inputs[0];
        const ordered = try l.arena.alloc(bool, sort.schema.len);
        @memset(ordered, false);
        for (sort.does.sort.keys) |key| for (l.programs.of(key.expr).reads) |slot| {
            ordered[slot] = true;
        };
        const read = try l.readOf(input, try l.neededFirst(input, ordered));
        const columns = try l.arena.alloc(?Found, sort.schema.len);
        var any = false;
        for (columns, ordered, 0..) |*column, is_ordered, slot| {
            column.* = null;
            if (is_ordered) continue;
            const own = l.passed(input, slot) orelse continue;
            if (read[own] or l.risky[base.index()][own]) continue;
            column.* = .{ .fetch = 0, .slot = own };
            any = true;
        }
        if (!any or source.remote and !try l.paysFromAfar(id, base, wanted, columns)) return false;
        // Behind the columns of the source, and then behind those of the sort.
        const place = try l.handOn(input, try l.arena.dupe(usize, &.{from.schema.len}));
        const keys = try l.arena.dupe(Found, &.{.{ .slot = place[0] }});
        l.changes[base.index()].placed = true;
        l.changes[id.index()] = .{
            .fetched = try l.arena.dupe(Fetch, &.{.{ .from = .{ .source = base }, .keys = keys }}),
            .columns = columns,
        };
        return true;
    }

    /// Whether a store is asked for enough less if it is asked for these columns at the end, for the last rows alone.
    fn paysFromAfar(l: *Later, id: c.RelationId, base: c.RelationId, wanted: usize, columns: []const ?Found) !bool {
        const own = l.relationAt(base).does.source;
        const sort = l.relationAt(id);
        var cuts: std.ArrayList(c.Cut) = .empty;
        var at = sort.inputs[0];
        while (l.relationAt(at).does == .rows) : (at = l.relationAt(at).inputs[0]) {
            const filter = l.relationAt(at).does.rows.filter orelse continue;
            for ((try l.programs.demands(l.arena, filter)).list.items) |d| {
                const slot = l.passed(l.relationAt(at).inputs[0], d.slot) orelse continue;
                const column = own.columns[slot].physical() orelse continue;
                try cuts.append(l.arena, .{ .column = .{ .id = column.id, .set = d.set, .keep_null = d.keep_null } });
            }
        }
        const key = sort.does.sort.keys[0];
        const by: ?c.BestFirst = by: {
            const slot = l.passed(sort.inputs[0], l.columnOf(key.expr) orelse break :by null) orelse break :by null;
            const column = own.columns[slot].physical() orelse break :by null;
            break :by .{ .column = column.id, .direction = key.direction, .nulls = key.nulls };
        };
        var later: std.ArrayList(c.ColumnId) = .empty;
        for (columns) |found| {
            const column = own.columns[(found orelse continue).slot].physical() orelse continue;
            if (std.mem.indexOfScalar(c.ColumnId, later.items, column.id) == null) try later.append(l.arena, column.id);
        }
        const facts = l.bound.sources[own.id.index()].facts.?;
        return try facts.spares(.{ .wanted = wanted, .by = by, .cuts = cuts.items }, later.items) >= least_spared;
    }

    /// Let these columns of the relation below, as `below` finds it, come along to `id`. Where they are there then.
    fn handOn(l: *Later, id: c.RelationId, slots: []const usize) ![]const usize {
        const relation = l.relationAt(id);
        if (relation.does != .rows or slots.len == 0) return slots;
        const there = try l.handOn(relation.inputs[0], slots);
        if (relation.does.rows.project == null) return there;
        l.changes[id.index()].more = there;
        const behind = try l.arena.alloc(usize, slots.len);
        for (behind, relation.schema.len..) |*slot, at| slot.* = at;
        return behind;
    }

    /// The relation whose rows come to `id` one by one, each worked out from one, if nobody else reads them on the way.
    fn below(l: *const Later, start: c.RelationId) ?c.RelationId {
        var id = start;
        while (true) {
            if (l.readers[id.index()] != 1) return null;
            const relation = l.relationAt(id);
            if (relation.does != .rows) return id;
            id = relation.inputs[0];
        }
    }

    /// The column of that relation that column `start` of `id` is.
    fn passed(l: *const Later, id: c.RelationId, start: usize) ?usize {
        const relation = l.relationAt(id);
        if (relation.does != .rows) return start;
        const slot = if (relation.does.rows.project) |project| l.columnOf(project[start]) orelse return null else start;
        return l.passed(relation.inputs[0], slot);
    }

    /// The columns of the sort's rows that are worked out before it: those that it goes by, and those that are no copy of
    /// another one. What these read is there then, and nobody has to get it once more.
    fn neededFirst(l: *const Later, input: c.RelationId, ordered: []const bool) ![]const bool {
        const first = try l.arena.dupe(bool, ordered);
        for (first, 0..) |*one, slot| one.* = one.* or l.passed(input, slot) == null;
        return first;
    }

    /// Which columns of that relation are read if those in `wanted` are wanted of `id`, or whatever is wanted of it.
    fn readOf(l: *const Later, id: c.RelationId, wanted: []const bool) ![]const bool {
        const relation = l.relationAt(id);
        if (relation.does != .rows) return wanted;
        const rows = relation.does.rows;
        const read = try l.arena.alloc(bool, l.relationAt(relation.inputs[0]).schema.len);
        if (rows.project) |project| {
            @memset(read, false);
            for (project, wanted) |program, is_wanted| if (is_wanted or l.programs.canFail(program)) {
                for (l.programs.of(program).reads) |slot| read[slot] = true;
            };
        } else @memcpy(read, wanted);
        if (rows.filter) |filter| for (l.programs.of(filter).reads) |slot| {
            read[slot] = true;
        };
        return l.readOf(relation.inputs[0], read);
    }

    /// By relation and column: whether something can fail where it is worked out, anywhere on its way from the files. In
    /// the usual form that is done for every row, and a query that fails there has to fail in this one too. So nobody may
    /// do without such a column, or have it only for the last rows.
    fn risks(l: *const Later) ![]const []const bool {
        const all = try l.arena.alloc([]const bool, l.bound.relations.len);
        // Inputs come first.
        for (all, l.bound.relations, l.readers) |*own, relation, readers| {
            const can = try l.arena.alloc(bool, if (readers > 0) relation.schema.len else 0);
            own.* = can;
            if (readers == 0) continue;
            @memset(can, false);
            const under: []const bool = if (relation.inputs.len > 0) all[relation.inputs[0].index()] else &.{};
            switch (relation.does) {
                .source => |source| for (l.bound.sources[source.id.index()].may_not_fit) |id| {
                    for (can, source.columns) |*one, slot| one.* = one.* or slot.reads(id);
                },
                .rows => |rows| if (rows.project) |project| l.risksOf(project, under, can) else @memcpy(can, under),
                .group => |group| {
                    @memset(can[group.keys.len..], true); // Nobody has looked into the calls.
                    l.risksOf(group.keys, under, can[0..group.keys.len]);
                },
                .join => {
                    @memcpy(can[0..under.len], under);
                    if (can.len > under.len) @memcpy(can[under.len..], all[relation.inputs[1].index()]);
                },
                .sort => @memcpy(can, under),
                .union_all => for (relation.inputs) |input| for (can, all[input.index()]) |*one, other| {
                    one.* = one.* or other;
                },
                .regroup, .window => @memset(can, true), // Nor into these.
            }
        }
        return all;
    }

    fn risksOf(l: *const Later, programs: []const c.ProgramId, under: []const bool, can: []bool) void {
        for (programs, can) |program, *one| one.* = l.programs.canFail(program) or for (l.programs.of(program).reads) |slot| {
            if (under[slot]) break true;
        } else false;
    }

    /// Down from a grouping or a join along the rows that are read, not those that are held.
    fn originOf(l: *const Later, start: c.RelationId, start_slot: usize) ?Origin {
        var id = start;
        var slot = start_slot;
        while (true) {
            const relation = l.relationAt(id);
            switch (relation.does) {
                .rows => |rows| if (rows.project) |project| {
                    slot = l.columnOf(project[slot]) orelse return null;
                },
                .group => |group| {
                    if (id != start) break;
                    if (slot >= group.keys.len) return null;
                    slot = l.columnOf(group.keys[slot]) orelse return null;
                },
                .join => {
                    const width = l.relationAt(relation.inputs[0]).schema.len;
                    if (slot >= width) return .{ .relation = id, .held = true, .slot = slot - width };
                },
                .source, .regroup, .window, .sort, .union_all => break,
            }
            id = relation.inputs[0];
        }
        return .{ .relation = id, .held = false, .slot = slot };
    }

    /// Whether a column of a held table is one of the keys that it is held by.
    fn isKey(l: *const Later, origin: Origin) bool {
        return for (l.relationAt(origin.relation).does.join.right_keys) |key| {
            if (l.columnOf(key) == origin.slot) break true;
        } else false;
    }

    /// How many rows a table has that can be read again, all of them, and is the same both times. Null if it is no such
    /// table. With a condition it would have to be asked of all rows again, and what it leaves out saves texts already.
    fn rowsOf(l: *const Later, id: c.RelationId) ?u64 {
        const relation = l.relationAt(id);
        switch (relation.does) {
            .source => |from| {
                const source = l.bound.sources[from.id.index()];
                return if (source.canReplayPinned()) (source.facts orelse return null).rows else null;
            },
            .rows => |rows| return if (rows.filter == null) l.rowsOf(relation.inputs[0]) else null,
            else => return null,
        }
    }

    /// The tables to read once more, each after those that it takes a key from.
    const Fetching = struct {
        l: *Later,
        /// What the last rows are worked out from: a grouping or a join.
        base: c.RelationId,
        origins: []const ?Origin,
        /// By column of the last rows: it isn't there yet when they are found.
        late: []bool,
        list: std.ArrayList(Fetch) = .empty,
        /// Columns of `base` that only a table is asked for by. The last rows get them behind their own.
        more: std.ArrayList(usize) = .empty,

        fn placeOf(f: *const Fetching, join: c.RelationId) ?usize {
            return for (f.list.items, 0..) |one, i| {
                if (one.from.join == join) break i;
            } else null;
        }

        /// Whether a table is asked for by this column of the last rows.
        fn asked(f: *const Fetching, slot: usize) bool {
            for (f.list.items) |one| for (one.keys) |key| {
                if (key.fetch == null and key.slot == slot) return true;
            };
            return false;
        }

        /// The place of the table that `join` holds, if its row can be found again for each of the last rows.
        fn fetch(f: *Fetching, id: c.RelationId) error{OutOfMemory}!?usize {
            if (f.placeOf(id)) |there| return there;
            const l = f.l;
            const relation = l.relationAt(id);
            const join = relation.does.join;
            // A row of a LEFT JOIN may have a key that is there, and yet have found nothing.
            if (join.kind != .inner and join.residual != null) return null;
            if (l.rowsOf(relation.inputs[1]) == null) return null;
            const keys = try l.arena.alloc(Found, join.right_keys.len);
            for (keys, join.left_keys, join.right_keys) |*key, left, right| {
                const own: ?Origin = if (l.columnOf(right)) |slot| .{ .relation = id, .held = true, .slot = slot } else null;
                // What the row was asked with is the same, unless it is a zero: there are two.
                const asked_with = if (l.columnOf(left)) |slot| l.originOf(relation.inputs[0], slot) else null;
                key.* = f.find(own) orelse f.find(asked_with) orelse try f.bring(own) orelse try f.bring(asked_with) orelse other: {
                    const from = asked_with orelse return null;
                    if (!from.held) return null;
                    break :other .{ .fetch = try f.fetch(from.relation) orelse return null, .slot = from.slot };
                };
            }
            try f.list.append(l.arena, .{ .from = .{ .join = id }, .keys = keys });
            return f.list.items.len - 1;
        }

        /// Among the columns that the last rows have.
        fn find(f: *const Fetching, wanted: ?Origin) ?Found {
            const it = wanted orelse return null;
            return for (f.origins, f.late, 0..) |origin, late, slot| {
                if (!late and origin != null and origin.?.eql(it)) break .{ .slot = slot };
            } else null;
        }

        /// Nobody reads it later. But if it is there before the last rows are found, it can come along to them. Not if it
        /// waits itself: then its table is asked first.
        fn bring(f: *Fetching, wanted: ?Origin) !?Found {
            const it = wanted orelse return null;
            for (f.origins, f.late) |origin, late| if (late and origin.?.eql(it)) return null;
            const l = f.l;
            const base = l.relationAt(f.base);
            const width = if (base.does == .group) base.does.group.keys.len else base.schema.len;
            const there = for (0..width) |slot| {
                const origin = l.originOf(f.base, slot) orelse continue;
                if (origin.eql(it)) break slot;
            } else return null;
            const at = std.mem.indexOfScalar(usize, f.more.items, there) orelse f.more.items.len;
            if (at == f.more.items.len) try f.more.append(l.arena, there);
            return .{ .slot = f.origins.len + at };
        }
    };

    // ---- the new form ----

    fn done(l: *Later) !c.Bound {
        for (l.bound.relations, l.readers, l.changes, l.now) |relation, readers, change, *now| {
            if (readers == 0) continue;
            const inputs = try l.arena.alloc(c.RelationId, relation.inputs.len);
            for (inputs, relation.inputs) |*input, old| input.* = l.now[old.index()];
            var does = relation.does;
            var schema = relation.schema;
            switch (does) {
                .join => |*join| join.once = change.once,
                .rows => |*rows| if (change.more.len > 0) {
                    rows.project, schema = try l.withMore(relation, inputs[0], change.more);
                } else if (rows.project == null) {
                    schema = l.relations.items[inputs[0].index()].schema;
                },
                .sort => schema = l.relations.items[inputs[0].index()].schema,
                .source => if (change.placed) {
                    does, schema = try l.placed(relation);
                },
                else => {},
            }
            now.* = if (change.dropped) |dropped|
                try l.fewerKeys(inputs, relation, dropped)
            else
                try l.add(inputs, schema, does);
            if (change.fetched.len > 0) now.* = try l.fetched(now.*, change);
        }
        var out = l.bound.*;
        out.relations = l.relations.items;
        out.scalars = &.{};
        out.root = l.now[l.bound.root.index()];
        return out;
    }

    /// A source, and behind its columns which row it is.
    fn placed(l: *Later, relation: c.Bound.Relation) !struct { @FieldType(c.Bound.Relation, "does"), c.Schema } {
        const from = relation.does.source;
        return .{
            .{ .source = .{
                .id = from.id,
                .columns = try std.mem.concat(l.arena, c.ReadSlot, &.{ from.columns, &.{.position} }),
            } },
            try std.mem.concat(l.arena, c.Field, &.{ relation.schema, &.{.{ .name = "", .meaning = .int64, .nullable = false }} }),
        };
    }

    /// What a relation of rows works out, and behind that these columns of its input as they are.
    fn withMore(
        l: *Later,
        relation: c.Bound.Relation,
        input: c.RelationId,
        more: []const usize,
    ) !struct { []const c.ProgramId, c.Schema } {
        const from = l.relations.items[input.index()].schema;
        const programs = try l.arena.alloc(c.ProgramId, more.len);
        const fields = try l.arena.alloc(c.Field, more.len);
        for (programs, fields, more) |*program, *field, slot| {
            program.* = try l.programs.column(from, slot);
            field.* = from[slot];
        }
        return .{
            try std.mem.concat(l.arena, c.ProgramId, &.{ relation.does.rows.project.?, programs }),
            try std.mem.concat(l.arena, c.Field, &.{ relation.schema, fields }),
        };
    }

    /// The groups without those keys. In their places stands NULL, so that all others stay where they are.
    fn fewerKeys(l: *Later, inputs: []const c.RelationId, relation: c.Bound.Relation, dropped: []const bool) !c.RelationId {
        const old = relation.does.group;
        var keys: std.ArrayList(c.ProgramId) = .empty;
        var schema: std.ArrayList(c.Field) = .empty;
        for (relation.schema, 0..) |field, slot| {
            if (slot < dropped.len and dropped[slot]) continue;
            if (slot < dropped.len) try keys.append(l.arena, old.keys[slot]);
            try schema.append(l.arena, field);
        }
        const groups = try l.add(inputs, schema.items, .{ .group = .{ .keys = keys.items, .calls = old.calls } });
        const project = try l.arena.alloc(c.ProgramId, relation.schema.len);
        var at: usize = 0;
        for (project, relation.schema, 0..) |*program, field, slot| {
            if (slot < dropped.len and dropped[slot]) {
                program.* = try l.programs.constant(field.meaning, null);
                continue;
            }
            program.* = try l.programs.column(schema.items, at);
            at += 1;
        }
        return l.add(try l.arena.dupe(c.RelationId, &.{groups}), relation.schema, .{ .rows = .{ .project = project } });
    }

    /// The rows of `id` with their late columns, all in their places, and nothing behind them. Of each table only the
    /// rows with their keys are read, and each of these rows finds the one that it has found before.
    fn fetched(l: *Later, id: c.RelationId, change: Change) !c.RelationId {
        const last_rows = l.relations.items[id.index()].schema[0..change.columns.len];
        const starts = try l.arena.alloc(usize, change.fetched.len);
        var rows = id;
        for (change.fetched, starts) |one, *start| {
            const before = l.relations.items[rows.index()].schema;
            start.* = before.len;
            const table, const right_keys, const kind = switch (one.from) {
                .join => |id_| held: {
                    const held = l.relationAt(id_);
                    break :held .{ try l.again(held.inputs[1]), held.does.join.right_keys, held.does.join.kind };
                },
                .source => |id_| file: {
                    // Whatever a condition says of its rows, these are known to meet it.
                    const does, const schema = try l.placed(l.relationAt(id_));
                    const place = try l.programs.column(schema, schema.len - 1);
                    break :file .{ try l.add(&.{}, schema, does), try l.arena.dupe(c.ProgramId, &.{place}), .inner };
                },
            };
            const fields = l.relations.items[table.index()].schema;
            const keys = try l.arena.alloc(c.ProgramId, one.keys.len);
            for (keys, one.keys) |*key, from| {
                key.* = try l.programs.column(before, from.slot + if (from.fetch) |n| starts[n] else 0);
            }
            const few = try l.add(try l.arena.dupe(c.RelationId, &.{ table, rows }), fields, .{
                .join = .{ .kind = .semi, .left_keys = right_keys, .right_keys = keys, .again = true, .complete = one.from == .source },
            });
            rows = try l.add(
                try l.arena.dupe(c.RelationId, &.{ rows, few }),
                try std.mem.concat(l.arena, c.Field, &.{ before, fields }),
                .{ .join = .{
                    .kind = kind,
                    .left_keys = keys,
                    .right_keys = right_keys,
                    .once = one.from == .join,
                    .complete = one.from == .source,
                } },
            );
        }
        const all = l.relations.items[rows.index()].schema;
        const project = try l.arena.alloc(c.ProgramId, last_rows.len);
        for (project, change.columns, 0..) |*program, late, slot| {
            program.* = try l.programs.column(all, if (late) |from| starts[from.fetch.?] + from.slot else slot);
        }
        return l.add(try l.arena.dupe(c.RelationId, &.{rows}), last_rows, .{ .rows = .{ .project = project } });
    }

    /// A read of its own, which leaves out most rows and has other columns.
    fn again(l: *Later, id: c.RelationId) !c.RelationId {
        const relation = l.relationAt(id);
        const inputs = try l.arena.alloc(c.RelationId, relation.inputs.len);
        for (inputs, relation.inputs) |*input, old| input.* = try l.again(old);
        return l.add(inputs, relation.schema, relation.does);
    }

    fn add(l: *Later, inputs: []const c.RelationId, schema: c.Schema, does: @FieldType(c.Bound.Relation, "does")) !c.RelationId {
        try l.relations.append(l.arena, .{ .inputs = inputs, .schema = schema, .does = does });
        return .of(l.relations.items.len - 1);
    }
};
