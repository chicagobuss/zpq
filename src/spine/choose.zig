//! From what a query means to how it runs: `Bound` in, `Plan` out. Nothing after this file decides anything.
//!
//! Every relation is a list of arms: reads whose rows, one arm after another, are the relation's rows. A step that
//! passes rows on goes to the end of each arm. A step that must see all rows first takes the arms into a phase of
//! their own, and its result is one new arm that reads what the phase sealed.

const std = @import("std");
const c = @import("contract.zig");
const Programs = @import("meaning/programs.zig").Programs;

pub const Settings = struct {
    workers: usize = 1,
    /// Bytes for the whole query, or null for no limit.
    memory: ?usize = null,
    /// The answer goes where whole row groups can be copied as they are.
    copies: bool = false,
};

/// How often one source is read at once when it is far away, and what its row groups may take up while they wait.
const requests = 8;
const ahead_bytes = 64 << 20;

pub fn choose(arena: std.mem.Allocator, bound: *const c.Bound, programs: *const Programs, settings: Settings) !c.Plan {
    var p: Planner = .{
        .arena = arena,
        .bound = bound,
        .programs = programs,
        .copies = settings.copies,
        .workers = @max(1, settings.workers),
        .peak = settings.memory orelse std.math.maxInt(usize),
        .readers = try arena.alloc(usize, bound.relations.len),
    };
    @memset(p.readers, 0);
    for (bound.relations) |relation| for (relation.inputs) |input| {
        p.readers[input] += 1;
    };
    // From the quickest to the one that needs the least. Each names the later one that takes over if it fails.
    var attempts: std.ArrayList(c.Attempt) = .empty;
    if (p.topCounts()) |top| {
        p.top = top;
        try attempts.append(arena, try p.attempt());
        p.top = null;
    }
    const usual = attempts.items.len;
    try attempts.append(arena, try p.attempt());
    // One worker holds one worker's share of everything, so it can still succeed where many ran out of memory.
    if (p.workers > 1) {
        p.workers = 1;
        try attempts.append(arena, try p.attempt());
    }
    for (attempts.items, 0..) |*one, i| {
        var edges: std.ArrayList(c.Edge) = .empty;
        if (i < usual) try edges.append(arena, .{ .reason = .proof, .target = @intCast(usual) });
        if (i + 1 < attempts.items.len) try edges.append(arena, .{ .reason = .capacity, .target = @intCast(attempts.items.len - 1) });
        one.edges = edges.items;
    }
    return .{ .bound = bound, .attempts = attempts.items };
}

/// The groups with the largest counts are wanted, and no others: `group` is that relation.
const Top = struct { group: c.Id, wanted: usize };

/// A column as it stands in a source, which `relation` reads.
const Origin = struct { relation: c.Id, column: c.Id };

const Draft = struct { read: c.Id, steps: std.ArrayList(c.Id) = .empty };

const Planner = struct {
    arena: std.mem.Allocator,
    bound: *const c.Bound,
    programs: *const Programs,
    copies: bool,
    workers: usize,
    peak: usize,
    top: ?Top = null,
    /// By relation: how many others read it, and the step that holds it in full, once there is one.
    readers: []usize,
    sealed: []?c.Id = &.{},
    steps: std.ArrayList(c.Step) = .empty,
    phases: std.ArrayList(c.Phase) = .empty,

    fn attempt(p: *Planner) !c.Attempt {
        const relations = p.bound.relations;
        p.steps = .empty;
        p.phases = .empty;
        p.sealed = try p.arena.alloc(?c.Id, relations.len);
        @memset(p.sealed, null);

        const root = relations[p.bound.root];
        var last: c.Step.Op = .{ .limit = .{} };
        var from = p.bound.root;
        if (root.does == .sort and root.does.sort.keys.len == 0) {
            last.limit = .{ .limit = root.does.sort.limit, .offset = root.does.sort.offset };
            from = root.inputs[0];
        }
        // LIMIT 0 needs no input to know its answer.
        const arms_ = if (last.limit.limit == 0) &.{} else try p.arms(from);
        if (p.copies and try p.whole(p.bound.root)) {
            p.steps.items[arms_[0].read].op.read.mode = .raw;
            last = .copy;
        }
        if (last == .limit and last.limit.limit != null) for (arms_) |one| {
            const op = &p.steps.items[one.read].op;
            if (op.* == .read) op.read.window.may_stop_early = true;
        };
        const answer = try p.phase(arms_, p.bound.root, &.{}, last);
        return .{
            .steps = p.steps.items,
            .phases = p.phases.items,
            .root = answer,
            .workers = p.workers,
            .budget = .{ .peak = p.peak },
        };
    }

    // ---- relations to arms ----

    fn arms(p: *Planner, id: c.Id) anyerror![]Draft {
        const relation = p.bound.relations[id];
        if (p.sealed[id] == null) switch (relation.does) {
            // What several others read is worked out once. A source is cheaper to read again than to keep.
            .source => return p.arm(try p.read(id)),
            .rows, .join, .union_all => {
                const from = try p.passing(id);
                if (p.readers[id] < 2) return from;
                p.sealed[id] = try p.phase(from, id, &.{}, .{ .sort = .{} });
            },
            .group => |grouping| {
                const from = try p.arms(relation.inputs[0]);
                if (p.top) |top| if (top.group == id) try p.onlyCandidates(top, from);
                p.sealed[id] = try p.phase(from, id, &.{}, .{ .group = grouping.plan(.general) });
            },
            .window => |window| p.sealed[id] = try p.phase(try p.arms(relation.inputs[0]), id, &.{}, .{ .window = window }),
            .sort => |sort| {
                if (sort.limit == 0) return &.{};
                p.sealed[id] = try p.phase(try p.arms(relation.inputs[0]), id, &.{}, .{ .sort = sort });
            },
        };
        return p.arm(p.sealed[id].?);
    }

    /// The arms of a relation that needs no more than one row, or one row and a join's table, at a time.
    fn passing(p: *Planner, id: c.Id) ![]Draft {
        const relation = p.bound.relations[id];
        switch (relation.does) {
            .rows => |rows| {
                const from = try p.arms(relation.inputs[0]);
                if (rows.filter) |filter| {
                    const cuts = try p.programs.cuts(p.arena, filter);
                    for (cuts.list.items) |cut| try p.narrow(from, relation.inputs[0], cut.column.id, .{ .cut = cut });
                    if (cuts.exact) try p.settle(from, relation.inputs[0], rows);
                }
                for (from) |*one| try one.steps.append(p.arena, try p.step(id, &.{}, .{ .rows = rows }));
                return from;
            },
            .join => |join| {
                const right = relation.inputs[1];
                const table = try p.phase(try p.arms(right), right, &.{}, .{ .build = join.build(false) });
                const from = try p.arms(relation.inputs[0]);
                if ((join.kind == .inner or join.kind == .semi) and join.left_keys.len == 1) {
                    const key = p.programs.of(join.left_keys[0]);
                    if (key.does == .column) try p.narrow(from, relation.inputs[0], key.does.column, .{ .keys_of = table });
                }
                for (from) |*one| try one.steps.append(p.arena, try p.step(id, &.{table}, .{ .probe = join.probe(table) }));
                return from;
            },
            .union_all => return std.mem.concat(p.arena, Draft, &.{ try p.arms(relation.inputs[0]), try p.arms(relation.inputs[1]) }),
            else => unreachable,
        }
    }

    fn arm(p: *Planner, from: c.Id) ![]Draft {
        const one = try p.arena.alloc(Draft, 1);
        one[0] = .{ .read = from };
        return one;
    }

    /// A read of the whole source `id`. While the steps above it are planned, `narrow`, `settle` and `onlyCandidates` add
    /// what it can leave out.
    fn read(p: *Planner, id: c.Id) !c.Id {
        const source = p.bound.relations[id].does.source;
        return p.step(id, &.{}, .{ .read = .{
            .source = source.id,
            .columns = source.columns,
            .window = if (p.bound.sources[source.id].remote) .{
                .jobs = requests,
                .segments = p.workers + requests,
                .bytes = @min(ahead_bytes, p.peak / 2),
            } else .{},
        } });
    }

    /// Run `from` into the step `op`, which holds all it is given or, in the last phase, hands it out.
    fn phase(p: *Planner, from: []const Draft, id: c.Id, inputs: []const c.Id, op: c.Step.Op) !c.Id {
        const keeper = try p.step(id, inputs, op);
        const list = try p.arena.alloc(c.Arm, from.len);
        for (list, from) |*one, draft| one.* = .{ .read = draft.read, .steps = draft.steps.items };
        try p.phases.append(p.arena, .{ .arms = list, .into = keeper });
        return keeper;
    }

    fn step(p: *Planner, id: c.Id, inputs: []const c.Id, op: c.Step.Op) !c.Id {
        try p.steps.append(p.arena, .{
            .relation = id,
            .inputs = try p.arena.dupe(c.Id, inputs),
            .schema = p.bound.relations[id].schema,
            .op = op,
        });
        return @intCast(p.steps.items.len - 1);
    }

    // ---- reading less ----

    /// Column `slot` of relation `id`, if it is a source's column passed on, and rows come from that one place.
    fn origin(p: *const Planner, id: c.Id, slot: usize) ?Origin {
        const relation = p.bound.relations[id];
        switch (relation.does) {
            .source => |source| return .{ .relation = id, .column = source.columns[slot] },
            .rows => |rows| {
                if (rows.project.len == 0) return p.origin(relation.inputs[0], slot);
                const program = p.programs.of(rows.project[slot]);
                return if (program.does == .column) p.origin(relation.inputs[0], program.does.column) else null;
            },
            .join => {
                const left = relation.inputs[0];
                return if (slot < p.bound.relations[left].schema.len) p.origin(left, slot) else null;
            },
            else => return null,
        }
    }

    const Less = union(enum) {
        /// Known now, except that its column is still a slot of the relation.
        cut: c.Cut,
        /// The keys that this earlier step will have sealed.
        keys_of: c.Id,
    };

    /// Rows whose column `slot` of relation `id` lies outside of `less` are of no use to anyone. Tell the reads they
    /// come from.
    fn narrow(p: *Planner, from: []const Draft, id: c.Id, slot: usize, less: Less) !void {
        const place = p.origin(id, slot) orelse return;
        for (from) |one| {
            const target = &p.steps.items[one.read];
            if (target.op != .read or target.relation != place.relation) continue;
            var cut: c.Cut = undefined;
            switch (less) {
                .cut => |known| {
                    cut = known;
                    cut.column.id = place.column;
                },
                .keys_of => |producer| {
                    cut = .{ .after_seal = .{ .producer = producer, .target = .{ .column = place.column } } };
                    target.inputs = try std.mem.concat(p.arena, c.Id, &.{ target.inputs, &.{producer} });
                },
            }
            target.op.read.cuts = try std.mem.concat(p.arena, c.Cut, &.{ target.op.read.cuts, &.{cut} });
        }
    }

    /// The filter of `rows` asks no more of source `id` than the read's cuts do. Where the reader sees that a whole row
    /// group passes, the filter has no work, and columns that only it reads need not be there.
    fn settle(p: *Planner, from: []const Draft, id: c.Id, rows: c.RowsPlan) !void {
        if (p.bound.relations[id].does != .source) return;
        const columns = p.bound.relations[id].does.source.columns;
        var only: std.ArrayList(c.Id) = .empty;
        for (p.programs.of(rows.filter.?).reads) |slot| {
            const wanted = rows.project.len == 0 or for (rows.project) |program| {
                if (std.mem.indexOfScalar(usize, p.programs.of(program).reads, slot) != null) break true;
            } else false;
            if (!wanted) try only.append(p.arena, columns[slot]);
        }
        for (from) |one| p.steps.items[one.read].op.read.filter = .{ .program = rows.filter.?, .only = only.items };
    }

    // ---- quicker ways ----

    /// `SELECT key, count(*) ... GROUP BY key ORDER BY count(*) DESC LIMIT n` over one text column of a source.
    fn topCounts(p: *const Planner) ?Top {
        for (p.bound.relations) |relation| {
            if (relation.does != .sort) continue;
            const sort = relation.does.sort;
            if (sort.limit == null or sort.keys.len == 0 or sort.keys[0].direction != .desc) continue;
            var slot = p.programs.of(sort.keys[0].expr).does.column;
            var id = relation.inputs[0];
            // Through the SELECT list, but not through a HAVING, which may drop large counts and let smaller ones in,
            // and not if anyone else reads these groups.
            while (p.readers[id] == 1 and p.bound.relations[id].does == .rows) : (id = p.bound.relations[id].inputs[0]) {
                const rows = p.bound.relations[id].does.rows;
                if (rows.filter != null) break;
                const program = p.programs.of(rows.project[slot]);
                if (program.does != .column) break;
                slot = program.does.column;
            }
            if (p.bound.relations[id].does != .group or p.readers[id] != 1 or slot != 1) continue;
            const group = p.bound.relations[id].does.group;
            if (group.keys.len != 1 or group.calls.len != 1 or group.calls[0].kind != .count or group.calls[0].arg != null) continue;
            const key = p.programs.of(group.keys[0]);
            if (key.does != .column or key.field.ty != .text) continue;
            const place = p.origin(p.bound.relations[id].inputs[0], key.does.column) orelse continue;
            const source = p.bound.sources[p.bound.relations[place.relation].does.source.id];
            // The counts of the first read say nothing about a file that changed before the second.
            if (!source.canReplayPinned()) continue;
            const wanted = sort.limit.? +| sort.offset;
            // With so few keys, counting all of them once is less work than reading twice.
            if (factsOf(source, place.column).distinct_upper) |most| if (most <= wanted *| 4) continue;
            return .{ .group = id, .wanted = wanted };
        }
        return null;
    }

    fn factsOf(source: c.Source, column: c.Id) c.ColumnFacts {
        const facts = source.facts orelse return .{};
        return if (column < facts.columns.len) facts.columns[column] else .{};
    }

    /// Read `from` once before, counting by dictionary code only, to find the keys that can be among the largest. Then
    /// `from` itself needs only their rows.
    fn onlyCandidates(p: *Planner, top: Top, from: []const Draft) !void {
        const grouping = p.bound.relations[top.group].does.group;
        const first = try p.arms(p.bound.relations[top.group].inputs[0]);
        for (first) |one| p.steps.items[one.read].op.read.mode = .codes;
        const found = try p.phase(first, top.group, &.{}, .{ .group = grouping.plan(.{ .candidates = top.wanted }) });
        for (from) |one| p.steps.items[one.read].op.read.mode = .codes;
        const group = p.bound.relations[top.group];
        try p.narrow(from, group.inputs[0], p.programs.of(grouping.keys[0]).does.column, .{ .keys_of = found });
    }

    /// The answer is every column of one source, in order, and its rows are all those that pass the reader's cuts. So a
    /// row group that passes as a whole can be copied without a look inside.
    fn whole(p: *const Planner, root: c.Id) !bool {
        for (p.bound.relations[root].schema, 0..) |_, slot| {
            const place = p.origin(root, slot) orelse return false;
            if (place.column != slot) return false;
        }
        var id = root;
        while (true) : (id = p.bound.relations[id].inputs[0]) switch (p.bound.relations[id].does) {
            .rows => |rows| if (rows.filter) |filter| if (!(try p.programs.cuts(p.arena, filter)).exact) return false,
            .source => |source| return p.bound.sources[source.id].schema.len == p.bound.relations[root].schema.len,
            else => return false,
        };
    }
};
