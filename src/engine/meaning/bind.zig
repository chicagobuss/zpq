//! SQL to `Bound`: what the query means, and nothing about how it will run.
//!
//! Every name is looked up where it stands in the parsed tree, with its table and its quotes still there, and is
//! replaced by the slot it means in the relation it reads. After that no name is needed again. In the same way an
//! aggregate call, a grouping key and a window call are replaced by the slot that holds their result, so whatever is
//! left of an expression reads one relation only, or names a column it may not.

const std = @import("std");
const c = @import("../contract.zig");
const lp = @import("liteparser_c");
const sql_names = @import("../../core/expr/sql_names.zig");
const sql_lower = @import("../../core/expr/sql_lower.zig");
const ast = @import("../../core/expr/ast.zig");
const programs_mod = @import("programs.zig");
const conditions_mod = @import("conditions.zig");
const Programs = programs_mod.Programs;
const Place = programs_mod.Place;
const scalar_slot = programs_mod.scalar_slot;
const admit = @import("admit.zig");
const tree = @import("tree.zig");
const shape = @import("shape.zig");
const sets_ = @import("sets.zig");
const called_ = @import("called.zig");
const withs = @import("withs.zig");
const why = @import("why.zig");
const stars = @import("stars.zig");
const diag_mod = @import("../../core/diag.zig");
const remote_url = @import("../../core/remote_url.zig");
const windows_ = @import("windows.zig");
const unseen = @import("unseen.zig");
const Diag = diag_mod.Diag;

pub const Admit = admit.Admit;

const Node = tree.Node;
const Nodes = tree.Nodes;
const Walk = tree.Walk;
const walk = tree.walk;
const slotOf = tree.slotOf;
const list = tree.list;
const Spelling = tree.Spelling;

/// Where the binder learns what a table name stands for.
pub const Catalog = struct {
    ctx: ?*anyopaque = null,
    describe: *const fn (?*anyopaque, std.mem.Allocator, []const u8) anyerror!c.Source,
    /// Whether `--columns` puts this source's columns in the order that it names them in, not in that of the file.
    ordered_columns: ?*const fn (?*anyopaque, c.Source) bool = null,
};

/// Everything in the result lives in `arena`, and the expressions in `programs`.
///
/// The query is parsed and bound once against full source schemas so `*` (and `--columns` / future column-selection
/// clauses) expand against every name before `prune` drops unused columns and compacts slot indices.
pub fn bind(
    arena: std.mem.Allocator,
    programs: *Programs,
    catalog: Catalog,
    sql: []const u8,
    admit_opts: ?Admit,
) !c.Bound {
    return bindNode(arena, programs, catalog, try admit.parseOne(arena, programs.parse, sql, admit_opts), null, false);
}

/// Bind an already-parsed `LP_STMT_SELECT` / `LP_COMPOUND_SELECT` tree (from SQL or CLI flags). `groups`: whether the
/// answer goes to a format that has them.
pub fn bindNode(
    arena: std.mem.Allocator,
    programs: *Programs,
    catalog: Catalog,
    root: *Node,
    column_set: ?[]const []const u8,
    groups: bool,
) !c.Bound {
    var b: Binder = .{ .arena = arena, .programs = programs, .catalog = catalog, .root_columns = column_set, .as_rows = !groups, .is_root = true };
    const table = try b.query(root);
    if (!groups) for (table.columns) |name| {
        if (name.whole) return b.isGroup(table.columns, name);
        if (name.nameless) |path| return b.hasNoName(path);
    };
    // Whether the answer is a copy is for the planner to say. It refuses such a column if not.
    for (table.columns) |name| if (!groups or !name.copy_only) try b.use(name, .presence);
    try b.bindFilters(table.relation, b.scalars.items);
    const wanted = try shape.wanted(arena, table.columns, b.schemaOf(table.relation), groups);
    const kept = try needed(arena, b.relations.items, table.relation, b.scalars.items);
    const places = try prune(arena, b.sources.items, kept.relations, kept.root, programs, wanted, b.scalars.items);
    const slots = try arena.alloc(?usize, places.len);
    for (slots, places) |*slot, place| slot.* = if (place) |one| one.slot else null;
    const answer = kept.relations[kept.root.index()].schema;
    return .{
        .sources = b.sources.items,
        .relations = kept.relations,
        .scalars = b.scalars.items,
        .evaluator = programs.evaluator(),
        .root = kept.root,
        .shape = try shape.of(arena, programs.diag, table.columns, answer, slots, groups),
    };
}

/// What a SELECT from one file alone takes its names for. UPDATE has fewer ways to read a name and asks here, so that
/// it never changes other rows than a SELECT with the same condition shows.
pub const OneFile = struct {
    b: Binder,
    names: []const Name = &.{},

    pub fn init(programs: *Programs, file: *const c.Source, path: []const u8) !OneFile {
        const catalog: Catalog = .{ .ctx = @constCast(file), .describe = given };
        var one: OneFile = .{ .b = .{ .arena = programs.arena, .programs = programs, .catalog = catalog, .as_rows = true } };
        one.names = (try one.b.source(path, std.fs.path.stem(remote_url.openPath(path)))).columns;
        return one;
    }

    fn given(file: ?*anyopaque, _: std.mem.Allocator, _: []const u8) !c.Source {
        return @as(*const c.Source, @ptrCast(@alignCast(file.?))).*;
    }

    /// Refuse `node`, written as `said`, if it isn't `column` to a SELECT. Tell how to name either, or that there is no
    /// way.
    pub fn check(one: *OneFile, node: *Node, said: []const u8, column: c.ColumnId) !void {
        const l: Binder.Lookup = .{ .b = &one.b, .names = one.names, .items = &.{} };
        const slot = try l.find(node) orelse return;
        if (slot == column.index()) return;
        const names = [_][]const u8{ try nameOf(l, slot), try nameOf(l, column.index()) };
        const diag = one.b.programs.diag;
        if (names[0].len == 0 or names[1].len == 0) {
            Diag.refuse(diag, "ambiguous column name `{s}`: UPDATE can't tell the columns that it fits in this file apart", .{said});
        } else Diag.set(diag, said, .{ .ambiguous_column = .{ .one = .of(names[0]), .other = .of(names[1]) } });
        return error.AmbiguousColumn;
    }

    /// What both statements take for the column in `slot`: its name in one piece, or else its path in up to three.
    fn nameOf(l: Binder.Lookup, slot: usize) ![]const u8 {
        const a = l.b.arena;
        const path: []const []const u8 = if (l.names[slot].path.len > 0) l.names[slot].path else &.{l.names[slot].column};
        const parts = try a.alloc([]const u8, path.len);
        for (parts, path) |*part, name| part.* = try tree.quoted(a, name);
        const names = [_][]const u8{ try tree.quoted(a, try std.mem.join(a, ".", path)), try std.mem.join(a, ".", parts) };
        for (names[0..if (path.len > 3) 1 else 2]) |name| {
            const sql = try std.mem.concat(a, u8, &.{ "SELECT ", name });
            const select = try admit.parseOne(a, l.b.programs.parse, sql, null);
            const node = list(select.u.select.result_columns)[0].u.result_column.expr;
            const found = l.find(node) catch |err| if (err == error.OutOfMemory) return err else null;
            if (found == slot) return name;
        }
        return "";
    }
};

/// The same query once its joins are in their order: each now says which columns of its rows go on, so nothing is held
/// or handed on that is only there for a key or a condition before it. The last relation keeps all its columns.
pub fn narrowed(arena: std.mem.Allocator, programs: *Programs, bound: c.Bound) !c.Bound {
    const relations = try arena.dupe(c.Bound.Relation, bound.relations);
    for (relations) |*relation| if (relation.does == .join) {
        relation.does.join.out = try passedOn(arena, programs, bound.relations, relation.*);
    };
    const wanted = try arena.alloc(bool, relations[bound.root.index()].schema.len);
    @memset(wanted, true);
    const scalars = try arena.dupe(c.Bound.Scalar, bound.scalars);
    _ = try prune(arena, bound.sources, relations, bound.root, programs, wanted, scalars);
    var out = bound;
    out.relations = relations;
    out.scalars = scalars;
    return out;
}

/// All columns of a join's rows, but a key of its right side as that of the left one where both are the same. That side
/// needn't be held for it then.
pub fn passedOn(arena: std.mem.Allocator, programs: *const Programs, all: []const c.Bound.Relation, relation: c.Bound.Relation) ![]const usize {
    const out = try arena.alloc(usize, relation.schema.len);
    for (out, 0..) |*slot, i| slot.* = i;
    const join = relation.does.join;
    if (join.kind != .inner) return out;
    const width = all[relation.inputs[0].index()].schema.len;
    for (join.left_keys, join.right_keys) |left_id, right_id| {
        const left = programs.of(left_id);
        const right = programs.of(right_id);
        if (left.does != .column or right.does != .column or !left.field.meaning.eql(right.field.meaning)) continue;
        // 0.0 and -0.0 are equal keys, and so is a NaN of any kind.
        if (left.field.lane() == .double) continue;
        out[width + right.does.column] = left.does.column;
    }
    return out;
}

const Kept = struct { relations: []c.Bound.Relation, root: c.RelationId };

/// Which relations `root` and every scalar subquery are made of. A filter that moved below a join left the old join behind.
fn reached(arena: std.mem.Allocator, all: []const c.Bound.Relation, root: c.RelationId, scalars: []const c.Bound.Scalar) ![]const bool {
    const wanted = try arena.alloc(bool, all.len);
    @memset(wanted, false);
    wanted[root.index()] = true;
    for (scalars) |s| wanted[s.relation.index()] = true;
    var n = wanted.len;
    while (n > 0) {
        n -= 1;
        if (wanted[n]) for (all[n].inputs) |input| {
            wanted[input.index()] = true;
        };
    }
    return wanted;
}

/// Those alone, inputs first.
fn needed(arena: std.mem.Allocator, all: []c.Bound.Relation, root: c.RelationId, scalars: []c.Bound.Scalar) !Kept {
    const wanted = try reached(arena, all, root, scalars);
    const place = try arena.alloc(c.RelationId, wanted.len);
    var kept: std.ArrayList(c.Bound.Relation) = .empty;
    for (all[0..wanted.len], wanted, place) |relation, is_wanted, *new| if (is_wanted) {
        new.* = .of(kept.items.len);
        const inputs = try arena.alloc(c.RelationId, relation.inputs.len);
        for (inputs, relation.inputs) |*input, old| input.* = place[old.index()];
        try kept.append(arena, .{ .inputs = inputs, .schema = relation.schema, .does = relation.does });
    };
    for (scalars) |*s| s.relation = place[s.relation.index()];
    return .{ .relations = kept.items, .root = place[root.index()] };
}

/// What the rest of a query needs a column for, each more than the one before.
const Need = enum {
    nothing,
    presence,
    value,

    fn raise(need: *Need, to: Need, changed: *bool) void {
        if (@backingInt(need.*) >= @backingInt(to)) return;
        need.* = to;
        changed.* = true;
    }

    /// Both are the same column, before and after a relation that passes it on.
    fn same(before: []Need, after: []Need, changed: *bool) void {
        for (before, after) |*x, *y| {
            x.raise(y.*, changed);
            y.raise(x.*, changed);
        }
    }

    /// The same, but what is needed before alone isn't passed on.
    fn passed(before: []Need, after: []Need, changed: *bool) void {
        for (before, after) |*x, *y| {
            x.raise(y.*, changed);
            if (y.* != .nothing) y.raise(x.*, changed);
        }
    }
};

/// Whether `rel` only leaves out rows of a source. Then it can leave out the columns too that it alone looks at.
fn isFilterOfSource(relations: []const c.Bound.Relation, rel: c.Bound.Relation) bool {
    return rel.does == .rows and rel.does.rows.project == null and rel.does.rows.filter != null and
        relations[rel.inputs[0].index()].does == .source;
}

/// Drop unused columns from every bound relation and compact slot indices in place, allocating fresh schema slices so
/// relations that originally shared a backing slice (`result` project/sort/final-project) never alias. A source's column
/// that is only asked whether it has a value becomes a presence slot, whoever passes it on. One whose files disagree on
/// its type can be nothing else. Of the last relation only the slots that are `wanted` stay. Returns their places.
fn prune(
    arena: std.mem.Allocator,
    sources: []const c.Source,
    relations: []c.Bound.Relation,
    root: c.RelationId,
    programs: *Programs,
    wanted: []const bool,
    scalars: []c.Bound.Scalar,
) ![]const ?Place {
    const needs = try arena.alloc([]Need, relations.len);
    for (relations, needs) |rel, *own| {
        own.* = try arena.alloc(Need, rel.schema.len);
        @memset(own.*, .nothing);
    }
    for (needs[root.index()], wanted) |*need, want| need.* = if (want) .value else .nothing;
    for (scalars) |s| needs[s.relation.index()][0] = .value;

    var changed = true;
    while (changed) {
        changed = false;
        const Mark = struct {
            programs: *const Programs,
            inputs: [2][]Need,
            own: []Need,
            changed: *bool,

            pub fn call(m: *@This(), id: c.ProgramId, use: Programs.ProgramUse) !void {
                var result: Need = if (use.wants == .value) .value else .presence;
                if (use.project_slot) |slot| {
                    if (m.programs.canFail(id)) m.own[slot].raise(.value, m.changed);
                    result = m.own[slot];
                    if (result == .nothing) return;
                }
                const program = m.programs.of(id);
                for (program.reads, program.wants) |slot, wants| {
                    const need: Need = if (program.does == .column) result else if (wants == .value) .value else .presence;
                    const left = m.inputs[0].len;
                    const at = switch (use.input) {
                        .first => &m.inputs[0][slot],
                        .second => &m.inputs[1][slot],
                        .both => if (slot < left) &m.inputs[0][slot] else &m.inputs[1][slot - left],
                    };
                    at.raise(need, m.changed);
                }
            }
        };
        for (relations, needs) |*rel, own| {
            var inputs: [2][]Need = @splat(&.{});
            for (rel.inputs, inputs[0..rel.inputs.len]) |input, *to| to.* = needs[input.index()];
            var mark: Mark = .{ .programs = programs, .inputs = inputs, .own = own, .changed = &changed };
            Programs.forEachRelationProgram(.visit, {}, rel.does, &mark) catch unreachable;
            switch (rel.does) {
                .source => {},
                .rows => |rp| if (rp.project == null) {
                    if (isFilterOfSource(relations, rel.*)) Need.passed(inputs[0], own, &changed) else Need.same(inputs[0], own, &changed);
                },
                .group => for (own) |*need| need.raise(.value, &changed),
                .regroup => |regrouping| {
                    for (own) |*need| need.raise(.value, &changed);
                    for ([_][]const usize{ regrouping.keys, regrouping.calls }) |slots| for (slots) |slot| {
                        inputs[0][slot].raise(.value, &changed);
                    };
                },
                .join => |join| if (join.out) |out| {
                    // A key may need a column's value where whoever reads it afterwards only asks for its presence.
                    const left = inputs[0].len;
                    for (out, own) |slot, need| {
                        const from = if (slot < left) &inputs[0][slot] else &inputs[1][slot - left];
                        from.raise(need, &changed);
                    }
                } else {
                    Need.same(inputs[0], own[0..inputs[0].len], &changed);
                    if (own.len > inputs[0].len) Need.same(inputs[1], own[inputs[0].len..], &changed);
                },
                .window => |window| {
                    // The window may need a column's value where whoever reads it afterwards only asks for its presence.
                    for (window.kept, own[0..window.kept.len]) |slot, need| inputs[0][slot].raise(need, &changed);
                    for (own[window.kept.len..]) |*need| need.raise(.value, &changed);
                },
                .sort => Need.same(inputs[0], own, &changed),
                .union_all => for (own, inputs[0], inputs[1]) |*need, *x, *y| {
                    if (need.* == .nothing and x.* == .nothing and y.* == .nothing) continue;
                    for ([_]*Need{ need, x, y }) |one| one.raise(.value, &changed);
                },
            }
        }
    }

    const maps = try arena.alloc([]?Place, relations.len);
    var cache: Programs.RemapCache = .{};
    for (relations, needs, maps) |*rel, own, *map| {
        map.* = try arena.alloc(?Place, rel.schema.len);
        var kept: usize = 0;
        for (own, map.*, 0..) |need, *to, slot| {
            to.* = null;
            if (need == .nothing) continue;
            to.* = .{ .slot = kept, .presence = if (need == .value) false else switch (rel.does) {
                .source => true,
                .rows => |rows| if (rows.project) |all| passed: {
                    const does = programs.of(all[slot]).does;
                    break :passed does == .column and maps[rel.inputs[0].index()][does.column].?.presence;
                } else maps[rel.inputs[0].index()][slot].?.presence,
                .window => |window| maps[rel.inputs[0].index()][window.kept[slot]].?.presence,
                .join, .sort => passed: {
                    const left = maps[rel.inputs[0].index()];
                    const at = if (rel.does == .join and rel.does.join.out != null) rel.does.join.out.?[slot] else slot;
                    const from = if (at < left.len) left[at] else maps[rel.inputs[1].index()][at - left.len];
                    break :passed from.?.presence;
                },
                .group, .regroup, .union_all => unreachable,
            } };
            kept += 1;
        }
        const new_schema = try arena.alloc(c.Field, kept);
        for (rel.schema, map.*) |field, to| if (to) |place| {
            // Nothing else of its type may be left: in a split query another worker's files may have another one.
            new_schema[place.slot] = if (place.presence) .{ .name = field.name, .meaning = .boolean, .nullable = field.nullable } else field;
        };
        switch (rel.does) {
            .source => |*src| {
                const columns = try arena.alloc(c.ReadSlot, kept);
                for (src.columns, map.*) |one, to| if (to) |place| {
                    columns[place.slot] = one;
                    if (one == .column and one.column.wants != .group) {
                        columns[place.slot].column.wants = if (place.presence) .presence else .value;
                    }
                };
                src.columns = columns;
                const from = sources[src.id.index()];
                if (from.same_path) |same| for (columns) |slot| if (slot.physical() != null) {
                    Diag.setColumn(programs.diag, same.path);
                    if (from.paths.len > 0) Diag.keepInput(programs.diag, from.paths[same.file], null);
                    return error.DuplicatePath;
                };
                belowGroups(from.nested, columns);
                for (from.unsupported) |one| for (columns) |slot| {
                    if (!slot.reads(one.column) or slot.column.wants == .group) continue;
                    const name = from.schema[one.column.index()].name;
                    switch (one.reason) {
                        .unsupported => {
                            Diag.set(programs.diag, name, .{ .unsupported_type = .of(one.type) });
                            return error.UnsupportedColumn;
                        },
                        // Every other use was refused where the query names it.
                        .copy_only => {},
                        .mismatch => |conflict| if (slot.column.wants != .presence or
                            conflict.first_label != null or conflict.other_label != null)
                            return disagree(programs.diag, name, from.paths, conflict),
                    }
                };
            },
            .rows => |*rp| if (rp.project) |all| {
                const project = try arena.alloc(c.ProgramId, kept);
                for (all, map.*) |id, to| if (to) |place| {
                    project[place.slot] = id;
                };
                rp.project = project;
            },
            .window => |*window| {
                const before = maps[rel.inputs[0].index()];
                const still = try arena.alloc(usize, kept - window.calls.len);
                for (window.kept, map.*[0..window.kept.len]) |slot, to| if (to) |place| {
                    still[place.slot] = before[slot].?.slot;
                };
                window.kept = still;
            },
            .regroup => |*regrouping| {
                const before = maps[rel.inputs[0].index()];
                for ([_]*[]const usize{ &regrouping.keys, &regrouping.calls }) |slots| {
                    const now = try arena.alloc(usize, slots.len);
                    for (now, slots.*) |*to, slot| to.* = before[slot].?.slot;
                    slots.* = now;
                }
            },
            .group, .join, .sort, .union_all => {},
        }
        var join_map: []const ?Place = &.{};
        const on_both = if (rel.does != .join) false else for ([_]bool{
            rel.does.join.residual != null,
            rel.does.join.on_pairs != null,
            rel.does.join.out != null,
        }) |one| {
            if (one) break true;
        } else false;
        if (on_both) {
            const left_map = maps[rel.inputs[0].index()];
            const right_map = maps[rel.inputs[1].index()];
            const left_new_w = relations[rel.inputs[0].index()].schema.len;
            const buf = try arena.alloc(?Place, left_map.len + right_map.len);
            @memcpy(buf[0..left_map.len], left_map);
            for (right_map, buf[left_map.len..]) |m, *dst| {
                dst.* = if (m) |place| .{ .slot = place.slot + left_new_w, .presence = place.presence } else null;
            }
            join_map = buf;
            if (rel.does.join.out) |out| {
                const still = try arena.alloc(usize, kept);
                for (out, map.*) |slot, to| if (to) |place| {
                    still[place.slot] = buf[slot].?.slot;
                };
                rel.does.join.out = still;
            }
        }
        const Remap = struct {
            programs: *Programs,
            cache: *Programs.RemapCache,
            in0_map: []const ?Place,
            in1_map: []const ?Place,
            join_map: []const ?Place,

            pub fn call(ctx: *@This(), id: c.ProgramId, use: Programs.ProgramUse) !c.ProgramId {
                const chosen = switch (use.input) {
                    .first => ctx.in0_map,
                    .second => ctx.in1_map,
                    .both => ctx.join_map,
                };
                return ctx.programs.remap(ctx.cache, id, chosen);
            }
        };
        var remapper: Remap = .{
            .programs = programs,
            .cache = &cache,
            .in0_map = if (rel.inputs.len > 0) maps[rel.inputs[0].index()] else &.{},
            .in1_map = if (rel.inputs.len > 1) maps[rel.inputs[1].index()] else &.{},
            .join_map = join_map,
        };
        const drops = isFilterOfSource(relations, rel.*) and kept < relations[rel.inputs[0].index()].schema.len;
        rel.does = try Programs.forEachRelationProgram(.map, arena, rel.does, &remapper);
        if (drops) {
            const project = try arena.alloc(c.ProgramId, kept);
            const before = relations[rel.inputs[0].index()].schema;
            for (map.*, remapper.in0_map) |to, from| if (to) |place| {
                project[place.slot] = try programs.column(before, from.?.slot);
            };
            rel.does.rows.project = project;
        }
        rel.schema = new_schema;
    }
    for (scalars) |*s| s.field.meaning = relations[s.relation.index()].schema[0].meaning;
    return maps[root.index()];
}

/// Whether a group is there can be seen from any column below it. If one is read anyway, take that.
fn belowGroups(nested: []const c.Source.Nested, columns: []c.ReadSlot) void {
    for (columns) |*slot| if (slot.* == .column and slot.column.wants == .group) {
        const own = pathOfColumn(nested, slot.column.id)[0..slot.column.wants.group];
        for (columns) |another| {
            const other = another.physical() orelse continue;
            if (other.wants == .group) continue;
            const path = pathOfColumn(nested, other.id);
            if (path.len <= own.len or !samePath(path[0..own.len], own)) continue;
            slot.column.id = other.id;
            break;
        }
    };
}

/// Without the path of a repeated column, whose levels say more than which groups are there.
fn pathOfColumn(nested: []const c.Source.Nested, column: c.ColumnId) []const []const u8 {
    for (nested) |one| if (one.column == column and !one.repeated) return one.path;
    return &.{};
}

fn samePath(x: []const []const u8, y: []const []const u8) bool {
    if (x.len != y.len) return false;
    for (x, y) |one, other| if (!std.mem.eql(u8, one, other)) return false;
    return true;
}

/// A relation, and the names its columns can be called by, one for each slot.
const Table = struct {
    relation: c.RelationId,
    columns: []const Name,
};

/// What a column of a table can be called by.
pub const Name = struct {
    table: []const u8 = "",
    /// Its one name, or for a column in a group of its file the label to show it by.
    column: []const u8,
    /// See `Source.nested`. A subquery that hands on a whole group, by its name or by `*`, hands on the paths.
    /// A field that it names has a name of its own and no path.
    path: []const []const u8 = &.{},
    /// For each name of the path whether it can be missing where what is around it is there.
    lacks: []const bool = &.{},
    /// Which of its table's groups that is, if it has a path.
    group: usize = 0,
    /// This is no column that a query can name. It is TRUE where the group that the path leads to is there. In a
    /// table such slots come after all columns.
    there: bool = false,
    /// The SELECT that made this table named the whole group.
    whole: bool = false,
    /// Original top group name when `whole` was aliased (`SELECT a AS g`), cleared once exposed as a FROM table.
    was: ?[]const u8 = null,
    /// See `Source.Nested.nameless`.
    nameless: ?[]const u8 = null,
    /// It was in a group, but those that UNION ALL put together had different ones.
    lost: bool = false,
    repeated: bool = false,
    /// The type of a column that no query can use yet, as its file calls it.
    unsupported: ?[]const u8 = null,
    /// But a file that is copied as a whole may have it. See `Source.Unsupported.Reason`.
    copy_only: bool = false,
    /// Its files disagree on the type. A query may pass it on and ask which rows have a value, but not for the value.
    conflicting: ?struct { its: c.Source.Conflict, paths: []const []const u8 } = null,
    /// Hidden from unqualified lookup and unqualified `SELECT *` after `JOIN ... USING`.
    using_hidden: bool = false,
    /// Which leaf table/subquery in FROM produced this column.
    origin: usize = 0,
    /// True if a LEFT or RIGHT JOIN may leave this column's table without a match.
    optional: bool = false,
    /// True when this column comes strictly from a bare SQL `NULL` literal (no type of its own until unified).
    bare_null: bool = false,
    /// Bare `avg_state(x)` output item pointing to its hidden `(sum, count)` output slots.
    avg_state: ?AvgState = null,
    /// Hidden `(sum, count)` column appended after shown outputs for an `avg_state` item.
    avg_state_hidden: bool = false,

    pub const AvgState = struct { sum: usize, count: usize, decimal_scale: ?i8 = null };

    fn readable(name: Name) bool {
        return name.unsupported == null and name.conflicting == null;
    }

    pub fn top(name: Name) []const u8 {
        return if (name.path.len > 0) name.path[0] else name.column;
    }

    /// A table is named once for each of its columns. Two tables may have the same name until somebody uses it.
    pub fn find(names: []const Name, comptime what: enum { table, using }, wanted: []const u8, diag: ?*Diag) !?usize {
        if (what == .table and wanted.len == 0) return null;
        for (Spelling.in_order) |spelling| {
            var found: ?usize = null;
            for (names, 0..) |name, slot| {
                if (name.there) continue;
                if (what == .using and (name.using_hidden or name.path.len > 0)) continue;
                if (!spelling.same(if (what == .table) name.table else name.column, wanted)) continue;
                const id = if (what == .table) name.origin else slot;
                if (found != null and found != id) {
                    Diag.setColumn(diag, wanted);
                    if (what == .table)
                        Diag.refuse(diag, "ambiguous table name `{s}`. Give one table another alias", .{wanted});
                    return error.AmbiguousColumn;
                }
                found = id;
            }
            if (found != null) return found;
        }
        return null;
    }

    /// Whether both are in the same group, the one that the first `depth` names lead to.
    pub fn isIn(name: Name, other: Name, depth: usize) bool {
        return name.path.len >= depth and other.path.len >= depth and name.origin == other.origin and
            name.group == other.group and samePath(name.path[0..depth], other.path[0..depth]);
    }
};

const Does = @FieldType(c.Bound.Relation, "does");

const With = struct { name: []const u8, table: ?Table = null, before: ?*const With };
const OuterScope = struct { names: []const Name, parent: ?*const OuterScope = null };

/// The slots of a grouped relation that hold what its aggregates come to.
const AggRange = struct {
    start: usize = 0,
    end: usize = 0,

    fn contains(self: AggRange, slot: usize) bool {
        return slot >= self.start and slot < self.end;
    }

    fn isEmpty(self: AggRange) bool {
        return self.start >= self.end;
    }
};

const Grouped = struct {
    relation: c.RelationId,
    agg_slots: AggRange,
};

/// All conditions of one relation. Not `bound`: its program is only the last of them so far, see `bindFilters`.
/// `can_fail` is cumulative across every merged term so an earlier fallible filter stays a barrier before `bindFilters`.
/// `for_join`: a join asks one of them before (`Binder.alsoBelow`), so what fails in this one is a matter of that join.
const Filter = struct { all: *Node, bound: bool, can_fail: bool, for_join: bool = false, agg_slots: AggRange = .{} };

const Binder = struct {
    arena: std.mem.Allocator,
    programs: *Programs,
    catalog: Catalog,
    sources: std.ArrayList(c.Source) = .empty,
    relations: std.ArrayList(c.Bound.Relation) = .empty,
    scalars: std.ArrayList(c.Bound.Scalar) = .empty,
    /// The condition of every relation that `filter` made, so that the next condition for the same place joins it.
    filters: std.AutoHashMapUnmanaged(c.RelationId, Filter) = .empty,
    /// Relations below this index belong to an outer `filters` map while a scalar subquery has detached `b.filters`;
    /// `pushBelow`, `attachFilter`, and `again` must not clone or rewrite them.
    filter_floor: usize = 0,
    /// All of the FROM, while the conditions of its WHERE are put in place. Null if more joins may follow, as they may
    /// for an ON.
    whole_from: ?c.RelationId = null,
    /// CTE output relations that multiple consumers may share; outer WHERE predicates must not push into or merge with them.
    shared: std.AutoHashMapUnmanaged(c.RelationId, void) = .empty,
    /// Bounded slot range holding original aggregate outputs (past keys and ROLLUP `GROUPING(...)` marks, before
    /// `avg_state` hidden slots and window outputs) for the current SELECT. Scoped to `select()`, never hung on a
    /// `RelationId`, so HAVING pushdown, windows, QUALIFY, and ORDER BY keep it while subqueries, derived tables,
    /// and predicates pushed below `.group` start empty.
    agg_slots: AggRange = .{},
    with: ?*const With = null,
    outer_scope: ?*const OuterScope = null,
    /// A name inside a subquery was found only in the query around it.
    reads_outer: bool = false,
    unnamed_select: bool = false,
    /// Set once for flag `--columns`: resolved against the root SELECT's source schema in file order, deduplicated.
    root_columns: ?[]const []const u8 = null,
    /// The answer goes to a format without groups.
    as_rows: bool,
    /// True only while binding the outermost SELECT (not CTEs, UNION ALL arms, or subqueries).
    is_root: bool = false,
    groups: usize = 0,
    next_origin: usize = 0,

    // ---- what is refused ----

    /// A node's parts. `read` names those the caller looks at. If any other is set, the query is refused: a part
    /// nobody looks at must not be left out in silence. So what the grammar learns is refused until it is read here.
    fn parts(b: *Binder, all: anytype, comptime read: []const []const u8) !@TypeOf(all) {
        if (tree.unread(all, read)) |what| return b.unsupported(what);
        return all;
    }

    fn unquoted(b: *Binder, name: [*:0]const u8) ![]const u8 {
        return tree.unquoted(b.arena, name);
    }

    /// A subquery for a value reads the query around it where that isn't possible yet.
    fn correlated(b: *Binder) error{SubqueryNotSupported} {
        b.reads_outer = true;
        Diag.set(b.programs.diag, "", .{ .unsupported = .of("a correlated scalar subquery") });
        return error.SubqueryNotSupported;
    }

    fn unsupported(b: *Binder, what: []const u8) error{UnsupportedQuery} {
        Diag.set(b.programs.diag, "", .{ .unsupported = .of(what) });
        return error.UnsupportedQuery;
    }

    fn nothingToRead(b: *Binder) error{UnsupportedQuery} {
        Diag.refuse(b.programs.diag, "a SELECT needs a FROM", .{});
        return error.UnsupportedQuery;
    }

    /// HAVING keeps or drops groups. As a condition on rows, it would give another answer than one on the single group
    /// that SQL makes of them.
    fn nothingToHave(b: *Binder) error{HavingNotSupported} {
        Diag.refuse(b.programs.diag, "HAVING needs an aggregate or GROUP BY", .{});
        return error.HavingNotSupported;
    }

    /// How much there is of what a query is bound to.
    const Extent = struct { relations: usize, sources: usize, scalars: usize, programs: usize, next_origin: usize };

    fn extent(b: *const Binder) Extent {
        return .{
            .relations = b.relations.items.len,
            .sources = b.sources.items.len,
            .scalars = b.scalars.items.len,
            .programs = b.programs.list.items.len,
            .next_origin = b.next_origin,
        };
    }

    /// Forget all that has come since. A subquery may have to be bound in another way, and what comes next gets the same
    /// numbers again.
    fn shrink(b: *Binder, to: Extent) void {
        for (to.relations..b.relations.items.len) |i| {
            _ = b.filters.remove(.of(i));
            _ = b.shared.remove(.of(i));
        }
        b.relations.items.len = to.relations;
        b.sources.items.len = to.sources;
        b.scalars.items.len = to.scalars;
        b.programs.list.items.len = to.programs;
        b.next_origin = to.next_origin;
    }

    // ---- queries ----

    fn query(b: *Binder, node: *Node) anyerror!Table {
        return switch (node.kind) {
            lp.LP_STMT_SELECT => b.select(node),
            lp.LP_COMPOUND_SELECT => if (try b.whole(node)) |all| b.select(all) else b.setOp(node),
            else => b.unsupported("a statement other than SELECT or UPDATE"),
        };
    }

    /// Put the tables of a SELECT's own WITH before those of `b.with`. The caller sets that back.
    fn readWith(b: *Binder, node: *Node) !void {
        const with: *Node = node.u.select.with orelse return;
        if (with.u.with.recursive != 0) {
            Diag.refuse(b.programs.diag, "WITH RECURSIVE is not supported", .{});
            return error.CteRecursive;
        }
        const ctes = list((try b.parts(with.u.with, &.{"ctes"})).ctes);
        for (ctes, try withs.read(b.arena, node), 0..) |one, times, at| {
            // MATERIALIZED asks for a way to run it and doesn't change the answer.
            const cte = try b.parts(one.u.cte, &.{ "name", "columns", "select", "materialized" });
            const name = try b.unquoted(cte.name);
            for (ctes[0..at]) |earlier| if (std.ascii.eqlIgnoreCase(try b.unquoted(earlier.u.cte.name), name)) {
                Diag.refuse(b.programs.diag, "two CTEs of one WITH have the same name", .{});
                return error.CteDuplicate;
            };
            if (times == 0) continue;
            const named = try b.arena.create(With);
            const saved_unnamed = b.unnamed_select;
            b.unnamed_select = false;
            defer b.unnamed_select = saved_unnamed;
            const saved_root = b.is_root;
            b.is_root = false;
            defer b.is_root = saved_root;
            // The name comes before its body, so that a CTE that reads itself is found out instead of a file opened.
            named.* = .{ .name = name, .before = b.with };
            b.with = named;
            const table = try b.aliasColumns(try b.query(cte.select), cte.columns);
            named.table = table;
            if (times > 1) try b.shared.put(b.arena, table.relation, {});
        }
    }

    /// A WITH before several SELECTs is about all of them, and so are ORDER BY and LIMIT after them. The parser hangs
    /// the one on the first SELECT and the others on the last. So `a UNION ALL b ORDER BY k` is read as what it means,
    /// SELECT * FROM (a UNION ALL b) ORDER BY k. Null if there is nothing to move.
    fn whole(b: *Binder, arms: *Node) !?*Node {
        var first = arms;
        while (first.kind == lp.LP_COMPOUND_SELECT) first = first.u.compound.left;
        var last = arms;
        while (last.kind == lp.LP_COMPOUND_SELECT) last = last.u.compound.right;
        const before = first.kind == lp.LP_STMT_SELECT and first.u.select.with != null;
        const after = last.kind == lp.LP_STMT_SELECT and
            (last.u.select.order_by.count != 0 or last.u.select.limit != null);
        if (!before and !after) return null;
        const all: *Node = lp.lp_node_alloc(b.programs.parse, lp.LP_STMT_SELECT) orelse return error.OutOfMemory;
        const star: *Node = lp.lp_node_alloc(b.programs.parse, lp.LP_EXPR_STAR) orelse return error.OutOfMemory;
        const items = try b.arena.alloc([*c]Node, 1);
        items[0] = star;
        all.u.select.result_columns = .{ .items = items.ptr, .count = 1, .capacity = 1 };
        all.u.select.from = arms;
        if (before) std.mem.swap([*c]Node, &all.u.select.with, &first.u.select.with);
        if (after) {
            std.mem.swap(lp.LpNodeList, &all.u.select.order_by, &last.u.select.order_by);
            std.mem.swap([*c]Node, &all.u.select.limit, &last.u.select.limit);
        }
        return all;
    }

    fn isNestedCompoundArmWithTail(node: *const Node) bool {
        if (node.kind != lp.LP_STMT_SELECT) return false;
        const s = node.u.select;
        if (s.is_arm == 0) return false;
        if (s.distinct != 0 or s.where != null or s.having != null or s.group_by.count != 0 or s.group_by_all != 0) return false;
        if (s.result_columns.count != 1) return false;
        const rc: *Node = list(s.result_columns)[0];
        if (rc.kind != lp.LP_EXPR_STAR or rc.u.star.table != null or rc.u.star.exclude.count != 0 or rc.u.star.changes.count != 0) return false;
        const from_node: *Node = s.from orelse return false;
        if (from_node.kind != lp.LP_FROM_SUBQUERY or from_node.u.from_subquery.alias != null) return false;
        const inner: *Node = from_node.u.from_subquery.select orelse return false;
        if (inner.kind != lp.LP_COMPOUND_SELECT) return false;
        if (s.order_by.count != 0 or s.limit != null) return true;
        var last: *Node = inner;
        while (last.kind == lp.LP_COMPOUND_SELECT) last = last.u.compound.right;
        return last.kind == lp.LP_STMT_SELECT and (last.u.select.order_by.count != 0 or last.u.select.limit != null);
    }

    fn setOp(b: *Binder, node: *Node) anyerror!Table {
        const Frame = union(enum) {
            visit: *Node,
            combine: c_uint,
        };
        var frames: std.ArrayList(Frame) = .empty;
        var vals: std.ArrayList(Table) = .empty;
        try frames.append(b.arena, .{ .visit = node });
        const saved_root = b.is_root;
        b.is_root = false;
        defer b.is_root = saved_root;

        while (frames.pop()) |f| switch (f) {
            .combine => |op| {
                const right = vals.pop().?;
                const left = vals.pop().?;
                try vals.append(b.arena, try b.combineSetOp(left, right, op));
            },
            .visit => |cur| {
                if (cur.kind == lp.LP_COMPOUND_SELECT) {
                    const both = cur.u.compound;
                    switch (both.op) {
                        lp.LP_COMPOUND_UNION, lp.LP_COMPOUND_UNION_ALL, lp.LP_COMPOUND_INTERSECT, lp.LP_COMPOUND_EXCEPT => {},
                        lp.LP_COMPOUND_INTERSECT_ALL, lp.LP_COMPOUND_EXCEPT_ALL => {
                            Diag.refuse(b.programs.diag, "INTERSECT ALL and EXCEPT ALL are not supported yet", .{});
                            return error.SetOperationAll;
                        },
                        lp.LP_COMPOUND_UNION_BY_NAME, lp.LP_COMPOUND_UNION_ALL_BY_NAME => {
                            Diag.refuse(b.programs.diag, "UNION BY NAME is not supported yet", .{});
                            return error.SetOperationByName;
                        },
                        else => return b.unsupported("this set operation"),
                    }
                    if (both.op == lp.LP_COMPOUND_UNION_ALL) {
                        // Flatten consecutive UNION ALL nodes left-to-right so `A UNION ALL (B UNION ALL C)`
                        // binds identically to `A UNION ALL B UNION ALL C`.
                        var sub_stack: std.ArrayList(*Node) = .empty;
                        var leaves: std.ArrayList(*Node) = .empty;
                        try sub_stack.append(b.arena, both.right);
                        try sub_stack.append(b.arena, both.left);
                        while (sub_stack.pop()) |sub| {
                            if (sub.kind == lp.LP_COMPOUND_SELECT and sub.u.compound.op == lp.LP_COMPOUND_UNION_ALL) {
                                try sub_stack.append(b.arena, sub.u.compound.right);
                                try sub_stack.append(b.arena, sub.u.compound.left);
                            } else {
                                try leaves.append(b.arena, sub);
                            }
                        }
                        var k = leaves.items.len;
                        while (k > 1) {
                            k -= 1;
                            try frames.append(b.arena, .{ .combine = lp.LP_COMPOUND_UNION_ALL });
                            try frames.append(b.arena, .{ .visit = leaves.items[k] });
                        }
                        try frames.append(b.arena, .{ .visit = leaves.items[0] });
                    } else {
                        try frames.append(b.arena, .{ .combine = both.op });
                        try frames.append(b.arena, .{ .visit = both.right });
                        try frames.append(b.arena, .{ .visit = both.left });
                    }
                } else {
                    if (cur.kind == lp.LP_STMT_SELECT) {
                        if (isNestedCompoundArmWithTail(cur)) {
                            Diag.refuse(b.programs.diag, "a parenthesized set operation cannot carry ORDER BY, LIMIT or OFFSET", .{});
                            return error.SetOperationNesting;
                        }
                        if (cur.u.select.order_by.count != 0 or cur.u.select.limit != null) {
                            Diag.refuse(b.programs.diag, "ORDER BY, LIMIT or OFFSET before a set operator needs parentheses", .{});
                            return error.SetOperationOrder;
                        }
                    }
                    try vals.append(b.arena, try b.query(cur));
                }
            },
        };
        return vals.items[0];
    }

    const UnifiedSides = struct {
        l_rel: c.RelationId,
        r_rel: c.RelationId,
        schema: []c.Field,
        columns: []Name,
    };

    fn unifySetOpSides(b: *Binder, left_: Table, right_: Table) !UnifiedSides {
        for ([_][]const Name{ left_.columns, right_.columns }) |columns| for (columns) |name| try b.use(name, .value);
        // They go by position, so a group may have another name on the right. What is in it has to be the same.
        const alike = left_.columns.len == right_.columns.len and for (left_.columns, right_.columns, 0..) |x, y, i| {
            if (x.there != y.there or x.path.len != y.path.len) break false;
            if (x.path.len == 0) continue;
            if (!samePath(x.path[1..], y.path[1..])) break false;
            if (i > 0 and x.isIn(left_.columns[i - 1], 1) != y.isIn(right_.columns[i - 1], 1)) break false;
        } else true;
        const left = if (alike) left_ else try b.withoutGroups(left_);
        const right = if (alike) right_ else try b.withoutGroups(right_);
        const l = b.schemaOf(left.relation);
        const r = b.schemaOf(right.relation);
        if (l.len != r.len) {
            Diag.refuse(b.programs.diag, "the two sides of a set operation have {d} and {d} columns", .{ l.len, r.len });
            return error.SetOperationColumns;
        }
        const schema = try b.arena.dupe(c.Field, l);
        const columns = try b.arena.dupe(Name, left.columns);
        var coerce_l = false;
        var coerce_r = false;
        for (schema, columns, l, r, left.columns, right.columns, 1..) |*field, *out_name, lf, rf, ln, rn, at| {
            if (ln.bare_null and rn.bare_null) {
                field.meaning = setOpNormalizeInt(lf.meaning);
                field.nullable = true;
                out_name.bare_null = true;
            } else if (ln.bare_null) {
                if (!setOpTakesNullLiteral(rf.meaning)) return b.unlikeSides(at, .null_only, rf.meaning, .left);
                const adopted = setOpNormalizeInt(rf.meaning);
                field.meaning = adopted;
                field.half = rf.half;
                field.computed_float = rf.computed_float;
                field.nullable = true;
                out_name.bare_null = false;
                if (!lf.meaning.eql(adopted)) coerce_l = true;
            } else if (rn.bare_null) {
                if (!setOpTakesNullLiteral(lf.meaning)) return b.unlikeSides(at, lf.meaning, .null_only, .right);
                const adopted = setOpNormalizeInt(lf.meaning);
                field.meaning = adopted;
                field.nullable = true;
                out_name.bare_null = false;
                if (!rf.meaning.eql(adopted)) coerce_r = true;
            } else {
                const common = setOpCommonMeaning(lf.meaning, rf.meaning) orelse
                    return b.unlikeSides(at, lf.meaning, rf.meaning, .none);
                field.meaning = common;
                // Only two FLOAT16 sides stay half; beside an integer or DOUBLE the union carries exact DOUBLE values.
                field.half = lf.half and rf.half;
                field.computed_float = lf.computed_float.combine(rf.computed_float);
                field.nullable = lf.nullable or rf.nullable;
                out_name.bare_null = false;
                if (Programs.needsCoerce(lf.meaning, common)) coerce_l = true;
                if (Programs.needsCoerce(rf.meaning, common)) coerce_r = true;
            }
            out_name.whole = out_name.whole or rn.whole;
            out_name.lost = out_name.lost or rn.lost;
            const lacks = try b.arena.dupe(bool, out_name.lacks);
            for (lacks, rn.lacks) |*one, too| one.* = one.* or too;
            out_name.lacks = lacks;
        }
        const l_rel = if (coerce_l) try b.coerceRelation(left.relation, left.columns, schema) else left.relation;
        const r_rel = if (coerce_r) try b.coerceRelation(right.relation, right.columns, schema) else right.relation;
        return .{ .l_rel = l_rel, .r_rel = r_rel, .schema = schema, .columns = columns };
    }

    fn combineSetOp(b: *Binder, left_: Table, right_: Table, op: c_uint) !Table {
        const u = try b.unifySetOpSides(left_, right_);
        if (op == lp.LP_COMPOUND_UNION_ALL) {
            return .{ .relation = try b.add(&.{ u.l_rel, u.r_rel }, u.schema, .union_all), .columns = u.columns };
        }
        for (u.schema) |field| if (field.meaning.isOpaque())
            return b.unsupported(if (field.meaning == .float_list) "GROUP BY list" else "GROUP BY INTERVAL");
        const n = u.schema.len;
        if (op == lp.LP_COMPOUND_UNION) {
            const unioned = try b.add(&.{ u.l_rel, u.r_rel }, u.schema, .union_all);
            const key_ids = try b.arena.alloc(c.ProgramId, n);
            for (0..n) |i| key_ids[i] = try b.programs.column(u.schema, i);
            const grouped = try b.add(&.{unioned}, u.schema, .{ .group = .{ .keys = key_ids, .calls = &.{} } });
            return .{ .relation = grouped, .columns = u.columns };
        }
        // INTERSECT / EXCEPT: tag left rows 0 and right rows 1, UNION ALL, group on all output columns,
        // filter on min(tag)=0 AND max(tag)=1 (INTERSECT) or max(tag)=0 (EXCEPT), then drop the tag columns.
        const is_intersect = (op == lp.LP_COMPOUND_INTERSECT);
        const tagged_schema = try b.arena.alloc(c.Field, n + 1);
        @memcpy(tagged_schema[0..n], u.schema);
        tagged_schema[n] = .{ .name = "__setop_tag", .meaning = c.Meaning.int64, .nullable = false };

        const l_proj = try b.arena.alloc(c.ProgramId, n + 1);
        const r_proj = try b.arena.alloc(c.ProgramId, n + 1);
        for (0..n) |i| {
            const col_p = try b.programs.column(u.schema, i);
            l_proj[i] = col_p;
            r_proj[i] = col_p;
        }
        l_proj[n] = try b.programs.constant(c.Meaning.int64, 0);
        r_proj[n] = try b.programs.constant(c.Meaning.int64, 1);

        const l_tagged = try b.add(&.{u.l_rel}, tagged_schema, .{ .rows = .{ .project = l_proj } });
        const r_tagged = try b.add(&.{u.r_rel}, tagged_schema, .{ .rows = .{ .project = r_proj } });
        const unioned = try b.add(&.{ l_tagged, r_tagged }, tagged_schema, .union_all);

        const key_ids = try b.arena.alloc(c.ProgramId, n);
        for (0..n) |i| key_ids[i] = try b.programs.column(tagged_schema, i);
        const tag_col = try b.programs.column(tagged_schema, n);
        const calls: []const c.Call = if (is_intersect)
            try b.arena.dupe(c.Call, &.{ .{ .kind = .min, .arg = tag_col }, .{ .kind = .max, .arg = tag_col } })
        else
            try b.arena.dupe(c.Call, &.{.{ .kind = .max, .arg = tag_col }});

        const group_schema = try b.arena.alloc(c.Field, n + calls.len);
        @memcpy(group_schema[0..n], u.schema);
        if (is_intersect) {
            group_schema[n] = .{ .name = "__min_tag", .meaning = c.Meaning.int64, .nullable = true };
            group_schema[n + 1] = .{ .name = "__max_tag", .meaning = c.Meaning.int64, .nullable = true };
        } else {
            group_schema[n] = .{ .name = "__max_tag", .meaning = c.Meaning.int64, .nullable = true };
        }
        const grouped = try b.add(&.{unioned}, group_schema, .{ .group = .{ .keys = key_ids, .calls = calls } });
        const flt = try b.programs.setOpTagFilter(n, is_intersect);
        const filtered = try b.add(&.{grouped}, group_schema, .{ .rows = .{ .filter = flt } });
        const out_proj = try b.arena.alloc(c.ProgramId, n);
        for (0..n) |i| out_proj[i] = try b.programs.column(group_schema, i);
        const out_rel = try b.add(&.{filtered}, u.schema, .{ .rows = .{ .project = out_proj } });
        return .{ .relation = out_rel, .columns = u.columns };
    }

    /// No one type holds column `at`, counted from 1, of both sides. `bare_null` tells a written SQL `NULL` literal
    /// apart from a physical Parquet `NULL`-typed column (which also has meaning `.null_only`).
    fn unlikeSides(
        b: *Binder,
        at: usize,
        left: c.Meaning,
        right: c.Meaning,
        bare_null: enum { none, left, right },
    ) error{SetOperationTypes} {
        const null_rule = "a NULL takes the other side's type only for signed integers, DOUBLE, VARCHAR, DECIMAL, " ++
            "DATE, TIMESTAMP(micros) and BOOLEAN";
        const general = "zpq combines equal types, signed integers of any width, and a signed integer with a DOUBLE";
        if (bare_null != .none) {
            const other = if (bare_null == .left) right else left;
            if (other == .null_only) {
                const pair = if (bare_null == .left) "written NULL and NULL column" else "NULL column and written NULL";
                const msg = "column {d} of the set operation has different types on its two sides " ++
                    "({s}; " ++ null_rule ++ "; CAST the NULL column)";
                Diag.refuse(b.programs.diag, msg, .{ at, pair });
                return error.SetOperationTypes;
            }
            const rule = if (noCastHint(other))
                null_rule
            else if (hasNanos(other))
                null_rule ++ "; use epoch_ns(x) if values fit"
            else
                null_rule ++ "; CAST the other side";
            const msg = "column {d} of the set operation has different types on its two sides ({f} and {f}; {s})";
            Diag.refuse(b.programs.diag, msg, .{ at, left, right, rule });
            return error.SetOperationTypes;
        }
        const rule = if (left == .binary and right == .binary)
            if (left.binary.always_base64 or right.binary.always_base64)
                "zpq requires matching binary types; use CAST(x AS VARCHAR) on both sides"
            else
                "zpq requires matching binary widths; use CAST(x AS VARCHAR) on both sides, or decode(x) for UTF-8"
        else if (castsToTimestamp(left) and castsToTimestamp(right))
            if (hasNanos(left) or hasNanos(right))
                "zpq requires matching temporal types; " ++
                    "write epoch_ns(x) in each SELECT for exact nanoseconds as BIGINT, if they fit"
            else
                "zpq requires matching temporal types; " ++
                    "use CAST(x AS TIMESTAMP) for microseconds, or CAST(x AS VARCHAR)"
        else if (noCastHint(left) or noCastHint(right))
            general
        else
            general ++ "; CAST one or both sides to match";
        const msg = "column {d} of the set operation has different types on its two sides ({f} and {f}; {s})";
        Diag.refuse(b.programs.diag, msg, .{ at, left, right, rule });
        return error.SetOperationTypes;
    }

    fn noCastHint(m: c.Meaning) bool {
        return m.isOpaque() or m.eql(.uint64);
    }

    fn castsToTimestamp(m: c.Meaning) bool {
        return switch (m) {
            .date, .int96 => true,
            .timestamp => |cl| !(cl.unit == .nanos and cl.utc),
            else => false,
        };
    }

    fn hasNanos(m: c.Meaning) bool {
        return m == .int96 or (m == .timestamp and m.timestamp.unit == .nanos and !m.timestamp.utc);
    }

    /// The same columns, each by itself. As rows, a group that a SELECT named is refused while it is still known as one.
    fn withoutGroups(b: *Binder, table: Table) !Table {
        const all = b.schemaOf(table.relation);
        var columns: std.ArrayList(Name) = .empty;
        var kept: std.ArrayList(c.Field) = .empty;
        var project: std.ArrayList(c.ProgramId) = .empty;
        for (table.columns, all, 0..) |name, field, slot| if (!name.there) {
            if (b.as_rows and name.whole) return b.isGroup(table.columns, name);
            var flat = name;
            flat.whole = false;
            flat.path = &.{};
            flat.lacks = &.{};
            flat.lost = name.lost or name.path.len > 0;
            try columns.append(b.arena, flat);
            try kept.append(b.arena, field);
            try project.append(b.arena, try b.programs.column(all, slot));
        };
        if (columns.items.len == table.columns.len) return .{ .relation = table.relation, .columns = columns.items };
        const relation = try b.add(&.{table.relation}, kept.items, .{ .rows = .{ .project = project.items } });
        return .{ .relation = relation, .columns = columns.items };
    }

    fn coerceRelation(b: *Binder, input: c.RelationId, src_names: []const Name, target: c.Schema) !c.RelationId {
        const src = b.schemaOf(input);
        const proj = try b.arena.alloc(c.ProgramId, target.len);
        for (proj, target, src_names, 0..) |*dst, field, name, slot| {
            const col = try b.programs.column(src, slot);
            dst.* = if (name.bare_null and !src[slot].meaning.eql(field.meaning))
                try b.programs.coerceNull(col, field.meaning)
            else
                try b.programs.coerce(col, field.meaning);
        }
        return b.add(&.{input}, target, .{ .rows = .{ .project = proj } });
    }

    fn select(b: *Binder, node: *Node) !Table {
        const saved_agg = b.agg_slots;
        b.agg_slots = .{};
        defer b.agg_slots = saved_agg;
        if (node.u.select.window_defs.count > 0) return b.refusedWindow("a WINDOW clause is not supported", .{});
        const s = try b.parts(node.u.select, &.{
            "with",     "distinct", "result_columns", "from",   "where", "group_by", "group_by_all", "having", "qualify",
            "order_by", "limit",    "distinct_on",    "is_arm",
        });
        if (s.distinct_on.count > 0) {
            Diag.refuse(b.programs.diag, "DISTINCT ON is not supported yet", .{});
            return error.DistinctNotSupported;
        }
        if (s.where != null and try hasWindow(s.where))
            return b.refusedWindow("a window function in WHERE is not supported", .{});
        if (s.where != null and try b.anyAggregate(&.{s.where})) {
            Diag.refuse(b.programs.diag, "aggregates are not allowed in WHERE", .{});
            return error.AggregateInWhere;
        }
        if (s.having != null and try hasWindow(s.having))
            return b.refusedWindow("a window function in HAVING is not supported", .{});
        for (list(s.group_by)) |key| if (try hasWindow(key))
            return b.refusedWindow("a window function in GROUP BY is not supported", .{});
        const outer = b.with;
        defer b.with = outer;
        try b.readWith(node);

        var where_conj: Nodes = .empty;
        if (s.where != null) try b.conjuncts(s.where, &where_conj);
        const used_where = try b.arena.alloc(bool, where_conj.items.len);
        @memset(used_where, false);

        var input = try b.fromWithWhere(s.from orelse return b.nothingToRead(), where_conj.items, used_where);
        var remaining: Nodes = .empty;
        for (where_conj.items, used_where) |cond, used| if (!used) try remaining.append(b.arena, cond);

        const column_set = b.root_columns;
        b.root_columns = null;
        if (s.group_by_all != 0) for (list(s.result_columns)) |col| {
            if (expression(col).kind != lp.LP_EXPR_STAR) continue;
            Diag.refuse(b.programs.diag, "GROUP BY ALL can't have SELECT *; name the columns", .{});
            return error.ColumnMustBeGrouped;
        };
        const joined = s.from != null and withoutParentheses(s.from).kind == lp.LP_JOIN_CLAUSE;
        const several = try sets_.read(b.arena, list(s.group_by), b.programs.diag);
        const explicit_keys = if (several) |asked| asked.keys else list(s.group_by);
        const items = try b.selectList(input, s.result_columns, column_set, .{
            .arena = b.arena,
            .memory = b.programs.parse,
            .columns = input.columns,
            .keys = explicit_keys,
            .all_keys = s.group_by_all != 0,
            .having = s.having,
            .distinct = s.distinct != 0,
            .joined = joined,
        });
        const order = list(s.order_by);
        for (items) |*item| {
            // By itself a column is passed on, and whoever gets it may not ask for its value.
            var lookup: Lookup = .{ .b = b, .names = input.columns, .items = &.{}, .asked = item.node, .alone = item.node };
            try walk(item.node, &lookup);
            if (item.bracket_alias) |raw| if (slotOf(item.node)) |slot| {
                const meaning = if (slot < scalar_slot)
                    b.relations.items[input.relation.index()].schema[slot].meaning
                else
                    b.scalars.items[slot - scalar_slot].field.meaning;
                if (meaning == .float_list) {
                    Diag.refuse(b.programs.diag, "list indexing (`{s}`) is not supported", .{raw});
                    return error.UnsupportedQuery;
                }
            };
            if (item.from == null) {
                if (slotOf(item.node)) |slot| {
                    if (slot < scalar_slot) {
                        item.from = .{
                            .column = item.name,
                            .unsupported = input.columns[slot].unsupported,
                            .copy_only = input.columns[slot].copy_only,
                            .conflicting = input.columns[slot].conflicting,
                            .bare_null = input.columns[slot].bare_null,
                        };
                    }
                } else if (item.node.kind == lp.LP_EXPR_LITERAL_NULL) {
                    item.from = .{ .column = item.name, .bare_null = true };
                }
            }
        }
        if (remaining.items.len > 0) input.relation = try b.whereList(input, remaining.items);
        var all_keys: Nodes = .empty;
        if (s.group_by_all != 0) {
            var key_texts: std.ArrayList([]const u8) = .empty;
            var any_key = false;
            var any_agg = false;
            var any_const = false;
            for (items) |item| {
                const has_agg = try b.anyAggregate(&.{item.node});
                if (has_agg or try hasWindow(item.node) or try hasSubquery(item.node)) {
                    any_agg = any_agg or has_agg;
                    continue;
                }
                if (try hasColumnRef(item.node)) {
                    any_key = true;
                    const text = try b.textOf(item.node);
                    const seen = for (key_texts.items) |k| {
                        if (std.mem.eql(u8, k, text)) break true;
                    } else false;
                    if (!seen) {
                        try key_texts.append(b.arena, text);
                        try all_keys.append(b.arena, item.node);
                    }
                } else {
                    any_const = true;
                }
            }
            if (!any_key and any_const and any_agg) {
                Diag.refuse(b.programs.diag, "GROUP BY ALL with a constant beside an aggregate is not supported yet", .{});
                return error.MixedSelectNotSupported;
            }
        }
        for (explicit_keys) |key| {
            _ = try b.pickItem(key, items);
            try b.resolve(key, input.columns, items);
        }
        var fallbacks: AliasFallbacks = .empty;
        if (s.having != null) try b.resolveWithFallback(s.having, input.columns, items, &fallbacks);
        if (s.qualify != null) {
            if (try hasSubquery(s.qualify)) return b.refusedWindow("a subquery in QUALIFY is not supported", .{});
            try b.resolveWithFallback(s.qualify, input.columns, items, &fallbacks);
        }
        for (order) |term| {
            const expr: *Node = (try b.parts(term.u.order_term, &.{ "expr", "direction", "nulls" })).expr;
            if (try b.pickItem(expr, items)) continue;
            var lookup: Lookup = .{ .b = b, .names = input.columns, .items = items, .item_first = expr };
            try walk(expr, &lookup);
        }

        // From here on `after` are the expressions still to be computed, in terms of whatever relation comes last.
        var after: Nodes = .empty;
        for (items) |item| try after.append(b.arena, item.node);
        for (order) |term| try after.append(b.arena, term.u.order_term.expr);
        if (s.qualify != null) try after.append(b.arena, s.qualify);
        if (s.having != null) try after.append(b.arena, s.having);

        const keys: []const *Node = if (s.group_by_all != 0) all_keys.items else explicit_keys;
        var relation = input.relation;
        if (try b.group(relation, keys, if (several) |asked| asked.sets else null, after.items, items, &fallbacks)) |grouped| {
            // ROLLUP / CUBE / GROUPING SETS synthesize NULL keys in subtotal/grand-total rows, so neither
            // HAVING nor outer WHERE filters may push below a grouping-sets union.
            if (several != null) try b.shared.put(b.arena, grouped.relation, {});
            relation = grouped.relation;
            b.agg_slots = grouped.agg_slots;
        } else if (s.having != null) return b.nothingToHave();
        _ = if (s.having != null) after.pop();
        if (s.having) |having_node| {
            var h_conds: Nodes = .empty;
            try b.conjuncts(having_node, &h_conds);
            for (h_conds.items) |one| relation = try b.filter(relation, one);
        }
        const unwindowed = relation;
        relation = try b.windows(relation, after.items);
        if (s.qualify != null) {
            if (relation == unwindowed)
                return b.refusedWindow("a window function must appear in the select list or in QUALIFY", .{});
            relation = try b.add(&.{relation}, b.schemaOf(relation), .{ .rows = .{ .filter = try b.condition(relation, s.qualify) } });
        }
        if (s.distinct != 0) {
            for (items) |item| if (item.avg_state != null) return b.unsupported("DISTINCT with avg_state");
            relation = try b.distinct(relation, items, order);
            b.agg_slots = .{};
        }

        return b.result(relation, items, order, s.limit);
    }

    /// The SELECT list, then ORDER BY and LIMIT over it. A term ORDER BY needs and the list lacks travels as one more
    /// column and is dropped at the end. In the outermost SELECT, bare `avg_state` items keep their mean slot and
    /// append a hidden `(sum, count)` pair so `ORDER BY` / aliases still read the ordinary mean. In subqueries, CTEs,
    /// and set operations, bare `avg_state` expands in place into `<name>__sum` and `<name>__count` columns.
    fn result(b: *Binder, input: c.RelationId, items: []const Item, order: []const *Node, limit: ?*Node) !Table {
        var project: std.ArrayList(c.ProgramId) = .empty;
        var fields: std.ArrayList(c.Field) = .empty;
        var names: std.ArrayList(Name) = .empty;
        const in_schema = b.schemaOf(input);
        const item_slot = try b.arena.alloc(?usize, items.len);
        @memset(item_slot, null);
        for (items, item_slot) |item, *slot| {
            const program = try b.value(input, item.node);
            // Only now: an alias doesn't help an expression that is wrong.
            if (item.unnamed) return error.SelectAliasRequired;
            if (!b.is_root) if (item.avg_state) |as| {
                const sum_name = try std.fmt.allocPrint(b.arena, "{s}__sum", .{item.name});
                const sum_prog = try b.programs.column(in_schema, as.sum_slot);
                var sum_field = b.programs.of(sum_prog).field;
                sum_field.name = sum_name;
                try project.append(b.arena, sum_prog);
                try fields.append(b.arena, sum_field);
                try names.append(b.arena, .{ .column = sum_name });

                const count_name = try std.fmt.allocPrint(b.arena, "{s}__count", .{item.name});
                const count_prog = try b.programs.column(in_schema, as.count_slot);
                var count_field = b.programs.of(count_prog).field;
                count_field.name = count_name;
                try project.append(b.arena, count_prog);
                try fields.append(b.arena, count_field);
                try names.append(b.arena, .{ .column = count_name });
                continue;
            };
            var field = b.programs.of(program).field;
            field.name = item.name;
            var name: Name = item.from orelse .{ .column = "" };
            name.column = item.name;
            slot.* = project.items.len;
            try project.append(b.arena, program);
            try fields.append(b.arena, field);
            try names.append(b.arena, name);
        }
        if (b.is_root) for (items, 0..) |item, i| if (item.avg_state) |as| {
            const sum_slot = project.items.len;
            const sum_prog = try b.programs.column(in_schema, as.sum_slot);
            try project.append(b.arena, sum_prog);
            try fields.append(b.arena, b.programs.of(sum_prog).field);
            try names.append(b.arena, .{ .column = "__sum", .avg_state_hidden = true });

            const count_slot = project.items.len;
            const count_prog = try b.programs.column(in_schema, as.count_slot);
            try project.append(b.arena, count_prog);
            try fields.append(b.arena, b.programs.of(count_prog).field);
            try names.append(b.arena, .{ .column = "__count", .avg_state_hidden = true });

            names.items[i].avg_state = .{ .sum = sum_slot, .count = count_slot, .decimal_scale = as.decimal_scale };
        };
        const kept_count = project.items.len;
        const places = try b.arena.alloc(usize, order.len);
        for (order, places) |term, *slot| slot.* = for (items, item_slot) |item, maybe_slot| {
            if (try b.same(item.node, term.u.order_term.expr)) if (maybe_slot) |idx| break idx;
        } else hidden: {
            const program = try b.value(input, term.u.order_term.expr);
            try project.append(b.arena, program);
            try fields.append(b.arena, b.programs.of(program).field);
            break :hidden fields.items.len - 1;
        };
        const all: []const c.Field = fields.items;
        var relation = try b.add(&.{input}, all, .{ .rows = .{ .project = project.items } });
        if (order.len == 0 and limit == null) return .{ .relation = relation, .columns = names.items };

        const sort_keys = try b.arena.alloc(c.SortKey, order.len);
        for (order, sort_keys, places) |term, *key, slot| {
            key.* = .{
                .expr = try b.asKey(try b.programs.column(all, slot), "ORDER BY"),
                .direction = if (term.u.order_term.direction == lp.LP_SORT_DESC) .desc else .asc,
                // The parser writes NULLS FIRST as ascending. Unless a query says so, NULLs come last in either direction.
                .nulls = if (term.u.order_term.nulls == lp.LP_SORT_ASC) .first else .last,
            };
        }
        var sort: c.SortPlan = .{ .keys = sort_keys };
        if (limit) |l| {
            const how = try b.parts(l.u.limit, &.{ "count", "offset" });
            if (how.count != null) sort.limit = try b.count(how.count);
            if (how.offset != null) sort.offset = try b.count(how.offset);
        }
        relation = try b.add(&.{relation}, all, .{ .sort = sort });
        if (all.len > kept_count) {
            const shown = try b.arena.alloc(c.ProgramId, kept_count);
            for (shown, 0..) |*program, slot| program.* = try b.programs.column(all, slot);
            relation = try b.add(&.{relation}, all[0..kept_count], .{ .rows = .{ .project = shown } });
        }
        return .{ .relation = relation, .columns = names.items };
    }

    // ---- tables and joins ----

    fn from(b: *Binder, node: *Node) !Table {
        return b.fromWithWhere(node, &.{}, &.{});
    }

    fn fromWithWhere(b: *Binder, node: *Node, where_conj: []const *Node, used_where: []bool) anyerror!Table {
        switch (node.kind) {
            lp.LP_FROM_TABLE => {
                if (node.u.from_table.func_args.count > 0) {
                    Diag.refuse(b.programs.diag, "a file is read by its name in quotes, FROM 'file.parquet', and not by {s}(...)", .{node.u.from_table.name});
                    return error.UnsupportedQuery;
                }
                const table = try b.parts(node.u.from_table, &.{ "name", "alias", "single_quoted" });
                const name = std.mem.span(table.name);
                const called = if (table.alias) |alias|
                    std.mem.span(alias)
                else
                    std.fs.path.stem(remote_url.openPath(name));
                if (table.single_quoted == 0) {
                    var with = b.with;
                    while (with) |w| : (with = w.before) if (std.ascii.eqlIgnoreCase(w.name, name)) {
                        const found = w.table orelse {
                            Diag.refuse(b.programs.diag, "a CTE reads itself; only WITH RECURSIVE may, which is not supported", .{});
                            return error.CteCircular;
                        };
                        return b.rename(found, called);
                    };
                }
                return b.source(name, called);
            },
            lp.LP_FROM_SUBQUERY => {
                const inner = try b.parts(node.u.from_subquery, &.{ "select", "alias", "columns", "lateral" });
                if (inner.lateral != 0) {
                    Diag.refuse(b.programs.diag, "LATERAL (a subquery in FROM that reads the tables beside it) is not supported", .{});
                    return error.LateralNotSupported;
                }
                if (withoutParentheses(node) != node) return b.fromWithWhere(inner.select, where_conj, used_where);
                const saved_unnamed = b.unnamed_select;
                b.unnamed_select = false;
                defer b.unnamed_select = saved_unnamed;
                const saved_root = b.is_root;
                b.is_root = false;
                defer b.is_root = saved_root;
                const table = if (isFrom(inner.select)) try b.from(inner.select) else try b.query(inner.select);
                return b.aliasColumns(try b.rename(table, if (inner.alias) |alias| try b.unquoted(alias) else ""), inner.columns);
            },
            lp.LP_JOIN_CLAUSE => {
                if (try b.isCluster(node)) return b.cluster(node, where_conj, used_where);
                if (tree.joinsUnique(node)) {
                    const j = node.u.join;
                    const left = try b.fromWithWhere(j.left, where_conj, used_where);
                    const right = try b.fromWithWhere(j.right, &.{}, &.{});
                    var on: Nodes = .empty;
                    try b.conjuncts(j.on_expr, &on);
                    const kind: c.Join.Kind = if (j.join_type & lp.LP_JOIN_LEFT != 0) .left else .inner;
                    const joined = try b.join(kind, left, right, on.items, null, &.{});
                    b.relations.items[joined.relation.index()].does.join.unique = true;
                    return joined;
                }
                const j = try b.parts(node.u.join, &.{ "left", "right", "join_type", "on_expr", "using_columns" });
                const is_right = j.join_type == lp.LP_JOIN_RIGHT or j.join_type == (lp.LP_JOIN_RIGHT | lp.LP_JOIN_OUTER);
                const kind: c.Join.Kind = switch (j.join_type) {
                    lp.LP_JOIN_INNER, lp.LP_JOIN_CROSS => .inner,
                    lp.LP_JOIN_LEFT, lp.LP_JOIN_LEFT | lp.LP_JOIN_OUTER => .left,
                    lp.LP_JOIN_RIGHT, lp.LP_JOIN_RIGHT | lp.LP_JOIN_OUTER => .left,
                    else => {
                        const natural = j.join_type & lp.LP_JOIN_NATURAL != 0;
                        Diag.refuse(b.programs.diag, "zpq has no {s}", .{
                            if (natural) "NATURAL JOIN; name the columns with ON or USING" else "FULL JOIN",
                        });
                        return error.UnsupportedJoin;
                    },
                };
                if (j.using_columns.count != 0) {
                    if (is_right) {
                        const sentence = "RIGHT JOIN with USING isn't supported; write the condition with ON";
                        Diag.refuse(b.programs.diag, sentence, .{});
                        return error.UnsupportedJoin;
                    }
                    if (j.on_expr != null) return error.SqlParseError;
                    const left = try b.fromWithWhere(j.left, where_conj, used_where);
                    const right = try b.fromWithWhere(j.right, if (kind == .inner) where_conj else &.{}, if (kind == .inner) used_where else &.{});
                    return b.joinUsing(kind, left, right, list(j.using_columns));
                }
                const left = try b.fromWithWhere(j.left, if (is_right) &.{} else where_conj, if (is_right) &.{} else used_where);
                const right = try b.fromWithWhere(j.right, if (kind == .inner) where_conj else &.{}, if (kind == .inner) used_where else &.{});
                var on: Nodes = .empty;
                if (j.on_expr != null) try b.conjuncts(j.on_expr, &on);
                if (is_right) return b.rightJoin(left, right, on.items);
                return b.join(kind, left, right, on.items, null, &.{});
            },
            lp.LP_COMPOUND_SELECT => return b.rename(try b.setOp(node), ""),
            else => return b.unsupported("this FROM clause"),
        }
    }

    /// Whether this is something that can stand in FROM, and no query. In parentheses the parser takes it for a subquery.
    fn isFrom(node: *Node) bool {
        return switch (node.kind) {
            lp.LP_JOIN_CLAUSE, lp.LP_FROM_TABLE, lp.LP_FROM_SUBQUERY => true,
            else => false,
        };
    }

    /// What stands in parentheses, if all that they do is to say what is joined first. Its tables keep their names.
    fn withoutParentheses(node: *Node) *Node {
        var in = node;
        while (in.kind == lp.LP_FROM_SUBQUERY) {
            const it = in.u.from_subquery;
            if (it.alias != null or it.columns.count > 0 or !isFrom(it.select)) break;
            in = it.select;
        }
        return in;
    }

    /// The inner join that this is, with or without ON, as a comma or CROSS JOIN is one too.
    fn plainJoin(node: *Node) ?@FieldType(@FieldType(Node, "u"), "join") {
        const in = withoutParentheses(node);
        if (in.kind != lp.LP_JOIN_CLAUSE) return null;
        const j = in.u.join;
        const plain = (j.join_type == lp.LP_JOIN_INNER or j.join_type == lp.LP_JOIN_CROSS) and j.using_columns.count == 0;
        return if (plain) j else null;
    }

    /// Whether these inner joins are more than a chain where each has an ON: then `cluster` binds them together.
    fn isCluster(b: *Binder, root: *Node) !bool {
        var stack: Nodes = .empty;
        try stack.append(b.arena, root);
        while (stack.pop()) |node| {
            const j = plainJoin(node) orelse continue;
            if (j.on_expr == null or plainJoin(j.right) != null) return true;
            try stack.append(b.arena, j.left);
        }
        return false;
    }

    fn hasSubquery(root: *Node) !bool {
        const Find = struct {
            found: bool = false,
            pub fn enter(f: *@This(), n: *Node) !Walk {
                switch (n.kind) {
                    lp.LP_EXPR_SUBQUERY, lp.LP_EXPR_EXISTS => {
                        f.found = true;
                        return .stop;
                    },
                    lp.LP_EXPR_IN => if (n.u.in.select != null) {
                        f.found = true;
                        return .stop;
                    },
                    else => {},
                }
                return .children;
            }
        };
        var find: Find = .{};
        try walk(root, &find);
        return find.found;
    }

    fn usingColumn(b: *Binder, columns: []const Name, wanted: []const u8) !usize {
        if (try Name.find(columns, .using, wanted, b.programs.diag)) |slot| return slot;
        Diag.setColumn(b.programs.diag, wanted);
        return error.UnknownColumn;
    }

    fn joinUsing(b: *Binder, kind: c.Join.Kind, left: Table, right: Table, using_cols: []const *Node) !Table {
        const hidden_seen = try b.arena.alloc(bool, right.columns.len);
        @memset(hidden_seen, false);
        var on: Nodes = .empty;
        var right_hidden: std.ArrayList(usize) = .empty;
        for (using_cols) |uc| {
            if (uc.kind != lp.LP_EXPR_COLUMN_REF) return error.SqlParseError;
            const col_name = try b.unquoted(uc.u.column_ref.column);
            const l_slot = try b.usingColumn(left.columns, col_name);
            const r_slot = try b.usingColumn(right.columns, col_name);
            if (hidden_seen[r_slot]) return error.AmbiguousColumn;
            hidden_seen[r_slot] = true;
            try b.use(left.columns[l_slot], .value);
            try b.use(right.columns[r_slot], .value);
            try on.append(b.arena, try b.slotsEqual(l_slot, left.columns.len + r_slot));
            try right_hidden.append(b.arena, r_slot);
        }
        return b.join(kind, left, right, on.items, null, right_hidden.items);
    }

    /// `left = right`, two columns of one input.
    fn slotsEqual(b: *Binder, left: usize, right: usize) !*Node {
        const l_node: *Node = lp.lp_node_alloc(b.programs.parse, lp.LP_EXPR_COLUMN_REF) orelse return error.OutOfMemory;
        try tree.setSlot(b.arena, l_node, left);
        const r_node: *Node = lp.lp_node_alloc(b.programs.parse, lp.LP_EXPR_COLUMN_REF) orelse return error.OutOfMemory;
        try tree.setSlot(b.arena, r_node, right);
        const eq: *Node = lp.lp_node_alloc(b.programs.parse, lp.LP_EXPR_BINARY_OP) orelse return error.OutOfMemory;
        eq.u = .{ .binary = .{ .op = lp.LP_OP_EQ, .left = l_node, .right = r_node, .escape = null } };
        return eq;
    }

    fn singleTableFactor(b: *Binder, node: *Node, all_cols: []const Name, slot_factor: []const usize) !?usize {
        const used = try b.slots(node);
        if (used.len == 0) return null;
        const first = used[0];
        if (all_cols[first].optional) return null;
        const origin = all_cols[first].origin;
        const factor = slot_factor[first];
        for (used[1..]) |s| {
            if (all_cols[s].optional or all_cols[s].origin != origin or slot_factor[s] != factor) return null;
        }
        return factor;
    }

    fn whereJoinKey(b: *Binder, node: *Node, step_i: usize, all_cols: []const Name, slot_factor: []const usize) !bool {
        if (node.kind != lp.LP_EXPR_BINARY_OP or node.u.binary.op != lp.LP_OP_EQ) return false;
        const lf = try b.singleTableFactor(node.u.binary.left, all_cols, slot_factor) orelse return false;
        const rf = try b.singleTableFactor(node.u.binary.right, all_cols, slot_factor) orelse return false;
        return (lf < step_i and rf == step_i) or (rf < step_i and lf == step_i);
    }

    fn withinStep(b: *Binder, node: *Node, step_i: usize, slot_factor: []const usize) !bool {
        for (try b.slots(node)) |s| {
            if (slot_factor[s] > step_i) return false;
        }
        return true;
    }

    /// What inner joins connect, from left to right, and their conditions. Each says which of the tables it can name:
    /// those that stand between its own parentheses.
    const Cluster = struct {
        factors: Nodes = .empty,
        on: std.ArrayList(struct { node: *Node, first: usize, end: usize }) = .empty,

        fn add(all: *Cluster, b: *Binder, node: *Node) anyerror!void {
            if (plainJoin(node) == null) return all.factors.append(b.arena, node);
            const j = try b.parts(withoutParentheses(node).u.join, &.{ "left", "right", "join_type", "on_expr", "using_columns" });
            const first = all.factors.items.len;
            try all.add(b, j.left);
            try all.add(b, j.right);
            var on: Nodes = .empty;
            if (j.on_expr != null) try b.conjuncts(j.on_expr, &on);
            for (on.items) |cond| try all.on.append(b.arena, .{ .node = cond, .first = first, .end = all.factors.items.len });
        }
    };

    /// Inner joins put together from parts that aren't in a chain, or with a condition that is only in WHERE: each part
    /// is joined to those before it in the order of FROM. `joins.ordered` chooses the order they run in.
    fn cluster(b: *Binder, root: *Node, where_conj: []const *Node, used_where: []bool) !Table {
        var all: Cluster = .{};
        try all.add(b, root);
        const factor_nodes = all.factors;

        const m = factor_nodes.items.len;
        const factors = try b.arena.alloc(Table, m);
        var all_cols_list: std.ArrayList(Name) = .empty;
        var slot_factor_list: std.ArrayList(usize) = .empty;
        for (factor_nodes.items, factors, 0..) |fn_node, *tbl, fi| {
            tbl.* = try b.fromWithWhere(fn_node, where_conj, used_where);
            for (tbl.columns) |col| {
                try all_cols_list.append(b.arena, col);
                try slot_factor_list.append(b.arena, fi);
            }
        }
        const all_cols = all_cols_list.items;
        const slot_factor = slot_factor_list.items;

        const Candidate = struct { node: *Node, where_idx: ?usize, used: bool = false };
        var cands: std.ArrayList(Candidate) = .empty;
        // See `join`.
        var after: std.ArrayList(struct { node: *Node, visible: []const Name }) = .empty;
        for (all.on.items) |cond| {
            const visible = try b.arena.alloc(Name, all_cols.len);
            for (visible, all_cols, slot_factor) |*name, column, factor| {
                name.* = if (cond.first <= factor and factor < cond.end) column else .{ .column = "", .there = true };
            }
            if (inTable(cond.node) != null) {
                try after.append(b.arena, .{ .node = cond.node, .visible = visible });
                continue;
            }
            try b.resolve(cond.node, visible, &.{});
            try cands.append(b.arena, .{ .node = cond.node, .where_idx = null });
        }
        for (where_conj, used_where, 0..) |cond, already, wi| {
            if (already) continue;
            if (cond.kind != lp.LP_EXPR_BINARY_OP or cond.u.binary.op != lp.LP_OP_EQ) continue;
            if (try hasSubquery(cond)) continue;
            const clone_node = try tree.clone(b.programs.parse, cond);
            b.resolve(clone_node, all_cols, &.{}) catch |err| switch (err) {
                error.UnknownColumn => continue,
                else => return err,
            };
            try cands.append(b.arena, .{ .node = clone_node, .where_idx = wi });
        }

        var current = factors[0];
        for (1..m) |step_i| {
            var step_on: Nodes = .empty;
            for (cands.items) |*cand| {
                if (cand.used) continue;
                const take = if (cand.where_idx != null)
                    try b.whereJoinKey(cand.node, step_i, all_cols, slot_factor)
                else
                    try b.withinStep(cand.node, step_i, slot_factor);
                if (!take) continue;
                cand.used = true;
                if (cand.where_idx) |wi| used_where[wi] = true;
                try step_on.append(b.arena, cand.node);
            }
            current = try b.join(.inner, current, factors[step_i], step_on.items, null, &.{});
        }
        for (after.items) |one| {
            current.relation = try b.whereOne(.{ .relation = current.relation, .columns = one.visible }, one.node);
        }
        return current;
    }

    /// A table read from outside, bound once with all its columns; `prune` drops unused ones afterward.
    fn source(b: *Binder, name: []const u8, called: []const u8) !Table {
        const id = b.sources.items.len;
        const origin = b.next_origin;
        b.next_origin += 1;
        const described = try b.catalog.describe(b.catalog.ctx, b.arena, name);
        try b.sources.append(b.arena, described);

        var columns: std.ArrayList(c.ReadSlot) = .empty;
        var schema: std.ArrayList(c.Field) = .empty;
        var names: std.ArrayList(Name) = .empty;
        var nested = described.nested;
        for (described.schema, 0..) |field, i| {
            const place: ?c.Source.Nested = if (nested.len > 0 and nested[0].column.index() == i) place: {
                defer nested = nested[1..];
                break :place nested[0];
            } else null;
            const refused = for (described.unsupported) |one| {
                if (one.column.index() == i) break one;
            } else null;
            const path = if (place) |one| one.path else &.{};
            const last: ?Name = names.getLastOrNull();
            if (path.len > 0 and (last == null or last.?.path.len == 0 or !samePath(last.?.path[0..1], path[0..1]))) b.groups += 1;
            const nm: Name = .{
                .table = called,
                .column = field.name,
                .path = path,
                .lacks = if (place) |one| if (one.optional.len > 0) one.optional else try b.allTrue(path.len) else &.{},
                .group = b.groups,
                .repeated = if (place) |one| one.repeated else false,
                .nameless = if (place) |one| one.nameless else null,
                .unsupported = if (refused) |one| if (one.reason != .mismatch) one.type else null else null,
                .copy_only = if (refused) |one| one.reason == .copy_only else false,
                .conflicting = if (refused) |one| if (one.reason == .mismatch) .{ .its = one.reason.mismatch, .paths = described.paths } else null else null,
                .origin = origin,
            };
            try names.append(b.arena, nm);
            try columns.append(b.arena, .of(i));
            try schema.append(b.arena, field);
            if (nm.conflicting != null) {
                // No type that goes by which file comes first.
                schema.items[i].meaning = .boolean;
            } else if (field.meaning.eql(.float16)) {
                // It's a DOUBLE to the whole query. Only a copy keeps it, and asks the source for it.
                schema.items[i].meaning = .float64;
                schema.items[i].half = true;
            }
        }
        // For each group what says where it is there. `prune` drops those that nobody writes.
        var last: Name = .{ .column = "" };
        for (0..described.schema.len) |i| {
            const nm = names.items[i];
            if (nm.path.len == 0 or nm.repeated) continue;
            for (1..nm.path.len) |depth| {
                if (last.isIn(nm, depth)) continue;
                const label = try std.mem.join(b.arena, ".", nm.path[0..depth]);
                try names.append(b.arena, .{
                    .table = called,
                    .column = label,
                    .path = nm.path[0..depth],
                    .lacks = nm.lacks[0..depth],
                    .group = nm.group,
                    .there = true,
                    .origin = origin,
                });
                try columns.append(b.arena, .{ .column = .{ .id = .of(i), .wants = .{ .group = @intCast(depth) } } });
                const nullable = std.mem.indexOfScalar(bool, nm.lacks[0..depth], true) != null;
                try schema.append(b.arena, .{ .name = label, .meaning = .boolean, .nullable = nullable });
            }
            last = nm;
        }
        const does: Does = .{ .source = .{ .id = .of(id), .columns = columns.items } };
        return .{ .relation = try b.add(&.{}, schema.items, does), .columns = names.items };
    }

    fn allTrue(b: *Binder, n: usize) ![]const bool {
        const all = try b.arena.alloc(bool, n);
        @memset(all, true);
        return all;
    }

    fn aliasColumns(b: *Binder, table: Table, cols: lp.LpNodeList) !Table {
        const aliases = list(cols);
        if (aliases.len == 0) return table;
        const columns = try b.arena.dupe(Name, table.columns);
        var i: usize = 0;
        for (aliases) |node| {
            if (i == columns.len or columns[i].there) break;
            const alias = try b.unquoted(node.u.column_ref.column);
            const first = table.columns[i];
            if (first.path.len == 0) {
                columns[i].column = alias;
                columns[i].nameless = null;
                i += 1;
                continue;
            }
            // A group is one column here.
            for (columns, table.columns, 0..) |*name, before, slot| if (before.isIn(first, 1)) {
                name.path = try b.under(alias, before.path);
                name.column = try std.mem.join(b.arena, ".", name.path);
                name.nameless = null;
                if (!name.there) i = slot + 1;
            };
        }
        return .{ .relation = table.relation, .columns = columns };
    }

    /// `path` with another name for the outermost group.
    fn under(b: *Binder, top: []const u8, path: []const []const u8) ![]const []const u8 {
        const names = try b.arena.dupe([]const u8, path);
        names[0] = top;
        return names;
    }

    fn rename(b: *Binder, table: Table, called: []const u8) !Table {
        const origin = b.next_origin;
        b.next_origin += 1;
        const columns = try b.arena.dupe(Name, table.columns);
        for (columns) |*column| {
            column.table = called;
            column.origin = origin;
            column.optional = false;
            column.was = null;
        }
        return .{ .relation = table.relation, .columns = columns };
    }

    /// `A RIGHT JOIN B ON P` is `B LEFT JOIN A ON P` followed by a column-reordering projection `[A..., B...]`.
    /// That preserves B's row order (then A within B) independent of file sizes and worker count, keeps B-only ON
    /// predicates in residual while pushing A-only ON predicates below A, and marks A's output columns nullable.
    fn rightJoin(b: *Binder, left: Table, right_: Table, on: []const *Node) !Table {
        const swapped = try b.join(.left, right_, left, on, null, &.{});
        const lw = left.columns.len;
        const rw = right_.columns.len;
        const swapped_fields = b.schemaOf(swapped.relation);
        std.debug.assert(swapped_fields.len == rw + lw);
        const fields = try b.arena.alloc(c.Field, lw + rw);
        const proj = try b.arena.alloc(c.ProgramId, lw + rw);
        for (0..lw) |i| {
            fields[i] = swapped_fields[rw + i];
            proj[i] = try b.programs.column(swapped_fields, rw + i);
        }
        for (0..rw) |i| {
            fields[lw + i] = swapped_fields[i];
            proj[lw + i] = try b.programs.column(swapped_fields, i);
        }
        const columns = try std.mem.concat(b.arena, Name, &.{ left.columns, right_.columns });
        for (columns[0..lw]) |*name| name.optional = true;
        return .{
            .relation = try b.add(&.{swapped.relation}, fields, .{ .rows = .{ .project = proj } }),
            .columns = columns,
        };
    }

    /// `on` may read both sides. An equality of one side with the other is a key. A condition on one side alone
    /// filters that side first, unless it is the side whose rows stay without a match. The rest is tested on each pair,
    /// also an equality of types that keys can't have. But a join of nothing else is refused: it would test all pairs.
    ///
    /// `x IN (SELECT ...)` is a join itself. For an inner join it comes after this one, as if it stood in WHERE. Else it
    /// restricts the side that `x` is of before this join, and only where that is the same.
    fn join(
        b: *Binder,
        kind: c.Join.Kind,
        left: Table,
        right_: Table,
        on: []const *Node,
        last: ?*Node,
        right_hidden: []const usize,
    ) anyerror!Table {
        var l = left.relation;
        var r = right_.relation;
        const width = left.columns.len;
        const pair = try std.mem.concat(b.arena, Name, &.{ left.columns, right_.columns });
        for (right_hidden) |r_slot| pair[width + r_slot].using_hidden = true;
        const fields = try std.mem.concat(b.arena, c.Field, &.{ b.schemaOf(l), b.schemaOf(r) });
        var left_keys: std.ArrayList(c.ProgramId) = .empty;
        var right_keys: std.ArrayList(c.ProgramId) = .empty;
        var residual: ?*Node = null;
        // Each condition on both sides, and which of the keys it is.
        var both: std.ArrayList(struct { *Node, ?usize }) = .empty;
        var no_keys: ?[2]c.Field = null;
        var after: Nodes = .empty;
        for (on) |node| {
            if (inTable(node)) |in| {
                if (kind == .inner) {
                    try after.append(b.arena, node);
                    continue;
                }
                const x = try tree.clone(b.programs.parse, in.expr);
                if (kind == .left) try b.resolve(x, pair, &.{}) else try b.resolveInner(x, pair, width);
                const side = try b.sideOf(x, width);
                if (side == .right) {
                    r = try b.whereOne(.{ .relation = r, .columns = right_.columns }, node);
                } else if (side == .left and kind == .semi) {
                    l = try b.whereOne(.{ .relation = l, .columns = left.columns }, node);
                } else {
                    Diag.refuse(b.programs.diag, "{s}", .{if (kind == .left)
                        "in the ON of a LEFT or RIGHT JOIN, x IN (SELECT ...) needs an x of the table that may have no match"
                    else
                        "in the WHERE of EXISTS, x IN (SELECT ...) needs an x of the subquery's own tables"});
                    return error.SubqueryNotSupported;
                }
                continue;
            }
            // A subquery's own columns hide the ones of the query around it.
            if (kind == .inner or kind == .left) try b.resolve(node, pair, &.{}) else try b.resolveInner(node, pair, width);
            switch (try b.sideOf(node, width)) {
                .left => if (kind == .left or kind == .anti) {
                    residual = try tree.both(b.programs.parse, residual, node);
                    try both.append(b.arena, .{ node, null });
                } else {
                    l = try b.filter(l, node);
                },
                .right => r = try b.filter(r, try b.shifted(node, width)),
                .both => if (try b.equality(node, width)) |sides| {
                    const x = try b.value(l, sides[0]);
                    const y = try b.value(r, try b.shifted(sides[1], width));
                    if (try b.keysOf(x, y)) |pair_keys| {
                        try both.append(b.arena, .{ node, left_keys.items.len });
                        try left_keys.append(b.arena, pair_keys[0]);
                        try right_keys.append(b.arena, pair_keys[1]);
                    } else {
                        if (no_keys == null) no_keys = .{ b.programs.of(x).field, b.programs.of(y).field };
                        residual = try tree.both(b.programs.parse, residual, node);
                        try both.append(b.arena, .{ node, null });
                    }
                } else {
                    residual = try tree.both(b.programs.parse, residual, node);
                    try both.append(b.arena, .{ node, null });
                },
            }
        }
        if (no_keys) |sides| if (left_keys.items.len == 0) return b.notKeys(sides[0], sides[1]);
        if (last) |node| {
            try b.resolveInner(node, pair, width);
            residual = try tree.both(b.programs.parse, residual, node);
            try both.append(b.arena, .{ node, null });
        }
        const rest: ?c.ProgramId = if (residual) |node|
            b.programs.conditionWithScalars(fields, node, try b.slots(node), try b.scalarFields()) catch |err|
                return b.misplaced(err, node, fields)
        else
            null;
        // A NOT IN asks for more than whether a key is equal.
        const on_pairs = if (kind == .not_in) null else other: {
            break :other try b.onPairs(fields, left_keys.items, right_keys.items, both.items);
        };
        if (kind == .left) {
            for (fields[width..]) |*field| field.nullable = true;
            for (pair[width..]) |*name| name.optional = true;
        }
        const keeps_right = kind == .inner or kind == .left;
        var joined: Table = .{
            .relation = try b.add(&.{ l, r }, if (keeps_right) fields else fields[0..width], .{ .join = .{
                .kind = kind,
                .left_keys = left_keys.items,
                .right_keys = right_keys.items,
                .residual = rest,
                .on_pairs = on_pairs,
            } }),
            .columns = if (keeps_right) pair else left.columns,
        };
        for (after.items) |node| joined.relation = try b.whereOne(joined, node);
        return joined;
    }

    /// See `Join.on_pairs`. `conditions` are all those of the join on both sides, each with the key that it is, and
    /// `fields` those of a pair of rows.
    fn onPairs(
        b: *Binder,
        fields: c.Schema,
        left_keys: []const c.ProgramId,
        right_keys: []const c.ProgramId,
        conditions: []const struct { *Node, ?usize },
    ) !?c.Join.OnPairs {
        var keys: std.ArrayList(usize) = .empty;
        for (left_keys, right_keys, 0..) |left, right, i| {
            if (!b.programs.canFail(left) and !b.programs.canFail(right)) try keys.append(b.arena, i);
        }
        if (left_keys.len < 2 or keys.items.len == left_keys.len) return null;
        if (keys.items.len == 0) try keys.append(b.arena, 0);
        var nodes: struct { sure: ?*Node = null, equal: ?*Node = null, rest: ?*Node = null } = .{};
        for (conditions) |one| {
            const node, const key = one;
            if (key) |i| if (std.mem.indexOfScalar(usize, keys.items, i) != null) continue;
            const part = part: {
                if (key != null) break :part &nodes.equal;
                break :part if (b.programs.canFail(try b.onRows(fields, node))) &nodes.rest else &nodes.sure;
            };
            part.* = try tree.both(b.programs.parse, part.*, node);
        }
        var its: c.Join.OnPairs.Parts = .{};
        var all: ?*Node = null;
        inline for (.{ "sure", "equal", "rest" }) |name| if (@field(nodes, name)) |node| {
            @field(its, name) = try b.onRows(fields, node);
            all = try tree.both(b.programs.parse, all, node);
        };
        return .{ .keys = keys.items, .residual = try b.onRows(fields, all.?), .parts = its };
    }

    /// `node` as a condition on rows of these fields.
    fn onRows(b: *Binder, fields: c.Schema, node: *Node) !c.ProgramId {
        return b.programs.conditionWithScalars(fields, node, try b.slots(node), try b.scalarFields());
    }

    /// The two keys of an equality, as one type. They are equal where `=` is true in a condition.
    fn alignKeys(b: *Binder, left: c.ProgramId, right: c.ProgramId) ![2]c.ProgramId {
        return try b.keysOf(left, right) orelse b.notKeys(b.programs.of(left).field, b.programs.of(right).field);
    }

    /// Null if a condition can compare the two, but keys can't have their types.
    fn keysOf(b: *Binder, left: c.ProgramId, right: c.ProgramId) !?[2]c.ProgramId {
        const l = b.programs.of(left).field;
        const r = b.programs.of(right).field;
        if (l.meaning.isOpaque() or r.meaning.isOpaque()) {
            Diag.set(b.programs.diag, (if (l.meaning.isOpaque()) l else r).name, .none);
            return error.JoinKeyType;
        }
        // Text and BLOB are compared by the bytes that are stored, and those are the key already.
        if (l.meaning.eql(r.meaning) or (isBytes(l.meaning) and isBytes(r.meaning))) {
            try conditions_mod.checkFloatArithmetic(l.computed_float != .none, r.computed_float != .none);
            return .{ left, right };
        }
        const common = commonMeaning(l.meaning, r.meaning) orelse {
            if (!isExact(l.meaning) or !isExact(r.meaning)) {
                try b.comparable(l, r);
                try conditions_mod.checkFloatArithmetic(l.computed_float != .none, r.computed_float != .none);
                return null;
            }
            // No 38 digits hold all values of both. The side with more decimals keeps its own, which are DECIMALs of
            // up to 38 digits, so a value of the other side that has more once it gets those decimals equals none.
            const all: c.Meaning = .{ .decimal = .{
                .precision = 38,
                .scale = @max(Digits.of(l.meaning).scale, Digits.of(r.meaning).scale),
            } };
            return .{
                try b.programs.coerceWith(left, all, .equals_none),
                try b.programs.coerceWith(right, all, .equals_none),
            };
        };
        try conditions_mod.checkFloatArithmetic(l.computed_float != .none, r.computed_float != .none);
        return .{ try b.programs.coerce(left, common), try b.programs.coerce(right, common) };
    }

    /// Refuses two keys that a condition can't compare, in the words that `left = right` is refused with there.
    fn comparable(b: *Binder, left: c.Field, right: c.Field) !void {
        Diag.set(b.programs.diag, left.name, .none);
        _ = b.programs.condition(&.{ left, right }, try b.slotsEqual(0, 1), &.{ 0, 1 }) catch |err|
            return if (err == error.TypeMismatch) error.JoinKeyTypeMismatch else err;
        Diag.set(b.programs.diag, "", .none);
    }

    /// The refusal of two keys that a condition can compare.
    fn notKeys(b: *Binder, left: c.Field, right: c.Field) error{JoinKeyTypeMismatch} {
        var what: diag_mod.Text = .{};
        for ([_]c.Meaning{ left.meaning, right.meaning }, 0..) |meaning, i| {
            if (i > 0) what.append(" = ");
            why.appendType(&what, meaning);
            // SQL has no name of its own for this one.
            if (meaning == .time and meaning.time.unit == .millis) what.append(" (milliseconds)");
        }
        Diag.set(b.programs.diag, left.name, .{ .type_mismatch = .{ .what = what, .hint = asKeys(left.meaning, right.meaning) } });
        return error.JoinKeyTypeMismatch;
    }

    /// What to write if a condition can compare two types, but the keys of a join can't have them.
    fn asKeys(left: c.Meaning, right: c.Meaning) []const u8 {
        if (left == .null_only or right == .null_only) return "an equality join cannot match a NULL key";
        if ((left == .json and isBytes(right)) or (right == .json and isBytes(left))) return "cast the JSON key to VARCHAR";
        for ([_]c.Meaning{ left, right }) |one| if (one == .boolean)
            return "for the BOOLEAN, write CASE WHEN x THEN 1 WHEN NOT x THEN 0 END";
        if (left == .time and right == .time) return if (left.time.utc == right.time.utc)
            "cast both sides to VARCHAR"
        else
            "in place of x = y, write x <= y AND x >= y";
        if (left == .float or right == .float) return "cast the FLOAT to DOUBLE";
        if (left == .uuid or right == .uuid) return "in place of x = y, write NOT (x <> y)";
        // TIMESTAMP has microseconds, and one of nanoseconds with a zone has no CAST.
        for ([_]c.Meaning{ left, right }) |one| if (one == .timestamp and one.timestamp.unit == .nanos)
            return "in place of x = y, write x <= y AND x >= y";
        if (left == .int96 or right == .int96 or (left == .timestamp and right == .timestamp)) return "cast both sides to TIMESTAMP";
        return "join keys must have compatible types";
    }

    /// `a = b` where one reads the left side only and the other the right side only, in that order.
    fn equality(b: *Binder, node: *Node, width: usize) !?[2]*Node {
        if (node.kind != lp.LP_EXPR_BINARY_OP or node.u.binary.op != lp.LP_OP_EQ) return null;
        const x: *Node = node.u.binary.left;
        const y: *Node = node.u.binary.right;
        const xs = try b.sideOf(x, width);
        const ys = try b.sideOf(y, width);
        if (xs == .left and ys == .right) return .{ x, y };
        if (xs == .right and ys == .left) return .{ y, x };
        return null;
    }

    // ---- conditions ----

    fn whereList(b: *Binder, table: Table, all: []const *Node) !c.RelationId {
        // Subqueries may put more columns beside those of `table`. Nobody can name them.
        var now = table;
        // Each subquery that stands for a value may put one more join above these.
        const all_joined = for (all) |each| {
            if ((try b.subqueries(each)).len > 0) break false;
        } else true;
        for (all) |each| for (try b.apart(each)) |one| {
            if (asksTable(one)) {
                now.relation = try b.whereOne(now, one);
            } else {
                for (try b.subqueries(one)) |node| {
                    b.reads_outer = false;
                    if (b.bindScalarSubquery(node, now.columns)) |_| continue else |err| if (!b.reads_outer) return err;
                    // It isn't refused yet, so nothing may say so.
                    Diag.set(b.programs.diag, "", .none);
                    now = try b.withValue(now, node);
                    b.reads_outer = false;
                }
                try b.resolve(one, now.columns, &.{});
                if (all_joined) b.whole_from = now.relation;
                defer b.whole_from = null;
                now.relation = try b.filter(now.relation, one);
            }
        };
        if (now.columns.len == table.columns.len) return now.relation;
        const fields = b.schemaOf(now.relation)[0..table.columns.len];
        const project = try b.arena.alloc(c.ProgramId, fields.len);
        for (project, 0..) |*program, slot| program.* = try b.programs.column(fields, slot);
        return b.add(&.{now.relation}, fields, .{ .rows = .{ .project = project } });
    }

    /// An EXISTS or IN (SELECT ...), or NOT with one. It is a join, so it has to be a condition by itself.
    fn asksTable(node: *Node) bool {
        const inner: *Node = tree.negatedBy(node) orelse node;
        return inner.kind == lp.LP_EXPR_EXISTS or inTable(node) != null;
    }

    /// `x IN (SELECT ...)`, or NOT with one.
    fn inTable(node: *Node) ?@FieldType(@FieldType(Node, "u"), "in") {
        const inner: *Node = tree.negatedBy(node) orelse node;
        return if (inner.kind == lp.LP_EXPR_IN and inner.u.in.select != null) inner.u.in else null;
    }

    /// The parts of a condition in a WHERE, if one of them asks another table. `NOT (EXISTS (...) OR x)` is two conditions.
    /// Everything else stays whole. By itself a part of it could be asked of more rows, and fail on one of them.
    fn apart(b: *Binder, node: *Node) ![]const *Node {
        // The parts of an AND are conditions by themselves already.
        if (tree.negatedBy(node) != null) {
            const split = try tree.conditions(b.arena, b.programs.parse, node);
            for (split) |part| if (asksTable(part)) return split;
        }
        return b.arena.dupe(*Node, &.{node});
    }

    /// The subqueries in `node` that stand for a value.
    fn subqueries(b: *Binder, node: *Node) ![]const *Node {
        const Find = struct {
            b: *Binder,
            found: Nodes = .empty,
            pub fn enter(f: *@This(), one: *Node) !Walk {
                if (tree.isQuery(one)) return .skip; // of an IN
                if (one.kind != lp.LP_EXPR_SUBQUERY) return .children;
                try f.found.append(f.b.arena, one);
                return .skip;
            }
        };
        var find: Find = .{ .b = b };
        try walk(node, &find);
        return find.found.items;
    }

    /// `now` with the value beside each row that the subquery `node` has for it, which then stands for that value. What
    /// the subquery compares its rows with by `=` are keys: its rows are grouped by them, and a row finds its group by a
    /// LEFT JOIN. So no row is lost or comes twice. The groups hold only the aggregates. The expression around them is
    /// worked out above the join, where a row without a group has what an aggregate gives for no rows.
    fn withValue(b: *Binder, now: Table, node: *Node) !Table {
        const asked: *Node = (try b.parts(node.u.subquery, &.{"select"})).select;
        if (asked.kind != lp.LP_STMT_SELECT) return b.correlated();
        const sub = asked.u.select;
        if (tree.unread(sub, &.{ "result_columns", "from", "where" }) != null or sub.from == null) return b.correlated();
        const shown = list(sub.result_columns);
        if (shown.len != 1) return b.correlated();
        const given: *Node = expression(shown[0]);
        if (isBareAvgState(given)) {
            Diag.refuse(b.programs.diag, "a subquery that stands for a value must have one column, and this one has 2", .{});
            return error.SubqueryNotSupported;
        }
        if (try hasAvgState(given)) {
            Diag.refuse(b.programs.diag, "avg_state gives a sum and a count and can't stand in an expression; use avg", .{});
            return error.SubqueryNotSupported;
        }
        if (!try b.anyAggregate(&.{given}) or try hasWindow(given) or try hasSubquery(given)) return b.correlated();

        const width = now.columns.len;
        std.debug.assert(width == b.schemaOf(now.relation).len);
        var asks: Nodes = .empty;
        if (sub.where != null) try b.conjuncts(sub.where, &asks);
        const used = try b.arena.alloc(bool, asks.items.len);
        @memset(used, false);
        var inner = try b.fromWithWhere(sub.from, asks.items, used);
        const names = try std.mem.concat(b.arena, Name, &.{ now.columns, inner.columns });
        var ties: std.ArrayList([2]*Node) = .empty;
        for (asks.items, used) |ask, is_used| if (!is_used) {
            if (try hasSubquery(ask)) return b.correlated();
            try b.resolveInner(ask, names, width);
            const reads = try b.slots(ask);
            if (reads.len == 0 or reads[0] >= width) {
                inner.relation = try b.filter(inner.relation, try b.shifted(ask, width));
            } else try ties.append(b.arena, try b.equality(ask, width) orelse return b.correlated());
        };
        if (ties.items.len == 0) return b.correlated();
        const scope: OuterScope = .{ .names = now.columns, .parent = b.outer_scope };
        b.outer_scope = &scope;
        defer b.outer_scope = scope.parent;
        try b.resolve(given, inner.columns, &.{});

        // Both sides of a tie as the join compares them. Two rows whose keys only become equal by that are in one group.
        const left_keys = try b.arena.alloc(c.ProgramId, ties.items.len);
        const right_keys = try b.arena.alloc(c.ProgramId, ties.items.len);
        const keys = try b.arena.alloc(*Node, ties.items.len);
        const before = b.schemaOf(inner.relation);
        const fields = try b.arena.alloc(c.Field, before.len + keys.len);
        const project = try b.arena.alloc(c.ProgramId, fields.len);
        @memcpy(fields[0..before.len], before);
        for (project[0..before.len], 0..) |*program, slot| program.* = try b.programs.column(before, slot);
        for (ties.items, left_keys, keys, before.len..) |tie, *left, *key, slot| {
            left.*, project[slot] = try b.alignKeys(
                try b.value(now.relation, tie[0]),
                try b.value(inner.relation, try b.shifted(tie[1], width)),
            );
            fields[slot] = b.programs.of(project[slot]).field;
            key.* = lp.lp_node_alloc(b.programs.parse, lp.LP_EXPR_COLUMN_REF) orelse return error.OutOfMemory;
            try tree.setSlot(b.arena, key.*, slot);
        }
        const keyed = try b.add(&.{inner.relation}, fields, .{ .rows = .{ .project = project } });
        const grouped = (try b.group(keyed, keys, null, &.{given}, &.{}, null)).?.relation;

        const groups = b.schemaOf(grouped);
        const beside = try b.arena.dupe(c.Field, groups);
        for (beside) |*field| {
            field.nullable = true;
            if (field.computed_float != .none) field.computed_float = .scalar;
        }
        for (right_keys, 0..) |*key, slot| key.* = try b.programs.column(groups, slot);
        try b.besideRows(given, width, groups);
        node.* = given.*;
        const unnamed = try b.arena.alloc(Name, groups.len);
        @memset(unnamed, .{ .column = "", .there = true });
        return .{
            .relation = try b.add(
                &.{ now.relation, grouped },
                try std.mem.concat(b.arena, c.Field, &.{ b.schemaOf(now.relation), beside }),
                .{ .join = .{ .kind = .left, .left_keys = left_keys, .right_keys = right_keys } },
            ),
            .columns = try std.mem.concat(b.arena, Name, &.{ now.columns, unnamed }),
        };
    }

    /// `node` reads groups. Now it reads them where they stand beside other rows, from column `at` on. A row without a
    /// group has a NULL there. That is what an aggregate gives for no rows, but for one that is never NULL: it counts.
    fn besideRows(b: *Binder, node: *Node, at: usize, groups: c.Schema) !void {
        const Move = struct {
            b: *Binder,
            at: usize,
            groups: c.Schema,
            pub fn enter(m: *@This(), one: *Node) !Walk {
                const slot = slotOf(one) orelse return .children;
                if (slot >= scalar_slot) return .skip;
                if (m.groups[slot].nullable) return m.b.becomes(one, m.at + slot);
                const memory = m.b.programs.parse;
                const counted: *Node = lp.lp_node_alloc(memory, lp.LP_EXPR_COLUMN_REF) orelse return error.OutOfMemory;
                const zero: *Node = lp.lp_node_alloc(memory, lp.LP_EXPR_LITERAL_INT) orelse return error.OutOfMemory;
                try tree.setSlot(m.b.arena, counted, m.at + slot);
                zero.u = .{ .literal = .{ .value = try m.b.arena.dupeSentinel(u8, "0", 0) } };
                const args = try m.b.arena.dupe([*c]Node, &.{ counted, zero });
                one.kind = lp.LP_EXPR_FUNCTION;
                one.u = .{ .function = std.mem.zeroes(@FieldType(@FieldType(Node, "u"), "function")) };
                one.u.function.name = try m.b.arena.dupeSentinel(u8, "coalesce", 0);
                one.u.function.args = .{ .items = args.ptr, .count = 2, .capacity = 2 };
                return .skip;
            }
        };
        var move: Move = .{ .b = b, .at = at, .groups = groups };
        try walk(node, &move);
    }

    /// One condition of a WHERE. A subquery in it is a join that keeps or drops rows and adds no column.
    fn whereOne(b: *Binder, table: Table, node: *Node) !c.RelationId {
        const negated = node.kind == lp.LP_EXPR_UNARY_OP and node.u.unary.op == lp.LP_UOP_NOT;
        const inner: *Node = if (negated) node.u.unary.operand else node;
        if (inner.kind == lp.LP_EXPR_EXISTS) {
            const asked: *Node = inner.u.exists.select;
            if (asked.kind != lp.LP_STMT_SELECT) return b.unsupported("a set operation in EXISTS");
            // DISTINCT doesn't change whether there is a row.
            const sub = try b.parts(asked.u.select, &.{ "with", "result_columns", "from", "where", "distinct", "group_by", "having", "order_by" });
            const outer = b.with;
            defer b.with = outer;
            try b.readWith(asked);
            if (sub.group_by.count > 0 or sub.having != null) {
                return b.existsGrouped(table, sub, negated);
            }
            var on: Nodes = .empty;
            const right = try b.fromAsked(sub, &on);
            for (list(sub.result_columns)) |column| try b.idle(table, right, selected(column), "an expression in the SELECT list of EXISTS");
            for (list(sub.order_by)) |term| {
                const by: *Node = term.u.order_term.expr;
                if (!try b.isAlias(by, list(sub.result_columns))) try b.idle(table, right, by, "an expression in the ORDER BY of EXISTS");
            }
            return (try b.join(if (negated) .anti else .semi, table, right, on.items, null, &.{})).relation;
        }
        if (inner.kind == lp.LP_EXPR_IN and inner.u.in.select != null) {
            const none_of = negated != (inner.u.in.is_not != 0);
            const saved_root = b.is_root;
            b.is_root = false;
            defer b.is_root = saved_root;
            b.reads_outer = false;
            const right = b.within(table.columns, inner.u.in.select) catch |err| {
                if (!b.reads_outer) return err;
                // It isn't refused yet, so nothing may say so.
                Diag.set(b.programs.diag, "", .none);
                return b.amongAsked(table, inner, none_of);
            };
            if (right.columns.len != 1) return b.unsupported("IN over several columns");
            try b.use(right.columns[0], .value);
            try b.resolve(inner.u.in.expr, table.columns, &.{});
            const pair_keys = try b.alignKeys(try b.value(table.relation, inner.u.in.expr), try b.programs.column(b.schemaOf(right.relation), 0));
            const kind: c.Join.Kind = if (none_of) .not_in else .semi;
            return b.add(&.{ table.relation, right.relation }, b.schemaOf(table.relation), .{ .join = .{
                .kind = kind,
                .left_keys = try b.arena.dupe(c.ProgramId, &.{pair_keys[0]}),
                .right_keys = try b.arena.dupe(c.ProgramId, &.{pair_keys[1]}),
            } });
        }
        try b.resolve(node, table.columns, &.{});
        return b.filter(table.relation, node);
    }

    fn selected(column: *Node) *Node {
        return if (column.kind == lp.LP_RESULT_COLUMN) column.u.result_column.expr else column;
    }

    fn isAlias(b: *Binder, node: *Node, columns: []const *Node) !bool {
        if (node.kind != lp.LP_EXPR_COLUMN_REF or node.u.column_ref.table != null) return false;
        const name = try b.unquoted(node.u.column_ref.column);
        for (columns) |column| if (column.kind == lp.LP_RESULT_COLUMN) if (column.u.result_column.alias) |alias| {
            if (std.ascii.eqlIgnoreCase(try b.unquoted(alias), name)) return true;
        };
        return false;
    }

    /// What EXISTS selects, and in which order, doesn't change whether there is a row. So `expr` has to mean something,
    /// but nothing works it out. An aggregate function would make one row of none.
    fn idle(b: *Binder, table: Table, right: Table, expr: *Node, what: []const u8) !void {
        switch (expr.kind) {
            lp.LP_EXPR_STAR, lp.LP_EXPR_LITERAL_INT, lp.LP_EXPR_LITERAL_FLOAT => return,
            lp.LP_EXPR_LITERAL_STRING, lp.LP_EXPR_LITERAL_BLOB, lp.LP_EXPR_LITERAL_NULL, lp.LP_EXPR_LITERAL_BOOL => return,
            else => {},
        }
        const pair = try std.mem.concat(b.arena, Name, &.{ table.columns, right.columns });
        if (expr.kind == lp.LP_EXPR_COLUMN_REF) {
            const all: Lookup = .{ .b = b, .names = pair, .items = &.{}, .inner = table.columns.len };
            if (try all.find(expr) == null) return all.unknown(expr);
            return;
        }
        if (try hasSubquery(expr) or try hasWindow(expr) or try b.anyAggregate(&.{expr})) return b.unsupported(what);
        const node = try tree.clone(b.programs.parse, expr);
        try b.resolveInner(node, pair, table.columns.len);
        const fields = try std.mem.concat(b.arena, c.Field, &.{ b.schemaOf(table.relation), b.schemaOf(right.relation) });
        _ = b.programs.valueWithScalars(fields, node, try b.slots(node), try b.scalarFields()) catch |err| {
            // A condition can't be a value anywhere else yet.
            _ = b.onRows(fields, node) catch return b.misplaced(err, node, fields);
            Diag.set(b.programs.diag, "", .none);
        };
    }

    /// `EXISTS (SELECT ... FROM ... WHERE ... GROUP BY ... HAVING ...)`: group the inner relation first and semi/anti-join
    /// on the correlated conditions. When correlated (`on.len > 0`), `GROUP BY` must be non-empty (so an outer row with no
    /// inner rows produces zero groups, avoiding the count bug) and every inner column referenced by `on` must be a bare
    /// `GROUP BY` key (so every row of a group agrees on `on`).
    fn existsGrouped(b: *Binder, table: Table, sub: anytype, negated: bool) anyerror!c.RelationId {
        if (sub.order_by.count > 0) return b.unsupported("ORDER BY");
        if (sub.where != null and try hasWindow(sub.where))
            return b.refusedWindow("a window function in WHERE is not supported", .{});
        if (sub.where != null and try b.anyAggregate(&.{sub.where})) {
            Diag.refuse(b.programs.diag, "aggregates are not allowed in WHERE", .{});
            return error.AggregateInWhere;
        }
        if (sub.having != null and try hasWindow(sub.having))
            return b.refusedWindow("a window function in HAVING is not supported", .{});
        const several = try sets_.read(b.arena, list(sub.group_by), b.programs.diag);
        if (several != null) return b.unsupported("GROUPING SETS in EXISTS");
        const keys = list(sub.group_by);
        for (keys) |key| if (try hasWindow(key))
            return b.refusedWindow("a window function in GROUP BY is not supported", .{});

        var raw_where: Nodes = .empty;
        var raw_right = try b.fromAsked(sub, &raw_where);
        const pair = try std.mem.concat(b.arena, Name, &.{ table.columns, raw_right.columns });
        const all: Lookup = .{ .b = b, .names = pair, .items = &.{}, .inner = table.columns.len };
        var items: std.ArrayList(Item) = .empty;
        var star = false;
        for (list(sub.result_columns)) |column| {
            const expr = selected(column);
            if (expr.kind == lp.LP_EXPR_STAR) star = true;
            try b.idle(table, raw_right, expr, "an expression in the SELECT list of EXISTS");
            try items.append(b.arena, .{ .node = expr, .name = "" });
        }
        // `GROUP BY 2` is the second column of the SELECT list, not the number.
        for (keys) |key| if (try b.pickItem(key, items.items) and star)
            return b.unsupported("GROUP BY a position beside * in EXISTS");

        // Split remaining WHERE conjuncts into inner-only filters (applied BEFORE GROUP BY) and correlated
        // conditions referencing the outer `table` (applied as semi/anti-join `on` AFTER GROUP BY + HAVING).
        var inner_where: Nodes = .empty;
        var on: Nodes = .empty;
        for (raw_where.items) |cond| {
            const CheckOuter = struct {
                all: Lookup,
                width: usize,
                reads_outer: bool = false,

                pub fn enter(c_: *@This(), n: *Node) !Walk {
                    if (n.kind != lp.LP_EXPR_COLUMN_REF) return .children;
                    const found = try c_.all.find(n) orelse return c_.all.unknown(n);
                    if (found < c_.width) c_.reads_outer = true;
                    return .skip;
                }
            };
            var check_outer: CheckOuter = .{ .all = all, .width = table.columns.len };
            const in = inTable(cond);
            const reads: *Node = if (in) |one| one.expr else cond;
            try walk(reads, &check_outer);
            if (check_outer.reads_outer and in != null) return b.unsupported("IN about the outer query in an EXISTS with GROUP BY");
            if (check_outer.reads_outer) {
                try on.append(b.arena, cond);
            } else {
                try inner_where.append(b.arena, cond);
            }
        }
        if (on.items.len > 0 and keys.len == 0) {
            return b.unsupported("HAVING");
        }

        const saved_agg = b.agg_slots;
        b.agg_slots = .{};
        defer b.agg_slots = saved_agg;
        const saved_outer = b.outer_scope;
        b.outer_scope = null;
        defer b.outer_scope = saved_outer;

        if (inner_where.items.len > 0) {
            raw_right.relation = try b.whereList(raw_right, inner_where.items);
        }

        for (keys) |key| try b.resolve(key, raw_right.columns, &.{});
        if (sub.having != null) try b.resolve(sub.having, raw_right.columns, &.{});

        // Deduplicate keys in the exact order `b.group` assigns output slots, remembering bare column keys.
        var key_texts: std.ArrayList([]const u8) = .empty;
        var key_raw_slots: std.ArrayList(?usize) = .empty;
        for (keys) |key| {
            const text = try b.textOf(key);
            const seen = for (key_texts.items) |known| {
                if (std.mem.eql(u8, known, text)) break true;
            } else false;
            if (seen) continue;
            try key_texts.append(b.arena, text);
            try key_raw_slots.append(b.arena, if (key.kind == lp.LP_EXPR_COLUMN_REF) slotOf(key) else null);
        }

        // Verify every inner column referenced in correlated `on` conditions is a bare GROUP BY key.
        if (on.items.len > 0) {
            const CheckOn = struct {
                b: *Binder,
                all: Lookup,
                width: usize,
                key_raw_slots: []const ?usize,

                pub fn enter(c_: *@This(), n: *Node) !Walk {
                    if (n.kind != lp.LP_EXPR_COLUMN_REF) return .children;
                    const found = try c_.all.find(n) orelse return c_.all.unknown(n);
                    if (found >= c_.width) {
                        const raw_slot = found - c_.width;
                        const is_key = for (c_.key_raw_slots) |ks| {
                            if (ks == raw_slot) break true;
                        } else false;
                        if (!is_key) return c_.b.unsupported("a correlated EXISTS with GROUP BY on another column");
                    }
                    return .skip;
                }
            };
            var check_on: CheckOn = .{
                .b = b,
                .all = all,
                .width = table.columns.len,
                .key_raw_slots = key_raw_slots.items,
            };
            for (on.items) |cond| try walk(cond, &check_on);
        }

        const after: []const *Node = if (sub.having) |h| &.{h} else &.{};
        var relation = raw_right.relation;
        if (try b.group(relation, keys, null, after, &.{}, null)) |grouped| {
            relation = grouped.relation;
            b.agg_slots = grouped.agg_slots;
        } else return b.nothingToHave();
        if (sub.having) |having_node| {
            var h_conds: Nodes = .empty;
            try b.conjuncts(having_node, &h_conds);
            for (h_conds.items) |one| relation = try b.filter(relation, one);
        }
        // The conditions of the join count the outer columns first, so these slots mean others there.
        b.agg_slots = .{};

        const out_fields = b.schemaOf(relation);
        const grouped_columns = try b.arena.alloc(Name, out_fields.len);
        for (grouped_columns, 0..) |*col, idx| {
            if (idx < key_raw_slots.items.len) {
                if (key_raw_slots.items[idx]) |raw_slot| {
                    col.* = raw_right.columns[raw_slot];
                    continue;
                }
            }
            col.* = .{ .column = "" };
        }

        return (try b.join(if (negated) .anti else .semi, table, .{ .relation = relation, .columns = grouped_columns }, on.items, null, &.{})).relation;
    }

    /// The tables of a subquery that keeps or drops rows of the query around it. What connects them joins them. The
    /// conditions that are left connect them with those rows, and go into `on`.
    fn fromAsked(b: *Binder, sub: anytype, on: *Nodes) !Table {
        var asks: Nodes = .empty;
        if (sub.where != null) try b.conjuncts(sub.where, &asks);
        const used = try b.arena.alloc(bool, asks.items.len);
        @memset(used, false);
        const right = try b.fromWithWhere(sub.from orelse return b.nothingToRead(), asks.items, used);
        for (asks.items, used) |one, is_used| if (!is_used) try on.append(b.arena, one);
        return right;
    }

    /// The rows of a subquery that stands beside rows with these columns. Nobody sees its own columns, so they may go
    /// without names. If it reads one of the others, that is an error with `reads_outer`, and nothing has changed, `node`
    /// neither.
    fn within(b: *Binder, columns: []const Name, node: *Node) !Table {
        const before = b.extent();
        errdefer b.shrink(before);
        const scope: OuterScope = .{ .names = columns, .parent = b.outer_scope };
        b.outer_scope = &scope;
        defer b.outer_scope = scope.parent;
        const saved_unnamed = b.unnamed_select;
        b.unnamed_select = true;
        defer b.unnamed_select = saved_unnamed;
        return b.query(try tree.clone(b.programs.parse, node));
    }

    /// `x IN (SELECT y ...)` where the subquery reads the row that `x` is of. In a WHERE that is EXISTS with `x = y` as
    /// one more condition. If no `y` equals `x`, IN is false or NULL, and the row is dropped either way. With NOT IN it
    /// would matter which. A `y` that can fail is worked out only for rows that the subquery's WHERE leaves.
    fn amongAsked(b: *Binder, table: Table, node: *Node, none_of: bool) !c.RelationId {
        const asked: *Node = node.u.in.select;
        const y = (if (none_of) null else try b.onlyValue(asked)) orelse {
            const what = if (none_of) "A correlated NOT IN subquery" else "A correlated IN subquery like this";
            Diag.set(b.programs.diag, "", .{ .unsupported = .of(what) });
            return error.SubqueryNotSupported;
        };
        const x: *Node = node.u.in.expr;
        try b.resolve(x, table.columns, &.{});
        const equal: *Node = lp.lp_node_alloc(b.programs.parse, lp.LP_EXPR_BINARY_OP) orelse return error.OutOfMemory;
        equal.u = .{ .binary = .{ .op = lp.LP_OP_EQ, .left = x, .right = y, .escape = null } };
        var on: Nodes = .empty;
        const right = try b.fromAsked(asked.u.select, &on);
        const last = if (try b.canFail(table, right, y)) equal else null;
        if (last == null) try on.append(b.arena, equal);
        return (try b.join(.semi, table, right, on.items, last, &.{})).relation;
    }

    /// Whether `node`, which stands in a subquery over `right`, can fail on a row of that beside one of `left`.
    fn canFail(b: *Binder, left: Table, right: Table, node: *Node) !bool {
        const names = try std.mem.concat(b.arena, Name, &.{ left.columns, right.columns });
        const fields = try std.mem.concat(b.arena, c.Field, &.{ b.schemaOf(left.relation), b.schemaOf(right.relation) });
        const own = try tree.clone(b.programs.parse, node);
        try b.resolveInner(own, names, left.columns.len);
        return b.programs.canFail(try b.programs.valueWithScalars(fields, own, try b.slots(own), try b.scalarFields()));
    }

    /// What a subquery has of each row of its tables that its WHERE leaves. Null if it is more than that, or not one value.
    fn onlyValue(b: *Binder, asked: *Node) !?*Node {
        if (asked.kind != lp.LP_STMT_SELECT or asked.u.select.from == null) return null;
        if (tree.unread(asked.u.select, &.{ "result_columns", "from", "where", "distinct" }) != null) return null;
        const shown = list(asked.u.select.result_columns);
        if (shown.len != 1) return null;
        const one = expression(shown[0]);
        if (one.kind == lp.LP_EXPR_STAR or stars.isColumns(one)) return null;
        return if (try b.anyAggregate(&.{one}) or try hasWindow(one) or try hasSubquery(one)) null else one;
    }

    /// `relation` where `node` holds. Infallible conditions push as far down as their columns allow
    /// (past joins, projections, GROUP BY/DISTINCT keys, window PARTITION BY keys, UNION ALL branches,
    /// unbounded ORDER BY, and intermediate filters; stopping at LEFT JOIN null-padded sides, LIMIT/OFFSET,
    /// floating-point group/partition keys, zero-key aggregates, and shared CTEs). Of an OR about both sides of a
    /// join, what it says of each one is asked there, and all of it above. Conditions that can fail
    /// stay above (see `alsoBelow`), and conditions that land on the same relation merge in written order.
    fn filter(b: *Binder, relation: c.RelationId, node: *Node) !c.RelationId {
        const cond = try b.condition(relation, node);
        if (!b.programs.canFail(cond)) {
            if (try b.pushBelow(relation, node, false, false, 0)) |pushed| {
                return pushed;
            }
        }
        const for_join = b.programs.canFail(cond) and try b.alsoBelow(relation, node, 0) == .asked;
        const made = try b.attachFilter(relation, node, cond, false);
        if (for_join) {
            b.filters.getPtr(made).?.for_join = true;
            b.relations.items[made.index()].does.rows.for_join = true;
        }
        return made;
    }

    /// Above a join a condition that can fail is asked only about rows that have a partner. But if a key fails on a row
    /// that the condition would have dropped, that row shouldn't have been compared with any. So the form of the joins
    /// for keys that fail asks it before as well (`Join.OnPairs.before`).
    fn alsoBelow(b: *Binder, relation: c.RelationId, node: *Node, depth: u32) !enum { no_join, no_one_side, asked } {
        if (depth >= max_push_depth or relation.index() < b.filter_floor) return .no_join;
        if (b.shared.contains(relation)) return .no_join;
        const r = b.relations.items[relation.index()];
        switch (r.does) {
            .rows => |rows| {
                if (rows.project != null) return .no_join;
                return b.alsoBelow(r.inputs[0], node, depth + 1);
            },
            .join => |here| {
                const width = b.schemaOf(r.inputs[0]).len;
                const side: usize = switch (try b.sideOf(node, width)) {
                    .left => 0,
                    .right => if (here.rightMayLoseRows()) 1 else return .no_one_side,
                    .both => return .no_one_side,
                };
                const own = if (side == 0) node else try b.shifted(node, width);
                const below = try b.alsoBelow(r.inputs[side], own, depth + 1);
                if (below != .no_join) return below;
                var other = here.on_pairs orelse blk: {
                    const keys = try b.arena.alloc(usize, here.left_keys.len);
                    for (keys, 0..) |*key, i| key.* = i;
                    const fails = if (here.residual) |residual| b.programs.canFail(residual) else false;
                    break :blk c.Join.OnPairs{
                        .keys = keys,
                        .residual = here.residual,
                        .parts = if (fails) .{ .rest = here.residual } else .{ .sure = here.residual },
                    };
                };
                const asked = try b.programs.passingFailed(try b.condition(r.inputs[side], own));
                other.before[side] = try std.mem.concat(b.arena, c.ProgramId, &.{ other.before[side], &.{asked} });
                b.relations.items[relation.index()].does.join.on_pairs = other;
                return .asked;
            },
            else => return .no_join,
        }
    }

    /// `outside`: the condition is of a query around the one that `relation` belongs to. If that one's WHERE can fail, the
    /// condition doesn't join it but comes after it: the conditions of one WHERE have no order, and one of them can keep
    /// a row from the others.
    fn attachFilter(b: *Binder, relation: c.RelationId, node: *Node, cond_opt: ?c.ProgramId, outside: bool) !c.RelationId {
        const r = b.relations.items[relation.index()];
        const there = if (relation.index() >= b.filter_floor and !b.shared.contains(relation)) b.filters.get(relation) else null;
        const earlier = if (there) |some| (if (outside and (some.can_fail or !some.agg_slots.isEmpty())) null else some) else null;
        const input = if (earlier == null) relation else r.inputs[0];
        const all = try tree.both(b.programs.parse, if (earlier) |some| some.all else null, node);
        const cond = cond_opt orelse try b.condition(input, node);
        const can_fail = (if (earlier) |some| some.can_fail else false) or b.programs.canFail(cond);
        const for_join = if (earlier) |some| some.for_join else false;
        const made = try b.add(&.{input}, r.schema, .{ .rows = .{ .filter = cond, .for_join = for_join } });
        try b.filters.put(b.arena, made, .{
            .all = all,
            .for_join = for_join,
            .bound = earlier == null,
            .can_fail = can_fail,
            .agg_slots = if (outside) .{} else b.agg_slots,
        });
        return made;
    }

    /// Bind the conditions that have come together, now that no more will come. Binding them all again with each new one
    /// would take the square of their number, in time and in memory. `scalars` are the subqueries that belong to `root`.
    fn bindFilters(b: *Binder, root: c.RelationId, scalars: []const c.Bound.Scalar) !void {
        if (b.filters.count() == 0) return;
        for (try reached(b.arena, b.relations.items, root, scalars), 0..) |is_wanted, i| {
            if (!is_wanted) continue;
            const found = b.filters.getPtr(.of(i)) orelse continue;
            if (found.bound) continue;
            const relation = &b.relations.items[i];
            const saved_agg = b.agg_slots;
            b.agg_slots = found.agg_slots;
            defer b.agg_slots = saved_agg;
            relation.does.rows.filter = try b.condition(relation.inputs[0], found.all);
            found.bound = true;
        }
    }

    /// Clone `node`, remapping every non-scalar column slot through `progs` when every referenced slot is a plain
    /// `.column` pass-through that means the same in `here`, what `progs` make (and, when `forbid_float` is set, not a
    /// floating-point key where `0.0` and `-0.0` collapse).
    fn remapThroughPrograms(b: *Binder, node: *Node, read: []const usize, here: c.Schema, progs: []const c.ProgramId, forbid_float: bool) !?*Node {
        for (read) |slot| {
            if (slot >= progs.len) return null;
            const prog = b.programs.of(progs[slot]);
            if (prog.does != .column or prog.field.half != here[slot].half) return null;
            if (forbid_float and prog.field.meaning == .float) return null;
        }
        const copy = try tree.clone(b.programs.parse, node);
        const Remap = struct {
            b: *Binder,
            progs: []const c.ProgramId,
            pub fn enter(s: *@This(), n: *Node) !Walk {
                const slot = slotOf(n) orelse return .children;
                if (slot >= scalar_slot) return .skip;
                return s.b.becomes(n, s.b.programs.of(s.progs[slot]).does.column);
            }
        };
        var remap: Remap = .{ .b = b, .progs = progs };
        try walk(copy, &remap);
        return copy;
    }

    const max_push_depth: u32 = 64;

    fn pushBelow(b: *Binder, relation: c.RelationId, node: *Node, crossed_fallible: bool, below_scope: bool, depth: u32) anyerror!?c.RelationId {
        if (depth >= max_push_depth or relation.index() < b.filter_floor or b.shared.contains(relation)) return null;
        const r = b.relations.items[relation.index()];
        switch (r.does) {
            .join => |j| {
                if (crossed_fallible and below_scope) return null;
                const width = b.schemaOf(r.inputs[0]).len;
                const inputs = try b.arena.dupe(c.RelationId, r.inputs);
                const side = try b.sideOf(node, width);
                if (side == .left) {
                    inputs[0] = try b.pushBelow(inputs[0], node, crossed_fallible, below_scope, depth + 1) orelse try b.attachFilter(inputs[0], node, null, below_scope);
                    return try b.add(inputs, r.schema, r.does);
                }
                if (side == .right and j.rightMayLoseRows()) {
                    const shifted_node = try b.shifted(node, width);
                    inputs[1] = try b.pushBelow(inputs[1], shifted_node, crossed_fallible, below_scope, depth + 1) orelse try b.attachFilter(inputs[1], shifted_node, null, below_scope);
                    return try b.add(inputs, r.schema, r.does);
                }
                // What an OR says of both sides stays here, and what it says of one is asked there too, as any condition
                // about one side is. If a key of this join can fail, all of it stays above.
                if (crossed_fallible or j.unique or side != .both or b.programs.joinCanFail(j)) return null;
                var any = false;
                for (inputs, [_]Side{ .left, .right }) |*input, one| {
                    if (one == .right and !j.rightMayLoseRows()) continue;
                    const part = try b.partOf(node, inputs, one) orelse continue;
                    const own = if (one == .left) part else try b.shifted(part, width);
                    input.* = try b.pushBelow(input.*, own, false, below_scope, depth + 1) orelse try b.attachFilter(input.*, own, null, below_scope);
                    any = true;
                }
                if (!any) return null;
                return try b.attachFilter(try b.add(inputs, r.schema, r.does), node, null, below_scope);
            },
            .rows => |rp| {
                if (rp.project) |project| {
                    if (crossed_fallible) return null;
                    const read = try b.slots(node);
                    const remapped = try b.remapThroughPrograms(node, read, r.schema, project, false) orelse return null;
                    const below = if (try b.pushBelow(r.inputs[0], remapped, false, true, depth + 1)) |pushed|
                        pushed
                    else blk: {
                        const child = b.relations.items[r.inputs[0].index()];
                        const any_expr = for (project) |pid| {
                            if (b.programs.of(pid).does != .column) break true;
                        } else false;
                        const attach = child.does == .source or
                            (child.does == .rows and child.does.rows.project == null) or
                            any_expr;
                        if (!attach) return null;
                        break :blk try b.attachFilter(r.inputs[0], remapped, null, true);
                    };
                    const made = try b.add(&.{below}, r.schema, r.does);
                    if (b.filters.get(relation)) |earlier| try b.filters.put(b.arena, made, earlier);
                    return made;
                }
                if (rp.filter == null) return null;
                const fallible = if (b.filters.get(relation)) |f| f.can_fail else b.programs.canFail(rp.filter.?);
                if (fallible and below_scope) return null;
                const below = try b.pushBelow(r.inputs[0], node, crossed_fallible or fallible, below_scope, depth + 1) orelse return null;
                const made = try b.add(&.{below}, r.schema, r.does);
                if (b.filters.get(relation)) |earlier| try b.filters.put(b.arena, made, earlier);
                return made;
            },
            .group => |g| {
                // Zero-key aggregates (e.g. `SELECT count(*) HAVING false`) always emit 1 row on empty input,
                // so never push predicates below a keyless group.
                if (crossed_fallible or g.keys.len == 0) return null;
                const read = try b.slots(node);
                if (read.len == 0) return null;
                const remapped = try b.remapThroughPrograms(node, read, r.schema, g.keys, true) orelse return null;
                const saved_agg = b.agg_slots;
                b.agg_slots = .{};
                defer b.agg_slots = saved_agg;
                const below = try b.pushBelow(r.inputs[0], remapped, false, true, depth + 1) orelse try b.attachFilter(r.inputs[0], remapped, null, true);
                return try b.add(&.{below}, r.schema, r.does);
            },
            .window => |w| {
                if (crossed_fallible or w.partition.len == 0) return null;
                const read = try b.slots(node);
                if (read.len == 0) return null;
                const in_width = b.schemaOf(r.inputs[0]).len;
                for (read) |slot| {
                    if (slot >= in_width) return null;
                    if (r.schema[slot].meaning == .float) return null;
                    const in_part = for (w.partition) |pid| {
                        const prog = b.programs.of(pid);
                        if (prog.does == .column and prog.does.column == slot) break true;
                    } else false;
                    if (!in_part) return null;
                }
                const below = try b.pushBelow(r.inputs[0], node, false, true, depth + 1) orelse try b.attachFilter(r.inputs[0], node, null, true);
                return try b.add(&.{below}, r.schema, r.does);
            },
            .union_all => {
                if (crossed_fallible) return null;
                // Walk left-deep UNION ALL chains iteratively so long chains use O(1) stack.
                const Link = struct { right: c.RelationId, schema: c.Schema };
                var links: std.ArrayList(Link) = .empty;
                var cur = relation;
                while (cur.index() >= b.filter_floor and !b.shared.contains(cur)) {
                    const cr = b.relations.items[cur.index()];
                    if (cr.does != .union_all or cr.inputs.len != 2) break;
                    try links.append(b.arena, .{ .right = cr.inputs[1], .schema = cr.schema });
                    cur = cr.inputs[0];
                }
                if (links.items.len == 0) return null;
                // A FLOAT16 that another side widens to DOUBLE would still round a number on its own side.
                for (try b.slots(node)) |slot| {
                    const half = r.schema[slot].half;
                    if (b.schemaOf(cur)[slot].half != half) return null;
                    for (links.items) |link| if (b.schemaOf(link.right)[slot].half != half) return null;
                }
                const leaf_copy = try tree.clone(b.programs.parse, node);
                var rebuilt = try b.pushBelow(cur, leaf_copy, false, true, depth + 1) orelse try b.attachFilter(cur, leaf_copy, null, true);
                var i = links.items.len;
                while (i > 0) {
                    i -= 1;
                    const link = links.items[i];
                    const right_copy = try tree.clone(b.programs.parse, node);
                    const right_rel = try b.pushBelow(link.right, right_copy, false, true, depth + 1) orelse try b.attachFilter(link.right, right_copy, null, true);
                    rebuilt = try b.add(&.{ rebuilt, right_rel }, link.schema, .union_all);
                }
                return rebuilt;
            },
            .sort => |s| {
                if (crossed_fallible or s.limit != null or s.offset != 0) return null;
                const below = try b.pushBelow(r.inputs[0], node, false, true, depth + 1) orelse try b.attachFilter(r.inputs[0], node, null, true);
                return try b.add(&.{below}, r.schema, r.does);
            },
            else => return null,
        }
    }

    // ---- groups and windows ----

    /// The grouped relation, or null when the query has neither keys nor aggregates. In `after`, every key and every
    /// aggregate call becomes the slot that holds it. A column that is left over has no one value in a group.
    /// `several`: the sets of `keys` that rows are grouped by, one after the other, if it isn't once by all of them.
    fn group(
        b: *Binder,
        input: c.RelationId,
        keys: []const *Node,
        several: ?[]const sets_.Set,
        after: []const *Node,
        items: []Item,
        fallbacks: ?*const AliasFallbacks,
    ) !?Grouped {
        const fields = b.schemaOf(input);
        var out: std.ArrayList(c.Field) = .empty;
        var key_ids: std.ArrayList(c.ProgramId) = .empty;
        var texts: std.ArrayList([]const u8) = .empty;
        const places = try b.arena.alloc(usize, keys.len);
        for (keys, places) |key, *place| {
            const text = try b.textOf(key);
            place.* = for (texts.items, 0..) |known, i| {
                if (std.mem.eql(u8, known, text)) break i;
            } else texts.items.len;
            if (place.* < texts.items.len) continue;
            const id = try b.asKey(try b.value(input, key), "GROUP BY");
            const field = b.programs.of(id).field;
            try texts.append(b.arena, text);
            try key_ids.append(b.arena, id);
            try out.append(b.arena, field);
        }
        const as_written = try b.arena.alloc([]const u8, after.len);
        for (as_written, after) |*text, node| text.* = try tree.readable(b.arena, b.programs.parse, node, fields, try b.scalarFields());
        const marks: []const []const usize = if (several == null) &.{} else try b.marksOf(texts.items, after);
        for (marks) |_| try out.append(b.arena, .{ .name = "GROUPING", .meaning = c.Meaning.int64, .nullable = false });
        var calls: std.ArrayList(c.Call) = .empty;
        var call_texts: std.ArrayList([]const u8) = .empty;
        const Replace = struct {
            b: *Binder,
            input: c.RelationId,
            fields: c.Schema,
            texts: []const []const u8,
            /// The first slot of a call. Before it are the keys, and what GROUPING says.
            before: usize,
            out: *std.ArrayList(c.Field),
            calls: *std.ArrayList(c.Call),
            call_texts: *std.ArrayList([]const u8),
            /// What is walked through, as it was written.
            within: []const u8 = "",
            items: []const Item,
            fallbacks: ?*const AliasFallbacks,
            /// The one argument of all calls so far, as long as each of them has it and makes the same of a value that
            /// comes more than once.
            once: union(enum) { nothing_yet, arg: []const u8, no } = .nothing_yet,
            arg_cache: std.StringHashMapUnmanaged(c.ProgramId) = .empty,
            filter_cache: std.StringHashMapUnmanaged(c.ProgramId) = .empty,

            fn bindArg(r: *@This(), expr: *Node) !c.ProgramId {
                const key = try r.b.textOf(expr);
                if (r.arg_cache.get(key)) |cached| return cached;
                const id = try r.b.value(r.input, expr);
                try r.arg_cache.put(r.b.arena, key, id);
                return id;
            }

            fn bindFilter(r: *@This(), f_node: *Node) !c.ProgramId {
                const key = try r.b.textOf(f_node);
                if (r.filter_cache.get(key)) |cached| return cached;
                const id = try r.b.condition(r.input, f_node);
                try r.filter_cache.put(r.b.arena, key, id);
                return id;
            }

            fn ungrouped(r: *@This(), node: *Node) anyerror {
                const name = try tree.readable(r.b.arena, r.b.programs.parse, node, r.fields, try r.b.scalarFields());
                const sentence = "column '{s}' must be in the GROUP BY list or aggregated (in {s})";
                Diag.refuse(r.b.programs.diag, sentence, .{ name, r.within });
                return error.ColumnMustBeGrouped;
            }

            pub fn enter(r: *@This(), node: *Node) !Walk {
                if (node.kind < lp.LP_EXPR_LITERAL_INT or node.kind > lp.LP_EXPR_VECTOR) return .children; // OVER and its parts
                const text = try r.b.textOf(node);
                for (r.texts, 0..) |key, slot| if (std.mem.eql(u8, key, text)) return r.b.becomes(node, grouped_slot + slot);
                const call = try r.b.aggregate(node) orelse {
                    if (slotOf(node)) |slot| if (slot >= grouped_slot) return .skip;
                    if (node.kind == lp.LP_EXPR_COLUMN_REF) {
                        if (r.fallbacks) |fb_map| if (fb_map.get(node)) |fb| {
                            for (Spelling.in_order) |spelling| if (try r.b.pickNamed(node, fb.name, r.items, .given, spelling, fb.wants))
                                return .skip;
                        };
                        return r.ungrouped(node);
                    }
                    return .children;
                };
                for (r.call_texts.items, 0..) |known, i| if (std.mem.eql(u8, known, text))
                    return r.b.becomes(node, grouped_slot + r.before + i);
                if (call.arg) |expr| {
                    if (try r.b.anyAggregate(&.{expr})) return r.b.unsupported("an aggregate of an aggregate");
                }
                if (call.arg2) |expr| {
                    if (try r.b.anyAggregate(&.{expr})) return r.b.unsupported("an aggregate of an aggregate");
                }
                if (call.filter) |f_node| {
                    if (try r.b.anyAggregate(&.{f_node})) return r.b.unsupported("an aggregate of an aggregate");
                }
                const called = try tree.readable(r.b.arena, r.b.programs.parse, node, r.fields, try r.b.scalarFields());
                const added = try r.b.callOfWith(r.input, call, called, r);
                try r.onlyOnce(call);
                try r.out.append(r.b.arena, added.field);
                try r.calls.append(r.b.arena, added.call);
                try r.call_texts.append(r.b.arena, text);
                return r.b.becomes(node, grouped_slot + r.before + r.calls.items.len - 1);
            }

            fn onlyOnce(r: *@This(), call: Aggregate) !void {
                const no_matter = switch (call.kind) {
                    .count, .sum, .avg => call.distinct,
                    .min, .max => true,
                    else => false,
                };
                const arg = if (no_matter and call.filter == null) call.arg orelse null else null;
                const text = try r.b.textOf(arg orelse {
                    r.once = .no;
                    return;
                });
                switch (r.once) {
                    .nothing_yet => r.once = .{ .arg = text },
                    .arg => |known| if (!std.mem.eql(u8, known, text)) {
                        r.once = .no;
                    },
                    .no => {},
                }
            }
        };
        if (keys.len == 0 and several == null and !try b.anyAggregate(after)) return null;
        var replace: Replace = .{
            .b = b,
            .input = input,
            .fields = fields,
            .texts = texts.items,
            .before = texts.items.len + marks.len,
            .out = &out,
            .calls = &calls,
            .call_texts = &call_texts,
            .items = items,
            .fallbacks = fallbacks,
        };
        for (after, as_written) |node, text| {
            replace.within = text;
            try walk(node, &replace);
        }
        for (after) |node| try b.renumber(node, grouped_slot);
        // Derive bare `avg_state` hidden `(sum, count)` slots from the exact same `.avg` call (`arg`, `filter`, `distinct`).
        // Slots sit past `replace.before` (keys plus any ROLLUP `GROUPING(...)` marks).
        const agg_end = out.items.len;
        for (items) |*item| if (item.avg_state_bare) {
            const mean_slot = slotOf(item.node).?;
            const mc = calls.items[mean_slot - replace.before];
            std.debug.assert(mc.kind == .avg);
            const arg_m = b.programs.of(mc.arg.?).field.meaning;
            const dec_scale: ?i8 = if (arg_m == .decimal) arg_m.decimal.scale else null;
            // Outside the root SELECT, DECIMAL sums expose exact DECIMAL(38, s) so outer `sum(s__sum)` can re-aggregate.
            const sum_kind: @FieldType(c.Call, "kind") = if (!b.is_root and dec_scale != null) .sum else .avg_state_sum;
            const sum_meaning: c.Meaning = if (dec_scale) |s|
                if (!b.is_root) .{ .decimal = .{ .precision = 38, .scale = s } } else .{ .binary = .{ .fixed_len = 24 } }
            else
                c.Meaning.float64;
            const sum_ci = for (calls.items, 0..) |existing, ci| {
                if (existing.kind == sum_kind and existing.arg == mc.arg and existing.filter == mc.filter and existing.distinct == mc.distinct) break ci;
            } else added: {
                const ci = calls.items.len;
                try out.append(b.arena, .{
                    .name = "__sum",
                    .meaning = sum_meaning,
                    .nullable = true,
                    .computed_float = b.aggComputedFloat(sum_kind, mc.distinct, mc.arg, null),
                });
                try calls.append(b.arena, .{
                    .kind = sum_kind,
                    .arg = mc.arg,
                    .filter = mc.filter,
                    .distinct = mc.distinct,
                });
                break :added ci;
            };
            const cnt_ci = for (calls.items, 0..) |existing, ci| {
                if (existing.kind == .avg_state_count and existing.arg == mc.arg and existing.filter == mc.filter and existing.distinct == mc.distinct) break ci;
            } else added: {
                const ci = calls.items.len;
                try out.append(b.arena, .{
                    .name = "__count",
                    .meaning = c.Meaning.int64,
                    .nullable = false,
                    .computed_float = b.aggComputedFloat(.avg_state_count, mc.distinct, mc.arg, null),
                });
                try calls.append(b.arena, .{
                    .kind = .avg_state_count,
                    .arg = mc.arg,
                    .filter = mc.filter,
                    .distinct = mc.distinct,
                });
                break :added ci;
            };
            item.avg_state = .{
                .sum_slot = replace.before + sum_ci,
                .count_slot = replace.before + cnt_ci,
                .decimal_scale = dec_scale,
            };
        };
        const grouping: c.Grouping = .{ .keys = key_ids.items, .calls = calls.items };
        const agg_slots: AggRange = .{ .start = replace.before, .end = agg_end };
        const wanted = several orelse {
            const grouped = if (replace.once == .arg)
                (try b.overValues(input, out.items, grouping)) orelse try b.add(&.{input}, out.items, .{ .group = grouping })
            else
                try b.add(&.{input}, out.items, .{ .group = grouping });
            return .{ .relation = grouped, .agg_slots = agg_slots };
        };
        const sets = try b.arena.alloc(sets_.Set, wanted.len);
        for (sets, wanted) |*set, written| {
            set.* = 0;
            for (places, 0..) |place, i| if (written & sets_.bitOf(i) != 0) {
                set.* |= sets_.bitOf(place);
            };
        }
        const grouped = try b.groupSets(input, sets, grouping, marks, out.items);
        return .{ .relation = grouped, .agg_slots = agg_slots };
    }

    /// What GROUPING is asked for: each time the keys, by number.
    fn marksOf(b: *Binder, keys: []const []const u8, after: []const *Node) ![]const []const usize {
        const Find = struct {
            b: *Binder,
            keys: []const []const u8,
            marks: std.ArrayList([]const usize) = .empty,

            pub fn enter(f: *@This(), node: *Node) !Walk {
                if (!sets_.isGrouping(node)) return if (try f.b.aggregate(node) == null) .children else .skip;
                const args = list((try f.b.parts(node.u.function, &.{ "name", "args" })).args);
                const own = try f.b.arena.alloc(usize, args.len);
                for (own, args) |*key, arg| {
                    const text = try f.b.textOf(arg);
                    key.* = for (f.keys, 0..) |known, i| {
                        if (std.mem.eql(u8, known, text)) break i;
                    } else return f.refused();
                }
                if (args.len == 0 or args.len > 63) return f.refused();
                const n = for (f.marks.items, 0..) |known, i| {
                    if (std.mem.eql(usize, known, own)) break i;
                } else f.marks.items.len;
                if (n == f.marks.items.len) try f.marks.append(f.b.arena, own);
                return f.b.becomes(node, grouped_slot + f.keys.len + n);
            }

            fn refused(f: *@This()) error{GroupingSetsGrouping} {
                Diag.refuse(f.b.programs.diag, "GROUPING takes keys, written as they are in the GROUP BY", .{});
                return error.GroupingSetsGrouping;
            }
        };
        var find: Find = .{ .b = b, .keys = keys };
        for (after) |node| try walk(node, &find);
        return find.marks.items;
    }

    /// Rows grouped by one set of the keys after the other. `all` has every key and every call, `fields` a column for
    /// each key, then for each of `marks`, then for each call. A key that a set lacks is NULL.
    ///
    /// A set whose keys are all in another one is made of the groups of that one, so `input` is read only once for ROLLUP
    /// and CUBE. Of those that have them the one with the fewest keys has the fewest groups.
    fn groupSets(
        b: *Binder,
        input: c.RelationId,
        sets: []const sets_.Set,
        all: c.Grouping,
        marks: []const []const usize,
        fields: []c.Field,
    ) !c.RelationId {
        const before = all.keys.len + marks.len;
        for (fields[0..all.keys.len]) |*field| field.nullable = true;
        const Made = struct { set: sets_.Set, relation: c.RelationId };
        var made: std.ArrayList(Made) = .empty;
        const by_size = try b.arena.dupe(sets_.Set, sets);
        std.mem.sort(sets_.Set, by_size, {}, sets_.hasMoreKeys);
        const below_all = for (by_size) |set| {
            if (set & ~by_size[0] != 0) break try b.toReadAgain(input);
        } else input;
        for (by_size) |set| {
            var finer: ?Made = null;
            for (made.items) |one| {
                if (one.set & set == set and (finer == null or @popCount(one.set) < @popCount(finer.?.set))) finer = one;
            }
            if (finer) |of| if (of.set == set) continue;
            var schema: std.ArrayList(c.Field) = .empty;
            var ids: std.ArrayList(c.ProgramId) = .empty;
            var there: std.ArrayList(usize) = .empty;
            for (all.keys, fields[0..all.keys.len], 0..) |id, field, key| if (set & sets_.bitOf(key) != 0) {
                try schema.append(b.arena, field);
                try ids.append(b.arena, id);
                if (finer) |of| try there.append(b.arena, sets_.slotIn(of.set, key));
            };
            try schema.appendSlice(b.arena, fields[before..]);
            const relation = if (finer) |of| regrouped: {
                const calls = try b.arena.alloc(usize, all.calls.len);
                for (calls, @popCount(of.set)..) |*slot, at| slot.* = at;
                break :regrouped try b.add(&.{of.relation}, schema.items, .{ .regroup = .{ .keys = there.items, .calls = calls } });
            } else grouped: {
                const below = if (made.items.len == 0) below_all else try b.again(below_all);
                break :grouped try b.add(&.{below}, schema.items, .{ .group = .{ .keys = ids.items, .calls = all.calls } });
            };
            try made.append(b.arena, .{ .set = set, .relation = relation });
        }

        var together: ?c.RelationId = null;
        for (sets) |set| {
            const relation = for (made.items) |one| {
                if (one.set == set) break one.relation;
            } else unreachable;
            const has = b.schemaOf(relation);
            const project = try b.arena.alloc(c.ProgramId, fields.len);
            for (project[0..all.keys.len], fields[0..all.keys.len], 0..) |*program, field, key| {
                program.* = if (set & sets_.bitOf(key) != 0)
                    try b.programs.column(has, sets_.slotIn(set, key))
                else
                    try b.programs.constant(field.meaning, null);
            }
            for (project[all.keys.len..before], fields[all.keys.len..before], marks) |*program, field, keys| {
                var lacks: i64 = 0;
                for (keys) |key| lacks = lacks << 1 | @intFromBool(set & sets_.bitOf(key) == 0);
                program.* = try b.programs.constant(field.meaning, lacks);
            }
            for (project[before..], @popCount(set)..) |*program, slot| program.* = try b.programs.column(has, slot);
            const arm = try b.add(&.{relation}, fields, .{ .rows = .{ .project = project } });
            together = if (together) |others| try b.add(&.{ others, arm }, fields, .union_all) else arm;
        }
        return together.?;
    }

    /// `relation` for several to read, all of whom have to see the same rows. If a source of it could be another one by
    /// the time it's read again, its rows are read once and kept.
    fn toReadAgain(b: *Binder, relation: c.RelationId) !c.RelationId {
        if (b.staysTheSame(relation)) return relation;
        // The planner keeps what several read, but never a source as such.
        const kept = switch (b.relations.items[relation.index()].does) {
            .source => try b.add(&.{relation}, b.schemaOf(relation), .{ .rows = .{} }),
            else => relation,
        };
        try b.shared.put(b.arena, kept, {});
        return kept;
    }

    fn staysTheSame(b: *const Binder, relation: c.RelationId) bool {
        const one = b.relations.items[relation.index()];
        return switch (one.does) {
            .source => |of| b.sources.items[of.id.index()].canReplayPinned(),
            .rows, .join, .union_all => for (one.inputs) |input| {
                if (!b.staysTheSame(input)) break false;
            } else true,
            .group, .regroup, .window, .sort => true, // worked out only once
        };
    }

    /// The same rows, to be read once more and not kept. What is worked out as a whole is there only once, and so is
    /// what `toReadAgain` keeps. A WITH table is neither.
    fn again(b: *Binder, relation: c.RelationId) !c.RelationId {
        if (relation.index() < b.filter_floor or !b.staysTheSame(relation)) return relation;
        const one = b.relations.items[relation.index()];
        switch (one.does) {
            .source, .rows, .join, .union_all => {},
            .group, .regroup, .window, .sort => return relation,
        }
        const inputs = try b.arena.dupe(c.RelationId, one.inputs);
        for (inputs) |*input| input.* = try b.again(input.*);
        const made = try b.add(inputs, one.schema, one.does);
        if (b.filters.get(relation)) |waiting| try b.filters.put(b.arena, made, waiting);
        return made;
    }

    const BoundCall = struct { call: c.Call, field: c.Field };

    /// DISTINCT asks for each value of a group once, and the different values of all groups are groups themselves: those
    /// by the keys and the value. So where all calls are over the same values, only these need to be told apart, and
    /// the calls go over what is left of the rows. Null if no call has a DISTINCT.
    fn overValues(b: *Binder, input: c.RelationId, out: c.Schema, grouping: c.Grouping) !?c.RelationId {
        const n = grouping.keys.len;
        const arg = grouping.calls[0].arg.?;
        const value_ = b.programs.of(arg).field;
        for (grouping.calls) |call| {
            if (call.distinct) break;
        } else return null;
        // Such a value has no type yet that all calls agree on.
        if (value_.meaning == .null_only) return null;
        // As a key, both zeros are the same one, but the smallest and the largest value say which it was.
        if (value_.lane() == .double) for (grouping.calls) |call| if (call.kind == .min or call.kind == .max) return null;
        const fields = try b.arena.alloc(c.Field, n + 1);
        @memcpy(fields[0..n], out[0..n]);
        fields[n] = value_;
        const all = try std.mem.concat(b.arena, c.ProgramId, &.{ grouping.keys, &.{arg} });
        const values = try b.add(&.{input}, fields, .{ .group = .{ .keys = all, .calls = &.{} } });
        const keys = try b.arena.alloc(c.ProgramId, n);
        for (keys, 0..) |*key, slot| key.* = try b.programs.column(fields, slot);
        const each = try b.programs.column(fields, n);
        const calls = try b.arena.dupe(c.Call, grouping.calls);
        for (calls) |*call| {
            call.arg = each;
            call.distinct = false;
        }
        return try b.add(&.{values}, out, .{ .group = .{ .keys = keys, .calls = calls } });
    }

    /// An aggregate over rows of `input`, and what its answer is. The same for groups and for windows.
    fn callOf(b: *Binder, input: c.RelationId, of: Aggregate, called: []const u8) !BoundCall {
        return b.callOfWith(input, of, called, null);
    }

    fn callOfWith(b: *Binder, input: c.RelationId, of: Aggregate, called: []const u8, cache: anytype) !BoundCall {
        const has_cache = @TypeOf(cache) != @TypeOf(null);
        var arg: ?c.ProgramId = if (of.arg) |expr| (if (has_cache) try cache.bindArg(expr) else try b.value(input, expr)) else null;
        const arg2: ?c.ProgramId = if (of.arg2) |expr| (if (has_cache) try cache.bindArg(expr) else try b.value(input, expr)) else null;
        const only: ?c.ProgramId = if (of.filter) |node| (if (has_cache) try cache.bindFilter(node) else try b.condition(input, node)) else null;
        const diag = b.programs.diag;
        const rules = b.programs.rules;
        const arg_meaning: c.Meaning = if (arg) |id| b.programs.of(id).field.meaning else c.Meaning.int64;
        // A sum of nothing but NULLs still has a type; BOOLEAN sums/averages as 1/0.
        if (arg_meaning == .null_only and (of.kind == .sum or of.kind == .avg or of.kind == .quantile_cont)) arg = try b.programs.coerce(arg.?, c.Meaning.int64);
        if (arg_meaning == .boolean and (of.kind == .sum or of.kind == .avg)) arg = try b.programs.coerce(arg.?, c.Meaning.int64);
        if (arg_meaning == .null_only and of.kind == .string_agg) arg = try b.programs.coerce(arg.?, .text);
        const meaning: c.Meaning = switch (of.kind) {
            .count => meaning: {
                if (of.distinct and arg_meaning.isOpaque()) {
                    setIntervalMismatch(diag, "count_distinct", arg_meaning);
                    return error.TypeMismatch;
                }
                break :meaning c.Meaning.int64;
            },
            .sum => if (arg_meaning == .null_only) c.Meaning.int128 else try sumMeaning(arg_meaning, rules, diag),
            .avg => if (arg_meaning == .null_only) c.Meaning.float64 else try avgMeaning(arg_meaning, rules, diag),
            .avg_state_sum, .avg_state_count => unreachable,
            .var_samp, .var_pop, .stddev_samp, .stddev_pop => blk: {
                try checkAggTypes(diag, @tagName(of.kind), .variance, b.programs.of(arg.?), null);
                arg = try b.programs.coerce(arg.?, c.Meaning.float64);
                break :blk c.Meaning.float64;
            },
            .min, .max => meaning: {
                if (of.boolean_only and arg_meaning != .boolean) {
                    setBoolAggMismatch(diag, if (of.kind == .min) "bool_and" else "bool_or", arg_meaning);
                    return error.TypeMismatch;
                }
                if (arg_meaning.isOpaque()) {
                    setIntervalMismatch(diag, @tagName(of.kind), arg_meaning);
                    return error.TypeMismatch;
                }
                break :meaning arg_meaning;
            },
            .arg_min, .arg_max => blk: {
                const arg_prog = b.programs.of(arg.?);
                const val_prog = b.programs.of(arg2.?);
                try checkAggTypes(diag, @tagName(of.kind), .arg_minmax, arg_prog, val_prog);
                break :blk arg_prog.field.meaning;
            },
            .approx_count_distinct => blk: {
                const arg_prog = b.programs.of(arg.?);
                try checkAggTypes(diag, "approx_count_distinct", .approx_count_distinct, arg_prog, null);
                break :blk c.Meaning.int64;
            },
            .quantile_cont => blk: {
                try checkAggTypes(diag, "quantile_cont", .quantile, b.programs.of(arg.?), null);
                break :blk c.Meaning.float64;
            },
            .string_agg => blk: {
                const arg_prog = b.programs.of(arg.?);
                try checkAggTypes(diag, "string_agg", .string_agg, arg_prog, null);
                break :blk if (arg_prog.field.meaning == .binary)
                    .{ .binary = .{ .fixed_len = null, .always_base64 = arg_prog.field.meaning.binary.always_base64 } }
                else
                    .text;
            },
        };
        return .{
            .call = .{ .kind = of.kind, .arg = arg, .arg2 = arg2, .filter = only, .distinct = of.distinct, .param = of.param, .sep = of.sep },
            // A number of rows or values is there even if there are none.
            .field = .{
                .name = called,
                .meaning = meaning,
                .nullable = of.kind != .count and of.kind != .approx_count_distinct,
                .half = switch (of.kind) {
                    .min, .max, .arg_min, .arg_max => b.programs.of(arg.?).field.half,
                    else => false,
                },
                .computed_float = b.aggComputedFloat(of.kind, of.distinct, arg, arg2),
            },
        };
    }

    /// Whether an aggregate carries the computed-FLOAT mark of its value arguments. Every aggregate does by default
    /// (including `DISTINCT`, variance, stddev, `sum`, `avg`, `arg_min`/`arg_max`, `avg_state`'s `__sum`, and window
    /// totals); only non-`DISTINCT` presence counts (`count`, `avg_state_count`) do not.
    fn aggComputedFloat(
        b: *const Binder,
        kind: @FieldType(c.Call, "kind"),
        is_distinct: bool,
        arg: ?c.ProgramId,
        arg2: ?c.ProgramId,
    ) c.Field.ComputedFloat {
        if (!is_distinct and (kind == .count or kind == .avg_state_count)) return .none;
        const first: c.Field.ComputedFloat = if (arg) |id| b.programs.of(id).field.computed_float else .none;
        const second: c.Field.ComputedFloat = if (arg2) |id| b.programs.of(id).field.computed_float else .none;
        return first.combine(second);
    }

    /// Deduplicate output rows by grouping on all selected items with zero calls. ORDER BY expressions may only
    /// reference selected expressions (or literals/constants nested inside expressions).
    fn distinct(b: *Binder, input: c.RelationId, items: []const Item, order: []const *Node) !c.RelationId {
        var key_ids: std.ArrayList(c.ProgramId) = .empty;
        var texts: std.ArrayList([]const u8) = .empty;
        var out: std.ArrayList(c.Field) = .empty;
        const item_slots = try b.arena.alloc(usize, items.len);
        for (items, item_slots) |item, *slot| {
            const text = try b.textOf(item.node);
            const existing = for (texts.items, 0..) |known, i| {
                if (std.mem.eql(u8, known, text)) break i;
            } else null;
            if (existing) |i| {
                slot.* = i;
                continue;
            }
            const id = try b.asKey(try b.value(input, item.node), "DISTINCT on");
            const field = b.programs.of(id).field;
            slot.* = key_ids.items.len;
            try key_ids.append(b.arena, id);
            try texts.append(b.arena, text);
            try out.append(b.arena, field);
        }

        const DistinctReplace = struct {
            b: *Binder,
            root: *Node,
            texts: []const []const u8,
            as_written: []const u8,

            pub fn enter(r: *@This(), node: *Node) !Walk {
                if (node.kind < lp.LP_EXPR_LITERAL_INT or node.kind > lp.LP_EXPR_VECTOR) return .children;
                const is_root = node == r.root;
                const is_literal = switch (node.kind) {
                    lp.LP_EXPR_LITERAL_INT,
                    lp.LP_EXPR_LITERAL_FLOAT,
                    lp.LP_EXPR_LITERAL_STRING,
                    lp.LP_EXPR_LITERAL_NULL,
                    lp.LP_EXPR_LITERAL_BOOL,
                    lp.LP_EXPR_FLAG_TOKEN,
                    => true,
                    else => false,
                };
                if (is_root or !is_literal) {
                    const text = try r.b.textOf(node);
                    for (r.texts, 0..) |key, slot| {
                        if (std.mem.eql(u8, key, text)) return r.b.becomes(node, grouped_slot + slot);
                    }
                }
                if (slotOf(node)) |slot| if (slot >= scalar_slot) return .skip;
                if (node.kind != lp.LP_EXPR_COLUMN_REF) return .children;
                const sentence = "ORDER BY {s} must be in the SELECT DISTINCT list";
                Diag.refuse(r.b.programs.diag, sentence, .{r.as_written});
                return error.ColumnMustBeGrouped;
            }
        };
        for (order) |term| {
            var replace: DistinctReplace = .{
                .b = b,
                .root = term.u.order_term.expr,
                .texts = texts.items,
                .as_written = try tree.readable(b.arena, b.programs.parse, term.u.order_term.expr, b.schemaOf(input), try b.scalarFields()),
            };
            try walk(term.u.order_term.expr, &replace);
            try b.renumber(term.u.order_term.expr, grouped_slot);
        }
        for (items, item_slots) |item, slot| _ = try b.becomes(item.node, slot);
        return b.add(&.{input}, out.items, .{ .group = .{ .keys = key_ids.items, .calls = &.{} } });
    }

    fn hasColumnRef(root: *Node) !bool {
        const Find = struct {
            found: bool = false,
            pub fn enter(f: *@This(), n: *Node) !Walk {
                if (n.kind == lp.LP_EXPR_COLUMN_REF) {
                    if (slotOf(n)) |slot| if (slot >= scalar_slot) return .skip;
                    f.found = true;
                    return .stop;
                }
                return .children;
            }
        };
        var find: Find = .{};
        try walk(root, &find);
        return find.found;
    }

    fn hasWindow(root: *Node) !bool {
        const Find = struct {
            found: bool = false,
            pub fn enter(f: *@This(), n: *Node) !Walk {
                if (tree.isQuery(n)) return .skip;
                if (n.kind != lp.LP_EXPR_FUNCTION or n.u.function.over == null) return .children;
                f.found = true;
                return .stop;
            }
        };
        var find: Find = .{};
        try walk(root, &find);
        return find.found;
    }

    fn anyAggregate(b: *Binder, nodes: []const *Node) !bool {
        const Find = struct {
            b: *Binder,
            found: bool = false,
            pub fn enter(f: *@This(), node: *Node) !Walk {
                if (tree.isQuery(node)) return .skip;
                if (try f.b.aggregate(node) != null) f.found = true;
                return if (f.found) .stop else .children;
            }
        };
        var find: Find = .{ .b = b };
        for (nodes) |node| try walk(node, &find);
        return find.found;
    }

    const WindowFound = struct { nodes: Nodes = .empty, text: []const u8, over: windows_.Over };

    /// Each window call in `after` becomes a column behind the ones that are there, and calls that say the same become
    /// the same one. Calls over the same partition and order are one step.
    fn windows(b: *Binder, input: c.RelationId, after: []const *Node) !c.RelationId {
        const Find = struct {
            b: *Binder,
            found: std.ArrayList(WindowFound) = .empty,
            pub fn enter(f: *@This(), node: *Node) !Walk {
                if (node.kind != lp.LP_EXPR_FUNCTION or node.u.function.over == null) return .children;
                const arena = f.b.arena;
                const text = try f.b.textOf(node);
                const same_call = for (f.found.items) |*one| {
                    if (std.mem.eql(u8, one.text, text)) break one;
                } else new: {
                    try f.found.append(arena, .{ .text = text, .over = try f.b.over(node) });
                    break :new &f.found.items[f.found.items.len - 1];
                };
                try same_call.nodes.append(arena, node);
                return .skip;
            }
        };
        var find: Find = .{ .b = b };
        for (after) |node| try walk(node, &find);
        var relation = input;
        // The longest order first, so that what doesn't depend on an order can join its step.
        while (find.found.items.len > 0) {
            var lead = find.found.items[0].over;
            for (find.found.items[1..]) |f| if (f.over.order.len > lead.order.len) {
                lead = f.over;
            };
            const partition = try b.listText(lead.partition);
            const ordered = try b.listText(lead.order);
            const partition_ids = try b.arena.alloc(c.ProgramId, lead.partition.len);
            for (lead.partition, partition_ids) |expr, *id|
                id.* = try b.asKey(try b.value(relation, expr), "PARTITION BY");
            const keys = try b.arena.alloc(c.SortKey, lead.order.len);
            for (lead.order, keys) |term, *key| key.* = .{
                .expr = try b.asKey(try b.value(relation, term.u.order_term.expr), "ORDER BY"),
                .direction = if (term.u.order_term.direction == lp.LP_SORT_DESC) .desc else .asc,
                .nulls = if (term.u.order_term.nulls == lp.LP_SORT_ASC) .first else .last,
            };
            var call_fields: std.ArrayList(c.Field) = .empty;
            var calls: std.ArrayList(c.WindowCall) = .empty;
            var batch: std.ArrayList(WindowFound) = .empty;
            var i: usize = 0;
            while (i < find.found.items.len) {
                const f = find.found.items[i];
                const same_order = std.mem.eql(u8, ordered, try b.listText(f.over.order));
                if ((!same_order and !f.over.anyOrder()) or !std.mem.eql(u8, partition, try b.listText(f.over.partition))) {
                    i += 1;
                    continue;
                }
                // A whole-partition aggregate can use the lead's order, but its own keys must still bind.
                if (!same_order) for (f.over.order) |term| {
                    _ = try b.asKey(try b.value(relation, term.u.order_term.expr), "ORDER BY");
                };
                var frame = f.over.frame;
                if (f.over.distances[0]) |some| frame.start = try b.frameEnd(relation, keys[0], some, lead.order[0]);
                if (f.over.distances[1]) |some| frame.end = try b.frameEnd(relation, keys[0], some, lead.order[0]);
                const what = try b.windowCall(relation, f.nodes.items[0], f.over, &call_fields);
                try calls.append(b.arena, .{ .what = what, .frame = frame });
                try batch.append(b.arena, f);
                _ = find.found.orderedRemove(i);
            }
            relation = try b.hoistWindow(relation, lead, partition_ids, keys, calls.items, batch.items, after);
            const width = b.schemaOf(relation).len;
            const fields = try std.mem.concat(b.arena, c.Field, &.{ b.schemaOf(relation), call_fields.items });
            // All for now. What nobody reads is left out once the whole query is known.
            const kept = try b.arena.alloc(usize, width);
            for (kept, 0..) |*slot, s| slot.* = s;
            for (batch.items, 0..) |f, ci| for (f.nodes.items) |node| {
                _ = try b.becomes(node, width + ci);
            };
            relation = try b.add(&.{relation}, fields, .{ .window = .{
                .partition = partition_ids,
                .order = keys,
                .calls = calls.items,
                .kept = kept,
            } });
        }
        return relation;
    }

    /// Compute window expressions reused in `after` once before the window so unused inputs drop from `window.kept`.
    fn hoistWindow(
        b: *Binder,
        rel: c.RelationId,
        lead: windows_.Over,
        part: []c.ProgramId,
        keys: []c.SortKey,
        calls: []c.WindowCall,
        batch: []const WindowFound,
        after: []const *Node,
    ) !c.RelationId {
        var uses_order = false;
        for (calls) |call| {
            if (call.frame.start == .to or call.frame.end == .to) return rel;
            uses_order = uses_order or call.what != .total or call.frame.start != .edge or call.frame.end != .edge;
        }
        const a = b.arena;
        const Input = struct { expr: *Node, id: *c.ProgramId };
        const Seen = struct { text: []const u8, prog: c.ProgramId };
        const Ref = struct { id: *c.ProgramId, idx: usize };
        // Follow Sends.plan order (partition, call args, then order if ordered) so row-error priority is unchanged.
        var inputs: std.ArrayList(Input) = .empty;
        for (lead.partition, part) |e, *id| try inputs.append(a, .{ .expr = e, .id = id });
        for (batch, calls) |f, *call| {
            const p: ?*c.ProgramId = switch (call.what) {
                .away => |*x| &x.arg,
                .nth => |*x| &x.arg,
                .total => |*x| if (x.arg != null) &x.arg.? else null,
                else => null,
            };
            if (p) |id| try inputs.append(a, .{ .expr = list(f.nodes.items[0].u.function.args)[0], .id = id });
        }
        if (uses_order) for (lead.order, keys) |t, *k| {
            try inputs.append(a, .{ .expr = t.u.order_term.expr, .id = &k.expr });
        };
        var seen: std.ArrayList(Seen) = .empty;
        var refs: std.ArrayList(Ref) = .empty;
        for (inputs.items) |in| {
            const p = b.programs.of(in.id.*);
            if (!b.programs.canFail(in.id.*)) continue;
            const wide = for (p.read_meanings) |m| {
                if (m.lane() == .bytes) break true;
            } else false;
            if (p.does != .value or !wide or p.field.lane() == .bytes or
                p.does.value.fromAgg() or p.does.value.involvesFloat() or p.does.value.computesFloat(false))
                return rel;
            const text = try b.textOf(in.expr);
            const idx = for (seen.items, 0..) |h, j| {
                if (std.mem.eql(u8, h.text, text)) break j;
            } else blk: {
                try seen.append(a, .{ .text = text, .prog = in.id.* });
                break :blk seen.items.len - 1;
            };
            try refs.append(a, .{ .id = in.id, .idx = idx });
        }
        if (seen.items.len == 0) return rel;
        const in_schema = b.schemaOf(rel);
        const base = in_schema.len;
        const Match = struct {
            b: *Binder,
            seen: []const Seen,
            batch: []const WindowFound,
            base: usize,
            found: bool = false,
            pub fn enter(m: *@This(), node: *Node) !Walk {
                if (slotOf(node) != null) return .skip;
                if (node.kind == lp.LP_EXPR_FUNCTION and node.u.function.over != null) for (m.batch) |f| {
                    if (std.mem.indexOfScalar(*Node, f.nodes.items, node) != null) return .skip;
                };
                if (node.kind < lp.LP_EXPR_LITERAL_INT or node.kind > lp.LP_EXPR_VECTOR) return .children;
                const text = try m.b.textOf(node);
                for (m.seen, 0..) |h, j| if (std.mem.eql(u8, text, h.text)) {
                    m.found = true;
                    return m.b.becomes(node, m.base + j);
                };
                return .children;
            }
        };
        var rw: Match = .{ .b = b, .seen = seen.items, .batch = batch, .base = base };
        for (after) |n| try walk(n, &rw);
        if (!rw.found) return rel;
        const proj = try a.alloc(c.ProgramId, base + seen.items.len);
        const fields = try a.alloc(c.Field, base + seen.items.len);
        @memcpy(fields[0..base], in_schema);
        for (0..base) |i| proj[i] = try b.programs.column(in_schema, i);
        for (seen.items, proj[base..], fields[base..]) |h, *dp, *df| {
            dp.* = h.prog;
            df.* = b.programs.of(h.prog).field;
        }
        for (refs.items) |r| r.id.* = try b.programs.column(fields, base + r.idx);
        return b.add(&.{rel}, fields, .{ .rows = .{ .project = proj } });
    }

    /// What a window call says beside its arguments.
    fn over(b: *Binder, node: *Node) !windows_.Over {
        return windows_.read(node, b.programs.diag);
    }

    fn refusedWindow(b: *Binder, comptime sentence: []const u8, args: anytype) windows_.Refused {
        return windows_.refuse(b.programs.diag, sentence, args);
    }

    fn windowCall(
        b: *Binder,
        relation: c.RelationId,
        node: *Node,
        of: windows_.Over,
        fields: *std.ArrayList(c.Field),
    ) !@FieldType(c.WindowCall, "what") {
        const args = list(node.u.function.args);
        const name = std.mem.span(node.u.function.name);
        const whole_number = c.Meaning.int64;
        const what: @FieldType(c.WindowCall, "what"), const field: c.Field = switch (of.function) {
            .total => |kind| total: {
                const arg: ?*Node = if (args.len == 0 or args[0].kind == lp.LP_EXPR_STAR) null else args[0];
                if (arg) |expr| {
                    const arg_id = try b.value(relation, expr);
                    if ((kind == .sum or kind == .avg) and b.programs.of(arg_id).field.meaning == .boolean) {
                        return error.WindowArgumentType;
                    }
                }
                const called = if (arg) |expr|
                    try std.fmt.allocPrint(b.arena, "{t}({s}) over", .{ kind, try tree.readable(b.arena, b.programs.parse, expr, b.schemaOf(relation), try b.scalarFields()) })
                else
                    try std.fmt.allocPrint(b.arena, "{t}(*) over", .{kind});
                const added = b.callOf(relation, .{ .kind = kind, .arg = arg }, called) catch |err| return switch (err) {
                    // The argument is fine, as the line above has seen. So it is of a type that this can't be done with.
                    error.TypeMismatch, error.UnsupportedAggType => error.WindowArgumentType,
                    else => err,
                };
                break :total .{ .{ .total = added.call }, added.field };
            },
            .row_number => .{ .row_number, .{ .name = "row_number", .meaning = whole_number } },
            .rank => .{ .rank, .{ .name = "rank", .meaning = whole_number } },
            .dense_rank => .{ .dense_rank, .{ .name = "dense_rank", .meaning = whole_number } },
            .percent_rank => .{ .percent_rank, .{ .name = "percent_rank", .meaning = c.Meaning.float64 } },
            .cume_dist => .{ .cume_dist, .{ .name = "cume_dist", .meaning = c.Meaning.float64 } },
            .ntile => |n| .{ .{ .ntile = n }, .{ .name = "ntile", .meaning = whole_number } },
            .away, .nth => value: {
                const arg = try b.value(relation, args[0]);
                const its = b.programs.of(arg).field;
                const meaning = its.meaning;
                if (meaning.isOpaque()) {
                    setIntervalMismatch(b.programs.diag, name, meaning);
                    return error.TypeMismatch;
                }
                break :value .{ switch (of.function) {
                    .away => |by| .{ .away = .{
                        .arg = arg,
                        .by = by,
                        .other = if (args.len > 2) try b.otherwise(
                            relation,
                            args[2],
                            meaning,
                            its.half,
                            if (std.ascii.eqlIgnoreCase(name, "lead")) "lead" else "lag",
                        ) else null,
                    } },
                    .nth => |place| .{ .nth = .{ .arg = arg, .n = place.n, .from_end = place.from_end } },
                    else => unreachable,
                }, .{ .name = try std.ascii.allocLowerString(b.arena, name), .meaning = meaning, .nullable = true, .half = its.half, .computed_float = its.computed_float } };
            },
        };
        try fields.append(b.arena, field);
        return what;
    }

    /// A distance from the key of the order is a sum like any other, so it is of the type that a sum has, and one that
    /// doesn't fit that is an error. The two are compared as what both can be.
    fn frameEnd(b: *Binder, relation: c.RelationId, order: c.SortKey, distance: windows_.Distance, term: *Node) !c.WindowFrame.End {
        const own = b.programs.of(order.expr).field.meaning;
        const by_time = distance.by.kind == lp.LP_EXPR_INTERVAL;
        if (by_time and own != .date and own != .timestamp) return error.WindowRangeKey;
        var key: *Node = term.u.order_term.expr;
        // Expressions don't add to one of these yet, and every one of them is a DECIMAL.
        if (own.eql(.uint64)) key = try b.castOf(key, "DECIMAL(20,0)");
        const sum = try b.arena.create(Node);
        sum.* = std.mem.zeroes(Node);
        sum.kind = lp.LP_EXPR_BINARY_OP;
        // What comes before in the order is less, or more if it goes down.
        const less = distance.before == (order.direction == .asc);
        sum.u = .{ .binary = .{ .op = if (less) lp.LP_OP_SUB else lp.LP_OP_ADD, .left = key, .right = distance.by, .escape = null } };
        const bound = b.value(relation, sum) catch |err| return switch (err) {
            error.TypeMismatch => error.WindowRangeKey,
            error.IntervalNotSupported => if (by_time) error.WindowRangeKey else err,
            else => err,
        };
        const moved = b.programs.of(bound).field.meaning;
        if (by_time) {
            const does = b.programs.of(bound).does;
            const by = (if (does == .value) does.value.interval() else null) orelse return error.WindowRangeKey;
            if (by.months < 0 or by.days < 0 or by.micros < 0) {
                Diag.refuse(b.programs.diag, "a RANGE frame's INTERVAL offset cannot be negative", .{});
                return error.BadInterval;
            }
            // A day less an hour is a time, so the day is one too.
            const at = if (own.eql(moved)) order.expr else try b.value(relation, try b.castOf(key, "TIMESTAMP"));
            if (!b.programs.of(at).field.meaning.eql(moved)) return error.WindowRangeKey;
            // Of two times in the last days of a month, the later one can be the earlier one a month before. And minus
            // infinity stays where it is, but the one value that is less doesn't: with something added it is more.
            // Something less, it is no time at all, and as a DATE it never is one, which is an error.
            return .{ .to = .{ .key = at, .bound = bound, .rises = own == .date or by.months == 0 and less } };
        }
        if (own == .date and moved == .int) {
            const sum_program = &b.programs.list.items[bound.index()];
            sum_program.does.value.call.bound.dateBound();
            sum_program.field.meaning = .date;
            return .{ .to = .{ .key = order.expr, .bound = bound } };
        }
        const back = own.eql(.uint64) and moved == .decimal and moved.decimal.scale == 0;
        const as: c.Meaning = if (back)
            own
        else if (commonMeaning(own, moved)) |common|
            common
        else if (moved == .decimal and (own == .decimal or own == .int))
            // More digits than there are. Those before the point stay, and the sum is rounded.
            .{ .decimal = .{ .precision = 38, .scale = @intCast(38 - @max(Digits.of(own).whole, Digits.of(moved).whole)) } }
        else
            return error.WindowRangeKey;
        return .{ .to = .{ .key = try b.programs.coerce(order.expr, as), .bound = try b.programs.coerce(bound, as) } };
    }

    fn castOf(b: *Binder, node: *Node, type_name: []const u8) !*Node {
        const cast = try b.arena.create(Node);
        cast.* = std.mem.zeroes(Node);
        cast.kind = lp.LP_EXPR_CAST;
        cast.u = .{ .cast = .{ .expr = node, .type_name = try b.arena.dupeSentinel(u8, type_name, 0), .is_try = 0 } };
        return cast;
    }

    /// What `lag` and `lead` answer where there is no such row: a value of the argument's type, written in the query.
    fn otherwise(
        b: *Binder,
        relation: c.RelationId,
        node: *Node,
        to: c.Meaning,
        half: bool,
        fn_name: []const u8,
    ) !?c.ProgramId {
        if (node.kind == lp.LP_EXPR_LITERAL_NULL) return null;
        const number = if (node.kind == lp.LP_EXPR_UNARY_OP and node.u.unary.op == lp.LP_UOP_MINUS) node.u.unary.operand else node;
        switch (number.*.kind) {
            lp.LP_EXPR_LITERAL_INT, lp.LP_EXPR_LITERAL_FLOAT => {},
            lp.LP_EXPR_LITERAL_STRING => if (number != node) return error.WindowDefaultType,
            else => {
                const typed_or_bool_lit = node.kind == lp.LP_EXPR_LITERAL_BOOL or
                    (node.kind == lp.LP_EXPR_CAST and if (node.u.cast.expr) |inner| switch (inner.*.kind) {
                        lp.LP_EXPR_LITERAL_STRING,
                        lp.LP_EXPR_LITERAL_INT,
                        lp.LP_EXPR_LITERAL_FLOAT,
                        lp.LP_EXPR_LITERAL_BOOL,
                        lp.LP_EXPR_LITERAL_NULL,
                        => true,
                        else => false,
                    } else false);
                if (typed_or_bool_lit) return switch (to) {
                    .date, .boolean, .int96 => b.refusedWindow(
                        "the default of {s} cannot be a DATE, TIMESTAMP or BOOLEAN; " ++
                            "write CASE WHEN {s}(1, n) OVER (...) IS NULL THEN x ELSE {s}(col, n) OVER (...) END",
                        .{ fn_name, fn_name, fn_name },
                    ),
                    .timestamp => |cl| if (!cl.utc and cl.unit != .nanos)
                        b.refusedWindow(
                            "the default of {s} cannot be a DATE, TIMESTAMP or BOOLEAN; " ++
                                "write CASE WHEN {s}(1, n) OVER (...) IS NULL THEN x ELSE {s}(col, n) OVER (...) END",
                            .{ fn_name, fn_name, fn_name },
                        )
                    else
                        b.refusedWindow("the default of lag / lead can only be NULL for a column of this type", .{}),
                    .int => b.refusedWindow(
                        "the default of lag / lead takes only NULL or a plain integer literal without a CAST, " ++
                            "such as 0",
                        .{},
                    ),
                    .float => b.refusedWindow(
                        "the default of lag / lead takes only NULL or a plain number literal without a CAST, " ++
                            "such as 0.0",
                        .{},
                    ),
                    .decimal => b.refusedWindow(
                        "the default of lag / lead takes only NULL or a plain number literal without a CAST",
                        .{},
                    ),
                    .text => b.refusedWindow(
                        "the default of lag / lead takes only NULL or a plain string literal without a CAST, " ++
                            "such as 'none'",
                        .{},
                    ),
                    else => b.refusedWindow(
                        "the default of lag / lead can only be NULL for a column of this type",
                        .{},
                    ),
                };
                return b.refusedWindow("the default of lag / lead must be a literal", .{});
            },
        }
        const id = try b.value(relation, node);
        const written = b.programs.of(id).field.meaning;
        if (to == .timestamp or to == .int96) return error.WindowTimestampDefault;
        const fits = switch (to) {
            .int => |i| number.*.kind == lp.LP_EXPR_LITERAL_INT and windows_.fits(number, number != node, i.bits, i.signed),
            .float => written == .int or written == .float or written == .decimal,
            .decimal => if (commonMeaning(written, to)) |common| std.meta.eql(common, to) else false,
            .text => written == .text,
            else => false,
        };
        if (!fits) return error.WindowDefaultType;
        if (to == .float and (to.float == .f32 or half)) {
            const mag = std.fmt.parseFloat(f32, std.mem.span(number.*.u.literal.value)) catch return error.BadNumber;
            if (!std.math.isFinite(mag)) return error.WindowDefaultType;
            const rounded: f32 = if (number != node and (mag != 0 or written == .float)) -mag else mag;
            return try b.programs.literal(to, .{ .double_const = @as(f64, rounded) }, try b.textOf(node));
        }
        return if (std.meta.eql(written, to)) id else try b.programs.coerce(id, to);
    }

    // ---- names ----

    const Item = struct {
        node: *Node,
        name: []const u8,
        /// What a column beside a `*` is called in its table.
        column: ?[]const u8 = null,
        /// Its name was chosen so that no other item has it.
        chosen: bool = false,
        /// The query gives it its name, with AS.
        given: bool = false,
        /// It has no name, and needs one.
        unnamed: bool = false,
        /// If it is a column just as it is: what that hands on beside its name.
        from: ?Name = null,
        /// Raw `[...]` alias text, checked after binding to refuse list indexing such as `emb[1]`.
        bracket_alias: ?[]const u8 = null,
        /// Bare `avg_state(x)` in a SELECT list (never wrapped in an expression or window).
        avg_state_bare: bool = false,
        avg_state: ?struct { sum_slot: usize, count_slot: usize, decimal_scale: ?i8 = null } = null,

        fn isThere(item: Item) bool {
            return if (item.from) |one| one.there else false;
        }
    };

    /// The groups that a SELECT hands on. Each gets a number of its own there, as it may take one twice.
    const Groups = struct {
        b: *Binder,
        input: Table,
        all: std.ArrayList(Group) = .empty,

        const Group = struct { first: Name, top: []const u8, number: usize, last: usize };

        /// Column `slot` as it is. `top`: another name for its group.
        fn item(g: *Groups, slot: usize, top: ?[]const u8, by_name: bool) !Item {
            const name = g.input.columns[slot];
            if (name.path.len == 0) return g.take(slot, null, by_name);
            // Its columns come in order, so one that comes again belongs to the next.
            const own = for (g.all.items) |*one| {
                if (one.first.isIn(name, 1) and one.last < slot) break one;
            } else own: {
                g.b.groups += 1;
                const one = try g.all.addOne(g.b.arena);
                one.* = .{ .first = name, .top = top orelse name.path[0], .number = g.b.groups, .last = slot };
                break :own one;
            };
            own.last = slot;
            return g.take(slot, own.*, by_name);
        }

        fn take(g: *Groups, slot: usize, own: ?Group, by_name: bool) !Item {
            const node = lp.lp_node_alloc(g.b.programs.parse, lp.LP_EXPR_COLUMN_REF) orelse return error.OutOfMemory;
            _ = try g.b.becomes(node, slot);
            var name = g.input.columns[slot];
            if (own) |one| {
                if (!std.mem.eql(u8, one.top, name.path[0])) {
                    name.was = name.path[0];
                    name.path = try g.b.under(one.top, name.path);
                    name.column = try std.mem.join(g.b.arena, ".", name.path);
                    name.nameless = null;
                }
                name.group = one.number;
            }
            name.table = "";
            name.origin = 0;
            name.optional = false;
            name.using_hidden = false;
            name.whole = by_name;
            return .{ .node = node, .name = name.column, .column = name.column, .from = name };
        }

        /// After all columns come the slots that say where their groups are there.
        fn finish(g: *Groups, items: *std.ArrayList(Item)) !void {
            const columns = items.items.len;
            for (g.all.items) |own| for (g.input.columns, 0..) |name, slot| {
                if (!name.there or !own.first.isIn(name, 1)) continue;
                const there = try g.take(slot, own, false);
                for (items.items[0..columns]) |column| if (column.from) |one| {
                    if (one.isIn(there.from.?, name.path.len)) break;
                } else continue;
                try items.append(g.b.arena, there);
            };
        }
    };

    /// The SELECT list with `*` written out. An item's name is settled here, before anything in it is replaced. Beside
    /// a `*` nobody can say what a column is to be called, so there it takes a free name. Any other name given twice is
    /// refused, in a subquery too.
    fn selectList(b: *Binder, input: Table, columns: lp.LpNodeList, column_set: ?[]const []const u8, select_: called_.Select) ![]Item {
        if (column_set) |wanted| return b.selectColumnSet(input, wanted);
        var items: std.ArrayList(Item) = .empty;
        var default_names: std.ArrayList(?[]const u8) = .empty;
        var groups: Groups = .{ .b = b, .input = input };
        const known: Lookup = .{ .b = b, .names = input.columns, .items = &.{} };
        const wanted = try stars.written(b.arena, b.programs.parse, list(columns), input.columns, b.programs.diag);
        const starred = for (wanted) |column| {
            if (expression(column).kind == lp.LP_EXPR_STAR) break true;
        } else false;
        const calls = try b.arena.alloc(called_.Select.Item, wanted.len);
        for (wanted, calls) |column, *call| call.* = .{
            .node = expression(column),
            .alias = if (column.kind != lp.LP_RESULT_COLUMN) null else if (column.u.result_column.alias) |given| try b.unquoted(given) else null,
        };
        const names = try called_.names(select_, calls);
        for (wanted, calls, 0..) |column, call, at| {
            const wrapped = column.kind == lp.LP_RESULT_COLUMN;
            if (wrapped) _ = try b.parts(column.u.result_column, &.{ "expr", "alias" });
            const node = expression(column);
            if (node.kind == lp.LP_EXPR_STAR) {
                _ = try b.parts(node.u.star, &.{ "table", "exclude", "changes" });
                const star: stars.Star = try .of(b.arena, node, input.columns, b.programs.diag);
                // The columns of one table keep their names, also two that only letter case tells apart.
                const own: ?usize = if (select_.joined) null else items.items.len;
                for (input.columns, 0..) |name, slot| {
                    if (!star.has(name, slot)) continue;
                    var one = try groups.item(slot, null, false);
                    one.name = try b.freeName(items.items, own, name.column);
                    one.chosen = true;
                    try items.append(b.arena, one);
                    try default_names.append(b.arena, null);
                }
                continue;
            }
            if (node.kind == lp.LP_EXPR_COLUMN_REF) if (try known.groupOf(node)) |first| {
                const top = call.alias orelse first.path[0];
                for (input.columns, 0..) |name, slot| if (!name.there and name.isIn(first, 1)) {
                    try items.append(b.arena, try groups.item(slot, top, true));
                    try default_names.append(b.arena, null);
                };
                continue;
            };
            var item: Item = .{ .node = node, .name = undefined };
            var dflt: ?[]const u8 = null;
            if (isBareAvgState(node)) {
                item.avg_state_bare = true;
            } else if (try hasAvgState(node)) {
                Diag.refuse(b.programs.diag, "avg_state gives a sum and a count and can't stand in an expression; use avg", .{});
                return error.TypeMismatch;
            }
            if (call.alias) |given| {
                item.name = given;
                item.given = true;
                if (wrapped) if (column.u.result_column.alias) |raw| if (raw[0] == '[') {
                    item.bracket_alias = std.mem.span(raw);
                };
            } else if (try hasSubquery(node)) {
                if (!b.unnamed_select) return error.SelectAliasRequired;
                item.name = try tree.text(b.programs.parse, node);
            } else if (node.kind == lp.LP_EXPR_COLUMN_REF) {
                const slot = try known.find(node);
                if (slot) |found| if (input.columns[found].nameless) |path| return b.hasNoName(path);
                item.name = if (slot) |found| input.columns[found].column else std.mem.span(node.u.column_ref.column);
                if (starred) {
                    item.column = item.name;
                    item.name = try b.freeName(items.items, null, item.name);
                    item.chosen = true;
                }
            } else if (names.texts != null and !try hasWindow(node)) {
                item.name = names.texts.?[at];
                if (names.short and isAggregate(node)) {
                    dflt = item.name;
                    item.name = std.mem.span(node.u.function.name);
                }
            } else {
                item.name = (if (select_.joined) sql_names.ofJoin(b.arena, node) else sql_names.of(b.arena, node)) catch |err| switch (err) {
                    error.Unnameable => unnamed: {
                        if (names.texts) |texts| break :unnamed texts[at];
                        item.unnamed = !b.unnamed_select;
                        break :unnamed try tree.text(b.programs.parse, node);
                    },
                    else => return err,
                };
            }
            try items.append(b.arena, item);
            try default_names.append(b.arena, dflt);
        }
        if (items.items.len == 0) {
            Diag.refuse(b.programs.diag, "no column is left in the SELECT list", .{});
            return error.ColumnsNoMatch;
        }
        const fall_back = try b.arena.alloc(bool, items.items.len);
        for (items.items, default_names.items, fall_back, 0..) |item, dflt, *r, i| {
            r.* = false;
            if (dflt == null) continue;
            for (items.items, 0..) |other, j| {
                if (i != j and std.ascii.eqlIgnoreCase(item.name, other.name)) {
                    r.* = true;
                    break;
                }
            }
        }
        for (items.items, default_names.items, fall_back) |*item, dflt, r| {
            if (r) item.name = dflt.?;
        }
        for (items.items, 0..) |item, i| for (items.items[0..i]) |other| {
            if ((item.chosen and other.chosen) or item.unnamed or other.unnamed) continue;
            if (std.ascii.eqlIgnoreCase(item.name, other.name)) {
                Diag.setColumn(b.programs.diag, item.name);
                return error.DuplicateOutputColumn;
            }
            // Root JSON/NDJSON keeps `avg_state` nested, so flat-format collisions are checked in `output/flat_names.zig`.
            // Outside the root SELECT, `avg_state` expands immediately into `__sum` and `__count` columns.
            if (!b.is_root and item.avg_state_bare != other.avg_state_bare) {
                if (other.avg_state_bare) {
                    if (matchesExpanded(other.name, item.name)) {
                        Diag.setColumn(b.programs.diag, item.name);
                        return error.DuplicateOutputColumn;
                    }
                } else {
                    var buf: [256]u8 = undefined;
                    if (eqlSuffixedIgnoreCase(other.name, item.name, "__sum")) {
                        Diag.setColumn(b.programs.diag, std.fmt.bufPrint(&buf, "{s}__sum", .{item.name}) catch other.name);
                        return error.DuplicateOutputColumn;
                    }
                    if (eqlSuffixedIgnoreCase(other.name, item.name, "__count")) {
                        Diag.setColumn(b.programs.diag, std.fmt.bufPrint(&buf, "{s}__count", .{item.name}) catch other.name);
                        return error.DuplicateOutputColumn;
                    }
                }
            }
        };
        try groups.finish(&items);
        return items.items;
    }

    /// The columns that `--columns` names, each once: of CSV files in the order they are named in, of others in the
    /// order of the file.
    fn selectColumnSet(b: *Binder, input: Table, wanted: []const []const u8) ![]Item {
        if (wanted.len == 0) return error.EmptyColumnList;
        const kept = try b.arena.alloc(bool, input.columns.len);
        @memset(kept, false);
        var order: std.ArrayList(usize) = .empty;
        for (wanted) |raw| {
            const trimmed = std.mem.trim(u8, raw, " \t\r\n");
            const bare = try tree.unquoteIdent(b.arena, trimmed);
            const one = try tree.columnRef(b.programs.parse, b.arena, bare);
            const known: Lookup = .{ .b = b, .names = input.columns, .items = &.{} };
            const slot = for (Spelling.in_order) |spelling| {
                // The name of a column or of a whole group comes first, quotes in it included.
                if (try b.topLevel(input.columns, trimmed, spelling, kept, &order)) break null;
                if (bare.len != trimmed.len and try b.topLevel(input.columns, bare, spelling, kept, &order)) break null;
                if (try known.spelled(spelling).slotOfName(one)) |found| break found;
            } else try known.fieldOf(one) orelse {
                Diag.setColumn(b.programs.diag, trimmed);
                return error.UnknownColumn;
            };
            if (slot) |found| if (!kept[found]) {
                kept[found] = true;
                try order.append(b.arena, found);
            };
        }
        const ordered = if (b.catalog.ordered_columns) |f|
            b.sources.items.len > 0 and f(b.catalog.ctx, b.sources.items[0])
        else
            false;
        if (!ordered) std.mem.sort(usize, order.items, {}, std.sort.asc(usize));
        var items: std.ArrayList(Item) = .empty;
        var groups: Groups = .{ .b = b, .input = input };
        for (order.items) |slot| try items.append(b.arena, try groups.item(slot, null, false));
        try groups.finish(&items);
        return items.items;
    }

    /// Keep the column that is called `name`, or all those in the group that is.
    fn topLevel(
        b: *Binder,
        columns: []const Name,
        name: []const u8,
        spelling: Spelling,
        kept: []bool,
        order: *std.ArrayList(usize),
    ) !bool {
        var found: ?Name = null;
        for (columns, 0..) |column, slot| if (!column.there) {
            const top = column.top();
            if (!spelling.same(top, name)) continue;
            if (found) |one| if (column.path.len == 0 or one.path.len == 0 or !std.mem.eql(u8, one.path[0], top)) {
                Diag.setColumn(b.programs.diag, name);
                return error.AmbiguousColumn;
            };
            found = column;
            if (!kept[slot]) {
                kept[slot] = true;
                try order.append(b.arena, slot);
            }
        };
        return found != null;
    }

    fn expression(column: *Node) *Node {
        return if (column.kind == lp.LP_RESULT_COLUMN) column.u.result_column.expr else column;
    }

    fn eqlSuffixedIgnoreCase(name: []const u8, prefix: []const u8, suffix: []const u8) bool {
        return name.len == prefix.len + suffix.len and
            std.ascii.eqlIgnoreCase(name[0..prefix.len], prefix) and
            std.ascii.eqlIgnoreCase(name[prefix.len..], suffix);
    }

    fn isBareAvgState(node: *const Node) bool {
        return node.kind == lp.LP_EXPR_FUNCTION and node.u.function.over == null and
            std.ascii.eqlIgnoreCase(std.mem.span(node.u.function.name), "avg_state");
    }

    fn hasAvgState(node: *Node) !bool {
        const Find = struct {
            found: bool = false,
            pub fn enter(f: *@This(), one: *Node) !Walk {
                if (f.found or tree.isQuery(one)) return .skip;
                if (isBareAvgState(one)) {
                    f.found = true;
                    return .skip;
                }
                return .children;
            }
        };
        var find: Find = .{};
        try walk(node, &find);
        return find.found;
    }

    fn matchesExpanded(avg_name: []const u8, other: []const u8) bool {
        return eqlSuffixedIgnoreCase(other, avg_name, "__sum") or
            eqlSuffixedIgnoreCase(other, avg_name, "__count");
    }

    /// `name`, or the first of `name_1`, `name_2` and so on that no item has, as DuckDB writes it to a file. Letter case
    /// alone makes no other name, except among the items from `own` on.
    fn freeName(b: *Binder, items: []const Item, own: ?usize, name: []const u8) ![]const u8 {
        var free = name;
        var n: usize = 0;
        while (for (items, 0..) |item, i| {
            const spelling: Spelling = if (i >= (own orelse items.len)) .exact else .any_case;
            if (spelling.same(item.name, free)) break true;
            if (!b.is_root and item.avg_state_bare and matchesExpanded(item.name, free)) break true;
        } else false) {
            n += 1;
            free = try std.fmt.allocPrint(b.arena, "{s}_{d}", .{ name, n });
        }
        return free;
    }

    /// Unqualified column references in HAVING or QUALIFY that resolved to an input column, saved so `group` can fall
    /// back to a SELECT alias when that column isn't grouped.
    const AliasFallback = struct {
        name: []const u8,
        wants: c.ReadSlot.Wants,
    };
    const AliasFallbacks = std.AutoHashMapUnmanaged(*Node, AliasFallback);

    /// Replace every name under `node` by the slot it means. `items`: aliases that stand for their expression where no
    /// column has that name.
    fn resolve(b: *Binder, node: *Node, names: []const Name, items: []const Item) !void {
        var lookup: Lookup = .{ .b = b, .names = names, .items = items };
        try walk(node, &lookup);
    }

    fn resolveWithFallback(b: *Binder, node: *Node, names: []const Name, items: []const Item, fallbacks: *AliasFallbacks) !void {
        var lookup: Lookup = .{ .b = b, .names = names, .items = items, .fallbacks = fallbacks };
        try walk(node, &lookup);
    }

    /// The same with two scopes: a name is one of the columns from `width` on if any of them has it.
    fn resolveInner(b: *Binder, node: *Node, names: []const Name, width: usize) !void {
        var lookup: Lookup = .{ .b = b, .names = names, .items = &.{}, .inner = width };
        try walk(node, &lookup);
    }

    /// What a name means. First comes what kind of thing it can mean: a column, then an alias, then a field of any group.
    /// Its spelling only chooses among things of one kind, so no alias or field hides a column that has other letters.
    const Lookup = struct {
        b: *Binder,
        names: []const Name,
        items: []const Item,
        inner: usize = 0,
        /// The column, if there is one, that isn't asked for its value where it stands.
        asked: ?*Node = null,
        /// What the SELECT list has as an item of its own. A column there is only passed on.
        alone: ?*Node = null,
        /// The name, if there is one, that means an item before it means a column: what ORDER BY has by itself. There an
        /// alias comes first in any letters. A column that is only shown doesn't come before one with the exact spelling.
        item_first: ?*Node = null,
        fallbacks: ?*AliasFallbacks = null,
        spelling: Spelling = .exact,

        fn spelled(l: Lookup, spelling: Spelling) Lookup {
            var other = l;
            other.spelling = spelling;
            return other;
        }

        pub fn enter(l: *Lookup, node: *Node) !Walk {
            if (tree.presenceOf(node)) |column| l.asked = column;
            switch (node.kind) {
                lp.LP_EXPR_SUBQUERY => return l.b.bindScalarSubquery(node, l.names),
                lp.LP_EXPR_EXISTS => return l.b.unsupported("a subquery in an expression"),
                lp.LP_EXPR_IN => {
                    if (node.u.in.select == null) return .children;
                    Diag.refuse(l.b.programs.diag, "IN (SELECT ...) is only supported in WHERE and ON, by itself or joined to other conditions by AND", .{});
                    return error.SubqueryNotSupported;
                },
                lp.LP_EXPR_FUNCTION => {
                    // These look like calls. Where they mean something, they have been replaced by now.
                    if (stars.isColumns(node)) return stars.refused(l.b.programs.diag);
                    const fn_name = std.mem.span(node.u.function.name);
                    inline for (.{ "ROLLUP", "CUBE", "GROUPING SETS" }) |one|
                        if (std.ascii.eqlIgnoreCase(fn_name, one)) return l.b.unsupported(one);
                    if (node.u.function.over == null and !isAggregate(node) and !sets_.isGrouping(node) and
                        !sql_lower.Lower.knownFunction(fn_name))
                    {
                        if (windows_.isWindowOnly(fn_name))
                            return windows_.refuse(
                                l.b.programs.diag,
                                "{s} is a window function and needs OVER (...)",
                                .{fn_name},
                            );
                        Diag.refuse(l.b.programs.diag, "zpq has no function {s}", .{fn_name});
                        return error.UnknownFunction;
                    }
                    if (ast.Distance.parse(fn_name) != null and node.u.function.args.count == 2) {
                        for (0..2) |i| {
                            const arg: *Node = node.u.function.args.items[i] orelse continue;
                            if (arg.kind != lp.LP_EXPR_COLUMN_REF) continue;
                            const ref = arg.u.column_ref;
                            if (ref.schema != null or ref.table != null or (ref.quoted & lp.LP_QUOTED_BRACKET) == 0) continue;
                            if ((try l.find(arg)) != null) continue;
                            const text = try std.fmt.allocPrintSentinel(l.b.arena, "[{s}]", .{std.mem.span(ref.column)}, 0);
                            arg.kind = lp.LP_EXPR_LITERAL_STRING;
                            arg.u = .{ .literal = .{ .value = text.ptr } };
                        }
                    }
                    return .children;
                },
                lp.LP_EXPR_COLUMN_REF => {},
                else => return .children,
            }
            if (slotOf(node) != null) return .skip;
            const wants: c.ReadSlot.Wants = if (node == l.asked) .presence else .value;
            if (node == l.item_first) {
                for (Spelling.in_order) |spelling| if (try l.b.pickName(node, l.items, .given, spelling, wants)) return .skip;
                if (try l.b.pickName(node, l.items, .all, .exact, wants)) return .skip;
                if (try l.spelled(.exact).slotOfName(node) == null and try l.b.pickName(node, l.items, .all, .any_case, wants))
                    return .skip;
            }
            const slot = try l.columnOf(node) orelse found: {
                for (Spelling.in_order) |spelling| if (try l.b.pickName(node, l.items, .all, spelling, wants)) return .skip;
                if (try l.fieldOf(node)) |field| break :found field;
                var sc = l.b.outer_scope;
                while (sc) |scope| : (sc = scope.parent) {
                    var outer_diag: Diag = .{};
                    const saved_diag = l.b.programs.diag;
                    l.b.programs.diag = &outer_diag;
                    const outer_lookup: Lookup = .{ .b = l.b, .names = scope.names, .items = &.{} };
                    const hit = outer_lookup.find(node) catch |err| {
                        l.b.programs.diag = saved_diag;
                        return switch (err) {
                            error.AmbiguousColumn, error.NestedColumnSelected => l.b.correlated(),
                            else => err,
                        };
                    };
                    l.b.programs.diag = saved_diag;
                    if (hit != null) return l.b.correlated();
                }
                return l.unknown(node);
            };
            if (l.fallbacks) |fb| if (node.u.column_ref.schema == null and node.u.column_ref.table == null) {
                try fb.put(l.b.arena, node, .{ .name = std.mem.span(node.u.column_ref.column), .wants = wants });
            };
            // One field of a group is not all that its file has of the group, and nothing but that can be copied.
            const name = l.names[slot];
            if (!name.copy_only or node != l.alone or name.path.len > 0) try l.b.use(name, wants);
            return l.b.becomes(node, slot);
        }

        /// The column or the field that `node` names.
        fn find(l: Lookup, node: *Node) !?usize {
            return try l.columnOf(node) orelse l.fieldOf(node);
        }

        /// The same, as if the other tables had no columns.
        fn among(l: Lookup, table: []const u8) !Lookup {
            const names = try l.b.arena.dupe(Name, l.names);
            for (names) |*name| if (!std.mem.eql(u8, name.table, table)) {
                name.* = .{ .column = "", .there = true };
            };
            var other = l;
            other.names = names;
            return other;
        }

        /// The column that `node` names, by its exact spelling or else in any letters. If it is a group that is spelled
        /// so, it isn't a column in other letters.
        fn columnOf(l: Lookup, node: *Node) !?usize {
            if (tree.onlyTable(node)) |table|
                return (try l.among(table)).columnOf(try tree.withoutTable(l.b.programs.parse, node));
            const exact = l.spelled(.exact);
            if (try exact.slotOfName(node)) |slot| return slot;
            if (exact.groupAt(null, (try l.pathOf(node)).names) != null) return null;
            return l.spelled(.any_case).slotOfName(node);
        }

        /// The one field that is called so, whatever group it is in, of the table in front if there is one. Its whole path
        /// in one pair of quotes comes after that, and what `slotOfName` leaves for last. A group itself is no column.
        fn fieldOf(l: Lookup, node: *Node) !?usize {
            if (tree.onlyTable(node)) |table|
                return (try l.among(table)).fieldOf(try tree.withoutTable(l.b.programs.parse, node));
            const path = try l.pathOf(node);
            const names = path.names;
            for (Spelling.in_order) |spelling| if (l.spelled(spelling).groupAt(null, names)) |around| {
                return l.b.isGroup(l.names, around);
            };
            const ref = node.u.column_ref;
            if (names.len == @as(usize, if (ref.table == null) 1 else 2)) {
                inline for (.{ .leaf, .joined }) |how| for (Spelling.in_order) |spelling|
                    if (try l.spelled(spelling).only(how, ref)) |slot| return slot;
                if (!path.quoted and try l.tableOf(ref.table) != null) for (Spelling.in_order) |spelling| {
                    const dotted = .{ .table = ref.schema, .names = names };
                    if (try l.spelled(spelling).only(.dotted, dotted)) |slot| return slot;
                };
            }
            // Behind its table (`q.a` or `q.a.b`): last, so any matching column or leaf still wins.
            if (names.len <= 1) return null;
            if (try l.tableOf(ref.schema orelse ref.table)) |origin| for (Spelling.in_order) |spelling| {
                if (l.spelled(spelling).groupAt(origin, names[1..])) |around| {
                    return l.b.isGroup(l.names, around);
                }
            };
            return null;
        }

        fn groupAt(l: Lookup, origin: ?usize, names: []const []const u8) ?Name {
            for (l.names) |name| {
                if (name.there or name.path.len <= names.len) continue;
                if (origin) |id| if (name.origin != id) continue;
                if (!l.alike(name.path[0..names.len], names)) continue;
                var around = name;
                around.path = name.path[0..names.len];
                return around;
            }
            return null;
        }

        /// The column that `node` names, in the order in which names count: a column of the table in front of the
        /// dot, a column whose one name has the dot in it, a field of a group, the same two in the table in front. With
        /// quotes, `"a"."b"` can't mean column `a.b`. Without, it comes last if `a` is a table.
        fn slotOfName(l: Lookup, node: *Node) !?usize {
            const ref = try l.b.parts(node.u.column_ref, &.{ "schema", "table", "column", "quoted" });
            if (ref.schema == null) {
                if (try l.only(.named, ref)) |slot| return slot;
            }
            const path = try l.pathOf(node);
            if (path.names.len < 2) return null;
            const written = .{ .table = @as(@TypeOf(ref.schema), null), .names = path.names };
            const flat = if (path.quoted)
                try l.only(.quoted, written)
            else if (ref.schema == null and try l.tableOf(ref.table) != null)
                null
            else
                try l.only(.dotted, written);
            if (flat orelse try l.only(.path, written)) |slot| return slot;
            if (ref.schema == null) return null;
            const inside = .{ .table = ref.schema, .names = path.names[1..] };
            const by_segments = ref.quoted & (lp.LP_QUOTED_TABLE | lp.LP_QUOTED_COLUMN) != 0;
            const column = if (by_segments) null else try l.only(.dotted, inside);
            const field = try l.only(.path, inside) orelse return column;
            // Programs differ on which of the two it is.
            return if (column) |slot| l.ambiguous(try std.mem.join(l.b.arena, ".", path.names), l.names[slot], l.names[field]) else field;
        }

        /// An inner table hides an outer one, even if only the outer one has the column.
        fn tableOf(l: Lookup, table: ?[*:0]const u8) !?usize {
            const wanted = std.mem.span(table orelse return null);
            const diag = l.b.programs.diag;
            return try Name.find(l.names[l.inner..], .table, wanted, diag) orelse
                Name.find(l.names[0..l.inner], .table, wanted, diag);
        }

        /// The first column of the group that `node` names, if it names a whole one and not a group in another.
        fn groupOf(l: Lookup, node: *Node) !?Name {
            const ref = node.u.column_ref;
            if (ref.schema != null) return null;
            const path = (try l.pathOf(node)).names;
            if (path.len != 1 and ref.table == null) return null;
            for (Spelling.in_order) |spelling| {
                const now = l.spelled(spelling);
                if (try now.slotOfName(node) != null) return null;
                if (try now.groupNamed(ref.table, path[path.len - 1])) |first| return first;
            }
            return null;
        }

        fn groupNamed(l: Lookup, table: ?[*:0]const u8, wanted: []const u8) !?Name {
            const origin = if (table != null) try l.tableOf(table) orelse return null else null;
            var found: ?Name = null;
            for (l.names) |name| {
                if (name.there or name.path.len == 0 or !l.spelling.same(name.path[0], wanted)) continue;
                if (origin) |id| if (name.origin != id) continue;
                if (found) |one| if (!one.isIn(name, 1)) {
                    if (l.firstReadable(one)) |first| if (l.firstReadable(name)) |second| {
                        return l.ambiguousOf(wanted, first, second, one.origin != name.origin);
                    };
                    Diag.setColumn(l.b.programs.diag, wanted);
                    return error.AmbiguousColumn;
                };
                if (found == null) found = name;
            }
            return found;
        }

        fn firstReadable(l: Lookup, around: Name) ?Name {
            for (l.names) |name| if (!name.there and name.isIn(around, 1) and name.readable()) return name;
            return null;
        }

        /// It is called as the query has it, with the table or the group in front.
        fn unknown(l: Lookup, node: *Node) error{ UnknownColumn, ModuloNotSupported, ExpressionInPredicate, OutOfMemory } {
            if (tree.operatorIn(node)) |operator| {
                Diag.setColumn(l.b.programs.diag, std.mem.span(node.u.column_ref.column));
                return if (operator == '%') error.ModuloNotSupported else error.ExpressionInPredicate;
            }
            const own = if (tree.onlyTable(node) == null) node else try tree.withoutTable(l.b.programs.parse, node);
            const path = l.pathOf(own) catch return error.OutOfMemory;
            Diag.setColumn(l.b.programs.diag, std.mem.join(l.b.arena, ".", path.names) catch return error.OutOfMemory);
            return error.UnknownColumn;
        }

        const Path = struct { names: []const []const u8, quoted: bool };

        /// SQL has its parts apart. A flag has it in one piece.
        fn pathOf(l: Lookup, node: *Node) !Path {
            const ref = node.u.column_ref;
            const column = std.mem.span(ref.column);
            var names: std.ArrayList([]const u8) = .empty;
            if (ref.table == null and (ref.quoted == 0 or tree.operatorIn(node) != null)) {
                if (tree.isMultiSegmentQuotedPath(column))
                    return .{ .names = try tree.quotedPathSegments(l.b.arena, column), .quoted = true };
                var each = std.mem.splitScalar(u8, column, '.');
                while (each.next()) |name| try names.append(l.b.arena, name);
                return .{ .names = names.items, .quoted = false };
            }
            if (ref.schema) |name| try names.append(l.b.arena, std.mem.span(name));
            if (ref.table) |name| try names.append(l.b.arena, std.mem.span(name));
            try names.append(l.b.arena, column);
            return .{ .names = names.items, .quoted = ref.quoted != 0 };
        }

        const How = enum { named, dotted, quoted, path, leaf, joined };

        /// The one column that `wanted` fits, or fits best. Those from `inner` on hide the others, in whatever letter case.
        fn only(l: Lookup, comptime how: How, wanted: anytype) !?usize {
            const origin = if (wanted.table != null) try l.tableOf(wanted.table) orelse return null else null;
            for ([_][2]usize{ .{ l.inner, l.names.len }, .{ 0, l.inner } }) |range| {
                var found: ?usize = null;
                var other: ?usize = null;
                var hides = false;
                for (l.names[range[0]..range[1]], range[0]..) |name, slot| {
                    if (origin) |id| if (name.origin != id) continue;
                    if (!try l.spelled(.any_case).fits(how, name, wanted)) continue;
                    if (l.spelling == .exact and !try l.fits(how, name, wanted)) {
                        hides = true;
                        continue;
                    }
                    const more = if (found) |one|
                        std.math.order(try l.closeness(how, name, wanted), try l.closeness(how, l.names[one], wanted))
                    else
                        .gt;
                    if (more == .eq) other = slot;
                    if (more == .gt) {
                        found = slot;
                        other = null;
                    }
                }
                if (other) |two| return l.ambiguous(switch (how) {
                    .named, .leaf, .joined => std.mem.span(wanted.column),
                    else => try std.mem.join(l.b.arena, ".", wanted.names),
                }, l.names[found.?], l.names[two]);
                if (found) |slot| return slot;
                if (hides) return null;
            }
            return null;
        }

        /// Which parts are spelled exactly, one bit each: what is in front counts more. Of two fields `a.b`, that of table
        /// `a` is closer, and then that of table `A`.
        fn closeness(l: Lookup, comptime how: How, name: Name, wanted: anytype) !u64 {
            if (how != .path) return @intFromBool(try l.spelled(.exact).fits(how, name, wanted));
            var bits: u64 = 0;
            if (wanted.table == null) for (Spelling.in_order) |spelling| {
                bits += @intFromBool(spelling.same(name.table, wanted.names[0]));
            };
            for (name.path, wanted.names) |own, one| bits = bits << 1 | @intFromBool(Spelling.exact.same(own, one));
            return bits;
        }

        /// `said` fits both. Tell how to name either, or that one subquery holds both under the same path.
        fn ambiguous(l: Lookup, said: []const u8, one: Name, other: Name) error{ AmbiguousColumn, OutOfMemory } {
            return l.ambiguousOf(said, one, other, false);
        }

        fn ambiguousOf(
            l: Lookup,
            said: []const u8,
            one: Name,
            other: Name,
            qualify: bool,
        ) error{ AmbiguousColumn, OutOfMemory } {
            const bare = [_][]const u8{ try l.inFull(one, false), try l.inFull(other, false) };
            const names = if (qualify or one.path.len == 0 or std.mem.eql(u8, bare[0], bare[1]))
                [_][]const u8{ try l.inFull(one, true), try l.inFull(other, true) }
            else
                bare;
            const twins = one.origin == other.origin and std.mem.eql(u8, names[0], names[1]);
            Diag.set(l.b.programs.diag, said, if (twins)
                (if (bare[0].len > 0) .{ .ambiguous_column = .{
                    .one = .of(bare[0]),
                    .other = .of(try l.fieldPart(one)),
                    .same_table = true,
                } } else .none)
            else if (names[0].len == 0 or names[1].len == 0)
                .none
            else
                .{ .ambiguous_column = .{ .one = .of(names[0]), .other = .of(names[1]) } });
            return error.AmbiguousColumn;
        }

        /// A field by its path, with its table only if asked for, and any other column always with it, as a query has to
        /// write them. SQL has no more than two dots in a name, so a longer path goes in one pair of quotes. Empty if
        /// that is another column's name, or if the table has none.
        fn inFull(l: Lookup, name: Name, with_table: bool) error{OutOfMemory}![]const u8 {
            const a = l.b.arena;
            const quoted = tree.isMultiSegmentQuotedPath(name.column);
            var out: std.ArrayList(u8) = .empty;
            if (with_table or name.path.len == 0) {
                if (name.table.len == 0 or quoted and name.path.len > 2) return "";
                try sql_names.writeName(a, &out, name.table);
                try out.append(a, '.');
            }
            try l.appendField(a, &out, name, with_table, quoted);
            return out.items;
        }

        /// How `name` is written behind a table alias (`a.v` or `"a.b.v"`), empty if SQL has no such form.
        fn fieldPart(l: Lookup, name: Name) error{OutOfMemory}![]const u8 {
            const quoted = tree.isMultiSegmentQuotedPath(name.column);
            if (quoted and name.path.len > 2) return "";
            var out: std.ArrayList(u8) = .empty;
            try l.appendField(l.b.arena, &out, name, true, quoted);
            return out.items;
        }

        fn appendField(
            _: Lookup,
            a: std.mem.Allocator,
            out: *std.ArrayList(u8),
            name: Name,
            with_table: bool,
            quoted: bool,
        ) error{OutOfMemory}!void {
            if (name.path.len > 0 and quoted) {
                try out.appendSlice(a, name.column);
            } else if (name.path.len == 0) {
                try sql_names.writeName(a, out, name.column);
            } else if (name.path.len > @as(usize, if (with_table) 2 else 3)) {
                try sql_names.writeName(a, out, try std.mem.join(a, ".", name.path));
            } else for (name.path, 0..) |part, i| {
                if (i > 0) try out.append(a, '.');
                try sql_names.writeName(a, out, part);
            }
        }

        fn fits(l: Lookup, comptime how: How, name: Name, wanted: anytype) !bool {
            const flat = how == .named or how == .dotted or how == .quoted;
            if (name.there or flat != (name.path.len == 0)) return false;
            return switch (how) {
                .named => (wanted.table != null or !name.using_hidden) and
                    l.spelling.same(name.column, std.mem.span(wanted.column)),
                .dotted => !name.using_hidden and l.spells(name.column, wanted.names),
                .quoted => !name.using_hidden and tree.isMultiSegmentQuotedPath(name.column) and
                    l.alike(try tree.quotedPathSegments(l.b.arena, name.column), wanted.names),
                .path => l.alike(name.path, wanted.names),
                .leaf => l.spelling.same(name.path[name.path.len - 1], std.mem.span(wanted.column)),
                .joined => l.spells(std.mem.span(wanted.column), name.path),
            };
        }

        fn alike(l: Lookup, x: []const []const u8, y: []const []const u8) bool {
            if (x.len != y.len) return false;
            for (x, y) |one, other| if (!l.spelling.same(one, other)) return false;
            return true;
        }

        /// Whether `text` is the names with dots between them.
        fn spells(l: Lookup, text: []const u8, names: []const []const u8) bool {
            var rest = text;
            for (names, 0..) |name, i| {
                if (i > 0) {
                    if (rest.len == 0 or rest[0] != '.') return false;
                    rest = rest[1..];
                }
                if (rest.len < name.len or !l.spelling.same(rest[0..name.len], name)) return false;
                rest = rest[name.len..];
            }
            return rest.len == 0;
        }
    };

    /// The query names this column. If it asks no value of it here, `prune` finds out whether anyone does.
    fn use(b: *Binder, name: Name, wants: c.ReadSlot.Wants) !void {
        if (name.unsupported) |ty| {
            Diag.set(b.programs.diag, name.column, .{ .unsupported_type = .of(ty) });
            return error.UnsupportedColumn;
        }
        if (name.conflicting) |one| if (wants == .value or
            one.its.first_label != null or one.its.other_label != null)
            return disagree(b.programs.diag, name.column, one.paths, one.its);
    }

    /// The answer would show the column by a name that is another one's.
    fn hasNoName(b: *Binder, path: []const u8) error{UnlabelledColumn} {
        Diag.setColumn(b.programs.diag, path);
        return error.UnlabelledColumn;
    }

    /// A query wants a value where it names `group`, or rows can't show it. The first field that can be read is an
    /// example of what to write instead, or else the first one.
    fn isGroup(b: *Binder, columns: []const Name, around: Name) error{NestedColumnSelected} {
        const path = if (around.whole) around.path[0..1] else around.path;
        var example: ?Name = null;
        var shared = false;
        for (columns) |name| if (!name.there and name.path.len > path.len and samePath(name.path[0..path.len], path)) {
            if (name.isIn(around, path.len)) {
                if (example == null or (!example.?.readable() and name.readable())) example = name;
            } else shared = true;
        };
        var label: diag_mod.Text = .{};
        for (path, 0..) |part, i| {
            if (i > 0) label.append(".");
            label.append(if (i == 0 and around.was != null) around.was.? else part);
        }
        var one = example.?;
        if (around.was) |was| if (b.under(was, one.path)) |orig| {
            one.path = orig;
        } else |_| {};
        const l: Lookup = .{ .b = b, .names = columns, .items = &.{} };
        const full = l.inFull(one, shared and one.table.len > 0) catch "";
        const shown: diag_mod.Text = .of(if (full.len > 0) full else one.column);
        Diag.set(b.programs.diag, label.get(), .{ .nested_selected = .{
            .example = shown,
            .repeated = one.repeated,
        } });
        return error.NestedColumnSelected;
    }

    /// `ORDER BY 2`, `GROUP BY 1`: the item itself. A group that is named is one item.
    fn pickItem(b: *Binder, node: *Node, items: []const Item) !bool {
        if (node.kind != lp.LP_EXPR_LITERAL_INT) return false;
        const number = std.mem.span(node.u.literal.value);
        const n = std.fmt.parseInt(usize, number, 10) catch 0;
        var at: usize = 0;
        for (items, 0..) |item, i| {
            const named = if (item.from) |one| one.whole else false;
            const more = named and i > 0 and if (items[i - 1].from) |last| last.isIn(item.from.?, 1) else false;
            if (item.isThere()) break;
            if (!more) at += 1;
            if (at != n) continue;
            if (named) {
                const fields = try b.arena.alloc(Name, items.len - i);
                for (fields, items[i..]) |*field, one| field.* = one.from orelse .{ .column = one.name };
                return b.isGroup(fields, item.from.?);
            }
            try b.standsFor(node, item.node);
            return true;
        }
        Diag.setColumn(b.programs.diag, number);
        return error.UnknownColumn;
    }

    const PickItems = enum { all, given };

    /// An item by its name: any, or only one whose name the query gives. Two columns that are called the same in their
    /// tables stay two, whatever they are called here.
    fn pickName(
        b: *Binder,
        node: *Node,
        items: []const Item,
        which: PickItems,
        spelling: Spelling,
        wants: c.ReadSlot.Wants,
    ) !bool {
        if (node.kind != lp.LP_EXPR_COLUMN_REF or node.u.column_ref.table != null) return false;
        return b.pickNamed(node, std.mem.span(node.u.column_ref.column), items, which, spelling, wants);
    }

    fn pickNamed(
        b: *Binder,
        node: *Node,
        name: []const u8,
        items: []const Item,
        which: PickItems,
        spelling: Spelling,
        wants: c.ReadSlot.Wants,
    ) !bool {
        const found = for (items) |item| {
            if (which == .given and !item.given) continue;
            if (!item.isThere() and spelling.same(item.name, name)) break item;
        } else return false;
        var alike: usize = 0;
        for (items) |item| if (!item.isThere()) {
            const other = if (found.column != null) item.column orelse item.name else item.name;
            alike += @intFromBool(spelling.same(other, name));
        };
        if (alike > 1) {
            Diag.setColumn(b.programs.diag, name);
            return error.AmbiguousColumn;
        }
        if (found.from) |one| try b.use(one, wants);
        try b.standsFor(node, found.node);
        return true;
    }

    /// A copy, because each place is rewritten on its own later.
    fn standsFor(b: *Binder, node: *Node, item: *Node) !void {
        const copy = try tree.clone(b.programs.parse, item);
        node.kind = copy.kind;
        node.u = copy.u;
    }

    // ---- small things ----

    fn add(b: *Binder, inputs: []const c.RelationId, schema: c.Schema, does: Does) !c.RelationId {
        try b.relations.append(b.arena, .{ .inputs = try b.arena.dupe(c.RelationId, inputs), .schema = schema, .does = does });
        return .of(b.relations.items.len - 1);
    }

    fn schemaOf(b: *const Binder, relation: c.RelationId) c.Schema {
        return b.relations.items[relation.index()].schema;
    }

    fn bindScalarSubquery(b: *Binder, node: *Node, outer_names: []const Name) !Walk {
        const sub_parts = try b.parts(node.u.subquery, &.{"select"});
        const before = b.extent();
        errdefer b.shrink(before);
        const saved_filters = b.filters;
        b.filters = .{};
        defer b.filters = saved_filters;
        const saved_filter_floor = b.filter_floor;
        b.filter_floor = before.relations;
        defer b.filter_floor = saved_filter_floor;
        const saved_agg = b.agg_slots;
        b.agg_slots = .{};
        defer b.agg_slots = saved_agg;
        const saved_outer = b.outer_scope;
        const scope: OuterScope = .{ .names = outer_names, .parent = saved_outer };
        b.outer_scope = &scope;
        defer b.outer_scope = saved_outer;
        const saved_unnamed = b.unnamed_select;
        b.unnamed_select = true;
        defer b.unnamed_select = saved_unnamed;
        const saved_root = b.is_root;
        b.is_root = false;
        defer b.is_root = saved_root;

        const inner_copy = try tree.clone(b.programs.parse, sub_parts.select);
        const sub = try b.query(inner_copy);
        try b.bindFilters(sub.relation, b.scalars.items[before.scalars..]); // as long as its own `filters` are there
        for (sub.columns) |name| if (name.whole) return b.isGroup(sub.columns, name);
        if (sub.columns.len != 1) {
            Diag.refuse(b.programs.diag, "a subquery that stands for a value must have one column, and this one has {d}", .{sub.columns.len});
            return error.SubqueryNotSupported;
        }
        try b.use(sub.columns[0], .value);
        const sub_field = b.schemaOf(sub.relation)[0];
        const field: c.Field = .{
            .name = sub_field.name,
            .meaning = sub_field.meaning,
            .nullable = true,
            .half = sub_field.half,
            .computed_float = if (sub_field.computed_float != .none) .scalar else .none,
        };
        try b.scalars.append(b.arena, .{ .relation = sub.relation, .field = field });
        return b.becomes(node, scalar_slot + b.scalars.items.len - 1);
    }

    fn scalarFields(b: *Binder) !c.Schema {
        if (b.scalars.items.len == 0) return &.{};
        const out = try b.arena.alloc(c.Field, b.scalars.items.len);
        for (b.scalars.items, out) |s, *dst| dst.* = s.field;
        return out;
    }

    fn postAggFlags(b: *Binder, reads: []const usize) ![]const bool {
        if (b.agg_slots.isEmpty()) return &.{};
        const flags = try b.arena.alloc(bool, reads.len);
        for (reads, flags) |slot, *flag| flag.* = b.agg_slots.contains(slot);
        return flags;
    }

    fn asKey(b: *Binder, id: c.ProgramId, comptime clause: []const u8) !c.ProgramId {
        const m = b.programs.of(id).field.meaning;
        if (!m.isOpaque()) return id;
        if (b.programs.diag) |d| d.detail = .{ .type_mismatch = .{
            .what = diag_mod.Text.of(if (m == .float_list) clause ++ " list" else clause ++ " INTERVAL"),
            .hint = if (m == .float_list) list_hint else interval_hint,
        } };
        return error.TypeMismatch;
    }

    fn value(b: *Binder, relation: c.RelationId, node: *Node) !c.ProgramId {
        const reads = try b.slots(node);
        return b.programs.valueWithScalarsPostAgg(b.schemaOf(relation), node, reads, try b.scalarFields(), try b.postAggFlags(reads)) catch |err|
            b.misplaced(err, node, b.schemaOf(relation));
    }

    fn condition(b: *Binder, relation: c.RelationId, node: *Node) !c.ProgramId {
        const reads = try b.slots(node);
        return b.programs.conditionWithScalarsPostAgg(b.schemaOf(relation), node, reads, try b.scalarFields(), try b.postAggFlags(reads)) catch |err|
            b.misplaced(err, node, b.schemaOf(relation));
    }

    /// Where a window may be, it is a column by the time a program is made.
    fn misplaced(b: *Binder, err: anyerror, node: *Node, fields: c.Schema) anyerror {
        if (try hasWindow(node)) return b.refusedWindow("a window function in this place is not supported", .{});
        if (b.programs.diag) |diag| try why.say(diag, b.arena, b.programs, node, fields, try b.scalarFields(), err);
        return err;
    }

    /// The slots `node` reads, in ascending order.
    fn slots(b: *Binder, node: *Node) ![]const usize {
        const Collect = struct {
            b: *Binder,
            slots: std.ArrayList(usize) = .empty,
            pub fn enter(s: *@This(), n: *Node) !Walk {
                const slot = slotOf(n) orelse return .children;
                if (slot >= scalar_slot) return .skip;
                if (std.mem.indexOfScalar(usize, s.slots.items, slot) == null) try s.slots.append(s.b.arena, slot);
                return .skip;
            }
        };
        var collect: Collect = .{ .b = b };
        try walk(node, &collect);
        std.mem.sort(usize, collect.slots.items, {}, std.sort.asc(usize));
        return collect.slots.items;
    }

    /// `a.x OR a.y` of `(a.x AND b.x) OR (a.y AND b.y)`, if `side` is the one of `a`: that is true wherever all of it is.
    /// Null if one of the branches says nothing of that side alone, or if there is no room for it beside other conditions.
    fn partOf(b: *Binder, node: *Node, inputs: []const c.RelationId, side: Side) !?*Node {
        var part = try b.partBut(false, node, inputs, side) orelse return null;
        // What reads one column can be asked of its dictionary, so then a search costs little.
        if ((try b.slots(part)).len > 1) part = try b.partBut(true, node, inputs, side) orelse return null;
        return if (try b.programs.fitsBeside(part)) part else null;
    }

    /// The same, but for the room, and if so wanted without what `isBetterLast`.
    fn partBut(b: *Binder, without_searches: bool, node: *Node, inputs: []const c.RelationId, side: Side) !?*Node {
        const branches = try tree.operands(b.arena, lp.LP_OP_OR, node);
        if (branches.len == 1) return null;
        const width = b.schemaOf(inputs[0]).len;
        const memory = b.programs.parse;
        var said: std.array_hash_map.String(void) = .empty;
        var out: ?*Node = null;
        for (branches) |branch| {
            var part: ?*Node = null;
            for (try tree.operands(b.arena, lp.LP_OP_AND, branch)) |one| {
                if (try b.sideOf(one, width) != side or without_searches and try b.isBetterLast(one, inputs)) continue;
                part = try tree.both(memory, part, one);
            }
            const own = part orelse return null;
            if (!(try said.getOrPut(b.arena, try b.conditionText(own))).found_existing) out = try tree.either(memory, out, own);
        }
        return out;
    }

    /// Whether `one`, about one side of a join of `inputs`, searches the texts of its largest table. The join has about
    /// as many rows as that, and the rest of the condition may leave few of them to search. Before the join all are.
    ///
    /// Not if a row can fail anywhere in the FROM. Its joins have no order, so one could work out its key for a row that
    /// only this condition would have dropped, and then a number in a footer would decide whether the query fails.
    fn isBetterLast(b: *Binder, one: *Node, inputs: []const c.RelationId) !bool {
        const width = b.schemaOf(inputs[0]).len;
        var search: struct {
            found: bool = false,
            pub fn enter(s: *@This(), n: *Node) !Walk {
                if (n.kind == lp.LP_EXPR_BINARY_OP) s.found = switch (n.u.binary.op) {
                    lp.LP_OP_LIKE, lp.LP_OP_ILIKE => true,
                    else => false,
                };
                return if (s.found) .stop else .children;
            }
        } = .{};
        try walk(one, &search);
        if (!search.found or b.rowsOf(b.whole_from orelse return false, null) == null) return false;
        const most = @max(b.rowsOf(inputs[0], null) orelse return false, b.rowsOf(inputs[1], null) orelse return false);
        for (try b.slots(one)) |slot| {
            const own = if (slot < width) b.rowsOf(inputs[0], slot) else b.rowsOf(inputs[1], slot - width);
            if ((own orelse return false) < most) return false;
        }
        return true;
    }

    /// How many rows the table of column `slot` has, or else the largest table that relation `id` is made of. Null if
    /// nobody knows yet, if some row on the way can fail, or if others read the relation too, for this may not go through
    /// the same one again and again.
    fn rowsOf(b: *Binder, id: c.RelationId, slot: ?usize) ?u64 {
        if (id.index() < b.filter_floor or b.shared.contains(id)) return null;
        const r = b.relations.items[id.index()];
        if (unseen.canFail(b.programs, b.sources.items, r)) return null;
        // Of several conditions that wait here the relation has only the last.
        if (b.filters.get(id)) |waiting| if (waiting.can_fail) return null;
        switch (r.does) {
            .source => |its| return b.sources.items[its.id.index()].rows,
            .rows => |rows| {
                const at = slot orelse return b.rowsOf(r.inputs[0], null);
                const project = rows.project orelse return b.rowsOf(r.inputs[0], at);
                const program = b.programs.of(project[at]);
                return if (program.does == .column) b.rowsOf(r.inputs[0], program.does.column) else null;
            },
            .join => {
                const width = b.schemaOf(r.inputs[0]).len;
                if (slot) |at| return if (at < width) b.rowsOf(r.inputs[0], at) else b.rowsOf(r.inputs[1], at - width);
                const left = b.rowsOf(r.inputs[0], null) orelse return null;
                return @max(left, b.rowsOf(r.inputs[1], null) orelse return null);
            },
            else => return null,
        }
    }

    const Side = enum { left, right, both };

    fn sideOf(b: *Binder, node: *Node, width: usize) !Side {
        const read = try b.slots(node);
        if (read.len == 0) return .both;
        if (read[read.len - 1] < width) return .left;
        return if (read[0] >= width) .right else .both;
    }

    /// `node` with its slots counted from `by`.
    fn shifted(b: *Binder, node: *Node, by: usize) !*Node {
        const copy = try tree.clone(b.programs.parse, node);
        try b.renumber(copy, by);
        return copy;
    }

    fn renumber(b: *Binder, node: *Node, by: usize) !void {
        const Shift = struct {
            b: *Binder,
            by: usize,
            pub fn enter(s: *@This(), n: *Node) !Walk {
                const slot = slotOf(n) orelse return .children;
                if (slot >= scalar_slot) return .skip;
                return s.b.becomes(n, slot - s.by);
            }
        };
        var shift: Shift = .{ .b = b, .by = by };
        try walk(node, &shift);
    }

    fn becomes(b: *Binder, node: *Node, slot: usize) !Walk {
        try tree.setSlot(b.arena, node, slot);
        return .skip;
    }

    /// What tells `node` from other expressions. No column is called by it.
    fn textOf(b: *Binder, node: *Node) ![]const u8 {
        return tree.sense(b.programs.parse, node);
    }

    fn listText(b: *Binder, nodes: []const *Node) ![]const u8 {
        var text: std.ArrayList(u8) = .empty;
        for (nodes) |node| try text.print(b.arena, "{s}\n", .{try b.textOf(node)});
        return text.items;
    }

    /// Two conditions with the same text ask the same. An equality asks the same from either side.
    fn conditionText(b: *Binder, node: *Node) ![]const u8 {
        if (node.kind != lp.LP_EXPR_BINARY_OP or node.u.binary.op != lp.LP_OP_EQ) return b.textOf(node);
        const x = try b.textOf(node.u.binary.left);
        const y = try b.textOf(node.u.binary.right);
        const swap = std.mem.order(u8, x, y) == .gt;
        return std.fmt.allocPrint(b.arena, "=\n{s}\n{s}", if (swap) .{ y, x } else .{ x, y });
    }

    fn same(b: *Binder, x: *Node, y: *Node) !bool {
        return std.mem.eql(u8, try b.textOf(x), try b.textOf(y));
    }

    fn noDistinct(b: *Binder, name: []const u8) error{DistinctNotSupported} {
        Diag.refuse(b.programs.diag, "{s} does not support DISTINCT", .{name});
        return error.DistinctNotSupported;
    }

    fn aggregate(b: *Binder, node: *const Node) !?Aggregate {
        if (node.kind != lp.LP_EXPR_FUNCTION or node.u.function.over != null) return null;
        const name = std.mem.span(node.u.function.name);
        const entry = (aggregates.get(name) orelse return null) orelse return b.unsupported(name);
        const f = try b.parts(node.u.function, &.{ "name", "args", "distinct", "filter" });
        const args = list(f.args);
        const is_distinct = f.distinct != 0;
        if (entry.kind == .quantile_cont) {
            if (args.len == 1 and args[0].kind == lp.LP_EXPR_STAR) return error.StarOnlyValidInCount;
            const q: f64 = if (entry.is_median) blk: {
                if (args.len != 1) return error.WrongArity;
                break :blk 0.5;
            } else blk: {
                if (args.len != 2) return error.WrongArity;
                const val = extractQuantileQ(args[1]) orelse -1;
                if (!(val >= 0 and val <= 1)) {
                    Diag.refuse(b.programs.diag, "the second argument of {s} has to be a number from 0 to 1", .{name});
                    return error.UnsupportedAggType;
                }
                break :blk if (val == 0) 0.0 else val;
            };
            if (is_distinct) return b.noDistinct(name);
            return .{
                .kind = .quantile_cont,
                .arg = args[0],
                .filter = f.filter,
                .distinct = false,
                .param = q,
            };
        }
        if (entry.kind == .string_agg) {
            if (args.len == 1 and args[0].kind == lp.LP_EXPR_STAR) return error.StarOnlyValidInCount;
            if (args.len < 1 or args.len > 2) return error.WrongArity;
            if (is_distinct) return b.noDistinct(name);
            const sep: []const u8 = if (args.len == 1) "," else blk: {
                if (args[1].kind != lp.LP_EXPR_LITERAL_STRING) {
                    Diag.refuse(b.programs.diag, "the separator of {s} has to be a text in quotes", .{name});
                    return error.UnsupportedAggType;
                }
                break :blk if (args[1].u.literal.value != null) try b.arena.dupe(u8, std.mem.span(args[1].u.literal.value)) else "";
            };
            return .{
                .kind = .string_agg,
                .arg = args[0],
                .filter = f.filter,
                .distinct = false,
                .sep = sep,
            };
        }
        if (entry.kind == .var_samp or entry.kind == .var_pop or entry.kind == .stddev_samp or entry.kind == .stddev_pop) {
            if (args.len == 1 and args[0].kind == lp.LP_EXPR_STAR) return error.StarOnlyValidInCount;
            if (args.len != 1) return error.WrongArity;
            if (is_distinct) return b.noDistinct(name);
            return .{
                .kind = entry.kind,
                .arg = args[0],
                .filter = f.filter,
                .distinct = false,
            };
        }
        if (entry.kind == .approx_count_distinct) {
            if (args.len == 1 and args[0].kind == lp.LP_EXPR_STAR) return error.StarOnlyValidInCount;
            if (args.len != 1) return error.WrongArity;
            if (is_distinct) return b.noDistinct(name);
            return .{
                .kind = .approx_count_distinct,
                .arg = args[0],
                .filter = f.filter,
                .distinct = false,
            };
        }
        if (entry.kind == .arg_min or entry.kind == .arg_max) {
            if (args.len != 2 or args[0].kind == lp.LP_EXPR_STAR or args[1].kind == lp.LP_EXPR_STAR)
                return error.WrongArity;
            if (is_distinct) return b.noDistinct(name);
            return .{
                .kind = entry.kind,
                .arg = args[0],
                .arg2 = args[1],
                .filter = f.filter,
                .distinct = false,
            };
        }
        const rows = args.len == 0 or (args.len == 1 and args[0].kind == lp.LP_EXPR_STAR);
        if (rows and entry.kind == .count and !is_distinct)
            return .{ .kind = .count, .arg = null, .filter = f.filter };
        if (rows or args.len != 1) return error.WrongArity;
        return .{
            .kind = entry.kind,
            .arg = args[0],
            .filter = f.filter,
            .distinct = is_distinct,
            .boolean_only = entry.boolean_only,
        };
    }

    /// The number after LIMIT or OFFSET.
    fn count(b: *Binder, node: *const Node) !usize {
        if (node.kind == lp.LP_EXPR_LITERAL_INT) {
            if (std.fmt.parseInt(usize, std.mem.span(node.u.literal.value), 10)) |n| return n else |_| {}
        }
        Diag.refuse(b.programs.diag, "LIMIT and OFFSET must be non-negative integer literals", .{});
        return error.LimitNotSupported;
    }

    /// The conditions that all have to hold for `node` to hold.
    fn conjuncts(b: *Binder, node: *Node, out: *Nodes) anyerror!void {
        for (try tree.operands(b.arena, lp.LP_OP_AND, node)) |one| {
            if (!try b.factored(one, out)) try out.append(b.arena, one);
        }
    }

    /// `(a AND x) OR (a AND y)` as `a` and `x OR y`. By itself, `a` can be the key of a join, and a read can skip rows by
    /// it. False if the branches have nothing in common.
    fn factored(b: *Binder, node: *Node, out: *Nodes) !bool {
        const branches = try tree.operands(b.arena, lp.LP_OP_OR, node);
        if (branches.len == 1) return false;
        const asked = try b.arena.alloc(std.array_hash_map.String(*Node), branches.len);
        var common: std.ArrayList([]const u8) = .empty;
        for (branches, asked, 0..) |branch, *own, n| {
            var all: Nodes = .empty;
            try b.conjuncts(branch, &all);
            own.* = .empty;
            for (all.items) |one| try own.put(b.arena, try b.conditionText(one), one);
            // By itself a condition is asked of more rows, also of some that no other table matches. It mustn't fail there.
            if (n == 0) for (own.keys(), own.values()) |text, one| {
                if (try tree.neverFails(one)) try common.append(b.arena, text);
            };
            var kept: usize = 0;
            for (common.items) |text| if (own.contains(text)) {
                common.items[kept] = text;
                kept += 1;
            };
            common.shrinkRetainingCapacity(kept);
            // So a long list of alternatives is looked at no further than its second one.
            if (kept == 0) return false;
        }
        for (common.items) |text| try out.append(b.arena, try tree.clone(b.programs.parse, asked[0].get(text).?));
        var rest: ?*Node = null;
        for (asked) |*own| {
            for (common.items) |text| _ = own.orderedRemove(text);
            var branch: ?*Node = null;
            for (own.values()) |one| branch = try tree.both(b.programs.parse, branch, one);
            // `(a AND x) OR a` holds wherever `a` does. But a column in `x` that doesn't exist is an error all the same, and
            // so is a row on which `x` fails. So all of it stays.
            rest = try tree.either(b.programs.parse, rest, branch orelse {
                try out.append(b.arena, node);
                return true;
            });
        }
        try out.append(b.arena, rest.?);
        return true;
    }
};

/// While a group's expressions are rewritten, its slots are told apart from its input's by this offset.
const grouped_slot = 1 << 20;

/// An OVER clause without a frame of its own. The parser writes the one that is meant out in full.
const Aggregate = struct {
    kind: @FieldType(c.Call, "kind"),
    arg: ?*Node,
    arg2: ?*Node = null,
    filter: ?*Node = null,
    distinct: bool = false,
    boolean_only: bool = false,
    param: f64 = 0,
    sep: []const u8 = ",",
};

const AggEntry = struct {
    kind: @FieldType(c.Call, "kind"),
    boolean_only: bool = false,
    is_median: bool = false,
};

/// Every aggregate function by name. Null for those that no step computes yet.
const aggregates = std.StaticStringMapWithEql(?AggEntry, std.static_string_map.eqlAsciiIgnoreCase).initComptime(.{
    .{ "count", AggEntry{ .kind = .count } },
    .{ "sum", AggEntry{ .kind = .sum } },
    .{ "min", AggEntry{ .kind = .min } },
    .{ "max", AggEntry{ .kind = .max } },
    .{ "avg", AggEntry{ .kind = .avg } },
    .{ "bool_and", AggEntry{ .kind = .min, .boolean_only = true } },
    .{ "bool_or", AggEntry{ .kind = .max, .boolean_only = true } },
    .{ "avg_state", AggEntry{ .kind = .avg } },
    .{ "var_samp", AggEntry{ .kind = .var_samp } },
    .{ "var_pop", AggEntry{ .kind = .var_pop } },
    .{ "variance", AggEntry{ .kind = .var_samp } },
    .{ "stddev", AggEntry{ .kind = .stddev_samp } },
    .{ "stddev_samp", AggEntry{ .kind = .stddev_samp } },
    .{ "stddev_pop", AggEntry{ .kind = .stddev_pop } },
    .{ "approx_count_distinct", AggEntry{ .kind = .approx_count_distinct } },
    .{ "median", AggEntry{ .kind = .quantile_cont, .is_median = true } },
    .{ "quantile_cont", AggEntry{ .kind = .quantile_cont } },
    .{ "string_agg", AggEntry{ .kind = .string_agg } },
    .{ "group_concat", AggEntry{ .kind = .string_agg } },
    .{ "listagg", AggEntry{ .kind = .string_agg } },
    .{ "arg_max", AggEntry{ .kind = .arg_max } },
    .{ "argmax", AggEntry{ .kind = .arg_max } },
    .{ "max_by", AggEntry{ .kind = .arg_max } },
    .{ "arg_min", AggEntry{ .kind = .arg_min } },
    .{ "argmin", AggEntry{ .kind = .arg_min } },
    .{ "min_by", AggEntry{ .kind = .arg_min } },
});

/// Whether it is a call of an aggregate, and not over a window.
pub fn isAggregate(node: *const Node) bool {
    return node.kind == lp.LP_EXPR_FUNCTION and node.u.function.over == null and
        aggregates.get(std.mem.span(node.u.function.name)) != null;
}

const clock_names = .{ .time = "TIME", .timestamp = "TIMESTAMP" };

/// What a file's column is, in a sentence about two files. Times have their unit there, as nothing else may tell them apart.
fn storedAs(meaning: c.Meaning) diag_mod.Text {
    return .of(switch (meaning) {
        .int96 => "INT96 TIMESTAMP",
        inline .time, .timestamp => |clock, tag| switch (clock.unit) {
            inline else => |unit| if (clock.utc)
                comptime (@field(clock_names, @tagName(tag)) ++ " (" ++ @tagName(unit) ++ "econds, UTC)")
            else
                comptime (@field(clock_names, @tagName(tag)) ++ " (" ++ @tagName(unit) ++ "econds)"),
        },
        else => {
            var out: diag_mod.Text = .{};
            why.appendType(&out, meaning);
            return out;
        },
    });
}

test storedAs {
    const t = std.testing;
    try t.expectEqualStrings("TIMESTAMP (microseconds, UTC)", storedAs(.{ .timestamp = .{ .unit = .micros } }).get());
    try t.expectEqualStrings("TIMESTAMP (nanoseconds)", storedAs(.{ .timestamp = .{ .unit = .nanos, .utc = false } }).get());
    try t.expectEqualStrings("TIME (milliseconds)", storedAs(.{ .time = .{ .unit = .millis, .utc = false } }).get());
    try t.expectEqualStrings("INT96 TIMESTAMP", storedAs(.int96).get());
    try t.expectEqualStrings("SMALLINT", storedAs(.int16).get());
    try t.expectEqualStrings("DECIMAL(38,2)", storedAs(.{ .decimal = .{ .precision = 38, .scale = 2 } }).get());
}

/// Two files have no one type for this column. It says why only where their two types show it: a third file or a CSV
/// file, whose types stay as they were inferred, also keeps apart what would fit together.
fn disagree(diag: ?*Diag, name: []const u8, paths: []const []const u8, conflict: c.Source.Conflict) error{SchemaMismatch} {
    const x, const y = .{ conflict.type, conflict.other_type };
    if (paths.len > conflict.other) Diag.disagree(diag, name, paths[0], paths[conflict.other], .{ .column_types = .{
        .first_input = "",
        .first_type = if (conflict.first_label) |s| .of(s) else storedAs(x),
        .other_type = if (conflict.other_label) |s| .of(s) else storedAs(y),
        .why = if ((x == .time and y == .time) or conflict.first_label != null or conflict.other_label != null or
            x == .float_list or y == .float_list)
            .times
        else if (isExact(x) and isExact(y) and commonMeaning(x, y) == null)
            .too_many_digits
        else
            .types,
    } }) else Diag.setColumn(diag, name);
    return error.SchemaMismatch;
}

const interval_hint = @import("../../core/expr/ast.zig").Comparand.interval_hint;
const list_hint = @import("../../core/expr/ast.zig").Comparand.list_hint;
const number_hint = "CAST the text to a number";

fn setTypeMismatch(diag: ?*Diag, func_name: []const u8, arg: c.Meaning, hint: []const u8) void {
    setTypesMismatch(diag, func_name, arg, null, hint);
}

fn setTypesMismatch(diag: ?*Diag, func_name: []const u8, arg: c.Meaning, val: ?c.Meaning, hint: []const u8) void {
    const d = diag orelse return;
    var what = diag_mod.Text.of(func_name);
    what.append("(");
    why.appendType(&what, arg);
    if (val) |second| {
        what.append(", ");
        why.appendType(&what, second);
    }
    what.append(")");
    d.detail = .{ .type_mismatch = .{ .what = what, .hint = hint } };
}

fn setBoolAggMismatch(diag: ?*Diag, func_name: []const u8, arg: c.Meaning) void {
    setTypeMismatch(diag, func_name, arg, "bool_and and bool_or take a BOOLEAN");
}

fn setIntervalMismatch(diag: ?*Diag, func_name: []const u8, arg: c.Meaning) void {
    setTypeMismatch(diag, func_name, arg, if (arg == .float_list) list_hint else interval_hint);
}

fn extractQuantileQ(node: *const Node) ?f64 {
    var sign: f64 = 1.0;
    var cur = node;
    if (cur.kind == lp.LP_EXPR_UNARY_OP) {
        switch (cur.u.unary.op) {
            lp.LP_UOP_MINUS => sign = -1.0,
            lp.LP_UOP_PLUS => {},
            else => return null,
        }
        cur = cur.u.unary.operand;
    }
    const mag: f64 = switch (cur.kind) {
        lp.LP_EXPR_LITERAL_INT, lp.LP_EXPR_LITERAL_FLOAT => std.fmt.parseFloat(f64, std.mem.span(cur.u.literal.value)) catch return null,
        else => return null,
    };
    return sign * mag;
}

const AggRefusal = struct {
    func: enum { arg_minmax, approx_count_distinct, quantile, string_agg, variance },
    role: enum { arg, val, either },
    kind: enum { interval, int96, boolean, decimal, uint64, computed_float, non_column, time, uuid, null_only, float32_any, temporal, bytes_any, not_text_or_binary },
    err: enum { interval_mismatch, int96_mismatch, unsupported_agg },
};

/// The types that these aggregates refuse. The first entry that fits decides the error.
/// For `approx_count_distinct`, `.interval` precedes `.non_column` so non-column INTERVAL expressions report TypeMismatch.
const agg_type_refusals = [_]AggRefusal{
    .{ .func = .arg_minmax, .role = .either, .kind = .interval, .err = .interval_mismatch },
    .{ .func = .arg_minmax, .role = .arg, .kind = .int96, .err = .int96_mismatch },
    .{ .func = .arg_minmax, .role = .either, .kind = .boolean, .err = .unsupported_agg },
    .{ .func = .arg_minmax, .role = .arg, .kind = .decimal, .err = .unsupported_agg },
    .{ .func = .arg_minmax, .role = .arg, .kind = .uint64, .err = .unsupported_agg },
    .{ .func = .arg_minmax, .role = .arg, .kind = .computed_float, .err = .unsupported_agg },
    .{ .func = .approx_count_distinct, .role = .arg, .kind = .interval, .err = .interval_mismatch },
    .{ .func = .approx_count_distinct, .role = .arg, .kind = .non_column, .err = .unsupported_agg },
    .{ .func = .approx_count_distinct, .role = .arg, .kind = .time, .err = .unsupported_agg },
    .{ .func = .approx_count_distinct, .role = .arg, .kind = .uuid, .err = .unsupported_agg },
    .{ .func = .approx_count_distinct, .role = .arg, .kind = .null_only, .err = .unsupported_agg },
    .{ .func = .quantile, .role = .arg, .kind = .interval, .err = .interval_mismatch },
    .{ .func = .quantile, .role = .arg, .kind = .int96, .err = .int96_mismatch },
    .{ .func = .quantile, .role = .arg, .kind = .float32_any, .err = .unsupported_agg },
    .{ .func = .quantile, .role = .arg, .kind = .decimal, .err = .unsupported_agg },
    .{ .func = .quantile, .role = .arg, .kind = .temporal, .err = .unsupported_agg },
    .{ .func = .quantile, .role = .arg, .kind = .boolean, .err = .unsupported_agg },
    .{ .func = .quantile, .role = .arg, .kind = .bytes_any, .err = .unsupported_agg },
    .{ .func = .string_agg, .role = .arg, .kind = .interval, .err = .interval_mismatch },
    .{ .func = .string_agg, .role = .arg, .kind = .int96, .err = .int96_mismatch },
    .{ .func = .string_agg, .role = .arg, .kind = .uuid, .err = .unsupported_agg },
    .{ .func = .string_agg, .role = .arg, .kind = .not_text_or_binary, .err = .unsupported_agg },
    .{ .func = .variance, .role = .arg, .kind = .interval, .err = .interval_mismatch },
    .{ .func = .variance, .role = .arg, .kind = .int96, .err = .int96_mismatch },
    .{ .func = .variance, .role = .arg, .kind = .temporal, .err = .unsupported_agg },
    .{ .func = .variance, .role = .arg, .kind = .boolean, .err = .unsupported_agg },
    .{ .func = .variance, .role = .arg, .kind = .bytes_any, .err = .unsupported_agg },
};

fn matchesAggRefusal(kind: @FieldType(AggRefusal, "kind"), prog: programs_mod.Program) bool {
    const m = prog.field.meaning;
    return switch (kind) {
        .interval => m.isOpaque(),
        .int96 => m == .int96,
        .boolean => m == .boolean,
        .decimal => m == .decimal,
        .uint64 => m == .int and !m.int.signed and m.int.bits == 64,
        .computed_float => prog.does == .value and prog.does.value.involvesFloat(),
        .non_column => prog.does != .column,
        .time => m == .time,
        .uuid => m == .uuid,
        .null_only => m == .null_only,
        .float32_any => m.eql(.float32) or (prog.does == .value and prog.does.value.involvesFloat()),
        .temporal => m == .date or m == .time or m == .timestamp,
        .bytes_any => m.isTextOrBytes() or m == .uuid,
        .not_text_or_binary => !m.isTextOrBytes(),
    };
}

/// What to write instead, where something helps.
fn hintFor(kind: @FieldType(AggRefusal, "kind"), arg: c.Meaning) []const u8 {
    return switch (kind) {
        .non_column => "it takes a column, not an expression",
        .decimal => "CAST the DECIMAL to DOUBLE",
        .computed_float, .float32_any => "CAST the FLOAT to DOUBLE",
        .bytes_any => if (arg.isText()) number_hint else "",
        // UBIGINT has no CAST to VARCHAR yet.
        .not_text_or_binary => if (!arg.eql(.uint64)) "CAST the value to VARCHAR" else "",
        else => "",
    };
}

fn checkAggTypes(
    diag: ?*Diag,
    fn_name: []const u8,
    func: @FieldType(AggRefusal, "func"),
    arg_prog: programs_mod.Program,
    val_prog: ?programs_mod.Program,
) error{ TypeMismatch, UnsupportedAggType }!void {
    const m_arg = arg_prog.field.meaning;
    const m_val: ?c.Meaning = if (val_prog) |vp| vp.field.meaning else null;
    for (agg_type_refusals) |rule| {
        if (rule.func != func) continue;
        const hit = switch (rule.role) {
            .arg => matchesAggRefusal(rule.kind, arg_prog),
            .val => if (val_prog) |vp| matchesAggRefusal(rule.kind, vp) else false,
            .either => matchesAggRefusal(rule.kind, arg_prog) or if (val_prog) |vp| matchesAggRefusal(rule.kind, vp) else false,
        };
        if (!hit) continue;
        switch (rule.err) {
            .interval_mismatch => {
                const hint = if (m_arg == .float_list or (m_val != null and m_val.? == .float_list))
                    list_hint
                else
                    interval_hint;
                setTypesMismatch(diag, fn_name, m_arg, m_val, hint);
                return error.TypeMismatch;
            },
            .int96_mismatch => {
                setTypeMismatch(diag, fn_name, m_arg, "not supported for these types");
                return error.TypeMismatch;
            },
            .unsupported_agg => {
                setTypesMismatch(diag, fn_name, m_arg, m_val, hintFor(rule.kind, m_arg));
                return error.UnsupportedAggType;
            },
        }
    }
}

fn notANumber(diag: ?*Diag, fn_name: []const u8, arg: c.Meaning) error{UnsupportedAggType} {
    setTypeMismatch(diag, fn_name, arg, if (arg.isText()) number_hint else "");
    return error.UnsupportedAggType;
}

fn sumMeaning(arg: c.Meaning, rules: Programs.Rules, diag: ?*Diag) error{ TypeMismatch, UnsupportedAggType }!c.Meaning {
    return switch (arg) {
        .int, .boolean => c.Meaning.int128,
        .float => c.Meaning.float64,
        .decimal => |d| .{ .decimal = .{ .precision = 38, .scale = d.scale } },
        .date, .time, .timestamp, .int96 => if (rules.temporalSumAvgRaw())
            c.Meaning.int128
        else {
            setTypeMismatch(diag, "sum", arg, "not supported for these types");
            return error.TypeMismatch;
        },
        .interval, .float_list => {
            setIntervalMismatch(diag, "sum", arg);
            return error.TypeMismatch;
        },
        else => return notANumber(diag, "sum", arg),
    };
}

fn avgMeaning(arg: c.Meaning, rules: Programs.Rules, diag: ?*Diag) error{ TypeMismatch, UnsupportedAggType }!c.Meaning {
    return switch (arg) {
        .int, .boolean => c.Meaning.float64,
        .float => c.Meaning.float64,
        .decimal => |d| blk: {
            const grow: u8 = @min(4, 38 - d.precision);
            break :blk .{ .decimal = .{ .precision = d.precision + grow, .scale = d.scale + @as(i8, @intCast(grow)) } };
        },
        .date, .time, .timestamp, .int96 => if (rules.temporalSumAvgRaw())
            c.Meaning.float64
        else {
            setTypeMismatch(diag, "avg", arg, "not supported for these types");
            return error.TypeMismatch;
        },
        .interval, .float_list => {
            setIntervalMismatch(diag, "avg", arg);
            return error.TypeMismatch;
        },
        else => return notANumber(diag, "avg", arg),
    };
}

/// Digits before and after the point.
const Digits = struct {
    whole: u8,
    scale: i8,

    fn of(m: c.Meaning) Digits {
        return switch (m) {
            .int => |i| .{ .scale = 0, .whole = switch (i.bits) {
                8 => 3,
                16 => 5,
                32 => 10,
                64 => if (i.signed) 19 else 20,
                else => 38,
            } },
            .decimal => |d| .{ .scale = d.scale, .whole = d.precision - @as(u8, @intCast(d.scale)) },
            else => unreachable,
        };
    }
};

/// Signed integer results up to 64 bits widen to BIGINT across set operations (`docs/capabilities.md`), keeping INT128 separate.
fn setOpNormalizeInt(m: c.Meaning) c.Meaning {
    return if (m == .int and m.int.signed and m.int.bits <= 64) c.Meaning.int64 else m;
}

/// Types a bare SQL `NULL` literal adopts across `UNION ALL`.
fn setOpTakesNullLiteral(m: c.Meaning) bool {
    return switch (m) {
        .int => |i| i.signed,
        .float => |f| f == .f64,
        .decimal, .text, .boolean, .date => true,
        .timestamp => |t| !t.utc and t.unit == .micros,
        else => false,
    };
}

/// Strict set-operation type unification for non-bare-NULL branches.
/// Unlike `commonMeaning` (joins), normalizes signed INT8..64 to BIGINT and refuses FLOAT/DOUBLE, differing DECIMALs,
/// INT/DECIMAL, unsigned/signed, differing unsigned widths, and text/JSON.
fn setOpCommonMeaning(a: c.Meaning, b: c.Meaning) ?c.Meaning {
    const na = setOpNormalizeInt(a);
    const nb = setOpNormalizeInt(b);
    if (na.eql(nb)) return na;
    if (na == .int and nb == .int and na.int.signed and nb.int.signed) {
        return if (na.int.bits >= nb.int.bits) na else nb;
    }
    if (na == .int and na.int.signed and nb.eql(c.Meaning.float64)) return c.Meaning.float64;
    if (nb == .int and nb.int.signed and na.eql(c.Meaning.float64)) return c.Meaning.float64;
    return null;
}

fn isExact(m: c.Meaning) bool {
    return m == .int or m == .decimal;
}

fn isBytes(m: c.Meaning) bool {
    return m == .text or m == .binary;
}

/// The type two columns are compared or combined as, null where we have none. `Programs.coerce` takes them there.
fn commonMeaning(a: c.Meaning, b: c.Meaning) ?c.Meaning {
    if (a.eql(b)) return a;
    if (a == .int and b == .int) {
        if (a.int.signed == b.int.signed) return if (a.int.bits > b.int.bits) a else b;
        const signed, const unsigned = if (a.int.signed) .{ a.int, b.int } else .{ b.int, a.int };
        return if (signed.bits > 64 or unsigned.bits == 64) c.Meaning.int128 else c.Meaning.int64;
    }
    if (isExact(a) and isExact(b)) {
        const x: Digits = .of(a);
        const y: Digits = .of(b);
        const scale = @max(x.scale, y.scale);
        const precision = @max(x.whole, y.whole) + @as(u8, @intCast(scale));
        return if (precision > 38) null else .{ .decimal = .{ .precision = precision, .scale = scale } };
    }
    if (a != .float and b != .float) return null;
    const float, const other = if (a == .float) .{ a.float, b } else .{ b.float, a };
    return switch (other) {
        .float => |f| if (float == .f64 or f == .f64) c.Meaning.float64 else c.Meaning.float32,
        // An integer is rounded to the FLOAT it is compared with, as a condition does it and as DuckDB does.
        .int => if (float == .f64) c.Meaning.float64 else c.Meaning.float32,
        // Engines differ in how they round a DECIMAL to a FLOAT, so only a DOUBLE takes one.
        .decimal => if (float == .f64) c.Meaning.float64 else null,
        else => null,
    };
}
