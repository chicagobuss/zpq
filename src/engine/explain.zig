//! A query as text: what it means, and how it will run.

const std = @import("std");
const c = @import("contract.zig");
const Programs = @import("meaning/programs.zig").Programs;

/// What a step does, to go on from "while".
pub fn doing(op: c.Step.Op) []const u8 {
    return switch (op) {
        .read => "reading",
        .rows => "working out expressions",
        .group => |plan| if (plan.keys.len == 0) "aggregating" else "grouping",
        .regroup => |plan| if (plan.keys.len == 0) "aggregating" else "grouping",
        .cells => "grouping",
        .keys, .build => "making the table of a join",
        .probe, .marks => "joining",
        .sort => "sorting",
        .window => "computing window functions",
        .limit => "putting the rows in order",
        .scalar => "evaluating a scalar subquery",
    };
}

/// A number of bytes for people: 5.85 GiB, 1.5 KiB, 64 MiB.
const Size = struct {
    bytes: u64,

    pub fn format(size: Size, out: *std.Io.Writer) std.Io.Writer.Error!void {
        const units = [_][]const u8{ "B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB" };
        var n: f64 = @floatFromInt(size.bytes);
        var unit: usize = 0;
        while (n >= 1024) : (unit += 1) n /= 1024;
        var buffer: [16]u8 = undefined;
        const digits = std.fmt.bufPrint(&buffer, "{d:.2}", .{n}) catch unreachable;
        try out.print("{s} {s}", .{ std.mem.trimEnd(u8, std.mem.trimEnd(u8, digits, "0"), "."), units[unit] });
    }
};

test "Size: two decimals at most, and none that are zero" {
    for ([_]struct { u64, []const u8 }{
        .{ 0, "0 B" },               .{ 700, "700 B" },                   .{ 1024, "1 KiB" },
        .{ 1536, "1.5 KiB" },        .{ 100 << 20, "100 MiB" },           .{ 6283519584, "5.85 GiB" },
        .{ (1 << 20) + 1, "1 MiB" }, .{ std.math.maxInt(u64), "16 EiB" },
    }) |case| {
        var buffer: [32]u8 = undefined;
        try std.testing.expectEqualStrings(case[1], try std.fmt.bufPrint(&buffer, "{f}", .{Size{ .bytes = case[0] }}));
    }
}

pub const Explain = struct {
    out: *std.Io.Writer,
    programs: *const Programs,
    /// What the query keeps from first to last, which every attempt has to do without.
    held: ?usize = null,

    /// All of it as one JSON object. The names of its fields stay, but what the lines of the plan say is for people.
    pub fn json(e: Explain, allocator: std.mem.Allocator, p: c.Plan) !void {
        var lines: std.Io.Writer.Allocating = .init(allocator);
        defer lines.deinit();
        const same: Explain = .{ .out = &lines.writer, .programs = e.programs, .held = e.held };
        try same.meaning(p.bound.*);
        try same.planned(p);
        const first = &p.attempts[0];
        var out: std.json.Stringify = .{ .writer = e.out };
        try out.beginObject();
        inline for (.{
            .{ "ok", true },
            .{ "explain", true },
            .{ "workers", first.workers },
            .{ "max_memory", if (first.budget.peak == std.math.maxInt(usize)) null else @as(?usize, first.budget.peak) },
        }) |field| {
            try out.objectField(field[0]);
            try out.write(field[1]);
        }
        try out.objectField("plan");
        try out.beginArray();
        var each = std.mem.splitScalar(u8, std.mem.trimEnd(u8, lines.written(), "\n"), '\n');
        while (each.next()) |line| try out.write(line);
        try out.endArray();
        try out.endObject();
        try e.out.writeAll("\n");
    }

    pub fn meaning(e: Explain, b: c.Bound) !void {
        for (b.relations, 0..) |relation, id| {
            try e.out.print("{d}: ", .{id});
            for (relation.inputs, 0..) |input, i| try e.out.print("{s}{d}", .{ if (i > 0) ", " else "", input.index() });
            if (relation.inputs.len > 0) try e.out.writeAll(" -> ");
            switch (relation.does) {
                .source => |source| {
                    try e.out.print("{s} (", .{b.sources[source.id.index()].name});
                    for (relation.schema, 0..) |field, i| try e.out.print("{s}{s}", .{ if (i > 0) ", " else "", field.name });
                    try e.out.writeAll(")");
                },
                .rows => |plan| try e.rows(plan),
                .group => |plan| try e.group(plan.keys, plan.calls),
                .regroup => |plan| try e.regroup(relation.schema[0..plan.keys.len]),
                .join => |plan| {
                    try e.join(plan.kind, plan.left_keys, plan.right_keys, plan.residual);
                    if (plan.once) try e.out.writeAll("; each key has to be there once");
                    if (plan.instead) |left| try e.out.print("; holds at most {d} rows of the largest table and " ++
                        "reads at least {d}, since nobody can see their order", .{ left.largest, left.read });
                },
                .window => |asked| try e.window(asked, relation.schema),
                .sort => |plan| try e.sort(plan),
                .union_all => try e.out.writeAll("union all"),
            }
            try e.out.writeAll("\n");
        }
        for (b.scalars, 0..) |sc, i| {
            try e.out.print("scalar {d}: {d} ({s})\n", .{ i, sc.relation.index(), sc.field.name });
        }
        if (b.quicker) |root| try e.out.print("quicker: {d}, if there are no two rows with one key where that says so\n", .{root.index()});
        if (b.on_pairs) |form| {
            try e.out.print("on pairs: {d}, if something can't be worked out for some row\n", .{form.root.index()});
        }
    }

    pub fn planned(e: Explain, p: c.Plan) !void {
        for (p.attempts, 0..) |attempt, n| {
            const like = repeats(p, n);
            try e.out.print("attempt {d}: ", .{n});
            if (like) |other| try e.out.print("as attempt {d} with the smallest sizes, ", .{other});
            if (like == null and attempt.reads_again) {
                if (attempt.budget.fixed) try e.out.writeAll("with the smallest sizes, ");
                try e.out.writeAll("reads again what it can, ");
            }
            if (attempt.budget.fixed) for (attempt.steps) |some| {
                if (some.op != .group or some.op.group.values_within.len == 0) continue;
                try e.out.writeAll("with bits for DISTINCT values, ");
                break;
            };
            if (attempt.budget.fixed) for (attempt.steps) |some| {
                if (some.op != .read or some.op.read.window.jobs == 0) continue;
                try e.out.writeAll("reading ahead, ");
                break;
            };
            try e.out.print("{d} worker{s}, ", .{ attempt.workers, if (attempt.workers == 1) "" else "s" });
            if (attempt.budget.peak == std.math.maxInt(usize))
                try e.out.writeAll("no memory limit")
            else
                try e.out.print("{f} in all", .{Size{ .bytes = attempt.budget.peak }});
            for (attempt.edges, 0..) |edge, i| {
                const second = i > 0 and attempt.edges[i - 1].reason == edge.reason;
                try e.out.print(", {s} attempt {d} if {s}", .{ if (second) "or" else "then", edge.target, switch (edge.reason) {
                    .capacity => if (!second)
                        "memory runs out"
                    else if (p.attempts[attempt.edges[i - 1].target].reads_again)
                        "nothing may be read again"
                    else
                        "rows are out by then",
                    .proof => "the quick way turns out not to be allowed",
                    .fault => "something can't be worked out for some row",
                } });
            }
            try e.out.writeAll("\n");
            if (like != null) continue;
            for (attempt.phases, 0..) |phase, i| {
                try e.out.print("  phase {d}", .{i});
                if (phase.workers < attempt.workers) {
                    try e.out.print(", {d} worker{s}", .{ phase.workers, if (phase.workers == 1) "" else "s" });
                    const again = for (phase.arms) |arm| {
                        if (attempt.steps[arm.read.index()].op != .read) break true;
                    } else attempt.steps[phase.into.index()].op == .regroup;
                    if (again) try e.out.writeAll(" or more, as what it reads is worth");
                }
                try e.out.writeAll("\n");
                for (phase.arms) |arm| {
                    try e.step(p, attempt, arm.read, true);
                    for (arm.steps) |id| try e.step(p, attempt, id, false);
                    for (arm.instead, 0..) |other, n_| {
                        try e.out.writeAll(if (n_ == 0) "    joins, if some have several rows for each key: with " else ", or with ");
                        var before: []const u8 = "";
                        for (other.steps) |id| if (attempt.steps[id.index()].op == .probe) {
                            try e.out.print("{s}[{d}]", .{ before, attempt.steps[id.index()].op.probe.held().index() });
                            before = ", ";
                        };
                        if (n_ + 1 == arm.instead.len) try e.out.writeAll("\n");
                    }
                }
                if (phase.arms.len == 0 and attempt.steps[phase.into.index()].op != .regroup) try e.out.writeAll("    nothing to read\n");
                try e.out.writeAll("    =>");
                try e.step(p, attempt, phase.into, false);
            }
        }
        if (e.held) |held| try e.out.print("{f} of memory hold the meaning, these plans and the footers of the files\n", .{Size{ .bytes = held }});
    }

    /// The attempt that this one repeats with fixed sizes. All that do so stand after the others, in the same order.
    fn repeats(p: c.Plan, n: usize) ?usize {
        if (!p.attempts[n].budget.fixed) return null;
        for (p.attempts[0..n], 0..) |one, i| {
            if (one.budget.fixed or one.reads_again != p.attempts[n].reads_again) continue;
            if (one.on_pairs == p.attempts[n].on_pairs and alike(one, p.attempts[n])) return i;
        }
        return null;
    }

    /// Whether two attempts have the same kinds of steps to end their phases with.
    fn alike(one: c.Attempt, other: c.Attempt) bool {
        if (one.phases.len != other.phases.len) return false;
        return for (one.phases, other.phases) |phase, same| {
            const x = one.steps[phase.into.index()].op;
            const y = other.steps[same.into.index()].op;
            if (std.meta.activeTag(x) != std.meta.activeTag(y)) break false;
            if (x == .group and std.meta.activeTag(x.group.loop) != std.meta.activeTag(y.group.loop)) break false;
        } else true;
    }

    fn step(e: Explain, p: c.Plan, attempt: c.Attempt, id: c.StepId, from: bool) !void {
        const one = attempt.steps[id.index()];
        try e.out.print("{s}[{d}] ", .{ if (from) "    from " else "    ", id.index() });
        switch (one.op) {
            .read => |read| {
                const source = p.bound.sources[read.source.index()];
                try e.out.print("{s} (", .{source.name});
                var before: []const u8 = "";
                for (read.columns) |slot| {
                    const own = slot.physical() orelse {
                        try e.out.print("{s}which row it is", .{before});
                        before = ", ";
                        continue;
                    };
                    if (std.mem.indexOfScalar(c.ColumnId, read.unread, own.id) != null) continue;
                    try e.out.print("{s}{s}{s}", .{
                        before,
                        switch (own.wants) {
                            .value => "",
                            .presence => "nulls of ",
                            .group => "group of ",
                        },
                        source.schema[own.id.index()].name,
                    });
                    before = ", ";
                }
                try e.out.writeAll(")");
                if (read.mode != .decoded) try e.out.print(" as {s}", .{@tagName(read.mode)});
                if (read.first_rows) |rows_| switch (rows_) {
                    .about => |n| try e.out.print(", about the first {d} rows", .{n}),
                    .exact => |n| try e.out.print(", first {d} rows", .{n}),
                };
                for (read.cuts) |cut| try e.leftOut(source, cut);
                if (read.best_first) |by| try e.out.print("; {s} {s} first{s}", .{
                    if (by.direction == .asc) "smallest" else "largest",
                    source.schema[by.column.index()].name,
                    if (by.nulls == .first) ", after null" else "",
                });
                if (read.filter) |filter| if (filter.implied) try e.out.writeAll("; the filter asks no more than this");
                for (read.tests) |ask| try e.out.print("; may ask for the keys of [{d}] itself", .{ask.step.index()});
            },
            else => if (from) try e.out.writeAll("what it holds") else switch (one.op) {
                .read => unreachable,
                .rows => |rows_plan| try e.rows(rows_plan),
                .group => |g| {
                    try e.group(g.keys, g.totals);
                    switch (g.loop) {
                        .candidates => |wanted| try e.out.print(", only candidates for the {d} largest", .{wanted}),
                        .first => |first| switch (first.order) {
                            .appearance => try e.out.print(", only the first {d} to appear", .{first.wanted}),
                            .by_value => |by| try e.out.print(", only the {s} {d}{s}", .{
                                if (by.direction == .asc) "smallest" else "largest",
                                first.wanted,
                                if (by.nulls == .first) ", null before them" else "",
                            }),
                        },
                        else => try e.out.print(", {s} loop", .{@tagName(g.loop)}),
                    }
                    try e.out.writeAll(switch (g.order) {
                        .appearance => "",
                        .kept => ", in the order they are made",
                        .told => ", in any order and with their places",
                        .any => ", in any order",
                    });
                    if (g.numbers) |its| try e.out.print(", a bit for each from {d} to {d}", .{ its.span.lo, its.span.hi });
                    if (g.few != null) try e.out.writeAll(", unless there are so many that it is quicker to read twice");
                    if (g.only) |only| try e.out.print(", only what can be of the {d} largest by [{d}]{s}", .{
                        only.wanted, only.cells.step.index(),
                        switch (only.ties) {
                            .open => "",
                            .by_position => ", and of equal ones the first",
                        },
                    });
                    if (g.enough) |enough| {
                        for (enough.keys, 0..) |key, i| try e.out.print("{s}{s}", .{ if (i > 0) ", " else "; ", e.text(g.keys[key]) });
                        try e.out.writeAll(if (enough.keys.len == 1) " is enough" else " are enough");
                        for (enough.once, 0..) |table, i| try e.out.print("{s}[{d}]", .{ if (i > 0) ", " else " if each key is there once in ", table.step.index() });
                    }
                },
                .regroup => |plan| {
                    try e.regroup(one.schema[0..plan.keys.len]);
                    try e.out.print(" of the groups in [{d}]", .{plan.groups.step.index()});
                },
                .keys => |plan| {
                    try e.out.writeAll("which ");
                    try e.list(plan.keys);
                    try e.out.writeAll(" there are");
                    if (plan.span) |span| try e.out.print(", a bit for each from {d} to {d}", .{ span.lo, span.hi });
                },
                .cells => |plan| {
                    try e.out.writeAll(switch (plan.how) {
                        .in_cells => "about how many rows there are of each ",
                        .written => "how many rows there are of each ",
                    });
                    try e.list(plan.keys);
                    if (plan.how == .in_cells) try e.out.print(", in at most {f}", .{Size{ .bytes = plan.how.in_cells }});
                    if (plan.can_fail.len > 0) {
                        try e.out.writeAll(", unless a row fails in ");
                        try e.list(plan.can_fail);
                    }
                },
                .build => |build| {
                    try e.out.writeAll("table of ");
                    try e.list(build.keys);
                    for (build.holds, 0..) |slot, i| {
                        try e.out.print("{s}{s}", .{ if (i > 0) ", " else " with ", one.schema[slot].name });
                    }
                    if (build.once or build.unique) try e.out.writeAll("; each key has to be there once");
                    if (build.most.rows) |n| try e.out.print("; at most {d} rows", .{n});
                    if (build.most.share) |share| try e.out.print("; with {d} rows no more than {d} of {d}", .{ share.shown, share.part, share.of });
                    if (build.expects) |found| try e.out.print("; it has to have every row of [{d}]", .{found.step.index()});
                },
                .probe => |probe| {
                    const kind = switch (probe.does) {
                        .pair => |pair| if (pair.unmatched == .nulls) "left" else "inner",
                        inline .keep, .keep_if => |keep| switch (keep.when) {
                            .there => "semi",
                            .not_there => "anti",
                            .not_in => "not_in",
                        },
                    };
                    try e.out.print("{s} join with [{d}] on ", .{ kind, probe.held().index() });
                    try e.list(probe.keys);
                    if (probe.also()) |also| try e.out.print(" and {s}", .{e.text(also)});
                },
                .marks => |marks| if (marks.keys.len == 0) try e.out.print("the rows of [{d}]", .{marks.held.step.index()}) else {
                    try e.out.print("{s} the rows of [{d}] ", .{ switch (marks.does) {
                        .keep => |keep| if (keep.there) "semi join of" else "anti join of",
                        .count => "left join and count for",
                    }, marks.held.step.index() });
                    try e.out.writeAll("with what comes by, on ");
                    try e.list(marks.keys);
                    if (marks.also) |also| try e.out.print(" and {s}", .{e.text(also)});
                },
                .window => |window_plan| try e.window(window_plan.asked, one.schema),
                .sort => |sort_plan| try e.sort(sort_plan),
                .limit => |plan| try e.sort(.{ .limit = plan.limit, .offset = plan.offset }),
                .scalar => |sid| try e.out.print("scalar #{d}", .{sid.index()}),
            },
        }
        try e.out.writeAll("\n");
    }

    /// Something the reader can leave rows out by.
    fn leftOut(e: Explain, source: c.Source, one: c.Cut) !void {
        switch (one) {
            .keys_of => |keys_| try e.out.print(", {s} only as found in [{d}]", .{
                switch (keys_.at) {
                    .column => |id| source.schema[id.index()].name,
                    .position => "rows",
                },
                keys_.producer.index(),
            }),
            .positions => |all| try e.out.print(", only {d} rows by their place", .{all.len}),
            .scalar_cmp => |sc| try e.out.print(", {s} {s} scalar from [{d}]", .{
                source.schema[sc.column.index()].name,
                switch (sc.op) {
                    .eq => "=",
                    .ne => "!=",
                    .lt => "<",
                    .le => "<=",
                    .gt => ">",
                    .ge => ">=",
                },
                sc.producer.index(),
            }),
            .any => |branches| try e.out.print(", any of {d} branches", .{branches.len}),
            .column => |column| {
                const name = source.schema[column.id.index()].name;
                switch (column.set) {
                    .all => try e.out.print(", {s} is {s}null", .{ name, if (column.keep_null) "anything or " else "not " }),
                    .none => if (column.keep_null)
                        try e.out.print(", {s} is null", .{name})
                    else
                        try e.out.writeAll(", no row can pass"),
                    .membership => try e.out.print(", {s} one of a set", .{name}),
                    .keys => |keys_| switch (keys_) {
                        inline else => |all| if (all.len == 1)
                            try e.compared(name, "=", all[0])
                        else
                            try e.out.print(", {s} one of {d} values", .{ name, all.len }),
                    },
                    .range => |range| switch (range) {
                        inline else => |span| {
                            if (span.lower) |v| try e.compared(name, if (span.lower_inclusive) ">=" else ">", v);
                            if (span.upper) |v| try e.compared(name, if (span.upper_inclusive) "<=" else "<", v);
                        },
                    },
                }
            },
        }
    }

    fn compared(e: Explain, name: []const u8, sign: []const u8, v: anytype) !void {
        try e.out.print(", {s} {s} ", .{ name, sign });
        try switch (@TypeOf(v)) {
            c.Text => e.out.print("'{s}'", .{v}),
            bool => e.out.print("{}", .{v}),
            else => e.out.print("{d}", .{v}),
        };
    }

    fn rows(e: Explain, p: c.RowsPlan) !void {
        if (p.filter) |filter| try e.out.print("where {s}", .{e.text(filter)});
        if (p.filter == null and p.project == null) try e.out.writeAll("all rows");
        const proj = p.project orelse return;
        if (p.filter != null) try e.out.writeAll(" ");
        if (proj.len == 0) return e.out.writeAll("select ()");
        try e.out.writeAll("select ");
        try e.list(proj);
    }

    /// `calls`: what a query asks for, or the totals that a plan keeps to answer it.
    fn group(e: Explain, by: []const c.ProgramId, calls: anytype) !void {
        try e.out.writeAll("group");
        if (by.len > 0) try e.out.writeAll(" by ");
        try e.list(by);
        for (calls, 0..) |call, i| {
            const name = if (@TypeOf(call) == c.Call) @tagName(call.kind) else switch (call.keep) {
                .count => "count",
                .int, .wide, .double => "sum",
                .min_bool, .min_int, .min_wide, .min_double, .min_bytes => "min",
                .max_bool, .max_int, .max_wide, .max_double, .max_bytes => "max",
                .arg_min => "arg_min",
                .arg_max => "arg_max",
                .hll_bool, .hll_w32, .hll_w64, .hll_u64, .hll_ts_ms, .hll_w128, .hll_f32, .hll_f64, .hll_bytes => "approx_count_distinct",
                .quantile_int, .quantile_wide, .quantile_double => "quantile_cont",
                .text_list => "string_agg",
                .variance => "variance",
            };
            const is_distinct = if (@TypeOf(call) == c.Call) call.distinct else call.distinct != null;
            try e.out.print("{s}{s}({s}{s}", .{
                if (i > 0) ", " else ": ",
                name,
                if (is_distinct) "distinct " else "",
                if (call.arg) |arg| e.text(arg) else "*",
            });
            if (call.arg2) |arg2| try e.out.print(", {s}", .{e.text(arg2)});
            if (@TypeOf(call) == c.Call and call.kind == .quantile_cont) try e.out.print(", {d}", .{call.param});
            if (@TypeOf(call) == c.Call and call.kind == .string_agg) try e.out.print(", '{s}'", .{call.sep});
            try e.out.writeByte(')');
            if (call.filter) |filter| try e.out.print(" filter (where {s})", .{e.text(filter)});
        }
    }

    fn regroup(e: Explain, by: c.Schema) !void {
        try e.out.writeAll("regroup");
        for (by, 0..) |key, i| try e.out.print("{s}{s}", .{ if (i > 0) ", " else " by ", key.name });
    }

    fn join(e: Explain, kind: c.Join.Kind, left: []const c.ProgramId, right: []const c.ProgramId, residual: ?c.ProgramId) !void {
        try e.out.print("{s} join on ", .{@tagName(kind)});
        for (left, right, 0..) |l, r, i| try e.out.print("{s}{s} = {s}", .{ if (i > 0) " and " else "", e.text(l), e.text(r) });
        if (residual) |rest| try e.out.print("{s}{s}", .{ if (left.len > 0) " and " else "", e.text(rest) });
    }

    fn window(e: Explain, w: c.Windowing, schema: c.Schema) !void {
        for (w.calls, 0..) |call, i| {
            if (i > 0) try e.out.writeAll(", ");
            switch (call.what) {
                .row_number, .rank, .dense_rank, .percent_rank, .cume_dist => try e.out.writeAll(@tagName(call.what)),
                .ntile => |n| try e.out.print("ntile({d})", .{n}),
                .away => |away| {
                    try e.out.print("{s} {d} rows {s}", .{ e.text(away.arg), @abs(away.by), if (away.by < 0) "before" else "after" });
                    if (away.other) |other| try e.out.print(" or {s}", .{e.text(other)});
                },
                .nth => |nth| try e.out.print("{s} in row {d}{s}", .{ e.text(nth.arg), nth.n, if (nth.from_end) " from the end" else "" }),
                .total => |total| try e.out.print("{t}({s})", .{ total.kind, if (total.arg) |arg| e.text(arg) else "*" }),
            }
            const has_frame = call.what == .nth or call.what == .total;
            if (!has_frame or std.meta.eql(call.frame, c.WindowFrame.whole)) continue;
            try e.out.writeAll(if (call.frame.rows) " of rows from " else " of values from ");
            try e.bound(call.frame.start);
            try e.out.writeAll(" to ");
            try e.bound(call.frame.end);
        }
        try e.out.writeAll(" over");
        if (w.partition.len > 0) try e.out.writeAll(" partition by ");
        try e.list(w.partition);
        if (w.order.len > 0) try e.out.writeAll(" order by ");
        try e.keys(w.order);
        for (schema[0..w.kept.len], 0..) |field, i| try e.out.print("{s}{s}", .{ if (i > 0) ", " else "; keeps ", field.name });
    }

    fn bound(e: Explain, one: c.WindowFrame.End) !void {
        switch (one) {
            .edge, .here => try e.out.writeAll(@tagName(one)),
            .by => |n| try e.out.print("{d} {s}", .{ @abs(n), if (n < 0) "before" else "after" }),
            .to => |to| try e.out.writeAll(e.text(to.bound)),
        }
    }

    fn sort(e: Explain, p: c.SortPlan) !void {
        if (p.keys.len > 0) try e.out.writeAll("order by ") else try e.out.writeAll("in input order");
        try e.keys(p.keys);
        if (p.limit) |limit| try e.out.print(", limit {d}", .{limit});
        if (p.offset > 0) try e.out.print(", offset {d}", .{p.offset});
    }

    fn keys(e: Explain, all: []const c.SortKey) !void {
        for (all, 0..) |key, i| try e.out.print("{s}{s} {s} nulls {s}", .{
            if (i > 0) ", " else "",
            e.text(key.expr),
            @tagName(key.direction),
            @tagName(key.nulls),
        });
    }

    fn list(e: Explain, ids: []const c.ProgramId) !void {
        for (ids, 0..) |id, i| try e.out.print("{s}{s}", .{ if (i > 0) ", " else "", e.text(id) });
    }

    fn text(e: Explain, id: c.ProgramId) []const u8 {
        return e.programs.of(id).field.name;
    }
};
