//! The way in: SQL to an answer. Bind it, choose a plan, print the plan or run it.

const std = @import("std");
const c = @import("contract.zig");
const lp = @import("liteparser_c");
const Diag = @import("../core/diag.zig").Diag;
const ledger = @import("../core/ledger.zig");
const admit = @import("meaning/admit.zig");
const bind = @import("meaning/bind.zig");
const flags = @import("meaning/flags.zig");
pub const forms = @import("meaning/forms.zig");
const tree = @import("meaning/tree.zig");
const joins = @import("meaning/joins.zig");
const Programs = @import("meaning/programs.zig").Programs;
const choose = @import("choose.zig");
const drive = @import("drive.zig");
const read = @import("read.zig");
const work = @import("work.zig");
const explain = @import("explain.zig");

pub const contract = c;
pub const Admit = admit.Admit;
pub const FlagQuery = flags.FlagQuery;
pub const Explain = explain.Explain;
pub const Transport = read.Transport;
pub const MemoryFile = read.MemoryFile;
pub const jsonl = @import("output/jsonl.zig");
pub const json = @import("output/json.zig");
pub const csv = @import("output/csv.zig");
pub const parquet = @import("output/parquet.zig");

test {
    _ = json;
    _ = csv;
    _ = @import("meaning/eval_tile.zig");
    _ = @import("meaning/eval_table.zig");
    _ = @import("meaning/bound_expr.zig");
    _ = @import("meaning/eval_arith.zig");
    _ = @import("meaning/eval_shapes_tests.zig");
}

/// A query that is bound and planned, and can run as often as you like. It has to stay where it is.
pub const Query = struct {
    pub const Source = union(enum) {
        sql: []const u8,
        flags: FlagQuery,
        memory: struct { sql: []const u8, files: []const MemoryFile },
    };

    /// What it keeps from first to last counts towards its memory limit like everything else: its meaning, its plans
    /// and the footers of all its files, which can be larger than the rows at hand.
    held: ledger.SharedBudget,
    charged: ledger.Charged,
    /// What planning last asked for and didn't get.
    refused: ledger.Refusal,
    /// Bytes of the files that several looks at them want. They count too, and go when memory is needed.
    endings: read.Endings,
    arena: std.heap.ArenaAllocator,
    parse: *lp.arena_t,
    programs: Programs,
    bound: c.Bound,
    plan: c.Plan,
    answer: c.Schema,
    parquet_layout: parquet.Layout,
    transport: ?*Transport,

    /// `transport`: how to reach files that are not on this machine. `diag`: what an error was about.
    pub fn init(
        q: *Query,
        allocator: std.mem.Allocator,
        sql: []const u8,
        settings: choose.Settings,
        transport: ?*Transport,
        diag: ?*Diag,
    ) !void {
        return q.initSource(allocator, .{ .sql = sql }, null, settings, transport, diag);
    }

    /// Bind and plan a SQL query over caller-owned in-memory files (no local filesystem or network I/O). Their bytes
    /// must stay as they are until `deinit`.
    pub fn initMemory(
        q: *Query,
        allocator: std.mem.Allocator,
        sql: []const u8,
        files: []const MemoryFile,
        settings: choose.Settings,
        diag: ?*Diag,
    ) !void {
        return q.initSource(allocator, .{ .memory = .{ .sql = sql, .files = files } }, null, settings, null, diag);
    }

    pub fn initSource(
        q: *Query,
        allocator: std.mem.Allocator,
        source: Source,
        limit: ?usize,
        settings: choose.Settings,
        transport: ?*Transport,
        diag: ?*Diag,
    ) !void {
        q.held = .{ .limit = settings.memory orelse std.math.maxInt(usize) };
        q.refused = .{};
        q.charged = .{ .child = allocator, .budget = &q.held, .refusal_note = &q.refused, .maps_large = true };
        q.arena = .init(q.charged.allocator());
        errdefer q.arena.deinit();
        const arena = q.arena.allocator();
        q.endings = .init(allocator, &q.held, if (transport) |t| t.room else read.Endings.usual);
        errdefer q.endings.deinit();
        q.held.spare = q.endings.spare();
        q.parse = lp.arena_create_counted(16 * 1024, countBlock, &q.charged) orelse return error.OutOfMemory;
        errdefer lp.arena_destroy(q.parse);
        q.programs = .{ .arena = arena, .parse = q.parse, .diag = diag };
        q.transport = transport;
        q.prepare(source, limit, settings) catch |err| {
            const refusal = q.charged.refusal(err);
            if (refusal == error.ExceededMemoryBudget) if (q.refused.last) |at| Diag.set(diag, "", .{ .memory = .{
                .limit = q.held.limit,
                .held = at.held,
                .requested = at.requested,
                .doing = "planning",
            } });
            return refusal;
        };
    }

    fn prepare(q: *Query, source: Source, limit: ?usize, settings: choose.Settings) !void {
        const arena = q.arena.allocator();
        // What is given back before planning goes on counts too while it is there.
        const brief = q.charged.allocator();
        var chosen = settings;
        var files: Files = .{
            .transport = q.transport,
            .brief = brief,
            .endings = &q.endings,
            .diag = q.programs.diag,
        };
        switch (source) {
            .sql => |sql| {
                const root = try admit.parseOne(arena, q.parse, sql, settings.admit);
                if (limit) |lim| try tree.attachLimit(arena, q.parse, root, lim);
                q.bound = try bind.bindNode(arena, &q.programs, files.catalog(), root, null, settings.copies);
            },
            .flags => |fq_in| {
                var fq = fq_in;
                if (limit) |lim| {
                    if (fq.limit != null) return error.LimitConflict;
                    fq.limit = lim;
                }
                q.programs.rules = Programs.Rules.flags;
                const built = try flags.build(arena, q.parse, fq, q.programs.diag);
                files.inputs = fq.inputs;
                chosen.some_columns = built.column_set != null;
                q.bound = try bind.bindNode(arena, &q.programs, files.catalog(), built.node, built.column_set, settings.copies);
            },
            .memory => |m| {
                const root = try admit.parseOne(arena, q.parse, m.sql, settings.admit);
                if (limit) |lim| try tree.attachLimit(arena, q.parse, root, lim);
                files.memory = m.files;
                q.bound = try bind.bindNode(arena, &q.programs, files.catalog(), root, null, settings.copies);
            },
        }
        q.bound.sources = try learned(arena, brief, q.transport, &q.bound, q.programs.diag);
        // Before `ordered`, which takes a join's key from either table. In a file it has the type of the one it is asked of.
        const sources = try arena.alloc([]const parquet.Element, q.bound.relations[q.bound.root.index()].schema.len);
        for (sources, 0..) |*dst, slot| {
            const orig = originOf(&q.bound, &q.programs, q.bound.root, slot);
            dst.* = if (orig) |o| try read.sourceElements(arena, q.bound.sources[o.source.index()], o.column) else &.{};
        }
        q.bound = if (chosen.one_form)
            try joins.orderedAlone(arena, &q.programs, q.bound)
        else
            try joins.ordered(arena, &q.programs, q.bound);
        q.plan = try choose.choose(arena, &q.bound, &q.programs, chosen);
        try q.copyOnly();
        q.answer = try answerOf(arena, &q.bound, &q.plan);
        q.parquet_layout = try parquet.buildLayout(arena, q.answer, q.bound.shape, sources, q.isPlainCopy());
        // Only the parser's memory can pass the limit, and binding adds to it too.
        if (q.held.used.load(.monotonic) > q.held.limit) return error.OutOfMemory;
    }

    /// The parser's memory comes and goes in blocks of its own. It can't handle a refusal, but it stops at the next
    /// word once one of them was too much.
    fn countBlock(ctx: ?*anyopaque, bytes: lp.ptrdiff_t) callconv(.c) c_int {
        const charged: *ledger.Charged = @ptrCast(@alignCast(ctx.?));
        if (bytes > 0) return @intFromBool(!charged.count(@intCast(bytes)));
        charged.budget.release(@intCast(-bytes));
        return 0;
    }

    /// Hands the readers what the binder has no use for: memory that is given back before it goes on.
    const Files = struct {
        transport: ?*Transport,
        brief: std.mem.Allocator,
        endings: *read.Endings,
        diag: ?*Diag,
        /// Command-line flags name several files for the one table there is. Null if a table's name is its file.
        inputs: ?[]const []const u8 = null,
        /// Caller-owned in-memory files (e.g. WASI). Null for filesystem/remote sources.
        memory: ?[]const MemoryFile = null,

        fn catalog(files: *Files) bind.Catalog {
            return .{ .ctx = files, .describe = describe, .ordered_columns = isCsv };
        }
        fn describe(ctx: ?*anyopaque, arena: std.mem.Allocator, name: []const u8) !c.Source {
            const files: *const Files = @ptrCast(@alignCast(ctx.?));
            if (files.memory) |mem| return read.describeMemory(arena, files.brief, mem, name);
            return read.describeMany(
                files.transport,
                arena,
                files.brief,
                files.endings,
                files.inputs orelse &.{name},
                files.diag,
            );
        }
        fn isCsv(_: ?*anyopaque, src: c.Source) bool {
            return read.isCsv(src);
        }
    };

    /// The sources with what the planner and the readers want to know of the columns that the query uses.
    fn learned(
        arena: std.mem.Allocator,
        allocator: std.mem.Allocator,
        transport: ?*Transport,
        bound: *const c.Bound,
        diag: ?*Diag,
    ) ![]const c.Source {
        const all = try arena.dupe(c.Source, bound.sources);
        for (all, 0..) |*source, id| {
            var columns: std.ArrayList(c.ColumnId) = .empty;
            for (bound.relations) |relation| if (relation.does == .source and relation.does.source.id.index() == id)
                for (relation.does.source.columns) |slot| try columns.append(arena, slot.column);
            source.* = try read.learn(transport, arena, allocator, source.*, columns.items, diag);
        }
        return all;
    }

    pub fn deinit(q: *Query) void {
        lp.arena_destroy(q.parse);
        q.endings.deinit();
        q.arena.deinit();
        std.debug.assert(q.held.used.load(.monotonic) == 0);
    }

    /// How much memory it holds from first to last, without what goes when others need it.
    pub fn keeps(q: *const Query) usize {
        const more = q.spare();
        return q.held.used.load(.monotonic) - more.bytes(more.ctx);
    }
    fn spare(q: *const Query) ledger.Spare {
        return @constCast(&q.endings).spare();
    }

    /// The names and types of the answer's columns.
    pub fn schema(q: *const Query) c.Schema {
        return q.answer;
    }

    /// Output shape when the answer carries `avg_state` pairs or nested groups.
    pub fn shape(q: *const Query) ?[]const c.Bound.Shape {
        return q.bound.shape;
    }

    /// Fixed Parquet schema settled before the first row from `q.schema()` and pass-through source storage.
    pub fn parquetLayout(q: *const Query) parquet.Layout {
        return q.parquet_layout;
    }

    /// Unlike `choose.Planner.origin`, which follows only the left side of a join because it uses the result to skip
    /// rows, this follows both sides because it only looks up physical storage and annotations; nullability still comes
    /// from the plan's schema.
    fn originOf(
        bound: *const c.Bound,
        programs: *const Programs,
        id: c.RelationId,
        slot: usize,
    ) ?struct { source: c.SourceId, column: c.ColumnId } {
        const rel = bound.relations[id.index()];
        return switch (rel.does) {
            // What says where a group is there isn't a column of the file.
            .source => |s| if (s.columns[slot].wants == .group) null else .{ .source = s.id, .column = s.columns[slot].column },
            .rows => |r| blk: {
                const proj = r.project orelse break :blk originOf(bound, programs, rel.inputs[0], slot);
                const prog = programs.of(proj[slot]);
                break :blk if (prog.does == .column) originOf(bound, programs, rel.inputs[0], prog.does.column) else null;
            },
            .sort => originOf(bound, programs, rel.inputs[0], slot),
            .join => blk: {
                const lw = bound.relations[rel.inputs[0].index()].schema.len;
                break :blk if (slot < lw)
                    originOf(bound, programs, rel.inputs[0], slot)
                else
                    originOf(bound, programs, rel.inputs[1], slot - lw);
            },
            .window => |w| if (slot < w.kept.len) originOf(bound, programs, rel.inputs[0], w.kept[slot]) else null,
            .group, .regroup, .union_all => null,
        };
    }

    /// Whether the plan writes whole row groups as they are where it can.
    fn copies(plan: *const c.Plan) bool {
        for (plan.attempts) |attempt| for (attempt.steps) |step| {
            if (step.op == .read and step.op.read.mode == .raw) return true;
        };
        return false;
    }

    /// Refuse a column that nothing but a copy could write, unless every attempt copies its source. The binder let it
    /// through for the answer.
    fn copyOnly(q: *const Query) !void {
        for (q.bound.relations) |relation| if (relation.does == .source) {
            const id = relation.does.source.id;
            const source = q.bound.sources[id.index()];
            for (source.unsupported) |one| for (relation.does.source.columns) |slot| {
                if (one.reason != .copy_only or one.column != slot.column) continue;
                for (q.plan.attempts) |*attempt| if (!copiesSource(attempt, id)) {
                    // Not the column but the filter is what is too much.
                    for (q.bound.relations) |other| if (other.does == .rows and other.does.rows.filter != null)
                        return error.NestedReencodeNotSupported;
                    const name = source.schema[slot.column.index()].name;
                    Diag.set(q.programs.diag, name, .{ .unsupported_type = .of(one.type) });
                    return error.UnsupportedColumn;
                };
            };
        };
    }

    /// Whether this attempt reads the source, and only to copy it.
    fn copiesSource(attempt: *const c.Attempt, id: c.SourceId) bool {
        var copied = false;
        for (attempt.steps) |step| if (step.op == .read and step.op.read.source == id) {
            if (step.op.read.mode != .raw) return false;
            copied = true;
        };
        return copied;
    }

    /// Steps work with FLOAT16 as DOUBLE, and it is written as that too, unless whole row groups are copied.
    fn answerOf(arena: std.mem.Allocator, bound: *const c.Bound, plan: *const c.Plan) !c.Schema {
        const columns = try arena.dupe(c.Field, bound.relations[bound.root.index()].schema);
        if (copies(plan)) return columns;
        for (columns) |*field| if (field.meaning == .float and field.meaning.float == .f16) {
            field.meaning = c.Meaning.float64;
        };
        return columns;
    }

    /// Whether the query has a SQL or flag LIMIT or OFFSET.
    pub fn hasLimitOrOffset(q: *const Query) bool {
        const root = q.bound.relations[q.bound.root.index()];
        if (root.does == .sort and (root.does.sort.limit != null or root.does.sort.offset > 0)) return true;
        if (q.plan.attempts.len == 0) return false;
        for (q.plan.attempts[0].steps) |step| switch (step.op) {
            .limit => |lim| if (lim.limit != null or lim.offset > 0) return true,
            else => {},
        };
        return false;
    }

    /// Whether the top-level query is an aggregate (`GROUP BY` or scalar aggregate).
    pub fn isAggregate(q: *const Query) bool {
        var id = q.bound.root;
        while (true) {
            const rel = q.bound.relations[id.index()];
            switch (rel.does) {
                .group => return true,
                .sort, .rows => {
                    if (rel.inputs.len == 0) return false;
                    id = rel.inputs[0];
                },
                else => return false,
            }
        }
    }

    /// Whether the query is an unfiltered plain copy that may coalesce consecutive small source row groups.
    /// Filtered queries retain source grouping for row groups whose statistics prove all rows match.
    fn isPlainCopy(q: *const Query) bool {
        const attempts = q.plan.attempts;
        if (attempts.len == 0) return false;
        var saw_raw = false;
        for (attempts[0].steps) |step| switch (step.op) {
            .read => |plan| {
                if (plan.mode != .raw or plan.filter != null or plan.cuts.len > 0) return false;
                saw_raw = true;
            },
            .limit => |lim| if (lim.limit != null or lim.offset > 0) return false,
            .rows => |r| if (r.filter != null) return false,
            else => return false,
        };
        return saw_raw;
    }

    /// Whether it runs better where a Parquet file can be begun again. Where it can't, a query with a memory limit has
    /// only its last attempt, with one worker. To copy row groups as they are takes no more than that.
    pub fn gainsFromAttempts(q: *const Query) bool {
        const attempts = q.plan.attempts;
        if (attempts.len == 1 or attempts[attempts.len - 1].budget.peak == std.math.maxInt(usize)) return false;
        return for (attempts[0].steps) |step| switch (step.op) {
            .read => |plan| if (plan.mode != .raw) break true,
            .rows => |rows| if (rows.filter != null) break true,
            .limit => {},
            else => break true,
        } else false;
    }

    /// Run it, and say which of the plan's attempts gave the answer.
    pub fn run(q: *const Query, allocator: std.mem.Allocator, sink: c.Sink) !usize {
        var state: c.Run = .{ .plan = &q.plan };
        const host: drive.Host = .{
            .allocator = allocator,
            .held = q.keeps(),
            .spare = q.spare(),
            .open = read.open,
            .transport = q.transport,
            .start = work.start,
        };
        drive.run(host, &state, sink) catch |err| {
            const last = &q.plan.attempts[state.attempt];
            if (state.stopped) |at| Diag.set(q.programs.diag, "", .{ .memory = .{
                .limit = last.budget.peak,
                .held = at.held,
                .requested = at.requested,
                .doing = if (at.step) |id| explain.doing(last.steps[id.index()].op) else "",
                .row_groups = if (at.through) |through| .{ .done = through.segments, .of = through.of } else null,
                .whole = if (at.step) |id| q.takesWhole(last.steps[id.index()].op) else false,
            } }) else if (state.failed) |failed| q.locate(allocator, err, failed.source, failed.at);
            if (err == error.SubqueryRows) Diag.refuse(q.programs.diag, "a subquery used as a value gives more than one row", .{});
            return err;
        };
        return state.attempt;
    }

    /// Whether a step holds whole row groups of a remote file, to copy them as they are.
    fn takesWhole(q: *const Query, op: c.Step.Op) bool {
        return op == .read and op.read.mode == .raw and q.bound.sources[op.read.source.index()].remote;
    }

    /// Tell the frontend which file couldn't be read, and where in it a page is damaged.
    fn locate(q: *const Query, allocator: std.mem.Allocator, err: anyerror, id: c.SourceId, at: c.Place) void {
        const diag = q.programs.diag orelse return;
        const source = &q.bound.sources[id.index()];
        diag.keepInput(if (source.paths.len == 0) source.name else source.paths[at.file], err);
        read.explainCsv(allocator, source.*, at, err, diag);
        read.explain(q.transport, err, diag);
        const row_group = at.row_group orelse return;
        const column = at.column orelse return;
        diag.detail = .{ .decode = .{
            .input = diag.input.?,
            .row_group = row_group,
            .column = .of(source.schema[column.index()].name),
            .page = at.page,
            .encoding = if (at.encoding) |n| @fromBackingInt(@intCast(n)) else null,
            .value = at.value,
        } };
    }
};
