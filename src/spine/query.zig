//! The way in: SQL to an answer. Bind it, choose a plan, print the plan or run it.

const std = @import("std");
const c = @import("contract.zig");
const lp = @import("liteparser_c");
const Diag = @import("../core/diag.zig").Diag;
const MemoryStop = @import("../core/diag.zig").MemoryStop;
const ledger = @import("../core/ledger.zig");
const admit = @import("meaning/admit.zig");
const bind = @import("meaning/bind.zig");
const asked = @import("meaning/asked.zig");
const flags = @import("meaning/flags.zig");
pub const forms = @import("meaning/forms.zig");
const tree = @import("meaning/tree.zig");
const joins = @import("meaning/joins.zig");
const told = @import("meaning/told.zig");
const Programs = @import("meaning/programs.zig").Programs;
const choose = @import("choose.zig");
const drive = @import("drive.zig");
const read = @import("read.zig");
pub const snapshot = @import("read/snapshot.zig");
pub const publicName = read.publicName;
const work = @import("work.zig");
const explain = @import("explain.zig");
const profile = @import("../profile.zig");
const clock = @import("../clock.zig");

pub const contract = c;
pub const partial = @import("partial.zig");
pub const Admit = admit.Admit;
pub const FlagQuery = flags.FlagQuery;
pub const FlagJoin = flags.Join;
pub const joined_inputs = flags.joined_inputs;
pub const key_ranges = @import("meaning/key_ranges.zig");
pub const Explain = explain.Explain;
pub const Transport = read.Transport;
pub const MemoryFile = read.MemoryFile;
pub const Piece = read.Piece;
pub const jsonl = @import("output/jsonl.zig");
pub const json = @import("output/json.zig");
pub const csv = @import("output/csv.zig");
pub const parquet = @import("output/parquet.zig");
pub const arrow = @import("output/arrow.zig");
pub const output_file = @import("output/file.zig");
pub const output_remote = @import("output/remote.zig");
pub const flat_names = @import("output/flat_names.zig");
pub const Restart = @import("output/text.zig").Restart;
pub const recheck = @import("output/recheck.zig");

test {
    _ = json;
    _ = csv;
    _ = flat_names;
    _ = @import("meaning/eval_tile.zig");
    _ = @import("meaning/eval_table.zig");
    _ = @import("meaning/bound_expr.zig");
    _ = @import("meaning/eval_arith.zig");
    _ = @import("meaning/eval_shapes_tests.zig");
}

const update = @import("meaning/update.zig");

/// The result of an UPDATE query is a stream of file positions and one constant per SET column.
/// The caller keeps the mapping locked until it has published the edits.
pub const Update = struct {
    pub const starts = update.starts;
    pub const Set = update.Set;
    pub const Filter = @import("meaning/bound_expr.zig").BoundFilter;

    budget: ledger.SharedBudget,
    charged: ledger.Charged,
    arena: std.heap.ArenaAllocator,
    programs: Programs,
    parsed: update.Parsed,
    source: c.Source,
    where: update.Condition,

    pub fn init(self: *Update, gpa: std.mem.Allocator, sql: []const u8, policy: Programs.Admit) !bool {
        self.budget = .{ .limit = policy.max_memory orelse std.math.maxInt(usize) };
        self.charged = .{ .child = gpa, .budget = &self.budget };
        self.arena = .init(self.charged.allocator());
        const parse = lp.arena_create_counted(16384, Query.countBlock, &self.charged) orelse
            return self.charged.refusal(error.OutOfMemory);
        self.programs = .{ .arena = self.arena.allocator(), .parse = parse };
        errdefer self.deinit();
        self.parsed = (update.parse(&self.programs, sql, policy) catch |err| return self.charged.refusal(err)) orelse {
            self.deinit();
            return false;
        };
        return true;
    }

    pub fn deinit(self: *Update) void {
        lp.arena_destroy(self.programs.parse);
        self.arena.deinit();
    }

    pub fn describe(self: *Update, file: []const u8) !void {
        // The caller holds one Parquet file. Its path may have a CSV extension.
        const name = "update.parquet";
        self.source = try read.describeMemory(self.arena.allocator(), self.charged.allocator(), &.{
            .{ .name = name, .bytes = file },
        }, name, .{});
    }

    pub fn bindWhere(self: *Update, table: update.Resolver) !void {
        self.where = try update.condition(&self.programs, self.source, table, self.parsed.where);
    }

    pub fn assignment(self: *Update, table: update.Resolver, set: Set, col: usize) !?Filter {
        const bound = try update.condition(&self.programs, self.source, table, set.assignment.?);
        if (bound.columns.len != 1 or bound.columns[0].index() != col) return null;
        return self.programs.of(bound.id).does.condition;
    }

    pub fn learn(self: *Update, a: std.mem.Allocator) !c.Source {
        return read.learn(null, a, self.charged.allocator(), self.source, self.where.columns, null);
    }

    pub fn positions(
        self: *Update,
        a: std.mem.Allocator,
        source: c.Source,
        scan_all: bool,
        sink: c.Sink,
    ) !c.Summary {
        const gpa = self.charged.allocator();
        const facts = source.facts orelse return error.BadMetadata;
        const rows = facts.rows orelse return error.BadMetadata;
        const bound = try update.positions(&self.programs, source, self.where);
        const plan = try choose.choose(a, &bound, &self.programs, .{
            .memory = self.budget.limit,
            .scan_all = scan_all,
        });
        var state: c.Run = .{ .plan = &plan };
        try drive.run(.{
            .allocator = gpa,
            .held = self.budget.used.load(.monotonic),
            .open = read.open,
            .start = work.start,
        }, &state, sink);
        state.summary.rows_in = rows;
        return state.summary;
    }
};

/// A query that is bound and planned, and can run as often as you like. It has to stay where it is.
pub const Query = struct {
    pub const Source = union(enum) {
        sql: []const u8,
        flags: FlagQuery,
        memory: struct { sql: []const u8, files: []const MemoryFile },
        /// What one of many workers does of a query that they answer together.
        part: partial.Part,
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
    /// Only of a `Source.part`.
    cut: ?partial.Cut,
    plan: c.Plan,
    answer: c.Schema,
    parquet_layout: parquet.Layout,
    transport: ?*Transport,
    /// What `Summary` says of the time before the run. 0 unless the settings ask for it.
    open_ns: u64,
    parse_ns: u64,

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
        return q.initSourceProfiled(allocator, source, limit, settings, transport, diag, null);
    }

    /// Binds and cuts, and stops there: `cut` and `bound` say what there is to split, with all files of the split table and
    /// their versions. Nothing can run, so all that may follow is `deinit`.
    pub fn initCut(
        q: *Query,
        allocator: std.mem.Allocator,
        question: partial.Question,
        files: []const []const u8,
        settings: choose.Settings,
        transport: ?*Transport,
        diag: ?*Diag,
    ) !void {
        const pieces = try allocator.alloc(read.Piece, files.len);
        defer allocator.free(pieces);
        for (pieces, files) |*piece, file| piece.* = .{ .path = file };
        return q.initSource(allocator, .{ .part = .{ .question = question, .files = pieces, .only_cut = true } }, null, settings, transport, diag);
    }

    pub fn initSourceProfiled(
        q: *Query,
        allocator: std.mem.Allocator,
        source: Source,
        limit: ?usize,
        settings: choose.Settings,
        transport: ?*Transport,
        diag: ?*Diag,
        profiler: ?*profile.Profiler,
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
        if (transport) |t| t.profiler = profiler;
        q.open_ns = 0;
        q.parse_ns = 0;
        q.cut = null;
        q.prepare(source, limit, settings, profiler) catch |err| {
            if (profile.enabled) if (profiler) |p| {
                const lim: u64 = if (q.held.limit == std.math.maxInt(usize)) 0 else q.held.limit;
                p.noteLedger(q.held.peak.load(.monotonic), lim);
            };
            const refusal = q.charged.refusal(err);
            if (refusal == error.ExceededMemoryBudget) if (q.refused.last) |at| Diag.set(diag, "", .{ .memory = .{
                .limit = q.held.limit,
                .held = at.held,
                .requested = at.requested,
                .doing = "planning",
            } });
            return refusal;
        };
        if (profile.enabled) if (profiler) |p| {
            const lim: u64 = if (q.held.limit == std.math.maxInt(usize)) 0 else q.held.limit;
            p.noteLedger(q.held.peak.load(.monotonic), lim);
            var files: std.ArrayList([]const u8) = .empty;
            defer files.deinit(allocator);
            for (q.bound.sources) |src| {
                if (src.paths.len == 0)
                    files.append(allocator, src.name) catch break
                else
                    files.appendSlice(allocator, src.paths) catch break;
            }
            p.setFiles(files.items);
        };
    }

    fn prepare(q: *Query, source: Source, limit: ?usize, settings: choose.Settings, profiler: ?*profile.Profiler) !void {
        const arena = q.arena.allocator();
        const prof = profile.threadOf(profiler, .main);
        // What is given back before planning goes on counts too while it is there.
        const brief = q.charged.allocator();
        const began = if (settings.timed) clock.monoNs() else 0;
        var chosen = settings;
        var files: Files = .{
            .transport = q.transport,
            .brief = brief,
            .endings = &q.endings,
            .diag = q.programs.diag,
            .open_ns = if (settings.timed) &q.open_ns else null,
            .use = .{
                .workers = @max(1, settings.workers),
                .all_workers = settings.all_workers,
                .limited = settings.memory != null and !settings.memory_found,
            },
        };
        const parse_span = profile.Span.begin(prof);
        const text: asked.Text = switch (source) {
            .sql => |sql| .{ .sql = sql },
            .flags => |given| text: {
                files.inputs = given.inputs;
                files.pieces = given.pieces;
                files.settled = given.settled;
                if (given.join != null) files.inputs_of = flags.joined_inputs;
                files.joined = given;
                break :text .{ .flags = given };
            },
            .memory => |m| text: {
                files.memory = m.files;
                break :text .{ .sql = m.sql };
            },
            .part => |part| text: {
                if (limit != null) return error.LimitConflict;
                files.split = part;
                if (part.question.text == .flags) files.joined = part.question.text.flags;
                break :text part.question.text;
            },
        };
        const beside = if (source == .part) source.part.question.limit else limit;
        const query = try asked.parse(arena, &q.programs, text, beside, settings.admit);
        if (query.column_set != null) chosen.some_columns = true;
        files.use.names = query.names;
        if (source == .part) {
            if (source.part.only_cut) {
                q.cut = try q.cutSomewhere(&files, source.part.question, query);
                q.bound = q.cut.?.bound;
                return parse_span.end(.parse_query, profile.args(.{}));
            }
            q.cut = try partial.bindParsed(arena, &q.programs, files.catalog(), source.part.question, query);
            q.bound = q.cut.?.bound;
            for (q.bound.sources) |one| if (read.isCsv(one)) return partial.noCsv(&q.programs);
            if (source.part.question.settled == null and partial.joins(&q.cut.?)) return error.NotPrepared;
            chosen.sends = true;
        } else q.bound = try bind.bindNode(arena, &q.programs, files.catalog(), query.root, query.column_set, settings.copies);
        parse_span.end(.parse_query, profile.args(.{}));
        const plan_span = profile.Span.begin(prof);
        const trusted = chosen.trust_stats and !chosen.scan_all and q.cut == null;
        const learning = if (settings.timed) clock.monoNs() else 0;
        q.bound.sources = try learned(arena, brief, q.transport, &q.bound, trusted, q.programs.diag);
        if (settings.timed) q.open_ns += since(learning);
        if (trusted) q.bound = try told.answered(arena, &q.programs, q.bound);
        // Before `ordered`, which takes a join's key from either table. In a file it has the type of the one it is asked of.
        const last = if (q.cut) |cut| cut.group else q.bound.root;
        const sources = try arena.alloc([]const parquet.Element, q.bound.relations[last.index()].schema.len);
        // An ID in a file says which column of its table that is. So the answer has those of one table, or none, and a
        // column of groups, like a maximum, isn't the table's column any more.
        var ids_of: ?c.SourceId = null;
        var keep_ids = true;
        for (sources, 0..) |*dst, slot| {
            const orig = originOf(&q.bound, &q.programs, last, slot) orelse {
                dst.* = &.{};
                continue;
            };
            dst.* = try read.sourceElements(arena, q.bound.sources[orig.source.index()], orig.column);
            for (dst.*) |element| if (element.field_id != null) {
                if (orig.grouped or (ids_of orelse orig.source) != orig.source) keep_ids = false;
                ids_of = orig.source;
            };
        }
        // Whoever wants all rows read compares that with the ordinary way to answer.
        q.bound = if (q.cut) |*cut| try partial.worked(arena, &q.programs, cut, q.bound) else try joins.orderedWith(arena, &q.programs, q.bound, .{
            .one_form = chosen.one_form or chosen.scan_all,
            .largest_read = chosen.largest_read or chosen.scan_all,
        });
        if (q.transport) |t| chosen.far = .{
            .requests = t.atOnce(),
            .exactly = t.saysAtOnce(),
            .window = t.window(),
            .memory = t.memory(),
        };
        q.plan = try choose.choose(arena, &q.bound, &q.programs, chosen);
        try q.copyOnly();
        q.answer = try answerOf(arena, &q.bound, &q.programs, &q.plan);
        const plain_copy = q.isPlainCopy();
        const root_name: []const u8 = if (q.keepsRootName())
            read.rootName(q.bound.sources[0]) orelse "schema"
        else
            "schema";
        q.parquet_layout = try parquet.buildLayout(arena, q.answer, q.bound.shape, sources, .{
            .plain_copy = plain_copy,
            .root_name = root_name,
            .keep_ids = keep_ids,
        });
        // Only the parser's memory can pass the limit, and binding adds to it too.
        if (q.held.used.load(.monotonic) > q.held.limit) return error.OutOfMemory;
        if (settings.timed) q.parse_ns = since(began) -| q.open_ns;
        if (profile.enabled and prof != null) {
            var total_rgs: u64 = 0;
            var known_rgs = false;
            for (q.bound.sources) |src| if (src.facts) |f| if (f.segments) |n| {
                total_rgs += n;
                known_rgs = true;
            };
            plan_span.end(.plan, profile.args(.{ q.plan.attempts.len, chosen.workers, total_rgs, @intFromBool(known_rgs) }));
        }
    }

    /// The cut by the table that is named, or else by the largest one that can be split.
    fn cutSomewhere(q: *Query, files: *Files, question: partial.Question, query: asked.Asked) !partial.Cut {
        const arena = q.arena.allocator();
        const diag = q.programs.diag;
        var seen: Files.Seen = .empty;
        files.seen = &seen;
        defer files.seen = null;
        if (question.split != null) return q.cutBy(files, question) catch |err| {
            if (err != error.CannotSplit) return err;
            const why = if (diag) |d| d.* else return err;
            const other = q.largestCut(files, &seen, question) catch |next| {
                diag.?.* = why;
                return if (next == error.OutOfMemory) next else err;
            };
            return partial.instead(&q.programs, &other, why.detail.refused.get());
        };
        // Which tables there are, and how large they are.
        _ = try bind.bindNode(arena, &q.programs, files.catalog(), query.root, query.column_set, false);
        return q.largestCut(files, &seen, question);
    }

    /// By any table but the one that is named. If there is none, the reason is the largest table's.
    fn largestCut(q: *Query, files: *Files, seen: *const Files.Seen, question: partial.Question) !partial.Cut {
        const arena = q.arena.allocator();
        const diag = q.programs.diag;
        const before: Diag = if (diag) |d| d.* else .{};
        var why: ?Diag = null;
        const Table = struct {
            name: []const u8,
            rows: u64,
            fn larger(_: void, a: @This(), b: @This()) bool {
                return a.rows > b.rows;
            }
        };
        var tables: std.ArrayList(Table) = .empty;
        for (seen.items) |one| {
            if (read.isCsv(one.source)) return partial.noCsv(&q.programs);
            if (question.split) |named| if (std.mem.eql(u8, one.name, named)) continue;
            const source = if (seen.items.len == 1) one.source else try read.learn(q.transport, arena, files.brief, one.source, &.{}, diag);
            try tables.append(arena, .{ .name = one.name, .rows = if (source.facts) |facts| facts.rows orelse 0 else 0 });
        }
        std.mem.sort(Table, tables.items, {}, Table.larger);
        for (tables.items) |table| {
            var own = question;
            own.split = table.name;
            if (diag) |d| d.* = before;
            return q.cutBy(files, own) catch |err| {
                if (err != error.CannotSplit) return err;
                if (why == null) why = if (diag) |d| d.* else .{};
                continue;
            };
        }
        if (diag) |d| if (why) |first| {
            d.* = first;
        };
        return error.CannotSplit;
    }

    /// Binding uses up what the parser made of the text, so each attempt begins with the text.
    fn cutBy(q: *Query, files: *Files, question: partial.Question) !partial.Cut {
        const arena = q.arena.allocator();
        var cut = try partial.bind(arena, &q.programs, files.catalog(), question);
        for (cut.bound.sources) |one| if (read.isCsv(one)) return partial.noCsv(&q.programs);
        if (partial.joins(&cut)) {
            cut.bound.sources = try learned(arena, files.brief, q.transport, &cut.bound, false, q.programs.diag);
            try partial.checkOrder(arena, &q.programs, &cut);
        }
        return cut;
    }

    fn since(began: i64) u64 {
        return @intCast(@max(0, clock.monoNs() - began));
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
        /// `FlagQuery.pieces`
        pieces: ?[]const read.Piece = null,
        /// The inputs' column types, as `partial.Question.settled` has them. Another table has its own.
        settled: ?[]const u8 = null,
        /// With a join only the table of this name consists of them. Any other one is its own file.
        inputs_of: ?[]const u8 = null,
        /// Whose join says which file `flags.joined_table` is, and whose range which part of it.
        joined: ?FlagQuery = null,
        /// Caller-owned in-memory files (e.g. WASI). Null for filesystem/remote sources.
        memory: ?[]const MemoryFile = null,
        /// One table is only a part of what its name says.
        split: ?partial.Part = null,
        /// Whoever binds a query more than once needn't look at its tables again.
        seen: ?*Seen = null,
        use: read.Use,
        /// Where the time that this takes is added up.
        open_ns: ?*u64 = null,

        const Seen = std.ArrayList(struct { name: []const u8, source: c.Source });

        fn catalog(files: *Files) bind.Catalog {
            return .{ .ctx = files, .describe = describe, .ordered_columns = isCsv };
        }
        fn describe(ctx: ?*anyopaque, arena: std.mem.Allocator, name: []const u8) !c.Source {
            const files: *const Files = @ptrCast(@alignCast(ctx.?));
            const seen = files.seen orelse return files.look(arena, name);
            for (seen.items) |one| if (std.mem.eql(u8, one.name, name)) return one.source;
            const source = try files.look(arena, name);
            try seen.append(arena, .{ .name = name, .source = source });
            return source;
        }
        fn look(files: *const Files, arena: std.mem.Allocator, name: []const u8) !c.Source {
            const began = if (files.open_ns != null) clock.monoNs() else 0;
            defer if (files.open_ns) |sum| {
                sum.* += since(began);
            };
            var use = files.use;
            var names: []const []const u8 = &.{name};
            if (files.inputs_of == null or std.mem.eql(u8, files.inputs_of.?, name)) {
                if (files.inputs) |inputs| names = inputs;
                if (files.settled) |types| use.settled = types;
                if (files.pieces) |given| use.pieces = given;
            }
            if (files.split) |split| if (split.question.split) |own_name| if (std.mem.eql(u8, name, own_name)) {
                const own = try arena.alloc([]const u8, split.files.len);
                for (own, split.files) |*path, file| path.* = file.path;
                names = own;
                // Whoever only wants to know what there is to split may name patterns.
                if (!split.only_cut) use.pieces = split.files;
                use.settled = split.question.settled;
            };
            // Each table that a request joins is one file. It comes as a piece, whose name is never a pattern.
            if (files.joined) |asked_for| if (asked_for.join) |join| if (!std.mem.eql(u8, name, flags.joined_inputs)) {
                const is_first = std.mem.eql(u8, name, flags.joined_table);
                var piece: read.Piece = .{ .path = if (is_first) join.build.path else name };
                if (is_first) if (asked_for.joined) |own| {
                    piece = own;
                } else if (asked_for.range) |range| {
                    const start, const end, const of = range.groups;
                    piece.span = .{ .start = start, .end = end, .of = of };
                };
                names = try arena.dupe([]const u8, &.{if (is_first) join.build.path else name});
                use.pieces = try arena.dupe(read.Piece, &.{piece});
            };
            if (files.memory) |mem| return read.describeMemory(arena, files.brief, mem, name, files.use);
            return read.describeMany(
                files.transport,
                arena,
                files.brief,
                files.endings,
                names,
                use,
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
        trusted: bool,
        diag: ?*Diag,
    ) ![]const c.Source {
        const all = try arena.dupe(c.Source, bound.sources);
        for (all, 0..) |*source, id| {
            var columns: std.ArrayList(c.ColumnId) = .empty;
            for (bound.relations) |relation| if (relation.does == .source and relation.does.source.id.index() == id)
                for (relation.does.source.columns) |slot| if (slot.physical()) |own| try columns.append(arena, own.id);
            source.trusted = trusted;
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

    /// The type found in a column of the CSV file that this query reads. Null if it reads anything else or more than one
    /// file, or doesn't use that column.
    pub fn csvType(q: *const Query, column: usize) ?@TypeOf(read.csvType(undefined, 0).?) {
        return if (q.bound.sources.len == 1) read.csvType(q.bound.sources[0], column) else null;
    }

    /// Output shape when the answer carries `avg_state` pairs or nested groups.
    pub fn shape(q: *const Query) ?[]const c.Bound.Shape {
        return q.bound.shape;
    }

    /// Fixed Parquet schema settled before the first row from `q.schema()` and pass-through source storage.
    pub fn parquetLayout(q: *const Query) parquet.Layout {
        return q.parquet_layout;
    }

    const Origin = struct {
        source: c.SourceId,
        column: c.ColumnId,
        /// Whether rows were put into groups on the way.
        grouped: bool = false,

        fn throughGroups(o: ?Origin) ?Origin {
            const from = o orelse return null;
            return .{ .source = from.source, .column = from.column, .grouped = true };
        }
    };

    /// Unlike `choose.Planner.origin`, which follows only the left side of a join because it uses the result to skip
    /// rows, this follows both sides because it only looks up physical storage and annotations; nullability still comes
    /// from the plan's schema.
    pub fn originOf(
        bound: *const c.Bound,
        programs: *const Programs,
        id: c.RelationId,
        slot: usize,
    ) ?Origin {
        const rel = bound.relations[id.index()];
        return switch (rel.does) {
            // What says where a group is there isn't a column of the file.
            .source => |s| own: {
                const own = s.columns[slot].physical() orelse break :own null;
                break :own if (own.wants == .group) null else .{ .source = s.id, .column = own.id };
            },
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
            .group => |g| blk: {
                const prog_id = if (slot < g.keys.len)
                    g.keys[slot]
                else call: {
                    const call = g.calls[slot - g.keys.len];
                    break :call switch (call.kind) {
                        .min, .max, .arg_min, .arg_max => call.arg orelse break :blk null,
                        else => break :blk null,
                    };
                };
                const prog = programs.of(prog_id);
                if (prog.does != .column) break :blk null;
                break :blk Origin.throughGroups(originOf(bound, programs, rel.inputs[0], prog.does.column));
            },
            .regroup => |g| Origin.throughGroups(if (slot < g.keys.len)
                originOf(bound, programs, rel.inputs[0], g.keys[slot])
            else
                originOf(bound, programs, rel.inputs[0], g.calls[slot - g.keys.len])),
            .union_all => null,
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
                if (one.reason != .copy_only or !slot.reads(one.column)) continue;
                for (q.plan.attempts) |*attempt| if (!copiesSource(attempt, id)) {
                    // Not the column but the filter is what is too much.
                    for (q.bound.relations) |other| if (other.does == .rows and other.does.rows.filter != null)
                        return error.NestedReencodeNotSupported;
                    const name = source.schema[one.column.index()].name;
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

    /// The binder makes FLOAT16 a DOUBLE, and it is written as that too, unless whole row groups are copied.
    fn answerOf(arena: std.mem.Allocator, bound: *const c.Bound, programs: *const Programs, plan: *const c.Plan) !c.Schema {
        const answer = bound.relations[bound.root.index()].schema;
        if (!copies(plan)) return answer;
        const columns = try arena.dupe(c.Field, answer);
        for (columns, 0..) |*field, slot| if (originOf(bound, programs, bound.root, slot)) |from| {
            const its = bound.sources[from.source.index()].schema[from.column.index()].meaning;
            if (its.eql(.float16)) field.meaning = its;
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

    /// Whether the query keeps the single input file's own schema (plain copy, `--columns`, or filtered `SELECT *`)
    /// so its root schema element name (`duckdb_schema`, `spark_schema`, etc.) stays as in the source file.
    fn keepsRootName(q: *const Query) bool {
        if (q.bound.sources.len != 1) return false;
        if (q.isPlainCopy()) return true;
        var id = q.bound.root;
        while (true) {
            const rel = q.bound.relations[id.index()];
            switch (rel.does) {
                .source => |s| return s.columns.len == q.bound.sources[s.id.index()].schema.len,
                .rows => |r| {
                    if (r.project) |proj| {
                        const in_schema = q.bound.relations[rel.inputs[0].index()].schema;
                        if (proj.len != in_schema.len) return false;
                        for (proj, 0..) |pid, i| {
                            const prog = q.programs.of(pid);
                            if (prog.does != .column or prog.does.column != i) return false;
                        }
                    }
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
    /// only its last attempt, with one worker. To copy row groups as they are takes no more than that. And one with a
    /// key that can fail has only the plan that is right for that.
    pub fn gainsFromAttempts(q: *const Query) bool {
        const attempts = q.plan.attempts;
        for (attempts[0].edges) |edge| if (edge.reason == .fault) return true;
        if (attempts.len == 1 or attempts[attempts.len - 1].budget.peak == std.math.maxInt(usize)) return false;
        return for (attempts[0].steps) |step| switch (step.op) {
            .read => |plan| if (plan.mode != .raw) break true,
            .rows => |rows| if (rows.filter != null) break true,
            .limit => {},
            else => break true,
        } else false;
    }

    /// Whether its files are known to be the same whenever they are read. If not, a sink that can't take rows back had
    /// better compare them (`.rechecked`): otherwise only the slowest attempt can be relied on.
    pub fn isPinned(q: *const Query) bool {
        return drive.pinned(q.bound.sources);
    }

    /// Run it, and say which of the plan's attempts gave the answer.
    pub fn run(q: *const Query, allocator: std.mem.Allocator, sink: c.Sink) !usize {
        return (try q.runInto(allocator, sink, false)).attempt;
    }

    /// The same, and the measured summary of the attempt that answered. `timed` is decided once for the query.
    pub fn runInto(q: *const Query, allocator: std.mem.Allocator, sink: c.Sink, timed: bool) !c.Run {
        return q.runIntoProfiled(allocator, sink, timed, null);
    }

    pub fn runIntoProfiled(
        q: *const Query,
        allocator: std.mem.Allocator,
        sink: c.Sink,
        timed: bool,
        profiler: ?*profile.Profiler,
    ) !c.Run {
        var state: c.Run = undefined;
        try q.runIntoAt(allocator, sink, timed, profiler, &state);
        return state;
    }

    /// Like `runIntoProfiled`, writing into caller-pinned `state` so a `pre_publish` hook can read
    /// query counts collected before `sink.commit` publishes external output.
    pub fn runIntoAt(
        q: *const Query,
        allocator: std.mem.Allocator,
        sink: c.Sink,
        timed: bool,
        profiler: ?*profile.Profiler,
        state: *c.Run,
    ) !void {
        state.* = .{ .plan = &q.plan, .timed = timed or (profile.enabled and profiler != null) };
        if (q.transport) |t| t.profiler = profiler;
        const host: drive.Host = .{
            .allocator = allocator,
            .held = q.keeps(),
            .spare = q.spare(),
            .open = read.open,
            .transport = q.transport,
            .start = work.start,
            .profiler = profiler,
        };
        const began = if (timed) clock.monoNs() else 0;
        drive.run(host, state, sink) catch |err| {
            const last = &q.plan.attempts[state.attempt];
            if (state.stopped) |at| Diag.set(q.programs.diag, "", .{ .memory = .{
                .limit = last.budget.peak,
                .held = at.held,
                .requested = at.requested,
                .doing = if (at.step) |id| explain.doing(last.steps[id.index()].op) else "",
                .row_groups = if (at.through) |through| .{ .done = through.segments, .of = through.of } else null,
                .whole = if (at.step) |id| q.takesWhole(last.steps[id.index()].op) else false,
                .join_table = if (at.step) |id| last.makesTable(id) else false,
                .page = if (state.failed) |failed| blk: {
                    const other = if (at.step) |sid| switch (last.steps[sid.index()].op) {
                        .read => |r| if (r.source == failed.source) at.held -| at.own else at.held,
                        else => at.held,
                    } else at.held;
                    break :blk q.tooLarge(failed.source, failed.at, last.budget.peak, other);
                } else null,
            } }) else if (state.failed) |failed| q.locate(allocator, err, failed.source, failed.at);
            if (err == error.SubqueryRows) Diag.refuse(q.programs.diag, "a subquery used as a value gives more than one row", .{});
            return err;
        };
        q.fillInputSummary(&state.summary);
        if (timed) {
            state.summary.open_ns = q.open_ns;
            state.summary.parse_ns = q.parse_ns;
            state.summary.scan_ns = since(began);
        }
        if (profile.enabled) if (profiler) |p| if (state.summary.row_groups_in > 0) {
            p.notePrune(.{
                .row_groups = state.summary.row_groups_in,
                .skipped = state.summary.row_groups_pruned,
                .full_match = state.summary.row_groups_full_match,
                .dict_pruned = state.summary.dict_pruned,
            });
        };
    }

    /// What the files hold, as their description says: whether a reader is opened depends on the LIMIT and on the plan.
    /// The driver has counted the rows of sources with facts. A source with a CSV file among its files has none.
    pub fn fillInputSummary(q: *const Query, summary: *c.Summary) void {
        for (q.bound.sources) |source| {
            const snap = snapshot.all(source) orelse continue;
            for (snap.files) |file| summary.bytes_in += file.len;
            if (source.facts != null) continue;
            const has = snap.counts();
            summary.rows_in +|= has.rows;
            summary.row_groups_in +|= has.groups;
        }
    }

    /// Whether a step holds whole row groups of a remote file, to copy them as they are.
    fn takesWhole(q: *const Query, op: c.Step.Op) bool {
        return op == .read and op.read.mode == .raw and q.bound.sources[op.read.source.index()].remote;
    }

    /// The page that there was no room for, if a page of each column doesn't fit into the limit even by itself. If it
    /// does, it's something else that takes the memory. `other`: what everything other than the refused reader held.
    fn tooLarge(q: *const Query, id: c.SourceId, at: c.Place, limit: usize, other: usize) ?MemoryStop.Page {
        const room = at.room orelse return null;
        if (room.all <= limit) return null;
        return .{
            .column = .of(q.bound.sources[id.index()].schema[at.column.?.index()].name),
            .size = room.page,
            .enough = other +| room.all +| room.all / 4,
        };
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

    pub const SplitFiles = struct {
        inputs: []const []const u8,
        row_group_counts: []const u64,
        read_bytes: []const u64,
        versions: []const ?[]const u8,
        others: []const Other,
        /// Set if the shares go by the keys of a join, and then these are all of them.
        shares: ?[]const key_ranges.Share = null,
        pub const Other = struct { name: []const u8, schema: []const u8, snapshot: []const u8 };
    };

    /// Whether to share a JSON join by its key. If the footers don't allow that, it fails if it `must`.
    pub const ByKey = struct { join: *const flags.Join, workers: usize, must: bool, scan_all: bool };

    /// For glob preparation. Learn only the split table, retaining the columns that binding found in use.
    pub fn splitFiles(q: *Query, split: c.SourceId, by_key: ?ByKey) !SplitFiles {
        const arena = q.arena.allocator();
        const brief = q.charged.allocator();
        const source = try q.withFooters(split);
        const files = (snapshot.all(source) orelse return error.CannotSplit).files;
        if (files.len == 0 or files.len != source.paths.len) return error.NoInputs;
        const counts = try arena.alloc(u64, files.len);
        const weights = try arena.alloc(u64, files.len);
        const versions = try arena.alloc(?[]const u8, files.len);
        for (files, 0..) |file, i| {
            const its = switch (file.format) {
                .parquet => |its| its,
                .csv => return error.CannotSplit,
            };
            const kept = (its.footer orelse return error.CannotSplit).kept;
            counts[i] = kept.groups.len;
            weights[i] = 0;
            for (0..kept.groups.len) |n| {
                var scratch = std.heap.ArenaAllocator.init(brief);
                defer scratch.deinit();
                const group = try kept.few(scratch.allocator(), its.meta, n, kept.columns);
                for (group.columns.items) |chunk| {
                    const meta = chunk.meta_data orelse return error.BadMetadata;
                    weights[i] +|= std.math.cast(u64, meta.total_compressed_size) orelse return error.BadMetadata;
                }
            }
            versions[i] = if (snapshot.version(source, i)) |raw| blk: {
                const enc = std.base64.standard.Encoder;
                break :blk enc.encode(try arena.alloc(u8, enc.calcSize(raw.len)), raw);
            } else null;
        }
        // The coordinator has to be able to bind a scalar subquery or join at preparation too.
        var others: std.ArrayList(SplitFiles.Other) = .empty;
        for (q.cut.?.tables, q.bound.sources) |table, other| {
            if (table.is_split) continue;
            const raw = try read.withoutRows(arena, other) orelse return error.CannotSplit;
            const enc = std.base64.standard.Encoder;
            try others.append(arena, .{
                .name = table.name,
                .schema = enc.encode(try arena.alloc(u8, enc.calcSize(raw.len)), raw),
                .snapshot = try arena.dupe(u8, &partial.snapshotOf(other)),
            });
        }
        const shares = if (by_key) |want| q.keyShares(source, want) catch |err| switch (err) {
            error.AlignedJoinUnordered,
            error.AlignedJoinMissingStats,
            error.AlignedJoinKeyType,
            error.AlignedJoinNoKeys,
            error.InexactSourceVersion,
            => if (want.must) return err else null,
            else => return err,
        } else null;
        return .{
            .inputs = source.paths,
            .row_group_counts = counts,
            .read_bytes = weights,
            .versions = versions,
            .others = others.items,
            .shares = shares,
        };
    }

    fn withFooters(q: *Query, id: c.SourceId) !c.Source {
        const source = q.bound.sources[id.index()];
        if (source.facts != null) return source;
        const arena = q.arena.allocator();
        var columns: std.ArrayList(c.ColumnId) = .empty;
        for (q.bound.relations) |rel| {
            if (rel.does != .source or rel.does.source.id != id) continue;
            for (rel.does.source.columns) |slot| if (slot.physical()) |col| try columns.append(arena, col.id);
        }
        return read.learn(q.transport, arena, q.charged.allocator(), source, columns.items, q.programs.diag);
    }

    /// How workers can share the first join of a request in JSON by the first of its keys. Null if each of them needs
    /// the whole joined table. `inputs`: the split table with its footers.
    fn keyShares(q: *Query, inputs: c.Source, want: ByKey) !?[]const key_ranges.Share {
        const arena = q.arena.allocator();
        const brief = q.charged.allocator();
        const cut = &q.cut.?;
        const join = want.join;
        const joined: c.SourceId = for (cut.tables, 0..) |table, i| {
            if (std.mem.eql(u8, table.name, flags.joined_table)) break .of(i);
        } else return error.InvalidPlan;
        const table = try q.withFooters(joined);
        // Which columns they are is the binder's to say. A key that it had to work out from a column isn't one.
        const left, const right = for (q.bound.relations) |relation| {
            if (relation.does != .join) continue;
            const does = relation.does.join;
            const left = q.columnOf(relation.inputs[0], does.left_keys[0]) orelse continue;
            const right = q.columnOf(relation.inputs[1], does.right_keys[0]) orelse continue;
            if (left.source == cut.split and right.source == joined) break .{ left.column, right.column };
        } else return error.AlignedJoinKeyType;
        for ([_]c.Source{ inputs, table }) |source| for (source.paths, 0..) |path, i| {
            if (!read.exactVersion(path, snapshot.version(source, i) orelse "")) return error.InexactSourceVersion;
        };
        const spans = try read.keySpans(arena, brief, inputs, left);
        const others = try read.keySpans(arena, brief, table, right);
        if (others.len != 1) return error.AlignedJoinUnordered;

        var how: key_ranges.How = .{ .workers = want.workers, .scan_all = want.scan_all };
        const not_in = join.kind == .anti and !join.not_exists;
        if (want.scan_all) if (not_in) {
            // One row without a key anywhere in the table, and the answer is empty. Whether the inputs' own rows
            // without a key stay goes by whether the table has any row, and only all of it can say that once some are
            // dropped.
            if (join.build.filter != null or join.build.semis.len > 0 or join.build.dims.len > 0) return null;
            how.joined_nulls = true;
            how.input_nulls = (table.facts orelse return null).rows == 0;
        } else {
            how.input_nulls = true;
        };
        return try key_ranges.cut(arena, spans, others[0], how);
    }

    fn columnOf(q: *const Query, input: c.RelationId, key: c.ProgramId) ?Origin {
        const program = q.programs.of(key);
        if (program.does != .column) return null;
        return originOf(&q.bound, &q.programs, input, program.does.column);
    }
};

test "summary: matched <= scanned <= rows_in, and the same counts at 1, 3 and 8 workers" {
    const t = std.testing;
    const a = t.allocator;
    const path = "packaging/fixtures/tiny.parquet";
    const sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE id < 5", .{path});
    defer a.free(sql);
    const all = try std.fmt.allocPrint(a, "SELECT id FROM '{s}'", .{path});
    defer a.free(all);
    const limited = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE id < 5 LIMIT 1", .{path});
    defer a.free(limited);
    const joined = try std.fmt.allocPrint(a, "SELECT a.id FROM '{s}' a JOIN '{s}' b ON a.id = b.id WHERE a.id < 2", .{ path, path });
    defer a.free(joined);
    const having = try std.fmt.allocPrint(a, "SELECT \"group\", count(*) AS n FROM '{s}' GROUP BY \"group\" HAVING count(*) > 1", .{path});
    defer a.free(having);
    const footer = try std.fmt.allocPrint(a, "SELECT count(*) AS n FROM '{s}'", .{path});
    defer a.free(footer);

    var first: ?c.Summary = null;
    for ([_]usize{ 1, 3, 8 }) |workers| {
        const got = try counted(a, sql, workers);
        try t.expect(got.rows_matched <= got.rows_scanned);
        try t.expect(got.rows_scanned <= got.rows_in);
        try t.expect(got.rows_in > 0);
        try t.expect(got.bytes_in > 0);
        try t.expectEqual(@as(u64, 1), got.files_in);
        if (first) |want| {
            try t.expectEqual(want.rows_in, got.rows_in);
            try t.expectEqual(want.rows_scanned, got.rows_scanned);
            try t.expectEqual(want.rows_matched, got.rows_matched);
        } else first = got;

        const every = try counted(a, all, workers);
        try t.expectEqual(every.rows_scanned, every.rows_matched);
        try t.expect(every.rows_matched <= every.rows_in);

        const cut = try counted(a, limited, workers);
        try t.expect(cut.rows_matched <= cut.rows_scanned);
        try t.expect(cut.rows_scanned <= cut.rows_in);

        const join = try counted(a, joined, workers);
        try t.expectEqual(@as(u64, 1), join.rows_matched);
        try t.expect(join.rows_matched <= join.rows_scanned);
        try t.expect(join.rows_scanned <= join.rows_in);

        const grouped = try counted(a, having, workers);
        try t.expectEqual(grouped.rows_scanned, grouped.rows_matched);

        const only = try counted(a, footer, workers);
        try t.expectEqual(only.rows_in, only.rows_scanned);
        try t.expectEqual(only.rows_scanned, only.rows_matched);
    }
}

fn counted(a: std.mem.Allocator, sql: []const u8, workers: usize) !c.Summary {
    return countedScan(a, sql, workers, false);
}

fn countedScan(a: std.mem.Allocator, sql: []const u8, workers: usize, scan_all: bool) !c.Summary {
    var q: Query = undefined;
    try q.init(a, sql, .{ .workers = workers, .all_workers = true, .scan_all = scan_all }, null, null);
    defer q.deinit();
    var aw: std.Io.Writer.Allocating = .init(a);
    defer aw.deinit();
    var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
    return (try q.runInto(a, sink.sink(), true)).summary;
}

test "summary: two WHEREs on one arm count the outer one once" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var ids: [10]i64 = .{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9 };
    const fields = [_]c.Field{.{ .name = "id", .meaning = .int64 }};
    const ps = try parquet.ParquetSink.init(a, &fields, null);
    defer ps.deinit();
    const out = ps.sink();
    try out.write(out.ctx, .{ .tile = .{ .len = ids.len, .columns = &.{.{ .data = .{ .int = &ids } }} } });
    try out.commit(out.ctx);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "ids.parquet", .data = ps.committed });
    const path = try tmp.dir.realPathFileAlloc(t.io, "ids.parquet", a);
    defer a.free(path);

    const kept = try std.fmt.allocPrint(a, "SELECT id FROM (SELECT id FROM '{s}' WHERE 1 // (id + 1) < 9) s WHERE id >= 0", .{path});
    defer a.free(kept);
    const none = try std.fmt.allocPrint(a, "SELECT id FROM (SELECT id FROM '{s}' WHERE 1 // (id + 1) < 9) s WHERE id = 999999", .{path});
    defer a.free(none);

    for ([_]usize{ 1, 8 }) |workers| for ([_]bool{ false, true }) |scan_all| {
        const all = try countedScan(a, kept, workers, scan_all);
        try t.expectEqual(@as(u64, 10), all.rows_scanned);
        try t.expectEqual(@as(u64, 10), all.rows_matched);
        const empty = try countedScan(a, none, workers, scan_all);
        try t.expectEqual(@as(u64, 10), empty.rows_scanned);
        try t.expectEqual(@as(u64, 0), empty.rows_matched);
    };
}

test "summary: a LIMIT that every row counts for decodes hardly more than it wants" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const n = 20_000;
    const tile = c.Lease.most_rows;
    const ids = try a.alloc(i64, n);
    defer a.free(ids);
    for (ids, 0..) |*id, i| id.* = @intCast(i);
    const ps = try parquet.ParquetSink.init(a, &.{.{ .name = "id", .meaning = .int64 }}, null);
    defer ps.deinit();
    const out = ps.sink();
    for ([_][2]usize{ .{ 0, tile }, .{ tile, n } }) |part| {
        const some = ids[part[0]..part[1]];
        try out.write(out.ctx, .{ .tile = .{ .len = some.len, .columns = &.{.{ .data = .{ .int = some } }} } });
    }
    try out.commit(out.ctx);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "ids.parquet", .data = ps.committed });
    const path = try tmp.dir.realPathFileAlloc(t.io, "ids.parquet", a);
    defer a.free(path);
    for ([_]struct { []const u8, u64 }{
        .{ "LIMIT 1", 64 },
        .{ "LIMIT 10", 64 },
        .{ "LIMIT 10 OFFSET 60", 128 },
        .{ "LIMIT 65", 128 },
        .{ "LIMIT 129", 256 },
        .{ "LIMIT 17000", n },
        .{ "", n },
        // Nobody knows how many rows it takes.
        .{ "WHERE id % 2 = 0 LIMIT 10", tile },
    }) |case| {
        const sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' {s}", .{ path, case[0] });
        defer a.free(sql);
        errdefer std.debug.print("{s}\n", .{case[0]});
        try t.expectEqual(case[1], (try countedScan(a, sql, 1, false)).rows_scanned);
    }
}

test "with --scan-all a WHERE is told to the reader too, but no dictionary speaks for the rows" {
    const t = std.testing;
    const a = t.allocator;
    const read_counts = @import("read/counts.zig");
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const tile = c.Lease.most_rows;
    const texts = try a.alloc(c.Text, tile);
    defer a.free(texts);
    for (texts, 0..) |*text, i| text.* = if (i % 2 == 0) "even" else "odd";
    const ids = try a.alloc(i64, tile);
    defer a.free(ids);
    for (ids, 0..) |*id, i| id.* = @intCast(i);
    const ps = try parquet.ParquetSink.init(a, &.{ .{ .name = "s", .meaning = .text }, .{ .name = "id", .meaning = .int64 } }, null);
    defer ps.deinit();
    const out = ps.sink();
    for (0..3) |_| try out.write(out.ctx, .{ .tile = .{ .len = tile, .columns = &.{ .{ .data = .{ .bytes = texts } }, .{ .data = .{ .int = ids } } } } });
    try out.commit(out.ctx);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "two.parquet", .data = ps.committed });
    const path = try tmp.dir.realPathFileAlloc(t.io, "two.parquet", a);
    defer a.free(path);
    for ([_]struct { []const u8, u64 }{ .{ "none", 0 }, .{ "odd", 3 * tile / 2 } }) |case| {
        const sql = try std.fmt.allocPrint(a, "SELECT sum(id) AS n FROM '{s}' WHERE concat(s, '') = '{s}'", .{ path, case[0] });
        defer a.free(sql);
        for ([_]bool{ false, true }) |scan_all| {
            errdefer std.debug.print("{s}, {}\n", .{ case[0], scan_all });
            for (std.enums.values(read_counts.What)) |what| _ = read_counts.take(what);
            const summary = try countedScan(a, sql, 1, scan_all);
            try t.expectEqual(case[1], summary.rows_matched);
            // The rest of the row group was passed over only where the dictionary has none.
            const spared = read_counts.take(.ruled_out_by_dictionary) + read_counts.take(.ruled_out_by_filter);
            try t.expectEqual(!scan_all and case[1] == 0, spared > 0);
            try t.expect(read_counts.take(.entries_asked) > 0);
        }
    }
}

test "summary: a WHERE in one arm of a UNION ALL leaves the other arms' rows counted" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var ids: [10]i64 = .{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9 };
    const ps = try parquet.ParquetSink.init(a, &.{.{ .name = "id", .meaning = .int64 }}, null);
    defer ps.deinit();
    const out = ps.sink();
    try out.write(out.ctx, .{ .tile = .{ .len = ids.len, .columns = &.{.{ .data = .{ .int = &ids } }} } });
    try out.commit(out.ctx);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "ids.parquet", .data = ps.committed });
    const path = try tmp.dir.realPathFileAlloc(t.io, "ids.parquet", a);
    defer a.free(path);
    const quoted = try std.fmt.allocPrint(a, "'{s}'", .{path});
    defer a.free(quoted);

    for ([_]struct { sql: []const u8, files: u64, matched: u64 }{
        .{ .sql = "SELECT count(*) AS n FROM (SELECT id FROM $ WHERE id < 3 UNION ALL SELECT id FROM $) u", .files = 2, .matched = 13 },
        .{ .sql = "SELECT count(*) AS n FROM (SELECT id FROM $ UNION ALL SELECT id FROM $ WHERE id < 3) u", .files = 2, .matched = 13 },
        .{ .sql = "SELECT id FROM $ UNION ALL SELECT id FROM $ WHERE id < 3 UNION ALL SELECT id FROM $", .files = 3, .matched = 23 },
        .{ .sql = "SELECT count(*) AS n FROM (SELECT id FROM $ UNION ALL SELECT id FROM $) u", .files = 2, .matched = 20 },
        .{ .sql = "SELECT count(*) AS n FROM (SELECT id FROM $ WHERE id < 3 UNION ALL SELECT id FROM $ WHERE id < 5) u", .files = 2, .matched = 8 },
        .{ .sql = "SELECT count(*) AS n FROM (SELECT id FROM $ WHERE id < 0 UNION ALL SELECT id FROM $) u", .files = 2, .matched = 10 },
        // `b` is joined with a table that has a WHERE, and the other arm isn't.
        .{ .sql = "SELECT count(*) AS n FROM (SELECT a.id FROM $ a JOIN $ b ON a.id = b.id WHERE a.id < 3 UNION ALL SELECT id FROM $) u", .files = 3, .matched = 13 },
        .{ .sql = "SELECT count(*) AS n FROM (SELECT id FROM $ WHERE id < 3 UNION ALL SELECT a.id FROM $ a JOIN $ b ON a.id = b.id) u", .files = 3, .matched = 23 },
        // Here `c` is joined with both arms, and they aren't with each other.
        .{ .sql = "SELECT count(*) AS n FROM (SELECT id FROM $ WHERE id < 3 UNION ALL SELECT id FROM $) u JOIN $ c ON c.id = u.id", .files = 3, .matched = 13 },
        .{ .sql = "SELECT id FROM $ ORDER BY id + (SELECT max(id) FROM $ WHERE id < 3)", .files = 2, .matched = 13 },
        // `x` is read once, for a join with such a table and for an arm of its own.
        .{ .sql = "WITH x AS (SELECT id FROM $) SELECT a.id FROM $ a JOIN x ON a.id = x.id WHERE a.id < 3 UNION ALL SELECT id FROM x", .files = 2, .matched = 13 },
        .{ .sql = "WITH x AS (SELECT id FROM $) SELECT id FROM x UNION ALL SELECT a.id FROM $ a JOIN x ON a.id = x.id WHERE a.id < 0", .files = 2, .matched = 10 },
    }) |one| {
        const sql = try std.mem.replaceOwned(u8, a, one.sql, "$", quoted);
        defer a.free(sql);
        for ([_]usize{ 1, 8 }) |workers| for ([_]bool{ false, true }) |scan_all| {
            const got = try countedScan(a, sql, workers, scan_all);
            errdefer std.debug.print("{s}: {d} workers, scan_all {}\n", .{ one.sql, workers, scan_all });
            try t.expectEqual(10 * one.files, got.rows_in);
            try t.expectEqual(one.matched, got.rows_matched);
            try t.expect(got.rows_matched <= got.rows_scanned and got.rows_scanned <= got.rows_in);
        };
    }
}

test "summary: matched rows are counted in a query of thousands of arms on a small stack" {
    const t = std.testing;
    const a = t.allocator;
    var sql: std.ArrayList(u8) = .empty;
    defer sql.deinit(a);
    const file = "'packaging/fixtures/tiny.parquet'";
    try sql.appendSlice(a, "WITH t AS (SELECT id FROM " ++ file ++ ") SELECT count(*) AS n FROM (SELECT id FROM t");
    for (0..5000) |_| try sql.appendSlice(a, " UNION ALL SELECT id FROM t");
    try sql.appendSlice(a, ") u JOIN " ++ file ++ " b ON b.id = u.id WHERE b.id < 3");
    var q: Query = undefined;
    try q.init(a, sql.items, .{ .workers = 1 }, null, null);
    defer q.deinit();
    const Small = struct {
        q: *Query,
        failed: ?anyerror = null,
        matched: u64 = 0,
        fn run(s: *@This()) void {
            var into: std.Io.Writer.Allocating = .init(t.allocator);
            defer into.deinit();
            var sink = jsonl.Sink.init(s.q.schema(), &into.writer, null);
            const ran = s.q.runInto(t.allocator, sink.sink(), true) catch |err| {
                s.failed = err;
                return;
            };
            s.matched = ran.summary.rows_matched;
        }
    };
    var small: Small = .{ .q = &q };
    const thread = try std.Thread.spawn(.{ .stack_size = 1 << 20 }, Small.run, .{&small});
    thread.join();
    if (small.failed) |err| return err;
    // Those of `b`. All that `t` has is joined with it.
    try t.expectEqual(@as(u64, 2), small.matched);
}

test "summary: a CSV WHERE is counted by the rows step" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(t.io, .{ .sub_path = "ids.csv", .data = "id\n0\n1\n2\n3\n4\n5\n6\n7\n8\n9\n" });
    const path = try tmp.dir.realPathFileAlloc(t.io, "ids.csv", a);
    defer a.free(path);
    const sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE id >= 5", .{path});
    defer a.free(sql);
    for ([_]usize{ 1, 8 }) |workers| for ([_]bool{ false, true }) |scan_all| {
        const got = try countedScan(a, sql, workers, scan_all);
        try t.expectEqual(@as(u64, 10), got.rows_in);
        try t.expectEqual(@as(u64, 10), got.rows_scanned);
        try t.expectEqual(@as(u64, 5), got.rows_matched);
        try t.expect(got.rows_matched <= got.rows_scanned and got.rows_scanned <= got.rows_in);
    };
    const limited = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' WHERE id >= 5 LIMIT 1", .{path});
    defer a.free(limited);
    const cut = try countedScan(a, limited, 1, false);
    try t.expectEqual(@as(u64, 10), cut.rows_in);
}

test "summary: a WHERE after a join counts source rows, not partners" {
    const t = std.testing;
    const a = t.allocator;
    const path = "packaging/fixtures/tiny.parquet";
    const sql = try std.fmt.allocPrint(a, "SELECT a.id FROM '{s}' a LEFT JOIN '{s}' b ON a.id % 1 = b.id % 1 WHERE b.id IS NOT NULL", .{ path, path });
    defer a.free(sql);
    for ([_]usize{ 1, 8 }) |workers| {
        var q: Query = undefined;
        try q.init(a, sql, .{ .workers = workers, .all_workers = true }, null, null);
        defer q.deinit();
        var aw: std.Io.Writer.Allocating = .init(a);
        defer aw.deinit();
        var sink = jsonl.Sink.init(q.schema(), &aw.writer, null);
        const ran = try q.runInto(a, sink.sink(), true);
        try t.expectEqual(@as(u64, 6), ran.summary.rows_in);
        try t.expectEqual(@as(u64, 6), ran.summary.rows_scanned);
        try t.expectEqual(@as(u64, 6), ran.summary.rows_matched);
        try t.expectEqual(@as(u64, 9), ran.written);
        try t.expect(ran.summary.rows_matched <= ran.summary.rows_scanned);
        try t.expect(ran.summary.rows_scanned <= ran.summary.rows_in);
    }
}

test "summary: one worker counts serial recompression as encoding" {
    const t = std.testing;
    const a = t.allocator;
    const sql = "SELECT * FROM 'packaging/fixtures/tiny.parquet'";
    var q: Query = undefined;
    try q.init(a, sql, .{ .workers = 1, .all_workers = true, .copies = true }, null, null);
    defer q.deinit();
    const Slow = struct {
        io: std.Io,
        a: std.mem.Allocator,
        bytes: std.ArrayList(u8) = .empty,
        fn write(ctx: *anyopaque, bytes: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try std.Io.sleep(self.io, .fromMilliseconds(10), .awake);
            try self.bytes.appendSlice(self.a, bytes);
        }
    };
    var target: Slow = .{ .io = t.io, .a = a };
    defer target.bytes.deinit(a);
    var file = parquet.ParquetSink.initTarget(q.schema(), q.parquetLayout(), .{ .ctx = &target, .write = Slow.write });
    defer file.deinit();
    file.options.codec = .GZIP;
    file.timed = true;
    var began_ts: std.posix.timespec = .{ .sec = 0, .nsec = 0 };
    _ = std.posix.system.clock_gettime(std.Io.Threaded.clockToPosix(.awake), &began_ts);
    const began = @as(i64, @intCast(began_ts.sec)) * std.time.ns_per_s + @as(i64, @intCast(began_ts.nsec));
    _ = try q.runInto(a, file.sink(), true);
    var ended_ts: std.posix.timespec = .{ .sec = 0, .nsec = 0 };
    _ = std.posix.system.clock_gettime(std.Io.Threaded.clockToPosix(.awake), &ended_ts);
    const ended = @as(i64, @intCast(ended_ts.sec)) * std.time.ns_per_s + @as(i64, @intCast(ended_ts.nsec));
    const elapsed: u64 = @intCast(ended - began);
    try t.expect(file.chunks_recompressed > 0);
    try t.expect(file.encode_ns > 0);
    try t.expect(file.encode_ns + file.sink_ns <= elapsed);
}

test "summary: a glob of Parquet and CSV counts every file" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var ids: [10]i64 = .{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 9 };
    const fields = [_]c.Field{.{ .name = "id", .meaning = .int64 }};
    const ps = try parquet.ParquetSink.init(a, &fields, null);
    defer ps.deinit();
    const out = ps.sink();
    try out.write(out.ctx, .{ .tile = .{ .len = ids.len, .columns = &.{.{ .data = .{ .int = &ids } }} } });
    try out.commit(out.ctx);
    try tmp.dir.writeFile(t.io, .{ .sub_path = "ids.parquet", .data = ps.committed });
    try tmp.dir.writeFile(t.io, .{ .sub_path = "z.csv", .data = "id\n10\n11\n12\n" });
    const dir = try tmp.dir.realPathFileAlloc(t.io, ".", a);
    defer a.free(dir);
    const sql = try std.fmt.allocPrint(a, "SELECT id FROM '{s}/*'", .{dir});
    defer a.free(sql);
    for ([_]usize{ 1, 8 }) |workers| {
        const got = try counted(a, sql, workers);
        try t.expectEqual(@as(u64, 13), got.rows_in);
        try t.expectEqual(@as(u64, 13), got.rows_scanned);
        try t.expectEqual(@as(u64, 13), got.rows_matched);
        try t.expectEqual(@as(u64, 1), got.row_groups_in);
        try t.expect(got.rows_matched <= got.rows_scanned and got.rows_scanned <= got.rows_in);
    }
}

test "summary: UNION ALL of two CSV files counts both, even under LIMIT" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(t.io, .{ .sub_path = "a.csv", .data = "id\n1\n2\n3\n" });
    try tmp.dir.writeFile(t.io, .{ .sub_path = "b.csv", .data = "id\n4\n5\n6\n7\n" });
    const left = try tmp.dir.realPathFileAlloc(t.io, "a.csv", a);
    defer a.free(left);
    const right = try tmp.dir.realPathFileAlloc(t.io, "b.csv", a);
    defer a.free(right);
    const all = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' UNION ALL SELECT id FROM '{s}'", .{ left, right });
    defer a.free(all);
    const one = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' UNION ALL SELECT id FROM '{s}' LIMIT 1", .{ left, right });
    defer a.free(one);
    const none = try std.fmt.allocPrint(a, "SELECT id FROM '{s}' UNION ALL SELECT id FROM '{s}' LIMIT 0", .{ left, right });
    defer a.free(none);
    for ([_][]const u8{ all, one, none }) |sql| {
        const got = try counted(a, sql, 1);
        try t.expectEqual(@as(u64, 2), got.files_in);
        try t.expectEqual(@as(u64, 7), got.rows_in);
    }
}

test "fanout preparation weighs only columns read in the expanded files" {
    const t = std.testing;
    const from = " FROM 'ci/fixtures/parquet/full_matc*.parquet'";
    for ([_][]const u8{ "SELECT count(*)" ++ from, "SELECT max(n)" ++ from }, 0..) |sql, i| {
        var q: Query = undefined;
        const name = "ci/fixtures/parquet/full_matc*.parquet";
        try q.initCut(t.allocator, .{ .text = .{ .sql = sql }, .split = name, .program = "test" }, &.{name}, .{}, null, null);
        defer q.deinit();
        const files = try q.splitFiles(q.cut.?.split, null);
        try t.expectEqual(1, files.inputs.len);
        try t.expect(files.row_group_counts[0] > 0);
        try t.expectEqual(i == 1, files.read_bytes[0] > 0);
    }
}

/// The only driving table, through derived tables and WITH. A join needs the footers to
/// choose its driving table, so the worker that prepares the query names it instead.
pub fn splitTable(a: std.mem.Allocator, charged: *ledger.Charged, sql: []const u8) !?[]const u8 {
    const parse = lp.arena_create_counted(16 * 1024, Query.countBlock, charged) orelse return error.OutOfMemory;
    defer lp.arena_destroy(parse);
    var node = try admit.parseOne(a, parse, sql, .{});
    // Only a preparation with all the footers can prove the driving table of a join.
    var look: struct {
        join: bool = false,
        pub fn enter(l: *@This(), n: *tree.Node) !tree.Walk {
            switch (n.kind) {
                lp.LP_JOIN_CLAUSE, lp.LP_EXPR_EXISTS => {},
                lp.LP_EXPR_IN => if (n.u.in.select == null) return .children,
                else => return .children,
            }
            l.join = true;
            return .stop;
        }
    } = .{};
    try tree.walk(node, &look);
    if (look.join) return null;
    var names: std.ArrayList(*tree.Node) = .empty;
    while (true) switch (node.kind) {
        lp.LP_STMT_SELECT => {
            if (node.u.select.with) |with| try names.appendSlice(a, tree.list(with.*.u.with.ctes));
            node = node.u.select.from orelse return error.CannotSplit;
        },
        lp.LP_JOIN_CLAUSE => return null,
        lp.LP_FROM_SUBQUERY => node = node.u.from_subquery.select orelse return error.CannotSplit,
        lp.LP_FROM_TABLE => {
            const table = node.u.from_table;
            const name = std.mem.span(table.name);
            if (table.single_quoted == 0) {
                while (names.pop()) |cte| {
                    if (!std.ascii.eqlIgnoreCase(name, try tree.unquoted(a, cte.u.cte.name))) continue;
                    node = cte.u.cte.select orelse return error.CannotSplit;
                    break;
                } else return try a.dupe(u8, name);
                continue;
            }
            return try a.dupe(u8, name);
        },
        else => return error.CannotSplit,
    };
}

test "fanout split name follows the driving input past joins, scalar subqueries and WITH" {
    const t = std.testing;
    var budget: ledger.SharedBudget = .{ .limit = 8 << 20 };
    var charged: ledger.Charged = .{ .child = t.allocator, .budget = &budget };
    defer std.debug.assert(budget.used.load(.monotonic) == 0);
    for ([_][]const u8{
        "SELECT (SELECT count(*) FROM dim) FROM 'f*.parquet'",
        "SELECT count(*) FROM 'f*.parquet' f JOIN dim d ON f.k = d.k",
        "SELECT * FROM (SELECT count(*) FROM 'f*.parquet') t",
        "WITH d AS (SELECT * FROM dim), f AS (SELECT * FROM 'f*.parquet') SELECT * FROM f",
    }) |sql| {
        var tmp = std.heap.ArenaAllocator.init(charged.allocator());
        defer tmp.deinit();
        const split = try splitTable(tmp.allocator(), &charged, sql);
        if (std.mem.indexOf(u8, sql, " JOIN ") != null)
            try t.expect(split == null)
        else
            try t.expectEqualStrings("f*.parquet", split.?);
    }
}

/// Owns the binding of the merged groups until the tail's last row. It has no reader transport.
pub const Gather = struct {
    charged: *ledger.Charged,
    arena: std.heap.ArenaAllocator,
    parse: *lp.arena_t,
    programs: Programs,
    cut: partial.Cut,
    plan: c.Plan,
    schema: c.Schema,

    /// The schema catalog borrows its footer bytes, but every answer is released after add.
    pub fn copySchemas(a: std.mem.Allocator, schemas: partial.Schemas) !partial.Schemas {
        const footers = try a.alloc(MemoryFile, schemas.files.len);
        for (footers, schemas.files) |*copy, file| copy.* = .{
            .name = try a.dupe(u8, file.name),
            .bytes = try a.dupe(u8, file.bytes),
        };
        return .{ .files = footers, .at = schemas.at };
    }

    pub const Order = struct { name: []const u8, desc: bool };
    pub fn init(
        g: *Gather,
        charged: *ledger.Charged,
        question: partial.Question,
        catalog: bind.Catalog,
        orders: []const Order,
        limit: ?usize,
    ) !void {
        g.charged = charged;
        g.arena = .init(charged.allocator());
        errdefer g.arena.deinit();
        const a = g.arena.allocator();
        g.parse = lp.arena_create_counted(16 * 1024, Query.countBlock, charged) orelse return error.OutOfMemory;
        errdefer lp.arena_destroy(g.parse);
        g.programs = .{ .arena = a, .parse = g.parse };
        g.cut = try partial.bind(a, &g.programs, catalog, question);
        if (orders.len != 0) try g.orderBy(orders, limit);
        const bound = &g.cut.bound;
        bound.* = try joins.orderedAfter(a, &g.programs, bound.*, g.cut.group);
        g.plan = try choose.afterGroup(a, bound, &g.programs, g.cut.group, charged.budget.limit);
        g.schema = try Query.answerOf(a, bound, &g.programs, &g.plan);
    }

    /// The flag form names output columns. Use the same typed sort and limit as SQL.
    fn orderBy(g: *Gather, orders: []const Order, limit: ?usize) !void {
        const a = g.arena.allocator();
        const bound = &g.cut.bound;
        const fields = bound.relations[bound.root.index()].schema;
        const keys = try a.alloc(c.SortKey, orders.len);
        for (orders, keys) |order, *key| {
            const slot = for (fields, 0..) |field, i| {
                if (std.mem.eql(u8, field.name, order.name)) break i;
            } else return error.UnknownOrderColumn;
            key.* = .{
                .expr = try g.programs.column(fields, slot),
                .direction = if (order.desc) .desc else .asc,
                .nulls = .last,
            };
        }
        const inputs = try a.dupe(c.RelationId, &.{bound.root});
        const relations = try a.alloc(c.Bound.Relation, bound.relations.len + 1);
        @memcpy(relations[0..bound.relations.len], bound.relations);
        relations[bound.relations.len] = .{
            .inputs = inputs,
            .schema = fields,
            .does = .{ .sort = .{ .keys = keys, .limit = limit } },
        };
        bound.root = .of(bound.relations.len);
        bound.relations = relations;
    }

    pub fn deinit(g: *Gather) void {
        lp.arena_destroy(g.parse);
        g.arena.deinit();
    }

    pub fn finish(g: *Gather, groups: c.MergeableGroups, writer: *std.Io.Writer) !void {
        const bound = &g.cut.bound;
        var sink = json.Sink.initShape(g.schema, bound.shape, writer, null);
        var run: c.Run = .{ .plan = &g.plan };
        try drive.run(.{
            .allocator = g.charged.allocator(),
            .held = g.charged.budget.used.load(.monotonic),
            .open = noRead,
            .start = work.start,
            .borrowed = .{ .schema = bound.relations[g.cut.group.index()].schema, .product = .{ .mergeable = groups } },
        }, &run, sink.sink());
    }

    fn noRead(_: ?*anyopaque, _: c.Lease, _: c.Source, _: c.ReadPlan, _: usize, _: []const c.Cut, _: c.Evaluator, _: c.Lent) anyerror!c.Reader {
        return error.UnexpectedFileRead;
    }
};

test "fanout reads the upper levels of ROLLUP, distinct and joins from merged groups" {
    const t = std.testing;
    const path = "ci/fixtures/parquet/group_order.parquet";
    const from = " FROM '" ++ path ++ "'";
    const grouped = "WITH g AS (SELECT i%3 AS k, count(*) AS n" ++ from ++ " GROUP BY i%3) ";
    const select = "SELECT x.k AS kx, y.k AS ky FROM ";
    // The worker must change the order of this join, without changing the columns of the merged group.
    const below = "WITH g AS (SELECT f.i%5 AS k, sum(d.n) AS s, count(*) AS n FROM 'ci/fixtures/parquet/full_match.parquet' d JOIN '" ++ path ++ "' f ON d.n=f.i GROUP BY f.i%5) ";
    const both = grouped ++ select ++ "g x JOIN (SELECT k FROM g WHERE k<>2) y ON ";
    const order = " ORDER BY x.k, y.k";
    for ([_][]const u8{
        below ++ "SELECT x.k, x.s, y.n FROM g x JOIN g y ON x.k=y.k ORDER BY x.k",
        both ++ "x.k=y.k" ++ order,
        both ++ "x.k>y.k" ++ order,
        // A later empty lookup discards even matching pairs that would fail the cast.
        grouped ++ select ++ "g x JOIN g y ON x.k=y.k AND CAST(CASE WHEN x.k=2 THEN 'bad' ELSE '1' END AS INT)=y.k " ++
            "WHERE x.k IN (SELECT k FROM g WHERE k<0)" ++ order,
        both ++ "x.k=y.k AND CAST(CASE WHEN x.k=2 THEN 'bad' ELSE '1' END AS INT)=y.k" ++ order,
        grouped ++ select ++ "(SELECT k FROM g WHERE k<>2) x JOIN g y ON x.k=y.k AND CAST(CASE WHEN y.k=2 THEN 'bad' ELSE '1' END AS INT)=x.k" ++ order,
        "SELECT count(DISTINCT k) AS n" ++ from,
        "SELECT k, count(*) AS n, sum(i) AS s" ++ from ++ " GROUP BY ROLLUP(k) ORDER BY k",
        "SELECT k, sum(i)+1 AS s" ++ from ++ " GROUP BY k HAVING count(*)>1 ORDER BY s DESC, k LIMIT 5",
        "SELECT k, row_number() OVER (ORDER BY count(*) DESC, k) AS pos" ++ from ++ " GROUP BY k ORDER BY pos LIMIT 4",
    }) |sql| {
        var q: Query = undefined;
        try q.init(t.allocator, sql, .{}, null, null);
        defer q.deinit();
        var expected = std.Io.Writer.Allocating.init(t.allocator);
        defer expected.deinit();
        var sink = json.Sink.initShape(q.schema(), q.shape(), &expected.writer, null);
        _ = try q.run(t.allocator, sink.sink());

        var question: partial.Question = .{ .text = .{ .sql = sql }, .split = path, .program = "test" };
        var budget: ledger.SharedBudget = .{ .limit = 64 << 20 };
        var charged: ledger.Charged = .{ .budget = &budget, .child = t.allocator };
        defer std.debug.assert(budget.used.load(.monotonic) == 0);
        var scratch: std.heap.ArenaAllocator = .init(charged.allocator());
        defer scratch.deinit();
        if (q.bound.sources.len > 1) {
            var prep: Query = undefined;
            try prep.initCut(t.allocator, question, &.{path}, .{}, null, null);
            defer prep.deinit();
            question.settled = try partial.settled(&prep, scratch.allocator());
        }
        var g: Gather = undefined;
        var m: partial.Merger = undefined;
        var ready = false;
        defer if (ready) {
            m.deinit();
            g.deinit();
        };
        for ([_]u32{ 2, 1, 0 }) |i| {
            const share: partial.Share = .{
                .round = @splat(0),
                .index = i,
                .of = 3,
                .files = &.{.{ .path = path, .span = .{ .start = i, .end = i + 1, .of = 3 } }},
            };
            var worker: Query = undefined;
            const part: partial.Part = .{ .question = question, .files = share.files };
            try worker.initSource(t.allocator, .{ .part = part }, null, .{}, null, null);
            defer worker.deinit();
            const answer, _ = try partial.answer(&worker, t.allocator, &share, question.program, 6 << 20, false);
            defer t.allocator.free(answer);
            if (!ready) {
                const a = scratch.allocator();
                const schemas = try partial.Schemas.of(a, answer);
                const owned = try Gather.copySchemas(a, schemas);
                try g.init(&charged, question, owned.catalog(), &.{}, null);
                errdefer g.deinit();
                try m.init(.{ .allocator = charged.allocator(), .bytes = budget.limit }, &g.cut, question.program);
                ready = true;
            }
            try m.add(&share, answer);
        }
        var result = std.Io.Writer.Allocating.init(charged.allocator());
        defer result.deinit();
        try g.finish(try m.finish(), &result.writer);
        try t.expectEqualStrings(expected.written(), result.written());
    }
}

test "FlagQuery.pieces keeps duplicate inputs, checks versions, and rejects out-of-range spans" {
    const t = std.testing;
    const path = "ci/fixtures/parquet/full_match.parquet";
    const runCount = struct {
        fn call(a: std.mem.Allocator, q_in: FlagQuery, diag: ?*Diag) !struct { rows: i64, summary: c.Summary } {
            var q: Query = undefined;
            try q.initSource(a, .{ .flags = q_in }, null, .{}, null, diag);
            defer q.deinit();
            var out = std.Io.Writer.Allocating.init(a);
            defer out.deinit();
            var sink = jsonl.Sink.initShape(q.schema(), q.shape(), &out.writer, diag);
            const run = try q.runInto(a, sink.sink(), false);
            const obj = (try std.json.parseFromSlice(std.json.Value, a, out.written(), .{})).value.object;
            return .{ .rows = obj.get("c").?.integer, .summary = run.summary };
        }
    }.call;
    var arena = std.heap.ArenaAllocator.init(t.allocator);
    defer arena.deinit();
    const a = arena.allocator();

    // Same file twice with different spans (disjoint and overlapping): both occurrences count.
    const disjoint = try runCount(a, .{
        .inputs = &.{ path, path },
        .aggregate = "count(*) AS c",
        .pieces = &.{
            .{ .path = path, .span = .{ .start = 0, .end = 2, .of = null } },
            .{ .path = path, .span = .{ .start = 5, .end = 8, .of = null } },
        },
    }, null);
    try t.expectEqual(@as(i64, 1000), disjoint.rows);
    try t.expectEqual(@as(u64, 2), disjoint.summary.files_in);
    try t.expectEqual(@as(u64, 5), disjoint.summary.row_groups_in);
    try t.expectEqual(@as(u64, 1000), disjoint.summary.rows_in);

    const overlap = try runCount(a, .{
        .inputs = &.{ path, path },
        .aggregate = "count(*) AS c",
        .pieces = &.{
            .{ .path = path, .span = .{ .start = 0, .end = 3, .of = null } },
            .{ .path = path },
        },
    }, null);
    try t.expectEqual(@as(i64, 2200), overlap.rows);
    try t.expectEqual(@as(u64, 11), overlap.summary.row_groups_in);

    // Matching version succeeds; mismatched version fails with SourceChanged naming the file.
    const src = try read.describeMany(null, a, t.allocator, null, &.{path}, .{}, null);
    const matching = try runCount(a, .{
        .inputs = &.{path},
        .aggregate = "count(*) AS c",
        .pieces = &.{.{ .path = path, .span = .{ .start = 0, .end = 2, .of = null }, .version = src.versions[0] }},
    }, null);
    try t.expectEqual(@as(i64, 400), matching.rows);

    var diag: Diag = .{};
    var bad_ver_q: Query = undefined;
    try t.expectError(error.SourceChanged, bad_ver_q.initSource(t.allocator, .{ .flags = .{
        .inputs = &.{path},
        .aggregate = "count(*) AS c",
        .pieces = &.{.{ .path = path, .span = .{ .start = 0, .end = 2, .of = null }, .version = "wrong" }},
    } }, null, .{}, null, &diag));
    try t.expectEqualStrings(path, diag.input.?);

    // `pieces` has one entry per input. A program that fills in `FlagQuery` with another number made a mistake of its own,
    // which no file can cause: InvalidPlan, before any file is opened. The CLI can't ask for this, and the Lambda refuses
    // such a request while reading it.
    var mismatch_q: Query = undefined;
    try t.expectError(error.InvalidPlan, mismatch_q.initSource(t.allocator, .{ .flags = .{
        .inputs = &.{ path, path },
        .aggregate = "count(*) AS c",
        .pieces = &.{.{ .path = path, .span = .{ .start = 0, .end = 1, .of = null } }},
    } }, null, .{}, null, null));

    // A 0-row-group Parquet file accepts [0, 0] and [0, 1, 1], and refuses [0, 1] naming the file.
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const empty_path = try std.fs.path.join(a, &.{ try tmp.dir.realPathFileAlloc(t.io, ".", a), "empty.parquet" });
    {
        var writer_q: Query = undefined;
        try writer_q.init(t.allocator, "SELECT n FROM '" ++ path ++ "' WHERE n < -1", .{}, null, null);
        defer writer_q.deinit();
        var file = try std.Io.Dir.cwd().createFile(t.io, empty_path, .{});
        defer file.close(t.io);
        var target: output_file.Target = .{ .fd = file.handle, .seekable = true };
        var sink = parquet.ParquetSink.initTarget(writer_q.schema(), writer_q.parquetLayout(), target.target());
        defer sink.deinit();
        _ = try writer_q.run(t.allocator, sink.sink());
    }
    try t.expectEqual(@as(i64, 0), (try runCount(a, .{
        .inputs = &.{empty_path},
        .aggregate = "count(*) AS c",
        .pieces = &.{.{ .path = empty_path, .span = .{ .start = 0, .end = 0, .of = null } }},
    }, null)).rows);
    try t.expectEqual(@as(i64, 0), (try runCount(a, .{
        .inputs = &.{empty_path},
        .aggregate = "count(*) AS c",
        .pieces = &.{.{ .path = empty_path, .span = .{ .start = 0, .end = 1, .of = 1 } }},
    }, null)).rows);
    var empty_diag: Diag = .{};
    var empty_bad: Query = undefined;
    try t.expectError(error.RowGroupOutOfRange, empty_bad.initSource(t.allocator, .{ .flags = .{
        .inputs = &.{empty_path},
        .aggregate = "count(*) AS c",
        .pieces = &.{.{ .path = empty_path, .span = .{ .start = 0, .end = 1, .of = null } }},
    } }, null, .{}, null, &empty_diag));
    try t.expectEqualStrings(empty_path, empty_diag.input.?);
}
