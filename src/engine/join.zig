//! A query's join, as the engine runs it (0.6.0): the frontend resolved it by name (`syntax.Join`); here each build
//! side is read into a lookup (`core/join/lookup.zig`), charged to the query's ledger, the probe's footers gain the
//! build columns as virtual leaves (`extend`), and the probe query binds with the lookups as AND conjuncts of its
//! filter. Everything after that is the single-table scan.
const std = @import("std");
const schema = @import("../core/schema.zig");
const metadata = @import("../core/parquet/metadata.zig");
const syntax = @import("../core/expr/syntax.zig");
const expr_ast = @import("../core/expr/ast.zig");
const filter_ast = @import("../core/filter/ast.zig");
const program = @import("../core/expr/program.zig");
const program_check = @import("../core/expr/program_check.zig");
const plan_facts = @import("../core/expr/plan_facts.zig");
const filters = @import("../core/filter/parser.zig");
const lookup = @import("../core/join/lookup.zig");
const core_memory = @import("../core/memory.zig");
const scan_binding = @import("../core/scan/binding.zig");
const local_fs = @import("../local_fs.zig");
const Diag = @import("../core/diag.zig").Diag;
const plans = @import("bound_plan.zig");
const types = @import("types.zig");
const s3 = @import("../io/s3.zig");
const input = @import("input.zig");
const s3_fetch = @import("s3_fetch.zig");
const fanout_plan = @import("fanout_plan.zig");

/// Footers of the local files a join names, for the SQL frontend's binder (`sql_parser.parseSqlJoinPlan`). Each is
/// read once; the build reads its file again here (`prepare`). The plan the binder returns borrows nothing of them, so
/// the caller unmaps them (`deinit`) once it has the plan. Every path kept here is a copy: a caller may hand in a slice
/// of the parser's own arena, which goes with the parse while these maps serve the next one.
pub const LocalSchemas = struct {
    arena: std.mem.Allocator,
    ctx: ?types.Context = null,
    remote_seen: bool = false,
    pin_remote: bool = false,
    max_memory: ?usize = null,
    tail_bytes: u64 = 0,
    seen: std.StringHashMapUnmanaged(*schema.FileMetaData) = .empty,
    /// The remote files' footers. They live in an arena, not in a mapping, so a caller that binds the same query again
    /// (`engine.sql_open`'s retry) hands this map to the next `LocalSchemas` and skips the round trips.
    remote: types.RemoteFooters = .empty,
    /// Holds `remote`, its footers and tails, when set; else `arena` does.
    remote_arena: ?std.mem.Allocator = null,
    read_policies: types.RemoteReadPolicies = .empty,
    maps: std.ArrayList(local_fs.Mapped) = .empty,

    pub fn footer(raw: *const anyopaque, path: []const u8) anyerror!*const schema.FileMetaData {
        const self: *LocalSchemas = @ptrCast(@alignCast(@constCast(raw)));
        const is_remote = s3.isRemoteUrl(path);
        if (is_remote) self.remote_seen = true;
        if (is_remote) {
            if (self.remote.get(path)) |entry| return &entry.meta;
            if (self.ctx == null) return error.JoinNotLocal;
            try self.fetchMany(&.{path});
            return &self.remote.get(path).?.meta;
        }
        if (self.seen.get(path)) |m| return m;
        const m = try self.arena.create(schema.FileMetaData);
        try self.maps.ensureUnusedCapacity(self.arena, 1);
        const opened = try open(self.arena, path);
        self.maps.appendAssumeCapacity(opened.map.?);
        m.* = opened.meta;
        try self.seen.put(self.arena, try self.arena.dupe(u8, path), m);
        return m;
    }

    /// The footers of remote `files` (one bucket), fetched together: their reads go out in parallel over one pool,
    /// under the S3 read concurrency. Joining callers also retain suffix data within the binder's budget.
    pub fn fetchMany(self: *LocalSchemas, paths: []const []const u8) !void {
        const ctx = self.ctx orelse return;
        // The diagnostic of a failed read names its file, and outlives `remote_arena`: the names are the query's.
        const files = try self.arena.alloc([]const u8, paths.len);
        for (paths, files) |path, *f| f.* = try self.arena.dupe(u8, path);
        if (self.pin_remote) for (files) |path| {
            if (self.read_policies.contains(path)) continue;
            const policy = try self.arena.create(s3.ReadPolicy);
            policy.* = .{ .path = path };
            try self.read_policies.put(self.arena, path, policy);
        };
        const args: types.QueryArgs = .{
            .inputs = files,
            .diag = ctx.diag,
            .max_memory = self.max_memory orelse (types.QueryArgs{ .inputs = &.{} }).max_memory,
            .pin_input_generation = self.pin_remote,
            .remote_read_policies = if (self.pin_remote) &self.read_policies else null,
        };
        const window: s3_fetch.FetchWindow = .{
            .limit = args.max_memory,
            .footer_only = true,
            .footer_probe = s3_fetch.FOOTER_PROBE_MIN,
            .binder_tail_bytes = if (self.pin_remote) &self.tail_bytes else null,
        };
        const keep = self.remote_arena orelse self.arena;
        var opened = try input.openInputs(ctx, keep, args, window);
        defer opened.deinit();
        self.remote_seen = true;
        try self.remote.ensureUnusedCapacity(keep, @intCast(files.len));
        for (files, opened.metas, opened.snapshots, opened.inputs) |f, m, snapshot, in| {
            const entry = try keep.create(types.RemoteFooter);
            entry.* = .{ .meta = m, .snapshot = snapshot.?, .rtt_ns = opened.footer_rtt_ns, .tail = in.bytes };
            self.remote.putAssumeCapacity(try keep.dupe(u8, f), entry);
        }
    }

    pub fn deinit(self: *LocalSchemas) void {
        for (self.maps.items) |m| m.unmap();
        self.maps = .empty;
        self.seen = .empty;
    }
};

const Opened = struct { map: ?local_fs.Mapped, bytes: []const u8, meta: schema.FileMetaData };

/// The caller owns the local mapping.
fn open(arena: std.mem.Allocator, path: []const u8) !Opened {
    const m = try local_fs.mapFile(path);
    errdefer m.unmap();
    return .{ .map = m, .bytes = m.bytes, .meta = try metadata.open(arena, m.bytes) };
}

/// What `--explain` says of a join: copied out of the builds, which the query's end releases.
pub const Explained = struct {
    kind: lookup.Kind,
    main: Lookup,
    semis: []const Lookup,
    /// A star's other dimensions, each publishing its own columns.
    dims: []const Lookup,
    /// The group-join's slots and their bytes, when one was admitted.
    group: ?struct { slots: usize, bytes: usize },
    charged: usize,

    pub const Lookup = struct {
        /// Written beside a SEMI join's or a dimension's lookup; the main one's is `Explained.kind`.
        kind: lookup.Kind,
        fk: []const u8,
        input: []const u8,
        key: []const u8,
        structure: []const u8,
        keys: usize,
        bytes: usize,
        columns: []const []const u8,
        semis: []const Lookup,
        /// A snowflake's tables under this build, whose columns it publishes too.
        dims: []const Lookup,

        fn of(a: std.mem.Allocator, l: Leaf) !Lookup {
            const j = l.join;
            const columns = try a.alloc([]const u8, j.payloads.len);
            for (j.payloads, columns) |p, *c| c.* = try a.dupe(u8, p.name);
            const semis = try a.alloc(Lookup, l.semis.len);
            for (l.semis, semis) |s, *out| out.* = try of(a, s);
            const dims = try a.alloc(Lookup, l.dims.len);
            for (l.dims, dims) |d, *out| out.* = try of(a, d);
            return .{
                .kind = j.kind,
                .fk = try a.dupe(u8, l.fk),
                .input = try a.dupe(u8, @import("../core/remote_url.zig").stripQuery(j.build_name)),
                .key = try a.dupe(u8, j.key_name),
                .structure = if (j.cols.len > 1) "composite" else if (j.cols.len == 1) "strings" else @tagName(j.keys),
                .keys = j.n,
                .bytes = j.bytes,
                .columns = columns,
                .semis = semis,
                .dims = dims,
            };
        }
    };
};

/// One lookup conjunct of a filter: the FK it reads, by name, and the build it probes; with that build's own SEMI
/// joins, the inner tables of a chain (`--explain` shows them).
pub const Leaf = struct {
    fk: []const u8,
    /// A composite key's further FK columns, as its build's `key_more`.
    fk_more: []const []const u8 = &.{},
    join: *lookup.Join,
    semis: []const Leaf = &.{},
    dims: []const Leaf = &.{},
    /// The key equalities a build that joins by its first key alone could not pack into the key (`build`): each holds
    /// as a condition after the lookup instead.
    demoted: []Demoted = &.{},

    /// The probe's `fk` equals the build column published as payload `payload`, under `name` once the probe's footer
    /// is at hand (`Prepared.nameDemoted`).
    pub const Demoted = struct { fk: []const u8, payload: usize, name: []const u8 = "" };
};

/// The builds' memory: an arena for their many small pieces, and an exact allocation of its own for each large array (a
/// key map, a payload's codes). In an arena alone each new block is half again the previous one plus the request, so a
/// few large arrays snowball: SF30 orders' 80 MB of map and codes held 152 MB. Used from one thread; all of it goes at
/// `deinit`.
const Store = struct {
    arena: std.heap.ArenaAllocator,
    child: std.mem.Allocator,
    large: std.ArrayList(Large) = .empty,

    const Large = struct { ptr: [*]u8, len: usize, alignment: std.mem.Alignment };
    /// A request of at least this many bytes takes an allocation of its own.
    const large_bytes = 1 << 20;

    fn init(child: std.mem.Allocator) Store {
        return .{ .arena = .init(child), .child = child };
    }

    fn deinit(s: *Store) void {
        for (s.large.items) |l| s.child.rawFree(l.ptr[0..l.len], l.alignment, @returnAddress());
        s.large.deinit(s.child);
        s.arena.deinit();
    }

    /// What the store holds: the arena's blocks and the large arrays.
    fn capacity(s: *const Store) usize {
        var n = s.arena.queryCapacity();
        for (s.large.items) |l| n += l.len;
        return n;
    }

    fn allocator(s: *Store) std.mem.Allocator {
        return .{ .ptr = s, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn find(s: *const Store, ptr: [*]u8) ?usize {
        for (s.large.items, 0..) |l, i| if (l.ptr == ptr) return i;
        return null;
    }

    /// Every request takes an allocation of its own, whatever its size: it draws exactly what it asks for, and so
    /// never sizes the arena's next block.
    fn exactAllocator(s: *Store) std.mem.Allocator {
        return .{ .ptr = s, .vtable = &.{ .alloc = allocExact, .resize = resize, .remap = remap, .free = free } };
    }

    fn alloc(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const s: *Store = @ptrCast(@alignCast(ctx));
        if (len < large_bytes) return s.arena.allocator().rawAlloc(len, alignment, ret);
        return allocExact(ctx, len, alignment, ret);
    }

    fn allocExact(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ret: usize) ?[*]u8 {
        const s: *Store = @ptrCast(@alignCast(ctx));
        s.large.ensureUnusedCapacity(s.child, 1) catch return null;
        const ptr = s.child.rawAlloc(len, alignment, ret) orelse return null;
        s.large.appendAssumeCapacity(.{ .ptr = ptr, .len = len, .alignment = alignment });
        return ptr;
    }

    // A piece stays where it was allocated, whatever it grows to.
    fn resize(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) bool {
        const s: *Store = @ptrCast(@alignCast(ctx));
        const i = s.find(memory.ptr) orelse return s.arena.allocator().rawResize(memory, alignment, new_len, ret);
        if (!s.child.rawResize(memory, alignment, new_len, ret)) return false;
        s.large.items[i].len = new_len;
        return true;
    }

    fn remap(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ret: usize) ?[*]u8 {
        const s: *Store = @ptrCast(@alignCast(ctx));
        const i = s.find(memory.ptr) orelse return s.arena.allocator().rawRemap(memory, alignment, new_len, ret);
        const ptr = s.child.rawRemap(memory, alignment, new_len, ret) orelse return null;
        s.large.items[i].ptr = ptr;
        s.large.items[i].len = new_len;
        return ptr;
    }

    fn free(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ret: usize) void {
        const s: *Store = @ptrCast(@alignCast(ctx));
        const i = s.find(memory.ptr) orelse return s.arena.allocator().rawFree(memory, alignment, ret);
        s.child.rawFree(memory, alignment, ret);
        _ = s.large.swapRemove(i);
    }
};

pub const Prepared = struct {
    /// The probe's own join: its build columns bind as virtual leaves, its group-join folds.
    main: Leaf,
    /// SEMI joins of the probe beside it.
    semis: []const Leaf,
    /// A star's other dimensions: INNER lookups whose build columns bind as virtual leaves too.
    dims: []const Leaf = &.{},
    /// What the builds hold (their arenas' capacity) and a group-join's slots once one is admitted, for `--explain`;
    /// and the group-join's part of it.
    charged: usize = 0,
    group_bytes: usize = 0,
    /// What the programs of this join's query hold on `ledger` (`program_check.attach`), given back at `release`.
    program_bytes: usize = 0,
    ledger: *core_memory.SharedBudget,
    gpa: std.mem.Allocator,
    /// What the query took from its environment (`Context.tuning`).
    tuning: @FieldType(types.Context, "tuning") = .{},
    /// Every allocation a build or the group-join makes draws from the query's ledger as it is made (`charge`): the
    /// builds' structures and dictionaries in `store`, their decode scratch beside it, the group-join's slots and
    /// partials. A build that does not fit refuses while it builds, not after.
    charge: core_memory.Charged = undefined,
    replica_limit: ?usize = null,
    replica_budget: core_memory.SharedBudget = undefined,
    replica_charge: core_memory.Charged = undefined,
    /// The top-level builds, each with what it holds (`Task`): released together.
    tasks: []Task = &.{},
    order: expr_ast.ResultOrder,
    /// The query as written (`syntax.Join.sql`).
    sql: []const u8 = "",
    /// Group-join partials are indexed within one file, so multiple probe files use the generic aggregate.
    single_probe: bool,
    inner: plans.Source = undefined,

    /// The probe query's own binding, with the lookups ANDed into its filter. It binds against footers `extend`
    /// gave the build columns.
    pub fn source(self: *Prepared, inner: plans.Source) plans.Source {
        self.inner = inner;
        return .{ .context = self, .kind = inner.kind, .bind_fn = bind, .join = inner.join, .order = inner.order, .settled = true };
    }

    /// Each publishing build's columns as virtual leaves, the main build's first, in the same order in every footer.
    pub fn extend(self: *Prepared, arena: std.mem.Allocator, meta: *schema.FileMetaData) !void {
        try self.nameDemoted(arena, meta);
        try lookup.extend(self.main.join, arena, meta);
        for (self.dims) |d| try lookup.extend(d.join, arena, meta);
    }

    /// Copy `metas` and append this join's virtual build columns to each footer; returns `metas` unchanged when `joined == null`.
    pub fn extendMetas(arena: std.mem.Allocator, metas: []const schema.FileMetaData, joined: ?*Prepared) ![]const schema.FileMetaData {
        const j = joined orelse return metas;
        const out = try arena.dupe(schema.FileMetaData, metas);
        for (out) |*meta| try j.extend(arena, meta);
        return out;
    }

    /// A demoted key column is a build column the query never named, so it is published under a name of its own: the
    /// column's, with underscores until no column of the probe and no other build column has it and the query spells
    /// it nowhere, as a build column the binder renames (`sql_join.publishedName`). Chosen once, against the first
    /// footer; every probe file has the same columns.
    fn nameDemoted(self: *Prepared, arena: std.mem.Allocator, meta: *const schema.FileMetaData) !void {
        const all = try self.publishing(arena);
        const leaves = try arena.alloc(Leaf, 1 + self.dims.len);
        leaves[0] = self.main;
        @memcpy(leaves[1..], self.dims);
        for (leaves) |l| {
            if (l.demoted.len == 0 or l.demoted[0].name.len != 0) continue;
            const names = try arena.alloc([]const u8, l.join.payloads.len);
            for (l.join.payloads, names) |p, *n| n.* = p.name;
            for (l.demoted) |*d| {
                var name: std.ArrayList(u8) = .empty;
                try name.appendSlice(arena, names[d.payload]);
                while (true) : (try name.append(arena, '_')) {
                    if (syntax.spells(self.sql, name.items)) continue;
                    if (metadata.resolveColumn(meta, name.items)) |_| continue else |err| if (err != error.UnknownColumn) continue;
                    const taken = for (all) |j| {
                        const theirs = for (j.payloads, 0..) |p, i| {
                            if (j == l.join and i == d.payload) continue;
                            if (std.ascii.eqlIgnoreCase(if (j == l.join) names[i] else p.name, name.items)) break true;
                        } else false;
                        if (theirs) break true;
                    } else false;
                    if (!taken) break;
                }
                d.name = name.items;
                names[d.payload] = name.items;
            }
            l.join.publishAs(names);
        }
    }

    /// The column a float key goes by in its refusal: the key itself, or the first FLOAT or DOUBLE column its
    /// expression reads, or with none (`id / 2.0`) the first column of any type.
    fn floatColumn(arena: std.mem.Allocator, meta: *const schema.FileMetaData, key: expr_ast.Expr) !?usize {
        if (key == .col_ref) return key.col_ref.col_idx;
        const reads = try arena.alloc(bool, metadata.leafCount(meta));
        @memset(reads, false);
        key.collectColumns(reads);
        var first: ?usize = null;
        for (reads, 0..) |read, leaf| if (read) {
            const element = metadata.leafSchemaElement(meta, leaf) orelse continue;
            if (element.type == .FLOAT or element.type == .DOUBLE) return leaf;
            if (first == null) first = leaf;
        };
        return first;
    }

    fn attachLookups(
        self: *Prepared,
        arena: std.mem.Allocator,
        meta: *const schema.FileMetaData,
        filter: *?filter_ast.Filter,
        diag: ?*Diag,
        options: plans.Options,
    ) !void {
        // Conditions on build columns come out of the probe's filter: they narrow after the lookups (`Residual`).
        var residual = try self.splitResidual(arena, filter);
        // So does each key equality a build could not pack into its key (`Leaf.demoted`).
        for (self.dims, 0..) |_, i| try demotedConditions(arena, meta, self.dims[i], &residual, diag);
        try demotedConditions(arena, meta, self.main, &residual, diag);
        // A semi or anti build larger than the main one waits for it, unless the residual can raise: it must never see a
        // row the semi drops.
        const late = blk: {
            const deferral = program_check.deferred(.join_residual);
            defer deferral.end();
            break :blk for (residual.items) |r| {
                if (!plan_facts.filterCannotFail(r)) break false;
            } else true;
        };
        for (self.semis) |s| if (!late or s.join.n <= self.main.join.n) {
            filter.* = try withLookup(arena, filter.*, try leafOf(arena, meta, s, diag));
        };
        for (self.dims) |d| filter.* = try withLookup(arena, filter.*, try leafOf(arena, meta, d, diag));
        var main_leaf = try leafOf(arena, meta, self.main, diag);
        if (residual.items.len != 0) main_leaf.lookup.residual = try self.residualOf(arena, residual.items);
        filter.* = try withLookup(arena, filter.*, main_leaf);
        for (self.semis) |s| if (late and s.join.n > self.main.join.n) {
            filter.* = try withLookup(arena, filter.*, try leafOf(arena, meta, s, diag));
        };
        if (options.trust_stats) if (filter.*) |f| {
            filter.* = try filter_ast.trustStats(arena, f);
        };
    }

    fn bind(raw: *const anyopaque, arena: std.mem.Allocator, meta: *const schema.FileMetaData, diag: ?*Diag, options: plans.Options) anyerror!plans.Query {
        const self: *Prepared = @ptrCast(@alignCast(@constCast(raw)));
        var inner_opts = options;
        inner_opts.trust_stats = false;
        inner_opts.attach_program = false;
        var q = try self.inner.bind_fn(self.inner.context, arena, meta, diag, inner_opts);
        const a = switch (q) {
            .aggregate => |*a| a,
            .projection => |*p| {
                try self.attachLookups(arena, meta, &p.filter, diag, options);
                const sort_exprs = try arena.alloc(*const expr_ast.Expr, p.row_keys.len);
                var n_sort: usize = 0;
                for (p.row_keys) |*key| switch (key.spec) {
                    .computed => |*c| {
                        sort_exprs[n_sort] = &c.expr;
                        n_sort += 1;
                    },
                    .passthrough => {},
                };
                const roots: program.RowRoots = .{
                    .items = p.select_items orelse &.{},
                    .filter = if (p.filter) |*f| f else null,
                    .sort_keys = sort_exprs[0..n_sort],
                };
                self.program_bytes += try roots.attachWith(arena, meta, .{ .budget = self.ledger, .tree_plans = self.tuning.tree_plans });
                return q;
            },
        };
        // A join's rows run as their groups (`ResultOrder.repeat`), and a group's FLOAT or DOUBLE key is no row's value:
        // -0.0 groups with 0.0, every NaN with every other, and a FLOAT is held as a DOUBLE.
        if (self.order.repeat != null) for (a.keys orelse &.{}) |k| if (k.typeOf() == .f64) {
            // The refusal names the key's column from its tree: a query refused here has no program, and none is built
            // for a diagnostic.
            const deferral = program_check.deferred(.join_float_key);
            defer deferral.end();
            if (try floatColumn(arena, meta, k)) |leaf| if (try metadata.leafPathSegments(arena, meta, leaf)) |path| {
                Diag.setColumn(diag, path[path.len - 1]);
            };
            return error.JoinRowsFloat;
        };
        try self.attachLookups(arena, meta, &a.filter, diag, options);
        const j = self.main.join;
        // A group-join is admitted for a single probe file, when none exists yet and the query's shape fits one; it is
        // made below, from the calls once they are tied to the program, so its copies carry what ties them.
        const admit = self.single_probe and j.group == null and j.kind == .inner and groupJoinFits(j, a.*);
        // Without a group-join, a GROUP BY key that is a build column another key determines groups by that key alone,
        // and reads once per group (`expr_ast.Fetch`).
        if (j.group == null and !admit) if (a.keys) |keys| {
            a.keys = try self.withFetches(arena, keys);
        };
        const roots: program.AggregateRoots = .{
            .calls = a.calls,
            .keys = a.keys orelse &.{},
            .filter = if (a.filter) |*f| f else null,
        };
        self.program_bytes += try roots.attachWith(arena, meta, .{ .budget = self.ledger, .tree_plans = self.tuning.tree_plans });
        try scan_binding.refuseRepeated(arena, meta, a.calls, a.keys, diag);
        if (admit) {
            const g = groupJoin(self.charge.allocator(), j, a.*, meta) catch |err| {
                Diag.setInput(diag, j.build_name, null);
                Diag.setColumn(diag, j.key_name);
                return if (self.charge.refusal(err) == error.ExceededMemoryBudget) error.JoinBuildExceedsBudget else err;
            };
            self.group_bytes = lookup.GroupJoin.bytesFor(j.n, g.calls);
            self.charged += self.group_bytes;
            j.group = g;
        }
        // Under `post`, ORDER BY and HAVING index the result program's wider row, not the slots' outputs: the
        // group-join then keeps every slot, and the result program ranks and cuts them.
        if (j.group) |g| g.order = if (self.order.post) .{} else self.order;
        return q;
    }

    /// `keys` with each build-column key that another bare key determines marked with how to read it from that key's
    /// value: the join's probe FK determines its build's columns, and a snowflake's FK published through the build
    /// determines that table's columns (`lookup.Payload.via`).
    fn withFetches(self: *const Prepared, arena: std.mem.Allocator, keys: []const expr_ast.Expr) ![]const expr_ast.Expr {
        const all = try self.publishing(arena);
        var out: ?[]expr_ast.Expr = null;
        for (keys, 0..) |k, i| {
            if (k != .col_ref or k.col_ref.fetch != null) continue;
            const ci = k.col_ref.col_idx;
            const j = for (all) |x| {
                if (x.virtualPayload(ci) != null) break x;
            } else continue;
            const q = j.virtualPayload(ci).?;
            // Only a value read back exactly as the scan reads the column: a signed one, from a dictionary of its own
            // lane (a DECIMAL stored as bytes, or an unsigned INT32 the scan zero-extends, stays a key).
            if (k.col_ref.unsigned_32 or k.col_ref.unsigned_64) continue;
            const lane_ok = switch (j.payloads[q].dict) {
                .string => k.col_ref.expr_type == .str,
                .f64 => k.col_ref.expr_type == .f64,
                .i32, .i64 => k.col_ref.expr_type == .i64 or k.col_ref.expr_type == .dec,
                .i128 => false,
            };
            if (!lane_ok) continue;
            const via = j.payloads[q].via;
            // A fetch reads a build row by its integer key: a string or composite key's columns stay GROUP BY keys.
            const by_via = via != null and via.?.inner.ownKey() and
                via.?.inner.fk_read != .no_top_bit and isKey(keys, j.virtual_base + via.?.fk);
            const f: expr_ast.Fetch = if (by_via)
                fetchOf(j.virtual_base + via.?.fk, via.?.inner, via.?.p)
            else if (j.domain == .signed and j.fk_read != .no_top_bit and j.ownKey() and isKey(keys, j.fk_leaf))
                fetchOf(j.fk_leaf, j, q)
            else
                continue;
            if (out == null) out = try arena.dupe(expr_ast.Expr, keys);
            const fp = try arena.create(expr_ast.Fetch);
            fp.* = f;
            out.?[i].col_ref.fetch = fp;
        }
        return out orelse keys;
    }

    fn isKey(keys: []const expr_ast.Expr, leaf: usize) bool {
        for (keys) |k| if (k == .col_ref and k.col_ref.col_idx == leaf) return true;
        return false;
    }

    /// The publishing joins: the main one and a star's other dimensions.
    fn publishing(self: *const Prepared, a: std.mem.Allocator) ![]*const lookup.Join {
        const out = try a.alloc(*const lookup.Join, 1 + self.dims.len);
        out[0] = self.main.join;
        for (self.dims, out[1..]) |d, *o| o.* = d.join;
        return out;
    }

    fn isVirtual(self: *const Prepared, ci: usize) bool {
        if (self.main.join.virtualPayload(ci) != null) return true;
        for (self.dims) |d| if (d.join.virtualPayload(ci) != null) return true;
        return false;
    }

    /// The conjuncts of `filter` that read a build column, taken out of it.
    fn splitResidual(self: *const Prepared, a: std.mem.Allocator, filter: *?filter_ast.Filter) !std.ArrayList(filter_ast.Filter) {
        var out: std.ArrayList(filter_ast.Filter) = .empty;
        const f = filter.* orelse return out;
        const kids: []const filter_ast.Filter = if (f == .and_filter and f.and_filter.in_set == null and !f.and_filter.null_member)
            f.and_filter.children
        else
            (&f)[0..1];
        var kept: std.ArrayList(filter_ast.Filter) = .empty;
        var cols: std.ArrayList(usize) = .empty;
        // The probe's own conjuncts are bound but have no program yet: it is built from the trees this function and
        // its caller make final, at the end of the bind, so these walks are the tree's, by design.
        const deferral = program_check.deferred(.join_residual);
        defer deferral.end();
        for (kids) |k| {
            cols.clearRetainingCapacity();
            try k.collectColumns(&cols, a);
            const reads_build = for (cols.items) |ci| {
                if (self.isVirtual(ci)) break true;
            } else false;
            try (if (reads_build) &out else &kept).append(a, k);
        }
        if (out.items.len == 0) return out;
        filter.* = if (kept.items.len == 0) null else try filter_ast.join(a, true, kept.items);
        return out;
    }

    /// The residual of `conjuncts`: what it reads of the probe (its own columns and each join's FK) and of the builds.
    fn residualOf(self: *const Prepared, a: std.mem.Allocator, conjuncts: []const filter_ast.Filter) !*const filter_ast.Residual {
        const all = try self.publishing(a);
        var reads: std.ArrayList(usize) = .empty;
        var virtual: std.ArrayList(usize) = .empty;
        var joins: std.ArrayList(*const lookup.Join) = .empty;
        var cols: std.ArrayList(usize) = .empty;
        const deferral = program_check.deferred(.join_residual);
        defer deferral.end();
        for (conjuncts) |k| try k.collectColumns(&cols, a);
        for (cols.items) |ci| {
            if (!self.isVirtual(ci)) {
                try reads.append(a, ci);
                continue;
            }
            try virtual.append(a, ci);
            for (all) |j| if (j.virtualPayload(ci) != null) {
                if (std.mem.indexOfScalar(*const lookup.Join, joins.items, j) == null) {
                    try joins.append(a, j);
                    try reads.append(a, j.fk_leaf);
                    try reads.appendSlice(a, j.fk_more);
                }
            };
        }
        const r = try a.create(filter_ast.Residual);
        r.* = .{ .filter = try filter_ast.join(a, true, conjuncts), .reads = reads.items, .virtual = virtual.items, .joins = joins.items };
        return r;
    }

    /// The group-join's answer in place of the empty one the group tables gave, then its slots go back.
    pub fn takeRows(self: *Prepared, gpa: std.mem.Allocator) !?[]const []const @import("../core/scan.zig").AggValue {
        const j = self.main.join;
        const g = j.group orelse return null;
        const rows = try g.rows(j, gpa);
        j.group = null;
        g.deinit();
        return rows;
    }

    /// The join as `--explain` reports it, on `a` (which outlives the builds).
    pub fn explained(self: *const Prepared, a: std.mem.Allocator) !Explained {
        const semis = try a.alloc(Explained.Lookup, self.semis.len);
        for (self.semis, semis) |s, *out| out.* = try Explained.Lookup.of(a, s);
        const dims = try a.alloc(Explained.Lookup, self.dims.len);
        for (self.dims, dims) |d, *out| out.* = try Explained.Lookup.of(a, d);
        return .{
            .kind = self.main.join.kind,
            .main = try Explained.Lookup.of(a, self.main),
            .semis = semis,
            .dims = dims,
            .group = if (self.group_bytes != 0) .{ .slots = self.main.join.n, .bytes = self.group_bytes } else null,
            .charged = self.charged,
        };
    }

    /// A refusal of the join's own allocations, named as the ledger's (`error.ExceededMemoryBudget`).
    pub fn refusal(self: *const Prepared, err: anytype) @TypeOf(self.charge.refusal(err)) {
        return self.charge.refusal(err);
    }

    /// Deferred build strings are read at the result cut, after `build` checked its file: one changed since refuses.
    pub fn recordSources(self: *const Prepared, observed: *types.ObservedSources, diag: ?*Diag) !void {
        for (self.tasks) |task| {
            for (task.opened.items) |opened| try opened.recordSources(observed, diag);
        }
    }

    pub fn intact(self: *const Prepared) error{InputChanged}!void {
        for (self.tasks) |t| for (t.maps.items) |h| try h.map.intact(h.path);
    }

    /// Everything the join holds goes back: a group-join whose rows were not taken (an explained or failed query),
    /// the builds, their mappings.
    pub fn release(self: *Prepared) void {
        self.ledger.release(self.program_bytes);
        self.program_bytes = 0;
        if (self.main.join.group) |g| {
            self.main.join.group = null;
            g.deinit();
        }
        self.releaseBuilds();
    }

    fn releaseBuilds(self: *Prepared) void {
        const trace = self.tuning.join_trace;
        const start = if (trace) @import("../clock.zig").monoNs() else 0;
        for (self.tasks) |*t| t.release();
        self.tasks = &.{};
        if (trace) @import("../core/remote_url.zig").tracePrint("join tail: build release {d:.2} ms\n", .{
            @as(f64, @floatFromInt(@import("../clock.zig").monoNs() - start)) / 1e6,
        });
    }
};

/// `l`'s demoted key equalities as conditions, `fk = <the build column>`, bound against the probe's footer with the
/// build columns in it.
fn demotedConditions(arena: std.mem.Allocator, meta: *const schema.FileMetaData, l: Leaf, out: *std.ArrayList(filter_ast.Filter), diag: ?*Diag) !void {
    for (l.demoted) |d| {
        const sides = try arena.alloc(syntax.Expr, 2);
        sides[0] = .{ .column = d.fk };
        sides[1] = .{ .column = d.name };
        try out.append(arena, try filters.bindSyntax(arena, .{ .expr_compare = .{ .left = &sides[0], .op = .Eq, .right = &sides[1] } }, meta, diag));
    }
}

pub fn leafOf(arena: std.mem.Allocator, meta: *const schema.FileMetaData, l: Leaf, diag: ?*Diag) !filter_ast.Filter {
    const j = l.join;
    const leaves = try arena.alloc(usize, 1 + l.fk_more.len);
    for (leaves, 0..) |*leaf, i| {
        const name = if (i == 0) l.fk else l.fk_more[i - 1];
        leaf.* = metadata.resolveColumn(meta, name) catch |err| {
            Diag.setColumn(diag, name);
            return err;
        };
        // Each FK column must compare with its key column (`lookup.KeyDomain.reads`).
        const key: ?lookup.KeyDomain = if (i == 0) j.domain else if (i < j.cols.len) j.cols[i].domain else null;
        const own = if (metadata.leafSchemaElement(meta, leaf.*)) |e| lookup.KeyDomain.of(e) else null;
        const read = (if (key != null and own != null) own.?.reads(key.?) else null) orelse {
            Diag.setColumn(diag, name);
            return error.JoinKeyTypeMismatch;
        };
        if (i == 0) j.fk_read = read;
        if (i < j.cols.len) @constCast(j.cols)[i].fk_read = read;
    }
    if (j.publishes) {
        j.fk_leaf = leaves[0];
        j.fk_more = leaves[1..];
    }
    return .{ .lookup = .{ .col_idx = leaves[0], .more = leaves[1..], .join = j } };
}

/// The filter's top-level AND with the lookup last: the cheaper conjuncts narrow first.
pub fn withLookup(arena: std.mem.Allocator, f: ?filter_ast.Filter, leaf: filter_ast.Filter) !filter_ast.Filter {
    const base = f orelse return leaf;
    if (base == .and_filter and base.and_filter.in_set == null and !base.and_filter.null_member) {
        const kids = try arena.alloc(filter_ast.Filter, base.and_filter.children.len + 1);
        @memcpy(kids[0 .. kids.len - 1], base.and_filter.children);
        kids[kids.len - 1] = leaf;
        return .{ .and_filter = .{ .children = kids } };
    }
    const kids = try arena.alloc(filter_ast.Filter, 2);
    kids[0] = base;
    kids[1] = leaf;
    return .{ .and_filter = .{ .children = kids } };
}

/// Whether the query takes a group-join: the FK is a GROUP BY key and every other key is a build column (each group is
/// one build slot) and every aggregate is one the slots fold; else the query groups as any other.
fn groupJoinFits(j: *const lookup.Join, q: plans.Aggregate) bool {
    // An ANTI join's rows have no slot, and a LEFT join's misses none: their groups are the probe's own. A string or
    // composite key's slot gives back what its columns pack to, not the FK's value.
    if (j.kind == .anti or j.kind == .left or !j.ownKey()) return false;
    for (j.payloads) |p| if (p.deferred != null) return false;
    const keys = q.keys orelse return false;
    const outputs = q.outputs orelse return false;
    // Build columns alone (GROUP BY a dimension attribute) gather many slots into one group.
    var by_fk = false;
    for (keys) |k| {
        if (k != .col_ref) return false;
        const ci = k.col_ref.col_idx;
        if (ci != j.fk_leaf and j.virtualPayload(ci) == null) return false;
        by_fk = by_fk or ci == j.fk_leaf;
    }
    if (!by_fk) return false;
    for (q.calls) |c| {
        if (c.where != null or c.state or c.offset != 0 or c.as_date) return false;
        switch (c.func) {
            .sum, .count, .min, .max => if (c.result != .f64 and c.result != .i64) return false,
            .avg => if (c.result != .avg_f64) return false,
            else => return false,
        }
    }
    for (outputs) |o| if (o.derived != null) return false;
    return true;
}

/// The group-join of a query that fits one (`groupJoinFits`). It copies the calls' arguments, so it is made from calls
/// already tied to the query's program: the copies carry what ties them.
fn groupJoin(gpa: std.mem.Allocator, j: *lookup.Join, q: plans.Aggregate, meta: *const schema.FileMetaData) !*lookup.GroupJoin {
    const keys = q.keys.?;
    const outputs = q.outputs.?;
    const G = lookup.GroupJoin;
    // Each array is the group-join's once `init` succeeds, and freed here when anything refuses before.
    const leaves = try gpa.alloc(usize, keys.len);
    errdefer gpa.free(leaves);
    for (keys, leaves) |k, *leaf| leaf.* = k.col_ref.col_idx;
    const calls = try gpa.alloc(G.Call, q.calls.len);
    errdefer gpa.free(calls);
    for (q.calls, calls) |c, *out| out.* = .{
        .func = switch (c.func) {
            .sum => .sum,
            .count => .count,
            .min => .min,
            .max => .max,
            .avg => .avg,
            else => unreachable,
        },
        .arg = c.arg,
        // An avg sums in its argument's lane.
        .lane = if (c.result == .f64 or (c.func == .avg and c.arg.?.typeOf() == .f64)) .f64 else .i64,
    };
    const outs = try gpa.alloc(G.Output, outputs.len);
    errdefer gpa.free(outs);
    for (outputs, outs) |o, *out| out.* = switch (o.source) {
        .key => |k| .{ .key = k },
        .agg => |a| .{ .agg = a },
    };
    return try G.init(gpa, j, leaves, calls, outs, meta.row_groups.items.len);
}

/// A reduced INNER edge keeps the INNER join's unique keys; a SEMI or ANTI join the query wrote takes duplicates.
fn semiKind(s: syntax.Semi) lookup.Kind {
    return if (s.anti) .anti else if (s.unique) .inner else .semi;
}

/// One top-level build (the main join, a SEMI join of the probe, a star's dimension) and everything it holds: its
/// arena, its store, the build files' mappings. The builds are independent, so each runs on a thread of its own
/// beside the others (a chain's inner builds run inside their outer build's task, before it). The mappings are held
/// for the query: virtual leaves bind by the payloads' names, which the build footers own.
const Task = struct {
    p: *Prepared,
    ctx: types.Context,
    snapshot: std.crypto.hash.sha2.Sha256 = .init(.{}),
    threads: usize,
    edge: Edge,
    build: syntax.Build,
    query: ?*const @import("../core/meaning.zig").ParsedQuery = null,
    remote_footers: ?*const types.RemoteFooters = null,
    source_snapshots: ?*const types.SourceSnapshots = null,
    remote_read_policies: ?*const types.RemoteReadPolicies = null,
    kind: lookup.Kind,
    arena: std.heap.ArenaAllocator,
    store: Store,
    aligned_store: Store,
    aligned: ?types.AlignedJoin = null,
    opened: std.ArrayList(input.OpenedInputs) = .empty,
    aligned_source_bytes: usize = 0,
    maps: std.ArrayList(struct { map: local_fs.Mapped, path: []const u8 }) = .empty,
    charged: usize = 0,
    diag: Diag = .{},
    leaf: Leaf = undefined,
    err: ?anyerror = null,
    /// Its place among the query's builds, and the first of them that failed (`lookup.Spec.Others`).
    place: usize = 0,
    failed: *std.atomic.Value(usize),

    fn run(t: *Task) void {
        t.leaf = build(t, t.edge, t.build, t.kind, t.aligned, .outer) catch |err| {
            t.err = err;
            _ = t.failed.fetchMin(t.place, .monotonic);
            return;
        };
    }

    fn release(t: *Task) void {
        for (t.opened.items) |*opened| opened.deinit();
        t.aligned_store.deinit();
        t.store.deinit();
        for (t.maps.items) |h| h.map.unmap();
        t.arena.deinit();
    }
};

/// How a build joins its parent: the parent's FK columns, and the further key columns when the binder wrote them
/// beside the FK rather than in the build (`syntax.Build.key_more`, which the engine reads).
const Edge = struct {
    fk: []const u8,
    fk_more: []const []const u8 = &.{},
    key_more: []const []const u8 = &.{},
    /// An ANTI join that is a NOT EXISTS, not a NOT IN.
    not_exists: bool = false,
    /// The build may join by its first key alone when its composite key cannot be packed, the other key equalities
    /// then conditions after the lookup (`Leaf.demoted`): a top-level INNER build, whose columns the probe reads and
    /// whose misses drop the row either way.
    demotes: bool = false,

    fn of(x: anytype) Edge {
        return .{
            .fk = x.fk,
            .fk_more = x.fk_more,
            .key_more = x.key_more,
            .not_exists = if (@hasField(@TypeOf(x), "not_exists")) x.not_exists else false,
        };
    }
};

/// Read one build side (its own SEMI joins first) into the lookup conjunct on its edge's FK, charged to the ledger as
/// it is read.
/// `ZPQ_JOIN_BLOOM=1` gives every hashed build a Bloom filter and `=0` none, for tests of either path; by default a
/// build takes one where its table outgrows a worker's L2.
fn bloomFromEnv(env: std.process.Environ) @FieldType(lookup.Spec, "bloom") {
    const env_mod = @import("env.zig");
    if (env_mod.envFlag(env, "ZPQ_JOIN_BLOOM")) return .on;
    if (env_mod.envDisables(env, "ZPQ_JOIN_BLOOM")) return .off;
    return .auto;
}

fn build(t: *Task, edge: Edge, build_syntax: syntax.Build, kind: lookup.Kind, aligned: ?types.AlignedJoin, depth: enum { outer, inner }) !Leaf {
    var b = build_syntax;
    if (b.key_more.len == 0) b.key_more = edge.key_more;
    const fk = edge.fk;
    if (b.key_more.len != edge.fk_more.len) return error.JoinKeyNotFound;
    // `NOT IN` over a row of columns has its own NULL rules, which the lookup's one `null_key` does not hold.
    if (kind == .anti and b.key_more.len != 0 and !edge.not_exists) return error.JoinNotInComposite;
    const arena = t.arena.allocator();
    const p = t.p;
    const diag = &t.diag;
    try t.maps.ensureUnusedCapacity(arena, 1);
    const file = (if (s3.isRemoteUrl(b.path)) openRemote(t, b, aligned) else open(arena, b.path)) catch |err| {
        Diag.setInput(diag, b.path, err);
        return err;
    };
    if (file.map) |m| t.maps.appendAssumeCapacity(.{ .map = m, .path = b.path });
    const meta = try arena.create(schema.FileMetaData);
    meta.* = file.meta;
    const filter_syntax = if (aligned) |selection| try fanout_plan.intervalFilter(arena, b.filter, b.key, selection.low, selection.high) else b.filter;
    var filter: ?filter_ast.Filter = if (filter_syntax) |f| try filters.bindSyntax(arena, f, meta, diag) else null;
    const semis = try arena.alloc(Leaf, b.semis.len);
    for (b.semis, semis) |s, *inner| {
        inner.* = try build(t, .of(s), s.build, semiKind(s), null, .inner);
        inner.join.not_exists = s.not_exists;
        filter = try withLookup(arena, filter, try leafOf(arena, meta, inner.*, diag));
    }
    // A snowflake's tables under this build: INNER lookups of its filter, whose columns it publishes (`lookup.chain`).
    const dims = try arena.alloc(Leaf, b.dims.len);
    for (b.dims, dims) |d, *inner| {
        inner.* = try build(t, .of(d), d.build, .inner, null, .inner);
        filter = try withLookup(arena, filter, try leafOf(arena, meta, inner.*, diag));
    }
    const payload = try arena.alloc(usize, b.columns.len);
    for (b.columns, payload) |name, *leaf| leaf.* = metadata.resolveColumn(meta, name) catch |err| {
        Diag.setColumn(diag, name);
        return err;
    };
    const key = metadata.resolveColumn(meta, b.key) catch |err| {
        Diag.setColumn(diag, b.key);
        return err;
    };
    const key_more = try arena.alloc(usize, b.key_more.len);
    for (b.key_more, key_more) |name, *leaf| leaf.* = metadata.resolveColumn(meta, name) catch |err| {
        Diag.setColumn(diag, name);
        return err;
    };
    // This build's filter is read by its own scan, outside the probe's plan: it has its program, made from the trees as
    // they are now.
    const roots: program.RowRoots = .{ .filter = if (filter) |*f| f else null };
    // The build's filter is answered by the tree here: a task of its own, with no end to give a charge back at.
    _ = try roots.attach(arena, meta, null);
    const store = if (aligned != null) &t.aligned_store else &t.store;
    const before = store.capacity();
    const spec: lookup.Spec = .{
        .kind = kind,
        .build_name = b.path,
        .key_name = b.key,
        .key = key,
        .key_more = key_more,
        .payload = payload,
        .deferred = if (file.map == null) &.{} else try deferredPayloads(arena, t.query, b, fk, meta, payload),
        .filter = filter,
        .threads = t.threads,
        .budget = p.ledger.available(),
        .bloom = bloomFromEnv(t.ctx.env),
        .trace = t.ctx.tuning.join_trace,
        .exact = store.exactAllocator(),
        .others = .{ .failed = t.failed, .place = t.place, .inner = depth == .inner },
    };
    var demoted: []Leaf.Demoted = &.{};
    const j = lookup.build(store.allocator(), p.charge.allocator(), file.bytes, meta, spec) catch |packed_err| blk: {
        // A composite key whose columns span more values together than a key holds: when the first column alone is
        // a key of the build (unique), the join is that key's, and the other equalities are conditions on the rows
        // it finds. That is the plan a second equality had before keys were composite, with the same answer. A first
        // column that repeats is no key: the refusal stands.
        const alone = if (packed_err == error.JoinKeyRange and edge.demotes and aligned == null) one: {
            var single = spec;
            single.key_more = &.{};
            single.payload = try std.mem.concat(arena, usize, &.{ payload, key_more });
            break :one lookup.build(store.allocator(), p.charge.allocator(), file.bytes, meta, single) catch |err|
                if (err == error.DuplicateBuildKey) null else return buildRefusal(p, diag, b, err);
        } else null;
        const first = alone orelse return buildRefusal(p, diag, b, packed_err);
        demoted = try arena.alloc(Leaf.Demoted, key_more.len);
        for (demoted, edge.fk_more, payload.len..) |*d, name, at| d.* = .{ .fk = name, .payload = at };
        break :blk first;
    };
    j.publishAs(b.columns_as);
    // The binder publishes each FK column a snowflake's table reads.
    for (b.dims, dims) |d, inner| {
        const at = try arena.alloc(usize, 1 + d.fk_more.len);
        for (at, 0..) |*column, k| {
            const fk_name = if (k == 0) d.fk else d.fk_more[k - 1];
            column.* = for (b.columns, 0..) |name, i| {
                if (std.mem.eql(u8, name, fk_name)) break i;
            } else return error.JoinKeyNotFound;
        }
        lookup.chain(store.allocator(), j, at, inner.join) catch |err| {
            Diag.setInput(diag, b.path, null);
            Diag.setColumn(diag, d.fk);
            return if (p.charge.refusal(err) == error.ExceededMemoryBudget) error.JoinBuildExceedsBudget else err;
        };
    }
    // The build read its file whole: one that changed meanwhile refuses, as a scanned input does.
    if (file.map) |m| m.intact(b.path) catch |err| {
        Diag.setInput(diag, b.path, err);
        return err;
    };
    j.bytes = store.capacity() - before;
    t.charged += j.bytes;
    return .{ .fk = fk, .fk_more = if (demoted.len == 0) edge.fk_more else &.{}, .join = j, .semis = semis, .dims = dims, .demoted = demoted };
}

/// A build's refusal, with what it was about: the ledger's when the build did not fit.
fn buildRefusal(p: *Prepared, diag: *Diag, b: syntax.Build, err: anyerror) anyerror {
    Diag.setInput(diag, b.path, null);
    Diag.setColumn(diag, b.key);
    return if (p.charge.refusal(err) == error.ExceededMemoryBudget) error.JoinBuildExceedsBudget else err;
}

/// Read every build of `args`' join; null for a query without one.
pub fn prepare(ctx: types.Context, arena: std.mem.Allocator, args: types.QueryArgs, ledger: *core_memory.SharedBudget) !?*Prepared {
    const gpa = ctx.gpa;
    const source = args.plan_source orelse return null;
    const sj = source.join orelse return null;
    const threads = if (args.parallelism == 0) std.Thread.getCpuCount() catch 1 else args.parallelism;
    const p = try arena.create(Prepared);
    const agg_order = args.aggregateOrder();
    p.* = .{ .main = undefined, .semis = &.{}, .ledger = ledger, .gpa = gpa, .tuning = ctx.tuning, .order = agg_order, .sql = sj.sql, .single_probe = args.inputs.len == 1 };
    // Whether `gpa` can grow a block in place depends on what it allocated before, and the stores' arenas size their next
    // block by what they grew, so a build near its budget drew differently from one run to the next: a refusal that
    // varied with the heap's history, and across the modes of one test.
    p.charge = .{ .child = gpa, .budget = ledger };
    p.replica_limit = args.replicated_join_limit;
    p.replica_budget = .{ .limit = args.replicated_join_limit orelse ledger.limit, .parent = ledger };
    p.replica_charge = .{ .child = gpa, .budget = &p.replica_budget };
    const retained = if (p.replica_limit != null) p.replica_charge.allocator() else p.charge.allocator();
    // No group-join exists before the probe binds.
    errdefer p.releaseBuilds();
    // The main build, the probe's SEMI joins, then a star's dimensions: one task each.
    const tasks = try arena.alloc(Task, 1 + sj.semis.len + sj.dims.len);
    var failed: std.atomic.Value(usize) = .init(lookup.Spec.Others.none);
    const task: Task = .{
        .p = p,
        .failed = &failed,
        .ctx = ctx,
        .threads = threads,
        .remote_footers = args.remote_footers,
        .source_snapshots = args.source_snapshots,
        .remote_read_policies = args.remote_read_policies,
        .edge = undefined,
        .build = undefined,
        .query = if (!(args.typed_answer and args.output != null) and agg_order.limit != null and
            !@import("env.zig").envDisables(ctx.env, "ZPQ_GROUP_KEY_FD") and
            !@import("env.zig").envDisables(ctx.env, "ZPQ_LATE_FETCH") and
            !@import("env.zig").envDisables(ctx.env, "ZPQ_JOIN_LATE_PAYLOAD")) deferredSyntax(source) else null,
        .kind = undefined,
        .arena = .init(if (args.aligned_join != null) p.charge.allocator() else if (p.replica_limit != null) retained else gpa),
        .store = .init(retained),
        .aligned_store = .init(p.charge.allocator()),
    };
    // A copy of an arena or a store that has allocated nothing is a fresh one.
    for (tasks, 0..) |*t, i| {
        t.* = task;
        t.place = i;
    }
    tasks[0].edge = .of(sj.*);
    tasks[0].edge.demotes = sj.kind == .inner;
    tasks[0].build = sj.build;
    tasks[0].aligned = args.aligned_join;
    tasks[0].kind = switch (sj.kind) {
        inline else => |k| @field(lookup.Kind, @tagName(k)),
    };
    for (sj.semis, tasks[1..][0..sj.semis.len]) |s, *t| {
        t.edge = .of(s);
        t.build = s.build;
        t.kind = semiKind(s);
    }
    for (sj.dims, tasks[1 + sj.semis.len ..]) |d, *t| {
        t.edge = .of(d);
        t.edge.demotes = !d.left;
        t.build = d.build;
        t.kind = if (d.left) .left else .inner;
    }
    p.tasks = tasks;
    runTasks(tasks);
    // The first failing build's error, in the order the query names them, whatever the scheduling.
    for (tasks) |*t| if (t.err) |err| if (err != error.JoinAbandoned) {
        if (args.diag) |d| {
            d.column = t.diag.column;
            d.unknown = t.diag.unknown;
            d.input = t.diag.input;
            d.cause = t.diag.cause;
            d.detail = t.diag.detail;
        }
        // S3 wraps allocator failures (including signing scratch) as transport errors.
        if (p.charge.refused.load(.monotonic) or (p.replica_limit != null and p.replica_charge.refused.load(.monotonic))) {
            if (args.diag) |d| d.cause = error.JoinBuildExceedsBudget;
            return error.JoinBuildExceedsBudget;
        }
        return err;
    };
    for (tasks) |t| p.charged += t.charged;
    if (p.replica_limit != null) p.charged = p.replica_budget.used.load(.monotonic);
    for (tasks) |t| {
        p.charged += t.aligned_store.capacity() + t.aligned_source_bytes;
    }
    p.main = tasks[0].leaf;
    p.main.join.not_exists = sj.not_exists;
    p.main.join.main = true;
    p.main.join.publishes = true;
    const semis = try arena.alloc(Leaf, sj.semis.len);
    for (semis, tasks[1..][0..sj.semis.len], sj.semis) |*out, t, s| {
        out.* = t.leaf;
        out.join.not_exists = s.not_exists;
    }
    // A star's dimensions publish after the main build, each with its own slots.
    const dims = try arena.alloc(Leaf, sj.dims.len);
    for (dims, tasks[1 + sj.semis.len ..], 1..) |*out, t, slot| {
        out.* = t.leaf;
        out.join.publishes = true;
        out.join.slot_index = slot;
    }
    p.semis = semis;
    p.dims = dims;
    return p;
}

/// Every task at once, the first on this thread; a thread that cannot start runs its task here instead. Each build
/// parallelizes over its row groups as well, so a large build and a small one share the cores rather than queue.
fn runTasks(tasks: []Task) void {
    var threads: [64]?std.Thread = @splat(null);
    for (tasks[1..], 0..) |*t, i| {
        if (i < threads.len) threads[i] = std.Thread.spawn(.{}, Task.run, .{t}) catch null;
        if (i >= threads.len or threads[i] == null) t.run();
    }
    tasks[0].run();
    for (threads) |th| if (th) |x| x.join();
}

test "a build store's exact allocator draws just what it is asked for, outside the arena, and frees it with the store" {
    var s: Store = .init(std.testing.allocator);
    defer s.deinit();
    const arena_before = s.arena.queryCapacity();
    const filter = try s.exactAllocator().alloc(u64, 4096);
    @memset(filter, 0);
    try std.testing.expectEqual(arena_before, s.arena.queryCapacity());
    try std.testing.expectEqual(arena_before + 4096 * @sizeOf(u64), s.capacity());
}

test "a build store gives each large array its own allocation and frees it all" {
    var s: Store = .init(std.testing.allocator);
    defer s.deinit();
    const a = s.allocator();
    const small = try a.alloc(u8, 100);
    _ = small;
    const big = try a.alloc(u64, Store.large_bytes / 8);
    try std.testing.expectEqual(@as(usize, 1), s.large.items.len);
    const bigger = try a.alloc(u32, Store.large_bytes);
    // Exact: the arena's block plus the two arrays, not a block half again their size.
    try std.testing.expectEqual(s.arena.queryCapacity() + Store.large_bytes + 4 * Store.large_bytes, s.capacity());
    a.free(big);
    try std.testing.expectEqual(@as(usize, 1), s.large.items.len);
    try std.testing.expectEqual(@as(*anyopaque, @ptrCast(bigger.ptr)), @as(*anyopaque, @ptrCast(s.large.items[0].ptr)));
    // A list that outgrows the threshold keeps working through resize, remap and free.
    var list: std.ArrayList(u8) = .empty;
    defer list.deinit(a);
    for (0..3 * Store.large_bytes) |i| try list.append(a, @truncate(i));
    try std.testing.expectEqual(@as(u8, @truncate(3 * Store.large_bytes - 1)), list.items[list.items.len - 1]);
}

/// The lookup consumes a compact file too: existing S3 fetch/rebase selects only its columns, without pruning rows
/// the lookup itself will filter. Nested dimensions retain their own replicated allocator and complete input.
fn openRemote(t: *Task, b: syntax.Build, aligned: ?types.AlignedJoin) !Opened {
    if (!s3.isRemoteUrl(b.path)) return error.ReplicatedJoinNeedsS3;
    if (aligned) |selection| if (selection.build.of != null) return error.AlignedJoinBadRange;
    var ctx = t.ctx;
    ctx.diag = &t.diag;
    ctx.pool_gpa = ctx.pool_gpa orelse ctx.gpa;
    ctx.gpa = if (aligned != null) t.p.charge.allocator() else t.p.replica_charge.allocator();
    var cache: plans.Cache = .{};
    const source: plans.Source = .{ .context = &b, .kind = .rows, .bind_fn = buildColumns };
    const args: types.QueryArgs = .{
        .inputs = &.{b.path},
        .plan_source = source,
        .plan_cache = &cache,
        .row_groups = if (aligned) |selection| &.{selection.build} else null,
        .input_snapshots = if (aligned) |selection| &.{selection.build_snapshot} else null,
        .source_snapshots = t.source_snapshots,
        .pin_input_generation = true,
        .remote_footers = t.remote_footers,
        .remote_read_policies = t.remote_read_policies,
        .max_memory = if (aligned != null) t.p.ledger.available() else t.p.replica_budget.available(),
        .parallelism = t.threads,
        .diag = &t.diag,
    };
    var opened = try input.openInputs(ctx, t.arena.allocator(), args, .{ .limit = std.math.maxInt(u64) });
    errdefer opened.deinit();
    const metas = try input.materializeMetas(t.arena.allocator(), opened, &t.diag, null);
    const snapshot = opened.snapshots[0] orelse return error.JoinBuildNoSnapshot;
    if (snapshot.etag.len == 0 or std.mem.startsWith(u8, snapshot.etag, "W/")) return error.JoinBuildNoSnapshot;
    const parsed_url = s3.Url.parse(b.path) catch |err| {
        if (err == error.DamagedAzureSas) {
            Diag.setInput(&t.diag, b.path, error.DamagedAzureSas);
            return error.DamagedAzureSas;
        }
        return error.BadInputUrl;
    };
    const creds = try s3.Credentials.fromEnvForUrl(t.arena.allocator(), t.ctx.env, parsed_url);
    snapshotObject(&t.snapshot, creds.endpoint orelse creds.region, b.path, snapshot.etag, snapshot.size);
    try t.opened.append(t.arena.allocator(), opened);
    if (aligned != null) for (opened.s3_buffers) |bytes| {
        t.aligned_source_bytes += bytes.len;
    };
    return .{ .map = null, .bytes = opened.inputs[0].bytes, .meta = metas[0] };
}

fn buildColumns(raw: *const anyopaque, a: std.mem.Allocator, meta: *const schema.FileMetaData, diag: ?*Diag, _: plans.Options) anyerror!plans.Query {
    const b: *const syntax.Build = @ptrCast(@alignCast(raw));
    const mask = try a.alloc(bool, metadata.leafCount(meta));
    @memset(mask, false);
    mask[try metadata.resolveColumn(meta, b.key)] = true;
    for (b.key_more) |name| mask[try metadata.resolveColumn(meta, name)] = true;
    for (b.columns) |name| mask[try metadata.resolveColumn(meta, name)] = true;
    for (b.semis) |s| {
        mask[try metadata.resolveColumn(meta, s.fk)] = true;
        for (s.fk_more) |name| mask[try metadata.resolveColumn(meta, name)] = true;
    }
    for (b.dims) |d| {
        mask[try metadata.resolveColumn(meta, d.fk)] = true;
        for (d.fk_more) |name| mask[try metadata.resolveColumn(meta, name)] = true;
    }
    if (b.filter) |node| {
        const filter = try filters.bindSyntax(a, node, meta, diag);
        var cols: std.ArrayList(usize) = .empty;
        try filter.collectColumns(&cols, a);
        for (cols.items) |ci| mask[ci] = true;
    }
    return .{ .projection = .{ .kept_set = mask } };
}

fn snapshotObject(hash: *std.crypto.hash.sha2.Sha256, origin: []const u8, path: []const u8, etag: []const u8, size: u64) void {
    snapshotWord(hash, origin.len);
    hash.update(origin);
    snapshotWord(hash, path.len);
    hash.update(path);
    // Whole-object and footer ETags have the same canonical representation in agreement.
    const canonical = s3.etagValue(etag);
    snapshotWord(hash, canonical.len);
    hash.update(canonical);
    snapshotWord(hash, size);
}
fn snapshotWord(hash: *std.crypto.hash.sha2.Sha256, n: u64) void {
    var bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &bytes, n, .little);
    hash.update(&bytes);
}

/// A replicated dimension generation is part of partial agreement, alongside the probe's value schema.
pub fn replicaFingerprint(p: *const Prepared, schema_fingerprint: [16]u8) [16]u8 {
    if (p.replica_limit == null) return schema_fingerprint;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update(&schema_fingerprint);
    for (p.tasks) |task| {
        var snapshot = task.snapshot;
        hash.update(&snapshot.finalResult());
    }
    return hash.finalResult()[0..16].*;
}

// Only bare, functionally dependent group keys can bypass the scan. Expressions and predicates keep
// their eager payloads. A deferred column's NULLs are still read during the build, from its definition levels.
fn deferredPayloads(a: std.mem.Allocator, query: ?*const @import("../core/meaning.zig").ParsedQuery, b: syntax.Build, fk: []const u8, meta: *const schema.FileMetaData, payload: []const usize) ![]const bool {
    const q = query orelse return &.{};
    const keys = (q.keys orelse return &.{}).items;
    // A deferred string is read back by the build's one integer key.
    if (b.key_more.len != 0) return &.{};
    const key_leaf = try metadata.resolveColumn(meta, b.key);
    const key_element = metadata.leafSchemaElement(meta, key_leaf) orelse return &.{};
    if ((lookup.KeyDomain.of(key_element) orelse return &.{}) != .signed) return &.{};
    const determines = for (keys) |k| {
        if (k.expr == .column and std.ascii.eqlIgnoreCase(k.expr.column, fk)) break true;
    } else false;
    if (!determines) return &.{};
    const out = try a.alloc(bool, payload.len);
    @memset(out, false);
    for (b.columns, payload, out, 0..) |own, leaf, *deferred, i| {
        const e = metadata.leafSchemaElement(meta, leaf) orelse continue;
        if (e.type != .BYTE_ARRAY or e.repetition_type == .REPEATED) continue;
        if ((e.effectiveLogicalType() orelse continue) != .STRING) continue;
        // The probe query reads the column by the name it is published under; the build's filter by its own.
        const name = if (i < b.columns_as.len) b.columns_as[i] else own;
        const bare = for (keys) |k| {
            if (k.expr == .column and std.ascii.eqlIgnoreCase(k.expr.column, name)) break true;
        } else false;
        if (!bare) continue;
        // A snowflake's string FK is read by slot when its table chains (`lookup.chain`).
        const chained = chain: for (b.dims) |d| {
            if (std.ascii.eqlIgnoreCase(d.fk, name)) break true;
            for (d.fk_more) |more| if (std.ascii.eqlIgnoreCase(more, name)) break :chain true;
        } else false;
        if (chained) continue;
        if (q.filter.pred) |f| if (predicateReads(f, name)) continue;
        if (b.filter) |f| if (predicateReads(f, own)) continue;
        const read = for (q.calls.calls) |c| {
            if (c.arg) |e2| if (exprReads(e2, name)) break true;
            if (c.arg2) |e2| if (exprReads(e2, name)) break true;
            if (c.where) |f| if (predicateReads(f, name)) break true;
        } else false;
        if (read) continue;
        const computed = for (keys) |k| {
            if (k.expr != .column and exprReads(k.expr, name)) break true;
        } else false;
        if (!computed) deferred.* = true;
    }
    return out;
}

fn exprReads(e: syntax.Expr, name: []const u8) bool {
    return switch (e) {
        .column => |n| std.ascii.eqlIgnoreCase(n, name),
        .number, .string, .bool_, .null_ => false,
        .negate, .plus, .cast_text => |x| exprReads(x.*, name),
        .binary => |x| exprReads(x.left.*, name) or exprReads(x.right.*, name),
        .call => |c| for (c.args) |arg| {
            if (exprReads(arg.*, name)) break true;
        } else false,
        .case_ => |c| blk: {
            for (c.whens) |w| {
                if (predicateReads(w.cond, name)) break :blk true;
                if (w.then) |x| if (exprReads(x.*, name)) break :blk true;
            }
            break :blk if (c.else_) |x| exprReads(x.*, name) else false;
        },
    };
}

fn predicateReads(f: syntax.Predicate, name: []const u8) bool {
    return switch (f) {
        .and_, .or_ => |children| for (children) |c| {
            if (predicateReads(c, name)) break true;
        } else false,
        .not_ => |x| predicateReads(x.*, name),
        inline .comparison, .in_list, .between => |x| std.ascii.eqlIgnoreCase(x.operand.column, name),
        inline .null_check, .like => |x| std.ascii.eqlIgnoreCase(x.column, name),
        .boolean => |n| std.ascii.eqlIgnoreCase(n, name),
        .expr_compare => |x| exprReads(x.left.*, name) or exprReads(x.right.*, name),
        .expr_like => |m| exprReads(m.expr.*, name),
        .expr_null_check => |m| exprReads(m.expr.*, name),
        .expr_in => |x| exprReads(x.expr.*, name) or for (x.values) |v| {
            if (exprReads(v, name)) break true;
        } else false,
    };
}

fn fetchOf(base: usize, j: *const lookup.Join, p: usize) expr_ast.Fetch {
    const deferred = j.payloads[p].deferred;
    return .{ .base = base, .ctx = j, .payload = p, .value = lookup.fetch, .batch = if (deferred != null) lookup.fetchBatch else null, .scratch = if (deferred) |d| d.scratch else null };
}

fn deferredSyntax(source: plans.Source) ?*const @import("../core/meaning.zig").ParsedQuery {
    const q = @import("meaning_plan.zig").parsedOf(source) orelse return null;
    const keys = (q.keys orelse return null).items;
    const j = source.join orelse return null;
    // Keep the compact group-join when the main FK is a key. Replacing its slot arrays with
    // general grouping tables can turn an admitted bounded-memory query into a refusal.
    for (keys) |k| if (k.expr == .column and std.ascii.eqlIgnoreCase(k.expr.column, j.fk)) return null;
    return q;
}

test "a build file rewritten after its build refuses at the result cut" {
    if (comptime @import("../test_skip.zig").lacks(.posix)) return @import("../test_skip.zig").skipNeeding(.posix, "Windows disallows truncating a mapped file");
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, "{s}/build.parquet", .{tmp.path});
    var fd = try local_fs.createFile(path);
    try local_fs.writeAll(fd, "PAR1 the build as it was read PAR1");
    local_fs.close(fd);
    var task: Task = undefined;
    task.maps = .empty;
    defer task.maps.deinit(std.testing.allocator);
    try task.maps.append(std.testing.allocator, .{ .map = try local_fs.mapFile(path), .path = path });
    defer task.maps.items[0].map.unmap();
    var p: Prepared = undefined;
    p.tasks = (&task)[0..1];
    try p.intact();
    fd = try local_fs.createFile(path);
    try local_fs.writeAll(fd, "PAR1 rewritten PAR1");
    local_fs.close(fd);
    try std.testing.expectError(error.InputChanged, p.intact());
}

test "a build of many rows is refused when a key repeats anywhere, and only then" {
    var arena_state: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena_state.deinit();
    const a = arena_state.allocator();
    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    const n = 1 << 18;
    const k = try a.alloc(i64, n);
    const g = try a.alloc(i64, n);
    // No `k` repeats but the last, when it does, and that one under another `g` or the same.
    for (k, g, 0..) |*kv, *gv, i| {
        kv.* = @intCast(i * 5 % n * 3);
        gv.* = @intCast(i % 4);
    }
    const path = try std.fmt.allocPrint(a, "{s}/build.parquet", .{tmp.path});
    const last = k[n - 1];
    for ([_]struct { k: i64, one: bool, two: bool }{
        .{ .k = last, .one = false, .two = false },
        .{ .k = k[n - 2], .one = true, .two = false },
        .{ .k = k[3], .one = true, .two = true },
        .{ .k = k[n - 5], .one = true, .two = true },
    }) |case| {
        k[n - 1] = case.k;
        try @import("join_fold.zig").writeTestFile(a, path, .{ k, g });
        var file: @import("join_input.zig").ParquetSource = try .open(std.testing.allocator, &.{path});
        defer file.deinit();
        for ([_]usize{ 1, 8 }) |threads| for ([_]bool{ false, true }) |pair| {
            var store: std.heap.ArenaAllocator = .init(std.testing.allocator);
            defer store.deinit();
            const built = lookup.build(store.allocator(), std.testing.allocator, file.mmaps[0].bytes, &file.metas[0], .{
                .kind = .inner,
                .build_name = "",
                .key_name = "",
                .key = 0,
                .key_more = if (pair) &.{1} else &.{},
                .payload = &.{},
                .filter = null,
                .threads = threads,
                .budget = null,
            });
            if (if (pair) case.two else case.one) {
                try std.testing.expectError(error.DuplicateBuildKey, built);
            } else try std.testing.expectEqual(@as(usize, n), (try built).n);
        };
    }
}

test "join bind runs refuseRepeated after attaching the program with zero fallbacks" {
    const fact = "ci/fixtures/parquet/list_int64.parquet";
    std.Io.Dir.cwd().access(std.testing.io, fact, .{}) catch return error.SkipZigTest;
    const gpa = std.testing.allocator;
    const sql_parser = @import("../core/expr/sql_parser.zig");
    const meaning = @import("../core/meaning.zig");
    const meaning_plan = @import("meaning_plan.zig");

    const saved = program_check.forced;
    program_check.forced = true;
    defer program_check.forced = saved;
    const before = program_check.counters.fallbacks.load(.monotonic);

    var tmp = @import("../test_scratch.zig").tmpDir(.{});
    defer tmp.cleanup();
    try std.Io.Dir.cwd().copyFile(fact, tmp.dir, "dim.parquet", std.testing.io, .{});
    var dim_buf: [std.Io.Dir.max_path_bytes]u8 = undefined;
    const dim = try std.fmt.bufPrint(&dim_buf, "{s}/dim.parquet", .{tmp.path});

    var arena_state: std.heap.ArenaAllocator = .init(gpa);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const sql = try std.fmt.allocPrint(
        arena,
        "SELECT f.id * f.id + 1 AS gk, sum(f.id * f.id + 1) AS s FROM '{s}' f JOIN '{s}' d ON f.id = d.id GROUP BY f.id * f.id + 1",
        .{ fact, dim },
    );
    var schemas: LocalSchemas = .{ .arena = arena };
    defer schemas.deinit();
    const pq = (try sql_parser.parseSqlJoinPlan(arena, sql, .{
        .ctx = &schemas,
        .footer = LocalSchemas.footer,
    })).?;
    const inner = try meaning_plan.sqlSource(arena, pq.syntax.?, pq.result_order);
    const args: types.QueryArgs = .{
        .inputs = &.{fact},
        .plan_source = inner,
        .filter = pq.filter_str,
        .select = pq.select_str,
        .select_cols = pq.select_cols,
        .parallelism = 1,
    };
    var ledger: core_memory.SharedBudget = .{ .limit = 64 << 20 };
    const p = (try prepare(.{ .gpa = gpa, .env = .empty, .io = std.testing.io }, arena, args, &ledger)).?;
    defer p.release();
    const opened = try open(arena, fact);
    defer opened.map.?.unmap();
    var meta = opened.meta;
    try p.extend(arena, &meta);

    var c1: plans.Cache = .{ .ledger = &ledger };
    _ = try c1.get(p.source(inner), arena, &meta, null, .{ .trust_stats = false, .nested_output = false });

    const p_agg = try meaning.ParsedQuery.parseFlags(arena, .{ .aggregate = "sum(l.list.element * l.list.element + 1) AS s" });
    var c2: plans.Cache = .{ .ledger = &ledger };
    try std.testing.expectError(
        error.NestedAggregateNotSupported,
        c2.get(p.source(meaning_plan.source(&p_agg)), arena, &meta, null, .{ .trust_stats = false, .nested_output = false }),
    );

    const p_key = try meaning.ParsedQuery.parseFlags(arena, .{ .aggregate = "count(*) AS c", .group_by = "(l.list.element * l.list.element + 1) AS g" });
    var c3: plans.Cache = .{ .ledger = &ledger };
    try std.testing.expectError(
        error.NestedGroupKeyNotSupported,
        c3.get(p.source(meaning_plan.source(&p_key)), arena, &meta, null, .{ .trust_stats = false, .nested_output = false }),
    );

    try std.testing.expectEqual(before, program_check.counters.fallbacks.load(.monotonic));
}
