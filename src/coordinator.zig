//! One contiguous share per Invoke. Only the groups, their binding and small statistics survive a reply.
const std = @import("std");
const spine = @import("spine/query.zig");
const partial = spine.partial;
const invoke = @import("io/invoke.zig");
const shares = @import("fanout_split.zig");
const ledger = @import("core/ledger.zig");
const clock = @import("clock.zig");
const syntax_json = @import("core/expr/syntax_json.zig");
const A = std.mem.Allocator;
const V = std.json.Value;

pub const Options = struct {
    workers: ?usize = null,
    concurrency: usize = 128,
    counts: ?[]const u64 = null,
    order_by: ?[]const u8 = null,
    limit: ?usize = null,
    program: []const u8 = @import("zpq.zig").program,
};

/// What a fan-out over one table reads of a worker's request. As a worker does, it passes over any other field.
const Request = struct {
    inputs: ?[]const []const u8 = null,
    sql: ?[]const u8 = null,
    aggregate: ?[]const u8 = null,
    group_by: ?[]const u8 = null,
    filter: ?[]const u8 = null,
    join: ?V = null,
    join_strategy: ?[]const u8 = null,
    max_memory: ?V = null,
    parallelism: ?V = null,
    max_result_bytes: ?V = null,
    budget_wait_ms: ?V = null,
    cache: ?bool = null,
    trust_stats: ?bool = null,
    scan_all: ?bool = null,
    /// Every worker writes its own trace there, so one of them remains.
    profile_url: ?V = null,
    /// These ask for another answer than the workers give together, or pin what is read, so only `null` is taken.
    source_snapshots: ?V = null,
    alignment: ?V = null,
    row_groups: ?V = null,
    columns: ?V = null,
    select: ?V = null,
    column_order: ?V = null,
    output_url: ?V = null,
};

/// Which of the tables of a join the workers divide among themselves: the inputs, or the first table beside them too.
const Strategy = enum { auto, aligned, replicated };

const Message = struct {
    operation: enum { prepare_partial, partial },
    partial_version: u32 = 1,
    round: []const u8 = "",
    program: []const u8,
    sql: ?[]const u8 = null,
    flags: ?struct { aggregate: []const u8, group_by: ?[]const u8, filter: ?[]const u8, join: ?V } = null,
    limit: ?usize = null,
    max_memory: ?V,
    parallelism: ?V,
    max_result_bytes: ?V,
    budget_wait_ms: ?V,
    cache: ?bool,
    trust_stats: ?bool,
    scan_all: ?bool,
    profile_url: ?V,
    split: ?struct {
        name: []const u8,
        files: []const []const u8,
        row_groups: ?[]const [3]u32 = null,
        share: ?[2]u32 = null,
        schema: ?[]const u8 = null,
        by_key: ?partial.ByKey = null,
        range: ?spine.key_ranges.Range = null,
    },
    versions: ?[]const ?[]const u8 = null,

    fn bytes(msg: Message, a: A) ![]const u8 {
        return std.json.Stringify.valueAlloc(a, msg, .{ .emit_null_optional_fields = false });
    }
};

const PoolCounts = struct {
    get_requests: u64 = 0,
    head_requests: u64 = 0,
    bytes_fetched: u64 = 0,
    retries: u64 = 0,
};

const route = @import("frontend/route.zig");

const Counters = struct {
    engine: ?route.Engine = null,
    rows_in: u64,
    bytes_in: u64,
    row_groups_in: u64,
    files_in: u64,
    total_ms: u64,
    pool: PoolCounts,
};

const Totals = struct {
    rows_in: u64 = 0,
    row_groups_in: u64 = 0,
    max_total_ms: u64 = 0,
    pool: PoolCounts = .{},

    fn add(t: *Totals, c: Counters) !void {
        t.rows_in = try std.math.add(u64, t.rows_in, c.rows_in);
        t.row_groups_in = try std.math.add(u64, t.row_groups_in, c.row_groups_in);
        t.max_total_ms = @max(t.max_total_ms, c.total_ms);
        inline for (@typeInfo(PoolCounts).@"struct".field_names) |name| {
            @field(t.pool, name) = try std.math.add(u64, @field(t.pool, name), @field(c.pool, name));
        }
    }
};

const Stat = struct {
    engine: ?route.Engine,
    issue_ms: f64,
    invoke_ms: f64,
    request_bytes: usize,
    response_bytes: usize,
    rows_in: u64,
    bytes_in: u64,
    row_groups_in: u64,
    files_in: u64,
    total_ms: u64,
    pool: V,
};

fn ms(ns: i64) f64 {
    return @as(f64, @floatFromInt(ns)) / 1e6;
}

fn decode(a: A, value: []const u8) ![]const u8 {
    const decoder = std.base64.standard.Decoder;
    const out = try a.alloc(u8, try decoder.calcSizeForSlice(value));
    try decoder.decode(out, value);
    return out;
}

fn checked(a: A, bytes: []const u8) !V {
    const v = try std.json.parseFromSliceLeaky(V, a, bytes, .{});
    if (v != .object) return error.InvalidWorkerResponse;
    const version = v.object.get("partial_version") orelse {
        if (v.object.contains("error") and !v.object.contains("groups")) return v;
        return error.UnsupportedPartialVersion;
    };
    if (version != .integer or version.integer != 1) return error.UnsupportedPartialVersion;
    return v;
}

fn refusal(v: V) ?anyerror {
    if (v.object.contains("error")) {
        const name = v.object.get("reason") orelse return error.InvalidWorkerResponse;
        if (name != .string) return error.InvalidWorkerResponse;
        // We choose the operation. A 0.6 worker rejects partial and prepare_partial as a bad field.
        if (v.object.get("field")) |field| {
            if (field == .string and std.mem.eql(u8, field.string, "operation")) return error.UnsupportedPartialVersion;
        }
        inline for (.{
            error.CannotSplit,
            error.NotPrepared,
            error.UnsupportedPartialVersion,
            error.SourceChanged,
            error.OtherProgram,
            error.OtherShare,
            error.DamagedGroups,
            error.OtherQuery,
            error.AnswerTooLarge,
            error.ResultTooLarge,
            error.ExceededMemoryBudget,
            error.DecimalOverflow,
            error.IntegerOverflowAdd,
            error.UnsupportedPlanVersion,
            error.SchemaMismatch,
            error.SqlNotCompiledIn,
            error.DuplicateBuildKey,
            error.JoinNotInComposite,
            error.JoinKeyNotFound,
            error.JoinKeyType,
            error.JoinBuildExceedsBudget,
            error.AlignedJoinUnordered,
            error.AlignedJoinMissingStats,
            error.AlignedJoinKeyType,
            error.AlignedJoinNoKeys,
            error.InexactSourceVersion,
            error.InvalidBoundPlan,
            error.PlanTooDeep,
        }) |err| {
            if (std.mem.eql(u8, name.string, @errorName(err))) return err;
        }
        return error.WorkerRefused;
    }
    return null;
}

// Keep the split diagnostic or a worker's unfamiliar error name through to the CLI and Lambda.
// The worker has already removed URL parameters from names in the split diagnostic.
fn reason(v: V, err: anyerror) []const u8 {
    const field = switch (err) {
        error.ExceededMemoryBudget => return "a worker needs more memory. Increase the worker's memory.",
        error.CannotSplit, error.AnswerTooLarge, error.SqlNotCompiledIn => "message",
        error.WorkerRefused => "reason",
        else => return "",
    };
    const value = v.object.get(field) orelse return "";
    if (value != .string) return "";
    // The service appends the error name on its own line. Keep the sentence the user needs.
    const line = std.mem.sliceTo(value.string, '\n');
    if (line.len > 224) return "";
    for (line) |ch| if (std.ascii.isControl(ch)) return "";
    return line;
}

const Scatter = struct {
    round_id: [16]u8,
    client: *invoke.Client,
    charged: *ledger.Charged,
    arena: A,
    msg: Message,
    question: partial.Question,
    orders: []const spine.Gather.Order,
    limit: ?usize,
    versions: ?[]const ?[]const u8 = null,
    parts: []const shares.Split,
    /// By part, if they go by the keys of a join.
    by_key: ?[]const spine.key_ranges.Share = null,
    stats: []Stat,
    totals: Totals = .{},
    failures: []?anyerror,
    reasons: [][]const u8,
    started: i64,
    cursor: std.atomic.Value(usize) = .init(0),
    // At most four body arenas, even if every worker answers at once. The merger never waits for a slot.
    slots: std.Io.Semaphore = .{ .permits = 4 },
    mutex: std.Io.Mutex = .init,
    gather: ?*spine.Gather = null,
    merger: partial.Merger = undefined,
    decode_ns: i64 = 0,
    merge_failure: ?anyerror = null,
    split_types: ?[]const u8 = null,
    provisional: []?Provisional,

    const Provisional = struct { err: anyerror, schema: []const u8 };

    fn bind(s: *Scatter, schemas: partial.Schemas) !void {
        const g = try s.arena.create(spine.Gather);
        try g.init(s.charged, s.question, schemas.catalog(), s.orders, s.limit);
        errdefer g.deinit();
        try s.merger.init(.{
            .allocator = s.charged.allocator(),
            .bytes = s.charged.budget.limit,
        }, &g.cut, s.question.program);
        s.gather = g;
    }

    fn workerError(s: *Scatter, index: usize, v: V, err: anyerror) !void {
        s.reasons[index] = try s.arena.dupe(u8, reason(v, err));
        // A local bind or evaluation can fail only because the other files have a wider type.
        // Protocol, version and transport failures are final in every round.
        switch (err) {
            error.UnsupportedPartialVersion,
            error.OtherProgram,
            error.SourceChanged,
            error.OtherShare,
            error.OtherQuery,
            error.DamagedGroups,
            error.InvalidWorkerResponse,
            error.NotPrepared,
            error.SqlNotCompiledIn,
            => return err,
            else => {},
        }
        if (s.question.settled != null or s.msg.split.?.files.len < 2) return err;
        const encoded = v.object.get("schema") orelse return err;
        if (encoded != .string) return error.InvalidWorkerResponse;
        s.provisional[index] = .{ .err = err, .schema = try decode(s.arena, encoded.string) };
    }

    fn work(s: *Scatter) void {
        while (true) {
            const index = s.cursor.fetchAdd(1, .monotonic);
            if (index >= s.parts.len) return;
            s.one(index) catch |err| {
                s.failures[index] = err;
            };
        }
    }

    fn one(s: *Scatter, index: usize) !void {
        const io = s.client.io;
        var scratch = std.heap.ArenaAllocator.init(s.charged.allocator());
        defer scratch.deinit();
        const a = scratch.allocator();
        const runs = s.parts[index].runs;
        const paths = try a.alloc([]const u8, runs.len);
        const ranges = try a.alloc([3]u32, runs.len);
        const pins = try a.alloc(?[]const u8, runs.len);
        const files = try a.alloc(spine.Piece, runs.len);
        for (runs, 0..) |span, i| {
            if (span.of > std.math.maxInt(u32)) return error.InvalidCounts;
            paths[i] = s.msg.split.?.files[span.input];
            ranges[i] = .{ @intCast(span.start), @intCast(span.end), @intCast(span.of) };
            pins[i] = if (s.msg.versions) |all| all[span.input] else null;
            files[i] = .{
                .path = paths[i],
                .span = .{ .start = ranges[i][0], .end = ranges[i][1], .of = ranges[i][2] },
                .version = if (s.versions) |all| all[span.input] else null,
            };
        }
        const share: partial.Share = .{
            .round = s.round_id,
            .index = @intCast(index),
            .of = @intCast(s.parts.len),
            .files = files,
            .range = if (s.by_key) |all| all[index].range else null,
        };
        var msg = s.msg;
        msg.split.?.files = paths;
        msg.split.?.row_groups = ranges;
        msg.split.?.share = .{ share.index, share.of };
        msg.split.?.range = share.range;
        msg.versions = pins;
        const payload = try msg.bytes(a);
        var reply = invoke.Reply.init(io, &s.slots, s.charged.allocator());
        defer reply.release();
        const issue = clock.monoNs();
        const body = try s.client.receive(&reply, index, payload);
        const received = clock.monoNs();
        s.mutex.lockUncancelable(io);
        defer s.mutex.unlock(io);
        const begin = clock.monoNs();
        defer s.decode_ns += clock.monoNs() - begin;
        const v = try checked(a, body);
        if (refusal(v)) |err| return s.workerError(index, v, err);
        const encoded = v.object.get("groups") orelse return error.InvalidWorkerResponse;
        if (encoded != .string) return error.InvalidWorkerResponse;
        const answer = try decode(a, encoded.string);
        const counters = try std.json.parseFromValueLeaky(Counters, a, v, .{ .ignore_unknown_fields = true });
        if (s.gather == null) {
            const schemas = try spine.Gather.copySchemas(s.arena, try partial.Schemas.of(a, answer));
            try s.bind(schemas);
            s.split_types = schemas.split();
        }
        // A failed insertion can leave partially combined totals. Drain the other replies, but
        // never touch that table again and never publish it.
        if (s.merge_failure) |previous| if (previous != error.SplitTypesDiffer) return;
        const checking = s.merge_failure != null;
        const added = if (checking) s.merger.check(&share, answer) else s.merger.add(&share, answer);
        added catch |err| {
            s.merge_failure = err;
            if (err == error.SplitTypesDiffer) return;
            if (err == error.SourceChanged or err == error.InexactSourceVersion) {
                if (s.merger.changed.len != 0)
                    s.client.pool.changed_input = s.merger.changed
                else if (s.msg.split.?.files.len == 1)
                    s.client.pool.changed_input.set(s.msg.split.?.files[0]);
            }
            return err;
        };
        if (checking) return;
        try s.totals.add(counters);
        s.stats[index] = .{
            .engine = if (route.nameForTests(.spine) != null) counters.engine else null,
            .request_bytes = payload.len,
            .response_bytes = body.len,
            .issue_ms = ms(issue - s.started),
            .invoke_ms = ms(received - issue),
            .rows_in = counters.rows_in,
            .bytes_in = counters.bytes_in,
            .row_groups_in = counters.row_groups_in,
            .files_in = counters.files_in,
            .total_ms = counters.total_ms,
            .pool = try std.json.parseFromSliceLeaky(V, s.arena, try std.json.Stringify.valueAlloc(a, v.object.get("pool").?, .{}), .{
                .allocate = .alloc_always,
                .parse_numbers = false,
            }),
        };
    }

    fn collect(s: *Scatter, concurrency: usize) !void {
        // AWS stalled at about 90 open Invoke calls. The cause is still unknown.
        // Queue the remaining shares without changing how we divide the input.
        const threads = try s.arena.alloc(std.Thread, @min(concurrency, 64, s.parts.len));
        var started: usize = 0;
        {
            defer for (threads[0..started]) |thread| thread.join();
            for (threads) |*thread| {
                thread.* = try std.Thread.spawn(.{}, work, .{s});
                started += 1;
            }
        }
        var unprepared = false;
        for (s.failures, s.reasons) |failed, why| if (failed) |err| {
            if (err != error.NotPrepared) {
                s.client.pool.worker_reason.set(why);
                return err;
            }
            unprepared = true;
        };
        if (s.merge_failure) |err| return err;
        if (unprepared) return error.NotPrepared;
        var first: ?usize = null;
        var reference = s.split_types;
        for (s.provisional, 0..) |maybe, i| if (maybe) |failure| {
            if (first == null) first = i;
            if (reference) |other| {
                var brief: std.heap.ArenaAllocator = .init(s.charged.allocator());
                defer brief.deinit();
                const cut = if (s.gather) |g| &g.cut else null;
                if (!try partial.sameTypes(brief.allocator(), cut, other, failure.schema)) return error.SplitTypesDiffer;
            } else reference = failure.schema;
        };
        if (first) |i| {
            s.client.pool.worker_reason.set(s.reasons[i]);
            return s.provisional[i].?.err;
        }
        if (s.gather == null) return error.NoWorkerAnswers;
    }
};

/// Keep the sink's exact JSON through to the caller. Parsing it again could change number
/// spelling or lose two result columns with the same name.
pub const Report = struct {
    stats: V,
    rows: []const u8,

    pub fn jsonStringify(r: Report, out: *std.json.Stringify) !void {
        try out.beginObject();
        var it = r.stats.object.iterator();
        while (it.next()) |entry| {
            try out.objectField(entry.key_ptr.*);
            try out.write(entry.value_ptr.*);
        }
        try out.objectField("agg");
        try out.print("{s}", .{r.rows});
        try out.endObject();
    }
};

pub fn run(a: A, charged: *ledger.Charged, client: *invoke.Client, request: V, opts: Options) !Report {
    if (opts.workers == 0 or opts.concurrency == 0 or opts.concurrency > 256) return error.NoWorkersOrInputs;
    if ((opts.workers orelse 0) > std.math.maxInt(u32)) return error.InvalidCounts;
    const req = try std.json.parseFromValueLeaky(Request, a, request, .{ .ignore_unknown_fields = true });
    inline for (.{
        "source_snapshots", "alignment", "row_groups", "columns", "select", "column_order", "output_url",
    }) |name| if (@field(req, name) != null) {
        client.pool.worker_reason.set("it can't have " ++ name);
        return error.UnsupportedFanoutQuery;
    };
    const orders = try shares.orderKeys(a, opts.order_by);
    var msg: Message = .{
        .operation = .partial,
        .program = opts.program,
        .max_memory = req.max_memory,
        .parallelism = req.parallelism,
        .max_result_bytes = req.max_result_bytes,
        .budget_wait_ms = req.budget_wait_ms,
        .cache = req.cache,
        .trust_stats = req.trust_stats,
        .scan_all = req.scan_all,
        .profile_url = req.profile_url,
        .split = null,
        .limit = if (orders.len == 0) opts.limit else null,
    };
    const join: ?V = if (req.join) |value| if (value == .null) null else value else null;
    const strategy: Strategy = if (req.join_strategy) |name|
        std.meta.stringToEnum(Strategy, name) orelse return error.UnsupportedJoinStrategy
    else
        .auto;
    if (join == null and strategy != .auto) return error.AlignedJoinNeedsJoin;
    if (req.sql) |sql| {
        if (req.inputs != null or req.aggregate != null or req.filter != null or req.group_by != null or
            join != null or opts.order_by != null) return error.ConflictingSqlFields;
        if (try spine.splitTable(a, charged, sql)) |name| {
            msg.split = .{ .name = name, .files = try a.dupe([]const u8, &.{name}) };
        }
        msg.sql = sql;
    } else {
        const paths = req.inputs orelse return error.NoWorkersOrInputs;
        if (paths.len == 0) return error.NoWorkersOrInputs;
        const agg = req.aggregate orelse return error.MissingAggregate;
        if (std.mem.trim(u8, agg, " \r\n\t").len == 0) return error.EmptyAggregate;
        msg.split = .{ .name = if (join != null) spine.joined_inputs else paths[0], .files = paths };
        if (join != null and strategy != .replicated)
            msg.split.?.by_key = .{
                .workers = @intCast(opts.workers orelse shares.few_workers),
                .must = strategy == .aligned,
            };
        msg.flags = .{ .aggregate = agg, .group_by = req.group_by, .filter = req.filter, .join = join };
    }
    const prepare = msg.split == null or join != null or for (msg.split.?.files) |name| {
        if (std.mem.indexOfScalar(u8, name, '*') != null) break true;
    } else false;
    const began = clock.monoNs();
    return round(a, charged, client, msg, opts, orders, prepare, false) catch |err| {
        if (prepare) return err;
        if (err != error.NotPrepared and (err != error.SplitTypesDiffer or msg.split.?.files.len < 2)) return err;
        const elapsed = ms(clock.monoNs() - began);
        var next = try round(a, charged, client, msg, opts, orders, true, true);
        try next.stats.object.put(a, "discarded_ms", .{ .float = elapsed });
        try next.stats.object.put(a, "prepare_reason", .{ .string = @errorName(err) });
        return next;
    };
}

/// The row groups of each share. Its range of the key says which of their rows are its own.
fn byKey(a: A, all: []const spine.key_ranges.Share, inputs: usize) ![]const shares.Split {
    const parts = try a.alloc(shares.Split, all.len);
    for (parts, all) |*part, share| {
        if (share.files.len != inputs) return error.InvalidPreparation;
        var runs: std.ArrayList(shares.Run) = .empty;
        for (share.files, 0..) |groups, input| {
            const start, const end, const of = groups;
            if (start < end) try runs.append(a, .{ .input = input, .start = start, .end = end, .of = of });
        }
        if (runs.items.len == 0) return error.InvalidPreparation;
        part.* = .{ .runs = runs.items };
    }
    return parts;
}

/// One round is one snapshot. If settlement is needed, begin again using only the original
/// request. No totals, schemas, validators or round identity survive from the discarded pass.
fn round(
    a: A,
    charged: *ledger.Charged,
    client: *invoke.Client,
    message: Message,
    opts: Options,
    orders: []const shares.Order,
    prepare: bool,
    second: bool,
) !Report {
    const begin = clock.monoNs();
    var round_arena = std.heap.ArenaAllocator.init(charged.allocator());
    defer round_arena.deinit();
    const tmp = round_arena.allocator();
    // Transport retries reuse the message. A second pass over settled types starts a new round.
    var id: [16]u8 = undefined;
    client.io.random(&id);
    const token = std.fmt.bytesToHex(id, .lower);
    var msg = message;
    msg.round = &token;
    const join = if (msg.flags) |flags| if (flags.join) |value| try syntax_json.join(tmp, value) else null else null;
    var question: partial.Question = .{
        .text = if (msg.sql) |sql| .{ .sql = sql } else .{ .flags = .{
            .inputs = &.{msg.split.?.name},
            .aggregate = msg.flags.?.aggregate,
            .filter = msg.flags.?.filter,
            .group_by = msg.flags.?.group_by,
            .join = if (join) |*it| it else null,
            .names_by_text = true,
        } },
        .program = opts.program,
        .limit = msg.limit,
        .split = if (msg.split) |split| split.name else null,
    };
    var versions: ?[]const ?[]const u8 = null;
    var prepared: ?[]const spine.MemoryFile = null;
    var replicas: ?[]const spine.Query.SplitFiles.Other = null;
    var by_key: ?[]const spine.key_ranges.Share = null;
    const parts = if (prepare) parts: {
        var prep = msg;
        prep.operation = .prepare_partial;
        prep.profile_url = null;
        if (msg.sql != null) prep.split = null;
        const trans = client.transport();
        const response = try trans.invoke(trans.ctx, tmp, 0, try prep.bytes(tmp));
        const result = try checked(tmp, response);
        if (refusal(result)) |err| {
            client.pool.worker_reason.set(reason(result, err));
            return err;
        }
        const files = std.json.parseFromValueLeaky(partial.Preparation, tmp, result, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidPreparation,
        };
        if (!std.mem.eql(u8, files.round, &token)) return error.InvalidPreparation;
        var original = question;
        if (prep.split == null) original.split = null;
        const seal = partial.sealOf(original, if (prep.split) |split| split.files else &.{}, .{
            .cache = prep.cache,
            .scan_all = prep.scan_all,
            .trust_stats = prep.trust_stats,
            .by_key = if (prep.split) |split| split.by_key else null,
        }, files);
        if (!std.mem.eql(u8, files.seal, &std.fmt.bytesToHex(seal, .lower))) return error.InvalidPreparation;
        if (!std.mem.eql(u8, files.program, opts.program)) return error.UnsupportedPartialVersion;
        const n = files.inputs.len;
        if (n == 0 or files.row_group_counts.len != n or files.read_bytes.len != n or files.versions.len != n)
            return error.InvalidWorkerResponse;
        if (msg.flags != null and !std.mem.eql(u8, msg.split.?.name, files.split))
            return error.InvalidWorkerResponse;
        msg.split = .{ .name = files.split, .files = files.inputs, .schema = files.schema };
        question.split = files.split;
        question.settled = try decode(tmp, files.schema);
        const catalog = try tmp.alloc(spine.MemoryFile, 1 + files.others.len);
        catalog[0] = .{ .name = files.split, .bytes = question.settled.? };
        for (files.others, catalog[1..]) |other, *file| file.* = .{
            .name = other.name,
            .bytes = try decode(tmp, other.schema),
        };
        prepared = catalog;
        replicas = files.others;
        msg.versions = files.versions;
        const pins = try tmp.alloc(?[]const u8, n);
        const weights = try tmp.dupe(u64, files.read_bytes);
        for (pins, files.versions, weights) |*pin, text, *weight| {
            pin.* = if (text) |v| try decode(tmp, v) else null;
            weight.* +|= shares.file_bytes;
        }
        versions = pins;
        if (files.shares) |all| {
            if (prep.split.?.by_key == null or all.len == 0) return error.InvalidPreparation;
            by_key = all;
            break :parts try byKey(tmp, all, n);
        }
        const workers = opts.workers orelse shares.width(try shares.totalOf(weights, 0), opts.concurrency);
        break :parts try shares.split(tmp, files.row_group_counts, weights, workers);
    } else parts: {
        const n = msg.split.?.files.len;
        if (opts.counts) |counts| if (counts.len != n) return error.InvalidCounts;
        const workers = opts.workers orelse shares.unreadWidth(
            if (opts.counts) |counts| try shares.totalOf(counts, 1) else n,
            opts.concurrency,
        );
        const counts = opts.counts orelse hints: {
            const hints = try tmp.alloc(u64, n);
            @memset(hints, try std.math.divCeil(usize, workers, n));
            break :hints hints;
        };
        break :parts try shares.split(tmp, counts, null, workers);
    };
    const keys = try tmp.alloc(spine.Gather.Order, orders.len);
    for (keys, orders) |*key, order| key.* = .{ .name = order.name, .desc = order.desc };
    var s: Scatter = .{
        .round_id = id,
        .client = client,
        .charged = charged,
        .arena = tmp,
        .msg = msg,
        .question = question,
        .orders = keys,
        .limit = opts.limit,
        .versions = versions,
        .parts = parts,
        .by_key = by_key,
        .stats = try tmp.alloc(Stat, parts.len),
        .failures = try tmp.alloc(?anyerror, parts.len),
        .reasons = try tmp.alloc([]const u8, parts.len),
        .provisional = try tmp.alloc(?Scatter.Provisional, parts.len),
        .started = clock.monoNs(),
    };
    @memset(s.failures, null);
    @memset(s.reasons, "");
    @memset(s.provisional, null);
    defer if (s.gather) |g| {
        s.merger.deinit();
        g.deinit();
    };
    if (prepared) |catalog| {
        try s.bind(.{ .files = catalog, .at = 0 });
        s.merger.prepared = replicas;
    }
    s.started = clock.monoNs();
    try s.collect(opts.concurrency);
    const merged = clock.monoNs();
    var output = std.Io.Writer.Allocating.init(charged.allocator());
    defer output.deinit();
    try s.gather.?.finish(try s.merger.finish(), &output.writer);
    var rows = std.mem.trimEnd(u8, output.written(), "\n");
    if (msg.flags) |flags| if (flags.group_by == null and rows.len > 2) {
        // An ungrouped flag aggregate has a single object as its answer.
        rows = rows[1 .. rows.len - 1];
    };
    var sent: usize = 0;
    var received: usize = 0;
    for (s.stats) |stat| {
        sent += stat.request_bytes;
        received += stat.response_bytes;
    }
    const report = try std.json.Stringify.valueAlloc(tmp, .{
        .workers = parts.len,
        .engine = route.nameForTests(.spine),
        .worker_stats = s.stats,
        .worker_totals = s.totals,
        .protocol = if (by_key == null) "partial" else "aligned",
        // Includes the sealed groups, any waiting replies and the last sort. The envelope is made afterwards.
        .coordinator_limit_bytes = charged.budget.limit,
        .coordinator_peak_bytes = charged.budget.peak.load(.monotonic),
        .rounds = @as(usize, if (second) 2 else 1),
        .preparations = @as(usize, @intFromBool(prepare)),
        .plan_ms = ms(s.started - begin),
        .scatter_ms = ms(merged - s.started),
        .decode_ms = ms(s.decode_ns),
        .merge_ms = ms(clock.monoNs() - merged),
        .footer_ms = if (prepare) ms(s.started - begin) else 0,
        .request_bytes = sent,
        .response_bytes = received,
    }, .{ .emit_null_optional_fields = false });
    return .{
        .stats = try std.json.parseFromSliceLeaky(V, a, report, .{ .allocate = .alloc_always, .parse_numbers = false }),
        .rows = try a.dupe(u8, rows),
    };
}

test "fanout recognizes a 0.6 worker that rejects the operation" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const old = try checked(arena.allocator(),
        \\{"error":"bad_json","reason":"BadFieldType","field":"operation"}
    );
    try std.testing.expectEqual(@as(?anyerror, error.UnsupportedPartialVersion), refusal(old));

    const other = try checked(arena.allocator(),
        \\{"error":"bad_json","reason":"BadFieldType","field":"limit"}
    );
    try std.testing.expectEqual(@as(?anyerror, error.WorkerRefused), refusal(other));

    const no_sql = try checked(arena.allocator(),
        \\{"error":"engine","reason":"SqlNotCompiledIn","message":"this build has no SQL frontend (built with -Dsql=false)"}
    );
    try std.testing.expectEqual(@as(?anyerror, error.SqlNotCompiledIn), refusal(no_sql));
    try std.testing.expectEqualStrings("this build has no SQL frontend (built with -Dsql=false)", reason(no_sql, error.SqlNotCompiledIn));
}
