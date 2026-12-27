//! What a coordinator of zpq 0.6 asks of a worker, and what it gets: a part of an aggregate that it puts together with
//! the others'. Coordinators since then ask for a `partial` (`answer.partial`) and nobody else sends these.
//!
//! All of it is an aggregate with flags for the engine: the one that is asked for, but with names of its own (`_a0`,
//! `_g0`), and with each AVG as its sum and count. A coordinator hands on what it doesn't look into, a plan above all.

const std = @import("std");
const zpq = @import("zpq");
const engine = zpq.engine;
const answers = @import("answer.zig");
const request = @import("request.zig");
const decimal = zpq.core.parquet.decimal;
const schema = zpq.core.schema;
const syntax = zpq.core.expr.syntax;
const isRemote = zpq.core.remote_url.isRemoteUrl;
const Diag = zpq.core.diag.Diag;
const Fold = engine.FlagQuery.Parsed;

/// The version of a file that somebody saw before: 0.6 has its ETag without quotes, or none at all.
const Seen = struct {
    etag: []const u8,
    size: u64,

    /// Of the request's own JSON, so that thousands of files take no memory twice.
    fn of(value: std.json.Value) error{BadSnapshots}!Seen {
        if (value != .object or value.object.count() != 2) return error.BadSnapshots;
        const etag = value.object.get("etag") orelse return error.BadSnapshots;
        const size = value.object.get("size") orelse return error.BadSnapshots;
        if (etag != .string) return error.BadSnapshots;
        return .{ .etag = etag.string, .size = switch (size) {
            .integer => |n| std.math.cast(u64, n) orelse return error.BadSnapshots,
            .number_string => |digits| std.fmt.parseInt(u64, digits, 10) catch return error.BadSnapshots,
            else => return error.BadSnapshots,
        } };
    }

    /// A part of a join is only worth something if its files are those that were prepared.
    fn exact(seen: Seen) error{JoinBuildNoSnapshot}!void {
        if (seen.etag.len == 0 or std.mem.startsWith(u8, seen.etag, "W/")) return error.JoinBuildNoSnapshot;
    }

    /// As a store names it.
    fn version(seen: Seen, arena: std.mem.Allocator) !?[]const u8 {
        if (seen.etag.len == 0) return null;
        if (std.mem.startsWith(u8, seen.etag, "W/") or seen.etag[0] == '"') return seen.etag;
        return try std.fmt.allocPrint(arena, "\"{s}\"", .{seen.etag});
    }
};
const SeenByPath = std.json.ArrayHashMap(Seen);

/// Which keys of a join a worker answers for, `low` and `high` included, and where in both tables they may be. The
/// preparation says so, and a coordinator hands it on beside the row groups of the inputs.
const Aligned = struct {
    low: i64,
    high: i64,
    build: request.RowGroupRange,
    build_snapshot: Seen,
    probes: []const ?Seen,

    fn of(arena: std.mem.Allocator, value: std.json.Value) !Aligned {
        try Plan.checkDepth(value, 0);
        const own = std.json.parseFromValueLeaky(Aligned, arena, value, .{}) catch |err|
            return if (err == error.OutOfMemory) error.OutOfMemory else error.AlignedJoinBadRange;
        if (own.low > own.high or own.build.of != null or own.build.start > own.build.end)
            return error.AlignedJoinBadRange;
        return own;
    }

    /// The same end for both tables: 0.6 has one. All keys below the first range's are in it too, and all above the
    /// last one's, so that no row is lost if a footer doesn't know of it.
    fn from(share: *const engine.key_ranges.Share, table: Seen, inputs: []const ?Seen) Aligned {
        const start, const end, _ = share.range.groups;
        return .{
            .low = share.range.inputs.from orelse std.math.minInt(i64),
            .high = share.range.inputs.to orelse std.math.maxInt(i64),
            .build = .{ .start = start, .end = end },
            .build_snapshot = table,
            .probes = inputs,
        };
    }
};

/// A request of these, understood.
pub const Asked = struct {
    flags: engine.FlagQuery,
    /// The versions of the inputs, if the coordinator named them. Otherwise it wants to know them, and compares.
    seen: ?[]const ?Seen = null,
    /// And that of the joined table, if the request has only a part of it.
    joined: ?Seen = null,
    /// What the coordinator puts parts together by. A plan's was in the answer to its preparation.
    merge: ?Merge = null,

    /// Fails with what the request does wrong, by the names of 0.6; `diag` has the file that an error is about.
    pub fn of(arena: std.mem.Allocator, req: *const request.Request, diag: *Diag) !Asked {
        var asked: Asked = .{ .flags = .{ .inputs = req.inputs } };
        if (req.plan) |value| {
            const plan = try Plan.decode(arena, value);
            asked.flags.parsed = plan.fold();
            asked.flags.settled = plan.settled;
        } else {
            const aggregate = req.aggregate orelse return error.EmptyAggregate;
            const merge: Merge = try .of(arena, aggregate, req.group_by, req.filter, req.join);
            asked.flags.parsed = merge.fold;
            asked.flags.join = merge.join;
            asked.merge = merge;
        }
        if (req.source_snapshots) |value| {
            for (value.object.values()) |one| _ = try Seen.of(one);
            const seen = try arena.alloc(?Seen, req.inputs.len);
            for (seen, req.inputs) |*own, path| {
                own.* = if (!isRemote(path)) null else try .of(value.object.get(path) orelse {
                    Diag.setInput(diag, path, error.InputChanged);
                    return error.InputChanged;
                });
            }
            asked.seen = seen;
        }
        if (req.alignment) |value| try asked.takeAligned(arena, req, try .of(arena, value));
        // Always, for a name with a `*` is a file's here: the preparation has looked behind the patterns.
        const pieces = try arena.alloc(engine.Piece, req.inputs.len);
        for (pieces, req.inputs, 0..) |*piece, path, i| {
            piece.* = request.pieceOf(path, if (req.row_groups) |ranges| ranges[i] else null);
            const seen = asked.seen orelse continue;
            if (seen[i]) |own| piece.version = try own.version(arena);
        }
        asked.flags.pieces = pieces;
        return asked;
    }

    fn takeAligned(asked: *Asked, arena: std.mem.Allocator, req: *const request.Request, own: Aligned) !void {
        const ranges = req.row_groups orelse return error.AlignedJoinBadRange;
        if (own.probes.len != req.inputs.len) return error.AlignedJoinBadRange;
        for (ranges) |range| if (range == null or range.?.of != null) return error.AlignedJoinBadRange;
        for (own.probes) |seen| try (seen orelse return error.InputChanged).exact();
        try own.build_snapshot.exact();
        asked.seen = own.probes;
        asked.joined = own.build_snapshot;
        const join = asked.flags.join.?;
        const range = try arena.create(engine.key_ranges.Range);
        range.* = .{
            .inputs = .{ .from = own.low, .to = own.high },
            .joined = .{ .from = own.low, .to = own.high },
        };
        // The footers say that every row has a key. If they are not to be believed, the first range has those without
        // one, and each range those of the joined table.
        if (req.scan_all) {
            range.inputs.nulls = own.low == std.math.minInt(i64) and !notIn(join);
            range.joined.nulls = true;
        }
        asked.flags.range = range;
        asked.flags.joined = request.pieceOf(join.build.path, own.build);
        asked.flags.joined.?.version = try own.build_snapshot.version(arena);
    }

    /// The sizes of the files, which their versions don't cover: a store may give two contents one ETag.
    pub fn check(asked: *const Asked, q: *const engine.Query, diag: ?*Diag) !void {
        const inputs = try tableOf(q, asked.flags.inputs);
        for (q.bound.sources) |*source| {
            const seen: []const ?Seen = if (source == inputs)
                asked.seen orelse continue
            else if (asked.flags.joined) |own|
                if (std.mem.eql(u8, source.paths[0], engine.publicName(own.path))) &.{asked.joined} else continue
            else
                continue;
            if (source.remote) for (seen, source.paths, engine.snapshot.all(source.*).?.files) |one, path, file| {
                const version = one orelse continue;
                if (version.etag.len == 0 or version.size == file.len) continue;
                Diag.keepInput(diag, path, error.InputChanged);
                return error.InputChanged;
            };
        }
    }

    /// How to write the rows of a part: 0.6 writes a FLOAT as the DOUBLE that it is, 0.10000000149011612 and not 0.1. In
    /// another worker's part that would be another group, or another least value.
    pub fn fields(arena: std.mem.Allocator, own: engine.contract.Schema) !engine.contract.Schema {
        const all = try arena.dupe(engine.contract.Field, own);
        for (all) |*field| if (field.meaning == .float) {
            field.meaning = .float64;
        };
        return all;
    }

    /// What stands in the answer beside an aggregate's, each member with a comma before it.
    pub fn write(
        asked: *const Asked,
        arena: std.mem.Allocator,
        w: *std.Io.Writer,
        q: *const engine.Query,
        env: std.process.Environ,
    ) !void {
        if (asked.joined != null) {
            // The preparation has pinned all that it reads.
        } else if (asked.seen != null) {
            try w.writeAll(",\"source_snapshots_checked\":true");
        } else if (asked.merge != null) {
            try w.print(",\"source_snapshots\":{f}", .{std.json.fmt(try seenBy(arena, q), .{})});
        }
        const merge = asked.merge orelse return;
        const plan: Plan = .of(&merge, null);
        var buffer: [512]u8 = undefined;
        var hashing = std.Io.Writer.Hashing(std.crypto.hash.sha2.Sha256).init(&buffer);
        plan.write(&hashing.writer) catch |err| return if (err == error.WriteFailed) unreachable else err;
        hashing.writer.flush() catch unreachable;
        try w.print(",\"partial_version\":1,\"plan_digest\":\"{x}\",\"aggregates\":{f},\"groups\":{f}", .{
            hashing.hasher.finalResult()[0..16],
            std.json.fmt(merge.aggregates, .{}),
            std.json.fmt(merge.groups, .{}),
        });
        const keys = if (merge.fold.keys) |items| items.len else 0;
        const inputs = try tableOf(q, asked.flags.inputs);
        const joined = if (merge.join) |join| try columnsOf(arena, q, join) else &.{};
        if (fingerprint(q, inputs, joined, keys)) |own|
            try w.print(",\"schema_fingerprint\":\"{x}\"", .{
                &if (merge.join) |join| try withTables(arena, q, env, join, own) else own,
            })
        else
            try w.writeAll(",\"schema_fingerprint\":null");
    }
};

/// What a coordinator needs to put parts together, and the aggregate that a part is.
pub const Merge = struct {
    fold: Fold,
    /// By aggregate, which is `_a0` and so on in a part: how two of them become one, and its name in the end.
    aggregates: []const struct { function: []const u8, name: []const u8 },
    /// By key, which is `_g0` and so on: its name in the end.
    groups: []const []const u8,
    join: ?*const syntax.Join,

    /// `error.UnmergeableAggregate` for those of which two parts don't make the whole.
    pub fn of(
        arena: std.mem.Allocator,
        aggregate: []const u8,
        group_by: ?[]const u8,
        filter: ?[]const u8,
        join: ?std.json.Value,
    ) !Merge {
        const calls = try zpq.core.expr.parser.parseAggSyntax(arena, aggregate);
        const keys = if (group_by) |text| try zpq.core.expr.parser.parseSelectSyntax(arena, text) else null;
        const aggregates = try arena.alloc(@typeInfo(@FieldType(Merge, "aggregates")).pointer.child, calls.len);
        for (calls, aggregates, 0..) |*call, *own, i| {
            if (call.state) return error.UnmergeableAggregate;
            switch (call.func) {
                .count, .sum, .min, .max, .avg => {},
                else => return error.UnmergeableAggregate,
            }
            own.* = .{ .function = @tagName(call.func), .name = call.default_name orelse call.alias };
            call.state = call.func == .avg;
            call.alias = try std.fmt.allocPrint(arena, "_a{d}", .{i});
            call.default_name = null;
        }
        const groups = try arena.alloc([]const u8, if (keys) |items| items.len else 0);
        if (keys) |items| for (items, groups, 0..) |*key, *own, i| {
            own.* = key.alias orelse key.display;
            key.alias = try std.fmt.allocPrint(arena, "_g{d}", .{i});
        };
        const text = filter orelse "";
        const condition = if (text.len > 0) try zpq.core.filter.parser.parseSyntax(arena, text) else null;
        const joined = if (join) |value| joined: {
            const own = try arena.create(syntax.Join);
            own.* = try zpq.core.expr.syntax_json.join(arena, value);
            break :joined own;
        } else null;
        return .{
            .fold = .{ .calls = calls, .keys = keys, .filter = condition },
            .aggregates = aggregates,
            .groups = groups,
            .join = joined,
        };
    }
};

/// An aggregate as 0.6 writes it, byte for byte, so that workers of 0.6 can read it and come to the same digest.
const Plan = struct {
    query: syntax.Query,
    /// Only if the files store a column as different types, which one worker can't see: a Parquet file without rows,
    /// with the types that all of them are read as. A worker of 0.6 refuses a plan with it.
    settled: ?[]const u8,

    fn of(merge: *const Merge, settled: ?[]const u8) Plan {
        const from = &merge.fold;
        return .{
            .query = .{
                .join = if (merge.join) |join| join.* else null,
                .aggregate = true,
                .calls = from.calls,
                .keys = from.keys,
                .filter = from.filter,
            },
            .settled = settled,
        };
    }
    fn fold(plan: *const Plan) Fold {
        return .{ .calls = plan.query.calls, .keys = plan.query.keys, .filter = plan.query.filter };
    }

    fn write(plan: *const Plan, w: *std.Io.Writer) error{ WriteFailed, PlanTooDeep }!void {
        const types = plan.settled orelse return writeDeep(w, plan.query, 0);
        try w.print("{{\"settled\":\"{b64}\",\"query\":", .{types});
        try writeDeep(w, plan.query, 1);
        try w.writeByte('}');
    }

    fn decode(arena: std.mem.Allocator, value: std.json.Value) !Plan {
        try checkDepth(value, 0);
        if (value != .object) return error.InvalidPlan;
        var plan: Plan = .{ .query = undefined, .settled = null };
        var own = value;
        if (value.object.get("settled")) |types| {
            if (types != .string) return error.InvalidPlan;
            const decoder = std.base64.standard.Decoder;
            const bytes = try arena.alloc(u8, decoder.calcSizeForSlice(types.string) catch return error.InvalidPlan);
            decoder.decode(bytes, types.string) catch return error.InvalidPlan;
            plan.settled = bytes;
            own = value.object.get("query") orelse return error.InvalidPlan;
        }
        plan.query = std.json.parseFromValueLeaky(syntax.Query, arena, own, .{}) catch |err|
            return if (err == error.OutOfMemory) error.OutOfMemory else error.InvalidPlan;
        const query = &plan.query;
        if (!query.aggregate or query.join != null or query.columns.len > 0 or query.hidden.len > 0 or
            query.row_keys.len > 0 or query.select != null) return error.InvalidPlan;
        // Only an SQL text gives a date other meanings, and no preparation has ever written it.
        for (query.calls) |call| if (call.sql_temporals) return error.InvalidPlan;
        return plan;
    }

    fn checkDepth(value: std.json.Value, depth: u32) error{PlanTooDeep}!void {
        if (depth > zpq.core.limits.default.planJsonDepth()) return error.PlanTooDeep;
        switch (value) {
            .array => |array| for (array.items) |one| try checkDepth(one, depth + 1),
            .object => |object| for (object.values()) |one| try checkDepth(one, depth + 1),
            else => {},
        }
    }
};

/// What `std.json` writes, but as deep as a plan may be: std's writer stops at 256 levels, or crashes there.
fn writeDeep(w: *std.Io.Writer, value: anytype, depth: u32) error{ WriteFailed, PlanTooDeep }!void {
    const T = @TypeOf(value);
    if (depth > zpq.core.limits.default.planJsonDepth()) return error.PlanTooDeep;
    if (T == []const u8 or std.meta.hasFn(T, "jsonStringify")) return std.json.Stringify.value(value, .{}, w);
    switch (@typeInfo(T)) {
        .optional => if (value) |it| try writeDeep(w, it, depth) else try w.writeAll("null"),
        .pointer => |pointer| if (pointer.size == .one) try writeDeep(w, value.*, depth) else {
            try w.writeByte('[');
            for (value, 0..) |one, i| {
                if (i > 0) try w.writeByte(',');
                try writeDeep(w, one, depth + 1);
            }
            try w.writeByte(']');
        },
        .@"struct" => |it| {
            inline for (it.field_names, 0..) |name, i| {
                try w.writeAll((if (i == 0) "{\"" else ",\"") ++ name ++ "\":");
                try writeDeep(w, @field(value, name), depth + 1);
            }
            try w.writeByte('}');
        },
        .@"union" => switch (value) {
            inline else => |it, tag| {
                try w.writeAll("{\"" ++ @tagName(tag) ++ "\":");
                if (@TypeOf(it) == void) try w.writeAll("{}") else try writeDeep(w, it, depth + 1);
                try w.writeByte('}');
            },
        },
        else => try std.json.Stringify.value(value, .{}, w),
    }
}

/// The answer to a `prepare_aggregate`. Without a join: the files behind the patterns, how many row groups each has,
/// and the plan that every worker gets then. With one: which keys of it each worker gets, and where they are. No row
/// is read. `most`: how long it may be.
pub fn prepare(
    setting: answers.Setting,
    memory: std.mem.Allocator,
    arena: std.mem.Allocator,
    req: *const request.Request,
    most: usize,
) ![]u8 {
    const aggregate = req.aggregate orelse return error.EmptyAggregate;
    const merge: Merge = try .of(arena, aggregate, req.group_by, req.filter, req.join);
    // Before any file is looked at.
    var nowhere: std.Io.Writer.Discarding = .init(&.{});
    Plan.of(&merge, null).write(&nowhere.writer) catch |err| switch (err) {
        error.WriteFailed => unreachable,
        else => return err,
    };
    const pieces = try arena.alloc(engine.Piece, req.inputs.len);
    for (pieces, req.inputs) |*piece, path| piece.* = .{ .path = path };
    if (pieces.len == 0) return error.NoInputs;
    if (merge.join) |join| {
        // Only a store's files have a version that a worker of 0.6 can ask for.
        for (req.inputs) |path| if (!isRemote(path)) return error.AlignedJoinNeedsS3;
        if (!isRemote(join.build.path)) return error.AlignedJoinNeedsS3;
    }
    const name = if (merge.join != null) engine.joined_inputs else req.inputs[0];
    var running: answers.Running = undefined;
    try running.init(setting, .{ .part = .{
        .question = .{
            .text = .{ .flags = .{ .inputs = &.{name}, .parsed = merge.fold, .join = merge.join } },
            .split = name,
            .program = zpq.program,
        },
        .files = pieces,
        .only_cut = true,
    } }, null);
    defer running.deinit();
    const q = &running.q;
    const split = q.cut.?.split;
    const found = q.splitFiles(split, if (merge.join) |join|
        .{ .join = join, .workers = req.workers, .must = true, .scan_all = req.scan_all }
    else
        null) catch |err| return q.charged.refusal(err);
    if (merge.join) |join| {
        // What 0.6 has no way to say. Its coordinators then give each worker the whole table.
        const shares = found.shares orelse return error.AlignedJoinMissingStats;
        if (notIn(join) and shares[0].range.inputs.nulls) return error.AlignedJoinMissingStats;
    }
    const files = engine.snapshot.all(q.bound.sources[split.index()]).?;
    const plan: Plan = .of(&merge, if (files.apart) try engine.partial.settled(q, arena) else null);
    var out: std.Io.Writer.Allocating = .init(memory);
    defer out.deinit();
    const w = &out.writer;
    (if (found.shares) |shares|
        writeShares(arena, w, q, shares, merge.join.?.build.path)
    else
        writePreparation(arena, w, &merge, &plan, q, found)) catch |err|
        return if (err == error.WriteFailed) error.OutOfMemory else err;
    if (out.written().len > most) return error.ResultTooLarge;
    return out.toOwnedSlice();
}

fn writePreparation(
    arena: std.mem.Allocator,
    w: *std.Io.Writer,
    merge: *const Merge,
    plan: *const Plan,
    q: *const engine.Query,
    found: engine.Query.SplitFiles,
) !void {
    try w.print("{{\"plan_version\":{d},\"plan\":", .{request.plan_version});
    try plan.write(w);
    try w.print(",\"inputs\":{f},\"row_group_counts\":{f},\"source_snapshots\":{f}", .{
        std.json.fmt(found.inputs, .{}),
        std.json.fmt(found.row_group_counts, .{}),
        std.json.fmt(try seenBy(arena, q), .{}),
    });
    try w.print(",\"aggregates\":{f},\"groups\":{f}}}", .{
        std.json.fmt(merge.aggregates, .{}),
        std.json.fmt(merge.groups, .{}),
    });
}

fn writeShares(
    arena: std.mem.Allocator,
    w: *std.Io.Writer,
    q: *const engine.Query,
    shares: []const engine.key_ranges.Share,
    joined: []const u8,
) !void {
    const seen = try seenBy(arena, q);
    const paths = q.bound.sources[q.cut.?.split.index()].paths;
    const inputs = try arena.alloc(?Seen, paths.len);
    for (inputs, paths) |*own, path| own.* = seen.map.get(path).?;
    try w.writeAll("{\"aligned_join_version\":1,\"selections\":[");
    for (shares, 0..) |*share, i| {
        try w.print("{s}{{\"alignment\":{f},\"row_groups\":[", .{
            if (i > 0) "," else "",
            std.json.fmt(Aligned.from(share, seen.map.get(engine.publicName(joined)).?, inputs), .{}),
        });
        for (share.files, 0..) |groups, file|
            try w.print("{s}[{d},{d}]", .{ if (file > 0) "," else "", groups[0], groups[1] });
        try w.writeAll("]}");
    }
    try w.writeAll("]}");
}

/// NOT IN: a row without a key only stays if the joined table is empty, and no part of that table can say so.
fn notIn(join: *const syntax.Join) bool {
    return join.kind == .anti and !join.not_exists;
}

/// The table that consists of these files. If another one does too, either will do. A request names its files one by
/// one, so there always is one.
fn tableOf(q: *const engine.Query, files: []const []const u8) !*const engine.contract.Source {
    for (q.bound.sources) |*source| {
        if (source.paths.len != files.len) continue;
        for (source.paths, files) |own, path| {
            if (!std.mem.eql(u8, own, engine.publicName(path))) break;
        } else return source;
    }
    return error.InvalidPlan;
}

/// The versions of all files of a query that come from a store.
fn seenBy(arena: std.mem.Allocator, q: *const engine.Query) !SeenByPath {
    var all: SeenByPath = .{};
    for (q.bound.sources) |source| if (source.remote) for (source.paths, 0..) |path, i|
        try all.map.put(arena, path, .{
            .etag = zpq.io.s3.etagValue(source.versions[i]),
            .size = engine.snapshot.all(source).?.files[i].len,
        });
    return all;
}

/// Two workers' are the same if their files have the same columns, as 0.6 compares them: the names in small letters,
/// the groups they are in, and the scale of a DECIMAL. Of the keys, times count too: an answer has them as the numbers
/// that a file stores, so with another unit one moment would be two groups. No other key does, since 0.6 leaves them all
/// out, and while a function is updated one query has workers of both.
/// Null for CSV files, which don't say what they hold. `joined`: columns of other tables, which count as the inputs'
/// last.
fn fingerprint(
    q: *const engine.Query,
    inputs: *const engine.contract.Source,
    joined: []const schema.SchemaElement,
    keys: usize,
) ?[16]u8 {
    var h: std.crypto.hash.sha2.Sha256 = .init(.{});
    const elements = switch (engine.snapshot.all(inputs.*).?.files[0].format) {
        .parquet => |its| its.meta.schema.items,
        .csv => return null,
    };
    word(&h, elements.len + joined.len);
    for ([_][]const schema.SchemaElement{ elements, joined }, 0..) |some, part| for (some, 0..) |*element, i| {
        const root = part == 0 and i == 0;
        word(&h, @as(u64, @intCast(@max(element.num_children orelse 0, 0))) + if (root) joined.len else 0);
        if (root) continue; // its name is its writer's
        word(&h, element.name.len);
        for (element.name) |letter| h.update(&.{std.ascii.toLower(letter)});
        const kind = decimal.kindFromSchema(element);
        word(&h, @intFromBool(kind != null));
        if (kind) |it| word(&h, @bitCast(@as(i64, it.scale)));
    };
    for (q.schema()[0..keys], 0..) |field, i| switch (field.meaning) {
        .time, .timestamp => |clock| {
            word(&h, i);
            h.update(@tagName(field.meaning));
            h.update(@tagName(clock.unit));
            word(&h, @intFromBool(clock.utc));
        },
        .int96 => {
            word(&h, i);
            h.update("int96");
        },
        else => {},
    };
    return h.finalResult()[0..16].*;
}

/// What a query can name of the tables that are joined to its inputs, by the names that it has for them.
fn columnsOf(arena: std.mem.Allocator, q: *const engine.Query, join: *const syntax.Join) ![]const schema.SchemaElement {
    var all: std.ArrayList(schema.SchemaElement) = .empty;
    try addColumns(arena, q, &join.build, &all);
    for (join.dims) |*dim| try addColumns(arena, q, &dim.build, &all);
    return all.items;
}

fn addColumns(
    arena: std.mem.Allocator,
    q: *const engine.Query,
    build: *const syntax.Build,
    all: *std.ArrayList(schema.SchemaElement),
) !void {
    const metadata = zpq.core.parquet.metadata;
    const meta = switch (engine.snapshot.all((try tableOf(q, &.{build.path})).*).?.files[0].format) {
        .parquet => |its| its.meta,
        .csv => return,
    };
    for (build.columns, 0..) |name, i| {
        var element = metadata.leafSchemaElement(meta, try metadata.resolveColumn(meta, name)).?;
        element.name = if (build.columns_as.len > 0) build.columns_as[i] else metadata.unquoteIdent(name);
        try all.append(arena, element);
    }
    // Those that others publish through it stand behind its own.
    for (build.dims) |*dim| try addColumns(arena, q, &dim.build, all);
}

/// With a join, all workers have to see its tables in the same version too. As 0.6 has it: each table beside the
/// inputs, followed by those that are joined to it, is one number.
fn withTables(
    arena: std.mem.Allocator,
    q: *const engine.Query,
    env: std.process.Environ,
    join: *const syntax.Join,
    inputs: [16]u8,
) ![16]u8 {
    const seen = try seenBy(arena, q);
    // The same s3:// name can be a file of another store, as the endpoint has it.
    const from = for (seen.map.keys()) |path| {
        if (!zpq.core.remote_url.isS3Url(path)) continue;
        const own = try zpq.io.s3.Credentials.fromEnv(env);
        break own.endpoint orelse own.region;
    } else "";
    var h: std.crypto.hash.sha2.Sha256 = .init(.{});
    h.update(&inputs);
    h.update(&snapshotOf(&seen, from, &join.build));
    for (join.semis) |*semi| h.update(&snapshotOf(&seen, from, &semi.build));
    for (join.dims) |*dim| h.update(&snapshotOf(&seen, from, &dim.build));
    return h.finalResult()[0..16].*;
}

fn snapshotOf(seen: *const SeenByPath, from: []const u8, build: *const syntax.Build) [32]u8 {
    var h: std.crypto.hash.sha2.Sha256 = .init(.{});
    addTable(&h, seen, from, build);
    return h.finalResult();
}

fn addTable(h: *std.crypto.hash.sha2.Sha256, seen: *const SeenByPath, from: []const u8, build: *const syntax.Build) void {
    const path = engine.publicName(build.path);
    // A local file has no version.
    if (seen.map.get(path)) |own| {
        for ([_][]const u8{ from, path, own.etag }) |text| {
            word(h, text.len);
            h.update(text);
        }
        word(h, own.size);
    }
    for (build.semis) |*semi| addTable(h, seen, from, &semi.build);
    for (build.dims) |*dim| addTable(h, seen, from, &dim.build);
}

fn word(h: *std.crypto.hash.sha2.Sha256, value: u64) void {
    h.update(&std.mem.toBytes(std.mem.nativeToLittle(u64, value)));
}

/// What 0.6 calls an error of the engine. Its coordinators look for these names, and pages tell people about them.
pub fn nameOf(err: anyerror, diag: *Diag) anyerror {
    return switch (err) {
        error.SourceChanged => {
            diag.cause = error.InputChanged;
            return error.InputChanged;
        },
        error.NoFiles => error.NoInputs,
        error.InexactSourceVersion => error.JoinBuildNoSnapshot,
        // What the largest share of the memory was for is of use to whoever sent a join.
        error.ExceededMemoryBudget => if (diag.detail == .memory and diag.detail.memory.join_table)
            error.JoinBuildExceedsBudget
        else
            err,
        else => err,
    };
}
