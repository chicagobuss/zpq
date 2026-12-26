//! What a coordinator of zpq 0.6 asks of a worker, and what it gets: a part of an aggregate that it puts together with
//! the others'. Coordinators since then ask for a `partial` (`answer.partial`) and nobody else sends these.
//!
//! All of it is an aggregate with flags for the engine: the one that is asked for, but with names of its own (`_a0`,
//! `_g0`), and with each AVG as its sum and count. A coordinator hands on what it doesn't look into, a plan above all.

const std = @import("std");
const zpq = @import("zpq");
const spine = zpq.spine;
const answers = @import("answer.zig");
const request = @import("request.zig");
const decimal = zpq.core.parquet.decimal;
const schema = zpq.core.schema;
const syntax = zpq.core.expr.syntax;
const Diag = zpq.core.diag.Diag;
const Fold = spine.FlagQuery.Parsed;

/// The version of a file that somebody saw before: 0.6 has its ETag without quotes.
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
};
const SeenByPath = std.json.ArrayHashMap(Seen);

/// A request of these, understood.
pub const Asked = struct {
    flags: spine.FlagQuery,
    /// The versions of the files that the coordinator named. Otherwise it wants to know them, and compares.
    seen: ?std.json.ObjectMap = null,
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
            const merge: Merge = try .of(arena, aggregate, req.group_by, req.filter);
            asked.flags.parsed = merge.fold;
            asked.merge = merge;
        }
        if (req.source_snapshots) |value| {
            for (value.object.values()) |one| _ = try Seen.of(one);
            asked.seen = value.object;
        }
        // Always, for a name with a `*` is a file's here: the preparation has looked behind the patterns.
        const pieces = try arena.alloc(spine.Piece, req.inputs.len);
        for (pieces, req.inputs, 0..) |*piece, path, i| {
            piece.* = request.pieceOf(path, if (req.row_groups) |ranges| ranges[i] else null);
            const known = asked.seen orelse continue;
            if (!zpq.core.remote_url.isRemoteUrl(path)) continue;
            const version: Seen = try .of(known.get(path) orelse {
                Diag.setInput(diag, path, error.InputChanged);
                return error.InputChanged;
            });
            if (version.etag.len == 0) continue;
            piece.version = try quoted(arena, version.etag);
        }
        asked.flags.pieces = pieces;
        return asked;
    }

    /// The sizes of the files, which their versions don't cover: a store may give two contents one ETag.
    pub fn check(asked: *const Asked, q: *const spine.Query, diag: ?*Diag) !void {
        const seen = asked.seen orelse return;
        const source = q.bound.sources[0];
        if (!source.remote) return;
        for (source.paths, spine.snapshot.all(source).?.files) |path, file| {
            const version = Seen.of(seen.get(path) orelse continue) catch unreachable;
            if (version.etag.len == 0 or version.size == file.len) continue;
            Diag.keepInput(diag, path, error.InputChanged);
            return error.InputChanged;
        }
    }

    /// How to write the rows of a part: 0.6 writes a FLOAT as the DOUBLE that it is, 0.10000000149011612 and not 0.1. In
    /// another worker's part that would be another group, or another least value.
    pub fn fields(arena: std.mem.Allocator, own: spine.contract.Schema) !spine.contract.Schema {
        const all = try arena.dupe(spine.contract.Field, own);
        for (all) |*field| if (field.meaning == .float) {
            field.meaning = .float64;
        };
        return all;
    }

    /// What stands in the answer beside an aggregate's, each member with a comma before it.
    pub fn write(asked: *const Asked, arena: std.mem.Allocator, w: *std.Io.Writer, q: *const spine.Query) !void {
        if (asked.seen != null) {
            try w.writeAll(",\"source_snapshots_checked\":true");
        } else if (asked.merge != null) {
            try w.print(",\"source_snapshots\":{f}", .{std.json.fmt(try seenBy(arena, q), .{})});
        }
        const merge = asked.merge orelse return;
        const plan: Plan = .of(merge.fold, null);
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
        if (fingerprint(q, keys)) |own|
            try w.print(",\"schema_fingerprint\":\"{x}\"", .{&own})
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

    /// `error.UnmergeableAggregate` for those of which two parts don't make the whole.
    pub fn of(arena: std.mem.Allocator, aggregate: []const u8, group_by: ?[]const u8, filter: ?[]const u8) !Merge {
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
        return .{
            .fold = .{
                .calls = calls,
                .keys = keys,
                .filter = if (text.len > 0) try zpq.core.filter.parser.parseSyntax(arena, text) else null,
            },
            .aggregates = aggregates,
            .groups = groups,
        };
    }
};

/// An aggregate as 0.6 writes it, byte for byte, so that workers of 0.6 can read it and come to the same digest.
const Plan = struct {
    query: syntax.Query,
    /// Only if the files store a column as different types, which one worker can't see: a Parquet file without rows,
    /// with the types that all of them are read as. A worker of 0.6 refuses a plan with it.
    settled: ?[]const u8,

    fn of(from: Fold, settled: ?[]const u8) Plan {
        return .{
            .query = .{ .aggregate = true, .calls = from.calls, .keys = from.keys, .filter = from.filter },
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

/// The answer to a `prepare_aggregate`: the files behind the patterns, how many row groups each has, and the plan that
/// every worker gets then. No row is read. `most`: how long it may be.
pub fn prepare(
    setting: answers.Setting,
    memory: std.mem.Allocator,
    arena: std.mem.Allocator,
    req: *const request.Request,
    most: usize,
) ![]u8 {
    const merge: Merge = try .of(arena, req.aggregate orelse return error.EmptyAggregate, req.group_by, req.filter);
    // Before any file is looked at.
    var nowhere: std.Io.Writer.Discarding = .init(&.{});
    Plan.of(merge.fold, null).write(&nowhere.writer) catch |err| switch (err) {
        error.WriteFailed => unreachable,
        else => return err,
    };
    const pieces = try arena.alloc(spine.Piece, req.inputs.len);
    for (pieces, req.inputs) |*piece, path| piece.* = .{ .path = path };
    if (pieces.len == 0) return error.NoInputs;
    var running: answers.Running = undefined;
    try running.init(setting, .{ .part = .{
        .question = .{
            .text = .{ .flags = .{ .inputs = req.inputs[0..1], .parsed = merge.fold } },
            .split = req.inputs[0],
            .program = zpq.program,
        },
        .files = pieces,
        .only_cut = true,
    } }, null);
    defer running.deinit();
    const q = &running.q;
    const split = q.cut.?.split;
    const found = q.splitFiles(split, null) catch |err| return q.charged.refusal(err);
    const files = spine.snapshot.all(q.bound.sources[split.index()]).?;
    const plan: Plan = .of(merge.fold, if (files.apart) try spine.partial.settled(q, arena) else null);
    var out: std.Io.Writer.Allocating = .init(memory);
    defer out.deinit();
    const w = &out.writer;
    writePreparation(arena, w, &merge, &plan, q, found) catch |err|
        return if (err == error.WriteFailed) error.OutOfMemory else err;
    if (out.written().len > most) return error.ResultTooLarge;
    return out.toOwnedSlice();
}

fn writePreparation(
    arena: std.mem.Allocator,
    w: *std.Io.Writer,
    merge: *const Merge,
    plan: *const Plan,
    q: *const spine.Query,
    found: spine.Query.SplitFiles,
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

/// The versions of all files of a query that come from a store.
fn seenBy(arena: std.mem.Allocator, q: *const spine.Query) !SeenByPath {
    var all: SeenByPath = .{};
    for (q.bound.sources) |source| if (source.remote) for (source.paths, 0..) |path, i|
        try all.map.put(arena, path, .{
            .etag = zpq.io.s3.etagValue(source.versions[i]),
            .size = spine.snapshot.all(source).?.files[i].len,
        });
    return all;
}

fn quoted(arena: std.mem.Allocator, etag: []const u8) ![]const u8 {
    if (std.mem.startsWith(u8, etag, "W/") or etag[0] == '"') return etag;
    return std.fmt.allocPrint(arena, "\"{s}\"", .{etag});
}

/// Two workers' are the same if their files have the same columns, as 0.6 compares them: the names in small letters,
/// the groups they are in, and the scale of a DECIMAL. Of the keys, times count too: an answer has them as the numbers
/// that a file stores, so with another unit one moment would be two groups. No other key does, since 0.6 leaves them all
/// out, and while a function is updated one query has workers of both.
/// Null for CSV files, which don't say what they hold.
fn fingerprint(q: *const spine.Query, keys: usize) ?[16]u8 {
    var h: std.crypto.hash.sha2.Sha256 = .init(.{});
    const elements = (spine.snapshot.all(q.bound.sources[0]).?.files[0].meta orelse return null).schema.items;
    word(&h, elements.len);
    for (elements, 0..) |*element, i| {
        word(&h, @intCast(@max(element.num_children orelse 0, 0)));
        if (i == 0) continue; // the root's name is its writer's
        word(&h, element.name.len);
        for (element.name) |letter| h.update(&.{std.ascii.toLower(letter)});
        const kind = decimal.kindFromSchema(element);
        word(&h, @intFromBool(kind != null));
        if (kind) |it| word(&h, @bitCast(@as(i64, it.scale)));
    }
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
        else => err,
    };
}
