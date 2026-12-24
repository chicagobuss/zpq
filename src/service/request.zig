//! The JSON invocation event, decoded with std.json: string escapes (`\"`, `\uXXXX` and surrogate pairs) decode,
//! and a malformed event (bad syntax or UTF-8, a lone surrogate, a duplicate key, a field of the wrong type) is an
//! error rather than a field cut short at its first escaped quote. Unknown fields are ignored: callers send extras
//! such as `mode`. They are skipped by the scanner, never built, so a large one costs no memory.

const std = @import("std");
const RowGroupRange = @import("zpq").engine.RowGroupRange;

/// The version of every envelope that carries no structured plan (a partial aggregate's text fragments, an aligned
/// preparation), and of a nested-JSON plan.
pub const plan_version = 1;
/// The structured plan versions a worker reads and writes: 1, the nested JSON of `syntax.Query`, and 2, the flat list
/// of nodes (`engine/plan_flat.zig`). `capabilities` advertises them; a coordinator sends the highest all workers have.
pub const plan_versions = [_]u32{ 1, 2 };
/// `partial_aggregate`: the worker prepares the aggregate itself and answers its partial with what the coordinator
/// merges by and checks (`handler.zig`); its inputs and query ride in the `partial` object. Version 2 adds
/// `avg_decimal`, the DECIMAL type each AVG's input has, which a DECIMAL mean is finalized at; a coordinator takes
/// only this version, so no partial of another is read as if it carried that type.
pub const partial_version = 2;
pub const Operation = enum {
    query,
    capabilities,
    prepare_aggregate,
    partial_aggregate,
    partial_join_aggregate,
    partial_aligned_join_aggregate,
    /// One worker's groups of a query that many of them answer together, on the new engine (`Part`).
    partial,
    /// What there is to split of such a query.
    prepare_partial,

    pub fn isPart(self: Operation) bool {
        return self == .partial or self == .prepare_partial;
    }
    /// For today's engine.
    pub fn isPartial(self: Operation) bool {
        return self == .partial_aggregate or self == .partial_join_aggregate or self == .partial_aligned_join_aggregate;
    }
};

/// The version of `Part` and of what is answered to it.
pub const part_version = 1;

/// The query of a `partial` or `prepare_partial`, and which part of it the worker has.
pub const Part = struct {
    round: [16]u8,
    options: @import("zpq").spine.partial.ReadOptions,
    /// `program` of whoever asks, who only understands the groups of the same one.
    program: []const u8,
    /// One of the two is there.
    sql: ?[]const u8 = null,
    flags: ?Flags = null,
    /// A limit given beside the text.
    limit: ?usize = null,
    /// The table to split, as the text calls it, and what it is made of. `prepare_partial` can find it by itself.
    name: ?[]const u8 = null,
    files: []const File = &.{},
    index: u32 = 0,
    of: u32 = 1,
    /// What all files of the table settled at, as `prepare_partial` answered it.
    settled: ?[]const u8 = null,

    pub const Flags = struct { aggregate: ?[]const u8 = null, filter: ?[]const u8 = null, group_by: ?[]const u8 = null };
    /// From `start` up to `end` of `of` parts of a file, in the version that somebody saw before.
    pub const File = struct { path: []const u8, start: u32 = 0, end: u32 = 1, of: u32 = 1, version: ?[]const u8 = null };

    /// As they come. All that is optional may be null.
    const Split = struct {
        name: []const u8,
        files: []const []const u8,
        row_groups: ?[]const ?[3]u32 = null,
        schema: ?[]const u8 = null,
        share: ?[2]u32 = null,
    };

    /// The fields of a request that go with these operations. Any other is refused, since it would be of no effect.
    fn allows(comptime name: []const u8) bool {
        @setEvalBranchQuota(20_000);
        for ([_][]const u8{
            "operation",   "partial_version", "program",          "sql",        "flags",       "limit",
            "split",       "versions",        "parallelism",      "max_memory", "cache",       "scan_all",
            "trust_stats", "budget_wait_ms",  "max_result_bytes", "round",      "profile_url",
        }) |one| if (std.mem.eql(u8, one, name)) return true;
        return false;
    }

    fn parse(arena: std.mem.Allocator, f: Fields, operation: Operation) Error!Part {
        inline for (@typeInfo(Wire).@"struct".field_names) |name| if (comptime !allows(name)) {
            if (@field(f.wire, name)) |v| if (v != .null) {
                f.bad_field.* = name;
                return error.ConflictingPlanFields;
            };
        };
        const version = f.wire.partial_version orelse return error.UnsupportedPlanVersion;
        if (version != .integer or version.integer != part_version) return error.UnsupportedPlanVersion;
        const token = try f.string("round") orelse return f.bad("round");
        if (token.len != 32) return f.bad("round");
        var id: [16]u8 = undefined;
        _ = std.fmt.hexToBytes(&id, token) catch return f.bad("round");
        var part: Part = .{
            .round = id,
            .options = .{
                .cache = try f.as(arena, "cache", bool),
                .scan_all = try f.as(arena, "scan_all", bool),
                .trust_stats = try f.as(arena, "trust_stats", bool),
            },
            .program = try f.string("program") orelse return error.MissingField,
            .sql = try f.string("sql"),
            .flags = try f.as(arena, "flags", Flags),
            .limit = try f.as(arena, "limit", usize),
        };
        if (part.sql == null and part.flags == null) return error.MissingField;
        if (part.sql != null and part.flags != null) return error.ConflictingSqlFields;
        if (part.sql) |text| if (std.mem.indexOfScalar(u8, text, 0) != null) return f.bad("sql");
        const versions = try f.as(arena, "versions", []const ?[]const u8) orelse &.{};
        const split = try f.as(arena, "split", Split) orelse {
            if (operation != .prepare_partial or part.sql == null) return error.MissingField;
            return if (versions.len == 0) part else f.bad("versions");
        };
        if (operation == .prepare_partial and
            (split.share != null or split.row_groups != null or split.schema != null or versions.len != 0)) return f.bad("split");
        part.name = split.name;
        part.settled = if (split.schema) |text| try decode(arena, f, "split", text) else null;
        if (split.share) |share| {
            part.index, part.of = share;
            if (part.index >= part.of) return f.bad("split");
        }
        const files = try arena.alloc(File, split.files.len);
        if (files.len == 0) return f.bad("split");
        if (split.row_groups) |all| if (all.len != files.len) return f.bad("split");
        if (versions.len != 0 and versions.len != files.len) return f.bad("versions");
        for (files, split.files, 0..) |*file, path, i| {
            if (std.mem.indexOfScalar(u8, path, 0) != null) return f.bad("split");
            file.* = .{ .path = path };
            if (split.row_groups) |all| if (all[i]) |some| {
                file.start, file.end, file.of = some;
                if (file.start > file.end or file.end > file.of or file.of == 0) return f.bad("split");
            };
            if (versions.len != 0) if (versions[i]) |text| {
                file.version = try decode(arena, f, "versions", text);
            };
        }
        part.files = files;
        return part;
    }

    fn decode(arena: std.mem.Allocator, f: Fields, name: []const u8, text: []const u8) Error![]const u8 {
        const decoder = std.base64.standard.Decoder;
        const bytes = try arena.alloc(u8, decoder.calcSizeForSlice(text) catch return f.bad(name));
        decoder.decode(bytes, text) catch return f.bad(name);
        return bytes;
    }
};

pub const Error = error{
    /// A known field holds the wrong JSON type; `Request.parse` names it.
    BadFieldType,
    /// None of `inputs`, `s3_url` or `sql`.
    MissingField,
    ConflictingSqlFields,
    UnsupportedPlanVersion,
    ConflictingPlanFields,
} || std.json.ParseError(std.json.Scanner) || std.mem.Allocator.Error;

/// The fields the handler reads, each kept as a JSON value until checked so a wrong type can be named. JSON null
/// parses as absent.
const Wire = struct {
    operation: ?std.json.Value = null,
    plan_version: ?std.json.Value = null,
    plan: ?std.json.Value = null,
    sql: ?std.json.Value = null,
    parallelism: ?std.json.Value = null,
    inputs: ?std.json.Value = null,
    s3_url: ?std.json.Value = null,
    columns: ?std.json.Value = null,
    filter: ?std.json.Value = null,
    output_url: ?std.json.Value = null,
    fsync: ?std.json.Value = null,
    output_codec: ?std.json.Value = null,
    parquet_version: ?std.json.Value = null,
    compress_priority: ?std.json.Value = null,
    select: ?std.json.Value = null,
    aggregate: ?std.json.Value = null,
    group_by: ?std.json.Value = null,
    column_order: ?std.json.Value = null,
    scan_all: ?std.json.Value = null,
    trust_stats: ?std.json.Value = null,
    cache: ?std.json.Value = null,
    ordered: ?std.json.Value = null,
    max_memory: ?std.json.Value = null,
    budget_wait_ms: ?std.json.Value = null,
    max_result_bytes: ?std.json.Value = null,
    profile: ?std.json.Value = null,
    profile_url: ?std.json.Value = null,
    bloom_filters: ?std.json.Value = null,
    bloom_filters_enabled: ?std.json.Value = null,
    row_group_size: ?std.json.Value = null,
    row_group_bytes: ?std.json.Value = null,
    row_groups: ?std.json.Value = null,
    partial: ?std.json.Value = null,
    join: ?std.json.Value = null,
    alignment: ?std.json.Value = null,
    source_snapshots: ?std.json.Value = null,
    column_types: ?std.json.Value = null,
    workers: ?std.json.Value = null,
    partial_version: ?std.json.Value = null,
    program: ?std.json.Value = null,
    round: ?std.json.Value = null,
    flags: ?std.json.Value = null,
    limit: ?std.json.Value = null,
    split: ?std.json.Value = null,
    versions: ?std.json.Value = null,
};

/// The fields `partial_aggregate` takes inside its `partial` object, and only there. A worker that predates the
/// operation finds no `inputs`, `s3_url` or `sql` at the top level and refuses the request before opening anything.
const partial_fields = .{ "inputs", "s3_url", "row_groups", "aggregate", "group_by", "filter", "join", "alignment", "source_snapshots" };

pub const Request = struct {
    operation: Operation = .query,
    /// `plan_version`: how `plan` is encoded, or the version a `prepare_aggregate` answers its plan in.
    plan_version: u32 = plan_version,
    plan: ?std.json.Value = null,
    join: ?std.json.Value = null,
    alignment: ?std.json.Value = null,
    source_snapshots: ?std.json.Value = null,
    column_types: ?std.json.Value = null,
    workers: usize = 0,
    parsed: std.json.Parsed(Wire),
    sql: ?[]const u8 = null,
    parallelism: usize = 0,
    /// Of a `partial` or `prepare_partial`: all of its query. The fields for a query of one worker are empty then.
    part: ?Part = null,
    /// `inputs`, or the single `s3_url`.
    inputs: []const []const u8,
    /// `columns`, names trimmed and empty ones dropped; null when absent or empty.
    columns: ?[]const []const u8 = null,
    filter: ?[]const u8 = null,
    output_url: ?[]const u8 = null,
    /// Sync local output before publication; absent/null uses the shared default.
    fsync: ?bool = null,
    output_codec: ?[]const u8 = null,
    /// `parquet_version`: "v1" or "v2"; absent uses v2.
    parquet_version: ?[]const u8 = null,
    /// `compress_priority`: "size" or "speed", as the CLI's `--compress-priority` takes them.
    compress_priority: ?[]const u8 = null,
    select: ?[]const u8 = null,
    aggregate: ?[]const u8 = null,
    group_by: ?[]const u8 = null,
    column_order: ?[]const u8 = null,
    scan_all: bool = false,
    trust_stats: bool = false,
    /// `"cache": true`. Read through the page cache, never `O_DIRECT`.
    cache: bool = false,
    /// `"ordered": false`; ordered when absent or null.
    unordered: bool = false,
    /// `max_memory`: a byte count, or a size string the caller parses (`"512MB"`).
    max_memory: ?MaxMemory = null,
    /// `budget_wait_ms`: how long the query may wait for its memory budget where queries share a ceiling (libzpq).
    budget_wait_ms: ?u64 = null,
    /// `max_result_bytes`: the largest answer returned inline, in the response; null for the handler's default.
    max_result_bytes: ?usize = null,
    /// `profile`: return a profile summary in the response.
    profile: bool = false,
    /// `profile_url`: also upload the full Chrome trace to this S3 URL. Implies `profile`.
    profile_url: ?[]const u8 = null,
    /// `bloom_filters`: `"col"` or `"col:fpp"` per written column, as the CLI's `--bloom-filter` takes them.
    bloom_filters: []const []const u8 = &.{},
    bloom_filters_enabled: bool = true,
    /// `row_group_size` (rows) and `row_group_bytes` (a byte count or size string): as the CLI's
    /// `--row-group-size` and `--row-group-bytes`; null for the defaults.
    row_group_size: ?usize = null,
    row_group_bytes: ?MaxMemory = null,
    /// `row_groups`: one entry per input, `[start, end]` (row groups `start` up to but not including `end`), a fraction
    /// `[start, end, of]` resolved against the footer, or null for every row group. Lets a coordinator split one file
    /// across workers; the engine checks each range against the input's footer.
    row_groups: ?[]const ?RowGroupRange = null,

    pub const MaxMemory = union(enum) { bytes: usize, text: []const u8 };

    /// Decode `body`. Strings borrow the returned request; `deinit` frees them. On `BadFieldType`, `bad_field` is
    /// the field's name.
    pub fn parse(gpa: std.mem.Allocator, body: []const u8, bad_field: *[]const u8) Error!Request {
        const parsed = try std.json.parseFromSlice(Wire, gpa, body, .{ .ignore_unknown_fields = true });
        errdefer parsed.deinit();
        const arena = parsed.arena.allocator();
        const f: Fields = .{ .wire = &parsed.value, .bad_field = bad_field };

        var req: Request = .{ .parsed = parsed, .inputs = &.{} };
        if (try f.string("operation")) |op|
            req.operation = std.meta.stringToEnum(Operation, op) orelse return f.bad("operation");
        if (req.operation.isPart()) req.part = try .parse(arena, f, req.operation);
        const has_plan = if (parsed.value.plan) |v| v != .null else false;
        const version = if (parsed.value.plan_version) |v| (if (v == .null) null else v) else null;
        if (version) |v| {
            // Version 2 names a plan's encoding, so only a request that holds a plan or asks for one has it.
            // An aligned preparation (one that carries a `join`) answers footer selections and no plan, so it has no encoding
            // to name: it is version 1, and asking for 2 is refused, not run as something else.
            const joined = if (parsed.value.join) |j| j != .null else false;
            const structured = (req.operation == .prepare_aggregate and !joined) or (req.operation == .query and has_plan);
            if (v != .integer) return error.UnsupportedPlanVersion;
            if (v.integer == 2 and structured) {
                req.plan_version = 2;
            } else if (v.integer != plan_version) return error.UnsupportedPlanVersion;
        } else if (req.operation == .prepare_aggregate or req.operation.isPartial() or has_plan)
            return error.UnsupportedPlanVersion;
        if (parsed.value.plan) |v| if (v != .null) {
            inline for (.{ "sql", "filter", "select", "aggregate", "group_by", "columns", "column_order" }) |name| {
                if (@field(parsed.value, name)) |field| if (field != .null) return error.ConflictingPlanFields;
            }
            if (req.operation != .query) return error.ConflictingPlanFields;
            req.plan = v;
        };
        // Keep worker inputs inside the guarded envelope.
        var inner: Wire = .{};
        const src: *const Wire = if (req.operation.isPartial()) blk: {
            inline for (partial_fields ++ .{ "sql", "plan", "select", "columns", "column_order", "output_url" }) |name| {
                if (@field(parsed.value, name)) |v| if (v != .null) return error.ConflictingPlanFields;
            }
            const value = parsed.value.partial orelse return error.MissingField;
            if (value != .object) return f.bad("partial");
            inner = std.json.parseFromValueLeaky(Wire, arena, value, .{ .ignore_unknown_fields = true }) catch |err| {
                if (err == error.OutOfMemory) return err;
                return f.bad("partial");
            };
            inline for (.{
                "operation",      "plan_version",    "plan",              "sql",
                "parallelism",    "columns",         "output_url",        "fsync",
                "output_codec",   "parquet_version", "compress_priority", "select",
                "column_order",   "scan_all",        "trust_stats",       "cache",
                "ordered",        "max_memory",      "budget_wait_ms",    "max_result_bytes",
                "profile",        "profile_url",     "bloom_filters",     "bloom_filters_enabled",
                "row_group_size", "row_group_bytes", "partial",           "workers",
            }) |name| {
                if (@field(inner, name)) |v| if (v != .null) return error.ConflictingPlanFields;
            }
            break :blk &inner;
        } else blk: {
            if (parsed.value.partial) |v| if (v != .null) return error.ConflictingPlanFields;
            break :blk &parsed.value;
        };
        const q: Fields = .{ .wire = src, .bad_field = bad_field };
        if (req.part == null) req.sql = try f.string("sql");
        if (req.sql != null) {
            inline for (.{
                "inputs",
                "s3_url",
                "filter",
                "columns",
                "select",
                "aggregate",
                "group_by",
                "column_order",
                "output_url",
                "output_codec",
                "parquet_version",
                "compress_priority",
                "bloom_filters",
                "row_group_size",
                "row_group_bytes",
                "row_groups",
            }) |name| {
                if (@field(parsed.value, name)) |v| if (v != .null) {
                    bad_field.* = name;
                    return error.ConflictingSqlFields;
                };
            }
            if (std.mem.indexOfScalar(u8, req.sql.?, 0) != null) return f.bad("sql");
        }
        if (parsed.value.parallelism) |v| req.parallelism = switch (v) {
            .null => 0,
            .integer => |n| if (n >= 0) @intCast(n) else return f.bad("parallelism"),
            else => return f.bad("parallelism"),
        };
        if (try q.strings(arena, "inputs", false)) |inputs| {
            req.inputs = inputs;
        } else if (try q.string("s3_url")) |url| {
            const one = try arena.alloc([]const u8, 1);
            one[0] = url;
            req.inputs = one;
        } else if (req.sql == null and req.part == null and req.operation != .capabilities) return error.MissingField;
        if (try f.strings(arena, "columns", true)) |cols| {
            if (cols.len > 0) req.columns = cols;
        }
        req.filter = try q.string("filter");
        req.output_url = try f.string("output_url");
        req.fsync = if (parsed.value.fsync) |v| switch (v) {
            .bool => |b| b,
            .null => null,
            else => return f.bad("fsync"),
        } else null;
        req.output_codec = try f.string("output_codec");
        req.parquet_version = try f.string("parquet_version");
        req.compress_priority = try f.string("compress_priority");
        req.select = try f.string("select");
        req.aggregate = try q.string("aggregate");
        req.group_by = try q.string("group_by");
        req.join = if (src.join) |v| (if (v == .null) null else v) else null;
        if (req.operation == .partial_join_aggregate or req.operation == .partial_aligned_join_aggregate) {
            if (req.join == null or req.join.? != .object) return q.bad("join");
        } else if (req.join != null and req.operation != .prepare_aggregate) return error.ConflictingPlanFields;
        req.alignment = if (src.alignment) |v| (if (v == .null) null else v) else null;
        if (req.operation == .partial_aligned_join_aggregate) {
            if (req.alignment == null or req.alignment.? != .object) return q.bad("alignment");
        } else if (req.alignment != null) return error.ConflictingPlanFields;
        if (src.source_snapshots) |v| if (v != .null) {
            if (v != .object) return q.bad("source_snapshots");
            if (!(req.operation.isPartial() or has_plan) or req.alignment != null) return error.ConflictingPlanFields;
            req.source_snapshots = v;
        };
        if (parsed.value.column_types) |v| if (v != .null) {
            if (v != .array) return f.bad("column_types");
            if (!has_plan) return error.ConflictingPlanFields;
            req.column_types = v;
        };
        if (req.operation == .prepare_aggregate and req.join != null) {
            const w = parsed.value.workers orelse return f.bad("workers");
            if (w != .integer or w.integer <= 0) return f.bad("workers");
            req.workers = @intCast(w.integer);
        }
        req.column_order = try f.string("column_order");
        req.scan_all = try f.boolean("scan_all");
        req.trust_stats = try f.boolean("trust_stats");
        req.cache = try f.boolean("cache");
        req.unordered = if (parsed.value.ordered) |v| switch (v) {
            .bool => |b| !b,
            .null => false,
            else => return f.bad("ordered"),
        } else false;
        req.profile_url = try f.string("profile_url");
        req.profile = try f.boolean("profile") or req.profile_url != null;
        // Paths go to system calls as C strings, where a NUL byte would end them early (and std asserts it never
        // does); JSON can carry one, the command line cannot. S3 URLs are checked further by `s3.Url.parse`.
        const inputs_field = if (src.inputs != null) "inputs" else "s3_url";
        for (req.inputs) |path| if (std.mem.indexOfScalar(u8, path, 0) != null) return f.bad(inputs_field);
        if (req.output_url) |path| if (std.mem.indexOfScalar(u8, path, 0) != null) return f.bad("output_url");
        if (req.profile_url) |path| if (std.mem.indexOfScalar(u8, path, 0) != null) return f.bad("profile_url");
        if (try f.strings(arena, "bloom_filters", true)) |b| req.bloom_filters = b;
        req.bloom_filters_enabled = if (parsed.value.bloom_filters_enabled) |v| switch (v) {
            .null => true,
            .bool => |b| b,
            else => return f.bad("bloom_filters_enabled"),
        } else true;
        if (parsed.value.max_memory) |v| req.max_memory = switch (v) {
            .null => null,
            .integer => |n| if (n >= 0) .{ .bytes = @intCast(n) } else return f.bad("max_memory"),
            .float => |x| if (x >= 0 and x < 0x1p64) .{ .bytes = @intFromFloat(x) } else return f.bad("max_memory"),
            .string => |s| .{ .text = s },
            else => return f.bad("max_memory"),
        };
        if (parsed.value.row_group_size) |v| req.row_group_size = switch (v) {
            .null => null,
            .integer => |n| if (n > 0) @intCast(n) else return f.bad("row_group_size"),
            else => return f.bad("row_group_size"),
        };
        if (parsed.value.row_group_bytes) |v| req.row_group_bytes = switch (v) {
            .null => null,
            .integer => |n| if (n > 0) .{ .bytes = @intCast(n) } else return f.bad("row_group_bytes"),
            .string => |s| .{ .text = s },
            else => return f.bad("row_group_bytes"),
        };
        if (src.row_groups) |v| switch (v) {
            .null => {},
            .array => |list| {
                if (list.items.len != req.inputs.len) return f.bad("row_groups");
                const out = try arena.alloc(?RowGroupRange, list.items.len);
                for (list.items, out) |item, *o| o.* = switch (item) {
                    .null => null,
                    .array => |pair| range: {
                        if (pair.items.len != 2 and pair.items.len != 3) return f.bad("row_groups");
                        var r = RowGroupRange{ .start = 0, .end = 0 };
                        const bounds = pair.items[0..2];
                        r.start = switch (bounds[0]) {
                            .integer => |n| std.math.cast(u32, n) orelse return f.bad("row_groups"),
                            else => return f.bad("row_groups"),
                        };
                        r.end = switch (bounds[1]) {
                            .integer => |n| std.math.cast(u32, n) orelse return f.bad("row_groups"),
                            else => return f.bad("row_groups"),
                        };
                        if (pair.items.len == 3) r.of = switch (pair.items[2]) {
                            .integer => |n| std.math.cast(u32, n) orelse return f.bad("row_groups"),
                            else => return f.bad("row_groups"),
                        };
                        if (r.resolve(0) == null and r.of != null) return f.bad("row_groups");
                        if (r.of == null and r.start > r.end) return f.bad("row_groups");
                        break :range r;
                    },
                    else => return f.bad("row_groups"),
                };
                req.row_groups = out;
            },
            else => return f.bad("row_groups"),
        };
        if (parsed.value.max_result_bytes) |v| req.max_result_bytes = switch (v) {
            .null => null,
            .integer => |n| if (n > 0) @intCast(n) else return f.bad("max_result_bytes"),
            else => return f.bad("max_result_bytes"),
        };
        if (parsed.value.budget_wait_ms) |v| req.budget_wait_ms = switch (v) {
            .null => null,
            .integer => |n| if (n >= 0) @intCast(n) else return f.bad("budget_wait_ms"),
            else => return f.bad("budget_wait_ms"),
        };
        if (req.operation == .capabilities) {
            if (req.inputs.len != 0 or req.sql != null or req.aggregate != null or req.group_by != null or
                req.filter != null or req.output_url != null or req.plan != null) return error.ConflictingPlanFields;
        }
        if (req.operation == .prepare_aggregate and (req.sql != null or req.select != null or req.columns != null or
            req.column_order != null or req.output_url != null or req.row_groups != null)) return error.ConflictingPlanFields;
        if (req.operation.isPartial() and (req.aggregate == null or req.aggregate.?.len == 0))
            return error.MissingField;
        return req;
    }

    pub fn deinit(self: *Request) void {
        self.parsed.deinit();
    }
};

const Fields = struct {
    wire: *const Wire,
    bad_field: *[]const u8,

    fn bad(self: Fields, name: []const u8) Error {
        self.bad_field.* = name;
        return error.BadFieldType;
    }

    fn string(self: Fields, comptime name: []const u8) Error!?[]const u8 {
        const v = @field(self.wire, name) orelse return null;
        return switch (v) {
            .string => |s| s,
            .null => null,
            else => self.bad(name),
        };
    }

    /// Whatever `T` is made of.
    fn as(self: Fields, arena: std.mem.Allocator, comptime name: []const u8, comptime T: type) Error!?T {
        const v = @field(self.wire, name) orelse return null;
        if (v == .null) return null;
        return std.json.parseFromValueLeaky(T, arena, v, .{}) catch |err| if (err == error.OutOfMemory) error.OutOfMemory else self.bad(name);
    }

    fn boolean(self: Fields, comptime name: []const u8) Error!bool {
        const v = @field(self.wire, name) orelse return false;
        return switch (v) {
            .bool => |b| b,
            .null => false,
            else => self.bad(name),
        };
    }

    /// An array of strings, each trimmed of spaces and tabs when `trim` (empty ones then dropped).
    fn strings(
        self: Fields,
        arena: std.mem.Allocator,
        comptime name: []const u8,
        trim: bool,
    ) Error!?[]const []const u8 {
        const v = @field(self.wire, name) orelse return null;
        const items = switch (v) {
            .array => |a| a.items,
            .null => return null,
            else => return self.bad(name),
        };
        var out: std.ArrayList([]const u8) = .empty;
        for (items) |item| {
            const s = switch (item) {
                .string => |s| s,
                else => return self.bad(name),
            };
            const t = if (trim) std.mem.trim(u8, s, " \t") else s;
            if (trim and t.len == 0) continue;
            try out.append(arena, t);
        }
        return out.items;
    }
};

const testing = std.testing;

test "request strings decode every JSON escape" {
    var bad: []const u8 = "";
    var req = try Request.parse(testing.allocator,
        \\{"inputs":["s3://b/k\"1"],"filter":"s = 'a \"q\" \\ \/ \b\f\n\r\t \u0041 \u00e9 \ud83d\ude00'",
        \\ "group_by":"\"a\".\"b\"","columns":[" \"a.b\" ", "", "x,y"],"scan_all":true,"mode":"ignored",
        \\ "max_memory":"512MB"}
    , &bad);
    defer req.deinit();
    try testing.expectEqual(@as(usize, 1), req.inputs.len);
    try testing.expectEqualStrings("s3://b/k\"1", req.inputs[0]);
    try testing.expectEqualStrings("s = 'a \"q\" \\ / \x08\x0c\n\r\t A \u{e9} \u{1F600}'", req.filter.?);
    try testing.expectEqualStrings("\"a\".\"b\"", req.group_by.?);
    try testing.expectEqual(@as(usize, 2), req.columns.?.len);
    try testing.expectEqualStrings("\"a.b\"", req.columns.?[0]);
    try testing.expectEqualStrings("x,y", req.columns.?[1]);
    try testing.expect(req.scan_all and !req.trust_stats);
    try testing.expect(!req.profile and req.profile_url == null);
    try testing.expectEqualStrings("512MB", req.max_memory.?.text);
    try testing.expectEqual(@as(?[]const u8, null), req.select);
}

test "request: s3_url shorthand, numeric max_memory, nulls as absent" {
    var bad: []const u8 = "";
    var req = try Request.parse(testing.allocator,
        \\{"s3_url":"s3://b/k","max_memory":1048576,"filter":null,"columns":[],"trust_stats":false}
    , &bad);
    defer req.deinit();
    try testing.expectEqualStrings("s3://b/k", req.inputs[0]);
    try testing.expectEqual(@as(usize, 1 << 20), req.max_memory.?.bytes);
    try testing.expectEqual(@as(?[]const u8, null), req.filter);
    try testing.expectEqual(@as(?[]const []const u8, null), req.columns);

    var nulls = try Request.parse(testing.allocator,
        \\{"inputs":["s3://b/k"],"max_memory":null,"scan_all":null,"columns":null,"select":null}
    , &bad);
    defer nulls.deinit();
    try testing.expect(nulls.max_memory == null and !nulls.scan_all and nulls.columns == null and nulls.select == null);
    try testing.expect(!nulls.unordered);

    var unordered = try Request.parse(testing.allocator,
        \\{"s3_url":"s3://b/k","ordered":false}
    , &bad);
    defer unordered.deinit();
    try testing.expect(unordered.unordered);
    try testing.expect(!nulls.cache);

    var cached = try Request.parse(testing.allocator,
        \\{"s3_url":"s3://b/k","cache":true}
    , &bad);
    defer cached.deinit();
    try testing.expect(cached.cache);

    var prof = try Request.parse(testing.allocator,
        \\{"s3_url":"s3://b/k","profile_url":"s3://b/trace.json"}
    , &bad);
    defer prof.deinit();
    try testing.expect(prof.profile);
    try testing.expectEqualStrings("s3://b/trace.json", prof.profile_url.?);

    var priority = try Request.parse(testing.allocator,
        \\{"s3_url":"s3://b/k","output_codec":"zstd","compress_priority":"speed"}
    , &bad);
    defer priority.deinit();
    try testing.expectEqualStrings("speed", priority.compress_priority.?);
    try testing.expect(nulls.compress_priority == null);
}

test "malformed requests are errors, wrong-typed fields named" {
    const Case = struct { body: []const u8, err: anyerror, field: []const u8 = "" };
    const cases = [_]Case{
        .{ .body = "{\"inputs\":[", .err = error.UnexpectedEndOfInput },
        .{ .body = "{\"inputs\":[\"a\"],\"filter\":\"\\q\"}", .err = error.SyntaxError },
        .{ .body = "{\"inputs\":[\"a\"],\"filter\":\"\\ud800\"}", .err = error.SyntaxError },
        .{ .body = "{\"inputs\":[\"a\"],\"filter\":\"\\ude00\\ud83d\"}", .err = error.SyntaxError },
        .{ .body = "{\"inputs\":[\"a\"],\"filter\":\"\xff\"}", .err = error.SyntaxError },
        .{ .body = "{\"inputs\":[\"a\"],\"filter\":\"a\nb\"}", .err = error.SyntaxError },
        .{ .body = "{\"inputs\":[\"a\"]} x", .err = error.SyntaxError },
        .{ .body = "{\"inputs\":[\"a\"],\"filter\":\"a\",\"filter\":\"b\"}", .err = error.DuplicateField },
        .{ .body = "[\"a\"]", .err = error.UnexpectedToken },
        .{ .body = "{\"inputs\":[\"a\"],\"ordered\":0}", .err = error.BadFieldType, .field = "ordered" },
        .{ .body = "{\"filter\":\"a\"}", .err = error.MissingField },
        .{ .body = "{\"inputs\":\"a\"}", .err = error.BadFieldType, .field = "inputs" },
        .{ .body = "{\"inputs\":[\"a\",1]}", .err = error.BadFieldType, .field = "inputs" },
        .{ .body = "{\"inputs\":[\"a\"],\"filter\":5}", .err = error.BadFieldType, .field = "filter" },
        .{ .body = "{\"inputs\":[\"a\"],\"columns\":\"x\"}", .err = error.BadFieldType, .field = "columns" },
        .{ .body = "{\"inputs\":[\"a\"],\"scan_all\":1}", .err = error.BadFieldType, .field = "scan_all" },
        .{ .body = "{\"inputs\":[\"a\"],\"cache\":1}", .err = error.BadFieldType, .field = "cache" },
        .{ .body = "{\"inputs\":[\"a\"],\"profile\":\"yes\"}", .err = error.BadFieldType, .field = "profile" },
        .{ .body = "{\"inputs\":[\"a\"],\"profile_url\":7}", .err = error.BadFieldType, .field = "profile_url" },
        .{ .body = "{\"inputs\":[\"a\"],\"max_memory\":-1}", .err = error.BadFieldType, .field = "max_memory" },
        .{ .body = "{\"inputs\":[\"a\"],\"max_memory\":[]}", .err = error.BadFieldType, .field = "max_memory" },
        .{
            .body = "{\"inputs\":[\"a\"],\"row_groups\":[[0,1],[1,2]]}",
            .err = error.BadFieldType,
            .field = "row_groups",
        },
        .{ .body = "{\"inputs\":[\"a\"],\"row_groups\":[[2,1]]}", .err = error.BadFieldType, .field = "row_groups" },
        .{ .body = "{\"inputs\":[\"a\"],\"row_groups\":[[0]]}", .err = error.BadFieldType, .field = "row_groups" },
        .{ .body = "{\"inputs\":[\"a\"],\"row_groups\":[[0,1.5]]}", .err = error.BadFieldType, .field = "row_groups" },
        .{ .body = "{\"inputs\":[\"a\"],\"row_groups\":[[-1,1]]}", .err = error.BadFieldType, .field = "row_groups" },
        .{ .body = "{\"inputs\":[\"a\"],\"row_groups\":[0,1]}", .err = error.BadFieldType, .field = "row_groups" },
        .{ .body = "{\"inputs\":[\"a\"],\"row_groups\":{}}", .err = error.BadFieldType, .field = "row_groups" },
    };
    for (cases) |c| {
        var bad: []const u8 = "";
        try testing.expectError(c.err, Request.parse(testing.allocator, c.body, &bad));
        try testing.expectEqualStrings(c.field, bad);
    }
}

test "request row_groups: one [start, end] range, [start, end, of] fraction or null per input" {
    var bad: []const u8 = "";
    const body = "{\"inputs\":[\"a\",\"b\",\"c\",\"d\"],\"row_groups\":[[0,3],null,[4,4],[1,3,4]]}";
    var r = try Request.parse(testing.allocator, body, &bad);
    defer r.deinit();
    const rg = r.row_groups.?;
    try testing.expectEqual(@as(usize, 4), rg.len);
    try testing.expectEqual(RowGroupRange{ .start = 0, .end = 3 }, rg[0].?);
    try testing.expect(rg[1] == null);
    try testing.expectEqual(RowGroupRange{ .start = 4, .end = 4 }, rg[2].?);
    try testing.expectEqual(RowGroupRange{ .start = 1, .end = 3, .of = 4 }, rg[3].?);
    for ([_][]const u8{ "[[0,1,0]]", "[[0,5,4]]", "[[3,1,4]]", "[[0,1,2,3]]", "[[0,1,-4]]" }) |ranges| {
        const text = try std.fmt.allocPrint(testing.allocator, "{{\"inputs\":[\"a\"],\"row_groups\":{s}}}", .{ranges});
        defer testing.allocator.free(text);
        bad = "";
        try testing.expectError(error.BadFieldType, Request.parse(testing.allocator, text, &bad));
        try testing.expectEqualStrings("row_groups", bad);
    }

    var n = try Request.parse(testing.allocator, "{\"inputs\":[\"a\"],\"row_groups\":null}", &bad);
    defer n.deinit();
    try testing.expect(n.row_groups == null);
}

/// Tracks the peak of live bytes allocated through it.
const PeakAllocator = struct {
    child: std.mem.Allocator,
    live: usize = 0,
    peak: usize = 0,

    fn allocator(self: *PeakAllocator) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }

    fn grew(self: *PeakAllocator, old: usize, new: usize) void {
        self.live = self.live - old + new;
        self.peak = @max(self.peak, self.live);
    }

    fn alloc(ctx: *anyopaque, len: usize, a: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *PeakAllocator = @ptrCast(@alignCast(ctx));
        const p = self.child.rawAlloc(len, a, ra) orelse return null;
        self.grew(0, len);
        return p;
    }

    fn resize(ctx: *anyopaque, memory: []u8, a: std.mem.Alignment, new_len: usize, ra: usize) bool {
        const self: *PeakAllocator = @ptrCast(@alignCast(ctx));
        if (!self.child.rawResize(memory, a, new_len, ra)) return false;
        self.grew(memory.len, new_len);
        return true;
    }

    fn remap(ctx: *anyopaque, memory: []u8, a: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
        const self: *PeakAllocator = @ptrCast(@alignCast(ctx));
        const p = self.child.rawRemap(memory, a, new_len, ra) orelse return null;
        self.grew(memory.len, new_len);
        return p;
    }

    fn free(ctx: *anyopaque, memory: []u8, a: std.mem.Alignment, ra: usize) void {
        const self: *PeakAllocator = @ptrCast(@alignCast(ctx));
        self.child.rawFree(memory, a, ra);
        self.live -= memory.len;
    }
};

test "an unknown field is skipped, not built: a large one costs no allocation" {
    // About 2 MB of nested objects, arrays and strings under a field the handler does not read.
    const note: [40]u8 = @splat('x');
    var body: std.ArrayList(u8) = .empty;
    defer body.deinit(testing.allocator);
    try body.appendSlice(testing.allocator, "{\"inputs\":[\"s3://b/k\"],\"trace\":{\"spans\":[");
    for (0..20_000) |i| {
        if (i > 0) try body.append(testing.allocator, ',');
        const span = "{{\"id\":{d},\"tags\":[\"a\\nb\",\"c\",{{\"k\":[1,2.5,true,null]}}],\"note\":\"{s}\"}}";
        try body.print(testing.allocator, span, .{ i, &note });
    }
    try body.appendSlice(testing.allocator, "]},\"filter\":\"x = 1\"}");
    try testing.expect(body.items.len > 1_500_000);

    var peak: PeakAllocator = .{ .child = testing.allocator };
    var bad: []const u8 = "";
    var req = try Request.parse(peak.allocator(), body.items, &bad);
    defer req.deinit();
    try testing.expectEqualStrings("x = 1", req.filter.?);
    try testing.expectEqualStrings("s3://b/k", req.inputs[0]);
    testing.expect(peak.peak < 64 * 1024) catch |err| {
        std.debug.print("peak {d} bytes for a {d}-byte body\n", .{ peak.peak, body.items.len });
        return err;
    };
}

test "a NUL byte in an input, output or profile path is a bad field" {
    var bad: []const u8 = "";
    try testing.expectError(error.BadFieldType, Request.parse(testing.allocator, "{\"inputs\":[\"a\\u0000b\"]}", &bad));
    try testing.expectEqualStrings("inputs", bad);
    const url = "{\"s3_url\":\"s3://b/k\\u0000\"}";
    try testing.expectError(error.BadFieldType, Request.parse(testing.allocator, url, &bad));
    try testing.expectEqualStrings("s3_url", bad);
    const out = "{\"inputs\":[\"a\"],\"output_url\":\"o\\u0000\"}";
    try testing.expectError(error.BadFieldType, Request.parse(testing.allocator, out, &bad));
    try testing.expectEqualStrings("output_url", bad);
    const prof = "{\"inputs\":[\"a\"],\"profile_url\":\"s3://b/\\u0000\"}";
    try testing.expectError(error.BadFieldType, Request.parse(testing.allocator, prof, &bad));
    try testing.expectEqualStrings("profile_url", bad);
    // Other control bytes are legal in a local file name.
    var ok = try Request.parse(testing.allocator, "{\"inputs\":[\"a\\nb\"]}", &bad);
    ok.deinit();
}

test "SQL excludes structured fields, validates options and releases partial allocations" {
    const Check = struct {
        fn parse(a: std.mem.Allocator) !void {
            var bad: []const u8 = "";
            var req = try Request.parse(a, "{\"sql\":\"SELECT count(*) FROM 'a'\",\"parallelism\":3}", &bad);
            defer req.deinit();
            try testing.expectEqual(@as(usize, 3), req.parallelism);
            try testing.expectEqual(@as(usize, 0), req.inputs.len);
        }
    };
    try testing.checkAllAllocationFailures(testing.allocator, Check.parse, .{});
    var bad: []const u8 = "";
    inline for (.{
        "inputs",       "s3_url",     "filter",       "columns",           "select",        "aggregate", "group_by",
        "column_order", "output_url", "output_codec", "compress_priority", "bloom_filters",
    }) |name| {
        const body = "{\"sql\":\"SELECT * FROM 'a'\",\"" ++ name ++ "\":false}";
        try testing.expectError(error.ConflictingSqlFields, Request.parse(testing.allocator, body, &bad));
        try testing.expectEqualStrings(name, bad);
    }
    try testing.expectError(error.BadFieldType, Request.parse(testing.allocator, "{\"sql\":1}", &bad));
    try testing.expectEqualStrings("sql", bad);
    const nul = "{\"sql\":\"SELECT * FROM 'a\\u0000b'\"}";
    try testing.expectError(error.BadFieldType, Request.parse(testing.allocator, nul, &bad));
    const negative = "{\"sql\":\"SELECT * FROM 'a'\",\"parallelism\":-1}";
    try testing.expectError(error.BadFieldType, Request.parse(testing.allocator, negative, &bad));
    try testing.expectEqualStrings("parallelism", bad);
}

test "fsync accepts both polarities and null; wrong types name the field" {
    const Check = struct {
        fn parse(a: std.mem.Allocator) !void {
            var bad: []const u8 = "";
            inline for (.{ "true", "false", "null" }) |value| {
                var req = try Request.parse(a, "{\"inputs\":[\"a\"],\"fsync\":" ++ value ++ "}", &bad);
                defer req.deinit();
                const expected: ?bool = if (std.mem.eql(u8, value, "null")) null else std.mem.eql(u8, value, "true");
                try testing.expectEqual(expected, req.fsync);
            }
        }
    };
    try testing.checkAllAllocationFailures(testing.allocator, Check.parse, .{});
    var bad: []const u8 = "";
    try testing.expectError(error.BadFieldType, Request.parse(testing.allocator, "{\"inputs\":[\"a\"],\"fsync\":1}", &bad));
    try testing.expectEqualStrings("fsync", bad);
}

test "automatic Bloom filters accept both polarities and default on for absent or null" {
    inline for (.{ "", ",\"bloom_filters_enabled\":null", ",\"bloom_filters_enabled\":true", ",\"bloom_filters_enabled\":false" }) |field| {
        const body = "{\"inputs\":[\"a\"]" ++ field ++ "}";
        var bad: []const u8 = "";
        var req = try Request.parse(std.testing.allocator, body, &bad);
        defer req.deinit();
        try std.testing.expectEqual(std.mem.indexOf(u8, body, "false") == null, req.bloom_filters_enabled);
    }
    var bad: []const u8 = "";
    try std.testing.expectError(error.BadFieldType, Request.parse(
        std.testing.allocator,
        "{\"inputs\":[\"a\"],\"bloom_filters_enabled\":1}",
        &bad,
    ));
    try std.testing.expectEqualStrings("bloom_filters_enabled", bad);
}

test "parquet version request parses values and rejects wrong types" {
    var bad: []const u8 = "";
    var req = try Request.parse(std.testing.allocator,
        \\{"inputs":["a.parquet"],"parquet_version":"v1"}
    , &bad);
    defer req.deinit();
    try std.testing.expectEqualStrings("v1", req.parquet_version.?);
    try std.testing.expectError(error.BadFieldType, Request.parse(std.testing.allocator,
        \\{"inputs":["a.parquet"],"parquet_version":1}
    , &bad));
    try std.testing.expectEqualStrings("parquet_version", bad);
}

test "syntax: worker negotiation and plan version fail closed" {
    const a = std.testing.allocator;
    var field: []const u8 = "";
    var capabilities = try Request.parse(a, "{\"operation\":\"capabilities\"}", &field);
    defer capabilities.deinit();
    try std.testing.expectEqual(Operation.capabilities, capabilities.operation);
    try std.testing.expectEqual(@as(usize, 0), capabilities.inputs.len);
    try std.testing.expectError(error.UnsupportedPlanVersion, Request.parse(a, "{\"inputs\":[\"x\"],\"plan_version\":3,\"plan\":{}}", &field));
    try std.testing.expectError(error.UnsupportedPlanVersion, Request.parse(a, "{\"inputs\":[\"x\"],\"plan\":{}}", &field));
    // Versions 1 and 2 name how a plan is encoded, so 2 needs a plan (or a preparation that answers one); nothing else
    // is a version, whatever it is spelled as.
    for ([_]struct { body: []const u8, version: u32 }{
        .{ .body = "{\"inputs\":[\"x\"],\"plan_version\":1,\"plan\":{}}", .version = 1 },
        .{ .body = "{\"inputs\":[\"x\"],\"plan_version\":2,\"plan\":{}}", .version = 2 },
        .{ .body = "{\"operation\":\"prepare_aggregate\",\"plan_version\":2,\"inputs\":[\"x\"],\"aggregate\":\"count(*)\"}", .version = 2 },
        .{ .body = "{\"operation\":\"prepare_aggregate\",\"plan_version\":1,\"inputs\":[\"x\"],\"aggregate\":\"count(*)\"}", .version = 1 },
        .{ .body = "{\"inputs\":[\"x\"],\"plan_version\":1,\"aggregate\":\"count(*)\"}", .version = 1 },
        // An aligned preparation (it carries a join) is version 1; a null join is none.
        .{ .body = "{\"operation\":\"prepare_aggregate\",\"plan_version\":1,\"inputs\":[\"x\"],\"aggregate\":\"count(*)\",\"join\":{},\"workers\":2}", .version = 1 },
        .{ .body = "{\"operation\":\"prepare_aggregate\",\"plan_version\":2,\"inputs\":[\"x\"],\"aggregate\":\"count(*)\",\"join\":null}", .version = 2 },
    }) |t| {
        var r = try Request.parse(a, t.body, &field);
        defer r.deinit();
        try std.testing.expectEqual(t.version, r.plan_version);
    }
    for ([_][]const u8{
        "{\"inputs\":[\"x\"],\"plan_version\":2,\"aggregate\":\"count(*)\"}",
        "{\"inputs\":[\"x\"],\"plan_version\":2}",
        // Version 2 names a plan's encoding, which an aligned preparation (it answers footer selections) has none of.
        "{\"operation\":\"prepare_aggregate\",\"plan_version\":2,\"inputs\":[\"x\"],\"aggregate\":\"count(*)\",\"join\":{},\"workers\":2}",
        "{\"operation\":\"prepare_aggregate\",\"plan_version\":2,\"inputs\":[\"x\"],\"aggregate\":\"count(*)\",\"join\":{\"kind\":\"inner\"},\"workers\":1}",
        "{\"inputs\":[\"x\"],\"plan_version\":0,\"plan\":{}}",
        "{\"inputs\":[\"x\"],\"plan_version\":-1,\"plan\":{}}",
        "{\"inputs\":[\"x\"],\"plan_version\":2.0,\"plan\":{}}",
        "{\"inputs\":[\"x\"],\"plan_version\":\"2\",\"plan\":{}}",
        "{\"inputs\":[\"x\"],\"plan_version\":true,\"plan\":{}}",
        "{\"inputs\":[\"x\"],\"plan_version\":[2],\"plan\":{}}",
        "{\"inputs\":[\"x\"],\"plan_version\":12345678901234567890,\"plan\":{}}",
    }) |body| try std.testing.expectError(error.UnsupportedPlanVersion, Request.parse(a, body, &field));
    try std.testing.expectError(error.ConflictingPlanFields, Request.parse(a, "{\"inputs\":[\"x\"],\"plan_version\":1,\"plan\":{},\"aggregate\":\"count(*)\"}", &field));
    try std.testing.expectError(error.ConflictingPlanFields, Request.parse(a, "{\"operation\":\"capabilities\",\"inputs\":[\"x\"]}", &field));
}

test "partial_aggregate: inputs and query only inside `partial`, plan version required" {
    const a = std.testing.allocator;
    var field: []const u8 = "";
    var r = try Request.parse(a,
        \\{"operation":"partial_aggregate","plan_version":1,"trust_stats":true,
        \\ "partial":{"inputs":["s3://b/x"],"row_groups":[[1,2,4]],"aggregate":"sum(x) AS s","group_by":"g","filter":"x > 1"}}
    , &field);
    defer r.deinit();
    try std.testing.expectEqual(Operation.partial_aggregate, r.operation);
    try std.testing.expectEqualStrings("s3://b/x", r.inputs[0]);
    try std.testing.expectEqual(RowGroupRange{ .start = 1, .end = 2, .of = 4 }, r.row_groups.?[0].?);
    try std.testing.expectEqualStrings("sum(x) AS s", r.aggregate.?);
    try std.testing.expectEqualStrings("g", r.group_by.?);
    try std.testing.expectEqualStrings("x > 1", r.filter.?);
    try std.testing.expect(r.trust_stats);

    const refused = [_]struct { body: []const u8, err: anyerror }{
        .{ .body = "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"inputs\":[\"x\"],\"partial\":{\"inputs\":[\"x\"],\"aggregate\":\"count(*)\"}}", .err = error.ConflictingPlanFields },
        .{ .body = "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"aggregate\":\"count(*)\",\"partial\":{\"inputs\":[\"x\"]}}", .err = error.ConflictingPlanFields },
        .{ .body = "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{\"inputs\":[\"x\"],\"aggregate\":\"count(*)\",\"sql\":\"x\"}}", .err = error.ConflictingPlanFields },
        .{ .body = "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{\"inputs\":[\"x\"],\"aggregate\":\"count(*)\",\"output_url\":\"y\"}}", .err = error.ConflictingPlanFields },
        .{ .body = "{\"operation\":\"partial_aggregate\",\"plan_version\":1,\"partial\":{\"inputs\":[\"x\"]}}", .err = error.MissingField },
        .{ .body = "{\"operation\":\"partial_aggregate\",\"plan_version\":1}", .err = error.MissingField },
        .{ .body = "{\"operation\":\"partial_aggregate\",\"partial\":{\"inputs\":[\"x\"],\"aggregate\":\"count(*)\"}}", .err = error.UnsupportedPlanVersion },
        .{ .body = "{\"operation\":\"partial_aggregate\",\"plan_version\":2,\"partial\":{\"inputs\":[\"x\"],\"aggregate\":\"count(*)\"}}", .err = error.UnsupportedPlanVersion },
        .{ .body = "{\"operation\":\"query\",\"inputs\":[\"x\"],\"partial\":{}}", .err = error.ConflictingPlanFields },
    };
    for (refused) |c| {
        try std.testing.expectError(c.err, Request.parse(a, c.body, &field));
    }
}

test "RowGroupRange fractions of one footer share boundaries and cover it" {
    const n: usize = 8;
    var prev: usize = 0;
    for (0..3) |k| {
        const ku: u32 = @intCast(k);
        const got = (RowGroupRange{ .start = ku, .end = ku + 1, .of = 3 }).resolve(n).?;
        try std.testing.expectEqual(prev, got[0]);
        prev = got[1];
    }
    try std.testing.expectEqual(n, prev);
    // A zero-count input assigned whole ([0, 1, 1]) still opens: the range is empty, not refused.
    try std.testing.expectEqual([2]usize{ 0, 0 }, (RowGroupRange{ .start = 0, .end = 1, .of = 1 }).resolve(0).?);
    try std.testing.expectEqual([2]usize{ 0, 5 }, (RowGroupRange{ .start = 0, .end = 1, .of = 1 }).resolve(5).?);
}
